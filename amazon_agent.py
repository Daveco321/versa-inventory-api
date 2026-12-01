"""
amazon_agent.py: the Amazon agent. On weekday mornings it reads Amazon and Transcal, works out
what Amazon needs, sets up an UNCONFIRMED Amazon draft and emails David the plan with the Amazon
SKU list and the Transcal pick ticket attached. It never ships on its own (David, Nov 23 2026):
only an approver's reply does anything.

    agent = Agent(deps)
    agent.run(now=None, dry_run=False)                 -> dict saying what happened
    agent.handle_reply(sender, subject, text, now=None) -> dict
    agent.status()                                      -> dict for GET /api/amazon/status
    agent.update_settings(changes)                      -> settings (no Amazon data in them)

Replies reach it through the amazon@ mailbox (email_agent.py checks the sender is who they claim):
    YES ...                          confirm at Amazon, email Transcal the ticket and box labels,
                                     then tell David it is done
    NO / cancel                      cancel the draft; nothing goes anywhere
    drop <style>                     a new draft without that style and a new email
    only N cartons of <style>        the same, with that style cut to about N cartons (each carton
                                     type keeps 5 or more, or the style is left out)
    anything else                    a short note on what it can do

Shipping rules (David, Dec 1 2026): UPS only and a $0 placement fee, every time. The planner
sends 5+ identical cartons of every carton type, amazon_inbound only takes Amazon's $0 placement
and its partnered UPS quotes, and a YES on a draft that has a fee or another carrier is refused.

deps (a dict, so the server and the tests wire different things):
    client()             SpApiClient, or None while Amazon has not approved the app
    store_get(name)      / store_put(name, obj): encrypted state under inventory/amazon/
    stock_rows()         [amazon_planner.StockRow]: AM rows at Transcal with what is held for others
    prepack_resolver()   -> function(base) -> carton ratio (one rules snapshot per run)
    meta_for(base)       -> {'brand', 'color', 'fit', 'fabrication'}
    send_email(to, subject, html, attachments, cc=None) -> (ok, detail)
    pull(client)         optional, default amazon_sync.pull
    inbound              optional, default the amazon_inbound module (tests pass a fake)

Every email to David is copied to the watchers (his Amazon assistant). The Transcal email uses the
office's own wording, carries the pick ticket, the box labels and Amazon's packing lists, and
Transcal's replies go to David and the watchers, never to the agent's mailbox (Nov 30 2026).

No email address, account id or Amazon number is written in this file: settings and state live
encrypted, and this repository is public.
"""
import base64
import re
import threading
from datetime import datetime, timedelta, timezone

import amazon_inbound as _inbound_module
import amazon_pick_ticket as T
import amazon_planner as P
import amazon_proposal as M
import amazon_skus as K
import amazon_sync as Y

STATE = 'state'
SETTINGS = 'settings'
SNAPSHOT = 'snapshot'
LOG_MAX = 300

DEFAULT_SETTINGS = {
    'david': '',                 # who gets every proposal
    'approvers': [],             # whose reply can ship (lower case)
    'watchers': [],              # copied on every email the agent sends an approver (David's assistant)
    'transcal_to': [],           # Transcal's pick-ticket inbox
    'transcal_cc': [],           # copied on the Transcal email
    'transcal_reply_to': [],     # where Transcal's replies go (people, never the agent's own mailbox)
    'source_address': None,      # Amazon AddressInput for Transcal (name, addressLine1, city, ..., phoneNumber)
    'box_spec': {'length': 24, 'width': 18, 'height': 9, 'weight_lb': 25},
    'box_specs': [],             # [{'prefix', 'length', 'width', 'height', 'weight_lb'}]: cartons that differ by style
    'box_spec_confirmed': False, # until Transcal's real carton is known, the email says what was used
    'paused': False,             # True: nothing reaches Amazon or Transcal; dry runs and previews still work
    'expire_days': 3,            # an unanswered proposal is cancelled after this many days
    'planner': {},               # overrides for amazon_planner.DEFAULTS
}

_YES = re.compile(r'^\s*(yes|yep|yeah|y|ok|okay|approved?|go ahead|good to go|go|send it|send|confirm(ed)?|'
                  r'do it|ship it|sure|looks good|sounds good|perfect|great)\b', re.I)
_NO = re.compile(r'^\s*(no|nope|cancel|stop|hold|don\'?t|do not|kill it)\b', re.I)
# a style token always holds a digit, so "no thanks" can never read as a style
_STYLE = r'([A-Z]*\d[A-Z0-9]*)'
_DROP = re.compile(r'\b(?:drop|remove|skip|take\s+out|leave\s+out)\s+' + _STYLE + r'\b', re.I)
_CAP = re.compile(r'\b(?:only\s+)?(\d{1,4})\s*(?:cartons?|ctns?|boxes|box)\s+(?:of|for)\s+' + _STYLE + r'\b', re.I)
_REF = re.compile(r'\[ref\s+([A-Z0-9-]{4,20})\]', re.I)


def _now(now=None):
    return now or datetime.now(timezone.utc)


def _iso(dt):
    return dt.strftime('%Y-%m-%dT%H:%M:%SZ')


_NOT_A_NAME = {'yes', 'yep', 'yeah', 'y', 'ok', 'okay', 'no', 'nope', 'agent', 'amazon', 'sure', 'go', 'send',
               'drop', 'only', 'cancel', 'stop', 'hold', 'great', 'perfect', 'thanks', 'thank', 'approved',
               'approve', 'confirm', 'confirmed', 'please', 'hi', 'hey', 'hello', 'dear', 'team', 'all'}
_SALUTATION = re.compile(r'^\s*(?:hi|hey|hello|dear)?\s*([A-Za-z]+)\s*[,:!]', re.I)


def _for_someone_else(reply):
    """True when a reply opens by talking to a person ("Sam, don't process these yet"): the
    agent stays out of it instead of answering "I did not catch that"."""
    first = (reply or '').strip().splitlines()[0] if (reply or '').strip() else ''
    m = _SALUTATION.match(first)
    return bool(m) and m.group(1).lower() not in _NOT_A_NAME


def _new_text(text):
    """The reply itself, without the quoted thread below it."""
    out = []
    for line in str(text or '').splitlines():
        s = line.strip()
        if s.startswith('>'):
            break
        if re.match(r'^on .+ wrote:$', s, re.I) or re.match(r'^-{2,}\s*original message', s, re.I):
            break
        if re.match(r'^(from|sent|to|subject):\s', s, re.I) and out:
            break
        out.append(line)
    return '\n'.join(out).strip()


class Agent:
    def __init__(self, deps):
        self.d = dict(deps)
        self._lock = threading.RLock()
        self.inbound = self.d.get('inbound') or _inbound_module
        self.pull = self.d.get('pull') or Y.pull

    # ── state ──
    def settings(self):
        s = dict(DEFAULT_SETTINGS)
        s.update(self.d['store_get'](SETTINGS) or {})
        s['approvers'] = [str(a).strip().lower() for a in (s.get('approvers') or []) if str(a).strip()]
        return s

    def update_settings(self, changes):
        with self._lock:
            cur = dict(self.d['store_get'](SETTINGS) or {})
            for k, v in dict(changes or {}).items():
                if k in DEFAULT_SETTINGS:
                    cur[k] = v
            self.d['store_put'](SETTINGS, cur)
            return self.settings()

    def _state(self):
        st = self.d['store_get'](STATE) or {}
        st.setdefault('proposals', {})
        st.setdefault('current', None)
        st.setdefault('log', [])
        return st

    def _save(self, st):
        st['log'] = st['log'][-LOG_MAX:]
        self.d['store_put'](STATE, st)

    @staticmethod
    def _log(st, now, event, detail=''):
        st['log'].append({'at': _iso(now), 'event': event, 'detail': str(detail)[:500]})

    def status(self):
        st = self._state()
        cur = st['proposals'].get(st['current']) if st['current'] else None
        s = self.settings()
        return {'connected_to_amazon': self.d['client']() is not None,
                'paused': bool(s.get('paused')),
                'ready': self._missing(s) == [],
                'missing_settings': self._missing(s),
                'current': None if not cur else {k: cur.get(k) for k in ('id', 'status', 'created', 'totals', 'error')},
                'last_run': st.get('last_run'),
                'recent': st['log'][-15:]}

    @staticmethod
    def _missing(s):
        miss = []
        if not s.get('david'):
            miss.append('david')
        if not s.get('approvers'):
            miss.append('approvers')
        if not s.get('transcal_to'):
            miss.append('transcal_to')
        if not s.get('source_address'):
            miss.append('source_address')
        return miss

    @staticmethod
    def box_spec_for(s):
        """warehouse SKU -> the carton Amazon is told about: the longest matching prefix in
        box_specs (USPA PC ships in 28x18x12, July 2026), else box_spec."""
        specs = sorted((b for b in (s.get('box_specs') or []) if b.get('prefix')),
                       key=lambda b: -len(str(b['prefix'])))
        default = dict(s['box_spec'])

        def spec(warehouse_sku):
            sku = K.norm_sku(warehouse_sku)
            for b in specs:
                if sku.startswith(K.norm_sku(b['prefix'])):
                    return {k: b[k] for k in ('length', 'width', 'height', 'weight_lb')}
            return default
        return spec

    @staticmethod
    def _cartons_line(s, plan):
        """'24x18x9 in, 22 lb (USPA PC styles: 28x18x12 in, 22 lb).' for the cartons on this plan."""
        spec = Agent.box_spec_for(s)
        used = {}
        for c in plan['cartons']:
            b = spec(c.warehouse_sku)
            key = (b['length'], b['width'], b['height'], b['weight_lb'])
            used.setdefault(key, set()).add(K.base_of(c.warehouse_sku))
        if not used:
            return ''
        ordered = sorted(used.items(), key=lambda kv: -len(kv[1]))
        text = lambda k: f'{k[0]}x{k[1]}x{k[2]} in, {k[3]} lb'
        line = text(ordered[0][0])
        if len(ordered) > 1:
            line += ' (' + '; '.join(f"{', '.join(sorted(v))}: {text(k)}" for k, v in ordered[1:]) + ')'
        return line + '. From your last shipments. Tell me if Transcal\'s cartons are different.'

    # ── the daily run ──
    def run(self, now=None, dry_run=False, preview=False):
        """A run. dry_run: plan only (Amazon is read, nothing is set up or sent). preview (with
        dry_run): also build the email and attachments David would get, without sending them."""
        now = _now(now)
        with self._lock:
            st = self._state()
            s = self.settings()
            client = self.d['client']()
            if client is None:
                return self._finish(st, now, 'waiting', 'Amazon has not approved the connection yet', dry_run)
            if s.get('paused') and not dry_run:
                return self._finish(st, now, 'paused', 'the agent is paused: nothing goes to Amazon or Transcal')
            cur = st['proposals'].get(st['current']) if st['current'] else None
            if cur and cur['status'] == 'awaiting_ok' and not dry_run:
                age = now - datetime.strptime(cur['created'], '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
                if age < timedelta(days=int(s['expire_days'])):
                    return self._finish(st, now, 'waiting_for_david', f"proposal {cur['id']} is waiting for a reply")
                self._cancel_quietly(client, cur, st, now, 'expired', 'no reply in time')

            try:
                snap = self.pull(client)
            except Exception as e:                  # e.g. the Amazon keys were refused
                return self._finish(st, now, 'amazon_error', f'could not read Amazon: {e}', dry_run)
            if not dry_run:
                self.d['store_put'](SNAPSHOT, snap)
            plan = P.plan_shipment(Y.listings_from(snap), self.d['stock_rows'](), self.d['prepack_resolver'](),
                                   s.get('planner') or None)
            if snap.get('problems'):
                self._log(st, now, 'amazon_problems', '; '.join(snap['problems']))
            if not plan['cartons']:
                return self._finish(st, now, 'nothing_to_ship', f"{len(plan['skipped'])} styles checked, none need a shipment",
                                    dry_run, plan=plan)
            if dry_run:
                out = self._finish(st, now, 'dry_run', 'plan only, nothing set up or sent', True, plan=plan)
                if preview:
                    out['preview'] = self._preview(s, plan, now)
                return out
            missing = self._missing(s)
            if missing:
                return self._finish(st, now, 'not_configured', 'settings missing: ' + ', '.join(missing), plan=plan)
            return self._propose(client, st, s, plan, now)

    def _finish(self, st, now, status, detail, dry_run=False, plan=None):
        out = {'status': status, 'detail': detail}
        if plan is not None:
            out['totals'] = plan['totals']
            out['styles'] = [{k: x[k] for k in ('base', 'cartons', 'units', 'why')} for x in plan['styles']]
            out['held'] = plan.get('held') or []
        if not dry_run:
            st['last_run'] = {'at': _iso(now), 'status': status, 'detail': detail}
            self._log(st, now, 'run', f'{status}: {detail}')
            self._save(st)
        return out

    def _ref(self, st, now):
        stem = f'A{now.month:02d}{now.day:02d}'
        n = sum(1 for p in st['proposals'] if p.startswith(stem))
        return f'{stem}{chr(ord("a") + n % 26)}'

    def _propose(self, client, st, s, plan, now, note=None, replaces=None):
        ref = self._ref(st, now)
        prop = {'id': ref, 'status': 'awaiting_ok', 'created': _iso(now), 'totals': plan['totals'],
                'plan': _compact(plan), 'draft': None, 'error': None, 'replies': [], 'replaces': replaces}
        st['proposals'][ref] = prop
        st['current'] = ref
        spec = self.box_spec_for(s)
        try:
            draft = self.inbound.create_draft(client, f'Versa agent {ref}', s['source_address'], plan['cartons'],
                                              spec, self.inbound.ready_window_start(now),
                                              min_identical=P.min_cartons(s.get('planner')))
        except Exception as e:                      # Amazon would not set it up: tell David, keep nothing open
            prop.update(status='failed', error=str(e)[:500])
            st['current'] = None
            subject, html, _text = M.failure_email(plan, now, e, ref)
            self._notify(s, s['david'], subject, html,
                         [_attach(M.sku_list_filename(now), M.sku_list_xlsx(plan, self.d['meta_for']))])
            self._log(st, now, 'draft_failed', str(e))
            self._save(st)
            return {'status': 'draft_failed', 'detail': str(e)[:300], 'ref': ref}
        prop['draft'] = draft
        ticket = T.build_ticket(self.inbound.ticket_shipments(draft))
        subject, html, _text = self._proposal_email(s, plan, now, ref, draft, note)
        files = [_attach(M.sku_list_filename(now), M.sku_list_xlsx(plan, self.d['meta_for'])),
                 _attach(T.ticket_filename(now, f'Amazon draft {ref}'), ticket)]
        ok, detail = self._notify(s, s['david'], subject, html, files)
        prop['email'] = {'ok': ok, 'detail': str(detail)[:200]}
        if not ok:                                  # David never saw it: do not leave a draft waiting on him
            self._cancel_quietly(client, prop, st, now, 'failed', f'email to David failed: {detail}')
            self._save(st)
            return {'status': 'email_failed', 'ref': ref, 'detail': str(detail)[:300]}
        self._log(st, now, 'proposed', f"{ref}: {plan['totals']['cartons']} cartons, {plan['totals']['units']} units")
        self._save(st)
        return {'status': 'proposed', 'ref': ref, 'totals': plan['totals'], 'email': ok}

    def _proposal_email(self, s, plan, now, ref, draft, note=None):
        """The proposal email from a plan and its unconfirmed Amazon draft (draft None: a preview)."""
        fcs, costs, notes, extra = [], None, [], []
        if note:
            extra.append(note)
        if draft:
            for x in draft['shipments']:
                a = x.get('address') or {}
                fcs.append({'fc': x['fc'], 'city': a.get('city', ''), 'state': a.get('state', ''),
                            'cartons': len(x['cartons']), 'units': sum(sum(c.values()) for _w, c in x['cartons'])})
            costs = {'placement_fee': draft.get('placement_fee', 0), 'shipping': draft.get('shipping_cost', 0),
                     'warehouses': len(draft['shipments'])}
            spec = self.box_spec_for(s)

            def sent_as(style):
                b = spec(style)
                return f"{b['length']}x{b['width']}x{b['height']}"
            notes = M.amazon_notes(draft.get('warnings'), draft.get('box_names'), sent_as)
            if any(x.get('address_source') == 'missing' for x in draft['shipments']):
                notes.append('One Amazon warehouse is new to me. Its street address will come off the box labels.')
        else:
            extra.append('Preview only. Amazon has not been asked for warehouses or prices yet.')
        expires = now + timedelta(days=int(s.get('expire_days') or 3))
        return M.proposal_email(plan, now, fcs=fcs or None, ref=ref, extra=extra, costs=costs, notes=notes,
                                meta_for=self.d['meta_for'],
                                cartons_line=None if s.get('box_spec_confirmed') else self._cartons_line(s, plan),
                                expires=expires if draft else None)

    def _preview(self, s, plan, now):
        """What David would get, built from a dry run: the email, the SKU list, a draft pick ticket
        (the warehouses stay unknown until Amazon is asked) and the Transcal email. Nothing is sent."""
        subject, html, text = self._proposal_email(s, plan, now, 'PREVIEW', None)
        pseudo = {'shipments': [{'shipment_id': 'preview', 'fc': 'TBD', 'address_source': 'preview',
                                 'address': {'line1': 'Amazon picks the warehouse after the OK', 'line2': '',
                                             'city': 'TBD', 'state': 'TBD', 'zip': 'TBD'},
                                 'cartons': [[c.warehouse_sku, c.contents] for c in plan['cartons']]}]}
        ticket = T.build_ticket(self.inbound.ticket_shipments(pseudo))
        prepacks_only = all(not K.split_sku(c.warehouse_sku).size for c in plan['cartons'])
        return {'subject': subject, 'html': html, 'text': text,
                'transcal_subject': f"Original Brands - Amazon Shipment {plan['totals']['units']} pieces",
                'transcal_html': _transcal_body(prepacks_only),
                'files': [_attach(M.sku_list_filename(now), M.sku_list_xlsx(plan, self.d['meta_for'])),
                          _attach(T.ticket_filename(now, 'Amazon preview'), ticket)]}

    def cancel_current(self, now=None, why='cancelled by an admin'):
        """Cancel the proposal waiting for an answer, and its draft at Amazon. Never ships anything."""
        now = _now(now)
        with self._lock:
            st = self._state()
            cur = st['proposals'].get(st['current']) if st['current'] else None
            if not cur or cur['status'] != 'awaiting_ok':
                return {'status': 'nothing_to_cancel'}
            self._cancel_quietly(self.d['client'](), cur, st, now, 'cancelled', why)
            self._save(st)
            return {'status': 'cancelled', 'ref': cur['id']}

    def _email(self, to, subject, html, attachments=None, cc=None, reply_to=None):
        if not to:
            return False, 'no recipient set'
        if reply_to:
            return self.d['send_email'](to, subject, html, attachments or [], cc=cc, reply_to=reply_to)
        return self.d['send_email'](to, subject, html, attachments or [], cc=cc)

    def _notify(self, s, to, subject, html, attachments=None):
        """An email to David (or another approver), with the watchers copied so his assistant
        sees every proposal and every answer. Replies still come back to the agent's mailbox."""
        me = str(to or '').strip().lower()
        cc = [w for w in (s.get('watchers') or []) if str(w).strip() and str(w).strip().lower() != me]
        return self._email(to, subject, html, attachments, cc=cc or None)

    def _cancel_quietly(self, client, prop, st, now, status, why):
        try:
            if prop.get('draft') and client is not None:
                self.inbound.cancel_draft(client, prop['draft']['inbound_plan_id'])
        except Exception as e:
            why += f' (cancel at Amazon failed: {e})'
        prop['status'] = status
        if st.get('current') == prop['id']:
            st['current'] = None
        self._log(st, now, status, f"{prop['id']}: {why}")

    # ── David's reply ──
    def handle_reply(self, sender, subject, text, now=None):
        now = _now(now)
        with self._lock:
            st = self._state()
            s = self.settings()
            who = str(sender or '').strip().lower()
            if who not in s['approvers']:
                self._log(st, now, 'reply_ignored', f'{who} is not an approver')
                self._save(st)
                return {'status': 'ignored', 'detail': 'sender is not an approver'}
            reply = _new_text(text)
            if _for_someone_else(reply):            # "Sam, don't process these yet": not for the agent
                self._log(st, now, 'reply_not_for_agent', f'{who}: {reply[:80]}')
                self._save(st)
                return {'status': 'not_for_agent'}
            if s.get('paused'):
                self._log(st, now, 'reply_while_paused', f'{who}: {reply[:80]}')
                self._save(st)
                self._notify(s, who, f'Re: {subject}', '<p>The Amazon agent is paused right now, so nothing was done. '
                                                    'Nothing goes to Amazon or Transcal until it is switched back on.</p>')
                return {'status': 'paused'}
            m = _REF.search(subject or '')
            ref = m.group(1) if m else st.get('current')
            prop = st['proposals'].get(ref) if ref else None
            if not prop:
                self._notify(s, who, f'Re: {subject}', '<p>There is no Amazon shipment waiting for an answer right now.</p>')
                return {'status': 'no_proposal'}
            prop['replies'].append({'at': _iso(now), 'from': who, 'text': reply[:500]})
            if prop['status'] != 'awaiting_ok':
                self._save(st)
                self._notify(s, who, f'Re: {subject}', f"<p>Shipment {prop['id']} is already {prop['status'].replace('_', ' ')}. "
                                                    'Nothing else was done.</p>')
                return {'status': 'not_waiting', 'ref': prop['id']}
            client = self.d['client']()
            first = reply.splitlines()[0] if reply else ''
            drops = {K.norm_sku(x) for x in _DROP.findall(reply)}
            caps = {K.norm_sku(b): int(n) for n, b in _CAP.findall(reply)}
            if drops or caps:
                return self._change(client, st, s, prop, drops, caps, now, subject)
            if _YES.match(first):
                return self._confirm(client, st, s, prop, now, subject)
            if _NO.match(first):
                self._cancel_quietly(client, prop, st, now, 'cancelled', f'{who} said no')
                self._save(st)
                self._notify(s, who, f'Re: {subject}', '<p>Cancelled. Nothing was sent to Amazon or Transcal.</p>')
                return {'status': 'cancelled', 'ref': prop['id']}
            self._log(st, now, 'reply_not_understood', f'{who}: {reply[:80]}')
            self._save(st)
            self._notify(s, who, f'Re: {subject}', '<p>I did not catch that. Reply YES to send it as it is, NO to cancel, '
                                               'or tell me what to change, for example "drop AMNASU207SLS" or '
                                               '"only 5 cartons of AMUSCD179RFB".</p>')
            return {'status': 'not_understood', 'ref': prop['id']}

    def _confirm(self, client, st, s, prop, now, subject):
        if client is None:
            return {'status': 'error', 'detail': 'not connected to Amazon'}
        draft = prop['draft']
        broken = _breaks_rules(draft)
        if broken:                                  # $0 placement and UPS only, even on a YES (David, Dec 1 2026)
            self._cancel_quietly(client, prop, st, now, 'refused', broken)
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}',
                         f'<p>Nothing was confirmed. This draft {_esc(broken)}, and your rule is UPS only with a $0 '
                         'placement fee. I cancelled it at Amazon. The next run sends a new proposal.</p>')
            return {'status': 'refused', 'ref': prop['id'], 'detail': broken}
        try:
            done = self.inbound.confirm_draft(client, draft)
        except Exception as e:
            prop.update(status='failed', error=str(e)[:500])
            st['current'] = None
            self._log(st, now, 'confirm_failed', f"{prop['id']}: {e}")
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}', f'<p>Amazon would not confirm the shipment: {_esc(str(e))}</p>'
                                                          '<p>Nothing was sent to Transcal. Please check Send to Amazon in Seller Central.</p>')
            return {'status': 'confirm_failed', 'detail': str(e)[:300]}
        prop['status'] = 'confirmed'
        prop['confirmed'] = {'shipments': [{k: x[k] for k in ('shipment_id', 'confirmation_id', 'fc', 'boxes', 'address_source')}
                                           for x in done['shipments']], 'at': _iso(now)}
        ticket = T.build_ticket(self.inbound.ticket_shipments(draft, done))
        units = prop['totals']['units']
        ids = ', '.join(f"{x['confirmation_id']} ({x['fc']})" for x in done['shipments'])
        files = [_attach(T.ticket_filename(now, f"Amazon ({len(done['shipments'])} FBA)"), ticket)]
        files += [_attach(f"{x['confirmation_id']} box labels.pdf", x['labels_pdf']) for x in done['shipments']]
        packing_list = getattr(self.inbound, 'packing_list_csv', _inbound_module.packing_list_csv)
        no_list = []
        for x in done['shipments']:
            data = packing_list(x)
            if data:
                files.append(_attach(f"{x['confirmation_id']}.csv", data))
            else:
                no_list.append(x['confirmation_id'])
        prepacks_only = all(not K.split_sku(wh).size for x in draft['shipments'] for wh, _c in x['cartons'])
        reply_to = [a for a in (s.get('transcal_reply_to') or [s['david']] + list(s.get('watchers') or [])) if a]
        ok, detail = self._email(s['transcal_to'], f'Original Brands - Amazon Shipment {units} pieces',
                                 _transcal_body(prepacks_only), files, cc=s.get('transcal_cc') or None, reply_to=reply_to)
        prop['status'] = 'sent' if ok else 'confirmed'
        st['current'] = None
        self._log(st, now, 'sent_to_transcal' if ok else 'transcal_email_failed', f"{prop['id']}: {ids} {detail}")
        self._save(st)
        note = ('<p>Done. Amazon confirmed the shipment and Transcal has the pick ticket and box labels.</p>' if ok else
                f'<p>Amazon confirmed the shipment, but the email to Transcal failed ({_esc(str(detail))}). '
                'The ticket and labels are attached so you can forward them.</p>')
        if no_list:
            note += (f"<p>Amazon did not return the box list for {_esc(', '.join(no_list))}, so no packing list went with "
                     'it. It can be downloaded from Send to Amazon in Seller Central.</p>')
        self._notify(s, s['david'], f'Re: {subject}', note + f'<p>FBA shipments: {_esc(ids)}.</p>', files if not ok else files[:1])
        return {'status': prop['status'], 'ref': prop['id'], 'shipments': ids}

    def _change(self, client, st, s, prop, drops, caps, now, subject):
        plan = _expand(prop['plan'])
        bases = {x['base'] for x in plan['styles']}

        def resolve(token):
            """Exact style, or the one style on this shipment that ends with what David typed."""
            if token in bases:
                return token
            hits = [b for b in bases if b.endswith(token)]
            return hits[0] if len(hits) == 1 else token
        drops = {resolve(t) for t in drops}
        caps = {resolve(t): n for t, n in caps.items()}
        unknown = sorted((drops | set(caps)) - bases)
        if unknown:
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}', f"<p>{_esc(', '.join(unknown))} is not on this shipment. "
                                                          'Nothing was changed.</p>')
            return {'status': 'not_on_shipment', 'unknown': unknown}
        minimum = P.min_cartons(s.get('planner'))
        before = {x['base']: x['cartons'] for x in plan['styles']}
        new_plan, kept = _trim(plan, drops, caps, minimum)
        self._cancel_quietly(client, prop, st, now, 'replaced', 'David asked for changes')
        changes = [f'dropped {b}' for b in sorted(drops)]
        for b, n in sorted(caps.items()):
            got = kept.get(b, 0)
            if n >= before.get(b, 0):
                changes.append(f'{b} stays at {got} cartons')
            elif got == n:
                changes.append(f'{b} cut to {n} cartons')
            elif not got:
                changes.append(f'{b} left out, because {n} cartons is under the {minimum} identical cartons Amazon '
                               'needs for a $0 placement fee')
            else:
                changes.append(f'{b} cut to {got} cartons, the closest to {n} that keeps {minimum} or more of each '
                               'carton type for a $0 placement fee')
        if not new_plan['cartons']:
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}', f"<p>{_esc('; '.join(changes))}. That leaves nothing to ship, "
                                                          'so the shipment is cancelled.</p>')
            return {'status': 'cancelled', 'ref': prop['id']}
        return self._propose(client, st, s, new_plan, now, note='Updated as you asked: ' + '; '.join(changes) + '.',
                             replaces=prop['id'])


# ── helpers ──────────────────────────────────────────────────────────────────
def _esc(text):
    import html
    return html.escape(str(text))


def _breaks_rules(draft):
    """'' when a draft keeps David's shipping rules ($0 placement, UPS only), else what breaks them.
    Drafts made before Dec 1 2026 could carry a placement fee."""
    fee = float((draft or {}).get('placement_fee') or 0)
    if fee > _inbound_module.FREE:
        return f'has a ${fee:,.2f} placement fee'
    other = sorted({str(x.get('carrier') or '?') for x in (draft or {}).get('shipments') or []
                    if not _inbound_module.is_ups(x.get('carrier') or 'UPS')})
    if other:
        return 'ships with ' + ', '.join(other) + ' instead of UPS'
    return ''


def _attach(filename, data):
    return {'filename': filename, 'content': base64.b64encode(data).decode('ascii')}


def _transcal_body(prepacks_only):
    """The Transcal email in the words Transcal already gets from the office (the Nov 17 2026
    shipment email), so nothing about it looks new to them."""
    lines = ['Hi Transcal,', 'Please see the attached new shipment for Amazon.',
             'Please prep the cartons to include both FBA and shipping labels.',
             'No individual unit preparation is required!']
    if prepacks_only:
        lines.append('Please note this shipment is only prepacked units.')
    lines.append('Let us know if you need us to schedule a wally pickup once this is ready.')
    return ''.join(f'<p>{_esc(x)}</p>' for x in lines) + '<p>Thanks,<br>Versa Amazon team</p>'


def _compact(plan):
    """A plan that survives JSON: cartons as [warehouse SKU, contents]."""
    return {'styles': plan['styles'], 'totals': plan['totals'], 'held': plan.get('held') or [],
            'cartons': [[c.warehouse_sku, c.contents] for c in plan['cartons']]}


def _expand(compact):
    return {'styles': compact['styles'], 'totals': compact['totals'], 'held': compact.get('held') or [],
            'cartons': [T.Carton(w, c) for w, c in compact['cartons']], 'skipped': []}


def _trim(plan, drops, caps, minimum=1):
    """(plan, {style: cartons kept}): the plan without dropped styles, and capped styles cut to
    about N cartons. Prepacks are kept first, then the sizes with the fewest days left at Amazon,
    and every carton type kept keeps at least `minimum` identical cartons (Amazon's $0 split), so
    a cut can land under N, or leave the style out."""
    days_of = {(st['base'], ln['amazon_sku']): ln.get('days_left') for st in plan['styles'] for ln in st['lines']}
    keep, count, kept = [], {}, {}
    by_base = {}
    for c in plan['cartons']:
        base = K.split_sku(c.warehouse_sku).base
        by_base.setdefault(base, []).append(c)
    for base, cs in by_base.items():
        if base in drops:
            continue
        cs = sorted(cs, key=lambda c: (not c.is_prepack, c.warehouse_sku))
        if base in caps:
            types, order = {}, []
            for c in cs:
                key = tuple(sorted(c.contents.items()))
                if key not in types:
                    types[key] = []
                    order.append(key)
                types[key].append(c)

            def urgency(key, base=base, types=types):
                days = [days_of.get((base, m)) for m, _q in key]
                days = [d for d in days if d is not None]
                return (not types[key][0].is_prepack, min(days) if days else 10 ** 6, key)
            order.sort(key=urgency)
            counts = P.fit_cartons([len(types[key]) for key in order], max(0, caps[base]), minimum)
            cs = [c for key, n in zip(order, counts) for c in types[key][:n]]
        kept[base] = len(cs)
        if not cs:
            continue
        keep += cs
        count[base] = cs
    styles = []
    for st in plan['styles']:
        cs = count.get(st['base'])
        if not cs:
            continue
        info = {(ln['warehouse_sku'], ln['amazon_sku']): ln for ln in st['lines']}
        lines = {}
        for c in cs:
            for m, q in c.contents.items():
                key = (c.warehouse_sku, m)
                ln = lines.setdefault(key, dict(info.get(key) or {'warehouse_sku': c.warehouse_sku, 'amazon_sku': m,
                                                                   'size': K.split_sku(m).size,
                                                                   'kind': 'prepack' if c.is_prepack else 'single'},
                                                 units=0, cartons=0))
                ln['units'] += q
        for c in cs:                                  # a prepack carton counts once per line it feeds
            for m in c.contents:
                lines[(c.warehouse_sku, m)]['cartons'] += 1
        new = dict(st)
        new['lines'] = sorted(lines.values(), key=lambda ln: (ln['kind'] != 'prepack', K.size_rank(ln['size'])))
        new['cartons'] = len(cs)
        new['prepack_cartons'] = sum(1 for c in cs if c.is_prepack)
        new['single_cartons'] = new['cartons'] - new['prepack_cartons']
        new['units'] = sum(c.units for c in cs)
        styles.append(new)
    return ({'styles': styles, 'cartons': keep, 'skipped': [], 'held': plan.get('held') or [],
             'totals': {'styles': len(styles), 'cartons': len(keep), 'units': sum(c.units for c in keep)}}, kept)

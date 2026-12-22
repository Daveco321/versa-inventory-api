"""
amazon_agent.py: the Amazon agent. On Monday mornings (ship_days: one shipment a week, so
Transcal gets fewer pick tickets, David, Dec 14 2026) it reads Amazon and Transcal, works out what
Amazon needs, sets up an UNCONFIRMED Amazon draft and emails David the plan with the Amazon SKU
list and the Transcal pick ticket attached. It never ships on its own (David, Nov 23 2026): only an
approver's reply does anything.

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
                                     type keeps 5 or more; under 5, they go in the leftover shipment)
    no leftovers                     the same, without the leftover shipment (no placement fee at all)
    anything else                    a short note on what it can do

Shipping rules (David, Dec 1 2026): UPS only and a $0 placement fee. The planner sends 5+
identical cartons of every carton type, amazon_inbound only takes Amazon's $0 placement and its
partnered UPS quotes, and a YES on a draft that has a fee or another carrier is refused. The one
exception: what Transcal has fewer than 5 cartons of goes in a second, LEFTOVER draft that may pay
a placement fee (cheapest total, still UPS), so the email shows which shipment pays and which not.

deps (a dict, so the server and the tests wire different things):
    client()             SpApiClient, or None while Amazon has not approved the app
    store_get(name)      / store_put(name, obj): encrypted state under inventory/amazon/
    stock_rows()         [amazon_planner.StockRow]: AM rows at Transcal with what is held for others
    prepack_resolver()   -> function(base) -> carton ratio (one rules snapshot per run)
    meta_for(base)       -> {'brand', 'color', 'fit', 'fabrication'}
    send_email(to, subject, html, attachments, cc=None) -> (ok, detail)
    pull(client)         optional, default amazon_sync.pull
    inbound              optional, default the amazon_inbound module (tests pass a fake)
    nj_stock()           {'rows': [(SKU, NJ units)], 'synced_at'}: the platform's NJ stock, for the daily
                         FBM stock update (fbm_update, Dec 22 2026; the rules are in amazon_fbm.py)

Every email to David is copied to the watchers (his Amazon assistant). The Transcal email uses the
office's own wording, carries ONE pick ticket for the whole shipment (both Amazon plans, Dec 14
2026), the box labels and Amazon's packing lists, and Transcal's replies go to David and the
watchers (Nov 30 2026).

No email address, account id or Amazon number is written in this file: settings and state live
encrypted, and this repository is public.
"""
import base64
import json
import re
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import amazon_fbm as FB
import amazon_finance as F
import amazon_inbound as _inbound_module
import amazon_pick_ticket as T
import amazon_planner as P
import amazon_production as AP
import amazon_profit as PF
import amazon_reports as R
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
    'transcal_reply_to': [],     # where Transcal's replies go (people; the agent's own mailbox is added in code)
    'transcal_follow_up': True,  # chase Transcal when a shipment email has no answer after 3 business days
    'transcal_signature': '',    # signature lines under "Thanks," in the Transcal email (David's; kept in settings)
    'source_address': None,      # Amazon AddressInput for Transcal (name, addressLine1, city, ..., phoneNumber)
    'box_spec': {'length': 24, 'width': 18, 'height': 9, 'weight_lb': 25},
    'box_specs': [],             # [{'prefix', 'length', 'width', 'height', 'weight_lb'}]: cartons that differ by style
    'box_spec_confirmed': False, # until Transcal's real carton is known, the email says what was used
    'paused': False,             # True: nothing reaches Amazon or Transcal; dry runs and previews still work
    'expire_days': 3,            # an unanswered proposal is cancelled after this many days
    'ship_days': [0],            # the morning run plans a shipment on these weekdays only (0 = Monday, New
                                 # York): one shipment a week, fewer pick tickets for Transcal (David, Dec 14
                                 # 2026). Empty: every weekday. An admin's run (force) goes any day.
    'planner': {},               # overrides for amazon_planner.DEFAULTS
    'production_weekly': True,   # the weekly MORE / LESS production check to David and the watchers
    'production_day': 0,         # Monday (New York)
    'production_hour': 8,        # from 8am New York
    'production_rules': {},      # overrides for amazon_production.DEFAULTS
    'production_adds': [],       # production David asks for by hand (amazon_production.manual_adds), Dec 3 2026
    'profit_daily': False,       # the daily profit email (Dec 3 2026): on once David has seen a preview
    'profit_to': [],             # who gets it; nobody is copied (the watchers do not see profit)
    'profit_hour': 11,           # from 11am New York, every day, for yesterday only (Pacific, like Seller Central)
    'seller_id': '',             # Amazon's merchant token: a listing cannot be changed without it. Kept here
                                 # (encrypted), never in code
    'fbm_daily': False,          # the daily FBM stock update from NJ (Dec 22 2026): on once David has seen a preview
    'fbm_hour': 10,              # from 10am New York, every day of the week
    'fbm_rules': {},             # overrides for amazon_fbm.DEFAULTS
}
SALES_MONTHS = 'sales_months'    # {'months': {'YYYY-MM': {seller SKU: units}}, 'fetched': {'YYYY-MM': iso}}
ASIN_PARENTS = 'asin_parents'    # {ASIN: parent ASIN, '' for a standalone listing}
PRODUCTION_PREVIEW = 'production_preview'   # the last dry run of the production check (email + sheet)
MONTH_REPORT = 'month_report'    # the last monthly Amazon report built (David's MRP tab, from Amazon's own data)
PROFIT_PREVIEW = 'profit_preview'   # the last daily profit email built (html and totals), for an admin's look
FEE_PREVIEW = 'fee_preview'      # Amazon's fee preview per FBA SKU, kept a day ({'at', 'fees'})
FBM_LAST = 'fbm_last'            # the last FBM stock update or its preview: every FBM listing, NJ's number and Amazon's

# A reply's first line is a YES or a NO only when every word on it says so (Dec 2 2026 audit: "Ok
# let me check first", "Send me the SKU list" and "OK, cancel it" each confirmed a
# shipment). Anything else gets the "I did not catch that" answer and nothing happens.
_YES_WORDS = {'yes', 'yep', 'yeah', 'yup', 'y', 'ok', 'okay', 'k', 'approved', 'approve', 'go', 'ahead', 'good', 'to',
              'proceed', 'send', 'it', 'confirm', 'confirmed', 'do', 'ship', 'sure', 'looks', 'sounds', 'perfect',
              'great', 'please', 'pls', 'thanks', 'thank', 'you', 'your', 'youre', 'are', 'all', 'set', 'fine', 'lets',
              'absolutely', 'correct', 'agreed', 'for', 'is', 'that', 'this', 'one', 'and'}
_YES_STRONG = {'yes', 'yep', 'yeah', 'yup', 'y', 'ok', 'okay', 'k', 'approved', 'approve', 'go', 'proceed', 'send',
               'confirm', 'confirmed', 'do', 'ship', 'sure', 'perfect', 'great', 'good', 'absolutely', 'correct',
               'agreed'}
_NO_WORDS = {'no', 'nope', 'nah', 'cancel', 'cancelled', 'canceled', 'stop', 'dont', 'do', 'not', 'send', 'ship', 'it',
             'kill', 'hold', 'off', 'please', 'pls', 'thanks', 'thank', 'you', 'this', 'one', 'shipment', 'the'}
_NO_STRONG = {'no', 'nope', 'nah', 'cancel', 'cancelled', 'canceled', 'stop', 'dont', 'not', 'kill', 'hold'}


def _words(line):
    t = str(line or '').lower().replace('\u2019', "'")
    t = re.sub(r"(\w)'(\w)", r'\1\2', t)                   # don't -> dont, you're -> youre
    return re.findall(r'[a-z]+', t)


def _is_yes(line):
    """David's own YES ("yes your good to proceed", "Yes", "ok send it"), and nothing with more in it."""
    w = set(_words(line))
    return bool(w) and w <= _YES_WORDS and bool(w & _YES_STRONG) and not (w & _NO_STRONG)


def _is_no(line):
    w = set(_words(line))
    return bool(w) and w <= _NO_WORDS and bool(w & _NO_STRONG)


class AgentBusy(RuntimeError):
    """Another server worker held the agent longer than this call would wait."""


# a style token always holds a digit, so "no thanks" can never read as a style
_STYLE = r'([A-Z]*\d[A-Z0-9]*)'
_DROP = re.compile(r'\b(?:drop|remove|skip|take\s+out|leave\s+out)\s+' + _STYLE + r'\b', re.I)
_CAP = re.compile(r'\b(?:only\s+)?(\d{1,4})\s*(?:cartons?|ctns?|boxes|box)\s+(?:of|for)\s+' + _STYLE + r'\b', re.I)
_NO_LEFTOVERS = re.compile(r'\b(?:no|not|drop|skip|remove|cancel|without|leave\s+out|take\s+out)\s+(?:the\s+)?'
                           r'left\s*overs?\b', re.I)
_REF = re.compile(r'\[ref\s+([A-Z0-9-]{4,20})\]', re.I)
# The Transcal shipment email and every reply on it ("RE: [External] Original Brands - Amazon
# Shipment 720 pieces"). Those threads are for people: never a YES, a NO or a change.
_TRANSCAL_SUBJECT = re.compile(r'Amazon Shipment (\d+) pieces', re.I)
FOLLOW_UP_DAYS = 3                   # business days without an answer from Transcal (David, Dec 1 2026)


def transcal_thread(subject):
    return bool(_TRANSCAL_SUBJECT.search(str(subject or '')))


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
        self._tls = threading.local()
        self.inbound = self.d.get('inbound') or _inbound_module
        self.pull = self.d.get('pull') or Y.pull

    @contextmanager
    def _exclusive(self, wait=600.0):
        """Every server worker shares the agent's state (Dec 2 2026 audit: two approvers' YES on
        two workers could both confirm and email Transcal twice). The in-process lock, plus a lease in
        the store (dep 'lease') so only one worker at a time changes anything."""
        with self._lock:
            depth = getattr(self._tls, 'depth', 0)
            lease = self.d.get('lease') if depth == 0 else None
            if lease is not None and not lease.acquire(wait):
                raise AgentBusy('another server worker is busy with the Amazon agent')
            self._tls.depth = depth + 1
            try:
                yield
            finally:
                self._tls.depth = depth
                if lease is not None:
                    try:
                        lease.release()
                    except Exception:
                        pass

    # ── state ──
    def settings(self):
        s = dict(DEFAULT_SETTINGS)
        s.update(self.d['store_get'](SETTINGS) or {})
        s['approvers'] = [str(a).strip().lower() for a in (s.get('approvers') or []) if str(a).strip()]
        return s

    def update_settings(self, changes):
        with self._exclusive(120):
            cur = dict(self.d['store_get'](SETTINGS) or {})
            for k, v in dict(changes or {}).items():
                if k in DEFAULT_SETTINGS:
                    cur[k] = _typed_setting(k, v, DEFAULT_SETTINGS[k])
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
        follow = []                                 # the Transcal emails being tracked, newest first
        for p in st['proposals'].values():
            for e in p.get('transcal_mails') or []:
                due = None
                if not (e.get('replied_at') or e.get('closed')):
                    base = e['followups'][-1] if e.get('followups') else e['sent_at']
                    due = _iso(_add_business_days(_parse(base), FOLLOW_UP_DAYS))
                follow.append({'ref': p['id'], 'subject': e.get('subject'), 'sent_at': e.get('sent_at'),
                               'replied_at': e.get('replied_at'), 'followups': e.get('followups') or [],
                               'david_told_at': e.get('david_told_at'), 'replies_visible': e.get('replies_visible', True),
                               'next_step_due': due})
        follow.sort(key=lambda x: x['sent_at'] or '', reverse=True)
        return {'connected_to_amazon': self.d['client']() is not None,
                'paused': bool(s.get('paused')),
                'ready': self._missing(s) == [],
                'missing_settings': self._missing(s),
                'current': None if not cur else {k: cur.get(k) for k in ('id', 'status', 'created', 'totals', 'error')},
                'last_run': st.get('last_run'),
                'transcal_follow_up': bool(s.get('transcal_follow_up', True)),
                'transcal_emails': follow[:20],
                'fbm': dict({k: (st.get('fbm') or {}).get(k) for k in ('day', 'at', 'tried')},
                            daily=bool(s.get('fbm_daily')), seller_id_set=bool(s.get('seller_id'))),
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
        for c in _all_cartons(plan):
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
    def run(self, now=None, dry_run=False, preview=False, force=False, note=None, replaces=None):
        """A run. dry_run: plan only (Amazon is read, nothing is set up or sent). preview (with
        dry_run): also build the email and attachments David would get, without sending them.
        force: an admin's run, any day of the week (the morning run only plans on ship_days).
        note / replaces: an admin's run says in the email why it came (e.g. the proposal it replaces)."""
        now = _now(now)
        with self._exclusive(900):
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
            if not dry_run and not force and not _ship_day(s, now):
                return self._finish(st, now, 'not_a_ship_day', f'shipments are planned on {_ship_days_text(s)}')

            try:
                snap = self.pull(client)
            except Exception as e:                  # e.g. the Amazon keys were refused
                return self._finish(st, now, 'amazon_error', f'could not read Amazon: {e}', dry_run)
            if not dry_run:
                self.d['store_put'](SNAPSHOT, snap)
            rows = self._less_on_tickets(st, list(self.d['stock_rows']()), now)
            plan = P.plan_shipment(Y.listings_from(snap), rows, self.d['prepack_resolver'](),
                                   s.get('planner') or None, best_month=self._best_months(now),
                                   history=self._history(now), month=AP.ym(_ny(now).date()))
            if snap.get('problems'):
                self._log(st, now, 'amazon_problems', '; '.join(snap['problems']))
            if not _all_cartons(plan):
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
            return self._propose(client, st, s, plan, now, note=(str(note).strip()[:600] or None) if note else None,
                                 replaces=(str(replaces).strip()[:20] or None) if replaces else None)

    def _finish(self, st, now, status, detail, dry_run=False, plan=None):
        out = {'status': status, 'detail': detail}
        if plan is not None:
            out['totals'] = plan['totals']
            out['styles'] = [{k: x[k] for k in ('base', 'cartons', 'units', 'why')} for x in plan['styles']]
            out['held'] = plan.get('held') or []
            left = plan.get('leftovers') or []
            out['leftovers'] = {'cartons': len(left), 'units': sum(c.units for c in left)}
        if not dry_run:
            st['last_run'] = {'at': _iso(now), 'status': status, 'detail': detail}
            self._log(st, now, 'run', f'{status}: {detail}')
            self._save(st)
        return out

    def _ref(self, st, now):
        """A1202a, A1202b ... never one already used (Dec 2 2026 audit: the 27th of a date, or the same
        date a year later, overwrote an old proposal)."""
        stem = f'A{now.month:02d}{now.day:02d}'
        letters = 'abcdefghijklmnopqrstuvwxyz'
        n = 0
        while True:
            tail = letters[n % 26] if n < 26 else letters[n // 26 - 1] + letters[n % 26]
            if f'{stem}{tail}' not in st['proposals']:
                return f'{stem}{tail}'
            n += 1

    def _less_on_tickets(self, st, rows, now):
        """Transcal's stock rows less what pick tickets Transcal already has still have to pick (Dec 2
        2026 audit: the next run could plan the same cartons again). A ticket's units come off until
        Transcal's count shows them gone, or 21 days, whichever is first."""
        stock = {K.norm_sku(r.sku): int(r.transcal or 0) for r in rows}
        owed = {}
        for p in st['proposals'].values():
            units, at = p.get('ticket_units') or {}, p.get('ticket_stock') or {}
            if not units or p.get('status') not in ('sent', 'confirmed', 'needs_files'):
                continue
            when = _parse((p.get('confirmed') or {}).get('at') or p['created'])
            if now - when > timedelta(days=21):
                continue
            for wh, n in units.items():
                picked = max(0, int(at.get(wh, stock.get(wh, 0))) - stock.get(wh, 0))
                if int(n) - picked > 0:
                    owed[wh] = owed.get(wh, 0) + int(n) - picked
        if not owed:
            return rows
        return [P.StockRow(r.sku, max(0, int(r.transcal or 0) - owed.get(K.norm_sku(r.sku), 0)), r.hold) for r in rows]

    def _propose(self, client, st, s, plan, now, note=None, replaces=None):
        """Up to two unconfirmed Amazon drafts, then one email to David: the $0 placement shipment
        (5+ identical cartons of every type) and, apart from it, the leftovers Transcal has fewer
        than 5 cartons of, which may pay a placement fee (David, Dec 1 2026)."""
        ref = self._ref(st, now)
        prop = {'id': ref, 'status': 'awaiting_ok', 'created': _iso(now), 'totals': plan['totals'],
                'plan': _compact(plan), 'drafts': [], 'error': None, 'replies': [], 'replaces': replaces}
        st['proposals'][ref] = prop
        st['current'] = ref
        spec = self.box_spec_for(s)
        ready = self.inbound.ready_window_start(now)
        notes = [note] if note else []
        try:
            draft, plan = self._create(client, s, plan, 'cartons', f'Versa agent {ref}', spec, ready, notes,
                                       min_identical=P.min_cartons(s.get('planner')))
            if draft:
                prop['drafts'].append(draft)
            if plan.get('leftovers'):
                try:
                    draft, plan = self._create(client, s, plan, 'leftovers', f'Versa agent {ref} leftovers', spec, ready,
                                               notes, min_identical=1, free_only=False)
                    if draft:
                        prop['drafts'].append(draft)
                except Exception as e:
                    if not prop['drafts']:
                        raise
                    plan, _kept, _moved = _trim(plan, set(), {}, no_leftovers=True)   # the $0 shipment still goes
                    notes.append('The leftover shipment could not be set up at Amazon, so this is only the '
                                 f'shipment with no placement fee. Amazon said: {M.amazon_reason(e)}')
                    self._log(st, now, 'leftovers_failed', str(e))
            if not prop['drafts']:
                raise _inbound_module.InboundError('plan', 'Amazon would not take any of the cartons')
            prop.update(plan=_compact(plan), totals=plan['totals'])
        except Exception as e:                      # Amazon would not set it up: tell David, keep nothing open
            for d in prop['drafts']:
                try:
                    self.inbound.cancel_draft(client, d['inbound_plan_id'])
                except Exception:
                    pass
            prop.update(status='failed', error=str(e)[:500], drafts=[])
            st['current'] = None
            subject, html, _text = M.failure_email(plan, now, e, ref)
            self._notify(s, s['david'], subject, html,
                         [_attach(M.sku_list_filename(now), M.sku_list_xlsx(plan, self.d['meta_for']))])
            self._log(st, now, 'draft_failed', str(e))
            st['last_run'] = {'at': _iso(now), 'status': 'draft_failed', 'detail': str(e)[:200]}
            self._save(st)
            return {'status': 'draft_failed', 'detail': str(e)[:300], 'ref': ref}
        drafts = prop['drafts']
        subject, html, _text = self._proposal_email(s, plan, now, ref, drafts, ' '.join(notes) or None)
        prop['subject'] = subject
        files = [_attach(M.sku_list_filename(now), M.sku_list_xlsx(plan, self.d['meta_for']))]
        # one pick ticket for the whole shipment, both Amazon plans on it, as Transcal will get it
        # (David, Dec 14 2026: "combine shipments as that would be less pick tickets for my warehouse")
        t_ships = [sh for d in drafts for sh in self.inbound.ticket_shipments(d)]
        files.append(_attach(T.ticket_filename(now, f'{_ticket_label(t_ships)} - draft {ref}'), T.build_ticket(t_ships)))
        ok, detail = self._notify(s, s['david'], subject, html, files)
        prop['email'] = {'ok': ok, 'detail': str(detail)[:200]}
        if not ok:                                  # David never saw it: do not leave a draft waiting on him
            self._cancel_quietly(client, prop, st, now, 'failed', f'email to David failed: {detail}')
            self._save(st)
            return {'status': 'email_failed', 'ref': ref, 'detail': str(detail)[:300]}
        self._log(st, now, 'proposed', f"{ref}: {plan['totals']['cartons']} cartons, {plan['totals']['units']} units")
        st['last_run'] = {'at': _iso(now), 'status': 'proposed', 'detail': ref}
        self._save(st)
        return {'status': 'proposed', 'ref': ref, 'totals': plan['totals'], 'email': ok}

    def _create(self, client, s, plan, which, name, spec, ready, notes, **kw):
        """(draft or None, plan) for one part of the plan ('cartons' = the $0 shipment, 'leftovers').
        When Amazon will not take some seller SKUs at all (a closed listing, not just one that ran
        out), their cartons are left out, the email says so, and Amazon is asked again. When the
        shipment would go past the account's storage limit for its storage type (FBA_INB_0132,
        Seller Central's Capacity monitor), the slowest sellers wait for the next shipment and
        Amazon is asked again with about 15% less each time (Dec 14 2026: a 20,268 unit plan
        against the apparel limit): the best sellers and the launches David set go first."""
        snap = self.d['store_get'](SNAPSHOT) or {}
        asins = {str(r[0]): str(r[1]) for r in snap.get('listings') or [] if len(r) > 1 and r[1]}
        refusals = shrinks = 0
        waiting = []                                # styles the storage limit left for a later shipment
        while True:
            part = plan.get(which) or []
            if not part:
                return None, plan
            try:
                draft = self.inbound.create_draft(client, name, s['source_address'], part, spec, ready,
                                                  asins=asins, **kw)
                if waiting:
                    units = sum(u for _b, u in waiting)
                    notes.append("Amazon's storage limit for this kind of product is nearly full (Seller Central, "
                                 'Capacity monitor), so the slowest sellers wait for the next shipment: '
                                 f"{', '.join(b for b, _u in waiting)} ({units:,} units). The best sellers and the "
                                 'launch quantities you set went first.')
                return draft, plan
            except _inbound_module.RefusedSkus as e:
                refusals += 1
                if refusals >= 5:
                    raise
                skus, why = set(e.skus), M.amazon_reason(e)
                if not skus and e.high_supply:      # Amazon did not say which: the most days of supply goes
                    skus, style, size, days = _most_supplied(plan, which)
                    if not skus:
                        raise
                    notes.append(f'Amazon would not take {style} because one of its sizes ({size}) already has '
                                 f'about {days} days of stock there, so it was left out.')
                else:
                    notes.append(f"Amazon would not take {', '.join(sorted(skus))}, so those cartons were left out. "
                                 f'Amazon said: {why}')
                plan = _without_skus(plan, skus, only='leftovers' if which == 'leftovers' else None)
            except _inbound_module.InboundError as e:
                # over the storage limit: only the first part is trimmed (the $0 draft already exists
                # when the leftovers are set up; their failure leaves the $0 shipment going)
                if which != 'cartons' or not _STORAGE_FULL.search(str(e)) or shrinks >= 4:
                    raise
                shrinks += 1
                plan, dropped = _shrink(plan, 0.85)
                if not dropped:
                    raise
                waiting += dropped

    def _proposal_email(self, s, plan, now, ref, drafts, note=None):
        """The proposal email from a plan and its unconfirmed Amazon drafts (none: a preview)."""
        parts, notes, extra = [], [], []
        if note:
            extra.append(note)
        if drafts:
            spec = self.box_spec_for(s)

            def sent_as(style):
                b = spec(style)
                return f"{b['length']}x{b['width']}x{b['height']}"
            for d in drafts:
                fcs = []
                for x in d['shipments']:
                    a = x.get('address') or {}
                    fcs.append({'fc': x['fc'], 'city': a.get('city', ''), 'state': a.get('state', ''),
                                'cartons': len(x['cartons']), 'units': sum(sum(c.values()) for _w, c in x['cartons'])})
                parts.append({'kind': d.get('kind') or 'free', 'fcs': fcs, 'placement_fee': d.get('placement_fee', 0),
                              'shipping': d.get('shipping_cost', 0)})
            pairs = [(d.get('warnings'), d.get('box_names')) for d in drafts]      # one note per kind, all plans
            notes = M.amazon_notes(pairs[0][0], pairs[0][1], sent_as, cartons_confirmed=bool(s.get('box_spec_confirmed')),
                                   more=pairs[1:])
            if any(x.get('address_source') == 'missing' for d in drafts for x in d['shipments']):
                notes.append('One Amazon warehouse is new to me. Its street address will come off the box labels.')
        else:
            extra.append('Preview only. Amazon has not been asked for warehouses or prices yet.')
        expires = now + timedelta(days=int(s.get('expire_days') or 3))
        return M.proposal_email(plan, now, parts=parts or None, ref=ref, extra=extra, notes=notes,
                                meta_for=self.d['meta_for'],
                                cartons_line=None if s.get('box_spec_confirmed') else self._cartons_line(s, plan),
                                expires=expires if drafts else None)

    def _preview(self, s, plan, now):
        """What David would get, built from a dry run: the email, the SKU list, a draft pick ticket
        (the warehouses stay unknown until Amazon is asked) and the Transcal email. Nothing is sent."""
        subject, html, text = self._proposal_email(s, plan, now, 'PREVIEW', [])
        files = [_attach(M.sku_list_filename(now), M.sku_list_xlsx(plan, self.d['meta_for']))]
        emails, ships, kinds, units, names = [], [], set(), 0, []    # one Transcal email, one pick ticket (Dec 14 2026)
        for name, cartons in (('FREE', plan['cartons']), ('LEFTOVERS', plan.get('leftovers') or [])):
            if not cartons:
                continue
            pseudo = {'shipments': [{'shipment_id': f'preview-{name}', 'fc': name, 'address_source': 'preview',
                                     'address': {'line1': 'Amazon picks the warehouse after the OK', 'line2': '',
                                                 'city': 'TBD', 'state': 'TBD', 'zip': 'TBD'},
                                     'cartons': [[c.warehouse_sku, c.contents] for c in cartons]}]}
            ships += self.inbound.ticket_shipments(pseudo)
            kinds |= {'sizes' if K.split_sku(c.warehouse_sku).size else 'prepacks' for c in cartons}
            units += sum(c.units for c in cartons)
            names.append(name)
        if ships:
            files.append(_attach(T.ticket_filename(now, f'{names[0].title()} preview' if len(names) == 1 else 'Preview'),
                                 T.build_ticket(ships)))
            emails.append({'subject': f'Original Brands - Amazon Shipment {units} pieces',
                           'html': _transcal_body(kinds, names == ['LEFTOVERS'], None, s.get('transcal_signature'),
                                                  now=now)})
        return {'subject': subject, 'html': html, 'text': text,
                'transcal_subject': emails[0]['subject'] if emails else '',
                'transcal_html': emails[0]['html'] if emails else '',
                'transcal_emails': emails, 'files': files}

    def audit_view(self, ref=None):
        """Everything behind a proposal, for checking it by hand. Read-only: nothing at Amazon or
        Transcal changes. The proposal (plan + Amazon drafts: fees, offers, warehouses, UPS,
        warnings), the Amazon snapshot the run planned from (AM SKUs only), Transcal's AM stock
        now, and the plan recomputed from those two with what it skipped or held back, and why."""
        with self._lock:
            st = self._state()
            s = self.settings()
            if not ref:
                ref = st.get('current') or (sorted(st['proposals'])[-1] if st['proposals'] else None)
            prop = st['proposals'].get(ref) if ref else None
            snap = self.d['store_get'](SNAPSHOT) or {}
        listings = Y.listings_from(snap) if snap else []
        stock = list(self.d['stock_rows']())
        resolver = self.d['prepack_resolver']()
        now = _now(None)
        replan = (P.plan_shipment(listings, stock, resolver, s.get('planner') or None,
                                  best_month=self._best_months(now), history=self._history(now),
                                  month=AP.ym(_ny(now).date())) if snap else None)
        bases = sorted({K.split_sku(r.sku).base for r in stock if K.is_amazon_stock(K.norm_sku(r.sku))})
        out = {'ref': ref, 'proposal': prop, 'snapshot_at': snap.get('at'), 'snapshot_problems': snap.get('problems'),
               'amazon': [dict(x._asdict()) for x in listings if K.split_sku(x.sku).base.startswith(K.AMAZON_PREFIX)],
               'transcal': [dict(r._asdict()) for r in stock],
               'prepacks': {b: resolver(b) for b in bases},
               'settings': {k: s.get(k) for k in ('box_spec', 'box_specs', 'planner', 'expire_days', 'paused')},
               'replan': None}
        if replan is not None:
            compact = _compact(replan)
            out['replan'] = {'totals': replan['totals'], 'styles': replan['styles'], 'held': replan['held'],
                             'skipped': replan['skipped'], 'unreadable_sizes': replan['unreadable_sizes'],
                             'cartons': compact['cartons'], 'leftovers': compact['leftovers']}
        return out

    def verify_current(self, ref=None, now=None):
        """Read-only: what Amazon holds right now for a proposal's drafts (the current one unless
        ref names another): the placement fee and shipments, each shipment's units against the pick
        ticket, each UPS quote, and when Amazon's offers run out. Nothing at Amazon changes."""
        now = _now(now)
        with self._lock:
            st = self._state()
            s = self.settings()
            if not ref:
                ref = st.get('current') or (sorted(st['proposals'])[-1] if st['proposals'] else None)
            prop = st['proposals'].get(ref) if ref else None
            if not prop:
                return {'status': 'no_proposal'}
            drafts = json.loads(json.dumps(_drafts(prop)))
            status, created = prop['status'], prop['created']
        client = self.d['client']()
        if client is None:
            return {'status': 'error', 'detail': 'not connected to Amazon'}
        checks = [self.inbound.verify_draft(client, d, now) for d in drafts]
        stamps = [c['placement']['expiration'] for c in checks if c.get('placement') and c['placement'].get('expiration')]
        stamps += [t['expiration'] for c in checks for t in c['transport'] if t.get('expiration')]
        expires = (datetime.strptime(created, '%Y-%m-%dT%H:%M:%SZ').replace(tzinfo=timezone.utc)
                   + timedelta(days=int(s.get('expire_days') or 3)))
        return {'ref': ref, 'status': status, 'checked_at': _iso(now), 'proposal_expires': _iso(expires),
                'amazon_expires': min(stamps, key=lambda x: str(x)[:19]) if stamps else None, 'drafts': checks,
                'problems': [p for c in checks for p in c['problems']]}

    def cancel_current(self, now=None, why='cancelled by an admin'):
        """Cancel the proposal waiting for an answer, and its draft at Amazon. Never ships anything."""
        now = _now(now)
        with self._exclusive(120):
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
        for d in _drafts(prop) if client is not None else []:
            try:
                self.inbound.cancel_draft(client, d['inbound_plan_id'])
            except Exception as e:
                why += f' (cancel at Amazon failed: {e})'
        prop['status'] = status
        if st.get('current') == prop['id']:
            st['current'] = None
        self._log(st, now, status, f"{prop['id']}: {why}")

    # ── Transcal's answers and the follow-up (David, Dec 1 2026: "follow up with Transcal if no
    # response is received within 3 days on the original email where the pick tickets are sent") ──
    def _transcal_to(self, s):
        return list(dict.fromkeys(a for a in list(s.get('transcal_to') or []) + list(s.get('transcal_cc') or []) if a))

    def _transcal_reply_to(self, s):
        """David and the watchers, plus the agent's own mailbox so it sees whether Transcal answered.
        It answers nobody there: Transcal's questions reach the people directly."""
        out = [a for a in (s.get('transcal_reply_to') or [s['david']] + list(s.get('watchers') or [])) if a]
        box = str(self.d.get('mailbox') or '').strip()
        if box and box.lower() not in {str(a).strip().lower() for a in out}:
            out.append(box)
        return out

    def _transcal_mail(self, sender, subject, text, now, verified=True):
        """Mail on a Transcal shipment thread. From Transcal: that shipment email is answered, so it
        is not chased. From anyone else (David answering them, the team): only logged. Never a YES."""
        with self._exclusive(1500):
            st = self._state()
            s = self.settings()
            who = str(sender or '').strip().lower()
            m = _TRANSCAL_SUBJECT.search(subject or '')
            units = int(m.group(1)) if m else None
            if _domain(who) not in _transcal_domains(s, self.d.get('mailbox')):
                self._log(st, now, 'transcal_thread_note', f'{who}: {str(subject)[:90]}')
                self._save(st)
                return {'status': 'transcal_thread_noted'}
            entry, prop = _tracked_for(st, units, text)
            if entry is None:
                self._log(st, now, 'transcal_reply_untracked', f'{who}: {str(subject)[:90]}')
                self._save(st)
                return {'status': 'transcal_reply_untracked'}
            first = not entry.get('replied_at')
            if first:
                entry.update(replied_at=_iso(now), reply_from=who, reply_text=_new_text(text)[:300],
                             reply_verified=bool(verified))
            self._log(st, now, 'transcal_replied', f"{prop['id']}: {entry['subject']} ({who})")
            self._save(st)
            return {'status': 'transcal_reply_recorded', 'ref': prop['id'], 'first': first}

    # ── the weekly production check (David, Dec 1 2026) ──
    def production_due(self, now=None):
        """True once a week: on the set weekday in New York, from the set hour to 5pm, when this
        week has no check yet and the last try is at least two hours old."""
        now = _now(now)
        s = self.settings()
        if not s.get('production_weekly', True):
            return False
        t = _ny(now)
        if t.weekday() != int(s.get('production_day') or 0) or not int(s.get('production_hour') or 8) <= t.hour < 17:
            return False
        last = self._state().get('production') or {}
        if last.get('at') and _ny(_parse(last['at'])).isocalendar()[:2] == t.isocalendar()[:2]:
            return False
        return not (last.get('tried') and now - _parse(last['tried']) < timedelta(hours=2))

    def production_report(self, now=None, dry_run=False, force=False):
        """The weekly production check: what needs MORE production and what could use LESS, for
        David with the watchers copied (Mark) and nobody else (David, Dec 1 2026: "production
        requests should only go to me and mark for now"). Reads Amazon (listings, stock, 30-day
        sales, monthly sales back to last Q4, parent ASINs), every AM warehouse row and the
        production in Versa Docs. Orders nothing. dry_run: built and returned, not sent."""
        now = _now(now)
        client = self.d['client']()
        if client is None:
            return {'status': 'waiting', 'detail': 'Amazon has not approved the connection yet'}
        s = self.settings()
        with self._exclusive(600):
            st = self._state()
            last = st.get('production') or {}
            same_week = bool(last.get('at') and last.get('email')
                             and _ny(_parse(last['at'])).isocalendar()[:2] == _ny(now).isocalendar()[:2])
            if not dry_run and not force and same_week:
                return {'status': 'already_sent', 'detail': f"this week's check went on {last['at']}"}
            # sent again on purpose the same week (Dec 7 2026: the morning check missed units Amazon was
            # still processing, and David asked for it again): it says which email it replaces
            replaces = _sent_at_text(last['at']) if force and same_week else None
            if not dry_run:
                st.setdefault('production', {})['tried'] = _iso(now)
            self._log(st, now, 'production_started', 'dry run' if dry_run else 'for David and the watchers')
            self._save(st)
        snap = self.pull(client)
        months, problems = self._sales_months(client, AP.months_needed(now), now)
        # the older months of the 2-year sales history (Dec 14 2026: a size that sold out is judged on
        # what it sold in stock): best effort, a month Amazon cannot give never holds the check back
        older, older_problems = self._sales_months(client, AP.history_months(now), now)
        months = dict(older, **months)
        problems = list(snap.get('problems') or []) + list(problems)
        fba, sold = snap.get('fba') or {}, snap.get('sold') or {}
        rows, seen = [], set()
        for sku, asin, _status, _channel, _title in snap.get('listings') or []:
            if sku not in seen:
                seen.add(sku)
                rows.append((sku, asin))
        rows += [(sku, '') for sku in fba if sku not in seen]
        parents = self._asin_parents(client, [a for _s, a in rows if a], problems)
        listings = []
        for sku, asin in rows:
            f = fba.get(sku) or [0, 0, 0, 0, 0]
            # units Amazon is processing or moving between warehouses are at Amazon (Dec 7 2026);
            # 'sellable' stays what customers can buy today, so a size out of it still reads as out
            listings.append({'sku': sku, 'asin': asin, 'parent': parents.get(str(asin).upper()) or '', 'sellable': f[0],
                             'inbound': f[1] + Y.processing_of(f), 'sold30': sold.get(sku, 0),
                             'months': {m: v[sku] for m, v in months.items() if sku in v}})
        wh_rows, lots, ratio_of = self.d['warehouse_rows'](), self.d['production_lots'](), self.d['prepack_resolver']()
        # Amazon or the platform not fully read: never a "full" check (Dec 2 2026 audit: a month Amazon
        # did not return read as zero sales, and an empty platform made every style look short)
        if not wh_rows:
            problems.append('the warehouse stock was not loaded on the server yet')
        ready = self.d.get('platform_ready')        # the server's inventory and Versa Docs ledger loaded
        if ready is not None:
            ok_ready, why_not = ready()
            if not ok_ready:
                problems.append(why_not or 'the platform was not loaded on the server yet')
        incomplete = bool(problems)
        # units on pick tickets Transcal has not picked yet are not warehouse stock any more (the
        # owed units are worked out on Transcal's own count, then taken off the warehouse total)
        try:
            tr = list(self.d['stock_rows']())
        except Exception:
            tr = []
        left = {K.norm_sku(r.sku): int(r.transcal or 0) for r in self._less_on_tickets(self._state(), tr, now)}
        owed = {K.norm_sku(r.sku): int(r.transcal or 0) - left.get(K.norm_sku(r.sku), 0) for r in tr}
        wh_rows = [dict(x, on=max(0, int(x.get('on') or 0) - owed.get(K.norm_sku(x['sku']), 0))) for x in wh_rows]
        result = AP.plan(listings, wh_rows, lots, ratio_of, _ny(now).date(), s.get('production_rules') or None)
        # what David asked for by hand (a new listing, a reorder in its original size run), on the sheet
        # with the rest until Versa Docs has it (Dec 3 2026: the USPA dress pants)
        adds = AP.manual_adds(s.get('production_adds') or [], wh_rows, lots, _ny(now).date())
        if adds:
            result['more'] += adds
            main = [x for x in result['more'] if not x['your_call']]
            result['totals'].update(more_styles=len(main), more_units=sum(x['units'] for x in main),
                                    more_cartons=sum(x['cartons'] for x in main))
        prev = (self._state().get('production') or {}).get('more') or {}
        for x in result['more']:
            if x['base'] in prev and prev[x['base']].get('first'):
                first = _ny(_parse(prev[x['base']]['first']))
                if first.date() < _ny(now).date():          # the same day again is a correction, not a repeat
                    x['repeat_since'] = f'{first:%b} {first.day}'
        meta = {}

        def meta_for(base):
            if base not in meta:
                try:
                    meta[base] = self.d['meta_for'](base) or {}
                except Exception:
                    meta[base] = {}
            return meta[base]
        notes = []
        if problems:
            notes.append('Not everything could be read, so some numbers may be wrong: ' + '; '.join(problems[:3]))
        if older_problems:
            notes.append(f'{len(older_problems)} of the older months of sales (more than a year back) could not be read '
                         'from Amazon, so sizes that sold out are judged on the months that were.')
        subject, html = AP.email(result, _ny(now), meta_for, notes, replaces=replaces)
        # a swatch for every style in the sheet (the platform's own photo) and each size in letter
        # and dress-shirt sizing from its prepack rule (David, Dec 2 2026)
        bases = list(dict.fromkeys(x['base'] for x in result['more']))        # the styles on the sheet
        try:
            photos = (self.d.get('photos_for') or (lambda _b: {}))(bases) or {}
        except Exception:
            photos = {}
        files = [_attach(f'Amazon Production Check {_ny(now).month}.{_ny(now).day}.xlsx',
                         AP.workbook(result, _ny(now), meta_for, photos=photos,
                                     labels_for=getattr(ratio_of, 'labels', None)))]
        out = {'status': 'dry_run', 'totals': result['totals'], 'problems': problems[:10],
               'photos': f'{len(photos)} of {len(bases)}',
               'more': [[x['base'], x['units'], x['cartons']] for x in result['more']],
               'less': [[x['base'], x['cut']] for x in result['less']]}
        if dry_run:
            out.update(subject=subject, html=html, files=files, skipped=result['skipped'][:80],
                       no_sales_yet=[{k: x[k] for k in ('base', 'why', 'coming')} for x in result['no_sales_yet']],
                       at=_iso(now))
            # any worker can show it, a restart keeps it; the plan's inputs ride along (encrypted) so
            # a rule change can be checked on real numbers before it goes live
            self.d['store_put'](PRODUCTION_PREVIEW, dict(out, inputs=AP.inputs_json(listings, wh_rows, lots, ratio_of)))
            with self._exclusive(600):
                st = self._state()
                t = result['totals']
                self._log(st, now, 'production_preview', f"more {t['more_styles']} styles / {t['more_units']} u, "
                                                         f"less {t['less_styles']} / {t['less_units']} u")
                self._save(st)
            return out
        if incomplete and not force:
            # nothing goes out on part of the data: the next try is in 2 hours (production_due), and
            # after the third failed try of the week David gets one short note instead
            with self._exclusive(600):
                st = self._state()
                pr = st.setdefault('production', {})
                week = '%d-%02d' % _ny(now).isocalendar()[:2]
                if pr.get('incomplete_week') != week:
                    pr['incomplete_week'], pr['incomplete'] = week, 0
                pr['incomplete'] = int(pr.get('incomplete') or 0) + 1
                self._log(st, now, 'production_incomplete', '; '.join(problems[:3]) or 'months missing')
                if pr['incomplete'] == 3:
                    self._notify(s, s['david'], 'Amazon production check: not sent yet',
                                 '<p>This week\'s production check could not read everything it needs, so I did not '
                                 f"send it: {_esc('; '.join(problems[:3]))}. I keep trying every 2 hours today.</p>")
                self._save(st)
            return dict(out, status='incomplete', detail='; '.join(problems[:3]))
        ok, detail = self._notify(s, s['david'], subject, html, files)
        with self._exclusive(600):
            st = self._state()
            if not ok:                              # never marked done: the next try is in 2 hours
                st.setdefault('production', {})['tried'] = _iso(now)
                self._log(st, now, 'production_email_failed', str(detail)[:200])
                self._save(st)
                out['status'] = 'email_failed'
                return out
            first = {b: v.get('first') for b, v in ((st.get('production') or {}).get('more') or {}).items()}
            st['production'] = {'at': _iso(now), 'tried': _iso(now), 'email': bool(ok), 'totals': result['totals'],
                                'more': {x['base']: {'units': x['units'], 'first': first.get(x['base']) or _iso(now)}
                                         for x in result['more']}}
            t = result['totals']
            self._log(st, now, 'production_check' if ok else 'production_email_failed',
                      f"more {t['more_styles']} styles / {t['more_units']} u, less {t['less_styles']} / {t['less_units']} u"
                      + ('' if ok else f': {detail}'))
            self._save(st)
        out['status'] = 'sent' if ok else 'email_failed'
        return out

    def month_report(self, month, now=None, reference=None):
        """The monthly Amazon report for `month` ('YYYY-MM') from Amazon's own orders: sales and units
        per parent listing, in David's MRP tab layout (Dec 2 2026: "start working on new tasks ... like
        my monthly amazon reports that i use MRP for"). Built and kept in the store for a look; it
        emails nobody yet. Expenses come once the finance and ads data are connected. reference:
        MRP's rows for the same month ([{asin, sales, units}]), to check the numbers against."""
        now = _now(now)
        client = self.d['client']()
        if client is None:
            return {'status': 'waiting', 'detail': 'Amazon has not approved the connection yet'}
        sums, problems = self.d.get('month_order_sums', Y.month_order_sums)(client, month, now)
        snap = self.d['store_get'](SNAPSHOT) or {}
        asin_of = {str(r[0]): str(r[1]).upper() for r in snap.get('listings') or [] if len(r) > 1 and r[1]}
        asins = set(asin_of.values()) | {str(v.get('asin') or '').upper() for v in sums.values()}
        parents = self._asin_parents(client, sorted(a for a in asins if a), problems)
        rows = R.by_parent(sums, lambda a: parents.get(str(a).upper(), ''), asin_of.get)
        out = {'status': 'built', 'month': month, 'at': _iso(now), 'problems': problems[:10],
               'totals': {'sales': round(sum(r['sales'] for r in rows), 2), 'units': sum(r['units'] for r in rows),
                          'parents': len(rows)},
               'rows': rows, 'files': [_attach(f'Amazon Report {month}.xlsx', R.month_tab(rows, month))]}
        if reference:
            out['compare'] = R.compare(rows, reference)
        self.d['store_put'](MONTH_REPORT, out)
        return out

    def month_report_last(self):
        return self.d['store_get'](MONTH_REPORT) or {'status': 'none'}

    # ── the daily profit email (David, Dec 3 2026: "Yes, start it") ──
    @staticmethod
    def profit_day(now=None):
        """The day the morning email covers: yesterday on Seller Central's (Pacific) calendar."""
        return _now(now).astimezone(PF.pacific()).date() - timedelta(days=1)

    def profit_due(self, now=None):
        """True once a day from the set hour (New York) until 8pm, when the email is on, yesterday's
        has not gone yet and the last try is at least two hours old."""
        now = _now(now)
        s = self.settings()
        if not s.get('profit_daily') or not s.get('profit_to'):
            return False
        if not int(s.get('profit_hour') or 8) <= _ny(now).hour < 20:
            return False
        last = self._state().get('profit') or {}
        if last.get('sent') and last.get('day') == self.profit_day(now).isoformat():
            return False
        return not (last.get('tried') and now - _parse(last['tried']) < timedelta(hours=2))

    def profit_report(self, day=None, now=None, dry_run=False, force=False):
        """Yesterday's Amazon profit by parent ASIN (David, Dec 3 2026: "done by parent ASIN", "show the
        day before only", "only go out at 11am"), to profit_to only (the people David chose; nobody copied).
        Reads Amazon's orders report, its finance events, the ad spend (dep 'ads_for', the Ads API) and the
        P&L's landed cost per style. Held, never sent, until it is complete ("these should not go out until
        its 100% accurate"): ad spend connected, a cost for every unit, everything read. It tries again in 2
        hours and the third held try of a day sends one short note. dry_run: built and kept for a look, not
        sent. force (an admin): sent even when held. day: a date (default yesterday, Pacific)."""
        now = _now(now)
        client = self.d['client']()
        if client is None:
            return {'status': 'waiting', 'detail': 'Amazon has not approved the connection yet'}
        s = self.settings()
        tz = PF.pacific()
        day = day or self.profit_day(now)
        if day >= now.astimezone(tz).date():
            return {'status': 'error', 'detail': f'{day} is not over yet (Pacific time)'}
        with self._exclusive(600):
            st = self._state()
            last = st.get('profit') or {}
            if (not dry_run and not force and last.get('sent') and last.get('day') == day.isoformat()):
                return {'status': 'already_sent', 'detail': f"the email for {day} went at {last.get('at')}"}
            if not dry_run:
                pr = st.setdefault('profit', {})
                if pr.get('day') != day.isoformat():
                    st['profit'] = pr = {'day': day.isoformat()}
                pr['tried'] = _iso(now)
            self._log(st, now, 'profit_started', f"{day}: {'dry run' if dry_run else 'to send'}")
            self._save(st)
        d_start, d_end = PF.day_window(day, tz)
        problems = []
        # the day's orders, plus the 6 days before it so an order still pending payment can take its
        # listing's price; only the day itself is reported (David, Dec 3 2026: "the day before only")
        lines, probs = self.d.get('order_lines', Y.order_lines)(client, d_start - timedelta(days=6), d_end, tz)
        problems += probs
        # finance events: the 30 days before the day (each listing's real fees), the day itself (its
        # refunds and account charges; service fees carry no date, so they need their own window), and
        # after it (the day's orders Amazon has charged since)
        windows = [('history', d_end - timedelta(days=30), d_start), ('day', d_start, d_end)]
        upto = now - timedelta(minutes=3)
        if upto > d_end:
            windows.append(('after', d_end, upto))
        evs = {}
        for name, a, b in windows:
            got, probs = self.d.get('finance_events', F.events)(client, a, b)
            evs[name] = got
            problems += probs
        shipped, model = {}, {}
        for got in evs.values():
            for k, v in F.shipped_lines(got).items():
                x = shipped.setdefault(k, {'qty': 0, 'principal': 0.0, 'fees': 0.0})
                for f in x:
                    x[f] += v[f]
            for k, v in F.fee_model(got).items():
                x = model.setdefault(k, {'principal': 0.0, 'commission': 0.0, 'other': 0.0, 'qty': 0})
                for f in x:
                    x[f] += v[f]
        day_evs = evs.get('day') or {}
        refunds_day = F.refunds(day_evs, d_start, d_end)
        account, not_counted = F.account_costs(day_evs, d_start, d_end)
        day_lines = [ln for ln in lines if ln['day'] == day]
        snap = self.d['store_get'](SNAPSHOT) or {}
        asin_of = {str(r[0]): str(r[1]).upper() for r in snap.get('listings') or [] if len(r) > 1 and r[1]}
        asins = set(asin_of.values()) | {ln['asin'] for ln in lines if ln['asin']}
        parents = self._asin_parents(client, sorted(asins), problems)
        bases = sorted({PF.style_of(ln['sku']) for ln in day_lines} | {PF.style_of(x) for x in refunds_day})
        try:
            costs, why = (self.d.get('unit_costs') or (lambda _b: ({}, 'the P&L costs are not connected')))(bases)
        except Exception as e:
            costs, why = {}, f'P&L costs: {e}'
        if why:
            problems.append(why)
        price_of = PF.avg_prices(lines)
        preview, probs = self._fee_preview(client, now)
        problems += probs
        estimate = PF.fee_estimator(model, preview)

        def parent_of(asin):
            return parents.get(str(asin).upper(), '')
        # ad spend by parent ASIN from the Amazon Ads API (dep 'ads_for'); None until it is connected
        ads = None
        if self.d.get('ads_for'):
            try:
                ads, why = self.d['ads_for'](day, parent_of)
                if why:
                    problems.append(why)
            except Exception as e:
                ads = None
                problems.append(f'ad spend: {e}')
        yday = PF.build(day_lines, shipped, estimate, price_of, refunds_day, asin_of.get, parent_of, costs.get,
                        ads=ads)
        notes = []
        if not_counted:
            notes.append('Not counted yet (other kinds of Amazon money): ' + ', '.join(
                f"{n} {re.sub(r'(?<=[a-z])(?=[A-Z])', ' ', k.replace('EventList', '')).lower()}"
                for k, n in sorted(not_counted.items())) + '.')
        if problems:
            notes.append('Not everything could be read, so some numbers may be wrong: ' + '; '.join(problems[:3]))
        subject, html = PF.email(day, yday, account, notes)
        # held, never sent, until it is complete (David, Dec 3 2026: "these should not go out until its
        # 100% accurate"): ad spend connected, a P&L cost for every unit, and everything read
        held = list(problems)
        if ads is None:
            held.append('ad spend is not connected yet (the Amazon Ads API)')
        if yday['totals']['no_cost_units']:
            held.append(f"{yday['totals']['no_cost_units']} units have no cost in the P&L ("
                        + ', '.join(yday['totals']['no_cost_styles'][:8]) + ')')
        if yday['totals']['no_fee_units']:
            held.append(f"{yday['totals']['no_fee_units']} units have no Amazon fee to go on")
        out = {'status': 'dry_run', 'day': day.isoformat(), 'at': _iso(now), 'problems': problems[:10],
               'held_for': held[:10], 'yesterday': yday['totals'], 'account': account, 'not_counted': not_counted,
               'subject': subject}
        # for checking the fee rules against Amazon and MRP: each kind of fee and charge on the 30 days of
        # shipped units, and the day's units by order status (pending orders can still be cancelled)
        by_status = {}
        for ln in day_lines:
            p = PF._parent(ln['sku'], ln['asin'], asin_of.get, parent_of)
            by_status.setdefault(p, {})
            by_status[p][ln.get('status') or '?'] = by_status[p].get(ln.get('status') or '?', 0) + ln['units']
        diag = {'fee_kinds': F.fee_kinds(evs.get('history') or {}), 'units_by_status': by_status,
                'fee_preview_skus': len(preview), 'service_fees_day': F.service_fee_kinds(day_evs)}
        # kept encrypted for an admin's look (any worker, any restart); never the order numbers
        self.d['store_put'](PROFIT_PREVIEW, dict(out, html=html, rows={'yesterday': yday['rows']}, diag=diag))
        if dry_run:
            with self._exclusive(600):
                st = self._state()
                # no dollar figures in the log: an approver who is not on profit_to can read it (status)
                self._log(st, now, 'profit_preview', f'{day}: built, not sent')
                self._save(st)
            return out
        if held and not force:
            with self._exclusive(600):
                st = self._state()
                pr = st.setdefault('profit', {'day': day.isoformat()})
                pr['incomplete'] = int(pr.get('incomplete') or 0) + 1
                self._log(st, now, 'profit_held', '; '.join(held[:3]))
                if pr['incomplete'] == 3 and s.get('profit_to'):
                    self._email(s['profit_to'][:1], f'Amazon profit {day}: not sent yet',
                                '<p>Yesterday\'s Amazon profit email is not complete, so I did not send it: '
                                f"{_esc('; '.join(held[:3]))}. I keep trying every 2 hours until 8pm.</p>")
                self._save(st)
            return dict(out, status='held', detail='; '.join(held[:3]))
        ok, detail = self._email(list(s.get('profit_to') or []), subject, html)
        with self._exclusive(600):
            st = self._state()
            pr = st.setdefault('profit', {'day': day.isoformat()})
            if not ok:
                pr['tried'] = _iso(now)
                self._log(st, now, 'profit_email_failed', str(detail)[:200])
                self._save(st)
                return dict(out, status='email_failed', detail=str(detail)[:200])
            st['profit'] = {'day': day.isoformat(), 'sent': True, 'at': _iso(now), 'tried': _iso(now)}
            self._log(st, now, 'profit_email', f"{day}: sent to {len(s.get('profit_to') or [])}")
            self._save(st)
        return dict(out, status='sent')

    def _fee_preview(self, client, now):
        """({seller SKU: fees}, problems): Amazon's fee preview, kept (encrypted) and asked again when
        older than 20 hours; when Amazon cannot give one, a kept one up to 7 days old does."""
        kept = self.d['store_get'](FEE_PREVIEW) or {}
        age = now - _parse(kept['at']) if kept.get('at') else None
        if kept.get('fees') and age is not None and age < timedelta(hours=20):
            return kept['fees'], []
        try:
            fees, problems = self.d.get('fee_preview', Y.fee_preview)(client)
        except Exception as e:
            fees, problems = {}, [f'fee preview: {type(e).__name__}: {e}'[:200]]
        if fees:
            self.d['store_put'](FEE_PREVIEW, {'at': _iso(now), 'fees': fees})
            return fees, []
        if kept.get('fees') and age is not None and age < timedelta(days=7):
            return kept['fees'], []
        return {}, problems or ['fee preview: Amazon gave none']

    def profit_last(self):
        """The last profit email built (sent or a dry run), from the store."""
        return self.d['store_get'](PROFIT_PREVIEW) or {'status': 'none'}

    def production_preview(self):
        """The last dry run of the production check, from the store (any worker, any restart)."""
        return self.d['store_get'](PRODUCTION_PREVIEW) or {'status': 'none'}

    # ── the daily FBM stock update from NJ (Dec 22 2026) ──
    def fbm_due(self, now=None):
        """True once a day, every day of the week, from the set hour (New York) until 8pm: when the
        update is on, the agent is not paused, today's has not run and the last try is an hour old
        (so a run a server restart cut off, or one that was held, goes again within the hour)."""
        now = _now(now)
        s = self.settings()
        if not s.get('fbm_daily') or s.get('paused') or not s.get('seller_id'):
            return False
        t = _ny(now)
        if not int(s.get('fbm_hour') or 10) <= t.hour < 20:
            return False
        last = self._state().get('fbm') or {}
        if last.get('day') == t.date().isoformat():
            return False
        return not (last.get('tried') and now - _parse(last['tried']) < timedelta(hours=1))

    def fbm_update(self, now=None, dry_run=False, force=False):
        """Match every FBM listing's quantity on Amazon to what NJ holds (David, Dec 22 2026: "updates
        my Amazon FBM inventory every single day with the most updated inventory in NJ"; "theres no
        brand exclusion, only update what we have listed on Amazon now"). amazon_fbm.py has the rules.
        Quantities only, FBM only, existing listings only. dry_run: Amazon is read, the write path is
        proved without saving anything, and what would change is kept for GET /admin/amazon/fbm/last;
        nobody is emailed. A real update writes nothing while the NJ stock or Amazon's reports look
        wrong: David is told once that day and it tries again within the hour. force (an admin): the
        update runs anyway, and again the same day. David and the watchers get one email listing every
        listing changed; a day with nothing to change sends nothing."""
        now = _now(now)
        client = self.d['client']()
        if client is None:
            return {'status': 'waiting', 'detail': 'Amazon has not approved the connection yet'}
        s = self.settings()
        rules = FB.rules_of(s.get('fbm_rules'))
        seller = str(s.get('seller_id') or '').strip()
        today = _ny(now).date().isoformat()
        if not dry_run:
            if s.get('paused'):
                return {'status': 'paused', 'detail': 'the agent is paused, so nothing was changed at Amazon'}
            if not seller:
                return {'status': 'error', 'detail': 'the seller id is not set, so no listing can be changed'}
        with self._exclusive(600):
            st = self._state()
            last = dict(st.get('fbm') or {})
            if not dry_run and not force and last.get('day') == today:
                return {'status': 'already_done', 'detail': f"today's update ran at {last.get('at')}"}
            if not dry_run:
                st.setdefault('fbm', {})['tried'] = _iso(now)
            self._log(st, now, 'fbm_started', 'dry run' if dry_run else 'to update Amazon')
            self._save(st)
        stock = (self.d.get('nj_stock') or (lambda: {}))() or {}
        # NJ's count is hours old by now: Amazon orders bought since it was taken are not in it,
        # shipped or not (an order needs a few hours to reach the warehouse, hence the margin)
        since = None
        try:
            since = _parse(stock.get('synced_at')) - timedelta(hours=rules['count_lag_hours'])
        except (TypeError, ValueError):
            pass
        listings, open_by, problems = self.d.get('fbm_read', FB.read_amazon)(client, now, rules['order_days'], since)
        if seller and listings and not problems:
            # Amazon's report says which listings exist; its quantities can be half an hour old
            asked, missed = FB.read_live(client, seller, listings)
            if missed > max(3, asked // 10):
                problems.append(f'Amazon would not show {missed} of {asked} listings')
        result = FB.plan(listings, FB.nj_index(stock.get('rows') or []), open_by, rules)
        result['counted_at'] = stock.get('synced_at')
        held = FB.hold_reasons(result, stock, last, rules, now, problems)
        out = {'status': 'dry_run', 'at': _iso(now), 'day': today, 'counts': result['counts'],
               'nj_units': result['nj_units'], 'nj_read_at': stock.get('synced_at'), 'nj_file': stock.get('file'),
               'held_for': held, 'problems': problems[:10]}
        if dry_run:
            out['access'] = FB.check_access(client, seller, result['rows'])
            subject, html = FB.email(result, now, preview=True)
            self.d['store_put'](FBM_LAST, dict(out, subject=subject, html=html, rows=result['rows']))
            with self._exclusive(600):
                st = self._state()
                c = result['counts']
                self._log(st, now, 'fbm_preview', f"{c['raise'] + c['lower']} of {c['listings']} would change")
                self._save(st)
            return dict(out, subject=subject)
        if held and not force:
            subject, html = FB.email(result, now, held=held)
            self.d['store_put'](FBM_LAST, dict(out, status='held', subject=subject, html=html, rows=result['rows']))
            with self._exclusive(600):
                st = self._state()
                fb = st.setdefault('fbm', {})
                tell = fb.get('held_told') != today
                fb['held_told'] = today
                self._log(st, now, 'fbm_held', '; '.join(held[:3]))
                self._save(st)
            if tell and s.get('david'):
                self._notify(s, s['david'], subject, html)
            return dict(out, status='held', detail='; '.join(held[:3]))
        FB.apply(client, seller, result['rows'])
        result['counts'] = FB.counts(result['rows'])
        done = [x for x in result['rows'] if x.get('result') == 'set']
        failed = [x for x in result['rows'] if x.get('result') == 'failed']
        status = 'updated' if not failed else ('partly_updated' if done else 'failed')
        subject, html = FB.email(result, now)
        out = dict(out, status=status, counts=result['counts'], subject=subject)
        self.d['store_put'](FBM_LAST, dict(out, html=html, rows=result['rows']))
        with self._exclusive(600):
            st = self._state()
            fb = st.setdefault('fbm', {})
            fb['tried'] = _iso(now)
            # a listing Amazon would not take is tried again within the hour, three times a day at most
            fb['fails'] = (int(fb.get('fails') or 0) + 1 if fb.get('fail_day') == today else 1) if failed else 0
            fb['fail_day'] = today if failed else None
            if not failed or fb['fails'] >= 3:
                fb.update({'day': today, 'at': _iso(now), 'nj_units': result['nj_units']})
            tell = bool(done) or bool(failed and fb.get('fail_told') != today)
            if failed:
                fb['fail_told'] = today
            self._log(st, now, 'fbm_updated', f"{len(done)} set, {len(failed)} failed, "
                                              f"{result['counts']['listings']} FBM listings")
            self._save(st)
        if tell and s.get('david'):
            ok, detail = self._notify(s, s['david'], subject, html)
            out['emailed'] = bool(ok)
            if not ok:
                out['email_error'] = str(detail)[:200]
        return out

    def fbm_last(self):
        """The last FBM stock update or preview, from the store (any worker, any restart)."""
        return self.d['store_get'](FBM_LAST) or {'status': 'none'}

    def _best_months(self, now):
        """{seller SKU: units in its best month of the last 3 full months}, from the monthly sales the
        production check keeps (encrypted, in the store), so the shipment planner judges a size nearly
        out at Amazon on what it sold while in stock (Dec 2 2026). Empty when none are kept yet."""
        months = (self.d['store_get'](SALES_MONTHS) or {}).get('months') or {}
        this = AP.ym(_ny(now).date())
        out = {}
        for m in (AP.add_months(this, -1), AP.add_months(this, -2), AP.add_months(this, -3)):
            for sku, units in (months.get(m) or {}).items():
                if int(units or 0) > out.get(sku, 0):
                    out[sku] = int(units or 0)
        return out

    def _history(self, now):
        """{seller SKU: {'YYYY-MM': units}} for the last 24 full months, from the monthly sales the
        production check keeps (encrypted, in the store): the shipment planner judges a size that
        sold out on what it sold in stock over 2 years (Dec 14 2026). Empty when none are kept yet."""
        months = (self.d['store_get'](SALES_MONTHS) or {}).get('months') or {}
        this = AP.ym(_ny(now).date())
        out = {}
        for m in (AP.add_months(this, -k) for k in range(1, 25)):
            for sku, units in (months.get(m) or {}).items():
                if int(units or 0):
                    out.setdefault(sku, {})[m] = int(units)
        return out

    def _sales_months(self, client, months, now):
        """Monthly sales per seller SKU for these months, kept (encrypted) in the store: only months
        never read, and the last two (late orders, cancellations), are asked of Amazon again."""
        cache = self.d['store_get'](SALES_MONTHS) or {}
        have, fetched = dict(cache.get('months') or {}), dict(cache.get('fetched') or {})
        this = AP.ym(_ny(now).date())
        recent = {AP.add_months(this, -1), AP.add_months(this, -2)}
        ask = [m for m in months if m not in have or m in recent]
        problems = []
        cutoff = AP.add_months(this, -26)

        def keep(m, sums):                      # each month is kept as it arrives: a restart loses nothing
            have[m], fetched[m] = sums, _iso(now)
            self.d['store_put'](SALES_MONTHS, {'months': {k: have[k] for k in sorted(have) if k >= cutoff},
                                               'fetched': {k: fetched[k] for k in fetched if k >= cutoff}})
        if ask:
            got, problems = self.d.get('monthly_sales', Y.monthly_sales)(client, ask, now, on_month=keep)
            for m, v in got.items():
                if have.get(m) is not v:
                    keep(m, v)
        return {m: have.get(m) or {} for m in months}, problems

    def _asin_parents(self, client, asins, problems):
        """{ASIN: parent ASIN or ''} from Amazon's catalog, kept in the store (a parent rarely changes)."""
        cache = dict(self.d['store_get'](ASIN_PARENTS) or {})
        missing = sorted({str(a).strip().upper() for a in asins if a} - set(cache))
        if missing:
            try:
                found = self.d.get('catalog', lambda c, a: c.catalog_items(a))(client, missing)
                for a in missing:
                    cache[a] = ((found or {}).get(a) or {}).get('parent') or ''
                self.d['store_put'](ASIN_PARENTS, cache)
            except Exception as e:
                problems.append(f'catalog: {e}')
        return {str(k).upper(): v for k, v in cache.items()}

    def _shipped_at_amazon(self, prop, e):
        """True when every FBA shipment on this Transcal email is on its way or there (Amazon's status
        past "ready to ship"). Unknown or unreadable: False, so the follow-up still goes."""
        client = self.d['client']()
        if client is None:
            return False
        ids = set(e.get('fba_ids') or [])
        found, moving = 0, 0
        for d in _drafts(prop):
            for x in d.get('shipments') or []:
                conf = next((y for y in (prop.get('confirmed') or {}).get('shipments') or []
                             if y.get('shipment_id') == x.get('shipment_id')), None)
                if not conf or conf.get('confirmation_id') not in ids:
                    continue
                found += 1
                try:
                    status = str((self.inbound._shipment(client, d['inbound_plan_id'], x['shipment_id']) or {})
                                 .get('status') or '').upper()
                except Exception:
                    return False
                if status in ('SHIPPED', 'IN_TRANSIT', 'DELIVERED', 'CHECKED_IN', 'RECEIVING', 'CLOSED'):
                    moving += 1
        return bool(found) and found == len(ids) and moving == found

    def follow_up_transcal(self, now=None):
        """Weekdays 9am to 5pm New York. FOLLOW_UP_DAYS business days after a shipment email with
        no answer from Transcal: one follow-up on the same thread, in David's words. FOLLOW_UP_DAYS
        more with still nothing: one note to David, and the agent stops. For an email sent before
        the agent could see Transcal's answers (replies_visible False), David is asked instead,
        since only he can see whether they answered."""
        now = _now(now)
        if not _business_hours(now):
            return {'status': 'outside_hours'}
        try:
            with self._exclusive(30):
                return self._follow_up_locked(now)
        except AgentBusy:
            return {'status': 'busy'}

    def _follow_up_locked(self, now):
        if True:
            s = self.settings()
            if s.get('paused') or not s.get('transcal_follow_up', True):
                return {'status': 'off'}
            st = self._state()
            to, reply_to, done = self._transcal_to(s), self._transcal_reply_to(s), []
            for prop in st['proposals'].values():
                for e in prop.get('transcal_mails') or []:
                    if e.get('replied_at') or e.get('closed'):
                        continue
                    sent = _parse(e['sent_at'])
                    ships = _ship_text(e)
                    due = (_add_business_days(sent, FOLLOW_UP_DAYS) if not e.get('followups')
                           else _add_business_days(_parse(e['followups'][-1]), FOLLOW_UP_DAYS))
                    if now >= due and self._shipped_at_amazon(prop, e):
                        # Amazon shows the boxes on the move: Transcal shipped them, so no chasing (Dec 2
                        # 2026: a shipment was in transit while a check-in was still due)
                        e.update(shipped_seen=_iso(now), closed=True)
                        done.append(('shipped', prop['id'], e['subject']))
                        self._log(st, now, 'transcal_shipped', f"{prop['id']}: {e['subject']}")
                        continue
                    if not e.get('replies_visible', True):
                        if now >= _add_business_days(sent, FOLLOW_UP_DAYS):
                            told, _d = self._notify(s, s['david'], f"Transcal follow-up: {e['subject']}",
                                                    f"<p>Transcal's answers to \"{_esc(e['subject'])}\" ({_esc(ships)}), "
                                                    f"sent {_esc(_day(sent))}, go to you and the team, not to me, so I "
                                                    "can't see whether they confirmed it. If they haven't, please "
                                                    'check with them.</p>')
                            if told:
                                e.update(david_told_at=_iso(now), closed=True)
                                done.append(('asked_david', prop['id'], e['subject']))
                        continue
                    if not e.get('followups'):
                        if now < _add_business_days(sent, FOLLOW_UP_DAYS):
                            continue
                        ok, detail = self._email(to, f"Re: {e['subject']}",
                                                 _follow_up_body(e, sent, s.get('transcal_signature'), now), [],
                                                 reply_to=reply_to)
                        if ok:
                            e['followups'].append(_iso(now))
                            done.append(('followed_up', prop['id'], e['subject']))
                            self._log(st, now, 'transcal_followed_up', f"{prop['id']}: {e['subject']}")
                        else:
                            e['follow_up_failures'] = int(e.get('follow_up_failures') or 0) + 1
                            self._log(st, now, 'transcal_follow_up_failed', f"{prop['id']}: {detail}")
                            done.append(('follow_up_send_failed', prop['id'], e['subject']))
                            if e['follow_up_failures'] >= 3:
                                told, _d = self._notify(s, s['david'], f"Transcal follow-up: {e['subject']}",
                                                        f"<p>Transcal has not answered \"{_esc(e['subject'])}\" ({_esc(ships)}), "
                                                        f"sent {_esc(_day(sent))}, and my follow-up email to them failed: "
                                                        f'{_esc(str(detail))}. Please check with them.</p>')
                                if told:
                                    e.update(david_told_at=_iso(now), closed=True)
                                done.append(('follow_up_failed', prop['id'], e['subject']))
                        continue
                    last = _parse(e['followups'][-1])
                    if now >= _add_business_days(last, FOLLOW_UP_DAYS):
                        told, _d = self._notify(s, s['david'], f"Transcal follow-up: {e['subject']}",
                                                f"<p>Transcal has not answered \"{_esc(e['subject'])}\" ({_esc(ships)}), "
                                                f"sent {_esc(_day(sent))}, or my follow-up of {_esc(_day(last))}. I won't "
                                                'email them again about it. You may want to call them.</p>')
                        if told:
                            e.update(david_told_at=_iso(now), closed=True)
                            done.append(('told_david', prop['id'], e['subject']))
                            self._log(st, now, 'transcal_no_answer', f"{prop['id']}: {e['subject']}")
            if done:
                self._save(st)
            return {'status': 'checked', 'done': done}

    def track_transcal(self, ref, sent_at, replied_at=None, reply_from=None, replies_visible=False, now=None):
        """Start tracking the Transcal email(s) of a proposal sent before the agent tracked them
        (Dec 1 2026: A1201c and A1201d). One entry per confirmed Amazon plan, built from the
        proposal itself. replies_visible False: that email's Reply-To did not carry the agent's
        mailbox, so at the due time David is asked instead of Transcal being chased."""
        now = _now(now)
        _parse(sent_at)                             # a bad time stops here, before anything is saved
        if replied_at:
            _parse(replied_at)
        with self._exclusive(120):
            st = self._state()
            prop = st['proposals'].get(ref) if ref else None
            if not prop:
                return {'status': 'no_proposal'}
            if prop['status'] not in ('sent', 'confirmed'):
                return {'status': 'not_sent', 'ref': ref, 'detail': prop['status']}
            fba = {x['shipment_id']: x for x in (prop.get('confirmed') or {}).get('shipments') or []}
            entries = []
            for d in _drafts(prop):
                ships = [fba[x['shipment_id']] for x in d['shipments'] if x['shipment_id'] in fba]
                if not ships:
                    continue                        # this plan never went (e.g. a cancelled leftover draft)
                units = sum(sum(int(q) for q in c.values()) for x in d['shipments'] for _w, c in x['cartons'])
                e = _mail_entry(f'Original Brands - Amazon Shipment {units} pieces', units, ships, sent_at)
                e.update(replies_visible=bool(replies_visible), replied_at=replied_at or None,
                         reply_from=(str(reply_from).strip().lower() or None) if reply_from else None)
                entries.append(e)
            if not entries:
                return {'status': 'nothing_confirmed', 'ref': ref}
            prop['transcal_mails'] = entries
            self._log(st, now, 'transcal_tracked', f"{ref}: " + '; '.join(e['subject'] for e in entries))
            self._save(st)
            return {'status': 'tracked', 'ref': ref, 'entries': entries}

    # ── David's reply ──
    def handle_reply(self, sender, subject, text, now=None, verified=True):
        """Mail to the agent's mailbox. verified: the sender passed the DMARC/SPF/DKIM check (the
        app only lets unverified mail through on a Transcal thread, where it can only note an
        answer)."""
        now = _now(now)
        if transcal_thread(subject):        # checked first: a ref-less YES there must never ship anything
            return self._transcal_mail(sender, subject, text, now, verified)
        if not verified:
            return {'status': 'ignored', 'detail': 'sender not verified'}
        with self._exclusive(1500):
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
            if not m:
                # No [ref ...]: the weekly production email, a new email. It never acts on a shipment
                # (Dec 2 2026 audit: "Looks good, thanks" to the production check confirmed the
                # waiting shipment). A plain YES or NO gets a pointer to the right email.
                first = (reply.splitlines() or [''])[0]
                self._log(st, now, 'reply_without_ref', f'{who}: {str(subject)[:90]}')
                self._save(st)
                if st.get('current') and 'shipment' in str(subject or '').lower() and (_is_yes(first) or _is_no(first)):
                    self._notify(s, who, f'Re: {subject}',
                                 '<p>I did not act on this, because it does not say which shipment it is for. Please '
                                 'answer on the shipment\'s own email: its subject ends with '
                                 f"[ref {_esc(st['current'])}].</p>")
                return {'status': 'no_ref'}
            ref = m.group(1)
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
            expires = _parse(prop['created']) + timedelta(days=int(s.get('expire_days') or 3))
            if now >= expires:                      # what the email said: no answer by then, nothing ships
                self._cancel_quietly(client, prop, st, now, 'expired', f'{who} answered after it expired')
                self._save(st)
                self._notify(s, who, f'Re: {subject}',
                             f"<p>Shipment {prop['id']} expired on {_esc(_day(expires))}, as its email said, so nothing "
                             'was confirmed and its Amazon draft is cancelled. The next run proposes it again with '
                             "today's numbers.</p>")
                return {'status': 'expired', 'ref': prop['id']}
            first = reply.splitlines()[0] if reply else ''
            drops = {K.norm_sku(x) for x in _DROP.findall(reply)}
            caps = {K.norm_sku(b): int(n) for n, b in _CAP.findall(reply)}
            no_leftovers = bool(_NO_LEFTOVERS.search(reply))       # checked before NO: "no leftovers" is not a no
            if drops or caps or no_leftovers:
                return self._change(client, st, s, prop, drops, caps, now, subject, no_leftovers)
            if _is_yes(first):
                return self._confirm(client, st, s, prop, now, subject)
            if _is_no(first):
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

    def finish(self, ref, now=None):
        """Finish a shipment David already said YES to, after Amazon confirmed it but its files
        did not come (Dec 1 2026: getLabels refused the first download). Nothing he did not approve
        is confirmed: a draft Amazon already holds is only read again (FBA ids, boxes, labels), a
        draft Amazon still offers unchanged is confirmed as his YES asked, and a draft Amazon
        cancelled or changed is left out and named. Then Transcal's emails and his note go out as
        after any YES."""
        now = _now(now)
        with self._exclusive(900):
            st = self._state()
            s = self.settings()
            prop = st['proposals'].get(ref) if ref else None
            if not prop:
                return {'status': 'no_proposal'}
            if prop['status'] not in ('needs_files', 'failed'):
                return {'status': 'not_finishable', 'ref': ref, 'detail': prop['status']}
            yes = [r for r in prop.get('replies') or [] if str(r.get('from') or '').lower() in s['approvers']
                   and _is_yes(((r.get('text') or '').splitlines() or [''])[0])]
            if not yes:
                return {'status': 'not_approved', 'ref': ref}
            client = self.d['client']()
            subject = prop.get('subject') or _subject_of(prop)
            return self._confirm(client, st, s, prop, now, subject, resume=True)

    def repropose_leftovers(self, ref, now=None):
        """Set up again, for David's YES, the leftover shipment of a proposal whose $0 shipment went
        but whose leftover draft did not (Dec 1 2026: A1201c's leftover plan was cancelled after the
        label download failed). The same cartons, checked against Transcal's free stock now, less
        what the shipment that went still has to pick (so it can only err on the safe side), then a
        new Amazon draft at today's price and a new email. Nothing is confirmed without a YES."""
        now = _now(now)
        with self._exclusive(900):
            st = self._state()
            s = self.settings()
            prop = st['proposals'].get(ref) if ref else None
            if not prop:
                return {'status': 'no_proposal'}
            if prop['status'] not in ('sent', 'confirmed'):
                return {'status': 'not_sent', 'ref': ref, 'detail': prop['status']}
            if st.get('current'):
                return {'status': 'busy', 'detail': f"proposal {st['current']} is waiting for an answer"}
            plan = _expand(prop['plan'])
            if not plan.get('leftovers'):
                return {'status': 'no_leftovers', 'ref': ref}
            done = {x['shipment_id'] for x in (prop.get('confirmed') or {}).get('shipments') or []}
            if any(x['shipment_id'] in done for d in _drafts(prop) if d.get('kind') == 'leftovers' for x in d['shipments']):
                return {'status': 'already_sent', 'ref': ref}
            if any(p.get('replaces') == ref and p['status'] in ('awaiting_ok', 'sent', 'confirmed', 'needs_files')
                   for p in st['proposals'].values()):
                return {'status': 'already_proposed', 'ref': ref}
            picking, need = {}, {}
            rows = list(self.d['stock_rows']())
            if not prop.get('ticket_units'):        # older proposals: their $0 cartons may not be picked yet
                for c in plan['cartons']:
                    picking[K.norm_sku(c.warehouse_sku)] = picking.get(K.norm_sku(c.warehouse_sku), 0) + c.units
            free = P.free_stock(self._less_on_tickets(st, rows, now))   # holds spill over as in the planner
            for c in plan['leftovers']:
                need[K.norm_sku(c.warehouse_sku)] = need.get(K.norm_sku(c.warehouse_sku), 0) + c.units
            short = sorted(f'{w} ({n} needed, {free.get(w, 0) - picking.get(w, 0)} free)' for w, n in need.items()
                           if n > free.get(w, 0) - picking.get(w, 0))
            if short:
                return {'status': 'short_stock', 'ref': ref, 'detail': '; '.join(short)}
            client = self.d['client']()
            if client is None:
                return {'status': 'error', 'detail': 'not connected to Amazon'}
            left, _kept, _moved = _trim(dict(plan, cartons=[]), set(), {})
            left['held'] = []
            note = (f'This is the leftover shipment from {ref}, which you said YES to. Its Amazon draft was cancelled when '
                    'the box labels failed to download, so it never went. These are the same cartons, set up again at '
                    "Amazon's price today.")
            return self._propose(client, st, s, left, now, note=note, replaces=ref)

    def _confirm(self, client, st, s, prop, now, subject, resume=False):
        """David's YES. resume (finish()): the YES was given earlier and Amazon may already hold
        part of it, so nothing is cancelled or set up again."""
        if client is None:
            return {'status': 'error', 'detail': 'not connected to Amazon'}
        drafts = _drafts(prop)
        broken = '; '.join(b for b in (_breaks_rules(d) for d in drafts) if b)
        if broken and resume:
            return {'status': 'refused', 'ref': prop['id'], 'detail': broken}
        if broken:                                  # $0 placement and UPS only, even on a YES (David, Dec 1 2026)
            self._cancel_quietly(client, prop, st, now, 'refused', broken)
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}',
                         f'<p>Nothing was confirmed. This draft {_esc(broken)}, and your rule is UPS only with a $0 '
                         'placement fee. I cancelled it at Amazon. The next run sends a new proposal.</p>')
            return {'status': 'refused', 'ref': prop['id'], 'detail': broken}
        # What Amazon holds right now, read before anything is confirmed: the YES was for the fee,
        # warehouses and units David saw, and Amazon's offers and UPS quotes run out (David, Dec 1
        # 2026: "make sure there are actually no placement fees ... make sure the pick ticket is accurate")
        stale, left_out = [], []
        for d in list(drafts):
            try:
                check = self.inbound.verify_draft(client, d, now)
            except Exception as e:                  # no answer: confirm nothing, keep it waiting
                if resume:
                    return {'status': 'check_failed', 'ref': prop['id'], 'detail': str(e)[:300]}
                self._log(st, now, 'check_failed', f"{prop['id']}: {e}")
                self._save(st)
                self._notify(s, s['david'], f'Re: {subject}',
                             '<p>Nothing was confirmed yet. Before confirming, I check the draft at Amazon, and Amazon '
                             f'did not answer ({_esc(M.amazon_reason(e))}). The shipment is still waiting for you: '
                             'please reply YES again in a few minutes.</p>')
                return {'status': 'check_failed', 'ref': prop['id'], 'detail': str(e)[:300]}
            if not resume:
                stale += check['problems']
            elif (check.get('placement') or {}).get('status') == 'ACCEPTED':
                pass                                # confirmed on the YES: only its files are missing
            elif check['problems']:                 # never confirmed, and Amazon changed or cancelled it since
                drafts.remove(d)
                left_out.append((d, '; '.join(check['problems'])))
        if not drafts:
            return {'status': 'nothing_to_finish', 'ref': prop['id'],
                    'detail': '; '.join(why for _d, why in left_out)}
        if stale:                                   # Amazon changed it since David saw it: set it up again
            why = '; '.join(stale)
            self._cancel_quietly(client, prop, st, now, 'replaced', f'Amazon changed the draft: {why}')
            out = self._propose(client, st, s, _expand(prop['plan']), now, replaces=prop['id'],
                                note=('Nothing was confirmed on your YES, because Amazon changed the draft after you '
                                      f'saw it: {why}. This is the same shipment set up again with what Amazon offers '
                                      'now. Please check it and reply YES again.'))
            return dict(out, replaced=prop['id'], detail=why)
        confirmed, failed = [], None                # the $0 shipment first, then the leftovers
        for d in drafts:
            try:
                confirmed.append((d, self.inbound.confirm_draft(client, d)))
            except Exception as e:
                failed = (d, e)
                break
        if failed and getattr(failed[1], 'confirmed', False):
            # Amazon confirmed the shipment, then its files (FBA id, boxes, labels) could not be read:
            # it exists at Amazon, nothing is cancelled, and finish() picks up from here (Dec 1 2026)
            e = failed[1]
            prop.update(status='needs_files', error=str(e)[:500])
            st['current'] = None
            self._log(st, now, 'files_failed', f"{prop['id']}: {e}")
            self._save(st)
            if not resume:
                self._notify(s, s['david'], f'Re: {subject}',
                             '<p>Amazon confirmed the shipment, but its box labels could not be downloaded yet '
                             f'({_esc(M.amazon_reason(e))}). Nothing has gone to Transcal yet, and nothing needs doing in '
                             'Seller Central. Transcal gets the labels, packing lists and pick ticket once the download '
                             'is fixed.</p>')
            return {'status': 'needs_files', 'ref': prop['id'], 'detail': str(e)[:300]}
        if not confirmed and resume:                # an earlier YES: never cancel what Amazon may already hold
            return {'status': 'confirm_failed', 'ref': prop['id'], 'detail': str(failed[1])[:300]}
        if not confirmed:
            e = failed[1]
            for d in drafts[1:]:                    # never touched: cancel, so only the failed one needs a look
                try:
                    self.inbound.cancel_draft(client, d['inbound_plan_id'])
                except Exception:
                    pass
            prop.update(status='failed', error=str(e)[:500])
            st['current'] = None
            self._log(st, now, 'confirm_failed', f"{prop['id']}: {e}")
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}', f'<p>Amazon would not confirm the shipment: {_esc(str(e))}</p>'
                                                          '<p>Nothing was sent to Transcal. Please check Send to Amazon in Seller Central.</p>')
            return {'status': 'confirm_failed', 'detail': str(e)[:300]}
        done_ships = [x for _d, done in confirmed for x in done['shipments']]
        prop['status'] = 'confirmed'
        if not (resume and prop.get('confirmed')):
            prop['confirmed'] = {'shipments': [{k: x.get(k) for k in ('shipment_id', 'confirmation_id', 'fc', 'boxes',
                                                                    'address_source')} for x in done_ships],
                                 'at': _iso(now)}
        ids = ', '.join(f"{x['confirmation_id']} ({x['fc']})" for x in done_ships)
        # what Transcal will pick, and its count of those rows now, so the next run does not plan the
        # same cartons again before the count shows them gone (Dec 2 2026 audit)
        units = {}
        for d, _done in confirmed:
            for x in d['shipments']:
                for wh, c in x['cartons']:
                    units[K.norm_sku(wh)] = units.get(K.norm_sku(wh), 0) + sum(int(q) for q in c.values())
        if not prop.get('ticket_units'):
            prop['ticket_units'] = units
            try:
                prop['ticket_stock'] = {K.norm_sku(r.sku): int(r.transcal or 0) for r in self.d['stock_rows']()
                                        if K.norm_sku(r.sku) in units}
            except Exception:
                prop['ticket_stock'] = {}
        st['current'] = None
        self._save(st)                              # Amazon holds it now: kept before anything below can fail
        try:
            return self._after_confirm(st, s, prop, now, subject, confirmed, failed, left_out, ids, done_ships, resume)
        except Exception as e:
            prop.update(status='needs_files', error=f'after Amazon confirmed: {e}'[:500])
            self._log(st, now, 'transcal_step_failed', f"{prop['id']}: {e}")
            self._save(st)
            self._notify(s, s['david'], f'Re: {subject}',
                         '<p>Amazon confirmed the shipment, but the email to Transcal could not be finished '
                         f'({_esc(str(e)[:200])}). Nothing more needs doing in Seller Central; Transcal gets its email '
                         'with the labels and pick ticket once this is fixed.</p>')
            return {'status': 'needs_files', 'ref': prop['id'], 'detail': str(e)[:300]}

    def _after_confirm(self, st, s, prop, now, subject, confirmed, failed, left_out, ids, done_ships, resume):
        """Transcal's email and David's note, once Amazon holds the shipment. A plan whose Transcal
        email already went (an earlier try) is never emailed again."""
        # ONE Transcal email for the whole shipment, with ONE pick ticket that has every FBA shipment
        # of both Amazon plans on it, and for every FBA shipment the label file (FBA box labels AND
        # UPS labels) and the packing list CSV, in David's own Amazon email (David, Dec 14 2026:
        # "combine shipments as that would be less pick tickets for my warehouse"; until then, Dec 1
        # 2026, each Amazon plan had its own email and ticket)
        snap = self.d['store_get'](SNAPSHOT) or {}
        titles = {str(r[0]): str(r[4]) for r in snap.get('listings') or [] if len(r) > 4}
        packing_list = getattr(self.inbound, 'packing_list_csv', _inbound_module.packing_list_csv)
        reply_to = self._transcal_reply_to(s)     # people + the agent's mailbox, so it sees Transcal's answer
        to = self._transcal_to(s)
        no_list, ups_missing, mails, tickets, all_ok = [], [], [], [], True
        todo = [(d, done) for d, done in confirmed                 # a plan emailed on an earlier try is done
                if d.get('inbound_plan_id') not in (prop.get('transcal_sent') or [])]
        if todo:
            t_ships = [sh for d, done in todo for sh in self.inbound.ticket_shipments(d, done)]
            ships = [x for _d, done in todo for x in done['shipments']]
            units = sum(sum(c.units for c in sh.cartons) for sh in t_ships)
            ticket = _attach(T.ticket_filename(now, _ticket_label(t_ships)), T.build_ticket(t_ships))
            tickets.append(ticket)
            files = []
            for d, done in todo:
                for x in done['shipments']:
                    data = packing_list(x, titles=titles, prep_types=d.get('prep_types') or {})
                    if data:
                        files.append(_attach(f"{x['confirmation_id']}.csv", data))
                    else:
                        no_list.append(x['confirmation_id'])
                    files.append(_attach(f"{x['confirmation_id']}.pdf", x['labels_pdf']))
            files.append(ticket)
            missing = [x['confirmation_id'] for x in ships if x.get('ups_labels_missing')]
            ups_missing += missing
            kinds = {'sizes' if K.split_sku(wh).size else 'prepacks'
                     for d, _done in todo for x in d['shipments'] for wh, _c in x['cartons']}
            subject_t = f'Original Brands - Amazon Shipment {units} pieces'
            ok, detail = self._email(to, subject_t, _transcal_body(kinds, len(ships) == 1, missing,
                                                                   s.get('transcal_signature'), now=now),
                                     files, reply_to=reply_to)
            all_ok = ok
            these = ', '.join(f"{x['confirmation_id']} ({x['fc']})" for x in ships)
            mails.append((subject_t, these, ok, detail, files))
            if ok:                                  # tracked until Transcal answers (follow_up_transcal)
                prop.setdefault('transcal_mails', []).append(_mail_entry(subject_t, units, ships, _iso(now)))
                prop.setdefault('transcal_sent', []).extend(d.get('inbound_plan_id') for d, _done in todo)
                self._save(st)                      # a later failure must not send it twice
            self._log(st, now, 'sent_to_transcal' if ok else 'transcal_email_failed', f"{prop['id']}: {these} {detail}")
        prop['status'] = 'sent' if all_ok else 'confirmed'
        st['current'] = None
        self._save(st)
        lines = ''.join(f"<li>{_esc(subj)}: {_esc(these)}" + ('' if ok else f' (the email failed: {_esc(str(det))})')
                        + '</li>' for subj, these, ok, det, _f in mails)
        both = len(confirmed) == 2
        note = (f"<p>Done. Amazon confirmed {'both shipments' if both else 'the shipment'}, and Transcal got one email "
                f"with one pick ticket{' for both' if both else ''}, the FBA and UPS labels and the packing lists:</p>"
                if all_ok else
                '<p>Amazon confirmed the shipment, but an email to Transcal failed. Its files are attached so you can '
                'forward them.</p>') + f'<ul>{lines}</ul>'
        files = tickets if all_ok else [f for _s, _t, ok, _d, fs in mails if not ok for f in fs]
        unread = [x['confirmation_id'] for x in done_ships if x.get('address_source') not in (None, 'label')]
        if unread:
            note += (f"<p>I could not read the ship-to address on the box labels for {_esc(', '.join(unread))}, so its "
                     "pick ticket uses Amazon's warehouse address. The address printed on the labels is the one that "
                     'counts.</p>')
        if no_list:
            note += (f"<p>Amazon did not return the box list for {_esc(', '.join(no_list))}, so no packing list went with "
                     'it. It can be downloaded from Send to Amazon in Seller Central.</p>')
        if ups_missing:
            note += (f"<p>Amazon's label file for {_esc(', '.join(ups_missing))} came back with the FBA box labels only, "
                     'no UPS labels. Please print the UPS labels in Send to Amazon in Seller Central and send them '
                     'to Transcal. Their email says they will follow.</p>')
        if failed:
            self._log(st, now, 'leftovers_confirm_failed', f"{prop['id']}: {failed[1]}")
            self._save(st)
            note += ('<p>The leftover shipment (the one with a placement fee) did not go through: '
                     f'{_esc(M.amazon_reason(failed[1]))}. Transcal only got the shipment above. The leftover '
                     'draft is still in Send to Amazon in Seller Central.</p>')
        for d, why in left_out:                     # finish(): a draft Amazon changed or cancelled after the YES
            what = 'The leftover shipment' if d.get('kind') == 'leftovers' else 'One shipment'
            note += (f'<p>{what} was not confirmed, because Amazon no longer has it as you approved it ({_esc(why)}). '
                     'Nothing went to Transcal for it. It needs a new proposal.</p>')
        if resume:
            note = '<p>The box labels downloaded this time, so this finishes your YES.</p>' + note
        self._notify(s, s['david'], f'Re: {subject}', note + f'<p>FBA shipments: {_esc(ids)}.</p>', files)
        return {'status': prop['status'], 'ref': prop['id'], 'shipments': ids}

    def _change(self, client, st, s, prop, drops, caps, now, subject, no_leftovers=False):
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
        had_leftovers = bool(plan.get('leftovers'))
        new_plan, kept, moved = _trim(plan, drops, caps, minimum, no_leftovers=no_leftovers)
        self._cancel_quietly(client, prop, st, now, 'replaced', 'David asked for changes')
        changes = [f'dropped {b}' for b in sorted(drops)]
        if no_leftovers:
            changes.append('the leftover shipment is dropped, so there is no placement fee' if had_leftovers
                           else 'there was no leftover shipment to drop')
        for b, n in sorted(caps.items()):
            got = kept.get(b, 0)
            if n >= before.get(b, 0):
                changes.append(f'{b} stays at {got} cartons')
            elif got == n and moved.get(b):
                changes.append(f'{b} cut to {n} cartons. That is under {minimum} identical cartons, so they go in the '
                               'leftover shipment, which pays a placement fee')
            elif got == n:
                changes.append(f'{b} cut to {n} cartons')
            elif not got:
                changes.append(f'{b} left out')
            else:
                changes.append(f'{b} cut to {got} cartons, the closest to {n} that keeps {minimum} or more of each '
                               'carton type for a $0 placement fee')
        if not _all_cartons(new_plan):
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
    """'' when a draft keeps David's shipping rules, else what breaks them. Every draft ships UPS;
    only the leftover draft (cartons Transcal has fewer than 5 of) may pay a placement fee.
    Drafts made before Dec 1 2026 carry no kind and could carry a fee."""
    fee = float((draft or {}).get('placement_fee') or 0)
    if fee > _inbound_module.FREE and (draft or {}).get('kind') != 'leftovers':
        return f'has a ${fee:,.2f} placement fee'
    other = sorted({str(x.get('carrier') or '?') for x in (draft or {}).get('shipments') or []
                    if not _inbound_module.is_ups(x.get('carrier') or 'UPS')})
    if other:
        return 'ships with ' + ', '.join(other) + ' instead of UPS'
    banned = sorted({f'{K.base_of(wh)} ({P.excluded_brand(K.base_of(wh))})'
                     for x in (draft or {}).get('shipments') or [] for wh, _c in x.get('cartons') or []
                     if P.excluded_brand(K.base_of(wh))})
    if banned:                                      # Ben Sherman and Chaps never go (David, Dec 1 2026)
        return 'holds ' + ', '.join(banned) + ', a brand the agent never sends to Amazon'
    return ''


def _attach(filename, data):
    return {'filename': filename, 'content': base64.b64encode(data).decode('ascii')}


def _ny(dt=None):
    """dt (UTC; naive counts as UTC) on David's clock in New York."""
    dt = dt or datetime.now(timezone.utc)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        return dt.astimezone(ZoneInfo('America/New_York'))
    except Exception:                               # no time zone data: Eastern standard time
        return dt.astimezone(timezone(timedelta(hours=-5)))


def _greeting(now=None):
    """'Good morning' before noon, 'Good afternoon' until 5pm, then 'Good evening', on David's
    clock in New York (Dec 1 2026: "why is it saying good morning its 4pm")."""
    hour = _ny(now).hour
    return 'Good morning' if hour < 12 else ('Good afternoon' if hour < 17 else 'Good evening')


_WEEKDAYS = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')


def _ship_days_of(s):
    """The weekdays (0 = Monday) the morning run plans a shipment on; empty or unreadable: every weekday."""
    days = set()
    for x in s.get('ship_days') or []:
        try:
            if 0 <= int(x) <= 6:
                days.add(int(x))
        except (TypeError, ValueError):
            continue
    return days or {0, 1, 2, 3, 4}


def _ship_day(s, now):
    """True on a day the morning run plans a shipment (New York): one shipment a week, so Transcal
    gets fewer pick tickets (David, Dec 14 2026)."""
    return _ny(now).weekday() in _ship_days_of(s)


def _ship_days_text(s):
    days = sorted(_ship_days_of(s))
    return 'weekdays' if days == [0, 1, 2, 3, 4] else _join_words([_WEEKDAYS[d] + 's' for d in days])


def _join_words(items):
    return items[0] if len(items) == 1 else ', '.join(items[:-1]) + ' and ' + items[-1]


def _business_hours(now):
    """Weekdays 9am to 5pm in New York: when a follow-up may go out."""
    t = _ny(now)
    return t.weekday() < 5 and 9 <= t.hour < 17


def _add_business_days(dt, n):
    """dt plus n weekdays on the New York calendar (Saturday and Sunday do not count), same
    clock time, back in UTC."""
    t, left = _ny(dt), int(n)
    while left > 0:
        t = (t.replace(tzinfo=None) + timedelta(days=1)).replace(tzinfo=t.tzinfo)
        if t.weekday() < 5:
            left -= 1
    return t.astimezone(timezone.utc)


def _parse(stamp):
    return datetime.strptime(str(stamp)[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc)


def _day(dt):
    t = _ny(dt)
    return f'{t:%A, %B} {t.day}'


def _sent_at_text(stamp):
    """'Monday, December 7 at 8:21 AM' (New York) for a stored UTC stamp."""
    t = _ny(_parse(stamp))
    return f"{_day(t)} at {t.hour % 12 or 12}:{t.minute:02d} {'AM' if t.hour < 12 else 'PM'}"


def _domain(addr):
    a = str(addr or '').strip().lower()
    return a.rsplit('@', 1)[-1] if '@' in a else ''


def _transcal_domains(s, mailbox=None):
    """The warehouse's own email domains: those of transcal_to and transcal_cc, less ours (David's,
    the approvers', the watchers' and the agent's)."""
    ours = {_domain(a) for a in [s.get('david'), mailbox] + list(s.get('approvers') or []) + list(s.get('watchers') or [])}
    theirs = list(s.get('transcal_to') or []) + list(s.get('transcal_cc') or [])
    return {_domain(a) for a in theirs} - ours - {''}


_EMAIL = re.compile(r'^[^@\s,;<>]+@[^@\s,;<>]+\.[a-z]{2,}$', re.I)


def _typed_setting(key, value, default):
    """A setting as its default's type (Dec 2 2026 audit: "paused": "false" paused the agent and a
    watchers string became one-letter addresses). Lists of addresses: lower case, valid ones only."""
    if isinstance(default, bool):
        if isinstance(value, str):
            return value.strip().lower() in ('1', 'true', 'yes', 'on')
        return bool(value)
    if isinstance(default, int) and not isinstance(default, bool):
        try:
            return int(value)
        except (TypeError, ValueError):
            return default
    if isinstance(default, list):
        items = re.split(r'[\s,;]+', value) if isinstance(value, str) else list(value or [])
        if key in ('approvers', 'watchers', 'transcal_to', 'transcal_cc', 'profit_to'):
            return [str(x).strip().lower() for x in items if _EMAIL.match(str(x).strip())]
        return items
    if key == 'david':
        v = str(value or '').strip().lower()
        return v if _EMAIL.match(v) else default
    if key == 'seller_id':
        return str(value or '').strip()
    return value


def _mail_entry(subject, units, ships, sent_at):
    """A Transcal shipment email the agent tracks until Transcal answers it."""
    return {'subject': subject, 'units': int(units), 'fba_ids': [x['confirmation_id'] for x in ships],
            'fcs': [x['fc'] for x in ships], 'sent_at': sent_at, 'replied_at': None, 'reply_from': None,
            'followups': [], 'david_told_at': None, 'replies_visible': True}


def _tracked_for(st, units, text):
    """(entry, proposal) a Transcal answer belongs to: the same piece count; of several, the one
    whose FBA id the answer quotes, else the newest still open."""
    found = [(e, p) for p in st['proposals'].values() for e in p.get('transcal_mails') or []
             if units is None or int(e.get('units') or 0) == units]
    if not found:
        return None, None
    body = str(text or '').upper()
    quoted = [(e, p) for e, p in found if any(str(f).upper() in body for f in e.get('fba_ids') or [])]
    pool = quoted or [(e, p) for e, p in found if not e.get('replied_at')] or found
    return max(pool, key=lambda ep: ep[0].get('sent_at') or '')


def _ship_text(entry):
    return ', '.join(f'{f} ({c})' for f, c in zip(entry.get('fba_ids') or [], entry.get('fcs') or []))


def _sign(signature):
    sig = [x for x in str(signature or 'Versa Amazon team').splitlines() if x.strip()]
    return '<p>Thanks,</p><p>--<br>' + '<br>'.join(_esc(x) for x in sig) + '</p>'


def _follow_up_body(entry, sent, signature=None, now=None):
    """The follow-up to Transcal, in David's email voice, on the same thread."""
    lines = [f'{_greeting(now)} Transcal,',
             f'Just following up on this Amazon shipment from {_day(sent)}: {_ship_text(entry)}.',
             'Please confirm you received it and let me know when it will be ready to ship.']
    return ''.join(f'<p>{_esc(x)}</p>' for x in lines) + _sign(signature)


def _transcal_body(kinds, single_facility=False, ups_to_follow=None, signature=None, now=None):
    """David's own Amazon email to Transcal, line for line (Sep 1 2026; the same since July): one
    email per shipment, both Amazon plans in it (Dec 14 2026). kinds: {'prepacks', 'sizes'} = how the cartons are packed;
    single_facility: the plan goes to one Amazon warehouse (David's Jul 6 line); ups_to_follow: FBA
    shipment ids whose UPS labels Amazon did not return with the box labels. signature: the
    settings' transcal_signature lines (kept out of this public repo), else the agent's name.
    now: when it is sent, for the greeting (his emails say "Good morning" because he sends them
    in the morning)."""
    lines = [f'{_greeting(now)} Transcal,', 'Please see the attached new shipment for Amazon.',
             'Please prep the cartons to include both FBA and shipping labels.',
             'No individual unit preparation is required!']
    kinds = set(kinds or ())
    if kinds == {'prepacks'}:
        lines.append('Please note this shipment is only prepacked units.')
    elif kinds == {'sizes'}:
        lines.append('Please note this shipment is only units packed by size.')
    elif kinds:
        lines.append('Please note this shipment includes units in prepacks as well as units packed by size.')
    if single_facility:
        lines.append('This shipment is going to a single facility.')
    if ups_to_follow:
        lines.append(f"The UPS labels for {', '.join(ups_to_follow)} will follow in a separate email.")
    # Transcal books the trucks itself now, so the email only asks to hear when it leaves
    # (David, Dec 22 2026); it used to offer to schedule the pickup.
    lines.append('Please let me know once this ships out.')
    return ''.join(f'<p>{_esc(x)}</p>' for x in lines) + _sign(signature)


def _ticket_label(ships):
    """The pick ticket's name: the Amazon warehouse when there is one, else how many FBA shipments."""
    return ships[0].fc if len(ships) == 1 else f'{len(ships)} FBA Shipments'


_STORAGE_FULL = re.compile(r'FBA_INB_0132|exceeds the allowed volume', re.I)


def _shrink(plan, keep_share):
    """(plan, [(style, units)]): the plan without its slowest sellers, so it holds about keep_share of
    its units, when Amazon's storage limit for the storage type is full (Dec 14 2026). Slowest by
    what each sells a month (its pace in stock when it was out at Amazon); the launch quantities
    David set go last. Whole styles wait, so every carton type left keeps its 5+ cartons."""
    def pace(st):
        return float(st.get('in_stock_pace') or st.get('est_velocity') or st.get('velocity') or 0)
    order = sorted(plan['styles'], key=lambda st: (st.get('tier') == 'LAUNCH', pace(st), st['base']))
    target = plan['totals']['units'] * keep_share
    left, dropped = plan['totals']['units'], []
    for st in order:
        if left <= target or len(dropped) == len(order) - 1:
            break
        dropped.append((st['base'], st['units']))
        left -= st['units']
    if not dropped:
        return plan, []
    new, _kept, _moved = _trim(plan, {b for b, _u in dropped}, {})
    return new, dropped


def _subject_of(prop):
    """The proposal email's subject, for a proposal made before it was stored (Dec 1 2026)."""
    t = prop.get('totals') or {}
    d = datetime.strptime(prop['created'], '%Y-%m-%dT%H:%M:%SZ')
    return (f"Amazon shipment for your OK: {t.get('cartons', 0)} cartons, {t.get('units', 0):,} units "
            f"({d.month}/{d.day}) [ref {prop['id']}]")


def _drafts(prop):
    """A proposal's Amazon drafts: 'drafts' (the $0 one, then the leftovers) or, before Dec 1
    2026, the single 'draft'."""
    if prop.get('drafts') is not None:
        return list(prop['drafts'])
    return [prop['draft']] if prop.get('draft') else []


def _all_cartons(plan):
    """Every carton on a plan: the $0 shipment's, then the leftover shipment's."""
    return list(plan.get('cartons') or []) + list(plan.get('leftovers') or [])


def _most_supplied(plan, which):
    """(SKUs of the carton type, style, size, days) for the carton type in one part of the plan
    whose sizes already have the most days of supply at Amazon: the likeliest product behind an
    unnamed FBA_INB_0128 ("You already have high days of supply for this ASIN")."""
    info = {}
    for st in plan['styles']:
        for ln in st['lines']:
            at, sold = int(ln.get('at_amazon') or 0), int(ln.get('sold30') or 0)
            days = round(at / (sold / 30.0)) if sold else (10 ** 6 if at else 0)
            info[ln.get('amazon_sku')] = (days, st['base'], ln.get('size'))
    best = None
    for c in plan.get(which) or []:
        for m in c.contents:
            days, style, size = info.get(m, (0, K.base_of(c.warehouse_sku), ''))
            if best is None or days > best[0]:
                best = (days, set(c.contents), style, size)
    if not best or best[0] <= 0:
        return set(), '', '', 0
    days, skus, style, size = best
    return skus, style, size, (days if days < 10 ** 6 else 'many')


def _without_skus(plan, skus, only=None):
    """The plan without every carton that holds one of these seller SKUs (whole carton types go,
    so the $0 shipment keeps 5+ identical cartons of every type that stays). only='leftovers': the
    $0 shipment's draft already exists at Amazon, so only the leftovers change (Dec 2 2026 audit)."""
    keep = lambda cs: [c for c in cs if not (set(c.contents) & skus)]
    cartons = plan['cartons'] if only == 'leftovers' else keep(plan['cartons'])
    new, _kept, _moved = _trim(dict(plan, cartons=cartons, leftovers=keep(plan.get('leftovers') or [])),
                               set(), {})
    return new


def _restocks_of(styles):
    """[{'base', 'size', 'sku'}] for the sizes these styles send to an Amazon listing that ran out."""
    out, seen = [], set()
    for st in styles:
        for ln in st.get('lines') or []:
            key = (st['base'], ln.get('size'))
            if ln.get('restock') and key not in seen:
                seen.add(key)
                out.append({'base': st['base'], 'size': ln.get('size'), 'sku': ln.get('amazon_sku')})
    return out


def _compact(plan):
    """A plan that survives JSON: cartons as [warehouse SKU, contents]."""
    return {'styles': plan['styles'], 'totals': plan['totals'], 'held': plan.get('held') or [],
            'min_cartons': plan.get('min_cartons'), 'restocks': plan.get('restocks') or [],
            'cartons': [[c.warehouse_sku, c.contents] for c in plan['cartons']],
            'leftovers': [[c.warehouse_sku, c.contents] for c in plan.get('leftovers') or []]}


def _expand(compact):
    return {'styles': compact['styles'], 'totals': compact['totals'], 'held': compact.get('held') or [],
            'min_cartons': compact.get('min_cartons'), 'restocks': compact.get('restocks') or [],
            'cartons': [T.Carton(w, c) for w, c in compact['cartons']],
            'leftovers': [T.Carton(w, c) for w, c in compact.get('leftovers') or []], 'skipped': []}


def _trim(plan, drops, caps, minimum=1, no_leftovers=False):
    """(plan, kept, moved): the plan without dropped styles (and without the leftover shipment when
    no_leftovers), with capped styles cut to about N cartons. In the $0 shipment every carton type
    keeps at least `minimum` identical cartons (Amazon's free split): prepacks first, then the
    sizes with the fewest days left. The style's leftovers fill what is left of N. When none of
    the style can stay in the $0 shipment (N under `minimum`), N cartons move to the leftover
    shipment, which pays a placement fee. kept = {style: cartons kept}, moved = {style: cartons
    moved to the leftover shipment}."""
    days_of = {(st['base'], ln['amazon_sku']): ln.get('days_left') for st in plan['styles'] for ln in st['lines']}
    free_by, left_by, bases = {}, {}, []
    for target, cartons in ((free_by, plan['cartons']), (left_by, plan.get('leftovers') or [])):
        for c in cartons:
            base = K.split_sku(c.warehouse_sku).base
            target.setdefault(base, []).append(c)
            if base not in bases:
                bases.append(base)
    keep_free, keep_left, count, kept, moved = [], [], {}, {}, {}
    for base in bases:
        if base in drops:
            continue
        free = sorted(free_by.get(base, []), key=lambda c: (not c.is_prepack, c.warehouse_sku))
        left = [] if no_leftovers else list(left_by.get(base, []))
        if base in caps:
            n = max(0, caps[base])
            types, order = {}, []
            for c in free:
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
            counts = P.fit_cartons([len(types[key]) for key in order], n, minimum)
            new_free = [c for key, m in zip(order, counts) for c in types[key][:m]]
            go_left = []
            if not new_free and n and not no_leftovers:   # under 5: these few pay the fee in the leftover shipment
                go_left = [c for key in order for c in types[key]][:n]
                if go_left:
                    moved[base] = len(go_left)
            room = n - len(new_free) - len(go_left)
            free, left = new_free, go_left + left[:max(0, room)]
        kept[base] = len(free) + len(left)
        if free or left:
            keep_free += free
            keep_left += left
            count[base] = (free, left)
    styles = []
    for st in plan['styles']:
        if st['base'] not in count:
            continue
        free, left = count[st['base']]
        info = {}
        for ln in st['lines']:
            info.setdefault((ln['warehouse_sku'], ln['amazon_sku']), ln)
        lines = {}
        for cs, leftover in ((free, False), (left, True)):
            for c in cs:
                for m, q in c.contents.items():
                    key = (c.warehouse_sku, m, leftover)
                    seed = info.get((c.warehouse_sku, m)) or {'warehouse_sku': c.warehouse_sku, 'amazon_sku': m,
                                                              'size': K.show_size(K.split_sku(m).size),
                                                              'kind': 'prepack' if c.is_prepack else 'single'}
                    ln = lines.setdefault(key, dict(seed, units=0, cartons=0, leftover=leftover))
                    ln['units'] += q
            for c in cs:                              # a prepack carton counts once per line it feeds
                for m in c.contents:
                    lines[(c.warehouse_sku, m, leftover)]['cartons'] += 1
        every = free + left
        new = dict(st)
        new['lines'] = sorted(lines.values(), key=lambda ln: (ln['leftover'], ln['kind'] != 'prepack', K.size_rank(ln['size'])))
        new['cartons'] = len(every)
        new['prepack_cartons'] = sum(1 for c in every if c.is_prepack)
        new['single_cartons'] = new['cartons'] - new['prepack_cartons']
        new['leftover_cartons'] = len(left)
        new['units'] = sum(c.units for c in every)
        styles.append(new)
    every = keep_free + keep_left
    return ({'styles': styles, 'cartons': keep_free, 'leftovers': keep_left, 'skipped': [],
             'held': plan.get('held') or [], 'min_cartons': plan.get('min_cartons'), 'restocks': _restocks_of(styles),
             'totals': {'styles': len(styles), 'cartons': len(every), 'units': sum(c.units for c in every)}}, kept, moved)

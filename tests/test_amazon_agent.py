"""amazon_agent.py: the daily run (plan, unconfirmed draft, email to David) and his replies
(YES, NO, changes). Everything is faked; synthetic styles and made-up addresses only."""
import base64
import io
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest import mock

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_agent as A  # noqa: E402
import amazon_inbound as I  # noqa: E402
import amazon_planner as P  # noqa: E402

DAVID = 'owner@example.test'
ASSISTANT = 'helper@example.test'
STRANGER = 'someone@example.test'
TRANSCAL = 'tickets@warehouse.example.test'
WAREHOUSE_PERSON = 'ops@warehouse.example.test'
AGENT_BOX = 'agent@example.test'
SLIM = {'S': 4, 'M': 8, 'MT': 4, 'L': 4, 'LT': 8, 'XL': 8}
NOW = datetime(2026, 11, 23, 13, 0, tzinfo=timezone.utc)
LATER = NOW + timedelta(hours=1)          # when David answers; the tests never read the real clock


def fixed_clock(case):
    p = mock.patch.object(A, '_now', lambda now=None: now or LATER)
    p.start()
    case.addCleanup(p.stop)


def snapshot():
    listings, sold, fba = [], {}, {}
    for base, sales in (('AMZZSU901SLS', 40), ('AMZZSU902SLS', 30)):
        for s in SLIM:
            sku = f'{base}-{s}-FBA'
            listings.append([sku, 'B0ZZ' + s, 'Active', 'AMAZON_NA', 'Test shirt'])
            sold[sku] = sales
            fba[sku] = [5, 0, 0, 0]
    return {'listings': listings, 'sold': sold, 'fba': fba, 'problems': [], 'counts': {}}


class FakeInbound:
    ready_window_start = staticmethod(I.ready_window_start)
    ticket_shipments = staticmethod(I.ticket_shipments)

    def __init__(self, fail_create=False, box_list=True, fee=0.0, leftover_fee=25.0, fail_leftovers=False, refuse=()):
        self.refuse = set(refuse)               # Amazon will not take these seller SKUs
        self.created, self.cancelled, self.confirmed, self.minimums, self.kinds = [], [], [], [], []
        self.fail_create = fail_create
        self.box_list = box_list
        self.fee = fee                          # placement fee of the main draft (0 under the $0 rule)
        self.leftover_fee = leftover_fee        # the leftover draft pays one
        self.fail_leftovers = fail_leftovers
        self.verified = []
        self.stale = {}                         # plan id -> what changed at Amazon; an Exception: no answer
        self.accepted = set()                   # plans Amazon confirmed
        self.files_fail = set()                 # plans whose labels fail once, after Amazon confirmed
        self.voided = set()                     # plans cancelled at Amazon
        self.max_cartons = None                 # Amazon's storage limit, as a carton count (Dec 14 2026)

    def verify_draft(self, client, draft, now=None):
        pid = draft['inbound_plan_id']
        self.verified.append(pid)
        if isinstance(self.stale, Exception):
            raise self.stale
        problems = list(self.stale.get(pid) or [])
        if pid in self.voided:
            problems.append('the plan is VOIDED at Amazon')
        return {'inbound_plan_id': pid, 'kind': draft.get('kind'), 'plan_status': 'VOIDED' if pid in self.voided else 'ACTIVE',
                'placement': {'status': 'ACCEPTED' if pid in self.accepted else 'OFFERED',
                              'fee': draft.get('placement_fee', 0), 'shipments': len(draft['shipments']),
                              'expiration': '2026-11-30T00:00:00Z', 'others': []},
                'shipments': [], 'transport': [{'fc': x['fc'], 'carrier': 'UPS', 'expiration': '2026-11-29T00:00:00Z'}
                                               for x in draft['shipments']],
                'problems': problems}

    def create_draft(self, client, name, source, cartons, box_spec, ready, min_identical=1, free_only=True, asins=None):
        self.minimums.append(min_identical)
        if self.fail_create:
            raise self.fail_create if isinstance(self.fail_create, Exception) else I.InboundError(
                'placement options', 'Amazon refused')
        if self.fail_leftovers and not free_only:
            raise I.InboundError('placement options', 'Amazon refused the small one')
        if self.max_cartons is not None and len(cartons) > self.max_cartons:
            raise I.InboundError('create the plan', 'FBA_INB_0132: ERROR: This product exceeds the allowed volume for '
                                                    'APPAREL storage. Click on the Storage Volume monitor to view the '
                                                    'maximum shipment volume for APPAREL storage.')
        named = sorted({m for c in cartons for m in c.contents} & self.refuse)
        if named:
            raise I.RefusedSkus('create the plan', f'ERROR: {named[0]} is closed', named)
        self.created.append([c.warehouse_sku for c in cartons])
        self.kinds.append('free' if free_only else 'leftovers')
        n = len(self.created)
        fc, addr = (('SWF2', {'line1': '557 Tuckahoe Road', 'line2': '', 'city': 'Yonkers', 'state': 'NY', 'zip': '10710'})
                    if free_only else
                    ('RDU2', {'line1': '2150 US HWY 70 Business West', 'line2': '', 'city': 'Smithfield', 'state': 'NC',
                              'zip': '27577'}))
        return {'inbound_plan_id': f'wf{n}', 'placement_option_id': f'pl{n}', 'kind': 'free' if free_only else 'leftovers',
                'placement_fee': self.fee if free_only else self.leftover_fee,
                'shipping_cost': 42.5 if free_only else 10.0, 'warnings': [], 'shipments': [
                    {'shipment_id': f'sh{n}', 'fc': fc, 'address': addr,
                     'address_source': 'label-verified', 'cartons': [[c.warehouse_sku, c.contents] for c in cartons],
                     'transport_option_id': f'to{n}', 'carrier': 'UPS', 'shipping_cost': 42.5 if free_only else 10.0}]}

    def confirm_draft(self, client, draft):
        self.confirmed.append(draft['inbound_plan_id'])
        self.accepted.add(draft['inbound_plan_id'])
        if draft['inbound_plan_id'] in self.files_fail:
            self.files_fail.discard(draft['inbound_plan_id'])
            raise I.ConfirmedNoFiles('box labels', "getLabels: HTTP 400 InvalidInput (Value null at 'cartonIdList')")
        cartons = draft['shipments'][0]['cartons']
        conf = 'FBATESTZZZZ' if draft.get('kind', 'free') == 'free' else 'FBATESTLEFT'
        boxes = [{'box_id': f'{conf}U{i + 1:06d}', 'quantity': 1, 'length': 24, 'width': 18, 'height': 9, 'weight': 22,
                  'items': [{'msku': m, 'asin': 'B0ZZ', 'fnsku': 'B0ZZ', 'quantity': q} for m, q in contents.items()]}
                 for i, (_wh, contents) in enumerate(cartons)] if self.box_list else []
        return {'shipments': [{'shipment_id': draft['shipments'][0]['shipment_id'], 'confirmation_id': conf,
                               'fc': draft['shipments'][0]['fc'], 'address': draft['shipments'][0]['address'],
                               'address_source': 'label-verified',
                               'boxes': len(cartons), 'labels_pdf': b'%PDF fake', 'box_list': boxes}], 'warnings': []}

    def cancel_draft(self, client, plan_id):
        self.cancelled.append(plan_id)


class Harness:
    def __init__(self, connected=True, configured=True, fail_create=False, box_list=True, stock=None, fee=0.0,
                 fail_leftovers=False):
        self.store = {}
        self.sent = []
        self.inbound = FakeInbound(fail_create, box_list, fee, fail_leftovers=fail_leftovers)
        self.rows = stock or [P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU902SLS', 360, 0)]
        self.incoming = {}                      # warehouse SKU -> production in Versa Docs not landed yet
        self.lots = []
        self.asked = []                         # the months the production check asked Amazon for
        self.agent = A.Agent({
            'client': (lambda: object()) if connected else (lambda: None),
            'store_get': lambda n: self.store.get(n), 'store_put': self.store.__setitem__,
            'stock_rows': lambda: list(self.rows),
            'prepack_resolver': lambda: (lambda base: SLIM),
            'meta_for': lambda base: {'brand': 'Testbrand'},
            'send_email': self._send, 'pull': lambda client: snapshot(), 'inbound': self.inbound,
            'mailbox': AGENT_BOX,
            'warehouse_rows': lambda: [{'sku': r.sku, 'on': r.transcal, 'incoming': self.incoming.get(r.sku, 0),
                                        'committed': r.hold, 'allocated': 0, 'amazon_apo': 0} for r in self.rows],
            'production_lots': lambda: list(self.lots),
            'monthly_sales': self._months,
            'catalog': lambda client, asins: {a: {'parent': 'B0ZZPARENT'} for a in asins}})
        if configured:
            self.agent.update_settings({'david': DAVID, 'approvers': [DAVID.upper()], 'transcal_to': [TRANSCAL],
                                        'source_address': {'name': 'Test Warehouse'}})

    def _send(self, to, subject, html, attachments, cc=None, reply_to=None):
        self.sent.append({'to': to, 'subject': subject, 'html': html, 'files': [a['filename'] for a in attachments],
                          'attachments': attachments, 'cc': cc, 'reply_to': reply_to})
        return True, 'ok'

    def _months(self, client, months, now, on_month=None):
        self.asked.append(list(months))
        sold = snapshot()['sold']                      # steady: every month sells what the 30 days did
        got = {m: dict(sold) for m in months}
        for m, v in got.items():
            if on_month:
                on_month(m, v)
        return got, []

    def ref(self):
        return self.store['state']['current']


class RunTests(unittest.TestCase):

    def test_waits_for_amazon_and_settings(self):
        h = Harness(connected=False)
        self.assertEqual('waiting', h.agent.run(NOW)['status'])
        h = Harness(configured=False)
        out = h.agent.run(NOW)
        self.assertEqual('not_configured', out['status'])
        self.assertIn('transcal_to', out['detail'])
        self.assertEqual([], h.sent)

    def test_a_run_emails_david_the_plan_with_both_files_and_ships_nothing(self):
        h = Harness()
        out = h.agent.run(NOW)
        self.assertEqual('proposed', out['status'])
        self.assertEqual(1, len(h.sent))
        mail = h.sent[0]
        self.assertEqual(DAVID, mail['to'])
        self.assertIn('[ref A1123a]', mail['subject'])
        self.assertEqual(['Amazon SKU List 11.23.xlsx', 'Transcal Pick Ticket 11.23 - SWF2 - draft A1123a.xlsx'], mail['files'])
        self.assertIn('UPS $42.50, $0.06 a unit. Placement fee $0.00.', mail['html'])
        self.assertEqual([5], h.inbound.minimums)                      # Amazon's free split: 5 of each carton
        self.assertIn('SWF2 in Yonkers, NY: 20 cartons', mail['html'])
        self.assertIn('From your last shipments', mail['html'])
        self.assertIn('the draft is cancelled', mail['html'])
        self.assertEqual([], h.inbound.confirmed)
        ticket = base64.b64decode(mail['attachments'][1]['content'])
        import openpyxl
        ws = openpyxl.load_workbook(io.BytesIO(ticket))['Order Import Template']
        self.assertEqual('PENDING-SWF2-A', ws['A3'].value)
        # a second run while David has not answered sends nothing new
        self.assertEqual('waiting_for_david', h.agent.run(NOW + timedelta(hours=2))['status'])
        self.assertEqual(1, len(h.sent))

    def test_unanswered_proposal_expires_and_a_new_one_goes_out(self):
        h = Harness()
        h.agent.run(NOW)
        out = h.agent.run(NOW + timedelta(days=4))                  # Friday: cancelled, and not a ship day
        self.assertEqual(('not_a_ship_day', 'shipments are planned on Mondays'), (out['status'], out['detail']))
        self.assertEqual(['wf1'], h.inbound.cancelled)
        self.assertEqual('expired', h.store['state']['proposals']['A1123a']['status'])
        self.assertEqual('proposed', h.agent.run(NOW + timedelta(days=7))['status'])      # the next Monday

    def test_over_amazons_storage_limit_the_slowest_sellers_wait_and_it_asks_again(self):
        # Dec 14 2026: FBA_INB_0132 on a 20,268 unit plan. The slowest style waits, the rest goes
        h = Harness()
        h.inbound.max_cartons = 12
        out = h.agent.run(NOW)
        self.assertEqual('proposed', out['status'])
        self.assertEqual(1, len(h.inbound.created))                   # only the plan that fit was made
        self.assertTrue(all(w.startswith('AMZZSU901SLS') for w in h.inbound.created[0]))   # 40 a month per size
        mail = h.sent[0]
        self.assertIn("storage limit for this kind of product is nearly full", mail['html'])
        self.assertIn('wait for the next shipment: AMZZSU902SLS (360 units)', mail['html'])
        # nothing fits even after trimming: reported, nothing waits
        h = Harness()
        h.inbound.max_cartons = 0
        self.assertEqual('draft_failed', h.agent.run(NOW)['status'])
        self.assertIsNone(h.store['state']['current'])

    def test_one_shipment_a_week_on_monday_unless_an_admin_runs_it(self):
        # David, Dec 14 2026: combine shipments, fewer pick tickets for Transcal
        h = Harness()
        tuesday = NOW + timedelta(days=1)
        self.assertEqual('not_a_ship_day', h.agent.run(tuesday)['status'])
        self.assertEqual(([], []), (h.sent, h.inbound.created))
        self.assertEqual('dry_run', h.agent.run(tuesday, dry_run=True)['status'])      # a dry run plans any day
        self.assertEqual('proposed', h.agent.run(tuesday, force=True)['status'])       # an admin's run goes
        h = Harness()
        h.agent.update_settings({'ship_days': [0, 3]})
        self.assertEqual('proposed', h.agent.run(NOW + timedelta(days=3))['status'])   # Thursday too
        self.assertEqual('Mondays and Thursdays', A._ship_days_text({'ship_days': ['0', '3']}))
        h = Harness()
        h.agent.run(NOW + timedelta(days=1), force=True, note='This replaces A0000z.', replaces='A0000z')
        self.assertIn('This replaces A0000z.', h.sent[0]['html'])
        self.assertEqual('A0000z', h.store['state']['proposals'][h.ref()]['replaces'])
        self.assertEqual('weekdays', A._ship_days_text({'ship_days': []}))

    def test_amazon_refusing_the_draft_is_reported_and_nothing_waits(self):
        h = Harness(fail_create=True)
        out = h.agent.run(NOW)
        self.assertEqual('draft_failed', out['status'])
        self.assertIn('could not be set up', h.sent[0]['subject'])
        self.assertIn('What Amazon said:', h.sent[0]['html'])
        self.assertEqual(['Amazon SKU List 11.23.xlsx'], h.sent[0]['files'])
        self.assertIsNone(h.store['state']['current'])

    def test_no_free_placement_is_reported_as_the_rule(self):
        h = Harness(fail_create=I.RuleError('placement options', 'Amazon offered no placement without a fee. '
                                                                  'The cheapest was $61.20 for 1 warehouse'))
        self.assertEqual('draft_failed', h.agent.run(NOW)['status'])
        self.assertIn('keeps your rules (UPS only and a $0 placement fee)', h.sent[0]['html'])
        self.assertIn('<b>Why:</b> Amazon offered no placement without a fee. The cheapest was $61.20', h.sent[0]['html'])


class AuditFixTests(unittest.TestCase):
    """Dec 2 2026 audit of the agent: replies, refs, expiry, saving after Amazon confirms, the
    leftover draft, settings and the cross-worker lease."""

    def setUp(self):
        fixed_clock(self)
        self.h = Harness()
        self.h.agent.run(NOW)
        self.subject = 'Re: ' + self.h.sent[0]['subject']
        self.h.sent.clear()

    def test_only_a_reply_that_really_says_yes_ships(self):
        for text in ('Ok let me check with the team first', 'Send me the SKU list again', 'OK, cancel it',
                     'Sure, but hold until Monday', 'Confirm the fee first?', 'No problem, go ahead'):
            out = self.h.agent.handle_reply(DAVID, self.subject, text)
            self.assertEqual('not_understood', out['status'], text)
        self.assertEqual([], self.h.inbound.confirmed)
        self.assertEqual('sent', self.h.agent.handle_reply(DAVID, self.subject, 'yes your good to proceed')['status'])

    def test_a_plain_no_still_cancels(self):
        self.assertEqual('cancelled', self.h.agent.handle_reply(DAVID, self.subject, 'No thanks')['status'])

    def test_a_reply_that_names_no_shipment_never_acts(self):
        # the weekly production email has no [ref]: "Looks good" to it must not confirm the shipment
        out = self.h.agent.handle_reply(DAVID, 'Re: Amazon production check: 2 styles need more (12/7)', 'Looks good, thanks')
        self.assertEqual('no_ref', out['status'])
        self.assertEqual(([], []), (self.h.inbound.confirmed, self.h.sent))
        self.h.agent.handle_reply(DAVID, 'Amazon shipment', 'Yes')                 # a bare YES gets a pointer
        self.assertIn('[ref A1123a]', self.h.sent[-1]['html'])
        self.assertEqual([], self.h.inbound.confirmed)

    def test_a_yes_after_the_email_expired_confirms_nothing(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'YES', now=NOW + timedelta(days=4))
        self.assertEqual('expired', out['status'])
        self.assertEqual([], self.h.inbound.confirmed)
        self.assertEqual(['wf1'], self.h.inbound.cancelled)

    def test_amazon_confirming_is_saved_even_when_the_transcal_step_fails(self):
        real = self.h.agent._after_confirm
        self.h.agent._after_confirm = lambda *a, **k: (_ for _ in ()).throw(RuntimeError('snapshot unreadable'))
        out = self.h.agent.handle_reply(DAVID, self.subject, 'YES')
        self.assertEqual('needs_files', out['status'])
        prop = self.h.store['state']['proposals']['A1123a']
        self.assertEqual(('needs_files', None), (prop['status'], self.h.store['state']['current']))
        self.assertTrue(prop['confirmed']['shipments'])                   # what Amazon holds is on record
        self.h.agent._after_confirm = real
        again = self.h.agent.handle_reply(DAVID, self.subject, 'YES')
        self.assertEqual('not_waiting', again['status'])                  # never confirmed twice

    def test_refs_never_repeat(self):
        st = {'proposals': {f'A1123{c}': {} for c in 'abcdefghijklmnopqrstuvwxyz'}}
        self.assertEqual('A1123aa', self.h.agent._ref(st, NOW))

    def test_settings_keep_their_types(self):
        s = self.h.agent.update_settings({'paused': 'false', 'watchers': 'a@x.test, b@y.test', 'expire_days': '5',
                                          'approvers': ['OWNER@example.test', 'not an email']})
        self.assertEqual((False, ['a@x.test', 'b@y.test'], 5, ['owner@example.test']),
                         (s['paused'], s['watchers'], s['expire_days'], s['approvers']))

    def test_a_worker_that_cannot_get_the_lease_changes_nothing(self):
        class Busy:
            def acquire(self, wait):
                return False

            def release(self):
                pass
        self.h.agent.d['lease'] = Busy()
        with self.assertRaises(A.AgentBusy):
            self.h.agent.handle_reply(DAVID, self.subject, 'YES')
        self.assertEqual([], self.h.inbound.confirmed)
        self.assertEqual('busy', self.h.agent.follow_up_transcal(NOW + timedelta(days=3, hours=2))['status'])


class ReplyTests(unittest.TestCase):

    def setUp(self):
        fixed_clock(self)
        self.h = Harness()
        self.h.agent.run(NOW)
        self.subject = 'Re: ' + self.h.sent[0]['subject']
        self.h.sent.clear()

    def test_yes_confirms_and_sends_transcal_the_ticket_and_labels(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'Yes, send it\n\nOn Mon, Versa Amazon Agent wrote:\n> drop AMZZSU901SLS')
        self.assertEqual('sent', out['status'])
        self.assertEqual(['wf1'], self.h.inbound.confirmed)
        to_transcal, to_david = self.h.sent
        self.assertEqual([TRANSCAL], to_transcal['to'])
        self.assertTrue(to_transcal['subject'].startswith('Original Brands - Amazon Shipment'))
        self.assertEqual(['FBATESTZZZZ.csv', 'FBATESTZZZZ.pdf', 'Transcal Pick Ticket 11.23 - SWF2.xlsx'],
                         to_transcal['files'])
        # David's own Amazon email, line for line; every carton is a prepack and it goes to one warehouse
        for line in ('Good morning Transcal,', 'Please see the attached new shipment for Amazon.',
                     'Please prep the cartons to include both FBA and shipping labels.',
                     'No individual unit preparation is required!', 'Please note this shipment is only prepacked units.',
                     'This shipment is going to a single facility.',
                     'Please let me know once this ships out.', 'Thanks,'):
            self.assertIn(line, to_transcal['html'])
        self.assertNotIn('pickup', to_transcal['html'].lower())          # Transcal books its own trucks (Dec 22 2026)
        self.assertEqual([DAVID, AGENT_BOX], to_transcal['reply_to'])   # a person, and the agent sees they answered
        packing = base64.b64decode(to_transcal['attachments'][0]['content']).decode('utf-8')
        self.assertIn('"Shipment ID","FBATESTZZZZ"', packing)
        self.assertIn('FBATESTZZZZU000001', packing)
        self.assertIn('FBATESTZZZZ (SWF2)', to_david['html'])
        self.assertNotIn('box list', to_david['html'])
        self.assertEqual('sent', self.h.store['state']['proposals']['A1123a']['status'])
        again = self.h.agent.handle_reply(DAVID, self.subject, 'yes')
        self.assertEqual('not_waiting', again['status'])                 # a second YES does nothing

    def test_a_yes_checks_amazon_first(self):
        self.h.agent.handle_reply(DAVID, self.subject, 'YES')
        self.assertEqual(['wf1'], self.h.inbound.verified)
        self.assertEqual(['wf1'], self.h.inbound.confirmed)
        v = self.h.agent.verify_current('A1123a')                       # read-only, any time
        self.assertEqual(('sent', [], '2026-11-29T00:00:00Z', '2026-11-26T13:00:00Z'),
                         (v['status'], v['problems'], v['amazon_expires'], v['proposal_expires']))

    def test_a_draft_amazon_changed_is_set_up_again_not_confirmed(self):
        self.h.inbound.stale = {'wf1': ['the placement offer expired at 2026-11-23T13:30:00Z']}
        out = self.h.agent.handle_reply(DAVID, self.subject, 'YES')
        self.assertEqual(('proposed', 'A1123a'), (out['status'], out['replaced']))
        self.assertEqual([], self.h.inbound.confirmed)                  # nothing confirmed, nothing to Transcal
        self.assertEqual(['wf1'], self.h.inbound.cancelled)
        self.assertEqual(2, len(self.h.inbound.created))                # the same plan, set up again
        self.assertEqual(self.h.inbound.created[0], self.h.inbound.created[1])
        (mail,) = self.h.sent
        self.assertEqual(DAVID, mail['to'])
        self.assertIn('[ref A1123b]', mail['subject'])
        self.assertIn('Nothing was confirmed on your YES, because Amazon changed the draft after you saw it: the '
                      'placement offer expired at 2026-11-23T13:30:00Z.', mail['html'])
        self.assertEqual('replaced', self.h.store['state']['proposals']['A1123a']['status'])

    def test_no_answer_from_amazon_confirms_nothing_and_keeps_it_waiting(self):
        self.h.inbound.stale = I.InboundError('placement options', 'HTTP 503 Service Unavailable')
        out = self.h.agent.handle_reply(DAVID, self.subject, 'YES')
        self.assertEqual('check_failed', out['status'])
        self.assertEqual(([], []), (self.h.inbound.confirmed, self.h.inbound.cancelled))
        self.assertEqual('awaiting_ok', self.h.store['state']['proposals']['A1123a']['status'])
        self.assertIn('please reply YES again in a few minutes', self.h.sent[0]['html'])
        self.h.inbound.stale = {}
        self.assertEqual('sent', self.h.agent.handle_reply(DAVID, self.subject, 'YES')['status'])

    def _with_leftovers(self):
        """A1123b: the $0 draft wf2 and the leftover draft wf3, after "only 2 cartons of 902"."""
        self.h.agent.handle_reply(DAVID, self.subject, 'only 2 cartons of AMZZSU902SLS')
        subject = 'Re: ' + self.h.sent[-1]['subject']
        self.h.sent.clear()
        return subject

    def test_labels_that_fail_after_amazon_confirmed_cancel_nothing_and_finish_sends_them(self):
        subject = self._with_leftovers()
        self.h.inbound.files_fail = {'wf2'}
        out = self.h.agent.handle_reply(DAVID, subject, "Yes, you're good to proceed.")
        self.assertEqual('needs_files', out['status'])
        self.assertEqual(['wf1'], self.h.inbound.cancelled)             # the leftover draft is left alone
        (note,) = self.h.sent                                           # no Transcal email yet
        self.assertEqual(DAVID, note['to'])
        self.assertIn('Amazon confirmed the shipment, but its box labels could not be downloaded yet', note['html'])
        self.assertNotIn('would not confirm', note['html'])
        self.assertEqual('needs_files', self.h.store['state']['proposals']['A1123b']['status'])
        self.h.sent.clear()
        self.assertEqual('not_finishable', self.h.agent.finish('A1123a')['status'])      # replaced, never approved
        done = self.h.agent.finish('A1123b')
        self.assertEqual('sent', done['status'])
        self.assertEqual(['wf2', 'wf2', 'wf3'], self.h.inbound.confirmed)               # wf2 only read again
        to_transcal, note = self.h.sent                                  # one Transcal email for both (Dec 14 2026)
        self.assertEqual(['FBATESTZZZZ.csv', 'FBATESTZZZZ.pdf', 'FBATESTLEFT.csv', 'FBATESTLEFT.pdf',
                          'Transcal Pick Ticket 11.23 - 2 FBA Shipments.xlsx'], to_transcal['files'])
        self.assertTrue(note['html'].startswith('<p>The box labels downloaded this time, so this finishes your YES.</p>'))
        self.assertIn('Amazon shipment for your OK', note['subject'])
        self.assertIn('[ref A1123b]', note['subject'])
        self.assertEqual('not_finishable', self.h.agent.finish('A1123b')['status'])      # never twice

    def test_finish_leaves_out_a_draft_amazon_cancelled_and_says_so(self):
        subject = self._with_leftovers()
        self.h.inbound.files_fail = {'wf2'}
        self.h.agent.handle_reply(DAVID, subject, 'YES')
        self.h.sent.clear()
        self.h.inbound.voided = {'wf3'}
        self.assertEqual('sent', self.h.agent.finish('A1123b')['status'])
        free, note = self.h.sent
        self.assertEqual(['wf2', 'wf2'], self.h.inbound.confirmed)
        self.assertIn('The leftover shipment was not confirmed, because Amazon no longer has it as you approved it '
                      '(the plan is VOIDED at Amazon)', note['html'])

    def _free_went_leftovers_voided(self):
        subject = self._with_leftovers()
        self.h.inbound.files_fail = {'wf2'}
        self.h.agent.handle_reply(DAVID, subject, 'YES')
        self.h.inbound.voided = {'wf3'}
        self.assertEqual('sent', self.h.agent.finish('A1123b')['status'])
        self.h.sent.clear()

    def test_the_leftovers_can_be_proposed_again_after_the_free_shipment_went(self):
        self._free_went_leftovers_voided()
        out = self.h.agent.repropose_leftovers('A1123b')
        self.assertEqual(('proposed', 'A1123c'), (out['status'], out['ref']))
        self.assertEqual(['AMZZSU902SLS', 'AMZZSU902SLS'], self.h.inbound.created[-1])   # the same cartons
        self.assertEqual('leftovers', self.h.inbound.kinds[-1])
        (mail,) = self.h.sent
        self.assertEqual(DAVID, mail['to'])
        self.assertIn('2 cartons, 72 units', mail['subject'])
        self.assertIn('[ref A1123c]', mail['subject'])
        self.assertIn('This is the leftover shipment from A1123b, which you said YES to.', mail['html'])
        self.assertIn('What it sends: leftovers, with a placement fee', mail['html'])
        self.assertNotIn('NO LEFTOVERS', mail['html'])
        self.assertEqual('A1123b', self.h.store['state']['proposals']['A1123c']['replaces'])
        self.assertEqual('busy', self.h.agent.repropose_leftovers('A1123b')['status'])      # one at a time
        self.assertEqual('cancelled', self.h.agent.handle_reply(DAVID, 'Re: ' + mail['subject'], 'no')['status'])
        self.assertEqual('proposed', self.h.agent.repropose_leftovers('A1123b')['status'])  # a NO frees it again

    def test_leftovers_are_not_proposed_again_without_the_stock(self):
        self._free_went_leftovers_voided()
        self.h.rows[:] = [P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU902SLS', 50, 0)]
        out = self.h.agent.repropose_leftovers('A1123b')
        self.assertEqual(('short_stock', 'AMZZSU902SLS (72 needed, 50 free)'), (out['status'], out['detail']))
        self.assertEqual([], self.h.sent)
        self.assertEqual('no_proposal', self.h.agent.repropose_leftovers('A9999z')['status'])
        self.assertEqual('not_sent', self.h.agent.repropose_leftovers('A1123a')['status'])   # replaced, never sent

    def test_finish_needs_an_approvers_yes(self):
        subject = self._with_leftovers()
        st = self.h.store['state']
        st['proposals']['A1123b']['status'] = 'failed'
        self.assertEqual('not_approved', self.h.agent.finish('A1123b')['status'])
        self.assertEqual('no_proposal', self.h.agent.finish('A9999z')['status'])
        self.assertEqual([], self.h.inbound.confirmed)
        self.assertTrue(subject)

    def test_only_an_approver_can_ship(self):
        out = self.h.agent.handle_reply(STRANGER, self.subject, 'YES')
        self.assertEqual('ignored', out['status'])
        self.assertEqual([], self.h.inbound.confirmed)
        self.assertEqual([], self.h.sent)

    def test_no_cancels_the_draft(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'No thanks')
        self.assertEqual('cancelled', out['status'])
        self.assertEqual(['wf1'], self.h.inbound.cancelled)
        self.assertIn('Nothing was sent', self.h.sent[0]['html'])

    def test_drop_a_style_by_its_end_makes_a_new_draft(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'Drop 901SLS please')
        self.assertEqual('proposed', out['status'])
        self.assertEqual(['wf1'], self.h.inbound.cancelled)
        self.assertTrue(all(not w.startswith('AMZZSU901SLS') for w in self.h.inbound.created[-1]))
        self.assertIn('dropped AMZZSU901SLS', self.h.sent[0]['html'])
        self.assertIn('[ref A1123b]', self.h.sent[0]['subject'])
        self.assertEqual('replaced', self.h.store['state']['proposals']['A1123a']['status'])

    def test_cap_a_style(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'only 6 cartons of AMZZSU902SLS')
        self.assertEqual('proposed', out['status'])
        new = self.h.inbound.created[-1]
        self.assertEqual(6, sum(1 for w in new if w.startswith('AMZZSU902SLS')))
        self.assertTrue(any(w.startswith('AMZZSU901SLS') for w in new))
        self.assertIn('AMZZSU902SLS cut to 6 cartons', self.h.sent[0]['html'])

    def test_the_transcal_email_is_davids_own_amazon_email(self):
        body = A._transcal_body({'prepacks', 'sizes'}, False, None, 'Test Person | Test Title\nTest Street 1')
        self.assertIn('<p>Please note this shipment includes units in prepacks as well as units packed by size.</p>', body)
        self.assertNotIn('single facility', body)
        self.assertTrue(body.endswith('<p>Thanks,</p><p>--<br>Test Person | Test Title<br>Test Street 1</p>'))
        self.assertIn('Versa Amazon team', A._transcal_body({'prepacks'}))           # no signature set yet

    def test_the_greeting_follows_the_clock_in_new_york(self):
        utc = timezone.utc
        self.assertEqual('Good morning', A._greeting(datetime(2026, 12, 1, 14, 0, tzinfo=utc)))      # 9:00am EST
        self.assertEqual('Good afternoon', A._greeting(datetime(2026, 12, 1, 20, 48, tzinfo=utc)))   # 3:48pm EST
        self.assertEqual('Good evening', A._greeting(datetime(2026, 12, 1, 23, 30, tzinfo=utc)))     # 6:30pm EST
        self.assertEqual('Good morning', A._greeting(datetime(2026, 7, 6, 15, 30, tzinfo=utc)))      # 11:30am EDT
        self.assertEqual('Good afternoon', A._greeting(datetime(2026, 7, 6, 16, 30, tzinfo=utc)))    # 12:30pm EDT
        self.assertTrue(A._transcal_body({'prepacks'}, now=datetime(2026, 12, 1, 20, 48, tzinfo=utc))
                        .startswith('<p>Good afternoon Transcal,</p>'))

    def test_a_cut_under_five_cartons_goes_in_the_leftover_shipment_and_says_so(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'only 2 cartons of AMZZSU902SLS')
        self.assertEqual('proposed', out['status'])
        free, left = self.h.inbound.created[-2:]
        self.assertFalse(any(w.startswith('AMZZSU902SLS') for w in free))
        self.assertEqual(['AMZZSU902SLS', 'AMZZSU902SLS'], left)
        self.assertEqual(['free', 'leftovers'], self.h.inbound.kinds[-2:])
        self.assertIn('AMZZSU902SLS cut to 2 cartons. That is under 5 identical cartons, so they go in the leftover '
                      'shipment, which pays a placement fee', self.h.sent[0]['html'])

    def test_a_style_not_on_the_shipment_changes_nothing(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'drop AMZZSU999SLS')
        self.assertEqual('not_on_shipment', out['status'])
        self.assertEqual([], self.h.inbound.cancelled)

    def test_anything_else_gets_a_short_note(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'what is this?')
        self.assertEqual('not_understood', out['status'])
        self.assertIn('Reply YES', self.h.sent[0]['html'])

    def test_status_has_no_amazon_numbers(self):
        st = self.h.agent.status()
        self.assertTrue(st['ready'])
        self.assertEqual('awaiting_ok', st['current']['status'])
        self.assertNotIn('sold', repr(st))


class SwitchAndPreviewTests(unittest.TestCase):

    def setUp(self):
        fixed_clock(self)

    def test_paused_means_nothing_reaches_amazon_or_transcal(self):
        h = Harness()
        h.agent.update_settings({'paused': True})
        out = h.agent.run(NOW)
        self.assertEqual('paused', out['status'])
        self.assertEqual(([], []), (h.inbound.created, h.sent))
        self.assertTrue(h.agent.status()['paused'])
        self.assertEqual('dry_run', h.agent.run(NOW, dry_run=True)['status'])     # a dry run only reads Amazon

    def test_a_yes_while_paused_does_nothing_and_says_so(self):
        h = Harness()
        h.agent.run(NOW)
        subject = 'Re: ' + h.sent[0]['subject']
        h.sent.clear()
        h.agent.update_settings({'paused': True})
        self.assertEqual('paused', h.agent.handle_reply(DAVID, subject, 'YES')['status'])
        self.assertEqual([], h.inbound.confirmed)
        self.assertIn('paused', h.sent[0]['html'])

    def test_a_reply_to_someone_else_is_left_alone(self):
        h = Harness()
        h.agent.run(NOW)
        subject = 'Re: ' + h.sent[0]['subject']
        h.sent.clear()
        out = h.agent.handle_reply(DAVID, subject, "Sam, don't process any of these yet")
        self.assertEqual('not_for_agent', out['status'])
        self.assertEqual(([], [], []), (h.sent, h.inbound.confirmed, h.inbound.cancelled))
        self.assertEqual('sent', h.agent.handle_reply(DAVID, subject, 'Yes, send it')['status'])   # YES still works

    def test_preview_builds_the_email_and_files_and_sends_nothing(self):
        h = Harness()
        out = h.agent.run(NOW, dry_run=True, preview=True)
        p = out['preview']
        self.assertIn('[ref PREVIEW]', p['subject'])
        self.assertIn('Preview only.', p['html'])
        self.assertEqual(['Amazon SKU List 11.23.xlsx', 'Transcal Pick Ticket 11.23 - Free preview.xlsx'],
                         [f['filename'] for f in p['files']])
        self.assertEqual(['Original Brands - Amazon Shipment 720 pieces'], [e['subject'] for e in p['transcal_emails']])
        self.assertIn('Please note this shipment is only prepacked units.', p['transcal_html'])
        self.assertEqual(([], []), (h.inbound.created, h.sent))

    def test_cartons_follow_the_style(self):
        h = Harness()
        h.agent.update_settings({'box_spec': {'length': 24, 'width': 18, 'height': 9, 'weight_lb': 22},
                                 'box_specs': [{'prefix': 'AMZZSU902', 'length': 28, 'width': 18, 'height': 12,
                                                'weight_lb': 22}]})
        spec = A.Agent.box_spec_for(h.agent.settings())
        self.assertEqual(28, spec('AMZZSU902SLS')['length'])
        self.assertEqual(24, spec('AMZZSU901SLS-1515.53233')['length'])
        h.agent.run(NOW)
        self.assertIn('AMZZSU902SLS: 28x18x12 in, 22 lb', h.sent[0]['html'])

    def test_a_yes_on_a_draft_with_a_placement_fee_is_refused(self):
        h = Harness(fee=250.0)                      # e.g. a draft made before the $0 rule (Dec 1 2026)
        h.agent.run(NOW)
        subject = 'Re: ' + h.sent[0]['subject']
        h.sent.clear()
        out = h.agent.handle_reply(DAVID, subject, 'YES')
        self.assertEqual('refused', out['status'])
        self.assertEqual([], h.inbound.confirmed)
        self.assertEqual(['wf1'], h.inbound.cancelled)
        self.assertEqual(1, len(h.sent))                                # David hears why; Transcal hears nothing
        self.assertIn('has a $250.00 placement fee', h.sent[0]['html'])
        self.assertIn('UPS only with a $0 placement fee', h.sent[0]['html'])
        self.assertEqual('', A._breaks_rules({'placement_fee': 0, 'shipments': [{'carrier': 'United Parcel Service Inc.'}]}))
        self.assertIn('instead of UPS', A._breaks_rules({'placement_fee': 0, 'shipments': [{'carrier': 'FedEx'}]}))

    def test_leftovers_go_in_a_second_draft_that_pays_the_fee(self):
        # 4 single M cartons of 901: fewer than 5 at Transcal, so they go apart (David, Dec 1 2026)
        h = Harness(stock=[P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU901SLS-1515.53233', 144, 0),
                           P.StockRow('AMZZSU902SLS', 360, 0)])
        self.assertEqual('proposed', h.agent.run(NOW)['status'])
        self.assertEqual(['free', 'leftovers'], h.inbound.kinds)
        self.assertEqual([5, 1], h.inbound.minimums)
        self.assertEqual(['AMZZSU901SLS-1515.53233'] * 3, h.inbound.created[1])   # only what Amazon is short
        self.assertTrue(all('-' not in w for w in h.inbound.created[0]))          # the $0 shipment: prepacks only
        mail = h.sent[0]
        for part in ('Shipment 1: no placement fee', 'Shipment 2: leftovers, with a placement fee',
                     'UPS $10.00 + placement fee $25.00 = $35.00', 'Placement fee $0.00.', 'NO LEFTOVERS',
                     'RDU2 in Smithfield, NC: 3 cartons'):
            self.assertIn(part, mail['html'])
        import openpyxl
        # one pick ticket for both Amazon plans, as Transcal will get it (David, Dec 14 2026: fewer pick tickets)
        self.assertEqual(['Amazon SKU List 11.23.xlsx', 'Transcal Pick Ticket 11.23 - 2 FBA Shipments - draft A1123a.xlsx'],
                         mail['files'])
        ticket = base64.b64decode(mail['attachments'][1]['content'])
        refs = {c.value for c in openpyxl.load_workbook(io.BytesIO(ticket))['Order Import Template']['A'] if c.value}
        self.assertTrue({'PENDING-SWF2-A', 'PENDING-RDU2-B'} <= refs)
        self.assertIn('both shipments on one ticket', mail['html'])
        subject = 'Re: ' + mail['subject']
        h.sent.clear()
        out = h.agent.handle_reply(DAVID, subject, 'YES')
        self.assertEqual('sent', out['status'])
        self.assertEqual(['wf1', 'wf2'], h.inbound.confirmed)
        to_transcal, to_david = h.sent                                       # ONE Transcal email, then David's note
        self.assertEqual('Original Brands - Amazon Shipment 828 pieces', to_transcal['subject'])
        self.assertEqual(['FBATESTZZZZ.csv', 'FBATESTZZZZ.pdf', 'FBATESTLEFT.csv', 'FBATESTLEFT.pdf',
                          'Transcal Pick Ticket 11.23 - 2 FBA Shipments.xlsx'], to_transcal['files'])
        self.assertIn('Please note this shipment includes units in prepacks as well as units packed by size.',
                      to_transcal['html'])
        self.assertNotIn('single facility', to_transcal['html'])
        ticket = base64.b64decode(to_transcal['attachments'][-1]['content'])
        refs = {c.value for c in openpyxl.load_workbook(io.BytesIO(ticket))['Order Import Template']['A'] if c.value}
        self.assertTrue({'FBATESTZZZZ-A', 'FBATESTLEFT-B'} <= refs)
        entry, = h.store['state']['proposals']['A1123a']['transcal_mails']   # tracked as one email
        self.assertEqual((828, ['FBATESTZZZZ', 'FBATESTLEFT']), (entry['units'], entry['fba_ids']))
        self.assertEqual(DAVID, to_david['to'])
        self.assertIn('Transcal got one email with one pick ticket for both', to_david['html'])
        self.assertEqual(['Transcal Pick Ticket 11.23 - 2 FBA Shipments.xlsx'], to_david['files'])

    def test_no_leftovers_sends_only_the_free_shipment(self):
        h = Harness(stock=[P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU901SLS-1515.53233', 144, 0),
                           P.StockRow('AMZZSU902SLS', 360, 0)])
        h.agent.run(NOW)
        subject = 'Re: ' + h.sent[0]['subject']
        h.sent.clear()
        out = h.agent.handle_reply(DAVID, subject, 'No leftovers please')
        self.assertEqual('proposed', out['status'])                     # "no leftovers" is not a NO
        self.assertEqual(['wf1', 'wf2'], h.inbound.cancelled)
        self.assertEqual(['free', 'leftovers', 'free'], h.inbound.kinds)
        self.assertIn('the leftover shipment is dropped, so there is no placement fee', h.sent[0]['html'])
        self.assertNotIn('NO LEFTOVERS', h.sent[0]['html'])

    def test_a_leftover_draft_amazon_refuses_still_sends_the_free_one(self):
        h = Harness(stock=[P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU901SLS-1515.53233', 144, 0),
                           P.StockRow('AMZZSU902SLS', 360, 0)], fail_leftovers=True)
        self.assertEqual('proposed', h.agent.run(NOW)['status'])
        self.assertEqual(['free'], h.inbound.kinds)
        self.assertIn('The leftover shipment could not be set up at Amazon', h.sent[0]['html'])
        self.assertIn('Amazon refused the small one', h.sent[0]['html'])
        self.assertEqual(20, h.store['state']['proposals']['A1123a']['totals']['cartons'])

    def test_a_leftover_draft_may_carry_a_fee_but_not_another_carrier(self):
        self.assertEqual('', A._breaks_rules({'kind': 'leftovers', 'placement_fee': 61.2, 'shipments': [{'carrier': 'UPS'}]}))
        self.assertIn('placement fee', A._breaks_rules({'kind': 'free', 'placement_fee': 61.2, 'shipments': []}))
        self.assertIn('instead of UPS', A._breaks_rules({'kind': 'leftovers', 'placement_fee': 5,
                                                         'shipments': [{'carrier': 'Other Freight'}]}))
        self.assertEqual([{'x': 1}], A._drafts({'draft': {'x': 1}}))                # a proposal from before Dec 1

    def test_a_sku_amazon_will_not_take_is_left_out_and_the_rest_still_goes(self):
        h = Harness()
        h.inbound.refuse = {f'AMZZSU902SLS-{s}-FBA' for s in SLIM}
        self.assertEqual('proposed', h.agent.run(NOW)['status'])
        self.assertTrue(all(w.startswith('AMZZSU901SLS') for w in h.inbound.created[0]))
        self.assertIn('so those cartons were left out', h.sent[0]['html'])
        self.assertEqual(10, h.store['state']['proposals']['A1123a']['totals']['cartons'])

    def test_ben_sherman_and_chaps_never_ship(self):
        # David, Dec 1 2026: "i dont want this agent to ever do ben sherman as a brand, or chaps"
        self.assertEqual('Ben Sherman', P.excluded_brand('AMBEZZ161RFP'))
        self.assertEqual('Chaps', P.excluded_brand('AMCHZZ001RFS'))
        self.assertEqual('', P.excluded_brand('AMZZSU901SLS'))
        draft = {'kind': 'free', 'placement_fee': 0, 'shipments': [{'carrier': 'UPS', 'cartons': [['AMBEZZ161RFP', {'X': 36}]]}]}
        self.assertIn('a brand the agent never sends to Amazon', A._breaks_rules(draft))

    def test_an_unnamed_high_supply_refusal_drops_the_most_supplied_style_and_asks_again(self):
        h = Harness()
        calls = []

        def picky(client, name, source, cartons, box_spec, ready, min_identical=1, free_only=True, asins=None):
            calls.append(sorted({c.warehouse_sku for c in cartons}))
            if any(c.warehouse_sku == 'AMZZSU902SLS' for c in cartons):
                raise I.RefusedSkus('create the plan', 'FBA_INB_0128: ERROR: You already have high days of supply', [],
                                    high_supply=True)
            return FakeInbound.create_draft(h.inbound, client, name, source, cartons, box_spec, ready, min_identical,
                                            free_only, asins)
        h.inbound.create_draft = picky
        h.agent.update_settings({'planner': {'max_cover_days': None}})
        snap = snapshot()
        snap['fba'] = {sku: ([400, 0, 0, 0] if sku.startswith('AMZZSU902') else [5, 0, 0, 0]) for sku in snap['fba']}
        h.agent.pull = lambda client: snap
        h.agent.update_settings({'planner': {'max_cover_days': None, 'cover_skip_days': 10 ** 6, 'cap_at_target': False,
                                             'tiers': ((1, 5000, 'TEST'),)}})
        self.assertEqual('proposed', h.agent.run(NOW)['status'])
        self.assertEqual([['AMZZSU901SLS', 'AMZZSU902SLS'], ['AMZZSU901SLS']], calls)
        self.assertIn('Amazon would not take AMZZSU902SLS because one of its sizes', h.sent[0]['html'])

    def test_the_audit_view_shows_the_proposal_its_inputs_and_what_was_skipped(self):
        h = Harness(stock=[P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU902SLS', 360, 0),
                           P.StockRow('AMZZSU903SLS', 360, 0)])            # 903 is not listed on Amazon
        h.agent.run(NOW)
        before = (list(h.inbound.created), list(h.inbound.cancelled), list(h.sent))
        view = h.agent.audit_view()
        self.assertEqual('A1123a', view['ref'])
        self.assertEqual('awaiting_ok', view['proposal']['status'])
        self.assertEqual(['wf1'], [d['inbound_plan_id'] for d in view['proposal']['drafts']])
        self.assertEqual(12, len(view['amazon']))                          # every AM listing the run read
        self.assertEqual({'AMZZSU901SLS', 'AMZZSU902SLS', 'AMZZSU903SLS'}, {r['sku'] for r in view['transcal']})
        self.assertEqual(SLIM, view['prepacks']['AMZZSU901SLS'])
        self.assertEqual([{'base': 'AMZZSU903SLS', 'reason': 'not listed on Amazon'}], view['replan']['skipped'])
        self.assertEqual(20, view['replan']['totals']['cartons'])
        self.assertEqual(before, (h.inbound.created, h.inbound.cancelled, h.sent))     # read-only
        self.assertIsNone(Harness().agent.audit_view()['proposal'])

    def test_cancel_the_waiting_draft(self):
        h = Harness()
        self.assertEqual('nothing_to_cancel', h.agent.cancel_current(NOW)['status'])
        h.agent.run(NOW)
        self.assertEqual('cancelled', h.agent.cancel_current(LATER)['status'])
        self.assertEqual(['wf1'], h.inbound.cancelled)
        self.assertIsNone(h.agent.status()['current'])


class AssistantAndTranscalTests(unittest.TestCase):

    def setUp(self):
        fixed_clock(self)

    def test_the_assistant_sees_everything_and_transcal_answers_reach_people(self):
        h = Harness()
        h.agent.update_settings({'watchers': [ASSISTANT], 'transcal_cc': ['office@example.test']})
        h.agent.run(NOW)
        proposal = h.sent[0]
        self.assertEqual((DAVID, [ASSISTANT]), (proposal['to'], proposal['cc']))
        self.assertIsNone(proposal['reply_to'])                         # David's YES comes back to the agent
        h.sent.clear()
        out = h.agent.handle_reply(DAVID, 'Re: ' + proposal['subject'], 'YES')
        self.assertEqual('sent', out['status'])
        to_transcal, to_david = h.sent
        self.assertEqual([TRANSCAL, 'office@example.test'], to_transcal['to'])      # everyone in To, as David sends it
        self.assertIsNone(to_transcal['cc'])
        self.assertEqual([DAVID, ASSISTANT, AGENT_BOX], to_transcal['reply_to'])
        self.assertEqual([ASSISTANT], to_david['cc'])
        # the assistant's own reply is not an approval (yet)
        self.assertEqual('ignored', h.agent.handle_reply(ASSISTANT, 'Re: x', 'YES')['status'])

    def test_no_box_list_from_amazon_means_no_packing_list_and_david_hears_why(self):
        h = Harness(box_list=False)
        h.agent.run(NOW)
        subject = 'Re: ' + h.sent[0]['subject']
        h.sent.clear()
        h.agent.handle_reply(DAVID, subject, 'yes')
        to_transcal, to_david = h.sent
        self.assertFalse(any(f.endswith('.csv') for f in to_transcal['files']))
        self.assertIn('did not return the box list for FBATESTZZZZ', to_david['html'])

    def test_a_shipment_with_single_sizes_does_not_say_prepacks_only(self):
        h = Harness(stock=[P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU901SLS-1515.53233', 180, 0),
                           P.StockRow('AMZZSU902SLS', 360, 0)])
        h.agent.run(NOW)
        self.assertEqual(5, sum(1 for w in h.inbound.created[0] if '-' in w))     # 5 single-size M cartons
        subject = 'Re: ' + h.sent[0]['subject']
        h.sent.clear()
        h.agent.handle_reply(DAVID, subject, 'yes')
        self.assertNotIn('only prepacked units', h.sent[0]['html'])
        self.assertIn('No individual unit preparation is required!', h.sent[0]['html'])


def at(day, hour, minute=0):
    """A UTC time in late 2026 (New York is UTC-5 then)."""
    month = 11 if day > 15 else 12
    return datetime(2026, month, day, hour, minute, tzinfo=timezone.utc)


class TranscalFollowUpTests(unittest.TestCase):
    """Transcal's answers and the follow-up (David, Dec 1 2026: "follow up with Transcal if no
    response is received within 3 days on the original email where the pick tickets are sent").
    The shipment email goes out Monday Nov 23 at 9am New York (LATER)."""

    THREAD = 'RE: [External] Original Brands - Amazon Shipment 720 pieces'

    def setUp(self):
        fixed_clock(self)
        self.h = Harness()
        self.h.agent.run(NOW)
        self.h.agent.handle_reply(DAVID, 'Re: ' + self.h.sent[0]['subject'], 'YES')
        self.to_transcal = self.h.sent[1]
        self.h.sent.clear()

    def entry(self):
        return self.h.store['state']['proposals']['A1123a']['transcal_mails'][0]

    def test_the_shipment_email_is_tracked_and_the_agent_is_on_its_reply_to(self):
        self.assertEqual('Original Brands - Amazon Shipment 720 pieces', self.to_transcal['subject'])
        self.assertEqual([DAVID, AGENT_BOX], self.to_transcal['reply_to'])
        e = self.entry()
        self.assertEqual(('Original Brands - Amazon Shipment 720 pieces', 720, ['FBATESTZZZZ'], ['SWF2'],
                          '2026-11-23T14:00:00Z', None, [], True),
                         (e['subject'], e['units'], e['fba_ids'], e['fcs'], e['sent_at'], e['replied_at'], e['followups'],
                          e['replies_visible']))
        st = self.h.agent.status()['transcal_emails'][0]
        self.assertEqual(('A1123a', '2026-11-26T14:00:00Z'), (st['ref'], st['next_step_due']))

    def test_a_yes_on_the_transcal_thread_never_ships_anything(self):
        self.h.rows = [P.StockRow('AMZZSU901SLS', 1080, 0), P.StockRow('AMZZSU902SLS', 1080, 0)]   # new stock came in
        self.h.agent.run(LATER + timedelta(hours=1))                  # a new proposal waits for David
        self.h.sent.clear()
        out = self.h.agent.handle_reply(DAVID, self.THREAD, 'Yes, ship it Friday.\n\nFrom: Transcal')
        self.assertEqual('transcal_thread_noted', out['status'])
        self.assertEqual(['wf1'], self.h.inbound.confirmed)            # only the first shipment, never the new one
        self.assertEqual('awaiting_ok', self.h.store['state']['proposals']['A1123b']['status'])
        self.assertEqual([], self.h.sent)                              # and the agent answers nobody

    def test_stock_on_a_sent_pick_ticket_is_not_planned_again_until_transcal_picks_it(self):
        # Dec 2 2026 audit: Transcal's count has not dropped yet, so the same cartons must not go twice
        out = self.h.agent.run(LATER + timedelta(hours=1), dry_run=True)
        self.assertEqual('nothing_to_ship', out['status'])
        picked = self.h.agent.run(LATER + timedelta(hours=2), dry_run=True)
        self.assertEqual('nothing_to_ship', picked['status'])
        self.h.rows = [P.StockRow('AMZZSU901SLS', 0, 0), P.StockRow('AMZZSU902SLS', 0, 0)]    # picked: count is down
        rows = self.h.agent._less_on_tickets(self.h.store['state'], [P.StockRow('AMZZSU901SLS', 360, 0)],
                                             LATER + timedelta(hours=3))
        self.assertEqual([0], [r.transcal for r in rows])        # a later count of 360 is new stock less what's owed

    def test_transcals_answer_stops_the_follow_up(self):
        out = self.h.agent.handle_reply(WAREHOUSE_PERSON, self.THREAD,
                                        'Hi David,\n\nOrder well received, thank you.\n\nFrom: Versa Amazon Agent\n'
                                        'Sent: Monday\nSubject: Original Brands - Amazon Shipment 720 pieces',
                                        now=at(23, 17), verified=False)
        self.assertEqual(('transcal_reply_recorded', 'A1123a'), (out['status'], out['ref']))
        e = self.entry()
        self.assertEqual(('2026-11-23T17:00:00Z', WAREHOUSE_PERSON, 'Hi David,\n\nOrder well received, thank you.', False),
                         (e['replied_at'], e['reply_from'], e['reply_text'], e['reply_verified']))
        self.assertEqual([], self.h.sent)                              # nothing is sent back to them
        self.assertEqual({'status': 'checked', 'done': []}, self.h.agent.follow_up_transcal(at(26, 14)))
        self.assertEqual([], self.h.sent)
        self.assertIsNone(self.h.agent.status()['transcal_emails'][0]['next_step_due'])

    def test_no_answer_gets_one_follow_up_then_david_hears_and_it_stops(self):
        agent = self.h.agent
        self.assertEqual([], agent.follow_up_transcal(at(25, 15))['done'])            # 2 business days
        self.assertEqual('outside_hours', agent.follow_up_transcal(at(26, 13, 59))['status'])   # 8:59am New York
        out = agent.follow_up_transcal(at(26, 14))                                     # 3 business days, 9am
        self.assertEqual([('followed_up', 'A1123a', 'Original Brands - Amazon Shipment 720 pieces')], out['done'])
        (mail,) = self.h.sent
        self.assertEqual(([TRANSCAL], 'Re: Original Brands - Amazon Shipment 720 pieces', [], [DAVID, AGENT_BOX]),
                         (mail['to'], mail['subject'], mail['files'], mail['reply_to']))
        for line in ('<p>Good morning Transcal,</p>',
                     '<p>Just following up on this Amazon shipment from Monday, November 23: FBATESTZZZZ (SWF2).</p>',
                     '<p>Please confirm you received it and let me know when it will be ready to ship.</p>',
                     '<p>Thanks,</p>'):
            self.assertIn(line, mail['html'])
        self.h.sent.clear()
        self.assertEqual([], agent.follow_up_transcal(at(26, 14, 15))['done'])        # never twice
        self.assertEqual([], agent.follow_up_transcal(at(30, 15))['done'])            # 2 business days later
        out = agent.follow_up_transcal(at(1, 14))                                      # 3 business days later
        self.assertEqual('told_david', out['done'][0][0])
        (note,) = self.h.sent
        self.assertEqual((DAVID, 'Transcal follow-up: Original Brands - Amazon Shipment 720 pieces'),
                         (note['to'], note['subject']))
        self.assertIn("or my follow-up of Thursday, November 26. I won't email them again about it.", note['html'])
        self.h.sent.clear()
        self.assertEqual([], agent.follow_up_transcal(at(8, 15))['done'])             # and it stops
        # David's note goes to the agent's mailbox on reply; that thread is never a YES either
        self.assertEqual('transcal_thread_noted', agent.handle_reply(DAVID, 'Re: ' + note['subject'], 'yes')['status'])

    def test_it_rests_at_weekends_after_hours_and_when_paused_or_off(self):
        agent = self.h.agent
        self.assertEqual('outside_hours', agent.follow_up_transcal(at(28, 16))['status'])    # Saturday
        self.assertEqual('outside_hours', agent.follow_up_transcal(at(26, 22))['status'])    # 5pm New York
        agent.update_settings({'paused': True})
        self.assertEqual('off', agent.follow_up_transcal(at(26, 15))['status'])
        agent.update_settings({'paused': False, 'transcal_follow_up': False})
        self.assertEqual('off', agent.follow_up_transcal(at(26, 15))['status'])
        self.assertEqual([], self.h.sent)

    def test_someone_else_on_the_thread_is_only_noted(self):
        out = self.h.agent.handle_reply('team@example.test', self.THREAD, 'Thanks Transcal!')
        self.assertEqual('transcal_thread_noted', out['status'])
        self.assertIsNone(self.entry()['replied_at'])

    def test_an_email_sent_before_tracking_asks_david_at_the_due_time(self):
        agent = self.h.agent
        self.assertEqual('no_proposal', agent.track_transcal('A9999z', '2026-11-23T14:00:00Z')['status'])
        out = agent.track_transcal('A1123a', '2026-11-23T14:00:00Z', replies_visible=False)
        self.assertEqual('tracked', out['status'])
        e = self.entry()
        self.assertEqual(('Original Brands - Amazon Shipment 720 pieces', ['FBATESTZZZZ'], False),
                         (e['subject'], e['fba_ids'], e['replies_visible']))
        out = agent.follow_up_transcal(at(26, 14))
        self.assertEqual('asked_david', out['done'][0][0])
        (note,) = self.h.sent                                          # David, never Transcal
        self.assertEqual(DAVID, note['to'])
        self.assertIn("go to you and the team, not to me, so I can't see whether they confirmed it", note['html'])
        # one already answered is tracked as answered: nothing is ever sent for it
        self.h.sent.clear()
        agent.track_transcal('A1123a', '2026-11-23T14:00:00Z', replied_at='2026-11-23T15:00:00Z',
                             reply_from='Ops@Warehouse.example.test')
        self.assertEqual(('2026-11-23T15:00:00Z', WAREHOUSE_PERSON), (self.entry()['replied_at'], self.entry()['reply_from']))
        self.assertEqual([], agent.follow_up_transcal(at(30, 15))['done'])
        self.assertEqual([], self.h.sent)
        with self.assertRaises(ValueError):
            agent.track_transcal('A1123a', 'not a time')

    def test_business_days_skip_weekends_and_keep_new_york_time_across_the_clock_change(self):
        self.assertEqual(at(2, 15), A._add_business_days(at(27, 15), 3))           # Fri -> Wed
        march = datetime(2026, 3, 6, 14, 0, tzinfo=timezone.utc)                    # Fri 9am EST
        self.assertEqual(datetime(2026, 3, 11, 13, 0, tzinfo=timezone.utc), A._add_business_days(march, 3))  # 9am EDT
        self.assertTrue(A.transcal_thread('RE: [External] Original Brands - Amazon Shipment 1440 pieces'))
        self.assertFalse(A.transcal_thread('Re: Amazon shipment for your OK: 33 cartons, 1,188 units [ref A0101a]'))


class ProductionCheckTests(unittest.TestCase):
    """The weekly MORE / LESS production check (David, Dec 1 2026): David and the watchers only."""

    def setUp(self):
        self.h = Harness()
        self.h.agent.update_settings({'watchers': [ASSISTANT]})

    def test_the_weekly_check_goes_to_david_and_the_watchers_only(self):
        out = self.h.agent.production_report(NOW)
        self.assertEqual('sent', out['status'])
        (mail,) = self.h.sent
        self.assertEqual((DAVID, [ASSISTANT]), (mail['to'], mail['cc']))
        self.assertEqual('Amazon production check: 2 styles need production (11/23)', mail['subject'])
        self.assertEqual(['Amazon Production Check 11.23.xlsx'], mail['files'])
        self.assertIn('Nothing has been ordered.', mail['html'])
        # 240 a month for 901SLS: 8 months (x 243/240) = 1,944 against 30 at Amazon + 360 at Transcal;
        # 902SLS's run is a whole 6-month cycle (1,094 of its 180 a month), more than 8 months needs
        self.assertEqual([['AMZZSU901SLS', 1584, 44], ['AMZZSU902SLS', 1116, 31]], out['more'])

    def test_units_amazon_is_still_processing_count_as_at_amazon(self):
        # Dec 7 2026: hundreds of a size sat in FC processing with nothing sellable; they are at Amazon
        snap = snapshot()
        for sku in snap['fba']:
            if sku.startswith('AMZZSU901SLS'):
                snap['fba'][sku] = [5, 0, 0, 0, 100]                 # 600 of the style in processing
        self.h.agent.pull = lambda client: snap
        out = self.h.agent.production_report(NOW, dry_run=True)
        # the same ask as if those 600 were inbound (1,476, was 1,584 with them read as none)
        self.assertEqual([['AMZZSU901SLS', 1476, 41], ['AMZZSU902SLS', 1116, 31]], out['more'])
        for sku in snap['fba']:
            if sku.startswith('AMZZSU901SLS'):
                snap['fba'][sku] = [5, 0, 100, 0]                   # reserved for customer orders: sold
        self.assertEqual(['AMZZSU901SLS', 1584, 44], self.h.agent.production_report(NOW, dry_run=True)['more'][0])

    def test_a_check_sent_again_the_same_day_replaces_the_first_and_repeats_nothing(self):
        # Dec 7 2026: the morning check missed units Amazon was still processing; David asked for it again
        self.h.agent.production_report(NOW)
        later = NOW + timedelta(hours=3)
        self.assertEqual('already_sent', self.h.agent.production_report(later)['status'])
        self.assertEqual('sent', self.h.agent.production_report(later, force=True)['status'])
        mail = self.h.sent[-1]
        self.assertEqual('Updated: Amazon production check: 2 styles need production (11/23)', mail['subject'])
        self.assertIn('This replaces the check sent Monday, November 23 at 8:00 AM.', mail['html'])
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(base64.b64decode(mail['attachments'][0]['content'])))
        cells = ' '.join(str(c.value) for ws in wb.worksheets for row in ws.iter_rows() for c in row if c.value)
        self.assertNotIn('also on the', cells)
        self.assertNotIn('This replaces', self.h.sent[0]['html'])          # the first one said nothing of the kind

    def test_production_placed_in_versa_docs_is_not_asked_for_again_and_a_repeat_says_so(self):
        self.h.agent.production_report(NOW)
        self.h.incoming = {'AMZZSU901SLS': 1584}            # placed: Versa Docs now has it coming
        out = self.h.agent.production_report(NOW + timedelta(days=7))
        self.assertEqual([['AMZZSU902SLS', 1116, 31]], out['more'])
        import openpyxl
        wb = openpyxl.load_workbook(io.BytesIO(base64.b64decode(self.h.sent[-1]['attachments'][0]['content'])))
        cells = ' '.join(str(c.value) for ws in wb.worksheets for row in ws.iter_rows() for c in row if c.value)
        self.assertIn('also on the Nov 23 list, not in Versa Docs yet', cells)

    def test_production_david_adds_by_hand_is_on_the_sheet_in_its_size_run(self):
        self.h.agent.update_settings({'production_adds': [{'style': 'AMZZPPP06SRS', 'cartons': 3,
                                                           'run': {'30/30': 12, '32/32': 12, '34/32': 12}}]})
        out = self.h.agent.production_report(NOW, dry_run=True)
        self.assertIn(['AMZZPPP06SRS', 108, 3], out['more'])
        self.assertEqual((3, 3), (len(out['more']), out['totals']['more_styles']))      # 2 planned + the add

    def test_a_dry_run_sends_nothing_and_sales_months_are_kept(self):
        out = self.h.agent.production_report(NOW, dry_run=True)
        self.assertEqual(('dry_run', []), (out['status'], self.h.sent))
        self.assertTrue(out['html'] and out['files'])
        self.assertEqual(out['subject'], self.h.agent.production_preview()['subject'])   # kept for any worker
        kept = self.h.agent.production_preview()['inputs']                               # the plan's inputs too
        self.assertEqual(({'listings', 'warehouse', 'lots', 'ratios'}, False), (set(kept), 'inputs' in out))
        json.dumps(kept)
        self.assertEqual(24, len(self.h.store[A.SALES_MONTHS]['months']))               # kept month by month
        self.assertEqual(13, len(self.h.asked[0]))          # Oct 2025 to Oct 2026, the first time
        self.assertEqual(11, len(self.h.asked[1]))          # then the older months of 2 years (Dec 14 2026)
        self.assertEqual(('2024-11', '2025-09'), (self.h.asked[1][0], self.h.asked[1][-1]))
        self.h.agent.production_report(NOW, dry_run=True)
        self.assertEqual(['2026-09', '2026-10'], self.h.asked[2])   # then only the last two are asked again
        self.assertEqual(3, len(self.h.asked))                      # the older months are kept: not asked again

    def test_older_months_amazon_cannot_give_never_hold_the_check_back(self):
        real = self.h._months

        def months(client, ms, now, on_month=None):
            if ms and ms[0] < '2025-10':                 # the older months of the 2-year history
                return {}, [f'orders report {m}: too old' for m in ms]
            return real(client, ms, now, on_month)
        self.h.agent.d['monthly_sales'] = months
        out = self.h.agent.production_report(NOW, dry_run=True)
        self.assertEqual('dry_run', out['status'])
        self.assertEqual([], out['problems'])
        self.assertIn('older months of sales (more than a year back) could not be read', out['html'])

    def test_the_shipment_planner_gets_each_skus_best_month_of_the_last_3(self):
        # Nov 23 2026: the last 3 full months are Aug, Sep and Oct; July no longer counts
        self.h.store[A.SALES_MONTHS] = {'months': {'2026-07': {'X-S-FBA': 99}, '2026-08': {'X-S-FBA': 10},
                                                   '2026-10': {'X-S-FBA': 60, 'X-M-FBA': 5}}}
        self.assertEqual({'X-S-FBA': 60, 'X-M-FBA': 5}, self.h.agent._best_months(NOW))
        self.h.store.pop(A.SALES_MONTHS)
        self.assertEqual({}, self.h.agent._best_months(NOW))

    def test_the_shipment_planner_gets_the_last_24_months_for_sizes_out_at_amazon(self):
        # Dec 14 2026: a style that sold out is judged on what it sold in stock over 2 years
        self.h.store[A.SALES_MONTHS] = {'months': {'2024-10': {'X-S-FBA': 99}, '2024-11': {'X-S-FBA': 7},
                                                   '2025-11': {'X-S-FBA': 40},
                                                   '2026-10': {'X-S-FBA': 0, 'X-M-FBA': 5}}}
        self.assertEqual({'X-S-FBA': {'2024-11': 7, '2025-11': 40}, 'X-M-FBA': {'2026-10': 5}},
                         self.h.agent._history(NOW))
        seen = {}
        real = P.plan_shipment

        def spy(*a, **kw):
            seen.update(history=kw.get('history'), month=kw.get('month'))
            return real(*a, **kw)
        with mock.patch.object(P, 'plan_shipment', spy):
            self.h.agent.run(NOW, dry_run=True)
        self.assertEqual(('2026-11', {'X-S-FBA': {'2024-11': 7, '2025-11': 40}, 'X-M-FBA': {'2026-10': 5}}),
                         (seen['month'], seen['history']))

    def test_the_sheet_asks_for_a_swatch_for_every_style_in_it(self):
        asked = []
        self.h.agent.d['photos_for'] = lambda bases: (asked.extend(bases), {})[1]
        out = self.h.agent.production_report(NOW, dry_run=True)
        self.assertEqual(['AMZZSU901SLS', 'AMZZSU902SLS'], asked)
        self.assertEqual('0 of 2', out['photos'])

    def test_a_check_that_could_not_read_everything_is_not_sent_and_tried_again(self):
        # Dec 2 2026 audit: a month Amazon did not return read as zero sales; an empty platform made
        # every style look short. Nothing goes out on part of the data.
        self.h.agent.d['platform_ready'] = lambda: (False, 'the warehouse stock was not loaded on the server yet')
        out = self.h.agent.production_report(NOW)
        self.assertEqual(('incomplete', []), (out['status'], self.h.sent))
        self.assertTrue(self.h.agent.production_due(NOW + timedelta(hours=2)))          # tried again later
        self.h.agent.production_report(NOW + timedelta(hours=2))
        self.h.agent.production_report(NOW + timedelta(hours=4))                        # the third try: one note
        self.assertEqual(['Amazon production check: not sent yet'], [m['subject'] for m in self.h.sent])
        self.h.agent.d['platform_ready'] = lambda: (True, '')
        self.assertEqual('sent', self.h.agent.production_report(NOW + timedelta(hours=6))['status'])

    def test_a_failed_send_is_tried_again_and_a_sent_week_is_not_sent_twice(self):
        self.h._send = lambda *a, **k: (False, 'mail server down')
        self.h.agent.d['send_email'] = self.h._send
        self.assertEqual('email_failed', self.h.agent.production_report(NOW)['status'])
        self.assertTrue(self.h.agent.production_due(NOW + timedelta(hours=2)))
        self.assertNotIn('more', self.h.store['state'].get('production') or {})      # never cited as sent
        self.h.agent.d['send_email'] = Harness._send.__get__(self.h)
        self.assertEqual('sent', self.h.agent.production_report(NOW + timedelta(hours=2))['status'])
        self.assertEqual('already_sent', self.h.agent.production_report(NOW + timedelta(hours=3))['status'])

    def test_it_is_due_once_a_week_on_monday_morning_new_york(self):
        monday_8am = NOW                                      # Nov 23 2026, 13:00 UTC = 8am EST
        self.assertTrue(self.h.agent.production_due(monday_8am))
        self.assertFalse(self.h.agent.production_due(monday_8am - timedelta(hours=1)))   # 7am
        self.assertFalse(self.h.agent.production_due(monday_8am + timedelta(days=1)))    # Tuesday
        self.h.agent.production_report(monday_8am)
        self.assertFalse(self.h.agent.production_due(monday_8am + timedelta(hours=3)))   # done this week
        self.assertTrue(self.h.agent.production_due(monday_8am + timedelta(days=7)))
        self.h.agent.update_settings({'production_weekly': False})
        self.assertFalse(self.h.agent.production_due(monday_8am + timedelta(days=7)))


class PantsTests(unittest.TestCase):
    # Dec 22 2026: the first Amazon pants. Seller SKUs carry waist and inseam as four digits
    # (style-3028), Transcal holds the style only (36-piece cartons, one full run of 14 sizes each)
    # and the carton is its own size: 17 x 16.5 x 14 in, 36 lb.
    STYLE, HELD = 'AMZZPPP01SRS', 'AMZZPPP06SRS'
    RUN = {'30/28': 2, '30/30': 3, '30/32': 3, '32/28': 2, '32/30': 3, '32/32': 4, '34/28': 2, '34/30': 3,
           '34/32': 5, '36/28': 1, '36/30': 2, '36/32': 3, '38/30': 1, '38/32': 2}
    RUN_TEXT = ('30/28 2, 30/30 3, 30/32 3, 32/28 2, 32/30 3, 32/32 4, 34/28 2, 34/30 3, 34/32 5, 36/28 1, '
                '36/30 2, 36/32 3, 38/30 1, 38/32 2')

    def setUp(self):
        fixed_clock(self)
        h = self.h = Harness(stock=[P.StockRow(self.STYLE, 2016, 0), P.StockRow(self.HELD, 1512, 792)])
        codes = [s.replace('/', '') for s in self.RUN]
        snap = {'listings': [[f'{base}-{code}', 'B0ZZ' + code, 'Inactive', 'AMAZON_NA', 'Test pants']
                             for base in (self.STYLE, self.HELD) for code in codes]
                            + [['AMZZPPP-PARENT', 'B0ZZPARENT', 'Inactive', 'AMAZON_NA', 'Test pants']],
                'sold': {}, 'fba': {}, 'problems': [], 'counts': {}}
        h.agent.pull = lambda client: snap
        h.agent.d['prepack_resolver'] = lambda: (lambda base: dict(self.RUN))
        h.agent.update_settings({
            'planner': {'launch': {'AMZZPK903SSS': 5, self.STYLE: 5}},
            'box_spec': {'length': 24, 'width': 18, 'height': 9, 'weight_lb': 22},
            'box_specs': [{'prefix': 'AMZZPC', 'length': 28, 'width': 18, 'height': 12, 'weight_lb': 22},
                          {'prefix': 'AMZZPPP', 'length': 17, 'width': 16.5, 'height': 14, 'weight_lb': 36}]})

    def test_the_pants_carton_has_its_own_size(self):
        spec = A.Agent.box_spec_for(self.h.agent.settings())
        self.assertEqual({'length': 17, 'width': 16.5, 'height': 14, 'weight_lb': 36}, spec(self.STYLE))
        self.assertEqual({'length': 17, 'width': 16.5, 'height': 14, 'weight_lb': 36}, spec(f'{self.STYLE}-3230'))
        self.assertEqual(28, spec('AMZZPC401SLB')['length'])             # the entry that was there stays
        self.assertEqual({'length': 24, 'width': 18, 'height': 9, 'weight_lb': 22}, spec('AMZZSU901SLS'))
        # the entry names the pants (fabric PP + a P## serial): a shirt in the PP fabric keeps the shirt carton
        self.assertEqual(24, spec('AMZZPP152SLB')['length'])

    def test_the_preview_shows_five_full_runs_and_sends_nothing(self):
        import openpyxl
        out = self.h.agent.run(NOW, dry_run=True, preview=True)
        self.assertEqual('dry_run', out['status'])
        self.assertEqual({'styles': 1, 'cartons': 5, 'units': 180}, out['totals'])       # the held style stays
        self.assertEqual([self.STYLE], [x['base'] for x in out['styles']])
        p = out['preview']
        self.assertIn('5 cartons, 180 units', p['subject'])
        self.assertIn(f'5 prepacks ({self.RUN_TEXT})', p['html'])
        self.assertIn('17x16.5x14 in, 36 lb', p['html'])
        self.assertIn(f'New listing getting its first stock: {self.STYLE}. Amazon lists it as Inactive', p['html'])
        self.assertNotIn('ran out', p['html'] + p['text'])               # a new listing never ran out
        self.assertNotIn('\u2014', p['html'] + p['text'])
        self.assertEqual(['Original Brands - Amazon Shipment 180 pieces'], [e['subject'] for e in p['transcal_emails']])
        self.assertIn('Please note this shipment is only prepacked units.', p['transcal_html'])
        files = {f['filename']: base64.b64decode(f['content']) for f in p['files']}
        self.assertEqual(['Amazon SKU List 11.23.xlsx', 'Transcal Pick Ticket 11.23 - Free preview.xlsx'], list(files))
        ws = openpyxl.load_workbook(io.BytesIO(files['Amazon SKU List 11.23.xlsx'])).active
        rows = [[c.value for c in r] for r in ws.iter_rows(min_row=2)]
        self.assertEqual(list(self.RUN), [r[2] for r in rows[:-1]])                      # the Size column
        self.assertEqual([5 * q for q in self.RUN.values()], [r[8] for r in rows[:-1]])  # Qty Selected
        self.assertEqual(['Total', 180, 5], [rows[-1][0], rows[-1][8], rows[-1][9]])
        ticket = openpyxl.load_workbook(io.BytesIO(files['Transcal Pick Ticket 11.23 - Free preview.xlsx']))
        ws = ticket['Order Import Template']
        self.assertEqual((self.STYLE, 180), (ws['X3'].value, ws['Y3'].value))
        self.assertIn(f'packed in 36pc prepack cartons ({self.RUN_TEXT}) - 5 cartons', ws['I3'].value)
        self.assertIsNone(ws['X4'].value)                                                # one row: the style
        self.assertEqual(([], []), (self.h.inbound.created, self.h.sent))

    def test_a_yes_sends_transcal_one_row_for_the_style(self):
        import openpyxl
        self.h.agent.run(NOW)
        self.assertEqual(([[self.STYLE] * 5], [5]), (self.h.inbound.created, self.h.inbound.minimums))
        proposal = self.h.sent[0]
        self.assertIn(f'5 prepacks ({self.RUN_TEXT})', proposal['html'])
        self.assertIn('17x16.5x14 in, 36 lb', proposal['html'])
        self.h.sent.clear()
        out = self.h.agent.handle_reply(DAVID, 'Re: ' + proposal['subject'], 'Yes')
        self.assertEqual('sent', out['status'])
        to_transcal = self.h.sent[0]
        self.assertEqual('Original Brands - Amazon Shipment 180 pieces', to_transcal['subject'])
        self.assertIn('Please note this shipment is only prepacked units.', to_transcal['html'])
        ticket = [a for a in to_transcal['attachments'] if a['filename'].startswith('Transcal Pick Ticket')][0]
        ws = openpyxl.load_workbook(io.BytesIO(base64.b64decode(ticket['content'])))['Order Import Template']
        self.assertEqual((self.STYLE, 180), (ws['X3'].value, ws['Y3'].value))
        self.assertIn(f'({self.RUN_TEXT}) - 5 cartons', ws['I3'].value)

    def test_a_cut_keeps_the_pants_sizes_readable(self):
        self.h.agent.run(NOW)
        subject = 'Re: ' + self.h.sent[0]['subject']
        self.h.sent.clear()
        self.h.agent.update_settings({'planner': {'launch': {self.STYLE: 8}}})
        self.h.agent.handle_reply(DAVID, subject, 'no')
        self.h.sent.clear()
        self.h.agent.run(NOW + timedelta(minutes=5))                     # 8 cartons now
        subject = 'Re: ' + self.h.sent[0]['subject']
        self.h.sent.clear()
        out = self.h.agent.handle_reply(DAVID, subject, f'only 5 cartons of {self.STYLE}')
        self.assertEqual('proposed', out['status'])
        self.assertIn(f'5 prepacks ({self.RUN_TEXT})', self.h.sent[-1]['html'])
        self.assertIn('5 cartons, 180 units', self.h.sent[-1]['subject'])


if __name__ == '__main__':
    unittest.main()

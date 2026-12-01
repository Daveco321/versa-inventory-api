"""amazon_agent.py: the daily run (plan, unconfirmed draft, email to David) and his replies
(YES, NO, changes). Everything is faked; synthetic styles and made-up addresses only."""
import base64
import io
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

    def __init__(self, fail_create=False, box_list=True, fee=0.0):
        self.created, self.cancelled, self.confirmed, self.minimums = [], [], [], []
        self.fail_create = fail_create
        self.box_list = box_list
        self.fee = fee

    def create_draft(self, client, name, source, cartons, box_spec, ready, min_identical=1):
        self.minimums.append(min_identical)
        if self.fail_create:
            raise self.fail_create if isinstance(self.fail_create, Exception) else I.InboundError(
                'placement options', 'Amazon refused')
        self.created.append([c.warehouse_sku for c in cartons])
        n = len(self.created)
        return {'inbound_plan_id': f'wf{n}', 'placement_option_id': f'pl{n}', 'placement_fee': self.fee,
                'shipping_cost': 42.5, 'warnings': [], 'shipments': [
                    {'shipment_id': f'sh{n}', 'fc': 'SWF2', 'address': {'line1': '557 Tuckahoe Road', 'line2': '',
                                                                       'city': 'Yonkers', 'state': 'NY', 'zip': '10710'},
                     'address_source': 'label-verified', 'cartons': [[c.warehouse_sku, c.contents] for c in cartons],
                     'transport_option_id': f'to{n}', 'carrier': 'UPS', 'shipping_cost': 42.5}]}

    def confirm_draft(self, client, draft):
        self.confirmed.append(draft['inbound_plan_id'])
        cartons = draft['shipments'][0]['cartons']
        boxes = [{'box_id': f'FBATESTZZZZU{i + 1:06d}', 'quantity': 1, 'length': 24, 'width': 18, 'height': 9, 'weight': 22,
                  'items': [{'msku': m, 'asin': 'B0ZZ', 'fnsku': 'B0ZZ', 'quantity': q} for m, q in contents.items()]}
                 for i, (_wh, contents) in enumerate(cartons)] if self.box_list else []
        return {'shipments': [{'shipment_id': draft['shipments'][0]['shipment_id'], 'confirmation_id': 'FBATESTZZZZ',
                               'fc': 'SWF2', 'address': draft['shipments'][0]['address'], 'address_source': 'label-verified',
                               'boxes': len(cartons), 'labels_pdf': b'%PDF fake', 'box_list': boxes}], 'warnings': []}

    def cancel_draft(self, client, plan_id):
        self.cancelled.append(plan_id)


class Harness:
    def __init__(self, connected=True, configured=True, fail_create=False, box_list=True, stock=None, fee=0.0):
        self.store = {}
        self.sent = []
        self.inbound = FakeInbound(fail_create, box_list, fee)
        rows = stock or [P.StockRow('AMZZSU901SLS', 360, 0), P.StockRow('AMZZSU902SLS', 360, 0)]
        self.agent = A.Agent({
            'client': (lambda: object()) if connected else (lambda: None),
            'store_get': lambda n: self.store.get(n), 'store_put': self.store.__setitem__,
            'stock_rows': lambda: list(rows),
            'prepack_resolver': lambda: (lambda base: SLIM),
            'meta_for': lambda base: {'brand': 'Testbrand'},
            'send_email': self._send, 'pull': lambda client: snapshot(), 'inbound': self.inbound})
        if configured:
            self.agent.update_settings({'david': DAVID, 'approvers': [DAVID.upper()], 'transcal_to': [TRANSCAL],
                                        'source_address': {'name': 'Test Warehouse'}})

    def _send(self, to, subject, html, attachments, cc=None, reply_to=None):
        self.sent.append({'to': to, 'subject': subject, 'html': html, 'files': [a['filename'] for a in attachments],
                          'attachments': attachments, 'cc': cc, 'reply_to': reply_to})
        return True, 'ok'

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
        self.assertEqual(['Amazon SKU List 11.23.xlsx', 'Transcal Pick Ticket 11.23 - Amazon draft A1123a.xlsx'], mail['files'])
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
        out = h.agent.run(NOW + timedelta(days=4))
        self.assertEqual('proposed', out['status'])
        self.assertEqual(['wf1'], h.inbound.cancelled)
        self.assertEqual('expired', h.store['state']['proposals']['A1123a']['status'])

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
        self.assertEqual(['Transcal Pick Ticket 11.23 - Amazon (1 FBA).xlsx', 'FBATESTZZZZ box labels.pdf', 'FBATESTZZZZ.csv'],
                         to_transcal['files'])
        # the office's own wording; every carton is a prepack, so it says so
        for line in ('Hi Transcal,', 'Please prep the cartons to include both FBA and shipping labels.',
                     'No individual unit preparation is required!', 'Please note this shipment is only prepacked units.'):
            self.assertIn(line, to_transcal['html'])
        self.assertEqual([DAVID], to_transcal['reply_to'])              # Transcal's answers reach a person
        packing = base64.b64decode(to_transcal['attachments'][2]['content']).decode('utf-8')
        self.assertIn('"Shipment ID","FBATESTZZZZ"', packing)
        self.assertIn('FBATESTZZZZU000001', packing)
        self.assertIn('FBATESTZZZZ (SWF2)', to_david['html'])
        self.assertNotIn('box list', to_david['html'])
        self.assertEqual('sent', self.h.store['state']['proposals']['A1123a']['status'])
        again = self.h.agent.handle_reply(DAVID, self.subject, 'yes')
        self.assertEqual('not_waiting', again['status'])                 # a second YES does nothing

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

    def test_a_cut_under_five_cartons_leaves_the_style_out_and_says_why(self):
        out = self.h.agent.handle_reply(DAVID, self.subject, 'only 2 cartons of AMZZSU902SLS')
        self.assertEqual('proposed', out['status'])
        self.assertFalse(any(w.startswith('AMZZSU902SLS') for w in self.h.inbound.created[-1]))
        self.assertIn('AMZZSU902SLS left out, because 2 cartons is under the 5 identical cartons', self.h.sent[0]['html'])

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
        self.assertEqual(['Amazon SKU List 11.23.xlsx', 'Transcal Pick Ticket 11.23 - Amazon preview.xlsx'],
                         [f['filename'] for f in p['files']])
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
        self.assertEqual(['office@example.test'], to_transcal['cc'])
        self.assertEqual([DAVID, ASSISTANT], to_transcal['reply_to'])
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


if __name__ == '__main__':
    unittest.main()

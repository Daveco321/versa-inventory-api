"""amazon_inbound.py: the unconfirmed Amazon draft (plan, box contents, the $0 placement, UPS
quotes) and the confirm step after David's YES, against a fake Amazon that follows the
v2024-03-20 shapes. Synthetic SKUs, ids and addresses only."""
import csv
import io
import os
import sys
import unittest
from datetime import datetime, timezone

ROOT =os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_inbound as I  # noqa: E402
from amazon_pick_ticket import Carton  # noqa: E402

API = I.API
PREPACK = {'AMZZSU901SLS-S': 4, 'AMZZSU901SLS-M': 8, 'AMZZSU901SLS-MT': 4,
           'AMZZSU901SLS-L': 4, 'AMZZSU901SLS-LT': 8, 'AMZZSU901SLS-XL': 8}
SINGLE = {'AMZZSU903SLS - M': 36}                  # an Amazon SKU written with spaces stays exact
SOURCE = {'name': 'Test Warehouse', 'addressLine1': '1 Test Way', 'city': 'Testville',
          'stateOrProvinceCode': 'CA', 'postalCode': '90001', 'countryCode': 'US', 'phoneNumber': '5550100'}
BOX = {'length': 24, 'width': 18, 'height': 9, 'weight_lb': 25}


def cartons():
    return [Carton('AMZZSU901SLS', PREPACK) for _ in range(5)] + [Carton('AMZZSU903SLS-1515.53233', SINGLE) for _ in range(5)]


class Config:
    marketplace_id = 'ATVPDKIKX0DER'


class FakeAmazon:
    def __init__(self, fail_op=None, bad_split=False, prep_details=None, prep_reject=(), split_ups=(40.0, 20.0),
                 one_ups=30.0, split_fee=0.0, carrier=None, refuse=(), high_supply=False, supply_asin=None):
        self.place_expires = '2026-11-26T18:00:00Z'      # when Amazon's placement offer runs out
        self.quote_expires = '2026-11-25T18:00:00.000Z'  # when each UPS quote runs out
        self.place_status = 'OFFERED'
        self.accepted = None                    # the placement option Amazon confirmed
        self.labels_fail = 0                    # getLabels refuses this many times (after confirming)
        self.label_params = []
        self.refuse = set(refuse)               # Amazon will not take these SKUs at all
        self.high_supply = high_supply          # FBA_INB_0128 for the plan, naming no SKU (or supply_asin)
        self.supply_asin = supply_asin
        self.label_files = None                 # {page type: PDF bytes}; None: the plain fake file
        self.split_ups = split_ups              # UPS for the 2-warehouse option (shA, shB)
        self.one_ups = one_ups                  # UPS for the 1-warehouse option (shONE)
        self.split_fee = split_fee              # placement fee of the split (0: Amazon's free split)
        self.carrier = carrier or {'name': 'UPS', 'alphaCode': 'UPSN'}      # the partnered carrier Amazon quotes
        self.config = Config()
        self.fail_op = fail_op
        self.bad_split = bad_split
        self.prep_details = prep_details        # msku -> Amazon's prep detail (None: Amazon has none)
        self.prep_reject = set(prep_reject)     # Amazon refuses prepOwner NONE for these
        self.calls = []
        self.bodies = {}
        self.op_step = {}
        self.slept = 0.0
        self.t = 0.0
        self.cancelled = False

    def _sleep(self, s):
        self.slept += s
        self.t += s

    def _clock(self):
        return self.t

    def download_document(self, doc):
        assert doc['url'].startswith('https://labels.example.test/')
        if self.label_files:
            return self.label_files[self.last_page_type]
        return b'%PDF-1.4 fake labels'

    def _op(self, name):
        self.op_step[name] = 0
        return {'operationId': name}

    def call(self, method, path, op, params=None, body=None):
        self.calls.append((method, path, op))
        if body is not None:
            self.bodies[op] = body
        p = path.replace(API, '')
        if op == 'getInboundOperationStatus':
            name = p.rsplit('/', 1)[-1]
            self.op_step[name] = self.op_step.get(name, 0) + 1
            if name == 'op-create-dos':
                return {'operationStatus': 'FAILED', 'operationProblems': [
                    {'code': 'FBA_INB_0128', 'severity': 'ERROR',
                     'message': 'ERROR: You already have high days of supply for this ASIN in our fulfillment centers.',
                     'details': (f'asin: {self.supply_asin}' if self.supply_asin else None)}]}
            if name == self.fail_op:
                return {'operationStatus': 'FAILED', 'operationProblems': [
                    {'code': 'TestProblem', 'message': 'Amazon refused this step', 'severity': 'ERROR'}]}
            if self.op_step[name] == 1:
                return {'operationStatus': 'IN_PROGRESS', 'operationProblems': []}
            return {'operationStatus': 'SUCCESS', 'operationProblems': [
                {'code': 'W1', 'message': 'just a warning', 'severity': 'WARNING'}] if name == 'op-create' else []}
        if op == 'listPrepDetails':
            if self.prep_details:
                return {'mskuPrepDetails': [d for d in (self.prep_details(m) for m in params['mskus']) if d]}
            return {'mskuPrepDetails': [{'msku': m, 'prepCategory': 'TEXTILE', 'prepTypes': ['ITEM_POLYBAGGING']}
                                        for m in params['mskus']]}
        if op == 'createInboundPlan' and self.high_supply:
            self.op_step['op-create'] = 0
            self.fail_op = 'op-create-dos'
            return {'operationId': 'op-create-dos', 'inboundPlanId': 'wfTESTPLAN'}
        if op == 'createInboundPlan':
            for it in body['items']:
                if it['msku'] in self.refuse:
                    raise RuntimeError(f"createInboundPlan: HTTP 400 BadRequest (ERROR: Seller SKU {it['msku']} is "
                                       'not available for inbound.)')
            for it in body['items']:                         # Amazon reports one refused item at a time
                if it['msku'] in self.prep_reject and it['prepOwner'] == 'NONE':
                    raise RuntimeError(f"createInboundPlan: HTTP 400 BadRequest (ERROR: {it['msku']} requires prepOwner "
                                       'but NONE was assigned. Accepted values: [AMAZON, SELLER])')
            return dict(self._op('op-create'), inboundPlanId='wfTESTPLAN')
        if op == 'cancelInboundPlan':
            self.cancelled = True
            return self._op('op-cancel')
        if op == 'getInboundPlan':
            return {'inboundPlanId': 'wfTESTPLAN', 'status': 'VOIDED' if self.cancelled else 'ACTIVE'}
        if op == 'confirmPlacementOption':
            self.accepted = p.split('/placementOptions/')[1].split('/')[0]
        if op in ('generatePackingOptions', 'confirmPackingOption', 'setPackingInformation',
                  'generatePlacementOptions', 'generateTransportationOptions', 'confirmPlacementOption',
                  'confirmTransportationOptions'):
            return self._op({'generatePlacementOptions': 'op-place', 'setPackingInformation': 'op-pack'}.get(op, 'op-' + op))
        if op == 'listPackingOptions':
            return {'packingOptions': [{'packingOptionId': 'poTEST', 'packingGroups': ['pgTEST'], 'status': 'OFFERED',
                                        'fees': [], 'discounts': [], 'supportedConfigurations': [
                                            {'boxPackingMethods': ['BOX_CONTENT_PROVIDED'],
                                             'shippingRequirements': [{'solution': 'AMAZON_PARTNERED_CARRIER',
                                                                       'modes': ['GROUND_SMALL_PARCEL']}]}]}]}
        if op == 'listPackingGroupItems':
            return {'items': [{'msku': m} for m in list(PREPACK) + list(SINGLE)]}
        if op == 'listPlacementOptions':
            fee = lambda amt: [{'type': 'FEE', 'target': 'Placement Services', 'description': 'fee',
                                'value': {'code': 'USD', 'amount': amt}}]
            status = lambda pid, offered: 'ACCEPTED' if self.accepted == pid else offered
            return {'placementOptions': [
                {'placementOptionId': 'plMINIMAL', 'shipmentIds': ['shONE'], 'status': status('plMINIMAL', 'OFFERED'),
                 'fees': fee(61.2), 'discounts': [], 'expiration': self.place_expires},
                {'placementOptionId': 'plSPLIT', 'shipmentIds': ['shA', 'shB'], 'status': status('plSPLIT', self.place_status),
                 'fees': fee(self.split_fee), 'discounts': [], 'expiration': self.place_expires}]}
        if op == 'listShipmentItems':
            sid = p.split('/shipments/')[1].split('/')[0]
            if sid == 'shONE':
                return {'items': [{'msku': m, 'quantity': n * 5} for m, n in PREPACK.items()]
                        + [{'msku': 'AMZZSU903SLS - M', 'quantity': 180}]}
            if sid == 'shA':                    # 3 prepacks + 3 single M (bad split: units, not whole boxes)
                return {'items': [{'msku': m, 'quantity': n * 3} for m, n in PREPACK.items()]
                        + [{'msku': 'AMZZSU903SLS - M', 'quantity': 90 if self.bad_split else 108}]}
            return {'items': [{'msku': m, 'quantity': n * 2} for m, n in PREPACK.items()]
                    + [{'msku': 'AMZZSU903SLS - M', 'quantity': 72}]}
        if op == 'getShipment':
            sid = p.split('/shipments/')[1]
            dest = {'shA': {'warehouseId': 'SWF2', 'address': {}},
                    'shB': {'warehouseId': 'ZZT1', 'address': {'addressLine1': '9 Sample Rd', 'city': 'Exampleton',
                                                               'stateOrProvinceCode': 'NV', 'postalCode': '89001'}},
                    'shONE': {'warehouseId': 'ONE1', 'address': {'addressLine1': '1 Only Way', 'city': 'Oneville',
                                                                 'stateOrProvinceCode': 'PA', 'postalCode': '18031'}}}[sid]
            out = {'shipmentId': sid, 'destination': dest}
            if self.op_step.get('op-confirmPlacementOption'):
                out['shipmentConfirmationId'] = {'shA': 'FBATESTAAAA', 'shB': 'FBATESTBBBB', 'shONE': 'FBATESTONE1'}[sid]
            if self.op_step.get('op-confirmTransportationOptions'):
                out['selectedTransportationOptionId'] = f'to{sid}cheap'
            return out
        if op == 'listTransportationOptions':
            opts = []
            ships = {'plSPLIT': (('shA', self.split_ups[0]), ('shB', self.split_ups[1])),
                     'plMINIMAL': (('shONE', self.one_ups),)}[(params or {}).get('placementOptionId')]
            for sid, base in ships:
                opts += [
                    {'transportationOptionId': f'to{sid}cheap', 'shipmentId': sid, 'shippingSolution': 'AMAZON_PARTNERED_CARRIER',
                     'shippingMode': 'GROUND_SMALL_PARCEL', 'carrier': dict(self.carrier),
                     'quote': {'cost': {'code': 'USD', 'amount': base}, 'expiration': self.quote_expires}, 'preconditions': []},
                    {'transportationOptionId': f'to{sid}dear', 'shipmentId': sid, 'shippingSolution': 'AMAZON_PARTNERED_CARRIER',
                     'shippingMode': 'GROUND_SMALL_PARCEL', 'carrier': dict(self.carrier),
                     'quote': {'cost': {'code': 'USD', 'amount': base * 3}, 'expiration': self.quote_expires},
                     'preconditions': []},
                    {'transportationOptionId': f'to{sid}own', 'shipmentId': sid, 'shippingSolution': 'USE_YOUR_OWN_CARRIER',
                     'shippingMode': 'GROUND_SMALL_PARCEL', 'carrier': {'name': 'Other'}, 'preconditions': ['CONFIRMED_DELIVERY_WINDOW']}]
            return {'transportationOptions': opts}
        if op == 'listShipmentBoxes':                   # one entry per box, each with its own box ID
            sid = p.split('/shipments/')[1].split('/')[0]
            conf = {'shA': 'FBATESTAAAA', 'shB': 'FBATESTBBBB', 'shONE': 'FBATESTONE1'}[sid]
            n = {'shA': 6, 'shB': 4, 'shONE': 10}[sid]
            return {'boxes': [{'boxId': f'{conf}U{i:06d}', 'packageId': f'pk{i}', 'quantity': 1} for i in range(n, 0, -1)]}
        if op == 'getLabels':
            assert params['LabelType'] == 'UNIQUE' and params['PageType'] in (I.DEFAULT_PAGE_TYPE, I.UNIFIED_PAGE_TYPE)
            self.label_params.append(dict(params))
            if self.labels_fail > 0 or not params.get('PackageLabelsToPrint'):   # Amazon's answer on Dec 1 2026
                self.labels_fail -= 1
                raise RuntimeError("getLabels: HTTP 400 InvalidInput (1 validation error detected: Value null at "
                                   "'cartonIdList' failed to satisfy constraint: Member must not be null)")
            self.last_page_type = params['PageType']
            return {'payload': {'DownloadURL': 'https://labels.example.test/' + path.split('/')[-2]}}
        raise AssertionError((method, path, op))


class DraftTests(unittest.TestCase):

    def test_draft_prices_everything_and_confirms_nothing(self):
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        confirms = [c for c in amz.calls if c[2] in ('confirmPlacementOption', 'confirmTransportationOptions')]
        self.assertEqual([], confirms)                                     # nothing committed at Amazon
        self.assertEqual(('wfTESTPLAN', 'plSPLIT', 0.0, 60.0), (d['inbound_plan_id'], d['placement_option_id'],
                                                                d['placement_fee'], d['shipping_cost']))
        plan_items = {x['msku']: x for x in amz.bodies['createInboundPlan']['items']}
        self.assertEqual(180, plan_items['AMZZSU903SLS - M']['quantity'])
        self.assertEqual(('NONE', 'SELLER'), (plan_items['AMZZSU901SLS-M']['labelOwner'], plan_items['AMZZSU901SLS-M']['prepOwner']))
        boxes = amz.bodies['setPackingInformation']['packageGroupings'][0]['boxes']
        self.assertEqual([5, 5], sorted(b['quantity'] for b in boxes))               # identical cartons grouped
        self.assertEqual({'length': 24, 'width': 18, 'height': 9, 'unitOfMeasurement': 'IN'}, boxes[0]['dimensions'])
        by_fc = {s['fc']: s for s in d['shipments']}
        self.assertEqual(['SWF2', 'ZZT1'], sorted(by_fc))
        self.assertEqual(6, len(by_fc['SWF2']['cartons']))                # 3 prepacks + 3 single M
        self.assertEqual('toshAcheap', by_fc['SWF2']['transport_option_id'])           # cheapest partnered UPS
        self.assertEqual(('557 Tuckahoe Road', 'label-verified'), (by_fc['SWF2']['address']['line1'], by_fc['SWF2']['address_source']))
        self.assertEqual(('9 Sample Rd', 'amazon'), (by_fc['ZZT1']['address']['line1'], by_fc['ZZT1']['address_source']))
        self.assertIn('W1: just a warning', d['warnings'])

    def test_only_a_free_placement_is_taken(self):
        # the split is free to place and $60 of UPS; one warehouse would be $61.20 + $30
        d = I.create_draft(FakeAmazon(), 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual(('plSPLIT', 0.0), (d['placement_option_id'], d['placement_fee']))
        self.assertEqual([(2, 0.0, 60.0, 60.0, True)], [(c['shipments'], c['fee'], c['ups'], c['total'], c['chosen'])
                                                        for c in d['placement_choices']])
        self.assertEqual([{'shipments': 2, 'fee': 0.0}, {'shipments': 1, 'fee': 61.2}], d['placement_offers'])
        # even when one paid warehouse would cost less in total, the $0 placement is taken (David, Dec 1 2026)
        d = I.create_draft(FakeAmazon(split_ups=(500.0, 400.0)), 'Versa agent test', SOURCE, cartons(), BOX,
                           '2026-11-24T16:00Z')
        self.assertEqual(('plSPLIT', 0.0, 900.0), (d['placement_option_id'], d['placement_fee'], d['shipping_cost']))
        self.assertEqual(['SWF2', 'ZZT1'], sorted(x['fc'] for x in d['shipments']))

    def test_the_leftover_draft_takes_the_cheapest_total_and_may_pay_a_fee(self):
        # cartons Transcal has fewer than 5 of go apart and may pay a placement fee (David, Dec 1 2026)
        d = I.create_draft(FakeAmazon(split_ups=(500.0, 400.0)), 'Versa agent test leftovers', SOURCE, cartons(), BOX,
                           '2026-11-24T16:00Z', min_identical=1, free_only=False)
        self.assertEqual(('leftovers', 'plMINIMAL', 61.2, 30.0), (d['kind'], d['placement_option_id'], d['placement_fee'],
                                                                 d['shipping_cost']))
        self.assertEqual(['ONE1'], [x['fc'] for x in d['shipments']])
        self.assertEqual([(1, 61.2, 30.0, 91.2, True), (2, 0.0, 900.0, 900.0, False)],
                         sorted(((c['shipments'], c['fee'], c['ups'], c['total'], c['chosen']) for c in d['placement_choices']),
                                key=lambda c: c[3]))
        cheap = I.create_draft(FakeAmazon(), 'Versa agent test leftovers', SOURCE, cartons(), BOX, '2026-11-24T16:00Z',
                               min_identical=1, free_only=False)
        self.assertEqual(('plSPLIT', 0.0), (cheap['placement_option_id'], cheap['placement_fee']))   # free when cheaper
        self.assertEqual('free', I.create_draft(FakeAmazon(), 'x', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')['kind'])

    def test_a_sku_amazon_will_not_take_is_named_so_the_agent_can_leave_it_out(self):
        amz = FakeAmazon(refuse={'AMZZSU903SLS - M'})
        with self.assertRaises(I.RefusedSkus) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual(['AMZZSU903SLS - M'], ctx.exception.skus)
        self.assertEqual(['X-M'], I.refused_skus('ERROR: X-M is closed', ['X-M', 'X-MT']))       # whole SKUs only
        self.assertEqual(['X-MT'], I.refused_skus('ERROR: X-MT is closed', ['X-M', 'X-MT']))
        self.assertEqual([], I.refused_skus('ERROR: address is invalid', ['X-M']))

    def test_no_free_placement_means_no_draft(self):
        amz = FakeAmazon(split_fee=25.0)
        with self.assertRaises(I.RuleError) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual('placement options', ctx.exception.step)
        self.assertIn('no placement without a fee. The cheapest was $25.00 for 2 warehouses', ctx.exception.message)
        self.assertTrue(ctx.exception.rule)
        self.assertTrue(amz.cancelled)                                     # nothing left sitting in Seller Central
        self.assertFalse(any(c[2] == 'generateTransportationOptions' for c in amz.calls))

    def test_ups_only(self):
        amz = FakeAmazon(carrier={'name': 'Other Ground Co', 'alphaCode': 'OGCX'})
        with self.assertRaises(I.RuleError) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual('UPS quotes', ctx.exception.step)
        self.assertTrue(amz.cancelled)
        for carrier in ({'name': 'UPS', 'alphaCode': 'UPSN'}, {'name': 'United Parcel Service Inc.'}, 'UPS'):
            self.assertTrue(I.is_ups(carrier))
        for carrier in ({'name': 'FedEx Ground', 'alphaCode': 'FDEG'}, 'Other', None, {'name': 'SUPSHIP'}):
            self.assertFalse(I.is_ups(carrier))

    def test_fewer_than_five_identical_cartons_never_reach_amazon(self):
        amz = FakeAmazon()
        few = [Carton('AMZZSU901SLS', PREPACK) for _ in range(5)] + [Carton('AMZZSU903SLS-1515.53233', SINGLE) for _ in range(2)]
        with self.assertRaises(I.RuleError) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, few, BOX, '2026-11-24T16:00Z')
        self.assertEqual('plan', ctx.exception.step)
        self.assertIn('AMZZSU903SLS size M (2)', ctx.exception.message)
        self.assertEqual([], amz.calls)                                    # Amazon was never asked
        self.assertEqual(['AMZZSU903SLS size M (2)'], I.short_types(few, 5))
        self.assertEqual([], I.short_types(few, 1))

    def test_cartons_get_their_own_size_and_amazons_box_names_map_to_styles(self):
        big = {'length': 28, 'width': 18, 'height': 12, 'weight_lb': 22}
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(),
                           lambda wh: big if wh.startswith('AMZZSU903') else BOX, '2026-11-24T16:00Z')
        boxes = amz.bodies['setPackingInformation']['packageGroupings'][0]['boxes']
        dims = sorted((b['quantity'], b['dimensions']['length'], b['dimensions']['height']) for b in boxes)
        self.assertEqual([(5, 24, 9), (5, 28, 12)], dims)
        self.assertEqual({f'P1 - B{i}': 'AMZZSU901SLS' if i <= 5 else 'AMZZSU903SLS' for i in range(1, 11)},
                         d['box_names'])
        self.assertIsNone(d['box_spec'])

    def test_a_failed_step_names_amazons_reason_and_cancels_the_draft(self):
        amz = FakeAmazon(fail_op='op-place')
        with self.assertRaises(I.InboundError) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual('placement options', ctx.exception.step)
        self.assertIn('Amazon refused this step', ctx.exception.message)
        self.assertTrue(amz.cancelled)

    def test_cartons_amazon_did_not_place_whole_stop_the_draft(self):
        amz = FakeAmazon(bad_split=True)
        with self.assertRaises(I.InboundError) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual('placement', ctx.exception.step)
        self.assertTrue(amz.cancelled)


class VerifyTests(unittest.TestCase):
    """verify_draft: what Amazon holds for a draft right now, before a YES is acted on."""

    WHEN = datetime(2026, 11, 24, 18, 0, tzinfo=timezone.utc)

    def test_a_draft_as_proposed_checks_clean_and_nothing_changes_at_amazon(self):
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        amz.calls.clear()
        v = I.verify_draft(amz, d, self.WHEN)
        self.assertEqual([], v['problems'])
        self.assertEqual({'GET'}, {c[0] for c in amz.calls})                # read-only
        self.assertEqual(('OFFERED', 0.0, 2, '2026-11-26T18:00:00Z'),
                         tuple(v['placement'][k] for k in ('status', 'fee', 'shipments', 'expiration')))
        self.assertEqual([{'fee': 61.2, 'shipments': 1, 'status': 'OFFERED'}], v['placement']['others'])
        self.assertEqual([('SWF2', 6, 216, 216, True), ('ZZT1', 4, 144, 144, True)],
                         sorted((x['fc'], x['cartons'], x['units'], x['amazon_units'], x['matches']) for x in v['shipments']))
        self.assertEqual([('SWF2', 'UPS', 40.0), ('ZZT1', 'UPS', 20.0)],
                         sorted((x['fc'], x['carrier'], x['cost']) for x in v['transport']))

    def test_every_change_since_the_proposal_is_named(self):
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        amz.split_fee, amz.bad_split = 25.0, True
        amz.place_expires = '2026-11-24T17:59:59Z'
        amz.quote_expires = '2026-11-24T12:00:00.123Z'
        problems = I.verify_draft(amz, d, self.WHEN)['problems']
        self.assertIn('the placement fee is $25.00, not $0', problems)
        self.assertIn('the placement offer expired at 2026-11-24T17:59:59Z', problems)
        self.assertIn('SWF2: Amazon expects different units than the pick ticket for AMZZSU903SLS - M', problems)
        self.assertIn('ZZT1: the UPS quote expired at 2026-11-24T12:00:00.123Z', problems)
        amz.place_status = 'EXPIRED'
        self.assertIn('the placement option is EXPIRED', I.verify_draft(amz, d, self.WHEN)['problems'])
        # the leftover draft may pay its fee; everything else is still checked
        left = dict(d, kind='leftovers')
        amz.split_fee, amz.bad_split, amz.place_status = 25.0, False, 'OFFERED'
        amz.place_expires = amz.quote_expires = '2026-11-30T00:00:00Z'
        self.assertEqual([], I.verify_draft(amz, left, self.WHEN)['problems'])

    def test_a_quote_that_is_gone_or_not_ups_is_named(self):
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        amz.carrier = {'name': 'FedEx Ground', 'alphaCode': 'FDEG'}
        problems = I.verify_draft(amz, d, self.WHEN)['problems']
        self.assertIn("SWF2: the quote is not Amazon's partnered UPS", problems)
        gone = dict(d, shipments=[dict(s, transport_option_id='toGONE') for s in d['shipments']])
        self.assertIn('ZZT1: Amazon no longer has the UPS quote', I.verify_draft(FakeAmazon(), gone, self.WHEN)['problems'])
        cancelled = FakeAmazon()
        cancelled.cancelled = True
        v = I.verify_draft(cancelled, d, self.WHEN)
        self.assertEqual('VOIDED', v['plan_status'])
        self.assertIn('the plan is VOIDED at Amazon', v['problems'])
        self.assertFalse(I._expired(None, self.WHEN))
        self.assertFalse(I._expired('not a time', self.WHEN))


class ConfirmTests(unittest.TestCase):

    def test_confirm_gets_fba_ids_and_labels_then_the_ticket_uses_them(self):
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        draft_refs = [s.shipment_id for s in I.ticket_shipments(d)]
        self.assertEqual(['PENDING-SWF2', 'PENDING-ZZT1'], draft_refs)
        done = I.confirm_draft(amz, d)
        sel = amz.bodies['confirmTransportationOptions']['transportationSelections']
        self.assertEqual({'toshAcheap', 'toshBcheap'}, {s['transportationOptionId'] for s in sel})
        got = {s['fc']: s for s in done['shipments']}
        self.assertEqual(('FBATESTAAAA', 6, b'%PDF-1.4 fake labels'),
                         (got['SWF2']['confirmation_id'], got['SWF2']['boxes'], got['SWF2']['labels_pdf']))
        final = I.ticket_shipments(d, done)
        self.assertEqual(['FBATESTAAAA', 'FBATESTBBBB'], [s.shipment_id for s in final])
        self.assertEqual(216, final[0].expected_units)          # 3 prepack + 3 single-size cartons
        # this fake's boxes carry no contents, so no packing list is guessed
        self.assertIsNone(I.packing_list_csv(got['SWF2']))
        # every label request names its boxes, in label order (Amazon refuses UNIQUE labels without them)
        first = [x for x in amz.label_params if x['PackageLabelsToPrint'].startswith('FBATESTAAAA')][0]
        self.assertEqual(','.join(f'FBATESTAAAAU{i:06d}' for i in range(1, 7)), first['PackageLabelsToPrint'])

    def test_labels_refused_after_confirming_are_fetched_later_without_confirming_twice(self):
        amz = FakeAmazon()
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        amz.labels_fail = 1
        with self.assertRaises(I.ConfirmedNoFiles) as ctx:
            I.confirm_draft(amz, d)
        self.assertTrue(ctx.exception.confirmed)
        self.assertIn("Value null at 'cartonIdList'", str(ctx.exception))
        confirms = lambda: [c[2] for c in amz.calls if c[2] in ('confirmPlacementOption', 'confirmTransportationOptions')]
        self.assertEqual(['confirmPlacementOption', 'confirmTransportationOptions'], confirms())
        done = I.confirm_draft(amz, d)                          # picked up: reads only, confirms nothing again
        self.assertEqual(['confirmPlacementOption', 'confirmTransportationOptions'], confirms())
        self.assertEqual(['FBATESTAAAA', 'FBATESTBBBB'], sorted(x['confirmation_id'] for x in done['shipments']))
        # a refusal before Amazon confirmed anything is not ConfirmedNoFiles
        amz2 = FakeAmazon(fail_op='op-confirmPlacementOption')
        d2 = I.create_draft(amz2, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        with self.assertRaises(I.InboundError) as ctx:
            I.confirm_draft(amz2, d2)
        self.assertFalse(getattr(ctx.exception, 'confirmed', False))


class OwnerTests(unittest.TestCase):

    def test_every_am_sku_is_seller_prepped_unless_amazon_says_no_prep(self):
        details = {
            'A-FC': {'prepCategory': 'FC_PROVIDED', 'prepTypes': []},             # shirts: Amazon still wants an owner
            'A-BAG': {'prepCategory': 'TEXTILE', 'prepTypes': ['ITEM_POLYBAGGING']},
            'A-NOPREP': {'prepCategory': 'NONE', 'prepTypes': ['ITEM_NO_PREP']},
            'A-NONECAT': {'prepCategory': 'NONE', 'prepTypes': []},
            'A-ONLYNONE': {'prepCategory': 'TEXTILE', 'prepTypes': ['ITEM_POLYBAGGING'], 'prepOwnerConstraint': 'NONE_ONLY'},
            'A-SELLERLABEL': {'prepCategory': 'FC_PROVIDED', 'prepTypes': [], 'labelOwnerConstraint': 'SELLER_ONLY'},
        }
        amz = FakeAmazon(prep_details=lambda m: dict(details[m], msku=m) if m in details else None)
        owners = I.owners_for(amz, list(details) + ['A-MISSING'])
        self.assertEqual(('NONE', 'SELLER'), owners['A-FC'])
        self.assertEqual(('NONE', 'SELLER'), owners['A-BAG'])
        self.assertEqual(('NONE', 'NONE'), owners['A-NOPREP'])
        self.assertEqual(('NONE', 'NONE'), owners['A-NONECAT'])
        self.assertEqual(('NONE', 'NONE'), owners['A-ONLYNONE'])          # Amazon's constraint wins
        self.assertEqual(('SELLER', 'SELLER'), owners['A-SELLERLABEL'])
        self.assertEqual(('NONE', 'SELLER'), owners['A-MISSING'])          # no detail: ready to ship, seller

    def test_an_item_amazon_names_is_fixed_and_the_plan_tried_again(self):
        no_prep = lambda m: {'msku': m, 'prepCategory': 'NONE', 'prepTypes': ['ITEM_NO_PREP']}
        amz = FakeAmazon(prep_details=no_prep, prep_reject={'AMZZSU901SLS-M', 'AMZZSU903SLS - M'})
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual(3, sum(1 for c in amz.calls if c[2] == 'createInboundPlan'))   # two refusals, then it took
        items = {x['msku']: x for x in amz.bodies['createInboundPlan']['items']}
        self.assertEqual('SELLER', items['AMZZSU901SLS-M']['prepOwner'])
        self.assertEqual('SELLER', items['AMZZSU903SLS - M']['prepOwner'])    # a SKU with spaces is matched too
        self.assertEqual('NONE', items['AMZZSU901SLS-S']['prepOwner'])
        self.assertEqual(['SELLER', 'SELLER'], sorted(d['owners'][m][1] for m in ('AMZZSU901SLS-M', 'AMZZSU903SLS - M')))

    def test_a_refusal_that_names_no_owner_fix_still_stops(self):
        self.assertEqual([], I._fix_owners({'X-M': ('NONE', 'NONE')}, 'createInboundPlan: HTTP 400 (ERROR: address is invalid)'))
        owners = {'X-M': ('NONE', 'NONE')}
        self.assertEqual(['X-M'], I._fix_owners(owners, 'ERROR: X-M requires labelOwner but NONE was assigned. '
                                                        'Accepted values: [AMAZON, SELLER]'))
        self.assertEqual(('SELLER', 'NONE'), owners['X-M'])


class PackingListTests(unittest.TestCase):

    def test_packing_list_follows_amazons_boxes_in_label_order(self):
        dims = {'length': 24, 'width': 18, 'height': 9, 'unitOfMeasurement': 'IN'}
        boxes = I._box_list([
            {'boxId': 'FBATESTAAAAU000002', 'quantity': 1, 'dimensions': dims, 'weight': {'unit': 'LB', 'value': 22},
             'items': [{'msku': 'AMZZSU903SLS - M', 'asin': 'B0ZZ3M', 'fnsku': 'B0ZZ3M', 'quantity': 36}]},
            {'boxId': 'FBATESTAAAAU000001', 'quantity': 1, 'dimensions': dims, 'weight': {'unit': 'LB', 'value': 22.5},
             'items': [{'msku': m, 'asin': 'B0ZZ1', 'fnsku': 'B0ZZ1', 'quantity': q} for m, q in PREPACK.items()]}])
        self.assertEqual(['FBATESTAAAAU000001', 'FBATESTAAAAU000002'], [b['box_id'] for b in boxes])   # label order
        ship = {'confirmation_id': 'FBATESTAAAA', 'fc': 'SWF2', 'address': {'city': 'Yonkers', 'state': 'NY'},
                'box_list': boxes, 'workflow': 'wfTESTPLAN', 'name': 'Versa agent A0101a-SWF2'}
        rows = list(csv.reader(io.StringIO(I.packing_list_csv(
            ship, titles={'AMZZSU901SLS-M': 'Test Shirt Slim M'}, prep_types={'AMZZSU901SLS-M': 'FC_PROVIDED'}).decode('utf-8'))))
        # the layout of the CSV Send to Amazon gives once a shipment is created (Seller Central, Sep 2026)
        self.assertEqual([['Workflow name', 'wfTESTPLAN'], ['Shipment ID', 'FBATESTAAAA'],
                          ['Shipment name', 'Versa agent A0101a-SWF2'], ['Ship to', 'YONKERS, NY'],
                          ['Boxes', '2'], ['SKUs', '7'], ['Units', '72']], rows[:7])
        self.assertEqual([[], [], [], ['Individual units (2 boxes)']], rows[7:11])
        self.assertEqual(['SKU', 'Title', 'ASIN', 'FNSKU', 'Condition', 'Prep type', 'Total units', 'Box 1 units',
                          'Box 2 units'], rows[11])
        by_sku = {r[0]: r for r in rows[12:19]}
        self.assertEqual(['AMZZSU901SLS-M', 'Test Shirt Slim M', 'B0ZZ1', 'B0ZZ1', 'New', 'FC_PROVIDED', '8', '8', ''],
                         by_sku['AMZZSU901SLS-M'])
        self.assertEqual(['AMZZSU903SLS - M', '', 'B0ZZ3M', 'B0ZZ3M', 'New', '', '36', '', '36'], by_sku['AMZZSU903SLS - M'])
        tail = {r[6]: r[7:] for r in rows if len(r) > 7 and r[6]}
        self.assertEqual(['FBATESTAAAAU000001', 'FBATESTAAAAU000002'], tail['Box ID'])
        self.assertEqual(['22.5', '22'], tail['Box weight (lb):'])
        self.assertEqual(['9', '9'], tail['Box height (inch):'])


class LabelTests(unittest.TestCase):

    def test_pages_are_counted_and_two_a_box_means_the_ups_labels_are_there(self):
        one_page = b'<< /Type /Page /Parent 2 0 R >>'
        self.assertEqual(4, I.pdf_pages(b'%PDF-1.4 << /Type /Pages /Count 4 >>' + one_page * 4))
        self.assertEqual(0, I.pdf_pages(b'%PDF-1.4 fake labels'))      # unknown: never flagged

    def test_a_label_file_without_ups_labels_is_fetched_again_in_the_unified_format(self):
        pages = lambda n: b'%PDF-1.4 ' + b'<< /Type /Page >>' * n
        amz = FakeAmazon()
        amz.label_files = {I.DEFAULT_PAGE_TYPE: pages(6), I.UNIFIED_PAGE_TYPE: pages(12)}
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        done = I.confirm_draft(amz, d)
        shA = [x for x in done['shipments'] if x['fc'] == 'SWF2'][0]               # 6 boxes
        self.assertEqual((12, False), (shA['label_pages'], shA['ups_labels_missing']))
        self.assertEqual(('wfTESTPLAN', 'Versa agent test-SWF2'), (shA['workflow'], shA['name']))
        amz2 = FakeAmazon()
        amz2.label_files = {I.DEFAULT_PAGE_TYPE: pages(6), I.UNIFIED_PAGE_TYPE: pages(6)}
        d2 = I.create_draft(amz2, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        shA2 = [x for x in I.confirm_draft(amz2, d2)['shipments'] if x['fc'] == 'SWF2'][0]
        self.assertTrue(shA2['ups_labels_missing'])

    def test_an_unnamed_high_supply_refusal_is_flagged(self):
        amz = FakeAmazon(high_supply=True)
        with self.assertRaises(I.RefusedSkus) as ctx:
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        self.assertEqual(([], True), (ctx.exception.skus, ctx.exception.high_supply))
        amz = FakeAmazon(high_supply=True, supply_asin='B0ZZASINM')
        with self.assertRaises(I.RefusedSkus) as ctx:                     # Amazon names the ASIN in the details
            I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z',
                           asins={'AMZZSU903SLS - M': 'B0ZZASINM', 'AMZZSU901SLS-M': 'B0ZZOTHER'})
        self.assertEqual(['AMZZSU903SLS - M'], ctx.exception.skus)


def label_pdf(lines):
    import pymupdf
    doc = pymupdf.open()
    page = doc.new_page(width=306, height=432)
    for i, line in enumerate(lines):
        page.insert_text((10, 20 + 12 * i), line, fontsize=9)
    return doc.tobytes()


def has_pymupdf():
    try:
        import pymupdf  # noqa: F401
        return True
    except ImportError:
        return False


@unittest.skipUnless(has_pymupdf(), 'pymupdf is not installed')
class LabelAddressTests(unittest.TestCase):
    """The ticket's address = the SHIP TO printed on the FBA box label (David's rule): a warehouse
    Amazon routes "via UPS" sends the boxes to another address (Dec 1 2026)."""

    HEAD = ['FBA', 'Box 1 of 6 - 22lb', 'SHIP FROM:', 'Test Warehouse', '1 Test Way', 'Testville, CA 90001',
            'United States', 'SHIP TO:', 'FBA: Test Seller LLC']

    def test_the_printed_ship_to_is_read(self):
        pdf = label_pdf(self.HEAD + ['ZZT1 via UPS', '9 Hub Road', 'Hubtown, CA 90002-1234', 'United States',
                                     'FBATESTBBBBU000001', 'Mixed SKUs'])
        self.assertEqual({'line1': '9 Hub Road', 'line2': '', 'city': 'Hubtown', 'state': 'CA', 'zip': '90002-1234',
                          'label_name': 'ZZT1 via UPS'}, I.label_ship_to(pdf))
        two = label_pdf(self.HEAD + ['SWF2', '1 Dock St', 'Bldg 2', 'YONKERS, ny 10710', 'United States'])
        self.assertEqual(('1 Dock St', 'Bldg 2', 'YONKERS', 'NY'), tuple(I.label_ship_to(two)[k] for k in
                                                                         ('line1', 'line2', 'city', 'state')))
        self.assertIsNone(I.label_ship_to(label_pdf(['no address here'])))
        self.assertIsNone(I.label_ship_to(b'%PDF-1.4 fake labels'))

    def test_the_ticket_takes_the_label_address_and_the_csv_keeps_the_warehouse(self):
        amz = FakeAmazon()
        pdf = label_pdf(self.HEAD + ['ZZT1 via UPS', '9 Hub Road', 'Hubtown, CA 90002', 'United States'])
        amz.label_files = {I.DEFAULT_PAGE_TYPE: pdf, I.UNIFIED_PAGE_TYPE: pdf}
        d = I.create_draft(amz, 'Versa agent test', SOURCE, cartons(), BOX, '2026-11-24T16:00Z')
        done = I.confirm_draft(amz, d)
        zzt1 = [x for x in done['shipments'] if x['fc'] == 'ZZT1'][0]
        self.assertEqual(('9 Hub Road', 'Hubtown', 'label'), (zzt1['address']['line1'], zzt1['address']['city'],
                                                             zzt1['address_source']))
        self.assertEqual('Exampleton', zzt1['fc_address']['city'])          # Amazon's warehouse address
        ticket = {s.fc: s for s in I.ticket_shipments(d, done)}
        self.assertEqual(('9 Hub Road', 'Hubtown', 'CA', '90002'), tuple(ticket['ZZT1'].address[i] for i in (0, 2, 3, 4)))


class HelperTests(unittest.TestCase):

    def test_ready_window_skips_the_weekend(self):
        from datetime import datetime, timezone
        friday = datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)
        self.assertEqual('2026-11-30T16:00Z', I.ready_window_start(friday))

    def test_unknown_fc_without_address_points_to_the_labels(self):
        addr, source = I.fc_address('ZZZ9', {})
        self.assertEqual('missing', source)
        self.assertIn('box labels', addr['line1'])


class PantsTests(unittest.TestCase):

    def test_a_short_pants_size_is_named_by_waist_and_inseam(self):
        style = 'AMZZPPP01SRS'
        few = [Carton(f'{style}-3230', {f'{style}-3230': 36}) for _ in range(2)]
        self.assertEqual([f'{style} size 32/30 (2)'], I.short_types(few, 5))
        run = {f'{style}-3028': 16, f'{style}-3230': 20}
        self.assertEqual([f'{style} prepack (4)'], I.short_types([Carton(style, run) for _ in range(4)], 5))
        self.assertEqual([], I.short_types([Carton(style, run) for _ in range(5)], 5))


if __name__ == '__main__':
    unittest.main()

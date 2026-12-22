"""The daily FBM stock update (Dec 22 2026): amazon_fbm.py (the rules), the two listing calls in
amazon_spapi.py and the agent's run and send rules. Offline. Synthetic styles, a made-up seller id
and made-up addresses only."""
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_agent as A  # noqa: E402
import amazon_fbm as FB  # noqa: E402
import amazon_spapi as S  # noqa: E402

SELLER = 'A0TESTSELLER00'
OWNER, HELPER = 'owner@example.test', 'helper@example.test'
NOW = datetime(2026, 12, 23, 15, 30, tzinfo=timezone.utc)          # 10:30am New York, a Wednesday
SYNCED = '2026-12-23T15:02:00.123456Z'

# a shared style (the default 'AMNA' prefix holds 2 back) and a style sold on Amazon only
N_M, N_L = 'AMNAZZ901SLS-M-FBM', 'AMNAZZ901SLS-L-FBM'
B_1, B_2 = 'AMBEZZ902SLP-14-32', 'AMBEZZ902SLP-15-32'


def listing(sku, qty, status='Active', channel='DEFAULT', asin='B0ZZ000001', title='Test shirt'):
    return {'seller-sku': sku, 'asin1': asin, 'status': status, 'fulfillment-channel': channel,
            'quantity': str(qty), 'item-name': title}


def order(sku, qty, status='Unshipped', item='Unshipped', channel='Merchant', bought='2026-12-20T14:00:00+00:00'):
    return {'amazon-order-id': '111-0000001-0000001', 'sku': sku, 'quantity': str(qty), 'order-status': status,
            'item-status': item, 'fulfillment-channel': channel, 'ship-city': 'Testville', 'purchase-date': bought}


def fbm(sku, qty, status='Active'):
    return {'sku': sku, 'asin': 'B0ZZ000001', 'status': status, 'quantity': qty, 'title': 'Test shirt'}


class ReadingTests(unittest.TestCase):
    def test_only_merchant_fulfilled_listings_are_kept(self):
        rows = [listing(N_M, 4), listing('AMNAZZ901SLS-M-FBA', '', channel='AMAZON_NA'), listing('', 3),
                listing(N_M, 9), listing(B_1, '', status='Inactive'), listing(B_2, '-3')]
        got = FB.fbm_listings(rows)
        self.assertEqual([(N_M, 4), (B_1, 0), (B_2, 0)], [(x['sku'], x['quantity']) for x in got])
        self.assertEqual({'sku', 'asin', 'status', 'quantity', 'title'}, set(got[0]))

    def test_open_orders_are_merchant_lines_not_shipped_and_not_cancelled(self):
        rows = [order(N_M, 2), order(N_M, 1, status='Pending', item=''), order('AMNAZZ901SLS - M', 1),
                order(N_M, 5, status='Shipped', item='Shipped'), order(N_M, 5, status='Cancelled'),
                order(N_M, 5, status='Unshipped', item='Canceled'), order(N_M, 7, channel='Amazon'),
                order(B_1, 0), order('', 4)]
        got = FB.open_units(rows)
        self.assertEqual({'AMNAZZ901SLS-M': 4}, got)
        self.assertNotIn('Testville', repr(got))

    def test_orders_bought_after_the_nj_count_come_off_even_when_shipped(self):
        # NJ counted on the evening of Dec 22 (New York); an order bought after that is still in its number
        counted = datetime(2026, 12, 23, 3, 7, tzinfo=timezone.utc)
        shipped = dict(status='Shipped', item='Shipped')
        rows = [order(N_M, 1, bought='2026-12-23T04:00:00+00:00', **shipped),      # after the count, gone already
                order(N_M, 2, bought='2026-12-23T03:07:00Z', **shipped),           # at the count: taken off too
                order(N_M, 4, bought='2026-12-22T20:00:00+00:00', **shipped),      # before it: NJ knew
                order(N_M, 8, bought='not a date', **shipped), order(N_M, 16, bought='', **shipped),
                order(N_M, 32, bought='2026-12-23T05:00:00+00:00', status='Cancelled'),
                order(B_1, 1, bought='2026-12-10T10:00:00+00:00'),                 # old and not shipped: still open
                order(B_1, 2, bought='2026-12-23T09:00:00-05:00', **shipped)]      # 2pm UTC, after the count
        self.assertEqual({'AMNAZZ901SLS-M': 3, B_1: 3}, FB.open_units(rows, counted))
        self.assertEqual({B_1: 1}, FB.open_units(rows))                             # no count time: open lines only

    def test_the_count_time_reaches_the_orders_report(self):
        class Client:
            def run_report(self, kind, start=None, end=None, options=None):
                if kind == S.REPORT_ALL_LISTINGS:
                    return b'seller-sku\tasin1\tstatus\tfulfillment-channel\tquantity\titem-name\n'
                return ('sku\tquantity\torder-status\titem-status\tfulfillment-channel\tpurchase-date\n'
                        f'{B_1}\t2\tShipped\tShipped\tMerchant\t2026-12-23T12:00:00+00:00\n').encode()

        since = datetime(2026, 12, 23, 3, 7, tzinfo=timezone.utc)
        self.assertEqual({B_1: 2}, FB.read_amazon(Client(), NOW, 14, since)[1])
        self.assertEqual({}, FB.read_amazon(Client(), NOW, 14)[1])

    def test_a_report_amazon_cannot_build_is_a_problem_not_a_guess(self):
        class Client:
            def __init__(self, fail):
                self.fail, self.asked = fail, []

            def run_report(self, kind, start=None, end=None, options=None):
                self.asked.append((kind, start, end))
                if kind == self.fail:
                    raise S.SpApiError('getReport', 0, 'report_fatal', kind)
                if kind == S.REPORT_ALL_LISTINGS:
                    return ('seller-sku\tasin1\tstatus\tfulfillment-channel\tquantity\titem-name\n'
                            f'{N_M}\tB0ZZ000001\tActive\tDEFAULT\t4\tTest shirt\n').encode()
                return None                                   # Amazon cancels an orders report with no orders

        c = Client(None)
        listings, open_by, problems = FB.read_amazon(c, NOW, 14)
        self.assertEqual(([N_M], {}, []), ([x['sku'] for x in listings], open_by, problems))
        self.assertEqual(NOW - timedelta(days=14), c.asked[1][1])
        for kind in (S.REPORT_ALL_LISTINGS, S.REPORT_ORDERS_BY_DATE):
            self.assertEqual(1, len(FB.read_amazon(Client(kind), NOW, 14)[2]))


class NjTests(unittest.TestCase):
    def test_the_fba_tagged_row_in_nj_is_the_fbm_listings_stock(self):
        idx = FB.nj_index([('AMNAZZ901SLS-M-FBA', 6), ('AMNAZZ901SLS-M', 3), ('AMNAZZ901SLS-L-FBA', -4)])
        self.assertEqual((9, True), FB.nj_units(idx, N_M))
        self.assertEqual((0, True), FB.nj_units(idx, N_L))          # a negative never counts
        self.assertEqual((0, False), FB.nj_units(idx, 'AMNAZZ901SLS-XL-FBM'))
        self.assertEqual(9, idx['total'])

    def test_a_negative_row_never_eats_a_good_one(self):
        idx = FB.nj_index([('AMNAZZ901SLS-M-FBA', 6), ('AMNAZZ901SLS-M', -5)])
        self.assertEqual((6, True), FB.nj_units(idx, N_M))

    def test_a_neck_and_sleeve_row_is_the_same_size_as_its_letter(self):
        idx = FB.nj_index([('AMNAZZ901SLS-1515.53233', 7)])
        self.assertEqual((7, True), FB.nj_units(idx, N_M))

    def test_a_size_the_agent_cannot_read_only_matches_its_own_spelling(self):
        idx = FB.nj_index([(B_1, 22), ('AMBEZZ902SLP - 15-32', 41)])
        self.assertEqual((22, True), FB.nj_units(idx, B_1))
        self.assertEqual((41, True), FB.nj_units(idx, B_2))
        self.assertEqual((0, False), FB.nj_units(idx, 'AMBEZZ902SLP-17-34'))


class PlanTests(unittest.TestCase):
    def plan(self, listings, nj, open_by=None, rules=None):
        return FB.plan(listings, FB.nj_index(nj), open_by, rules)

    def row(self, result, sku):
        return next(x for x in result['rows'] if x['sku'] == sku)

    def test_a_listing_goes_to_what_nj_holds(self):
        r = self.plan([fbm(B_1, 3), fbm(B_2, 50), fbm('AMBEZZ902SLP-16-34', 8)],
                      [(B_1, 22), (B_2, 41), ('AMBEZZ902SLP-16-34', 8)])
        self.assertEqual([(22, 19), (41, -9), (8, 0)],
                         [(self.row(r, s)['target'], self.row(r, s)['change'])
                          for s in (B_1, B_2, 'AMBEZZ902SLP-16-34')])
        c = r['counts']
        self.assertEqual((3, 1, 1, 1, 61, 71), (c['listings'], c['raise'], c['lower'], c['same'], c['units_before'],
                                                c['units_after']))
        self.assertEqual(71, r['nj_units'])

    def test_no_brand_is_left_out(self):
        # David, Dec 22 2026: "theres no brand exclusion". Ben Sherman (BE) and Chaps (CH) styles are
        # kept out of shipments, but an FBM quantity is matched to NJ whatever the brand.
        r = self.plan([fbm('AMBEZZ902SLP-14-32', 0, 'Inactive'), fbm('AMCHZZ903SLS-M', 0, 'Inactive')],
                      [('AMBEZZ902SLP-14-32', 5), ('AMCHZZ903SLS-M', 4)])
        self.assertEqual([5, 4], [x['target'] for x in r['rows']])
        self.assertEqual(2, r['counts']['switched_on'])

    def test_units_on_open_orders_come_off(self):
        r = self.plan([fbm(B_1, 20)], [(B_1, 22)], {FB.core(B_1): 3})
        x = self.row(r, B_1)
        self.assertEqual((19, 3, ''), (x['target'], x['open'], x['why']))
        self.assertEqual(0, self.plan([fbm(B_1, 2)], [(B_1, 2)], {FB.core(B_1): 5})['rows'][0]['target'])

    def test_a_style_sold_on_another_site_keeps_a_cushion(self):
        r = self.plan([fbm(N_M, 0, 'Inactive'), fbm(N_L, 0, 'Inactive'), fbm(B_1, 0)],
                      [('AMNAZZ901SLS-M-FBA', 6), ('AMNAZZ901SLS-L-FBA', 2), (B_1, 6)])
        self.assertEqual((4, 2), (self.row(r, N_M)['target'], self.row(r, N_M)['held_back']))
        self.assertEqual((0, 2), (self.row(r, N_L)['target'], self.row(r, N_L)['held_back']))
        self.assertIn('another site', self.row(r, N_M)['why'])
        self.assertEqual((6, 0), (self.row(r, B_1)['target'], self.row(r, B_1)['held_back']))
        # the cushion is a setting: none, or one for every listing
        free = self.plan([fbm(N_M, 0)], [('AMNAZZ901SLS-M-FBA', 6)], rules={'shared': {}})
        self.assertEqual(6, free['rows'][0]['target'])
        every = self.plan([fbm(B_1, 0)], [(B_1, 6)], rules={'hold_back': 1})
        self.assertEqual(5, every['rows'][0]['target'])

    def test_a_listing_nj_has_nothing_for_goes_to_zero(self):
        r = self.plan([fbm(B_1, 7), fbm(B_2, 7)], [(B_1, 0)])
        self.assertEqual([(0, 'NJ has none'), (0, 'NJ has no stock under this SKU')],
                         [(x['target'], x['why']) for x in r['rows']])
        self.assertEqual(2, r['counts']['switched_off'])

    def test_two_listings_on_the_same_nj_units_do_not_both_show_them(self):
        twin = 'AMNAZZ901SLS-M'
        r = self.plan([fbm(twin, 0, 'Inactive'), fbm(N_M, 0, 'Inactive')], [('AMNAZZ901SLS-M-FBA', 12)])
        self.assertEqual((10, 0), (self.row(r, N_M)['target'], self.row(r, twin)['target']))
        self.assertIn(N_M, self.row(r, twin)['why'])
        self.assertEqual(12, r['nj_units'])                        # counted once
        # the listing that is live now keeps the stock, and an open order on either comes off once
        r = self.plan([fbm(twin, 5), fbm(N_M, 0, 'Inactive')], [('AMNAZZ901SLS-M-FBA', 12)], {'AMNAZZ901SLS-M': 1})
        self.assertEqual((9, 0), (self.row(r, twin)['target'], self.row(r, N_M)['target']))

    def test_rows_come_in_style_and_size_order(self):
        r = self.plan([fbm('AMNAZZ901SLS-XL-FBM', 0), fbm(N_L, 0), fbm(B_1, 0), fbm(N_M, 0)], [])
        self.assertEqual([B_1, N_M, N_L, 'AMNAZZ901SLS-XL-FBM'], [x['sku'] for x in r['rows']])


class HoldTests(unittest.TestCase):
    def setUp(self):
        self.stock = {'rows': [(B_1, 22), (B_2, 41)], 'synced_at': SYNCED}
        self.result = FB.plan([fbm(B_1, 3), fbm(B_2, 50)], FB.nj_index(self.stock['rows']))

    def test_a_good_day_holds_nothing(self):
        self.assertEqual([], FB.hold_reasons(self.result, self.stock, {'nj_units': 70}, None, NOW))
        self.assertEqual([], FB.hold_reasons(self.result, self.stock, None, None, NOW))

    def test_nj_stock_that_did_not_load_holds_the_update(self):
        for stock in (None, {}, {'rows': [], 'synced_at': SYNCED}, {'rows': [(B_1, 0)], 'synced_at': SYNCED}):
            self.assertIn('not loaded', FB.hold_reasons(self.result, stock, None, None, NOW)[0])

    def test_a_count_that_could_not_be_read_holds_the_update(self):
        why = FB.hold_reasons(self.result, {'rows': [], 'synced_at': None, 'problem': 'Dropbox list_folder 500'},
                              None, None, NOW)
        self.assertEqual(["the NJ warehouse's count could not be read (Dropbox list_folder 500)"], why)

    def test_old_nj_stock_holds_the_update(self):
        old = dict(self.stock, synced_at='2026-12-22T08:00:00Z')
        self.assertIn('count is 31 hours old', FB.hold_reasons(self.result, old, None, None, NOW)[0])
        self.assertEqual(1, len(FB.hold_reasons(self.result, dict(self.stock, synced_at=None), None, None, NOW)))

    def test_a_sharp_fall_in_nj_holds_the_update(self):
        why = FB.hold_reasons(self.result, self.stock, {'nj_units': 200}, None, NOW)
        self.assertEqual(1, len(why))
        self.assertIn('down from 200', why[0])
        self.assertEqual([], FB.hold_reasons(self.result, self.stock, {'nj_units': 120}, None, NOW))
        self.assertEqual([], FB.hold_reasons(self.result, self.stock, {'nj_units': 200}, {'max_drop': 0.9}, NOW))

    def test_anything_amazon_could_not_give_holds_the_update(self):
        why = FB.hold_reasons(self.result, self.stock, None, None, NOW, ['orders report: too slow'])
        self.assertEqual(['Amazon could not be read (orders report: too slow)'], why)
        empty = FB.plan([], FB.nj_index(self.stock['rows']))
        self.assertIn('no FBM listings', FB.hold_reasons(empty, self.stock, None, None, NOW)[0])


class FakeAmazon:
    """Amazon's side of a listing: the quantity it holds and what it answers to a patch."""

    def __init__(self, live=None, refuse=None, broken=None):
        self.live = dict(live or {})
        self.refuse = dict(refuse or {})        # sku -> error text
        self.broken = set(broken or ())         # sku -> the read raises
        self.reads, self.patches = [], []

    def listing(self, seller_id, sku):
        self.reads.append((seller_id, sku))
        if sku in self.broken:
            raise S.SpApiError('getListingsItem', 404, 'NOT_FOUND', 'no such listing')
        return {'product_type': 'SHIRT', 'asin': 'B0ZZ000001', 'status': ['BUYABLE'], 'quantity': self.live.get(sku)}

    def set_listing_quantity(self, seller_id, sku, product_type, quantity, preview=False):
        self.patches.append((sku, product_type, quantity, preview))
        if sku in self.refuse:
            return {'status': 'INVALID', 'submission_id': 's1', 'errors': [self.refuse[sku]], 'warnings': []}
        if not preview:
            self.live[sku] = quantity
        return {'status': 'VALID' if preview else 'ACCEPTED', 'submission_id': 's1', 'errors': [], 'warnings': []}


class WritingTests(unittest.TestCase):
    def rows(self, listings, nj, open_by=None):
        return FB.plan(listings, FB.nj_index(nj), open_by)['rows']

    def test_only_listings_that_must_change_are_written(self):
        amazon = FakeAmazon({B_1: 3, B_2: 41})
        rows = FB.apply(amazon, SELLER, self.rows([fbm(B_1, 3), fbm(B_2, 41)], [(B_1, 22), (B_2, 41)]))
        self.assertEqual([(SELLER, B_1)], amazon.reads)
        self.assertEqual([(B_1, 'SHIRT', 22, False)], amazon.patches)
        self.assertEqual(['set', None], [x.get('result') for x in rows])

    def test_amazon_is_read_again_right_before_the_write(self):
        # the report said 3, Amazon has 22 by now (someone fixed it): nothing to write
        amazon = FakeAmazon({B_1: 22})
        rows = FB.apply(amazon, SELLER, self.rows([fbm(B_1, 3)], [(B_1, 22)]))
        self.assertEqual(([], 'already', 0), (amazon.patches, rows[0]['result'], rows[0]['change']))

    def test_the_planned_number_is_written_whatever_amazon_shows(self):
        # planned from Amazon 10 and NJ 22; Amazon shows 9 at the write. A sale is already off the plan
        # through the orders report, so 22 is written, not 21
        amazon = FakeAmazon({B_1: 9})
        rows = FB.apply(amazon, SELLER, self.rows([fbm(B_1, 10)], [(B_1, 22)]))
        self.assertEqual([(B_1, 'SHIRT', 22, False)], amazon.patches)
        self.assertEqual((22, 9, 13), (rows[0]['target'], rows[0]['amazon'], rows[0]['change']))
        # the agent set 163 minutes ago and an old number of 172 is still around: nothing comes off twice
        amazon = FakeAmazon({B_1: 163})
        rows = FB.apply(amazon, SELLER, self.rows([fbm(B_1, 172)], [(B_1, 163)]))
        self.assertEqual(([], 'already', 163), (amazon.patches, rows[0]['result'], rows[0]['target']))

    def test_amazons_live_quantity_replaces_the_reports(self):
        # the report is behind: it says 172 and 0, Amazon itself shows 163 and 5
        amazon = FakeAmazon({B_1: 163, B_2: 5}, broken={'AMBEZZ902SLP-16-34'})
        listings = [fbm(B_1, 172), fbm(B_2, 0, 'Inactive'), fbm('AMBEZZ902SLP-16-34', 7),
                    fbm('Parent listing', 0, 'Incomplete'), fbm(N_M, 3)]
        self.assertEqual((4, 1), FB.read_live(amazon, SELLER, listings))       # the parent is not asked for
        self.assertEqual([163, 5, 7, 0, 3], [l['quantity'] for l in listings])  # N_M has no merchant quantity
        self.assertEqual([None, None, True, None, None], [l.get('unread') for l in listings])
        self.assertNotIn((SELLER, 'Parent listing'), amazon.reads)
        rows = FB.plan(listings[:2], FB.nj_index([(B_1, 163), (B_2, 5)]))['rows']
        self.assertEqual([0, 0], [r['change'] for r in rows])                   # nothing to write after all

    def test_one_refusal_does_not_stop_the_rest(self):
        amazon = FakeAmazon({B_1: 3, B_2: 50}, refuse={B_1: 'The quantity is not valid'},
                            broken={'AMBEZZ902SLP-16-34'})
        rows = FB.apply(amazon, SELLER, self.rows([fbm(B_1, 3), fbm(B_2, 50), fbm('AMBEZZ902SLP-16-34', 1)],
                                                  [(B_1, 22), (B_2, 41)]))
        by = {x['sku']: x for x in rows}
        self.assertEqual(('failed', 'The quantity is not valid'), (by[B_1]['result'], by[B_1]['error']))
        self.assertEqual('set', by[B_2]['result'])
        self.assertEqual('failed', by['AMBEZZ902SLP-16-34']['result'])
        self.assertIn('NOT_FOUND', by['AMBEZZ902SLP-16-34']['error'])
        c = FB.counts(rows)
        self.assertEqual((1, 2), (c['set'], c['failed']))

    def test_the_write_path_is_proved_without_changing_a_number(self):
        amazon = FakeAmazon({B_1: 3})
        got = FB.check_access(amazon, SELLER, self.rows([fbm(B_1, 3)], [(B_1, 22)]))
        self.assertEqual((True, B_1), (got['ok'], got['sku']))
        self.assertEqual([(B_1, 'SHIRT', 3, True)], amazon.patches)          # its own number, validation only
        self.assertEqual({B_1: 3}, amazon.live)

    def test_a_refused_test_says_so(self):
        rows = self.rows([fbm(B_1, 3)], [(B_1, 22)])
        self.assertIs(False, FB.check_access(FakeAmazon({B_1: 3}, refuse={B_1: 'Not allowed'}), SELLER, rows)['ok'])
        self.assertIs(False, FB.check_access(FakeAmazon(broken={B_1}), SELLER, rows)['ok'])
        self.assertIsNone(FB.check_access(FakeAmazon({B_1: 3}), '', rows)['ok'])
        self.assertIsNone(FB.check_access(FakeAmazon(), SELLER, rows)['ok'])   # no merchant quantity to test on
        self.assertIsNone(FB.check_access(FakeAmazon(), SELLER, [])['ok'])


class EmailTests(unittest.TestCase):
    def setUp(self):
        self.result = FB.plan([fbm(B_1, 3), fbm(B_2, 50), fbm(N_M, 4)],
                              FB.nj_index([(B_1, 22), (B_2, 0), ('AMNAZZ901SLS-M-FBA', 6)]))

    def test_an_update_lists_what_changed(self):
        FB.apply(FakeAmazon({B_1: 3, B_2: 50, N_M: 4}), SELLER, self.result['rows'])
        subject, html = FB.email(self.result, NOW)
        self.assertEqual('Amazon FBM stock updated: 2 listings changed (12/23)', subject)
        self.assertIn(B_1, html)
        self.assertIn('1 were already right', html)
        self.assertIn('1 went up, 1 went down (1 to zero)', html)
        self.assertNotIn(N_M, html)                                 # it was right already
        self.assertNotIn('—', subject + html)                 # David: never an em dash

    def test_a_preview_says_nothing_was_changed(self):
        subject, html = FB.email(self.result, NOW, preview=True)
        self.assertEqual('Preview: Amazon FBM stock update, 2 listings would change (12/23)', subject)
        self.assertIn('Nothing was changed on Amazon', html)
        self.assertIn('Would show', html)

    def test_a_held_day_says_why(self):
        subject, html = FB.email(self.result, NOW, held=['the NJ stock was not loaded on the server'])
        self.assertEqual('Amazon FBM stock NOT updated (12/23)', subject)
        self.assertIn('the NJ stock was not loaded on the server', html)
        self.assertIn('did not change any FBM quantity', html)

    def test_a_listing_amazon_would_not_take_is_named(self):
        FB.apply(FakeAmazon({B_1: 3, B_2: 50, N_M: 4}, refuse={B_1: 'The quantity is not valid'}), SELLER,
                 self.result['rows'])
        subject, html = FB.email(self.result, NOW)
        self.assertIn('1 listing changed', subject)
        self.assertIn('could not be updated', html)
        self.assertIn('The quantity is not valid', html)


class FakeResponse:
    def __init__(self, status=200, body=None):
        self.status_code, self._body, self.headers = status, body, {}
        self.content = json.dumps(body or {}).encode('utf-8')

    def json(self):
        return self._body


class ClientTests(unittest.TestCase):
    """The two listing calls: what goes to Amazon and what comes back."""

    def client(self, answers):
        self.sent = []

        class Session:
            def request(_s, method, url, **kw):
                self.sent.append((method, url, kw))
                if 'auth/o2/token' in url:
                    return FakeResponse(200, {'access_token': 'Atza|test-token', 'expires_in': 3600})
                return answers.pop(0)
        cfg = S.SpApiConfig('amzn1.application-oa2-client.TESTONLY', 'test-secret', 'Atzr|test-refresh')
        return S.SpApiClient(cfg, session=Session(), sleep=lambda _d: None, clock=lambda: 1000.0)

    def test_a_listing_is_read_with_its_fbm_quantity_and_product_type(self):
        c = self.client([FakeResponse(200, {
            'sku': 'AMZZSU901SLS - M', 'summaries': [{'marketplaceId': S.MARKETPLACE_US, 'asin': 'B0ZZ000001',
                                                     'productType': 'SHIRT', 'status': ['BUYABLE', 'DISCOVERABLE']}],
            'fulfillmentAvailability': [{'fulfillmentChannelCode': 'AMAZON_NA', 'quantity': 300},
                                        {'fulfillmentChannelCode': 'DEFAULT', 'quantity': 7}]})])
        got = c.listing(SELLER, 'AMZZSU901SLS - M')
        self.assertEqual({'product_type': 'SHIRT', 'asin': 'B0ZZ000001', 'status': ['BUYABLE', 'DISCOVERABLE'],
                          'quantity': 7}, got)
        method, url, kw = self.sent[-1]
        self.assertEqual('GET', method)
        self.assertTrue(url.endswith(f'/listings/2021-08-01/items/{SELLER}/AMZZSU901SLS%20-%20M'))
        self.assertEqual({'marketplaceIds': S.MARKETPLACE_US, 'includedData': 'summaries,fulfillmentAvailability'},
                         kw['params'])

    def test_a_listing_with_no_merchant_quantity_reads_as_none(self):
        c = self.client([FakeResponse(200, {'sku': 'X', 'summaries': [], 'fulfillmentAvailability': [
            {'fulfillmentChannelCode': 'AMAZON_NA', 'quantity': 300}]})])
        self.assertEqual({'product_type': '', 'asin': '', 'status': [], 'quantity': None}, c.listing(SELLER, 'X'))

    def test_the_quantity_is_merged_and_nothing_else_is_sent(self):
        c = self.client([FakeResponse(200, {'sku': 'X', 'status': 'ACCEPTED', 'submissionId': 'sub-1', 'issues': [
            {'code': '100', 'message': 'A note', 'severity': 'WARNING'}]})])
        got = c.set_listing_quantity(SELLER, 'AMZZSU901SLS-M-FBM', 'SHIRT', 12)
        self.assertEqual({'status': 'ACCEPTED', 'submission_id': 'sub-1', 'errors': [], 'warnings': ['A note']}, got)
        method, url, kw = self.sent[-1]
        self.assertEqual('PATCH', method)
        self.assertTrue(url.endswith(f'/listings/2021-08-01/items/{SELLER}/AMZZSU901SLS-M-FBM'))
        self.assertEqual({'marketplaceIds': S.MARKETPLACE_US, 'issueLocale': 'en_US'}, kw['params'])
        self.assertEqual({'productType': 'SHIRT', 'patches': [{
            'op': 'merge', 'path': '/attributes/fulfillment_availability',
            'value': [{'fulfillment_channel_code': 'DEFAULT', 'quantity': 12}]}]}, kw['json'])

    def test_a_preview_asks_amazon_to_validate_only(self):
        c = self.client([FakeResponse(200, {'sku': 'X', 'status': 'VALID', 'submissionId': 's', 'issues': []}),
                         FakeResponse(200, {'sku': 'X', 'status': 'INVALID', 'submissionId': 's', 'issues': [
                             {'code': '90220', 'message': 'Product type is wrong', 'severity': 'ERROR'}]})])
        self.assertEqual('VALID', c.set_listing_quantity(SELLER, 'X', 'SHIRT', 3, preview=True)['status'])
        self.assertEqual('VALIDATION_PREVIEW', self.sent[-1][2]['params']['mode'])
        # Amazon refuses `merge` in a validation, so the test patch is a `replace` (nothing is saved)
        self.assertEqual(['replace'], [p['op'] for p in self.sent[-1][2]['json']['patches']])
        bad = c.set_listing_quantity(SELLER, 'X', '', 3)
        self.assertEqual(['merge'], [p['op'] for p in self.sent[-1][2]['json']['patches']])   # a real update merges
        self.assertEqual(('INVALID', ['Product type is wrong']), (bad['status'], bad['errors']))
        self.assertEqual('PRODUCT', self.sent[-1][2]['json']['productType'])
        self.assertNotIn('mode', self.sent[-1][2]['params'])

    def test_a_negative_quantity_never_leaves(self):
        c = self.client([])
        with self.assertRaises(ValueError):
            c.set_listing_quantity(SELLER, 'X', 'SHIRT', -1)
        self.assertEqual([], self.sent)


class AgentTests(unittest.TestCase):
    """The agent's run: a preview writes nothing, a real update writes and tells David, and a day
    that looks wrong is held."""

    def setUp(self):
        self.store, self.sent = {}, []
        self.amazon = FakeAmazon({B_1: 3, B_2: 50, N_M: 0})
        self.listings = [fbm(B_1, 3), fbm(B_2, 50), fbm(N_M, 0, 'Inactive')]
        self.open, self.problems = {}, []
        self.stock = {'rows': [(B_1, 22), (B_2, 41), ('AMNAZZ901SLS-M-FBA', 6)], 'synced_at': SYNCED}
        self.reads = 0
        self.agent = A.Agent({
            'client': lambda: self.amazon, 'store_get': self.store.get, 'store_put': self.store.__setitem__,
            'send_email': self._send, 'stock_rows': lambda: [], 'prepack_resolver': lambda: (lambda b: {}),
            'meta_for': lambda b: {}, 'nj_stock': lambda: self.stock, 'fbm_read': self._read})
        self.agent.update_settings({'david': OWNER, 'approvers': [OWNER], 'watchers': [HELPER],
                                    'seller_id': f' {SELLER} ', 'fbm_daily': 'true'})

    def _send(self, to, subject, html, attachments, cc=None, reply_to=None):
        self.sent.append({'to': to, 'subject': subject, 'html': html, 'cc': cc})
        return True, 'ok'

    def _read(self, client, now, days, since=None):
        self.reads += 1
        self.since = since
        return [dict(x) for x in self.listings], dict(self.open), list(self.problems)

    def test_orders_are_read_from_six_hours_before_the_nj_count(self):
        self.stock['synced_at'] = '2026-12-23T03:07:10Z'                     # the night before, 10:07pm New York
        out = self.agent.fbm_update(NOW, dry_run=True)
        self.assertEqual(datetime(2026, 12, 22, 21, 7, 10, tzinfo=timezone.utc), self.since)
        self.assertEqual('2026-12-23T03:07:10Z', out['nj_read_at'])
        self.assertIn('(Tuesday, December 22 at 10:07 PM)', self.agent.fbm_last()['html'])
        self.stock['synced_at'] = None                                       # no count time: open orders only
        self.agent.fbm_update(NOW, dry_run=True)
        self.assertIsNone(self.since)

    def test_a_second_update_minutes_later_changes_nothing_although_the_report_is_behind(self):
        self.listings = [fbm(B_1, 50), fbm(B_2, 41), fbm(N_M, 4)]
        self.amazon.live = {B_1: 50, B_2: 41, N_M: 4}
        self.assertEqual('updated', self.agent.fbm_update(NOW)['status'])     # 50 -> 22
        # ten minutes later Amazon's report still shows 50; Amazon itself shows the 22 the agent set
        out = self.agent.fbm_update(NOW + timedelta(minutes=10), force=True)
        self.assertEqual(('updated', 22, 3), (out['status'], self.amazon.live[B_1], out['counts']['same']))
        self.assertEqual(1, len([p for p in self.amazon.patches if p[0] == B_1]))
        self.assertEqual(1, len(self.sent))                                   # nothing changed: no second email

    def test_the_update_is_held_when_amazon_will_not_show_the_listings(self):
        self.amazon.broken = {B_1, B_2, N_M}
        self.listings += [fbm(f'AMBEZZ90{i}SLP-14-32', 1) for i in range(3, 6)]
        self.amazon.broken |= {l['sku'] for l in self.listings}
        out = self.agent.fbm_update(NOW)
        self.assertEqual(('held', []), (out['status'], self.amazon.patches))
        self.assertIn('would not show 6 of 6 listings', out['detail'])

    def test_it_is_off_until_switched_on(self):
        self.assertIs(False, A.DEFAULT_SETTINGS['fbm_daily'])
        self.assertEqual(SELLER, self.agent.settings()['seller_id'])

    def test_a_preview_reads_everything_and_changes_nothing(self):
        out = self.agent.fbm_update(NOW, dry_run=True)
        self.assertEqual(('dry_run', 3, 2, 1), (out['status'], out['counts']['listings'], out['counts']['raise'],
                                                out['counts']['lower']))
        self.assertEqual({B_1: 3, B_2: 50, N_M: 0}, self.amazon.live)
        self.assertEqual([True], [p[3] for p in self.amazon.patches])       # the validation test only
        self.assertEqual([], self.sent)
        kept = self.agent.fbm_last()
        self.assertEqual((True, 3), (kept['access']['ok'], len(kept['rows'])))
        self.assertIn('Preview', kept['subject'])
        self.assertNotIn('day', self.store['state'].get('fbm') or {})        # a preview is not today's update

    def test_an_update_sets_every_listing_and_tells_david_and_his_assistant(self):
        out = self.agent.fbm_update(NOW)
        self.assertEqual('updated', out['status'])
        self.assertEqual({B_1: 22, B_2: 41, N_M: 4}, self.amazon.live)       # the shared style keeps 2 back
        self.assertEqual(1, len(self.sent))
        self.assertEqual((OWNER, [HELPER]), (self.sent[0]['to'], self.sent[0]['cc']))
        self.assertEqual('Amazon FBM stock updated: 3 listings changed (12/23)', self.sent[0]['subject'])
        fb = self.store['state']['fbm']
        self.assertEqual(('2026-12-23', 69), (fb['day'], fb['nj_units']))

    def test_it_runs_once_a_day_unless_an_admin_forces_it(self):
        self.agent.fbm_update(NOW)
        self.assertEqual('already_done', self.agent.fbm_update(NOW + timedelta(hours=2))['status'])
        self.assertEqual(1, self.reads)
        self.stock['rows'][0] = (B_1, 20)
        self.assertEqual('updated', self.agent.fbm_update(NOW + timedelta(hours=3), force=True)['status'])
        self.assertEqual(20, self.amazon.live[B_1])

    def test_a_day_with_nothing_to_change_sends_nothing(self):
        self.amazon.live = {B_1: 22, B_2: 41, N_M: 4}
        self.listings = [fbm(B_1, 22), fbm(B_2, 41), fbm(N_M, 4)]
        out = self.agent.fbm_update(NOW)
        self.assertEqual(('updated', 3), (out['status'], out['counts']['same']))
        self.assertEqual(([], []), (self.amazon.patches, self.sent))
        self.assertEqual(3, len(self.amazon.reads))                           # each listing asked for once
        self.assertEqual('2026-12-23', self.store['state']['fbm']['day'])

    def test_nothing_is_written_while_the_agent_is_paused_or_has_no_seller_id(self):
        self.agent.update_settings({'paused': True})
        self.assertEqual('paused', self.agent.fbm_update(NOW)['status'])
        self.assertIs(False, self.agent.fbm_due(NOW))
        self.agent.update_settings({'paused': False, 'seller_id': ''})
        self.assertEqual('error', self.agent.fbm_update(NOW)['status'])
        self.assertEqual((0, []), (self.reads, self.amazon.patches))
        self.assertIsNone(self.agent.fbm_update(NOW, dry_run=True)['access']['ok'])   # a preview still reads

    def test_nj_stock_that_did_not_load_holds_the_update_and_david_hears_once(self):
        good, self.stock = self.stock, {'rows': [], 'synced_at': None}
        out = self.agent.fbm_update(NOW)
        self.assertEqual('held', out['status'])
        self.assertIn('not loaded', out['detail'])
        self.assertEqual([], self.amazon.patches)
        self.assertEqual(['Amazon FBM stock NOT updated (12/23)'], [m['subject'] for m in self.sent])
        self.assertEqual('held', self.agent.fbm_update(NOW + timedelta(hours=1))['status'])
        self.assertEqual(1, len(self.sent))                         # told once that day
        self.assertIs(True, self.agent.fbm_due(NOW + timedelta(hours=2, minutes=1)))
        self.stock = good                                           # the stock is back: the day's update goes
        self.assertEqual('updated', self.agent.fbm_update(NOW + timedelta(hours=3))['status'])
        self.assertEqual(22, self.amazon.live[B_1])

    def test_a_report_amazon_could_not_build_holds_the_update(self):
        self.problems = ['orders report: Amazon could not build it']
        out = self.agent.fbm_update(NOW)
        self.assertEqual(('held', []), (out['status'], self.amazon.patches))
        self.assertIn('orders report', self.sent[0]['html'])

    def test_a_sharp_fall_in_nj_is_held_until_an_admin_looks(self):
        self.agent.fbm_update(NOW)                                   # 69 units behind the listings
        tomorrow = NOW + timedelta(days=1)
        self.stock = {'rows': [(B_1, 2), (B_2, 1)], 'synced_at': '2026-12-24T15:02:00Z'}
        self.listings = [fbm(B_1, 22), fbm(B_2, 41), fbm(N_M, 4)]
        out = self.agent.fbm_update(tomorrow)
        self.assertEqual('held', out['status'])
        self.assertIn('down from 69', out['detail'])
        self.assertEqual(22, self.amazon.live[B_1])
        self.assertEqual('updated', self.agent.fbm_update(tomorrow, force=True)['status'])
        self.assertEqual({B_1: 2, B_2: 1, N_M: 0}, self.amazon.live)
        self.assertEqual(3, self.store['state']['fbm']['nj_units'])

    def test_a_listing_amazon_refuses_is_tried_again_and_then_let_go(self):
        self.amazon.refuse = {B_1: 'The quantity is not valid'}
        out = self.agent.fbm_update(NOW)
        self.assertEqual('partly_updated', out['status'])
        self.assertNotIn('day', self.store['state']['fbm'])          # not finished: it comes back within the hour
        self.assertIs(False, self.agent.fbm_due(NOW + timedelta(minutes=30)))
        self.assertIs(True, self.agent.fbm_due(NOW + timedelta(hours=1, minutes=1)))
        self.listings = [fbm(B_1, 3), fbm(B_2, 41), fbm(N_M, 4)]
        self.assertEqual('failed', self.agent.fbm_update(NOW + timedelta(hours=1, minutes=1))['status'])
        self.assertEqual(1, len(self.sent))                         # the failure was told with the first email
        self.assertEqual('failed', self.agent.fbm_update(NOW + timedelta(hours=2, minutes=2))['status'])
        self.assertEqual('2026-12-23', self.store['state']['fbm']['day'])   # three tries, then tomorrow
        self.assertIn('could not be updated', self.sent[0]['html'])

    def test_when_the_daily_update_is_due(self):
        due = self.agent.fbm_due
        self.assertIs(True, due(NOW))                                # 10:30am New York
        self.assertIs(False, due(NOW - timedelta(hours=1)))         # 9:30am: before the hour
        self.assertIs(False, due(NOW + timedelta(hours=10)))        # 8:30pm: too late in the day
        self.assertIs(True, due(datetime(2026, 12, 26, 16, 0, tzinfo=timezone.utc)))   # a Saturday: every day
        self.agent.update_settings({'fbm_daily': False})
        self.assertIs(False, due(NOW))
        self.agent.update_settings({'fbm_daily': True})
        self.agent.fbm_update(NOW)
        self.assertIs(False, due(NOW + timedelta(hours=2)))         # done today
        self.assertIs(True, due(NOW + timedelta(days=1)))           # and due again tomorrow

    def test_status_says_whether_the_update_is_on_without_any_listing_data(self):
        self.agent.fbm_update(NOW)
        fb = self.agent.status()['fbm']
        self.assertEqual({'day', 'at', 'tried', 'daily', 'seller_id_set'}, set(fb))
        self.assertEqual((True, True, '2026-12-23'), (fb['daily'], fb['seller_id_set'], fb['day']))
        self.assertNotIn(SELLER, repr(self.agent.status()))


if __name__ == '__main__':
    unittest.main()

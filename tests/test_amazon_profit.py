"""The daily Amazon profit email (Dec 3 2026): amazon_finance.py (Amazon's finance events),
amazon_profit.py (the math and the email) and the agent's send rules. Synthetic styles, made-up
order numbers and addresses only."""
import os
import sys
import unittest
from datetime import date, datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_agent as A  # noqa: E402
import amazon_finance as F  # noqa: E402
import amazon_profit as PF  # noqa: E402
import amazon_spapi as S  # noqa: E402
import amazon_sync as Y  # noqa: E402

A_M, A_L, B_L = 'AMNAZZ901SLS-M-FBA', 'AMNAZZ901SLS-L-FBA', 'AMUSZZ902RFB-L-FBA'
ASIN = {A_M: 'B0ZZA1', A_L: 'B0ZZA2', B_L: 'B0ZZB1'}
PARENT = {'B0ZZA1': 'B0ZZPA', 'B0ZZA2': 'B0ZZPA', 'B0ZZB1': 'B0ZZPB'}
OWNER, PARTNER, HELPER = 'owner@example.test', 'partner@example.test', 'helper@example.test'


def money(v):
    return {'CurrencyCode': 'USD', 'CurrencyAmount': v}


def charge(kind, v):
    return {'ChargeType': kind, 'ChargeAmount': money(v)}


def fee(kind, v):
    return {'FeeType': kind, 'FeeAmount': money(v)}


def shipment(order, sku, qty, price, commission, fba, posted='2026-12-02T10:00:00Z', shipping=0.0, order_fee=0.0):
    item = {'SellerSKU': sku, 'QuantityShipped': qty,
            'ItemChargeList': [charge('Principal', price), charge('Tax', 2.5)]
            + ([charge('ShippingCharge', shipping)] if shipping else []),
            'ItemFeeList': [fee('Commission', -commission), fee('FBAPerUnitFulfillmentFee', -fba)]
            + ([fee('ShippingChargeback', -shipping)] if shipping else []),
            'ItemTaxWithheldList': [{'TaxCollectionModel': 'MarketplaceFacilitator',
                                     'TaxesWithheld': [charge('MarketplaceFacilitatorTax-Principal', -2.5)]}],
            'PromotionList': []}
    ev = {'AmazonOrderId': order, 'PostedDate': posted, 'ShipmentItemList': [item]}
    if order_fee:
        ev['OrderFeeList'] = [fee('SomeOrderFee', -order_fee)]
    return ev


def refund(order, sku, qty, price, commission_back, admin_fee, posted, promo_back=0.0):
    return {'AmazonOrderId': order, 'PostedDate': posted, 'ShipmentItemAdjustmentList': [{
        'SellerSKU': sku, 'QuantityShipped': qty,
        'ItemChargeAdjustmentList': [charge('Principal', -price), charge('Tax', -2.5)],
        'ItemFeeAdjustmentList': [fee('Commission', commission_back), fee('RefundCommission', -admin_fee)],
        'PromotionAdjustmentList': [{'PromotionAmount': money(promo_back)}] if promo_back else []}]}


def at(stamp):
    return datetime.fromisoformat(stamp.replace('Z', '+00:00'))


class FinanceTests(unittest.TestCase):
    """Amazon's finance events turned into fees per order line, fee rates, refunds and account costs."""

    def test_an_items_money_leaves_tax_out_and_keeps_the_referral_fee_apart(self):
        m = F.item_money(shipment('111-0000001-0000001', A_M, 2, 69.98, 10.5, 10.8)['ShipmentItemList'][0])
        self.assertEqual({'principal': 69.98, 'other': 0.0, 'fees': -21.3, 'commission': -10.5, 'chargeback': 0.0,
                          'promo': 0.0, 'qty': 2}, {k: round(v, 2) for k, v in m.items()})

    def test_amazon_ca_and_mx_money_is_left_out(self):
        ca = shipment('O7', A_M, 1, 44.99, 7.65, 6.2)
        ca['MarketplaceName'] = 'Amazon.ca'
        us = shipment('O8', A_M, 1, 34.99, 5.25, 5.4)
        us['MarketplaceName'] = 'Amazon.com'
        self.assertEqual([('O8', A_M)], list(F.shipped_lines({F.SHIPMENTS: [ca, us]})))
        self.assertEqual(1, F.fee_model({F.SHIPMENTS: [ca, us]})[A_M]['qty'])
        mx = refund('O9', A_M, 1, 600.0, 90.0, 18.0, '2026-12-02T12:00:00Z')
        mx['MarketplaceName'] = 'Amazon.com.mx'
        self.assertEqual({}, F.refunds({'RefundEventList': [mx]}))

    def test_shipping_the_buyer_paid_passes_through_and_never_lowers_the_fees(self):
        # Dec 3 2026: a shipping credit counted without its free-shipping promotion made fees look 14% low
        ev = shipment('O1', A_M, 1, 34.99, 5.25, 5.4)
        it = ev['ShipmentItemList'][0]
        it['ItemChargeList'].append(charge('ShippingCharge', 5.99))
        it['PromotionList'] = [{'PromotionAmount': money(-5.99)}]
        self.assertEqual(-10.65, round(F.shipped_lines({F.SHIPMENTS: [ev]})[('O1', A_M)]['fees'], 2))
        self.assertEqual(-5.4, round(F.fee_model({F.SHIPMENTS: [ev]})[A_M]['other'], 2))
        kinds = F.fee_kinds({F.SHIPMENTS: [ev]})
        self.assertEqual((1, -5.25, 5.99, -5.99), (kinds['units'], kinds['fees']['Commission'],
                                                    kinds['charges']['ShippingCharge'], kinds['promotions']))

    def test_shipped_lines_are_per_order_and_sku_and_shipping_paid_cancels_its_chargeback(self):
        evs = {F.SHIPMENTS: [shipment('O1', A_M, 1, 34.99, 5.25, 5.4, shipping=4.99),
                             shipment('O1', A_M, 1, 34.99, 5.25, 5.4, order_fee=1.0),    # the second unit, later
                             shipment('O2', B_L, 1, 19.99, 3.0, 4.0)]}
        lines = F.shipped_lines(evs)
        self.assertEqual({('O1', A_M), ('O2', B_L)}, set(lines))
        self.assertEqual((2, 69.98, -22.3), (lines[('O1', A_M)]['qty'], round(lines[('O1', A_M)]['principal'], 2),
                                             round(lines[('O1', A_M)]['fees'], 2)))

    def test_the_fee_model_splits_the_referral_fee_from_the_per_unit_fees(self):
        model = F.fee_model({F.SHIPMENTS: [shipment('O1', A_M, 2, 69.98, 10.5, 10.8)]})
        self.assertEqual({A_M: {'principal': 69.98, 'commission': -10.5, 'other': -10.8, 'qty': 2}},
                         {k: {f: round(v, 2) for f, v in x.items()} for k, x in model.items()})

    def test_refunds_count_in_the_window_amazon_booked_them_less_the_fees_returned(self):
        evs = {'RefundEventList': [refund('O1', A_M, 1, 34.99, 5.25, 1.05, '2026-12-02T12:00:00Z', promo_back=5.0),
                                   refund('O9', A_M, 1, 34.99, 5.25, 1.05, '2026-11-30T12:00:00Z')],
               'GuaranteeClaimEventList': [refund('O3', B_L, 1, 19.99, 3.0, 0.6, '2026-12-02T13:00:00Z')]}
        got = F.refunds(evs, at('2026-12-01T08:00:00Z'), at('2026-12-03T08:00:00Z'))
        self.assertEqual({A_M: (1, -25.79), B_L: (1, -17.59)},
                         {k: (v['units'], round(v['amount'], 2)) for k, v in got.items()})

    def test_account_costs_name_each_kind_and_count_what_they_do_not_know(self):
        evs = {'ServiceFeeEventList': [{'FeeList': [fee('FBAStorageFee', -120.0), fee('Subscription', -39.99),
                                                    fee('FBAInboundTransportationFee', -60.0),
                                                    fee('FBACustomerReturnPerUnitFee', -6.91), fee('FBARemovalFee', -1.07)]}],
               'ProductAdsPaymentEventList': [{'postedDate': '2026-12-02T00:00:00Z', 'transactionType': 'Charge',
                                               'baseValue': money(250.0), 'transactionValue': money(250.0)},
                                              {'postedDate': '2026-11-20T00:00:00Z', 'transactionType': 'Charge',
                                               'baseValue': money(999.0)}],
               'AdjustmentEventList': [{'PostedDate': '2026-12-02T09:00:00Z', 'AdjustmentType': 'FBAInventoryReimbursement',
                                        'AdjustmentAmount': money(40.0)}],
               'RetrochargeEventList': [{'PostedDate': '2026-12-02T09:00:00Z'}],          # a tax correction: out
               'NewKindOfEventList': [{'PostedDate': '2026-12-02T09:00:00Z'}]}
        costs, skipped = F.account_costs(evs, at('2026-12-01T08:00:00Z'), at('2026-12-03T08:00:00Z'))
        self.assertEqual({'FBA storage': -120.0, 'Seller subscription': -39.99, 'Inbound shipping and placement': -60.0,
                          'Returns processing': -6.91, 'Removals and disposals': -1.07,
                          'Ads billed by Amazon': -250.0, 'Reimbursements and adjustments': 40.0}, costs)
        self.assertEqual({'NewKindOfEventList': 1}, skipped)

    def test_events_follow_next_token_and_a_failed_page_is_named(self):
        class Client:
            def __init__(self, fail_second=False):
                self.calls, self.fail_second = [], fail_second

            def call(self, method, path, op, params=None, body=None):
                self.calls.append((op, dict(params)))
                if len(self.calls) == 1:
                    return {'payload': {'NextToken': 't1', 'FinancialEvents': {F.SHIPMENTS: [{'AmazonOrderId': 'O1'}]}}}
                if self.fail_second:
                    raise S.SpApiError(op, 503, 'QuotaExceeded', 'slow down')
                return {'payload': {'FinancialEvents': {F.SHIPMENTS: [{'AmazonOrderId': 'O2'}], 'RefundEventList': []}}}
        c = Client()
        evs, problems = F.events(c, at('2026-12-01T08:00:00Z'), at('2026-12-03T08:00:00Z'))
        self.assertEqual(([], ['O1', 'O2']), (problems, [e['AmazonOrderId'] for e in evs[F.SHIPMENTS]]))
        self.assertEqual(('listFinancialEvents', '2026-12-01T08:00:00Z', {'NextToken': 't1'}),
                         (c.calls[0][0], c.calls[0][1]['PostedAfter'], c.calls[1][1]))
        evs, problems = F.events(Client(fail_second=True), at('2026-12-01T08:00:00Z'), at('2026-12-03T08:00:00Z'))
        self.assertEqual(1, len(evs[F.SHIPMENTS]))
        self.assertTrue(problems and problems[0].startswith('finance events:'))


def report_row(order, sku, qty, price, when, status='Shipped', promo='', channel='Amazon.com'):
    return {'amazon-order-id': order, 'purchase-date': when, 'order-status': status, 'item-status': '',
            'sales-channel': channel, 'sku': sku, 'asin': ASIN.get(sku, ''), 'quantity': str(qty),
            'item-price': '' if price is None else str(price), 'item-promotion-discount': promo,
            'ship-city': 'Testville', 'ship-postal-code': '00000'}


def lines():
    return PF.order_lines([
        report_row('O1', A_M, 2, 69.98, '2026-12-01T18:00:00+00:00'),
        report_row('O2', A_L, 1, 34.99, '2026-12-03T06:30:00+00:00', promo='-5.00'),   # 10:30pm Dec 2 Pacific
        report_row('O3', B_L, 1, None, '2026-12-02T20:00:00+00:00', status='Pending'),  # no price yet
        report_row('O4', B_L, 3, 60.0, '2026-12-01T19:00:00+00:00'),
        report_row('O5', A_M, 1, 34.99, '2026-12-02T19:00:00+00:00', status='Cancelled'),
        report_row('O6', A_M, 1, 34.99, '2026-12-02T19:00:00+00:00', channel='Non-Amazon')])


class ProfitMathTests(unittest.TestCase):

    def test_order_lines_keep_what_the_email_needs_on_the_pacific_day(self):
        got = lines()
        self.assertEqual(['O1', 'O2', 'O3', 'O4'], [ln['order'] for ln in got])     # cancelled, other channel out
        self.assertEqual([date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 2), date(2026, 12, 1)],
                         [ln['day'] for ln in got])
        self.assertEqual((False, 0.0, 5.0, 'pending'), (got[2]['priced'], got[2]['sales'], got[1]['promo'],
                                                       got[2]['status']))
        self.assertNotIn('Testville', repr(got))

    def test_only_amazon_com_orders_in_dollars_count(self):
        rows = [report_row('O1', A_M, 1, 34.99, '2026-12-02T18:00:00+00:00'),
                report_row('O2', A_M, 1, 47.85, '2026-12-02T18:00:00+00:00', channel='Amazon.ca')]
        rows.append(dict(report_row('O3', A_M, 1, 600.0, '2026-12-02T18:00:00+00:00'), currency='MXN'))
        self.assertEqual(['O1'], [ln['order'] for ln in PF.order_lines(rows)])

    def test_a_pacific_day_is_its_own_utc_window_across_daylight_saving(self):
        self.assertEqual((at('2026-12-02T08:00:00Z'), at('2026-12-03T08:00:00Z')), PF.day_window(date(2026, 12, 2)))
        self.assertEqual((at('2026-11-01T07:00:00Z'), at('2026-11-02T08:00:00Z')), PF.day_window(date(2026, 11, 1)))

    def test_style_numbers_come_out_of_every_sku_format(self):
        self.assertEqual(['AMNAZZ901SLS', 'AMBEZZ902SLP', 'KHGBZZ903SLS', 'AMNAZZ901WH1'],
                         [PF.style_of(s) for s in ('AMNAZZ901SLS-S-FBA', 'AMBEZZ902SLP-16-34', 'KHGBZZ903SLS 15-15.5 34',
                                                   'AMNAZZ901WH1')])

    def test_a_listings_best_selling_styles_come_first(self):
        ls = PF.order_lines([report_row('O1', 'AMNAZZ801SLS-M-FBA', 1, 30.0, '2026-12-02T18:00:00+00:00'),
                             report_row('O2', 'AMNAZZ905SLS-M-FBA', 4, 120.0, '2026-12-02T18:00:00+00:00')])
        got = PF.build(ls, {}, lambda s, v, u: 0.0, PF.avg_prices(ls), {}, lambda s: 'B0ZZKID', lambda a: 'B0ZZPA',
                       lambda st: None)
        self.assertEqual(['AMNAZZ905SLS', 'AMNAZZ801SLS'], got['rows'][0]['styles'])

    def test_fees_are_estimated_from_the_listing_then_its_style_then_the_account(self):
        est = PF.fee_estimator({A_M: {'principal': 70.0, 'commission': -10.5, 'other': -10.8, 'qty': 2}})
        self.assertAlmostEqual(-10.5 / 70 * 35 - 5.4, est(A_L, 35.0, 1))          # its style's rates
        self.assertAlmostEqual(-10.5 / 70 * 20 - 5.4, est('AMUSZZ999RFB-M-FBA', 20.0, 1))   # the account's
        self.assertIsNone(PF.fee_estimator({})(A_M, 35.0, 1))

    def test_amazons_fee_preview_comes_first(self):
        est = PF.fee_estimator({A_M: {'principal': 70.0, 'commission': -10.5, 'other': -10.8, 'qty': 2}},
                               {A_L: {'price': 35.0, 'referral': 5.95, 'fulfillment': 5.51}})
        self.assertAlmostEqual(-(5.95 / 35.0 * 34.0 + 5.51 * 2), est(A_L, 34.0, 2))    # its rate on the real price
        self.assertEqual(('preview', 'listing', 'account'), (est.source(A_L), est.source(A_M),
                                                              est.source('AMUSZZ999RFB-M-FBA')))

    def build(self, ads=None):
        ls = lines()
        shipped = {('O1', A_M): {'qty': 2, 'fees': -21.3}, ('O4', B_L): {'qty': 2, 'fees': -15.0}}

        def estimate(sku, sales, units):
            return -(0.15 * sales + 5.0 * units)
        return PF.build(ls, shipped, estimate, PF.avg_prices(ls), {A_M: {'units': 1, 'amount': -30.0}},
                        ASIN.get, PARENT.get, {'AMNAZZ901SLS': 12.0}.get, ads=ads)

    def test_build_uses_real_fees_where_amazon_charged_and_estimates_the_rest(self):
        got = self.build()
        a, b = got['rows']
        self.assertEqual(('B0ZZPA', 'Nautica', ['AMNAZZ901SLS']), (a['asin'], a['brand'], a['styles']))
        # 2 x $34.99 shipped (fees $21.30 real) + 1 x $34.99 less a $5 promotion not charged yet (15% + $5)
        self.assertEqual((3, 104.97, 5.0, 31.55, 10.25, 30.0, 36.0, 2.42),
                         (a['units'], a['sales'], a['promo'], a['fees'], a['fees_est'], a['refunds'], a['cogs'],
                          a['profit']))
        # USPA: 3 units ordered, 2 charged ($15 real, the third estimated); 1 pending at the $20 average
        self.assertEqual(('U.S. Polo Assn.', 4, 80.0, 20.0, 31.0, 16.0, 0.0, 4, 49.0),
                         (b['brand'], b['units'], b['sales'], b['sales_est'], b['fees'], b['fees_est'], b['cogs'],
                          b['no_cost_units'], b['profit']))
        t = got['totals']
        self.assertEqual((7, 184.97, 51.42, None), (t['units'], t['sales'], t['profit'], t['ads']))

    def test_ad_spend_comes_off_each_listing_once_connected(self):
        got = self.build(ads={'B0ZZPA': 12.0})
        self.assertEqual((12.0, -9.58, 0.0, 12.0), (got['rows'][0]['ads'], got['rows'][0]['profit'],
                                                    got['rows'][1]['ads'], got['totals']['ads']))

    def test_the_email_is_one_day_one_parent_asin_a_row_and_shows_no_order_numbers(self):
        day = PF.build([ln for ln in lines() if ln['day'] == date(2026, 12, 2)], {}, lambda s, v, u: -(0.15 * v + 5 * u),
                       PF.avg_prices(lines()), {}, ASIN.get, PARENT.get, {'AMNAZZ901SLS': 12.0}.get)
        subject, html = PF.email(date(2026, 12, 2), day, {'Inbound shipping and placement': -40.0,
                                                          'Reimbursements and adjustments': 10.0}, ['A test note.'])
        self.assertEqual('Amazon profit Wed Dec 2: $55 sales, $20 profit', subject)
        for text in ('Amazon fees', 'Cost of goods', 'Reimbursements and adjustments (whole account)',
                     'Profit after account charges', 'Inbound shipping and placement billed (not in profit)',
                     'Ad spend</th>', 'not connected', 'A test note.',
                     'Ad spend by parent ASIN starts once Amazon approves', 'Wed Dec 2 by parent ASIN',
                     '>B0ZZPA</td>', 'U.S. Polo Assn.',
                     'units have no cost in the P&amp;L (marked *): AMUSZZ902RFB.'):
            self.assertIn(text, html)
        self.assertNotIn('Month to date', html)                     # the day before only
        table = html.split('by parent ASIN</b>')[1]
        self.assertNotIn('AMNAZZ901SLS', table)                     # one parent ASIN a row, no style list
        for order in ('O1', 'O2', 'O3', 'O4'):
            self.assertNotIn(f'>{order}<', html)
        self.assertEqual(['AMUSZZ902RFB'], day['totals']['no_cost_styles'])
        # a real parent ASIN (10 characters) links to its Amazon page
        day['rows'][0]['asin'] = 'B0ZZZZZZZ1'
        self.assertIn('href="https://www.amazon.com/dp/B0ZZZZZZZ1"', PF.email(date(2026, 12, 2), day)[1])


class SyncTests(unittest.TestCase):

    class Client:
        def __init__(self, statuses):
            self.statuses, self.asked = list(statuses), []

        def create_report(self, report_type, start, end):
            self.asked.append((report_type, start, end))
            return 'r1'

        def get_report(self, report_id):
            return {'processingStatus': self.statuses.pop(0), 'reportDocumentId': 'd1'}

        def get_report_document(self, doc_id):
            return {'url': 'x'}

        def download_document(self, doc):
            return ('amazon-order-id\tpurchase-date\torder-status\tsales-channel\tsku\tasin\titem-status\tquantity\t'
                    'item-price\titem-promotion-discount\tship-city\n'
                    'O1\t2026-12-02T18:00:00+00:00\tShipped\tAmazon.com\tAMZZSU901SLS-M-FBA\tB0ZZ1\tShipped\t1\t'
                    '29.99\t\tTestville\n').encode()

        def _clock(self):
            return 0.0

        def _sleep(self, s):
            pass

    def test_the_fee_preview_report_gives_each_skus_price_and_fees(self):
        rows = [{'sku': 'AMZZSU901SLS-M-FBA', 'your-price': '34.99', 'sales-price': '', 'estimated-referral-fee-per-unit':
                 '5.95', 'expected-fulfillment-fee-per-unit': '5.51'}, {'sku': ''}]
        self.assertEqual({'AMZZSU901SLS-M-FBA': {'price': 34.99, 'referral': 5.95, 'fulfillment': 5.51}},
                         Y.fee_preview_rows(rows))

    def test_order_lines_for_a_window_come_back_without_buyer_data(self):
        c = self.Client(['IN_PROGRESS', 'DONE'])
        got, problems = Y.order_lines(c, at('2026-12-01T08:00:00Z'), at('2026-12-03T08:00:00Z'))
        self.assertEqual(([], 1, 'O1', 29.99), (problems, len(got), got[0]['order'], got[0]['sales']))
        self.assertNotIn('Testville', repr(got))
        self.assertEqual(([], []), Y.order_lines(self.Client(['CANCELLED']), at('2026-12-01T08:00:00Z'),
                                                 at('2026-12-03T08:00:00Z')))
        self.assertEqual(['orders report: Amazon could not build it'],
                         Y.order_lines(self.Client(['FATAL']), at('2026-12-01T08:00:00Z'), at('2026-12-03T08:00:00Z'))[1])


NOW = datetime(2026, 12, 3, 17, 0, tzinfo=timezone.utc)          # noon New York, Dec 3; "yesterday" is Dec 2


class ProfitAgentTests(unittest.TestCase):
    """The agent sends yesterday's profit email to profit_to only, and never until it is complete."""

    def setUp(self):
        self.store, self.sent, self.windows, self.asked = {}, [], [], []
        self.cost_problem = ''
        self.store['snapshot'] = {'listings': [[sku, asin, 'Active', 'AMAZON_NA', 'Test shirt']
                                               for sku, asin in ASIN.items()]}
        self.agent = A.Agent({
            'client': lambda: object(), 'store_get': self.store.get, 'store_put': self.store.__setitem__,
            'send_email': self._send, 'stock_rows': lambda: [], 'prepack_resolver': lambda: (lambda b: {}),
            'meta_for': lambda b: {}, 'catalog': lambda client, asins: {a: {'parent': PARENT.get(a, '')} for a in asins},
            'order_lines': self._orders, 'finance_events': self._events,
            'unit_costs': lambda bases: ({'AMNAZZ901SLS': 12.0, 'AMUSZZ902RFB': 8.0}, self.cost_problem),
            'ads_for': lambda day, parent_of: ({'B0ZZPA': 3.0, 'B0ZZPB': 1.5}, ''),
            'fee_preview': self._preview})
        self.agent.update_settings({'david': OWNER, 'approvers': [OWNER], 'watchers': [HELPER],
                                    'profit_to': f'{OWNER}, {PARTNER}', 'profit_daily': 'true'})

    def _send(self, to, subject, html, attachments, cc=None, reply_to=None):
        self.sent.append({'to': to, 'subject': subject, 'html': html, 'cc': cc})
        return True, 'ok'

    def _preview(self, client):
        self.previews = getattr(self, 'previews', 0) + 1
        if getattr(self, 'preview_down', False):
            return {}, ['fee preview: Amazon could not build it']
        return {A_L: {'price': 34.99, 'referral': 5.95, 'fulfillment': 5.51},
                B_L: {'price': 19.99, 'referral': 2.0, 'fulfillment': 4.4}}, []

    def _orders(self, client, start, end, tz):
        self.asked.append((start, end))
        return lines(), []

    def _events(self, client, after, before):
        self.windows.append((after, before))
        if after == at('2026-12-02T08:00:00Z'):                     # the day itself
            return {F.SHIPMENTS: [shipment('O1', A_M, 2, 69.98, 10.5, 10.8, posted='2026-12-02T10:00:00Z')],
                    'RefundEventList': [refund('O1', A_M, 1, 34.99, 5.25, 1.05, '2026-12-02T12:00:00Z')],
                    'ServiceFeeEventList': [{'FeeList': [fee('FBAInboundTransportationFee', -50.0)]}]}, []
        if before == at('2026-12-02T08:00:00Z'):                    # the 30 days before, for fee rates
            return {F.SHIPMENTS: [shipment('OLD', A_M, 1, 34.99, 5.25, 5.4, posted='2026-11-20T10:00:00Z')]}, []
        return {}, []

    def test_it_goes_to_the_profit_list_only_for_the_day_before_only(self):
        out = self.agent.profit_report(now=NOW)
        self.assertEqual(('sent', '2026-12-02', []), (out['status'], out['day'], out['held_for']))
        (mail,) = self.sent
        self.assertEqual(([OWNER, PARTNER], None), (mail['to'], mail['cc']))        # the watchers never see profit
        self.assertTrue(mail['subject'].startswith('Amazon profit Wed Dec 2: '))
        self.assertNotIn('>O1<', mail['html'])
        self.assertNotIn('Month to date', mail['html'])
        # only Dec 2's orders are reported (O2 and O3); the 6 days before it only price pending orders
        self.assertEqual((2, 4.5), (out['yesterday']['units'], out['yesterday']['ads']))
        self.assertEqual([(at('2026-11-26T08:00:00Z'), at('2026-12-03T08:00:00Z'))], self.asked)
        # the 30 days before the day, the day itself, and after it
        self.assertEqual([(at('2026-11-03T08:00:00Z'), at('2026-12-02T08:00:00Z')),
                          (at('2026-12-02T08:00:00Z'), at('2026-12-03T08:00:00Z')),
                          (at('2026-12-03T08:00:00Z'), NOW - timedelta(minutes=3))], self.windows)
        self.assertEqual({'Inbound shipping and placement': -50.0}, out['account'])
        self.assertEqual('already_sent', self.agent.profit_report(now=NOW + timedelta(hours=1))['status'])
        self.assertFalse(self.agent.profit_due(NOW + timedelta(hours=3)))
        kept = self.agent.profit_last()
        self.assertEqual((mail['subject'], True), (kept['subject'], 'html' in kept and 'rows' in kept))
        self.assertNotIn("'O1'", repr(kept))                                         # no order numbers kept
        # the log (on the status page, which every approver can read) carries no dollar figures
        self.assertFalse([e for e in self.store['state']['log'] if '$' in e['detail']])

    def test_it_is_held_until_ad_spend_is_connected(self):
        self.agent.d.pop('ads_for')
        out = self.agent.profit_report(now=NOW)
        self.assertEqual(('held', []), (out['status'], self.sent))
        self.assertIn('ad spend is not connected yet (the Amazon Ads API)', out['held_for'])
        self.assertIn('not connected', self.agent.profit_last()['html'])
        self.assertEqual('sent', self.agent.profit_report(now=NOW + timedelta(hours=2), force=True)['status'])

    def test_a_unit_with_no_cost_holds_it_and_names_the_style(self):
        self.agent.d['unit_costs'] = lambda bases: ({'AMNAZZ901SLS': 12.0}, '')
        out = self.agent.profit_report(now=NOW)
        self.assertEqual('held', out['status'])
        self.assertIn('1 units have no cost in the P&L (AMUSZZ902RFB)', out['held_for'])

    def test_amazons_fee_preview_is_kept_a_day_and_an_old_one_covers_a_bad_day(self):
        out = self.agent.profit_report(now=NOW, dry_run=True)
        # O2 ($34.99 at Amazon's preview: $5.95 + $5.51) and O3 (pending, $20 at its 10% rate + $4.40)
        self.assertEqual((17.86, {'preview': 2}), (out['yesterday']['fees'], out['yesterday']['est_from']))
        self.agent.profit_report(now=NOW + timedelta(hours=5), dry_run=True)
        self.assertEqual(1, self.previews)                                           # kept, not asked again
        self.preview_down = True
        out = self.agent.profit_report(now=NOW + timedelta(days=2), dry_run=True)   # Amazon down: the kept one
        self.assertEqual(([], 2), (out['problems'], self.previews))
        out = self.agent.profit_report(now=NOW + timedelta(days=9), dry_run=True, day=date(2026, 12, 2))
        self.assertIn('fee preview: Amazon could not build it', out['problems'])     # too old: held
        self.assertIn('units_by_status', self.agent.profit_last()['diag'])

    def test_a_dry_run_sends_nothing_and_is_kept_for_a_look(self):
        out = self.agent.profit_report(now=NOW, dry_run=True)
        self.assertEqual(('dry_run', []), (out['status'], self.sent))
        self.assertEqual(out['subject'], self.agent.profit_last()['subject'])
        self.assertTrue(self.agent.profit_due(NOW))                                  # the real one still goes

    def test_part_of_the_data_is_never_sent_and_the_third_try_sends_one_note(self):
        self.cost_problem = 'the P&L costs are still loading'
        self.assertEqual('held', self.agent.profit_report(now=NOW)['status'])
        self.assertFalse(self.agent.profit_due(NOW + timedelta(hours=1)))
        self.assertTrue(self.agent.profit_due(NOW + timedelta(hours=2)))
        self.agent.profit_report(now=NOW + timedelta(hours=2))
        self.agent.profit_report(now=NOW + timedelta(hours=4))
        self.assertEqual([([OWNER], 'Amazon profit 2026-12-02: not sent yet')],
                         [(m['to'], m['subject']) for m in self.sent])
        self.cost_problem = ''
        self.assertEqual('sent', self.agent.profit_report(now=NOW + timedelta(hours=6))['status'])

    def test_it_is_off_until_switched_on_and_runs_from_11am_new_york(self):
        self.agent.update_settings({'profit_daily': False})
        self.assertFalse(self.agent.profit_due(NOW))
        self.agent.update_settings({'profit_daily': True})
        self.assertFalse(self.agent.profit_due(datetime(2026, 12, 3, 15, 30, tzinfo=timezone.utc)))  # 10:30am NY
        self.assertTrue(self.agent.profit_due(NOW))
        self.assertFalse(self.agent.profit_due(datetime(2026, 12, 4, 1, 30, tzinfo=timezone.utc)))   # 8:30pm NY
        self.agent.update_settings({'profit_to': []})
        self.assertFalse(self.agent.profit_due(NOW))

    def test_a_day_not_over_yet_is_refused(self):
        self.assertEqual('error', self.agent.profit_report(day=date(2026, 12, 3), now=NOW)['status'])


if __name__ == '__main__':
    unittest.main()

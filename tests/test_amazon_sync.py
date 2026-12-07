"""amazon_sync.py: the agent's read-only pull from Amazon (All Listings, FBA inventory, 30-day
orders) and the planner rows built from it. Fake client, synthetic SKUs only."""
import os
import sys
import unittest
from datetime import datetime, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_spapi as S  # noqa: E402
import amazon_sync as Y  # noqa: E402

LISTINGS = ('item-name\tlisting-id\tseller-sku\tprice\tquantity\tasin1\tfulfillment-channel\tstatus\n'
            'Test Shirt M\t1\tAMZZSU901SLS-M-FBA\t30\t\tB0ZZ000001\tAMAZON_NA\tActive\n'
            'Test Shirt L\t2\tAMZZSU901SLS - L\t30\t\tB0ZZ000002\tAMAZON_NA\tActive\n'
            'Test Shirt M FBM\t3\tAMZZSU901SLS-M-FBM\t30\t5\tB0ZZ000003\tDEFAULT\tActive\n'
            'Old Shirt\t4\tAMZZSU902SLS-M\t30\t\tB0ZZ000004\tAMAZON_NA\tInactive\n').encode('utf-8')
ORDERS = ('amazon-order-id\torder-status\tsales-channel\tsku\titem-status\tquantity\tship-city\tship-postal-code\n'
          '111-1\tShipped\tAmazon.com\tAMZZSU901SLS-M-FBA\tShipped\t2\tTestville\t07001\n'
          '111-2\tPending\tAmazon.com\tAMZZSU901SLS-M-FBA\tUnshipped\t1\tTestville\t07001\n'
          '111-3\tCancelled\tAmazon.com\tAMZZSU901SLS-M-FBA\tCancelled\t5\tTestville\t07001\n'
          '111-4\tShipped\tAmazon.com\tAMZZSU901SLS-M-FBM\tShipped\t3\tTestville\t07001\n'
          '111-5\tShipped\tNon-Amazon\tAMZZSU901SLS - L\tShipped\t9\tTestville\t07001\n').encode('utf-8')
SUMMARIES = [
    {'sellerSku': 'AMZZSU901SLS-M-FBA', 'inventoryDetails': {
        'fulfillableQuantity': 40, 'inboundWorkingQuantity': 36, 'inboundShippedQuantity': 0,
        'inboundReceivingQuantity': 12, 'reservedQuantity': {'totalReservedQuantity': 3},
        'unfulfillableQuantity': {'totalUnfulfillableQuantity': 1}}},
    {'sellerSku': 'AMZZSU903SLS-XL', 'inventoryDetails': {'fulfillableQuantity': 7}},
]


class FakeClient:
    def __init__(self, fail=()):
        self.fail = set(fail)
        self.calls = 4
        self.order_range = None

    def run_report(self, report_type, start=None, end=None, options=None):
        if report_type in self.fail:
            raise S.SpApiError('createReport', 403, 'Unauthorized', 'Access to requested resource is denied.')
        if report_type == S.REPORT_ALL_LISTINGS:
            return LISTINGS
        if report_type == S.REPORT_ORDERS_BY_DATE:
            self.order_range = (start, end)
            return ORDERS
        raise AssertionError(report_type)

    def inventory_summaries(self):
        if 'fba' in self.fail:
            raise S.SpApiError('getInventorySummaries', 429, 'QuotaExceeded', 'slow down')
        return SUMMARIES


NOW = datetime(2026, 11, 23, 13, 0, tzinfo=timezone.utc)


class PullTests(unittest.TestCase):

    def test_snapshot_keeps_counts_not_orders(self):
        client = FakeClient()
        snap = Y.pull(client, now=NOW)
        self.assertEqual([], snap['problems'])
        self.assertEqual({'AMZZSU901SLS-M-FBA': 3, 'AMZZSU901SLS-M-FBM': 3}, snap['sold'])
        self.assertEqual([40, 48, 3, 1, 0], snap['fba']['AMZZSU901SLS-M-FBA'])
        self.assertEqual('AMZZSU901SLS - L', snap['listings'][1][0])        # kept exactly as listed
        self.assertEqual(datetime(2026, 10, 24, 13, 0, tzinfo=timezone.utc), client.order_range[0])
        flat = repr(snap)
        for private in ('111-1', 'Testville', '07001'):
            self.assertNotIn(private, flat)                                  # no order-level data stored

    def test_one_failed_report_is_named_not_fatal(self):
        snap = Y.pull(FakeClient(fail={S.REPORT_ORDERS_BY_DATE, 'fba'}), now=NOW)
        self.assertEqual(2, len(snap['problems']))
        self.assertTrue(any('orders report' in p for p in snap['problems']))
        self.assertEqual(4, len(snap['listings']))
        self.assertEqual({}, snap['sold'])


class ListingTests(unittest.TestCase):

    def test_planner_rows(self):
        rows = {r.sku: r for r in Y.listings_from(Y.pull(FakeClient(), now=NOW))}
        m = rows['AMZZSU901SLS-M-FBA']
        self.assertEqual((40, 48, 3, True), (m.available, m.inbound, m.sold30, m.active))
        self.assertFalse(rows['AMZZSU902SLS-M'].active)                     # inactive listing
        self.assertFalse(rows['AMZZSU903SLS-XL'].active)                    # FBA stock but no listing row
        self.assertEqual(7, rows['AMZZSU903SLS-XL'].available)
        self.assertEqual(0, rows['AMZZSU901SLS - L'].sold30)                # the multi-channel order is not counted


class ProcessingTests(unittest.TestCase):
    """Dec 7 2026: a size showed 0 available and 0 inbound while Amazon held hundreds of it in FC
    processing (plus a few moving between warehouses), so the agent asked for more cartons. Those
    units count as at Amazon; units reserved for customer orders are sold and do not."""

    SUMMARY = {'sellerSku': 'AMZZSU901SLS-MT-FBA', 'inventoryDetails': {
        'fulfillableQuantity': 0, 'inboundWorkingQuantity': 0,
        'reservedQuantity': {'totalReservedQuantity': 486, 'pendingCustomerOrderQuantity': 4,
                             'pendingTransshipmentQuantity': 2, 'fcProcessingQuantity': 480},
        'researchingQuantity': {'totalResearchingQuantity': 1},
        'unfulfillableQuantity': {'totalUnfulfillableQuantity': 2}}}

    def test_processing_and_transfers_are_kept_customer_orders_are_not(self):
        self.assertEqual([0, 0, 486, 2, 482], Y._fba_rows([self.SUMMARY])['AMZZSU901SLS-MT-FBA'])

    def test_the_planner_row_carries_them(self):
        snap = {'listings': [['AMZZSU901SLS-MT-FBA', 'B0ZZ000009', 'Inactive', 'AMAZON_NA', 'Test shirt']],
                'fba': Y._fba_rows([self.SUMMARY]), 'sold': {'AMZZSU901SLS-MT-FBA': 50}}
        (row,) = Y.listings_from(snap)
        self.assertEqual((0, 0, 482, 50), (row.available, row.inbound, row.processing, row.sold30))

    def test_a_snapshot_taken_before_reads_as_nothing_in_processing(self):
        snap = {'listings': [['AMZZSU901SLS-M-FBA', 'B0ZZ000001', 'Active', 'AMAZON_NA', 'Test shirt']],
                'fba': {'AMZZSU901SLS-M-FBA': [40, 48, 3, 1]}, 'sold': {}}
        (row,) = Y.listings_from(snap)
        self.assertEqual((40, 48, 0), (row.available, row.inbound, row.processing))
        self.assertEqual(0, Y.processing_of(None))


if __name__ == '__main__':
    unittest.main()


class MonthOrderSumsTests(unittest.TestCase):
    """One month's orders summed per SKU with dollars, for the monthly report (Dec 2 2026)."""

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
            return ('amazon-order-id\torder-status\tsales-channel\tsku\titem-status\tquantity\titem-price\t'
                    'item-promotion-discount\tship-city\n'
                    '111-1\tShipped\tAmazon.com\tAMZZSU901SLS-M-FBA\tShipped\t2\t59.98\t-5.00\tTestville\n'
                    '111-2\tCancelled\tAmazon.com\tAMZZSU901SLS-M-FBA\tCancelled\t1\t29.99\t\tTestville\n').encode()

        def _clock(self):
            return 0.0

        def _sleep(self, s):
            pass

    def test_a_month_comes_back_summed_per_sku_with_no_order_data(self):
        client = self.Client(['IN_PROGRESS', 'DONE'])
        sums, problems = Y.month_order_sums(client, '2026-11', now=NOW)
        self.assertEqual(([], {'AMZZSU901SLS-M-FBA': {'units': 2, 'sales': 59.98, 'promo': 5.0, 'asin': ''}}),
                         (problems, sums))
        self.assertEqual(datetime(2026, 11, 1, tzinfo=timezone.utc), client.asked[0][1])
        self.assertNotIn('Testville', repr(sums))

    def test_a_month_not_started_is_not_asked(self):
        self.assertEqual({}, Y.month_order_sums(self.Client(['DONE']), '2027-01', now=NOW)[0])

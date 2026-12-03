"""amazon_reports.py: the monthly Amazon report (David's MRP tab), built from Amazon's own data.
Synthetic styles and listings only."""
import io
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_reports as R  # noqa: E402


def line(sku, qty, price, status='Shipped', channel='Amazon.com', promo=''):
    return {'sku': sku, 'quantity': str(qty), 'item-price': str(price), 'order-status': status, 'item-status': '',
            'sales-channel': channel, 'item-promotion-discount': promo}


ASIN = {'AMNAZZ901SLS-M-FBA': 'B0ZZCHILD1', 'AMNAZZ901SLS-L-FBA': 'B0ZZCHILD2', 'AMUSZZ902RFB-L-FBA': 'B0ZZCHILD3',
        'AMDKZZ903SLS-M': 'B0ZZSOLO'}
PARENT = {'B0ZZCHILD1': 'B0ZZPARENTA', 'B0ZZCHILD2': 'B0ZZPARENTA', 'B0ZZCHILD3': 'B0ZZPARENTB'}


class MonthlyReportTests(unittest.TestCase):

    def sums(self):
        return R.order_sums([line('AMNAZZ901SLS-M-FBA', 2, 69.98), line('AMNAZZ901SLS-L-FBA', 1, 34.99, promo='-5.00'),
                             line('AMNAZZ901SLS-L-FBA', 1, 34.99, status='Cancelled'),       # cancelled: out
                             line('AMUSZZ902RFB-L-FBA', 3, 59.97),
                             line('AMUSZZ902RFB-L-FBA', 1, 19.99, channel='Non-Amazon'),     # another channel: out
                             line('AMUSZZ902RFB-L-FBA', 1, 27.99, channel='Amazon.ca'),      # Canada: out (US only)
                             line('AMDKZZ903SLS-M', 1, 29.99)])

    def test_sales_and_units_by_parent_in_davids_brand_order(self):
        rows = R.by_parent(self.sums(), PARENT.get, ASIN.get)
        self.assertEqual(['B0ZZPARENTA', 'B0ZZSOLO', 'B0ZZPARENTB'], [r['asin'] for r in rows])  # Nautica, DKNY, USPA
        a = rows[0]
        self.assertEqual(('Nautica', 3, 104.97, 34.99, 5.0, None), (a['brand'], a['units'], a['sales'], a['price'],
                                                                   a['promo'], a['expenses']))
        self.assertEqual('U.S. Polo Assn.', rows[2]['brand'])

    def test_the_tab_has_his_columns_formulas_and_totals(self):
        import openpyxl
        rows = R.by_parent(self.sums(), PARENT.get, ASIN.get, expenses={'B0ZZPARENTA': 50.4})
        ws = openpyxl.load_workbook(io.BytesIO(R.month_tab(rows, '2026-11'))).active
        self.assertEqual('Amazon Report November', ws.title)
        self.assertEqual(list(R.COLUMNS), [c.value for c in ws[1]])
        self.assertEqual(('Amazon 3P', 'Nautica', 34.99, 105, 3, 50), tuple(ws.cell(2, c).value for c in range(5, 11)))
        self.assertEqual(('=J2+(0.02*H2)-(I2*5.5)', '=H2-K2', '=L2/I2'), tuple(ws.cell(2, c).value for c in (11, 12, 13)))
        self.assertEqual(0, ws.cell(3, 10).value)               # connected, nothing found: zero
        self.assertEqual(('Total: ', '=SUM(H2:H4)', '=SUM(L2:L4)'), (ws['E6'].value, ws['H6'].value, ws['L6'].value))
        # before the finance and ads data are connected: expenses and their formulas are left for David
        bare = openpyxl.load_workbook(io.BytesIO(R.month_tab(R.by_parent(self.sums(), PARENT.get, ASIN.get),
                                                             '2026-11'))).active
        self.assertEqual((None, None, None, None), tuple(bare.cell(2, c).value for c in (10, 11, 12, 13)))

    def test_compare_puts_each_parent_next_to_mrp(self):
        rows = R.by_parent(self.sums(), PARENT.get, ASIN.get)
        out = R.compare(rows, [{'asin': 'B0ZZPARENTA', 'brand': 'Nautica', 'sales': 105, 'units': 3},
                               {'asin': 'B0ZZGONE', 'brand': 'Chaps', 'sales': 20, 'units': 1}])
        self.assertEqual({'B0ZZPARENTA': (104.97, 105), 'B0ZZGONE': (0.0, 20)},
                         {x['asin']: (x['sales'], x['mrp_sales']) for x in out if x['asin'] in ('B0ZZPARENTA', 'B0ZZGONE')})


if __name__ == '__main__':
    unittest.main()

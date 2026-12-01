"""amazon_production.py: the weekly MORE / LESS production check. Synthetic AMZZ styles only."""
import io
import os
import sys
import unittest
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_production as AP  # noqa: E402

TODAY = date(2026, 12, 1)
SLIM = {'S': 4, 'M': 8, 'MT': 4, 'L': 4, 'LT': 8, 'XL': 8}
SIZES = list(SLIM)


def listings(base, sold30=30, sellable=10, months=None, parent='B0ZZPARENT1', sizes=SIZES):
    return [{'sku': f'{base}-{s}-FBA', 'asin': f'B0ZZ{s}', 'parent': parent, 'sellable': sellable, 'inbound': 0,
             'sold30': sold30, 'months': dict(months or {})} for s in sizes]


def steady(units):
    """Jan to Nov 2026 at `units` a month (no December 2025)."""
    return {f'2026-{m:02d}': units for m in range(1, 12)}


def run(lst, wh=(), lots=(), ratio=None, overrides=None):
    return AP.plan(lst, list(wh), list(lots), lambda base: dict(ratio if ratio is not None else SLIM), TODAY,
                   overrides)


class MoreTests(unittest.TestCase):

    def test_a_short_prepack_style_gets_whole_cartons_in_its_prepack(self):
        out = run(listings('AMZZSU901SLS', months=steady(30)))
        (x,) = out['more']
        # 8 months x 180 a month (x 243/240) = 1,458 needed, 60 at Amazon: 1,398 short = 39 cartons
        self.assertEqual((1404, 39, 'prepacks (S4 M8 MT4 L4 LT8 XL8)'), (x['units'], x['cartons'], x['packed_as']))
        self.assertEqual({'S': 156, 'M': 312, 'MT': 156, 'L': 156, 'LT': 312, 'XL': 312}, x['produce'])
        self.assertEqual((0.3, 8.1), (x['months_now'], x['months_after']))

    def test_production_already_in_versa_docs_is_never_asked_for_again(self):
        wh = [{'sku': 'AMZZSU901SLS', 'on': 0, 'incoming': 1440, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]
        out = run(listings('AMZZSU901SLS', months=steady(30)), wh)
        self.assertEqual([], out['more'])
        self.assertEqual(['AMZZSU901SLS'], out['covered'])

    def test_held_units_are_not_supply_but_amazons_own_apo_is(self):
        held = [{'sku': 'AMZZSU901SLS', 'on': 720, 'incoming': 0, 'committed': 720, 'allocated': 0, 'amazon_apo': 0},
                {'sku': 'AMZZSU901SLS-V', 'on': 30, 'incoming': 0, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]
        self.assertEqual(1404, run(listings('AMZZSU901SLS', months=steady(30)), held)['more'][0]['units'])
        amazons = [{'sku': 'AMZZSU901SLS', 'on': 720, 'incoming': 0, 'committed': 0, 'allocated': 360,
                    'amazon_apo': 360}]
        x = run(listings('AMZZSU901SLS', months=steady(30)), amazons)['more'][0]
        self.assertEqual((780, 720, 20), (x['supply'], x['units'], x['cartons']))      # 678 short: the 720 minimum

    def test_the_main_nautica_listing_is_made_by_size(self):
        lst = [{'sku': 'AMZZSU902SLS-M-FBA', 'asin': 'B0ZZM', 'parent': 'B0DV8CLJ9F', 'sellable': 0, 'inbound': 0,
                'sold30': 100, 'months': {}},
               {'sku': 'AMZZSU902SLS-L-FBA', 'asin': 'B0ZZL', 'parent': 'B0DV8CLJ9F', 'sellable': 0, 'inbound': 0,
                'sold30': 50, 'months': {}}]
        (x,) = run(lst)['more']
        self.assertEqual(('by size', {'M': 828, 'L': 432}), (x['packed_as'], x['produce']))
        self.assertFalse(x['your_call'])                # sizes really short: never "your call"
        self.assertEqual('short sizes: M 828, L 432', x['notes'][0])

    def test_a_style_sold_out_at_amazon_is_planned_on_last_q4(self):
        q4 = {'2025-10': 20, '2025-11': 20, '2025-12': 10}                  # 50 a size, 300 for the style
        (x,) = run(listings('AMZZSU903SLS', sold30=0, sellable=0, months=q4))['more']
        self.assertTrue(x['starved'])
        self.assertEqual((300, 792, 792, 22), (x['q4'], x['floor'], x['units'], x['cartons']))
        self.assertEqual((7.9, False), (x['months_after'], x['your_call']))      # at last Q4's 100 a month
        # sold out after a small Q4: the 720 minimum is about 17 months at that pace: his call
        small = {'2025-10': 7, '2025-11': 7, '2025-12': 7}                  # 126 for the style
        (y,) = run(listings('AMZZSU903SLS', sold30=0, sellable=0, months=small))['more']
        self.assertEqual((720, 17.1, True), (y['units'], y['months_after'], y['your_call']))

    def test_last_years_same_months_count_when_they_were_bigger(self):
        months = dict(steady(10), **{'2025-12': 100})                        # a size: 100 last December
        x = run(listings('AMZZSU904SLS', sold30=10, sellable=20, months=months))['more'][0]
        # December at last year's 600, then seven months at the 30-day 60, x 243/240
        self.assertEqual(round((600 + 7 * 60) * 243 / 240), x['target'])
        # under 12 at Amazon, a size's best month of the last 3 is its rate; last December's
        # holiday peak is not
        y = run(listings('AMZZSU904SLS', sold30=10, sellable=5, months=dict(months, **{'2026-10': 100})))['more'][0]
        self.assertEqual(600, y['demand30'])
        z = run(listings('AMZZSU904SLS', sold30=10, sellable=5, months=months))['more'][0]
        self.assertEqual(60, z['demand30'])

    def test_a_listing_that_never_sold_gets_no_production(self):
        out = run(listings('AMZZSU908SLS', sold30=0, sellable=0, months={}, parent='B0DV8CLJ9F'))
        self.assertEqual([], out['more'])               # the 180 floor is for sizes that sold, not dead listings

    def test_a_slow_seller_is_your_call_and_out_of_the_totals(self):
        out = run(listings('AMZZSU909SLS', sold30=1, sellable=0, months=steady(1)))
        (x,) = out['more']
        self.assertTrue(x['your_call'])                 # 720 for 6 a month = 120 months
        self.assertEqual((720, 120.0), (x['units'], x['months_after']))
        self.assertEqual((0, 0, 1, 720), tuple(out['totals'][k] for k in ('more_styles', 'more_units',
                                                                          'your_call_styles', 'your_call_units')))


class LessAndSkippedTests(unittest.TestCase):

    def test_too_much_coming_with_production_not_shipped_shows_what_could_come_off(self):
        wh = [{'sku': 'AMZZSU905SLS', 'on': 0, 'incoming': 2000, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]
        lot = {'style': 'AMZZSU905SLS', 'units': 2000, 'etd': date(2027, 2, 1), 'arrival': None, 'ref': 'ZZ26999',
               'factory': 'Test Factory'}
        out = run(listings('AMZZSU905SLS', sold30=5, months=steady(5)), wh, [lot])
        (x,) = out['less']
        # 2,060 on hand and coming against 360 a year: the lot keeps the 720 minimum, 1,260 could go
        self.assertEqual((1260, 35, 360, False), (x['cut'], x['cut_cartons'], x['months_12'], x['all_of_it']))
        self.assertEqual(['Test Factory'], x['factories'])
        shipped = dict(lot, etd=date(2026, 11, 1))                                         # on the water: no cut
        self.assertEqual([], run(listings('AMZZSU905SLS', sold30=5, months=steady(5)), wh, [shipped])['less'])
        # stock without the lot already covers 8 months: all of it could go
        covered = [dict(wh[0], on=300, incoming=720)]
        y = run(listings('AMZZSU905SLS', sold30=5, months=steady(5)), covered, [dict(lot, units=720)])['less'][0]
        self.assertEqual((720, True), (y['cut'], y['all_of_it']))

    def test_excluded_brands_styles_and_pants_are_never_planned(self):
        lst = (listings('AMBEZZ901SLS', months=steady(30)) + listings('AMCHZZ902SLS', months=steady(30))
               + listings('AMZZSU907WH1', months=steady(30)) + listings('AMZZPT903SRS', months=steady(30)))
        out = run(lst, overrides={'excluded_styles': ['AMZZSU907WH1']})      # the real list is in settings
        self.assertEqual([], out['more'])
        self.assertEqual({'AMBEZZ901SLS': 'Ben Sherman is never produced for Amazon',
                          'AMCHZZ902SLS': 'Chaps is never produced for Amazon',
                          'AMZZSU907WH1': 'kept out of Amazon production',
                          'AMZZPT903SRS': 'pants: sized by waist and inseam, not planned here'},
                         {x['base']: x['why'] for x in out['skipped']})

    def test_production_for_a_style_not_on_amazon_yet_is_left_alone(self):
        wh = [{'sku': 'AMZZSU906SLS', 'on': 0, 'incoming': 720, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]
        out = run([], wh)
        self.assertEqual(([], []), (out['more'], out['less']))
        self.assertEqual('production coming but no Amazon listing yet', out['no_sales_yet'][0]['why'])

    def test_the_workbook_has_the_summary_a_tab_per_parent_and_less(self):
        import openpyxl
        out = run(listings('AMZZSU901SLS', months=steady(30)))
        wb = openpyxl.load_workbook(io.BytesIO(AP.workbook(out, TODAY)))
        self.assertEqual(['Production Summary', 'B0ZZPARENT1', 'Less Production', 'Coming, not on Amazon'],
                         wb.sheetnames)
        self.assertEqual(('AMZZSU901SLS', 1404, 39), tuple(wb['Production Summary'].cell(5, c).value for c in (2, 6, 7)))


if __name__ == '__main__':
    unittest.main()

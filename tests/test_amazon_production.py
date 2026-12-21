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


def stock(base, on=0, incoming=0):
    return [{'sku': base, 'on': on, 'incoming': incoming, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]


def run(lst, wh=(), lots=(), ratio=None, overrides=None):
    return AP.plan(lst, list(wh), list(lots), lambda base: dict(ratio if ratio is not None else SLIM), TODAY,
                   overrides)


def tiny_jpeg():
    from PIL import Image
    buf = io.BytesIO()
    Image.new('RGB', (40, 50), (20, 40, 120)).save(buf, 'JPEG')
    return buf.getvalue()


class MoreTests(unittest.TestCase):

    def test_a_short_prepack_style_gets_whole_cartons_in_its_prepack(self):
        out = run(listings('AMZZSU901SLS', months=steady(30)))
        (x,) = out['more']
        # 8 months x 180 a month (x 243/240) = 1,458 needed, 60 at Amazon: 1,398 short = 39 cartons
        self.assertEqual((1404, 39, 'prepacks (S4 M8 MT4 L4 LT8 XL8)'), (x['units'], x['cartons'], x['packed_as']))
        self.assertEqual({'S': 156, 'M': 312, 'MT': 156, 'L': 156, 'LT': 312, 'XL': 312}, x['produce'])
        self.assertEqual((0.3, 8.1), (x['months_now'], x['months_after']))

    def test_production_already_in_versa_docs_is_never_asked_for_again(self):
        out = run(listings('AMZZSU901SLS', months=steady(30)), stock('AMZZSU901SLS', incoming=1440))
        self.assertEqual([], out['more'])
        self.assertEqual(['AMZZSU901SLS'], out['covered'])

    def test_held_units_are_not_supply_but_amazons_own_apo_is(self):
        held = [{'sku': 'AMZZSU901SLS', 'on': 720, 'incoming': 0, 'committed': 720, 'allocated': 0, 'amazon_apo': 0},
                {'sku': 'AMZZSU901SLS-V', 'on': 30, 'incoming': 0, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]
        self.assertEqual(1404, run(listings('AMZZSU901SLS', months=steady(30)), held)['more'][0]['units'])
        amazons = [{'sku': 'AMZZSU901SLS', 'on': 720, 'incoming': 0, 'committed': 0, 'allocated': 360,
                    'amazon_apo': 360}]
        x = run(listings('AMZZSU901SLS', months=steady(30)), amazons)['more'][0]
        # 780 is 4.3 months: the run is a whole 6-month cycle (1,094), more than 8 months needs (678)
        self.assertEqual((780, 1116, 31), (x['supply'], x['units'], x['cartons']))

    def test_the_main_nautica_listing_is_made_by_size(self):
        lst = [{'sku': 'AMZZSU902SLS-M-FBA', 'asin': 'B0ZZM', 'parent': 'B0DV8CLJ9F', 'sellable': 0, 'inbound': 0,
                'sold30': 100, 'months': steady(100)},
               {'sku': 'AMZZSU902SLS-L-FBA', 'asin': 'B0ZZL', 'parent': 'B0DV8CLJ9F', 'sellable': 0, 'inbound': 0,
                'sold30': 50, 'months': steady(50)}]
        (x,) = run(lst)['more']
        self.assertEqual(('by size', {'M': 828, 'L': 432}), (x['packed_as'], x['produce']))
        self.assertFalse(x['your_call'])                # sizes really short: never "your call"
        self.assertEqual('short sizes: M 828, L 432', x['notes'][0])

    def test_a_style_sold_out_at_amazon_is_planned_on_last_q4(self):
        q4 = {'2025-10': 20, '2025-11': 20, '2025-12': 10}                  # 50 a size, 300 for the style
        (x,) = run(listings('AMZZSU903SLS', sold30=0, sellable=0, months=q4))['more']
        # Dec 14 2026: out at Amazon, each size is made for what it sold in stock over 2 years. Dec 21
        # 2026: that is its average over the months it had stock (20, 20, 10: 16.7 a size, 100 for
        # the style), not the middle of its best 3 months (20 a size, 120), which made 972
        self.assertTrue(x['starved'] and not x['q4_drives'])
        self.assertEqual((300, 792, 100.0), (x['q4'], x['floor'], x['base_rate']))
        self.assertEqual((828, 23, 8.3, False), (x['units'], x['cartons'], x['months_after'], x['your_call']))
        (old,) = run(listings('AMZZSU903SLS', sold30=0, sellable=0, months=q4), overrides={'stock_average': False})['more']
        self.assertEqual((120.0, 972), (old['base_rate'], old['units']))
        # sold out after a small Q4: the 540 minimum is about 13 months at that pace: in, with a note
        small = {'2025-10': 7, '2025-11': 7, '2025-12': 7}                  # 126 for the style
        (y,) = run(listings('AMZZSU903SLS', sold30=0, sellable=0, months=small))['more']
        self.assertEqual((540, 12.9, False), (y['units'], y['months_after'], y['your_call']))
        self.assertEqual('slow seller: the 540 minimum is 12.9 months of sales', y['notes'][0])

    def test_a_print_that_launched_in_the_holidays_is_not_made_for_8_months_of_them(self):
        # David, Dec 21 2026: launched in October, sold through the holidays (30, 30, 60, 30 a size),
        # ran down to 15 a month and sold out. Its 7 months in stock average 27.9 a size, 167 for
        # the style; the middle of its best 3 months is 30 (180), and last Q4 was 240 a month.
        launch = {'2025-10': 30, '2025-11': 30, '2025-12': 60, '2026-01': 30, '2026-02': 15, '2026-03': 15,
                  '2026-04': 15}
        (x,) = run(listings('AMZZSU913SLS', sold30=0, sellable=0, months=launch))['more']
        self.assertEqual((167.1, 167, 7), (x['base_rate'], x['stock_avg'], x['stock_months']))
        self.assertEqual((1584, 44, 8.2), (x['units'], x['cartons'], x['months_after']))
        (old,) = run(listings('AMZZSU913SLS', sold30=0, sellable=0, months=launch),
                     overrides={'stock_average': False})['more']
        self.assertEqual((180.0, 1656, 240.0), (old['base_rate'], old['units'], old['rate']))
        # a small one: the 540 minimum, and its note counts the months at the average, not at last Q4
        small = {m: q // 5 for m, q in launch.items()}
        (y,) = run(listings('AMZZSU913SLS', sold30=0, sellable=0, months=small))['more']
        self.assertEqual((540, 33, 'slow seller: the 540 minimum is 14.0 months of sales'),
                         (y['units'], y['stock_avg'], y['notes'][0]))
        book = AP.workbook(run(listings('AMZZSU913SLS', sold30=0, sellable=0, months=small)), TODAY)
        import openpyxl
        text = ' '.join(str(c.value) for ws in openpyxl.load_workbook(io.BytesIO(book)).worksheets
                        for row in ws.iter_rows() for c in row if c.value)
        self.assertIn('sold out at Amazon: planned on the 33 a month it averaged over its 7 months in stock', text)

    def test_the_average_only_ever_brings_a_figure_down(self):
        # last year weaker than the year before, but over half of it: the pace is last year's best
        # months (24 a size); the 2-year average of its months in stock (32) does not raise it
        months = {'2025-03': 40, '2025-04': 40, '2025-05': 40, '2026-03': 24, '2026-04': 24, '2026-05': 24}
        new = run(listings('AMZZSU914SLS', sold30=0, sellable=0, months=months))['more'][0]
        old = run(listings('AMZZSU914SLS', sold30=0, sellable=0, months=months), overrides={'stock_average': False})['more'][0]
        self.assertEqual((144.0, old['units']), (new['base_rate'], new['units']))

    def test_units_another_customer_holds_are_named(self):
        # Dec 21 2026: three lots coming in showed as 0 because another customer's allocation held
        # them, and the sheet did not say so
        wh = [{'sku': 'AMZZSU901SLS', 'on': 360, 'incoming': 720, 'committed': 360, 'allocated': -720, 'amazon_apo': 0,
               'held_by': {'ZZ STORES': 720, 'ZZ MART': 360}}]
        (x,) = run(listings('AMZZSU901SLS', months=steady(30)), wh)['more']
        self.assertEqual((0, 0, 1404), (x['warehouse'], x['coming'], x['units']))       # none of it counts
        self.assertEqual('held for ZZ STORES, ZZ MART, not counted: 360 at the warehouse and 720 coming in',
                         x['notes'][-1])
        nameless = [dict(wh[0], held_by={})]
        (y,) = run(listings('AMZZSU901SLS', months=steady(30)), nameless)['more']
        self.assertEqual('held for other customers, not counted: 360 at the warehouse and 720 coming in', y['notes'][-1])
        free = run(listings('AMZZSU901SLS', months=steady(30)))['more'][0]
        self.assertFalse(any('held for' in n for n in free['notes']))
        self.assertEqual('', AP.holders_note(0, 0, {'ZZ STORES': 5}))
        self.assertEqual('held for A, B, C, D and others, not counted: 10 at the warehouse',
                         AP.holders_note(10, 0, {'B': 5, 'A': 9, 'C': 2, 'D': 1, 'E': 1}))

    def test_a_size_that_sold_out_is_made_for_its_two_years_in_stock(self):
        # David, Dec 14 2026: 0 sold lately because it sold out; the history over 2 years says 40 a
        # month a size in stock (Mar-May 2025), so that is its rate, not the empty last 3 months
        months = {'2025-03': 40, '2025-04': 45, '2025-05': 40, '2026-02': 3}
        x = run(listings('AMZZSU912SLS', sold30=0, sellable=0, months=months))['more'][0]
        self.assertEqual(240.0, x['base_rate'])                       # 40 a size x 6 sizes
        y = run(listings('AMZZSU912SLS', sold30=0, sellable=40, months=months))
        self.assertEqual([], [r for r in y['more'] if r['base'] == 'AMZZSU912SLS' and r['base_rate'] >= 240])

    def test_last_years_same_months_count_when_they_were_bigger(self):
        months = dict(steady(10), **{'2025-12': 100})                        # a size: 100 last December
        x = run(listings('AMZZSU904SLS', sold30=10, sellable=20, months=months))['more'][0]
        # December at last year's 600, then seven months at the 3-month 60, x 243/240
        self.assertEqual(round((600 + 7 * 60) * 243 / 240), x['target'])
        # under 12 at Amazon, a size's best month of the last 3 is its rate; last December's
        # holiday peak is not
        y = run(listings('AMZZSU904SLS', sold30=10, sellable=5, months=dict(months, **{'2026-10': 100})))['more'][0]
        self.assertEqual(600, y['base_rate'])
        z = run(listings('AMZZSU904SLS', sold30=10, sellable=5, months=months))['more'][0]
        self.assertEqual(60, z['base_rate'])

    def test_the_rate_is_the_last_3_months_average_not_a_holiday_30_days(self):
        months = dict(steady(10), **{'2026-11': 40})                         # November runs 4x
        x = run(listings('AMZZSU910SLS', sold30=40, sellable=20, months=months))['more'][0]
        self.assertEqual((120.0, 120), (x['base_rate'], x['avg3']))      # (10 + 10 + 40) / 3 = 20 a size
        self.assertEqual(240, x['sold30'])                              # the 30 days still show

    def test_a_listing_that_started_selling_lately_is_averaged_over_the_months_it_sold(self):
        x = run(listings('AMZZSU911SLS', sold30=30, sellable=20, months={'2026-10': 20, '2026-11': 30}))['more'][0]
        self.assertEqual(150.0, x['base_rate'])                         # (20 + 30) / 2 a size, not / 3
        self.assertIn('selling since Oct 2026: averaged over 2 months', x['notes'])

    def test_a_listing_that_never_sold_gets_no_production(self):
        out = run(listings('AMZZSU908SLS', sold30=0, sellable=0, months={}, parent='B0DV8CLJ9F'))
        self.assertEqual([], out['more'])               # the 180 floor is for sizes that sold, not dead listings

    def test_a_slow_seller_is_in_at_the_540_minimum_with_a_note(self):
        # David, Dec 3 2026: "adjust the slow sellers to 540 total and include them. you can set the min to 540"
        out = run(listings('AMZZSU909SLS', sold30=1, sellable=0, months=steady(1)))
        (x,) = out['more']
        self.assertEqual((540, 15, 90.0, False), (x['units'], x['cartons'], x['months_after'], x['your_call']))
        self.assertEqual('slow seller: the 540 minimum is 90.0 months of sales', x['notes'][0])
        self.assertEqual((1, 540, 0, 0), tuple(out['totals'][k] for k in ('more_styles', 'more_units',
                                                                          'your_call_styles', 'your_call_units')))


class CycleTests(unittest.TestCase):
    """David, Dec 2 2026: "i need enough inventory each production cycle to last 6-8 months ideally"."""

    def test_six_months_or_more_on_hand_and_coming_needs_no_run_yet(self):
        # 180 a month; 1,200 is 6.6 months: short of 8 months, but not yet under 6
        out = run(listings('AMZZSU912SLS', months=steady(30)), stock('AMZZSU912SLS', on=1140))
        self.assertEqual(([], ['AMZZSU912SLS']), (out['more'], out['covered']))

    def test_under_six_months_the_run_is_a_whole_cycle(self):
        # 720 on hand and coming is 4 months: 8 months needs 738 more, a cycle is 6 months (1,094)
        x = run(listings('AMZZSU913SLS', months=steady(30)), stock('AMZZSU913SLS', on=660))['more'][0]
        self.assertEqual((4.0, 1116, 6.2, 10.2), (x['months_now'], x['units'], x['run_months'], x['months_after']))

    def test_production_not_shipped_yet_is_part_of_the_cycle(self):
        lot = {'style': 'AMZZSU914SLS', 'units': 720, 'etd': date(2027, 3, 1), 'arrival': None, 'ref': 'ZZ26001',
               'factory': 'Test Factory'}
        x = run(listings('AMZZSU914SLS', months=steady(30)), stock('AMZZSU914SLS', incoming=720), [lot])['more'][0]
        # the cycle is 720 not shipped + the run: 6 months (1,094) would need only 374 more, so
        # 8 months decides it (1,458 - 780 = 678): 19 cartons, over the 540 minimum
        self.assertEqual((720, 684), (x['open_units'], x['units']))
        self.assertEqual(['Test Factory'], x['factories'])

    def test_less_keeps_a_whole_cycle_of_production_not_shipped(self):
        # 300 a month; 60 at Amazon, a 5,400 lot not shipped = 18 months: the lot keeps what 8 months
        # needs (2,370), more than 6 months (1,822) and the 720 minimum; the cut is whole cartons
        lot = {'style': 'AMZZSU915SLS', 'units': 5400, 'etd': date(2027, 3, 1), 'arrival': None, 'ref': 'ZZ26002',
               'factory': 'Test Factory'}
        x = run(listings('AMZZSU915SLS', sold30=50, months=steady(50)), stock('AMZZSU915SLS', incoming=5400),
                [lot])['less'][0]
        self.assertEqual((3024, 'what 8 months needs', 2376), (x['cut'], x['keep_why'], x['keeps']))
        # with a full warehouse beside it, a cycle (6 months) is what the lot keeps
        y = run(listings('AMZZSU915SLS', sold30=50, months=steady(50)), stock('AMZZSU915SLS', on=1300, incoming=5400),
                [lot])['less'][0]
        self.assertEqual('6 months of sales', y['keep_why'])

    def test_a_run_made_by_size_is_not_called_too_much_the_week_after(self):
        lst = [{'sku': f'AMZZSU916SLS-{s}-FBA', 'asin': f'B0ZZ{s}', 'parent': 'B0DV8CLJ9F',
                'sellable': 0 if s == 'M' else 400, 'inbound': 0, 'sold30': 60 if s == 'M' else 30,
                'months': steady(60 if s == 'M' else 30)} for s in SIZES]
        (x,) = run(lst)['more']                     # only M is out (the style has 11 months): M alone is made
        self.assertEqual({'M': 540}, x['produce'])                                       # the 540 minimum
        placed = {'style': 'AMZZSU916SLS-M', 'units': x['produce']['M'], 'etd': date(2027, 3, 1), 'arrival': None,
                  'ref': 'ZZ26003', 'factory': 'Test Factory'}
        wh = [{'sku': 'AMZZSU916SLS-M', 'on': 0, 'incoming': x['produce']['M'], 'committed': 0, 'allocated': 0,
               'amazon_apo': 0}]
        out = run(lst, wh, [placed])
        self.assertEqual(([], []), (out['more'], out['less']))


class LessAndSkippedTests(unittest.TestCase):

    def test_too_much_coming_with_production_not_shipped_shows_what_could_come_off(self):
        lot = {'style': 'AMZZSU905SLS', 'units': 2000, 'etd': date(2027, 2, 1), 'arrival': None, 'ref': 'ZZ26999',
               'factory': 'Test Factory'}
        out = run(listings('AMZZSU905SLS', sold30=5, months=steady(5)), stock('AMZZSU905SLS', incoming=2000), [lot])
        (x,) = out['less']
        # 2,060 on hand and coming against 360 a year: the lot keeps the 540 minimum, 1,440 could go
        self.assertEqual((1440, 40, 360, False), (x['cut'], x['cut_cartons'], x['months_12'], x['all_of_it']))
        self.assertEqual(['Test Factory'], x['factories'])
        shipped = dict(lot, etd=date(2026, 11, 1))                                         # on the water: no cut
        self.assertEqual([], run(listings('AMZZSU905SLS', sold30=5, months=steady(5)),
                                 stock('AMZZSU905SLS', incoming=2000), [shipped])['less'])
        # stock without the lot already covers 8 months: all of it could go
        y = run(listings('AMZZSU905SLS', sold30=5, months=steady(5)), stock('AMZZSU905SLS', on=300, incoming=720),
                [dict(lot, units=720)])['less'][0]
        self.assertEqual((720, True), (y['cut'], y['all_of_it']))

    def test_excluded_brands_styles_and_pants_are_never_planned(self):
        lst = (listings('AMBEZZ901SLS', months=steady(30)) + listings('AMCHZZ902SLS', months=steady(30))
               + listings('AMZZSU907WH1', months=steady(30)) + listings('AMZZAWP03SLS', months=steady(30)))
        out = run(lst, overrides={'excluded_styles': ['AMZZSU907WH1']})      # the real list is in settings
        self.assertEqual([], out['more'])
        self.assertEqual({'AMBEZZ901SLS': 'Ben Sherman is never produced for Amazon',
                          'AMCHZZ902SLS': 'Chaps is never produced for Amazon',
                          'AMZZSU907WH1': 'kept out of Amazon production',
                          'AMZZAWP03SLS': 'pants: sized by waist and inseam, not planned here'},
                         {x['base']: x['why'] for x in out['skipped']})

    def test_short_sleeve_and_pt_fabric_shirts_are_planned_like_any_shirt(self):
        # the platform's rule (Dec 2 2026 audit): SR is a regular-fit short-sleeve SHIRT and PT a shirt fabric
        out = run(listings('AMZZPT904SRS', months=steady(30)))
        self.assertEqual(['AMZZPT904SRS'], [x['base'] for x in out['more']])
        self.assertTrue(AP.is_pants('AMZZBA905SLS') and AP.is_pants('AMZZAWP06SLS'))
        self.assertEqual('M 15-15.5', AP.size_label('M', 'AMZZPT904SRS'))       # short sleeve: neck only

    def test_more_held_than_a_row_has_comes_off_the_styles_other_rows(self):
        wh = [{'sku': 'AMZZSU906SLS', 'on': 0, 'incoming': 0, 'committed': 1440, 'allocated': 0, 'amazon_apo': 0},
              {'sku': 'AMZZSU906SLS-1515.53233', 'on': 720, 'incoming': 0, 'committed': 0, 'allocated': 0, 'amazon_apo': 0},
              {'sku': 'AMZZSU906SLS-1616.53233', 'on': 720, 'incoming': 0, 'committed': 0, 'allocated': 0, 'amazon_apo': 0}]
        x = run(listings('AMZZSU906SLS', months=steady(30)), wh)['more'][0]
        self.assertEqual(60, x['supply'])                   # the 1,440 promised elsewhere is not supply

    def test_a_style_with_no_prepack_rule_still_counts_its_base_row_production(self):
        wh = stock('AMZZSU907SLS', incoming=1440)
        out = run(listings('AMZZSU907SLS', months=steady(30)), wh, ratio={})
        self.assertEqual(([], ['AMZZSU907SLS']), (out['more'], out['covered']))

    def test_the_minimum_on_top_of_production_not_shipped_stays_inside_a_year(self):
        # 102 a month, 240 at Amazon, an old 288 lot not shipped: the old 720 minimum made 12+ months (and
        # next week's LESS cut the old lot); the 540 minimum makes 10.5, so it is simply in (Dec 3 2026)
        lot = {'style': 'AMZZSU908SLS', 'units': 288, 'etd': date(2027, 3, 1), 'arrival': None, 'ref': 'ZZ26004',
               'factory': 'Test Factory'}
        x = run(listings('AMZZSU908SLS', sold30=17, sellable=40, months=steady(17)),
                stock('AMZZSU908SLS', incoming=288), [lot])['more'][0]
        self.assertEqual((540, False, 10.5), (x['units'], x['your_call'], x['months_after']))
        self.assertFalse(any('may suit better' in n or 'slow seller' in n for n in x['notes']))

    def test_a_style_sold_out_at_amazon_is_never_less_on_its_held_down_sales(self):
        q4 = {'2025-10': 167, '2025-11': 167, '2025-12': 167}             # about 1,000 a month last Q4
        lot = {'style': 'AMZZSU909SLS', 'units': 2016, 'etd': date(2027, 3, 1), 'arrival': None, 'ref': 'ZZ26005',
               'factory': 'Test Factory'}
        out = run(listings('AMZZSU909SLS', sold30=0, sellable=0, months=q4), stock('AMZZSU909SLS', incoming=2016), [lot])
        self.assertEqual([], out['less'])

    def test_brands_can_be_added_to_the_never_list_but_never_taken_off(self):
        s = AP.settings_of({'excluded_brands': ['ZZ']})
        self.assertEqual({'BE', 'GB', 'RB', 'CH', 'ZZ'}, set(s['excluded_brands']))

    def test_production_for_a_style_not_on_amazon_yet_is_left_alone(self):
        out = run([], stock('AMZZSU906SLS', incoming=720))
        self.assertEqual(([], []), (out['more'], out['less']))
        self.assertEqual('production coming but no Amazon listing yet', out['no_sales_yet'][0]['why'])


class SheetTests(unittest.TestCase):
    """David, Dec 2 2026: the summary by brand, a swatch for each style, its sizes lined up under it."""

    def test_sizes_read_in_letter_and_dress_shirt_sizing(self):
        self.assertEqual(['S 14-14.5 32/33', 'MT 15-15.5 34/35', 'XL 17-17.5 34/35'],
                         [AP.size_label(s, 'AMZZSU901SLS') for s in ('S', 'MT', 'XL')])          # slim
        self.assertEqual(['XL 17-17.5 32/33', 'XLT 17-17.5 34/35', 'XXL 18-18.5 34/35'],
                         [AP.size_label(s, 'AMZZCD901RFB') for s in ('XL', 'XLT', 'XXL')])       # regular
        self.assertEqual('M 15-15.5', AP.size_label('M', 'AMZZSU901SSS'))                         # short sleeve
        self.assertEqual('XL 17-17.5 32/33', AP.size_label('XL', 'AMZZSU901SLS', '17-17.5 / 32-33'))  # the rule wins
        self.assertEqual('S 14-14.5', AP.size_label('S', 'AMZZLC901SLS', '14-14.5 (S)'))
        self.assertEqual('2XL', AP.size_label('2XL', 'AMZZSU901SLS'))

    def test_one_tab_per_brand_with_a_swatch_and_the_sizes_under_each_style(self):
        # David, Dec 3 2026: "i just need a sheet, one tab per brand, and seperate tabs for the nautica listing
        # thats done by size... the agent should always follow that format"
        import openpyxl
        out = run(listings('AMZZSU901SLS', months=steady(30)) + listings('AMUSZZ902RFB', months=steady(30),
                                                                         parent='B0ZZPARENT2'))
        meta = {'AMZZSU901SLS': {'brand': 'Zeta Brand', 'color': 'White Solid'},
                'AMUSZZ902RFB': {'brand': '', 'color': 'Navy Solid'}}
        data = AP.workbook(out, TODAY, lambda b: meta.get(b, {}), photos={'AMZZSU901SLS': tiny_jpeg()})
        wb = openpyxl.load_workbook(io.BytesIO(data))
        # David's brand order first, the rest A to Z; no summary, less-production or coming-in tab
        self.assertEqual(['U.S. Polo Assn.', 'Zeta Brand'], wb.sheetnames)
        ws = wb['Zeta Brand']
        rows = {ws.cell(r, 2).value: r for r in range(5, ws.max_row + 1) if ws.cell(r, 6).value == 'All sizes'}
        top = rows['AMZZSU901SLS']
        self.assertEqual(('White Solid', 'B0ZZPARENT1', 1404, 39),
                         tuple(ws.cell(top, c).value for c in (3, 4, 8, 9)))
        self.assertEqual([('S 14-14.5 32/33', 'AMZZSU901SLS-S-FBA', 156), ('M 15-15.5 32/33', 'AMZZSU901SLS-M-FBA', 312)],
                         [tuple(ws.cell(top + i, c).value for c in (6, 7, 8)) for i in (1, 2)])
        self.assertEqual(1, len(ws._images))                       # the one style with a photo
        self.assertEqual(top - 1, ws._images[0].anchor._from.row)  # beside its own style
        self.assertIn(f'A{top}:A{top + len(SIZES)}', [str(m) for m in ws.merged_cells.ranges])
        self.assertEqual(('Zeta Brand total', 1404, 39),
                         tuple(ws.cell(top + len(SIZES) + 1, c).value for c in (2, 8, 9)))
        self.assertEqual(('LONG SLEEVE', 'no photo'), (wb['U.S. Polo Assn.'].cell(5, 1).value,      # its section,
                                                      wb['U.S. Polo Assn.'].cell(6, 1).value))     # then the style

    def test_each_tab_is_split_by_category_and_hand_adds_keep_their_size_run(self):
        # David, Dec 3 2026: dress pants for a new listing whose last lot went to another customer, in the
        # original order's size run; and on each tab "seperate ... short sleeve, long sleeve, dress pants"
        import openpyxl
        self.assertEqual(['Long sleeve', 'Short sleeve', 'Dress pants'],
                         [AP.category_of(b) for b in ('AMUSZZ902RFB', 'AMUSZZ903SSS', 'AMUSPPP96SRS')])
        run_ = {'30/28': 2, '30/30': 3, '30/32': 3, '32/28': 2, '32/30': 3, '32/32': 4, '34/28': 2, '34/30': 3,
                '34/32': 5, '36/28': 1, '36/30': 2, '36/32': 3, '38/30': 1, '38/32': 2}
        add = {'style': 'AMUSPPP96SRS', 'run': run_, 'cartons': 42, 'note': 'reorder: the last lot went to another customer',
               'factory': 'Test Factory'}
        wh = [{'sku': 'AMUSPPP96SRS', 'on': 1512, 'incoming': 0, 'committed': 0, 'allocated': 1512, 'amazon_apo': 0}]
        (x,) = AP.manual_adds([add], wh, [])
        self.assertEqual((1512, 42, 0, ['new listing'], 'full size runs (14 sizes, 36 a carton)'),
                         (x['units'], x['cartons'], x['warehouse'], x['parents'], x['packed_as']))
        self.assertEqual(('30/28', ['AMUSPPP96SRS-3028'], 84), (x['rows'][0]['size'], x['rows'][0]['skus'],
                                                               x['rows'][0]['produce']))
        self.assertEqual(210, {r['size']: r['produce'] for r in x['rows']}['34/32'])
        # once Versa Docs has the production, it drops off
        self.assertEqual([], AP.manual_adds([add], wh, [{'style': 'AMUSPPP96SRS', 'units': 1512}]))
        # a lot already shipped was there when the add was made, so it does not count; new production does
        sailed = {'style': 'AMUSPPP96SRS', 'units': 1512, 'etd': date(2026, 11, 2)}
        self.assertEqual(1, len(AP.manual_adds([add], wh, [sailed], TODAY)))
        self.assertEqual([], AP.manual_adds([add], wh, [dict(sailed, etd=date(2027, 1, 5))], TODAY))
        out = run(listings('AMUSZZ902RFB', months=steady(30), parent='B0ZZPARENT2'))
        out['more'] += [x]
        wb = openpyxl.load_workbook(io.BytesIO(AP.workbook(out, TODAY, lambda b: {})))
        ws = wb['U.S. Polo Assn.']
        bands = [ws.cell(r, 1).value for r in range(5, ws.max_row + 1) if ws.cell(r, 1).value in ('LONG SLEEVE', 'DRESS PANTS')]
        self.assertEqual(['LONG SLEEVE', 'DRESS PANTS'], bands)
        sizes = [ws.cell(r, 6).value for r in range(5, ws.max_row + 1) if ws.cell(r, 7).value == 'AMUSPPP96SRS-3028']
        self.assertEqual(['30/28'], sizes)

    def test_a_listing_made_by_size_gets_its_own_tab_after_its_brand(self):
        items = [{'base': 'AMNAZZ901SLS', 'bysize': True, 'parents': ['B0ZZBYSIZE'], 'your_call': False},
                 {'base': 'AMNAZZ902SLS', 'bysize': False, 'parents': ['B0ZZOTHER'], 'your_call': False},
                 {'base': 'AMDKZZ903SLS', 'bysize': False, 'parents': ['B0ZZDK'], 'your_call': True}]
        self.assertEqual([('Nautica', ['AMNAZZ902SLS']), ('Nautica by size B0ZZBYSIZE', ['AMNAZZ901SLS']),
                          ('DKNY', ['AMDKZZ903SLS'])],
                         [(t, [x['base'] for x in xs]) for t, xs in AP.sheet_tabs(items)])

    def test_the_email_is_a_short_summary_by_tab_with_nothing_on_less_production(self):
        out = run(listings('AMZZSU901SLS', months=steady(30)))
        subject, html = AP.email(out, TODAY, lambda b: {'brand': 'Zeta Brand'})
        self.assertTrue(subject.startswith('Amazon production check: 1 style needs production'))
        self.assertIn('Zeta Brand', html)
        self.assertNotIn('Less production', html)
        self.assertNotIn('could use less', html)

if __name__ == '__main__':
    unittest.main()

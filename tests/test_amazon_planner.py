"""amazon_planner.py: what the Amazon agent proposes to send from Transcal (whole 36-pc cartons,
prepacks first, then single sizes; never a store account's stock). Synthetic styles only."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_planner as P  # noqa: E402

BASE = 'AMZZSU901SLS'
SLIM = {'S': 4, 'M': 8, 'MT': 4, 'L': 4, 'LT': 8, 'XL': 8}
SOLD = {'S': 20, 'M': 100, 'MT': 40, 'L': 60, 'LT': 60, 'XL': 40}          # 320 = HOT


def listings(base=BASE, sold=SOLD, available=10, extra=()):
    out = [P.Listing(f'{base}-{s}-FBA', f'B0ZZ{base[-6:-3]}{s}', 'B0ZZPARENT', available, 0, q) for s, q in sold.items()]
    return out + list(extra)


def plan(lst, stock, ratio=SLIM, **settings):
    return P.plan_shipment(lst, stock, lambda base: ratio, settings or None)


class LaunchTests(unittest.TestCase):
    # David, Dec 4 2026: a new listing's first shipment, "5 cartons each" (it has no sales to plan from)
    NEW = 'AMZZPK903SSS'
    RUN = {'S': 4, 'M': 12, 'L': 12, 'XL': 8}

    def lst(self, inbound=0):
        return [P.Listing(f'{self.NEW}-{s}', f'B0ZZ903{s}', 'B0ZZPARENT', 0, inbound * q, 0, False)
                for s, q in self.RUN.items()]                    # out of stock at Amazon: Inactive

    def test_a_new_listing_gets_its_launch_cartons_as_prepacks(self):
        stock = [P.StockRow(self.NEW, 36 * 28, 0)]
        self.assertIn('sold only 0', plan(self.lst(), stock, ratio=self.RUN)['skipped'][0]['reason'])
        out = plan(self.lst(), stock, ratio=self.RUN, launch={self.NEW: 5})
        (st,) = out['styles']
        self.assertEqual(('LAUNCH', 5, 5), (st['tier'], st['cartons'], st['prepack_cartons']))
        self.assertEqual({f'{self.NEW}-S': 20, f'{self.NEW}-M': 60, f'{self.NEW}-L': 60, f'{self.NEW}-XL': 40},
                         {ln['amazon_sku']: ln['units'] for ln in st['lines']})
        self.assertIn('Launch quantity David set: 5 cartons', st['why'])

    def test_nothing_more_once_amazon_has_the_launch_quantity_or_transcal_has_none_free(self):
        stock = [P.StockRow(self.NEW, 36 * 28, 0)]
        self.assertEqual(0, plan(self.lst(inbound=5), stock, ratio=self.RUN, launch={self.NEW: 5})['totals']['cartons'])
        held = [P.StockRow(self.NEW, 36 * 28, 36 * 28)]          # all of it held for another customer
        self.assertEqual(0, plan(self.lst(), held, ratio=self.RUN, launch={self.NEW: 5})['totals']['cartons'])


class PlanTests(unittest.TestCase):

    def test_prepacks_first_then_single_sizes(self):
        stock = [P.StockRow(BASE, 360, 0), P.StockRow(f'{BASE}-1515.53233', 216, 0)]
        res = plan(listings(), stock)
        self.assertEqual(1, len(res['styles']))
        st = res['styles'][0]
        self.assertEqual(('HOT', 1512, 320, 60), (st['tier'], st['target'], st['velocity'], st['at_amazon']))
        self.assertEqual(10, st['prepack_cartons'])           # the neediest size wants more; the pool has 10
        self.assertEqual(6, st['single_cartons'])             # M is still short: all 6 single M cartons
        self.assertEqual(576, st['units'])
        self.assertTrue(all(c.units == 36 for c in res['cartons']))
        prepack = [c for c in res['cartons'] if c.is_prepack][0]
        self.assertEqual({f'{BASE}-S-FBA': 4, f'{BASE}-M-FBA': 8, f'{BASE}-MT-FBA': 4, f'{BASE}-L-FBA': 4,
                          f'{BASE}-LT-FBA': 8, f'{BASE}-XL-FBA': 8}, prepack.contents)
        single = [c for c in res['cartons'] if not c.is_prepack]
        self.assertEqual({f'{BASE}-1515.53233'}, {c.warehouse_sku for c in single})
        self.assertEqual({f'{BASE}-M-FBA': 36}, single[0].contents)
        m_line = [ln for ln in st['lines'] if ln['kind'] == 'single'][0]
        self.assertEqual((216, 6, 10, 100, 3), (m_line['units'], m_line['cartons'], m_line['at_amazon'],
                                                 m_line['sold30'], m_line['days_left']))
        self.assertIn('Sold 320 in the last 30 days', st['why'])
        self.assertEqual([], res['held'])

    def test_a_style_stops_at_its_target(self):
        # one fast size with only 4 pieces in each prepack used to pull in years of every other size
        sold = {'S': 2, 'M': 2, 'MT': 2, 'L': 50, 'LT': 2, 'XL': 2}                  # 60 sold: MODERATE, 720
        lst = [P.Listing(f'{BASE}-{s}-FBA', f'B0ZZ{s}', 'B0ZZPARENT', 0 if s == 'L' else 60, 0, q) for s, q in sold.items()]
        stock = [P.StockRow(BASE, 4320, 0)]                                          # 120 prepack cartons free
        st = plan(lst, stock, max_cover_days=None)['styles'][0]
        self.assertEqual((720, 300), (st['target'], st['at_amazon']))
        self.assertEqual((12, 12, 432), (st['cartons'], st['prepack_cartons'], st['units']))   # ceil(420 / 36)
        self.assertTrue(any('held to 12 cartons' in n for n in st['notes']))
        self.assertEqual(111, plan(lst, stock, cap_at_target=False, max_cover_days=None)['styles'][0]['cartons'])
        # 60 a month with 300 at Amazon: 8 months of sales is 480, so 5 cartons at most (Dec 1 2026)
        st = plan(lst, stock)['styles'][0]
        self.assertEqual((5, 180), (st['cartons'], st['units']))
        self.assertTrue(any('no more than 8 months of its sales' in n for n in st['notes']))

    def test_inside_the_cap_single_sizes_go_to_the_neediest_size(self):
        sold = {'S': 2, 'M': 2, 'MT': 2, 'L': 50, 'LT': 2, 'XL': 2}
        lst = [P.Listing(f'{BASE}-{s}-FBA', f'B0ZZ{s}', 'B0ZZPARENT', 0 if s == 'L' else 60, 0, q) for s, q in sold.items()]
        stock = [P.StockRow(BASE, 180, 0), P.StockRow(f'{BASE}-1616.53233', 720, 0)]  # 5 prepacks, 20 single L
        st = plan(lst, stock, max_cover_days=None)['styles'][0]
        self.assertEqual((12, 5, 7), (st['cartons'], st['prepack_cartons'], st['single_cartons']))
        self.assertEqual({'L'}, {ln['size'] for ln in st['lines'] if ln['kind'] == 'single'})
        self.assertEqual('prepack', st['lines'][0]['kind'])                             # prepack lines first

    def test_units_promised_to_other_customers_stay(self):
        stock = [P.StockRow(BASE, 360, 340)]                   # 20 free: not one whole carton
        res = plan(listings(), stock)
        self.assertEqual([], res['styles'])
        self.assertEqual([], res['cartons'])
        stock = [P.StockRow(BASE, 360, 160)]                   # 200 free: 5 prepack cartons
        self.assertEqual(5, plan(listings(), stock)['totals']['cartons'])
        stock = [P.StockRow(BASE, 360, 300)]                   # 60 free: 1 carton, under Amazon's 5
        res = plan(listings(), stock)
        self.assertEqual((1, 0, 1), (res['totals']['cartons'], len(res['cartons']), len(res['leftovers'])))
        self.assertEqual([], res['held'])                      # it goes in the leftover shipment (with a fee)
        no_leftovers = plan(listings(), stock, leftover_shipment=False)
        self.assertEqual(0, no_leftovers['totals']['cartons'])
        self.assertEqual([{'base': BASE, 'what': 'prepacks', 'cartons': 1, 'why': 'only 1 free at Transcal'}],
                         no_leftovers['held'])
        self.assertIn('prepacks wait (only 1 free at Transcal)', no_leftovers['skipped'][0]['reason'])
        self.assertEqual(1, len(plan(listings(), stock, min_identical_cartons=1)['cartons']))   # without the rule

    def test_store_account_stock_and_partial_cartons_never_ship(self):
        stock = [P.StockRow('ROZZSU901SLS', 3600, 0), P.StockRow(f'{BASE}-V', 30, 0), P.StockRow('AMZZSU901SLS-V', 72, 0)]
        self.assertEqual(0, plan(listings(), stock)['totals']['cartons'])

    def test_covered_slow_and_excluded_styles_are_skipped_with_a_reason(self):
        stock = [P.StockRow(BASE, 360, 0)]
        covered = plan(listings(available=400), stock)              # 2,400 at Amazon: 225 days
        self.assertEqual([], covered['styles'])
        self.assertIn('target', covered['skipped'][0]['reason'])
        slow = plan(listings(sold={'M': 5, 'L': 3}), stock)
        self.assertIn('sold only 8', slow['skipped'][0]['reason'])
        excluded = plan(listings(), stock, excluded_bases=(BASE,))
        self.assertIn('WH1/WH2/WH3', excluded['skipped'][0]['reason'])
        unlisted = plan([], stock)
        self.assertEqual('not listed on Amazon', unlisted['skipped'][0]['reason'])

    def test_lots_of_cover_is_skipped_even_below_target(self):
        sold = {'M': 10, 'L': 2}                               # SLOW (12): target 504, 6 a month at Amazon pace
        res = plan(listings(sold=sold, available=60), [P.StockRow(BASE, 360, 0)])   # 120 at Amazon = 300 days
        self.assertIn('days', res['skipped'][0]['reason'])

    def test_fbm_twin_sales_count_but_cartons_go_to_the_fba_listing(self):
        twin = P.Listing(f'{BASE}-M-FBM', 'B0ZZTWIN', 'B0ZZPARENT', 0, 0, 400)
        res = plan(listings(sold={'S': 1, 'M': 1, 'MT': 1, 'L': 1, 'LT': 1, 'XL': 1}, extra=[twin]),
                   [P.StockRow(f'{BASE}-1515.53233', 360, 0)])
        st = res['styles'][0]
        self.assertEqual(406, st['velocity'])
        self.assertTrue(all(set(c.contents) == {f'{BASE}-M-FBA'} for c in res['cartons']))

    def test_no_prepack_when_a_size_is_not_listed(self):
        sold = {'S': 20, 'M': 100, 'MT': 40, 'L': 60, 'LT': 60}            # no XL listing
        res = plan(listings(sold=sold), [P.StockRow(BASE, 360, 0)])
        self.assertEqual([], res['styles'])
        self.assertIn('no Amazon listing can take size XL', res['skipped'][0]['reason'])

    def test_inactive_listing_is_not_shipped_to(self):
        lst = listings()
        lst = [x._replace(active=False) if x.sku.endswith('-M-FBA') else x for x in lst]
        res = plan(lst, [P.StockRow(f'{BASE}-1515.53233', 144, 0)])
        self.assertEqual(0, res['totals']['cartons'])


def by_size(avail, sold=SOLD, base=BASE):
    """Listings with a different number at Amazon for each size."""
    return [P.Listing(f'{base}-{s}-FBA', f'B0ZZ{s}', 'B0ZZPARENT', avail.get(s, 0), 0, q) for s, q in sold.items()]


M_ROW, L_ROW, XL_ROW, S_ROW = (f'{BASE}-1515.53233', f'{BASE}-1616.53233', f'{BASE}-1717.53435', f'{BASE}-1414.53233')


class FiveCartonTests(unittest.TestCase):
    """Amazon splits a shipment for free only when each carton type has 5+ identical cartons
    (David, Dec 1 2026: UPS only and $0 placement, every time)."""

    def test_sizes_short_a_few_cartons_go_as_five(self):
        # M short 72 (2 cartons), L short 49 (2), XL short 73 (3); every size has 6 free at Transcal
        lst = by_size({'M': 360, 'L': 200, 'XL': 160})
        stock = [P.StockRow(M_ROW, 216, 0), P.StockRow(L_ROW, 216, 0), P.StockRow(XL_ROW, 216, 0)]
        res = plan(lst, stock, max_cover_days=None)
        st = res['styles'][0]
        sent = {ln['size']: ln['cartons'] for ln in st['lines']}
        self.assertEqual({'M': 5, 'L': 5, 'XL': 5}, sent)
        self.assertEqual(22, st['cap'])
        # XL sells 40 a month and Amazon has 160: 5 more cartons would be 255 days, past 8 months
        capped = plan(lst, stock)
        self.assertEqual({'M': 5, 'L': 5}, {ln['size']: ln['cartons'] for ln in capped['styles'][0]['lines']})
        self.assertEqual([{'base': BASE, 'what': 'XL', 'cartons': 3, 'why': '5 cartons would be over 8 months of its sales'}],
                         capped['held'])
        self.assertTrue(all(n >= 5 for _c, n, _w in P.carton_types(res['cartons'])))
        self.assertEqual({'M': 2, 'L': 2, 'XL': 3}, {ln['size']: ln['cartons'] for ln in
                                                     plan(lst, stock, min_identical_cartons=1)['styles'][0]['lines']})

    def test_a_slow_size_waits_instead_of_getting_years_of_stock(self):
        sold = dict(SOLD, S=2)                                     # S sells 2 a month
        lst = by_size({'M': 360, 'L': 200, 'XL': 160}, sold=sold)
        stock = [P.StockRow(S_ROW, 216, 0), P.StockRow(M_ROW, 216, 0)]
        res = plan(lst, stock)
        self.assertEqual({'M': 5}, {ln['size']: ln['cartons'] for ln in res['styles'][0]['lines']})
        self.assertEqual([{'base': BASE, 'what': 'S', 'cartons': 2, 'why': 'more would be over 8 months of its sales'}],
                         res['held'])

    def test_fewer_than_five_free_go_in_the_leftover_shipment(self):
        # David, Dec 1 2026: what Transcal cannot make 5 of goes in one more shipment that pays the fee
        stock = [P.StockRow(BASE, 360, 0), P.StockRow(M_ROW, 144, 0)]
        res = plan(listings(), stock)
        st = res['styles'][0]
        self.assertEqual((10, 4, 4, 14), (st['prepack_cartons'], st['single_cartons'], st['leftover_cartons'], st['cartons']))
        self.assertEqual(10, len(res['cartons']))
        self.assertTrue(all(c.is_prepack for c in res['cartons']))                # the $0 shipment
        self.assertEqual([M_ROW] * 4, [c.warehouse_sku for c in res['leftovers']])  # the shipment with a fee
        self.assertEqual({'cartons': 14, 'units': 504, 'styles': 1}, res['totals'])
        self.assertEqual([], res['held'])
        self.assertEqual([False] * 6 + [True], [ln['leftover'] for ln in st['lines']])  # $0 lines first
        held = plan(listings(), stock, leftover_shipment=False)
        self.assertEqual([{'base': BASE, 'what': 'M', 'cartons': 4, 'why': 'only 4 free at Transcal'}], held['held'])
        self.assertEqual(4, plan(listings(), stock, min_identical_cartons=1)['styles'][0]['single_cartons'])

    def test_leftovers_need_only_what_amazon_is_short(self):
        # XL short 3 cartons with 4 free: 3 go as leftovers, not all 4; the cap still holds
        # (leftover_days None: the fee shipment takes any size, as before Dec 14 2026)
        lst = by_size({'M': 360, 'L': 200, 'XL': 160})
        stock = [P.StockRow(M_ROW, 216, 0), P.StockRow(XL_ROW, 144, 0)]
        res = plan(lst, stock, leftover_days=None)
        self.assertEqual(['M'] * 5, [c.contents and next(iter(c.contents)).split('-')[1] for c in res['cartons']])
        self.assertEqual(3, len(res['leftovers']))
        self.assertEqual({f'{BASE}-XL-FBA': 36}, res['leftovers'][0].contents)
        self.assertTrue(all(n >= 5 for _c, n, _w in P.carton_types(res['cartons'])))

    def test_the_fee_shipment_only_takes_a_size_about_to_run_out(self):
        # David, Dec 14 2026: fewer pick tickets for Transcal. XL has 4 cartons at Transcal but 120
        # days at Amazon, so it waits instead of paying a placement fee
        lst = by_size({'M': 360, 'L': 200, 'XL': 160})
        stock = [P.StockRow(M_ROW, 216, 0), P.StockRow(XL_ROW, 144, 0)]
        res = plan(lst, stock)
        self.assertEqual([], res['leftovers'])
        self.assertEqual(5, len(res['cartons']))
        self.assertEqual([{'base': BASE, 'what': 'XL', 'cartons': 3,
                           'why': 'only 4 cartons at Transcal and Amazon still has about 120 days of it, so it waits '
                                  'rather than pay a placement fee'}], res['held'])
        low = plan(by_size({'M': 360, 'L': 200, 'XL': 10}), stock)          # XL nearly out: about 8 days
        self.assertEqual(4, sum(1 for c in low['leftovers'] if f'{BASE}-XL-FBA' in c.contents))
        # a style's last 3 prepacks wait too while every size has over a month at Amazon
        pre = plan(listings(available=150), [P.StockRow(BASE, 108, 0)])
        self.assertEqual(([], []), (pre['cartons'], pre['leftovers']))
        self.assertEqual('prepacks', pre['held'][0]['what'])
        self.assertIn('rather than pay a placement fee', pre['held'][0]['why'])
        self.assertEqual(3, len(plan(listings(), [P.StockRow(BASE, 108, 0)])['leftovers']))   # 10 left: they go

    def test_a_style_within_five_cartons_of_its_target_waits(self):
        res = plan(listings(available=235), [P.StockRow(BASE, 360, 0)])    # 1,410 of 1,512: 3 cartons short
        self.assertEqual(0, res['totals']['cartons'])
        self.assertEqual('prepacks', res['held'][0]['what'])
        self.assertIn('less than 5 cartons short of its target', res['skipped'][0]['reason'])

    def test_a_size_that_ran_out_is_restocked_even_though_amazon_lists_it_inactive(self):
        # Amazon marks an FBA listing Inactive once it hits zero; its zero sales say nothing about demand
        sold = dict(SOLD, M=0)
        lst = [x._replace(active=False, available=0) if x.sku.endswith('-M-FBA') else x
               for x in by_size({'S': 10, 'MT': 10, 'L': 10, 'LT': 10, 'XL': 10}, sold=sold)]
        lst.append(P.Listing(f'{BASE}-M', 'B0ZZOLD', 'B0ZZPARENT', 0, 0, 0, False))          # an old twin, also out
        res = plan(lst, [P.StockRow(M_ROW, 360, 0)])
        st = res['styles'][0]
        self.assertEqual({'M'}, {ln['size'] for ln in st['lines']})
        self.assertGreaterEqual(st['cartons'], 5)
        self.assertEqual({f'{BASE}-M-FBA'}, {sku for c in res['cartons'] for sku in c.contents})  # the style's usual SKU form
        self.assertEqual([{'base': BASE, 'size': 'M', 'sku': f'{BASE}-M-FBA'}], res['restocks'])
        self.assertTrue(all(ln['restock'] for ln in st['lines']))
        # a listing Amazon calls Inactive while it still holds units is inactive for another reason
        held_back = [x._replace(available=7) if x.sku.endswith('-M-FBA') else x for x in lst]
        self.assertEqual([], plan(held_back, [P.StockRow(M_ROW, 360, 0)])['restocks'])

    def test_units_held_for_others_never_ship_even_when_held_on_another_row(self):
        # 200 held on the style itself (no stock there) while the stock sits in the size rows
        stock = [P.StockRow(BASE, 0, 200), P.StockRow(M_ROW, 216, 0), P.StockRow(L_ROW, 216, 0)]
        res = plan(listings(available=0), stock, max_cover_days=None)
        self.assertLessEqual(res['totals']['units'], 216 + 216 - 200)
        free = plan(listings(available=0), [P.StockRow(M_ROW, 216, 0), P.StockRow(L_ROW, 216, 0)], max_cover_days=None)
        self.assertGreater(free['totals']['units'], res['totals']['units'])
        self.assertEqual('AMZZSU901SLS', P._style('AMZZSU901SLS-1616.53233-V'))
        self.assertEqual('AMZZSU901SLS', P._style('AMZZSU901SLS-V'))

    def test_leftovers_stop_at_eight_months_of_that_size(self):
        # XL sells 7 a month and is out; Transcal has 3 cartons: 8 months of XL is 56, so 1 carton
        sold = {'S': 9, 'M': 40, 'MT': 5, 'L': 10, 'LT': 5, 'XL': 7}                      # 76: MODERATE
        lst = by_size({'S': 4, 'M': 0, 'MT': 10, 'L': 10, 'LT': 10, 'XL': 0}, sold=sold)
        res = plan(lst, [P.StockRow(XL_ROW, 108, 0), P.StockRow(M_ROW, 216, 0)])
        self.assertEqual(1, sum(1 for c in res['leftovers'] if f'{BASE}-XL-FBA' in c.contents))

    def test_cutting_a_style_keeps_five_of_each_carton_type(self):
        self.assertEqual([5, 5, 0, 0], P.fit_cartons([11, 6, 5, 3], 10, 5))
        self.assertEqual([7, 5, 0, 0], P.fit_cartons([11, 6, 5, 3], 12, 5))
        self.assertEqual([0, 0, 0, 0], P.fit_cartons([11, 6, 5, 3], 4, 5))
        self.assertEqual([11, 6, 5, 0], P.fit_cartons([11, 6, 5, 3], 100, 5))
        self.assertEqual([1, 1, 1, 0], P.fit_cartons([11, 6, 5, 3], 3, 1))

    def test_carton_types_group_identical_cartons(self):
        a = P.Carton('AMZZ1', {'X-M': 36})
        b = P.Carton('AMZZ1-1515', {'X-M': 36})                # another warehouse row, same Amazon carton
        c = P.Carton('AMZZ2', {'X-M': 4, 'X-L': 32})
        self.assertEqual([({'X-M': 36}, 2, 'AMZZ1'), ({'X-M': 4, 'X-L': 32}, 1, 'AMZZ2')], P.carton_types([a, b, c]))
        self.assertEqual(5, P.min_cartons())
        self.assertEqual(1, P.min_cartons({'min_identical_cartons': 0}))


class SizeHoleTests(unittest.TestCase):
    """A style full as a whole still restocks a size that ran out (David, Dec 2 2026: the main
    listing's S sat at 0 at Amazon with single-size S cartons free at Transcal)."""

    FULL = {'S': 0, 'M': 900, 'MT': 400, 'L': 600, 'LT': 600, 'XL': 400}          # 2,900 at Amazon: 272 days

    def test_a_full_style_still_restocks_a_size_that_ran_out(self):
        stock = [P.StockRow(BASE, 3600, 0), P.StockRow(S_ROW, 720, 0)]
        res = P.plan_shipment(by_size(self.FULL), stock, lambda b: SLIM, None, best_month={f'{BASE}-S-FBA': 60})
        (st,) = res['styles']
        self.assertEqual({'S': 13}, {ln['size']: ln['cartons'] for ln in st['lines']})   # 8 months at 60 a month
        self.assertEqual((0, 13, 468), (st['prepack_cartons'], st['single_cartons'], st['units']))  # no prepacks
        self.assertTrue(st['size_hole'])
        self.assertIn('size S (out at Amazon, about 60 a month in stock)', st['why'])
        self.assertEqual({S_ROW}, {c.warehouse_sku for c in res['cartons']})

    def test_without_its_months_a_size_is_judged_on_its_30_days(self):
        # 20 a month: 5 cartons would be over 8 months of S. S is out at Amazon and Transcal has 20
        # cartons of it, so 5 go with no placement fee (9 months) rather than 4 with one (Dec 21 2026)
        res = plan(by_size(self.FULL), [P.StockRow(S_ROW, 720, 0)])
        (st,) = res['styles']
        self.assertEqual((5, [], []), (len(res['cartons']), res['leftovers'], res['held']))
        self.assertIn('size S sent as 5 cartons, the fewest that ship with no placement fee: about 9 months of its sales',
                      st['notes'])
        # without that rule: the 4 cartons 8 months allow go in the shipment with a fee rather than
        # leave it out (Dec 14 2026)
        res = plan(by_size(self.FULL), [P.StockRow(S_ROW, 720, 0)], free_five_days=0)
        (st,) = res['styles']
        self.assertEqual(([], 4, []), (res['cartons'], len(res['leftovers']), res['held']))
        self.assertEqual({'S': 4}, {ln['size']: ln['cartons'] for ln in st['lines']})
        # with no fee shipment either it waits and says why, as before
        held = plan(by_size(self.FULL), [P.StockRow(S_ROW, 720, 0)], leftover_shipment=False, free_five_days=0)
        self.assertEqual([], held['styles'])
        self.assertEqual([{'base': BASE, 'what': 'S', 'cartons': 4, 'why': '5 cartons would be over 8 months of its sales'}],
                         held['held'])
        self.assertTrue(held['skipped'][0]['reason'].startswith('Amazon has 2900 (about 272 days)'))

    def test_a_full_style_with_every_size_stocked_is_skipped_as_before(self):
        res = plan(by_size(dict(self.FULL, S=300)), [P.StockRow(S_ROW, 720, 0), P.StockRow(BASE, 3600, 0)])
        self.assertEqual(([], []), (res['styles'], res['held']))
        self.assertEqual('Amazon has 3200 (about 300 days)', res['skipped'][0]['reason'])

    def test_a_hole_with_fewer_than_five_free_goes_in_the_leftover_shipment(self):
        res = P.plan_shipment(by_size(self.FULL), [P.StockRow(S_ROW, 108, 0)], lambda b: SLIM, None,
                              best_month={f'{BASE}-S-FBA': 60})
        self.assertEqual(([], 3), (res['cartons'], len(res['leftovers'])))


class ProcessingTests(unittest.TestCase):
    """Dec 7 2026: units Amazon is still processing or moving between its warehouses are at Amazon.
    A size with none sellable but hundreds in FC processing is not out, so no size-hole cartons."""

    def processing(self, units, size='S'):
        return [x._replace(processing=units) if x.sku == f'{BASE}-{size}-FBA' else x
                for x in by_size(SizeHoleTests.FULL)]

    def test_a_size_whose_units_are_in_processing_is_not_restocked(self):
        stock = [P.StockRow(BASE, 3600, 0), P.StockRow(S_ROW, 720, 0)]
        res = P.plan_shipment(self.processing(300), stock, lambda b: SLIM, None, best_month={f'{BASE}-S-FBA': 60})
        self.assertEqual(([], []), (res['styles'], res['held']))
        self.assertEqual('Amazon has 3200 (about 300 days)', res['skipped'][0]['reason'])

    def test_a_few_in_processing_still_leave_the_size_short(self):
        stock = [P.StockRow(BASE, 3600, 0), P.StockRow(S_ROW, 720, 0)]
        res = P.plan_shipment(self.processing(6), stock, lambda b: SLIM, None, best_month={f'{BASE}-S-FBA': 60})
        (st,) = res['styles']
        (line,) = st['lines']
        self.assertEqual(('S', 6), (line['size'], line['at_amazon']))      # counted, still nearly out
        self.assertEqual(13, line['cartons'])                   # 8 months at 60 a month is 480, less the 6

    def test_an_inactive_size_with_units_in_processing_is_left_alone(self):
        # Dec 14 2026: units only processing or inbound do not make an Inactive listing suspect: it
        # has nothing to sell, so it is the one to restock (300 processing still leaves it covered, see
        # test_a_size_whose_units_are_in_processing_is_not_restocked); sellable units on an Inactive
        # listing do: it is inactive for another reason and never gets more
        x = P.Listing(f'{BASE}-S-FBA', 'B0ZZS', 'B0ZZPARENT', 0, 0, 20, False, 300)
        self.assertEqual((x, True), P._pick_listing([x]))
        self.assertIsNone(P._pick_listing([x._replace(available=7)]))
        empty = x._replace(processing=0)
        self.assertEqual((empty, True), P._pick_listing([empty]))     # truly out: restocked as before

    def test_a_sku_with_no_asin_is_never_used(self):
        # Dec 14 2026: the -M-FBA listing had 1 unit processing, so the plain -M twin (no ASIN) was
        # picked and Amazon said "The following MSKUs are not valid"
        fba = P.Listing(f'{BASE}-M-FBA', 'B0ZZM', 'B0ZZPARENT', 0, 0, 0, False, 1)
        plain = P.Listing(f'{BASE}-M', '', '', 0, 0, 0, False, 0)
        self.assertEqual((fba, True), P._pick_listing([fba, plain]))
        self.assertIsNone(P._pick_listing([plain]))


class SizeHoleAuditTests(unittest.TestCase):
    """Dec 2 2026 audit: a sold-out size is filled when its style is just under target too, and a size
    out all month is judged on its best month when there is one."""

    def test_a_style_just_under_its_target_still_fills_its_sold_out_size(self):
        near = {'S': 0, 'M': 450, 'MT': 180, 'L': 300, 'LT': 300, 'XL': 180}      # 1,410 of the 1,512 target
        res = P.plan_shipment(by_size(near), [P.StockRow(S_ROW, 720, 0)], lambda b: SLIM, None,
                              best_month={f'{BASE}-S-FBA': 60})
        (st,) = res['styles']
        self.assertEqual({'S': 6}, {ln['size']: ln['cartons'] for ln in st['lines']})
        self.assertEqual([], res['held'])
        self.assertTrue(any(n.startswith('size hole: S') for n in st['notes']))

    def test_a_size_out_all_month_uses_its_best_month_not_the_prepack_share(self):
        full = {'S': 0, 'M': 900, 'MT': 400, 'L': 600, 'LT': 600, 'XL': 400}
        sold = dict(SOLD, S=0)                                             # out all month: no sales either
        slow = P.plan_shipment(by_size(full, sold=sold), [P.StockRow(S_ROW, 720, 0)], lambda b: SLIM, None,
                               best_month={f'{BASE}-S-FBA': 3})
        self.assertEqual([], slow['styles'])                               # 3 a month: not a carton's worth
        fast = P.plan_shipment(by_size(full, sold=sold), [P.StockRow(S_ROW, 720, 0)], lambda b: SLIM, None,
                               best_month={f'{BASE}-S-FBA': 60})
        self.assertEqual({'S'}, {ln['size'] for st in fast['styles'] for ln in st['lines']})


class OutOfStockTests(unittest.TestCase):
    """David, Dec 14 2026: "make sure the agent sends all the new stuff that just landed that hasnt
    been in stock at Amazon in a while". A style out at Amazon sold nothing in 30 days because it had
    nothing to sell; with the agent's monthly sales it is judged on what it sold in stock."""
    MONTH = '2026-12'
    SIZE_ROWS = {'S': S_ROW, 'M': M_ROW, 'MT': f'{BASE}-1515.53435', 'L': L_ROW, 'LT': f'{BASE}-1616.53435',
                 'XL': XL_ROW}

    def dark(self, base=BASE, sizes=SLIM):
        return [P.Listing(f'{base}-{s}-FBA', f'B0ZZ{s}', 'B0ZZPARENT', 0, 0, 0, False) for s in sizes]

    YEAR = tuple(P.add_months('2026-12', -k) for k in range(1, 13))       # in stock all of the last year

    def history(self, per_size, months=YEAR, base=BASE):
        return {f'{base}-{s}-FBA': {m: q for m in months} for s, q in per_size.items()}

    def test_in_stock_pace_is_last_years_same_months_or_its_best_months(self):
        h = {'X-M-FBA': {'2025-12': 30, '2026-01': 20, '2026-02': 10, '2026-04': 50, '2026-05': 45, '2026-06': 40},
             'X-M': {'2026-05': 3}}
        self.assertEqual(45.0, P.in_stock_pace(['X-M-FBA'], h, self.MONTH))                    # middle of the best 3: 50, 45, 40
        self.assertEqual(20.0, P.in_stock_pace(['X-M-FBA'], h, self.MONTH, short_sleeve=True))  # Dec-Feb: 30, 20, 10
        self.assertEqual(48.0, P.in_stock_pace(['X-M-FBA', 'X-M'], h, self.MONTH))              # twins add up: 50, 48, 40
        self.assertEqual(0.0, P.in_stock_pace(['X-M-FBA'], {}, self.MONTH))
        self.assertEqual(('2025-12', '2027-01'), (P.add_months(self.MONTH, -12), P.add_months(self.MONTH, 1)))

    def test_a_style_out_for_months_is_restocked_on_what_it_sold_in_stock(self):
        stock = [P.StockRow(BASE, 36 * 40, 0)]                 # 40 prepacks landed at Transcal
        self.assertIn('sold only 0', plan(self.dark(), stock)['skipped'][0]['reason'])     # no history: as before
        hist = self.history({'S': 8, 'M': 30, 'MT': 15, 'L': 15, 'LT': 30, 'XL': 30})       # 128 a month in stock
        res = P.plan_shipment(self.dark(), stock, lambda b: SLIM, None, history=hist, month=self.MONTH)
        (st,) = res['styles']
        self.assertEqual(('STRONG', 1008, 0, 128), (st['tier'], st['target'], st['velocity'], st['in_stock_pace']))
        self.assertEqual((28, 0), (st['prepack_cartons'], st['leftover_cartons']))     # to the target, at $0
        self.assertIn('in stock it sold about 128 a month', st['why'])
        self.assertEqual(set(SLIM), {r['size'] for r in res['restocks']})
        self.assertEqual(list(SLIM), st['out_sizes'])

    def test_a_short_sleeve_is_not_restocked_in_winter_at_its_summer_pace(self):
        base, ratio = 'AMZZSU905SSS', {'S': 4, 'M': 12, 'L': 12, 'XL': 8}
        summer = {f'{base}-{s}-FBA': {m: 40 for m in ('2026-06', '2026-07', '2026-08')} for s in ratio}
        stock = [P.StockRow(base, 36 * 20, 0)]
        winter = P.plan_shipment(self.dark(base, ratio), stock, lambda b: ratio, None, history=summer, month=self.MONTH)
        self.assertEqual([], winter['styles'])
        spring = P.plan_shipment(self.dark(base, ratio), stock, lambda b: ratio, None, history=summer, month='2027-06')
        self.assertEqual(['AMZZSU905SSS'], [st['base'] for st in spring['styles']])

    def test_two_years_of_sales_the_season_and_the_year_before_when_last_year_was_out(self):
        m = self.MONTH
        steady = {f'2026-{k:02d}': 40 for k in range(1, 12)}
        self.assertEqual(40.0, P.pace_of_series(steady, m))
        # out most of the last year (best 3 there: 5, 4, 3), selling 90 a month the year before
        out_last_year = {'2025-02': 90, '2025-03': 85, '2025-04': 95, '2026-03': 5, '2026-06': 4, '2026-09': 3}
        self.assertEqual(90.0, P.pace_of_series(out_last_year, m))
        # a style that slowed down while in stock keeps its recent pace (30 is over half of 50)
        slower = {'2025-02': 50, '2025-03': 50, '2025-04': 50, '2026-05': 30, '2026-06': 30, '2026-07': 30}
        self.assertEqual(30.0, P.pace_of_series(slower, m))
        # its season two years back counts when last year's was empty; a short sleeve takes only that
        season = {'2024-12': 60, '2025-01': 60, '2025-02': 60, '2026-06': 20}
        self.assertEqual(60.0, P.pace_of_series(season, m))
        self.assertEqual(60.0, P.pace_of_series(season, m, short_sleeve=True))
        self.assertEqual(0.0, P.pace_of_series({'2026-07': 40}, m, short_sleeve=True))
        self.assertEqual(0.0, P.pace_of_series({}, m))
        # one holiday spike is not its pace; without the season (the production check) it is 10 a month
        spike = dict({f'2026-{k:02d}': 10 for k in range(1, 12)}, **{'2025-12': 100})
        self.assertEqual(10.0, P.pace_of_series(spike, m, seasonal=False))
        self.assertEqual(40.0, P.pace_of_series(spike, m))              # Dec-Feb last year: (100 + 10 + 10) / 3
        self.assertEqual(0.0, P.pace_of_series(season, m, short_sleeve=True, seasonal=False))

    def test_a_style_that_just_landed_after_selling_out_is_sent_on_its_history(self):
        # David, Dec 14 2026: 0 sold in 30 days with stock just in at the warehouse "there's a good
        # chance that style was a hot seller and we just sold out". 100 already inbound to Amazon
        # sells nothing yet, so the sizes still count as out
        lst = [P.Listing(f'{BASE}-{sz}-FBA', f'B0ZZ{sz}', 'B0ZZPARENT', 0, 20 if sz in ('M', 'LT') else 10, 0, False)
               for sz in SLIM]
        hist = self.history({'S': 15, 'M': 50, 'MT': 25, 'L': 25, 'LT': 50, 'XL': 45})   # 210 a month in stock
        stock = [P.StockRow(BASE, 36 * 40, 0)]
        self.assertIn('sold only 0', plan(lst, stock)['skipped'][0]['reason'])          # 30 days alone: nothing
        res = P.plan_shipment(lst, stock, lambda b: SLIM, None, history=hist, month=self.MONTH)
        (st,) = res['styles']
        self.assertEqual(('STRONG', 210, 80), (st['tier'], st['in_stock_pace'], st['at_amazon']))
        self.assertEqual(26, st['cartons'])                     # to the 1,008 target, less the 80 on the way
        self.assertIn('little or nothing to sell', st['why'])

    def test_sizes_out_at_amazon_take_their_share_from_their_sales_in_stock(self):
        # S still sells 11 a month with 9 left; the other sizes ran out and sold 15 to 30 a month in stock
        lst = [P.Listing(f'{BASE}-S-FBA', 'B0ZZS', 'B0ZZPARENT', 9, 0, 11)] + self.dark(sizes=[s for s in SLIM if s != 'S'])
        hist = self.history({'S': 10, 'M': 25, 'MT': 15, 'L': 15, 'LT': 30, 'XL': 25})
        stock = [P.StockRow(row, 36 * 12, 0) for row in self.SIZE_ROWS.values()]
        res = P.plan_shipment(lst, stock, lambda b: SLIM, None, history=hist, month=self.MONTH)
        free, left = {}, {}
        for c in res['cartons']:
            size = next(iter(c.contents)).split('-')[1]
            free[size] = free.get(size, 0) + 1
        for c in res['leftovers']:
            size = next(iter(c.contents)).split('-')[1]
            left[size] = left.get(size, 0) + 1
        # 5+ of a size inside its 8 months go free; a size out (or S, about 25 days left) that 8 months
        # allow fewer than 5 of goes with the fee; S never past 8 months of its 11 a month
        self.assertEqual(({'LT': 6, 'M': 5, 'XL': 5}, {'MT': 3, 'L': 3, 'S': 2}), (free, left))
        self.assertEqual([], res['held'])


class YearRoundTests(unittest.TestCase):
    """Dec 21 2026 (David, after Mark's review of that Monday's shipment: "update the agent so its
    smarter"). A style back from sold out was sized on its best months for all 8 months: seven
    Nautica prints that launched in October and sold out got 7 to 9 cartons at their holiday pace,
    where the ones that still had stock in February to April sold about half of it. David approved
    5 cartons of each, kept all 13 of a style Transcal would otherwise be left 2 cartons of, and
    dropped 2 prepacks that paid a placement fee to bring 8 pieces of one size."""
    MONTH = '2026-12'

    def dark(self, sizes=SLIM):
        return [P.Listing(f'{BASE}-{s}-FBA', f'B0ZZ{s}', 'B0ZZPARENT', 0, 0, 0, False) for s in sizes]

    def history(self, by_month, ratio=SLIM):
        """{seller SKU: {month: units}} from {month: prepacks' worth sold} (36 a prepack)."""
        return {f'{BASE}-{s}-FBA': {m: int(round(q * k)) for m, k in by_month.items()} for s, q in ratio.items()}

    def run_plan(self, hist, cartons, lst=None, **settings):
        return P.plan_shipment(lst or self.dark(), [P.StockRow(BASE, 36 * cartons, 0)], lambda b: SLIM,
                               settings or None, history=hist, month=self.MONTH)

    def test_stock_months_leaves_out_the_months_it_sat_sold_out(self):
        # launched in October, sold out by spring: the 1s and 0s after it are not its pace
        launch = {'2025-10': 39, '2025-11': 35, '2025-12': 65, '2026-01': 34, '2026-02': 12, '2026-03': 16,
                  '2026-04': 11, '2026-05': 1, '2026-06': 1, '2026-07': 1}
        self.assertEqual((33.5, 6), P.stock_months(launch, self.MONTH))      # 39, 35, 65, 34, 12, 16: a third of its pace (34) or more
        self.assertEqual(37, round(P.pace_of_series(launch, self.MONTH)))    # its season, Dec to Feb: how it sells now
        # steady all year: every month counts
        self.assertEqual((20.0, 11), P.stock_months({f'2026-{k:02d}': 20 for k in range(1, 12)}, self.MONTH))
        self.assertEqual((0.0, 0), P.stock_months({}, self.MONTH))
        self.assertEqual((0.0, 0), P.stock_months({'2026-05': 9}, ''))

    def test_a_style_back_from_sold_out_gets_the_months_it_was_seen_selling_at_its_average(self):
        # 5 months in stock (36, 36, 72, 36, then 12 as it ran out): 38 a month, where its Dec to Feb
        # season says 40. 8 months at 40 was 8 cartons; 5 months at 38 is 5.
        hist = self.history({'2025-10': 1, '2025-11': 1, '2025-12': 2, '2026-01': 1})
        for s, q in {'S': 1, 'M': 3, 'MT': 1, 'L': 1, 'LT': 3, 'XL': 3}.items():
            hist[f'{BASE}-{s}-FBA']['2026-02'] = q
        (st,) = self.run_plan(hist, 13)['styles']
        self.assertEqual(('MODERATE', 40, 5, 0), (st['tier'], st['in_stock_pace'], st['cartons'], st['leftover_cartons']))
        self.assertEqual((38, 5, 5), (st['stock_average'], st['stock_months'], st['cover_months']))
        self.assertIn('held to 5 cartons so Amazon has no more than 5 months of the 38 a month it averaged over its '
                      '5 months in stock', st['notes'])
        self.assertIn('Over its 5 months in stock it averaged about 38 a month, so it gets up to 5 months of that.',
                      st['why'])
        # the old rule, 8 months of its best pace
        (old,) = self.run_plan(hist, 13, restock_min_months=8, stock_month_floor=1.0)['styles']
        self.assertEqual(8, old['cartons'])

    def test_five_free_cartons_rather_than_fewer_with_a_fee(self):
        # 18 a month all year: 8 months is 4 cartons, and 12 sit at Transcal. 5 go with no placement
        # fee (10 months), not 4 with one.
        hist = self.history({f'2026-{k:02d}': 0.5 for k in range(1, 12)})
        res = self.run_plan(hist, 12)
        (st,) = res['styles']
        self.assertEqual((5, 0), (len(res['cartons']), len(res['leftovers'])))
        self.assertIn('sent as 5 cartons, the fewest that ship with no placement fee: about 10 months of its sales',
                      st['notes'])
        old = self.run_plan(hist, 12, free_five_days=0)
        self.assertEqual((0, 4), (len(old['cartons']), len(old['leftovers'])))
        # 9 a month: 5 cartons would be 20 months, so it is what 8 months allow, with the fee, as before
        slow = self.run_plan(self.history({f'2026-{k:02d}': 0.25 for k in range(1, 12)}), 12, tiers=((5, 504, 'SLOW'),))
        self.assertEqual((0, 2), (len(slow['cartons']), len(slow['leftovers'])))

    def test_the_last_cartons_at_transcal_go_too_when_fewer_than_five_would_be_left(self):
        # 54 a month all year: 8 months is 12 cartons. Of 13 at Transcal the 13th goes too (under 10
        # months); it could never ship with no fee on its own.
        hist = self.history({f'2026-{k:02d}': 1.5 for k in range(1, 12)})
        (st,) = self.run_plan(hist, 13)['styles']
        self.assertEqual((13, 0), (st['cartons'], st['leftover_cartons']))
        self.assertEqual(['the last 1 carton at Transcal goes too: fewer than 5 could only ship later with a placement fee'],
                         st['notes'])
        # 16 at Transcal: all 16 would be over 10 months, so it stays at its 8 months
        (st,) = self.run_plan(hist, 16)['styles']
        self.assertEqual(12, st['cartons'])
        self.assertTrue(st['notes'][0].startswith('held to 12 cartons'))
        # 17 at Transcal: 5 are left, which can ship with no fee later
        self.assertEqual(12, self.run_plan(hist, 17)['styles'][0]['cartons'])

    def test_prepacks_do_not_pay_the_fee_for_one_small_size(self):
        # every size has stock at Amazon but S, which is 4 of the 36 in a carton; Transcal has 2
        # cartons. 2 cartons with a placement fee would bring 8 pieces of S: they wait.
        sold = {s: 12 for s in SLIM}
        have = {s: (0 if s == 'S' else 60) for s in SLIM}
        res = plan(by_size(have, sold=sold), [P.StockRow(BASE, 72, 0)])
        self.assertEqual(([], []), (res['cartons'], res['leftovers']))
        self.assertIn('so it waits rather than pay a placement fee', res['held'][0]['why'])
        # M and LT out as well (20 of the 36): the cartons go, with the fee
        have = {s: (0 if s in ('S', 'M', 'LT') else 60) for s in SLIM}
        res = plan(by_size(have, sold=sold), [P.StockRow(BASE, 72, 0)])
        self.assertEqual((0, 2), (len(res['cartons']), len(res['leftovers'])))
        # the old rule: any size about to run out sent the prepacks with the fee
        have = {s: (0 if s == 'S' else 60) for s in SLIM}
        res = plan(by_size(have, sold=sold), [P.StockRow(BASE, 72, 0)], fee_prepack_share=0)
        self.assertEqual(2, len(res['leftovers']))


class RuleTests(unittest.TestCase):

    def test_neck_sleeve_rules_by_fit(self):
        slim = {'sizes': [['14-14.5 / 32-33', 4], ['15-15.5 / 32-33', 8], ['15-15.5 / 34-35', 4],
                          ['16-16.5 / 32-33', 4], ['16-16.5 / 34-35', 8], ['17-17.5 / 34-35', 8]], 'master_qty': 36}
        self.assertEqual((SLIM, ''), P.ratio_from_rule(slim, 'SL'))
        regular = {'sizes': [['15-15.5 / 32-33', 4], ['15-15.5 / 34-35', 4], ['16-16.5 / 32-33', 8],
                             ['16-16.5 / 34-35', 4], ['17-17.5 / 32-33', 4], ['17-17.5 / 34-35', 8],
                             ['18-18.5 / 34-35', 4]], 'master_qty': 36}
        self.assertEqual({'M': 4, 'MT': 4, 'L': 8, 'LT': 4, 'XL': 4, 'XLT': 8, 'XXL': 4},
                         P.ratio_from_rule(regular, 'RF')[0])

    def test_inner_packs_scale_to_the_carton(self):
        ss = {'sizes': [['14-14.5 (S)', 1], ['15-15.5 (M)', 3], ['16-16.5 (L)', 3], ['17-17.5 (XL)', 2]],
              'master_qty': 36, 'inner_qty': '9pc Inner'}
        self.assertEqual({'S': 4, 'M': 12, 'L': 12, 'XL': 8}, P.ratio_from_rule(ss, 'SS')[0])
        vd = {'sizes': [['S (14-14.5)', 1], ['M (15-15.5)', 2], ['L (16-16.5)', 2], ['XL (17-17.5)', 1]], 'master_qty': 36}
        self.assertEqual({'S': 6, 'M': 12, 'L': 12, 'XL': 6}, P.ratio_from_rule(vd, 'SL')[0])
        words = {'sizes': [['Small', 1], ['Medium', 3], ['Large', 3], ['X-Large', 2]], 'master_qty': 36}
        self.assertEqual({'S': 4, 'M': 12, 'L': 12, 'XL': 8}, P.ratio_from_rule(words, 'SS')[0])

    def test_rules_that_cannot_make_an_amazon_carton(self):
        pants = {'sizes': [['29 x 29', 1], ['30 x 30', 2]], 'master_qty': 12}
        self.assertIsNone(P.ratio_from_rule(pants, 'PS')[0])
        odd = {'sizes': [['S', 5], ['M', 5]], 'master_qty': 36}           # 10 does not divide 36
        self.assertIsNone(P.ratio_from_rule(odd, 'SL')[0])
        self.assertIsNone(P.ratio_from_rule(None, 'SL')[0])


PANTS = 'AMZZPPP01SRS'
# every 36-piece pants carton is one full size run (the factory packing list)
PANTS_RUN = {'30/28': 2, '30/30': 3, '30/32': 3, '32/28': 2, '32/30': 3, '32/32': 4, '34/28': 2, '34/30': 3,
             '34/32': 5, '36/28': 1, '36/30': 2, '36/32': 3, '38/30': 1, '38/32': 2}
PANTS_RULE = {'id': 'pd_test_pants', 'label': 'AM Test Dress Pants', 'category': 'pants', 'customers': ['AM'],
              'master_qty': 36, 'inner_qty': '',
              'sizes': [[s.replace('/', ' x '), q] for s, q in PANTS_RUN.items()]}


def pants_sku(size, base=PANTS):
    return f"{base}-{size.replace('/', '')}"                     # the seller SKU: style-3028


def pants_listings(base=PANTS, available=0, sold=0, active=False):
    return [P.Listing(pants_sku(s, base), f"B0ZZ{s.replace('/', '')}", 'B0ZZPANTS', available, 0, sold, active)
            for s in PANTS_RUN]


class PantsTests(unittest.TestCase):
    # Dec 22 2026: the first Amazon pants. Sizes are a waist and an inseam (seller SKU style-3028) and
    # a carton is one full run of 14 sizes; the planner read no pants size and had no carton mix.

    def test_a_pants_rule_is_a_full_size_run(self):
        self.assertEqual(14, len(PANTS_RUN))
        self.assertEqual(36, sum(PANTS_RUN.values()))
        self.assertEqual((PANTS_RUN, ''), P.ratio_from_rule(PANTS_RULE, 'SR'))
        for label in ('30 x 28', '30x28', '30X28', '30/28', '3028', '30W x 28L'):
            self.assertEqual('30/28', P.rule_size(label, 'SR'), label)
        self.assertIsNone(P.rule_size('38 x Reg', 'SR'))             # a blazer size is no pants size
        self.assertEqual('MT', P.rule_size('15-15.5 / 34-35', 'SL'))     # shirts read as before

    def test_a_12_piece_pants_rule_is_still_no_amazon_carton(self):
        generic = {'sizes': [['29 x 29', 1], ['30 x 29', 1], ['30 x 30', 2], ['32 x 30', 2], ['32 x 32', 1],
                             ['34 x 30', 2], ['34 x 32', 1], ['36 x 30', 1], ['36 x 32', 1]], 'master_qty': 12}
        ratio, why = P.ratio_from_rule(generic, 'SR')
        self.assertIsNone(ratio)
        self.assertIn('36-piece carton', why)

    def test_a_new_pants_listing_launches_as_five_full_runs(self):
        stock = [P.StockRow(PANTS, 2016, 0)]                             # base SKU only: prepack cartons
        out = plan(pants_listings(), stock, ratio=PANTS_RUN, launch={PANTS: 5})
        self.assertEqual({'styles': 1, 'cartons': 5, 'units': 180}, out['totals'])
        self.assertEqual(([], []), (out['unreadable_sizes'], out['leftovers']))
        (st,) = out['styles']
        self.assertEqual(('LAUNCH', 5, 5, 0, 180), (st['tier'], st['cartons'], st['prepack_cartons'],
                                                    st['single_cartons'], st['units']))
        self.assertEqual(list(PANTS_RUN), [ln['size'] for ln in st['lines']])       # waist, then inseam
        self.assertEqual({s: 5 * q for s, q in PANTS_RUN.items()}, {ln['size']: ln['units'] for ln in st['lines']})
        self.assertEqual({pants_sku(s): 5 * q for s, q in PANTS_RUN.items()},
                         {ln['amazon_sku']: ln['units'] for ln in st['lines']})
        self.assertTrue(all(ln['kind'] == 'prepack' and ln['cartons'] == 5 and ln['warehouse_sku'] == PANTS
                            for ln in st['lines']))
        self.assertEqual(5, len(out['cartons']))
        for c in out['cartons']:                                         # five identical cartons: no placement fee
            self.assertEqual((PANTS, True, 36), (c.warehouse_sku, c.is_prepack, c.units))
            self.assertEqual({pants_sku(s): q for s, q in PANTS_RUN.items()}, c.contents)
        self.assertEqual([(dict(out['cartons'][0].contents), 5, PANTS)], P.carton_types(out['cartons']))
        self.assertIn('Launch quantity David set: 5 cartons (180 units)', st['why'])

    def test_pants_without_a_launch_quantity_or_a_carton_mix_stay_home(self):
        stock = [P.StockRow(PANTS, 2016, 0)]
        self.assertIn('sold only 0', plan(pants_listings(), stock, ratio=PANTS_RUN)['skipped'][0]['reason'])
        out = plan(pants_listings(), stock, ratio=None, launch={PANTS: 5})
        self.assertEqual(0, out['totals']['cartons'])
        self.assertIn('no prepack rule matches this style', out['skipped'][0]['reason'])

    def test_pants_held_for_another_customer_never_launch(self):
        navy, charcoal = 'AMZZPPP06SRS', 'AMZZPPP10SRS'
        lst = pants_listings() + pants_listings(navy) + pants_listings(charcoal)
        stock = [P.StockRow(PANTS, 2016, 0), P.StockRow(navy, 1512, 792), P.StockRow(charcoal, 1368, 1368)]
        out = plan(lst, stock, ratio=PANTS_RUN, launch={PANTS: 5})
        self.assertEqual([PANTS], [st['base'] for st in out['styles']])       # only the style David launched
        self.assertEqual({'styles': 1, 'cartons': 5, 'units': 180}, out['totals'])
        # even with a launch quantity, held units never ship: 720 free of the 1,512, none of the 1,368
        out = plan(lst, stock, ratio=PANTS_RUN, launch={PANTS: 5, navy: 30, charcoal: 5})
        got = {st['base']: st['cartons'] for st in out['styles']}
        self.assertEqual({PANTS: 5, navy: 20}, got)

    def test_one_size_listed_twice_or_missing(self):
        stock = [P.StockRow(PANTS, 2016, 0)]
        short = [x for x in pants_listings() if not x.sku.endswith('-3832')]     # no listing for 38/32
        out = plan(short, stock, ratio=PANTS_RUN, launch={PANTS: 5})
        self.assertEqual(0, out['totals']['cartons'])
        self.assertIn('no Amazon listing can take size 38/32', out['skipped'][0]['reason'])

    def test_single_size_pants_cartons_reach_the_four_digit_listing(self):
        # the platform writes a sized pants row style-32X30; Amazon lists the size as style-3230
        lst = pants_listings(available=40, sold=10, active=True)
        lst = [x._replace(available=0, sold30=60) if x.sku.endswith('-3230') else x for x in lst]
        stock = [P.StockRow(f'{PANTS}-32X30', 36 * 6, 0), P.StockRow(f'{PANTS}-44X30-V', 20, 0)]
        out = plan(lst, stock, ratio=PANTS_RUN)
        self.assertEqual([], out['unreadable_sizes'])
        (st,) = out['styles']
        (ln,) = st['lines']
        self.assertEqual(('32/30', 'single', f'{PANTS}-32X30', f'{PANTS}-3230'),
                         (ln['size'], ln['kind'], ln['warehouse_sku'], ln['amazon_sku']))
        self.assertGreaterEqual(ln['cartons'], 5)
        self.assertTrue(all(c.contents == {f'{PANTS}-3230': 36} for c in out['cartons']))

    def test_pants_restock_like_any_prepack_once_they_sell(self):
        lst = pants_listings(available=2, sold=10, active=True)          # 140 sold in 30 days: STRONG
        out = plan(lst, [P.StockRow(PANTS, 2016, 0)], ratio=PANTS_RUN)
        (st,) = out['styles']
        self.assertEqual(('STRONG', 1008, 140, 28), (st['tier'], st['target'], st['velocity'], st['at_amazon']))
        self.assertEqual(st['cartons'], st['prepack_cartons'])
        self.assertGreaterEqual(st['cartons'], 5)
        self.assertLessEqual(28 + st['units'], 140 * 8)                  # never past 8 months of its sales

    def test_sr_on_pants_is_not_the_short_sleeve_fit(self):
        # sold through the summer, out since: a short sleeve in the SR fit waits for its season, and
        # pants (the same two fit letters) are restocked on what they sold in stock
        month = '2026-12'
        summer = {'2026-06': 30, '2026-07': 30, '2026-08': 30}
        shirt = 'AMZZPK903SRS'
        sizes = {'S': 4, 'M': 12, 'L': 12, 'XL': 8}
        shirt_lst = [P.Listing(f'{shirt}-{s}', f'B0ZZ903{s}', 'B0ZZPARENT', 0, 0, 0, False) for s in sizes]
        out = P.plan_shipment(shirt_lst, [P.StockRow(shirt, 2016, 0)], lambda b: sizes, None,
                              history={x.sku: summer for x in shirt_lst}, month=month)
        self.assertEqual(0, out['totals']['cartons'])
        lst = pants_listings()
        out = P.plan_shipment(lst, [P.StockRow(PANTS, 2016, 0)], lambda b: PANTS_RUN, None,
                              history={x.sku: summer for x in lst}, month=month)
        (st,) = out['styles']
        self.assertEqual(420, st['in_stock_pace'])                       # 14 sizes at 30 a month in stock
        self.assertGreaterEqual(st['cartons'], 5)


if __name__ == '__main__':
    unittest.main()

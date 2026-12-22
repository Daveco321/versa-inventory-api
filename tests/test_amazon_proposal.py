"""amazon_proposal.py: the email David gets before any Amazon shipment, its Amazon SKU list
attachment (his Sep 4 ship-tool export columns plus size, packing and why), the failure email
and Amazon's warnings in plain words. Synthetic styles only."""
import io
import os
import sys
import unittest
from datetime import date, datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_planner as P  # noqa: E402
import amazon_proposal as M  # noqa: E402
from tests.test_amazon_planner import BASE, SLIM, listings  # noqa: E402


def sample_plan(single_m=216):
    stock = [P.StockRow(BASE, 360, 0), P.StockRow(f'{BASE}-1515.53233', single_m, 0)]
    return P.plan_shipment(listings(), stock, lambda b: SLIM)


META = {BASE: {'brand': 'Testbrand', 'color': 'White Solid', 'fit': 'Slim Fit', 'fabrication': '95/5 Stretch',
               'incoming': 720, 'next_arrival': '2027-05-19', 'next_units': 720}}


class SkuListTests(unittest.TestCase):

    def test_columns_rows_and_totals(self):
        import openpyxl
        ws = openpyxl.load_workbook(io.BytesIO(M.sku_list_xlsx(sample_plan(), META.get))).active
        self.assertEqual(list(M.COLUMNS), [c.value for c in ws[1]])
        col = {name: i for i, name in enumerate(M.COLUMNS)}
        rows = [[c.value for c in r] for r in ws.iter_rows(min_row=2)]
        body, total = rows[:-1], rows[-1]
        self.assertEqual(7, len(body))                              # 6 prepack sizes + 1 single-size line
        self.assertEqual(BASE, body[0][col['Warehouse SKU']])
        self.assertEqual('Testbrand', body[0][col['Brand']])
        self.assertEqual(['S', 'M', 'MT', 'L', 'LT', 'XL', 'M'], [r[col['Size']] for r in body])
        self.assertEqual('prepack of 36 (S4 M8 MT4 L4 LT8 XL8)', body[0][col['Packed as']])
        self.assertEqual(10, body[0][col['# of box']])
        # the prepack's warehouse SKU, packing and box count are one merged cell: never 10 per size
        self.assertTrue(all(r[col['# of box']] is None and r[col['Warehouse SKU']] is None for r in body[1:6]))
        self.assertTrue(body[0][col['Why']].startswith('Sold 320'))      # the reason sits on the style's first row
        self.assertTrue(all(r[col['Why']] in (None, '') for r in body[1:]))
        self.assertEqual(['Total', 576, 16], [total[0], total[col['Qty Selected']], total[col['# of box']]])
        single = [r for r in body if r[col['Warehouse SKU']] == f'{BASE}-1515.53233'][0]
        self.assertEqual('36 of size M', single[col['Packed as']])
        self.assertEqual([216, 6, 'No placement fee', 10, 100, 3], single[col['Qty Selected']:col['Days left'] + 1])
        self.assertTrue(any(str(m) == 'A3:A7' or str(m).startswith('A2:') for m in ws.merged_cells.ranges))

    def test_leftover_lines_say_so_and_get_their_own_subtotal(self):
        import openpyxl
        ws = openpyxl.load_workbook(io.BytesIO(M.sku_list_xlsx(sample_plan(144), META.get))).active
        col = {name: i for i, name in enumerate(M.COLUMNS)}
        rows = [[c.value for c in r] for r in ws.iter_rows(min_row=2)]
        single = [r for r in rows if r[col['Warehouse SKU']] == f'{BASE}-1515.53233'][0]
        self.assertEqual('Leftovers, fee', single[col['Shipment']])
        self.assertEqual(['Total, no placement fee', 360, 10], [rows[-3][0], rows[-3][col['Qty Selected']], rows[-3][col['# of box']]])
        self.assertEqual(['Total, leftovers, fee', 144, 4], [rows[-2][0], rows[-2][col['Qty Selected']], rows[-2][col['# of box']]])
        self.assertEqual(['Total', 504, 14], [rows[-1][0], rows[-1][col['Qty Selected']], rows[-1][col['# of box']]])

    def test_filename(self):
        self.assertEqual('Amazon SKU List 11.23.xlsx', M.sku_list_filename(date(2026, 11, 23)))


class EmailTests(unittest.TestCase):

    def email(self, **kw):
        args = dict(parts=[{'kind': 'free', 'placement_fee': 0, 'shipping': 57.6,
                            'fcs': [{'fc': 'TST1', 'city': 'TESTVILLE', 'state': 'ca', 'cartons': 16, 'units': 576}]}],
                    meta_for=META.get, cartons_line='24x18x9 in, 22 lb.',
                    expires=datetime(2026, 11, 26, 13, 0))
        plan = sample_plan(kw.pop('single_m', 216))
        args.update(kw)
        return M.proposal_email(plan, date(2026, 11, 23), **args)

    def test_subject_summary_table_and_how_to_answer(self):
        subject, body, text = self.email()
        self.assertEqual('Amazon shipment for your OK: 16 cartons, 576 units (11/23)', subject)
        self.assertIn('Nothing has been sent yet.', text)
        self.assertIn('Shipment: 16 cartons, 576 units, 1 style, from Transcal.', text)
        self.assertIn('Amazon warehouse: TST1 in Testville, CA: 16 cartons', text)
        self.assertNotIn('NO LEFTOVERS', text)                       # one shipment: nothing to drop
        self.assertIn('Cost: UPS $57.60, $0.10 a unit. Placement fee $0.00.', text)
        self.assertNotIn('Other choices', text)                     # $0 placement only: there is no choice to show
        self.assertIn(f'{BASE} (Testbrand, White Solid): 10 prepacks (S4 M8 MT4 L4 LT8 XL8) + by size: M 6. '
                      '16 cartons, 576 units.', text)
        self.assertIn('YES to send it.', text)
        self.assertIn(f'"drop {BASE}"', text)                       # examples come from this shipment
        self.assertIn(f'"only 11 cartons of {BASE}"', text)         # a cut that keeps 5+ of each carton type
        self.assertNotIn('Waiting for a later shipment', text)
        self.assertIn('If there is no answer by Thursday, November 26, the draft is cancelled', text)
        self.assertNotIn('PENDING', text)
        for part in (subject, body, text):
            self.assertNotIn('—', part)                        # David: never em dashes
        self.assertIn('<table', body)

    def test_a_size_that_ran_out_on_a_full_style_shows_its_own_numbers_and_why(self):
        from tests.test_amazon_planner import S_ROW, by_size
        full = {'S': 0, 'M': 900, 'MT': 400, 'L': 600, 'LT': 600, 'XL': 400}
        plan = P.plan_shipment(by_size(full), [P.StockRow(S_ROW, 720, 0)], lambda b: SLIM, None,
                               best_month={f'{BASE}-S-FBA': 60})
        _subject, _html, text = M.proposal_email(plan, datetime(2026, 12, 2, 15, 0))
        self.assertIn('by size: S 13. 13 cartons, 468 units. Sold 20 in 30 days, 0 at Amazon, out of stock.', text)
        self.assertIn(f'- {BASE}: The style has about 242 days at Amazon, but size S (out at Amazon, about 60 a month '
                      'in stock) ran low: sent up to about 8 months of its sales.', text)

    def test_a_style_back_from_out_of_stock_says_what_it_sold_in_stock(self):
        # Dec 14 2026: its 30 days are 0 while it was out, so the email uses its pace in stock
        from tests.test_amazon_planner import BASE as B
        hist = {f'{B}-{s}-FBA': {m: q for m in ('2025-12', '2026-01', '2026-02')}
                for s, q in {'S': 8, 'M': 30, 'MT': 15, 'L': 15, 'LT': 30, 'XL': 30}.items()}
        dark = [P.Listing(f'{B}-{s}-FBA', f'B0ZZ{s}', 'B0ZZPARENT', 0, 0, 0, False) for s in SLIM]
        plan = P.plan_shipment(dark, [P.StockRow(B, 36 * 10, 0)], lambda b: SLIM, None, history=hist, month='2026-12')
        _s, _b, text = M.proposal_email(plan, date(2026, 12, 14), meta_for=lambda b: {})
        # (Dec 21 2026: seen in stock for 3 months, so it is sized on that average, and the email says so)
        self.assertIn(f'{B} averaged about 128 a month in stock and is out at Amazon. This sends every free carton at '
                      'Transcal (10). Nothing more is on order.', text)
        self.assertIn(f'Back after being out at Amazon, sent on what each sold a month in stock: {B} about 128 '
                      '(its average over 3 months in stock).', text)
        self.assertIn('0 at Amazon, out of stock.', text)

    def test_heads_up_when_every_free_carton_is_already_going(self):
        _s, _b, text = self.email()
        self.assertIn(f'{BASE} sells about 320 a month and has about 6 days left at Amazon. '
                      'This sends every free carton at Transcal (16). The next 720 arrive May 19, 2027.', text)
        _s, _b, text = self.email(meta_for=lambda b: {})
        self.assertIn('Nothing more is on order.', text)

    def test_short_stock_goes_in_the_leftover_shipment(self):
        parts = [{'kind': 'free', 'placement_fee': 0, 'shipping': 30.0,
                  'fcs': [{'fc': 'TST1', 'city': 'TESTVILLE', 'state': 'CA', 'cartons': 10, 'units': 360}]},
                 {'kind': 'leftovers', 'placement_fee': 25.0, 'shipping': 10.0,
                  'fcs': [{'fc': 'TST2', 'city': 'OTHERTON', 'state': 'NV', 'cartons': 4, 'units': 144}]}]
        _s, body, text = self.email(single_m=144, parts=parts)      # only 4 single M cartons free
        for part in ('Total: 14 cartons, 504 units, 1 style, from Transcal, in 2 shipments',
                     'Shipment 1: 10 cartons, 360 units. No placement fee.',
                     'Shipment 2: 4 cartons, 144 units. These sizes are out or about to run out at Amazon, and there '
                     'are not 5 identical cartons of each to send, so Amazon charges a placement fee.',
                     'Cost: UPS $10.00 + placement fee $25.00 = $35.00, $0.24 a unit.',
                     'Amazon warehouse: TST2 in Otherton, NV: 4 cartons',
                     'Shipment 2: leftovers, with a placement fee:\n'
                     f'{BASE} (Testbrand, White Solid): by size: M 4. 4 cartons, 144 units.',
                     'NO LEFTOVERS to send only shipment 1, with no placement fee.'):
            self.assertIn(part, text)
        self.assertIn('<b>Shipment 1: no placement fee</b>', body)
        self.assertNotIn('Waiting for a later shipment', text)
        held = [{'base': 'AMZZ1', 'what': 'XL', 'why': 'x'}, {'base': 'AMZZ1', 'what': 'S', 'why': 'x'},
                {'base': 'AMZZ1', 'what': 'prepacks', 'why': 'y'}, {'base': 'AMZZ2', 'what': 'M', 'why': 'x'},
                {'base': 'AMZZ3', 'what': 'L', 'why': 'only 4 free at Transcal'},
                {'base': 'AMZZ3', 'what': 'S', 'why': 'only 2 free at Transcal'},
                {'base': 'AMZZ4', 'what': 'prepacks', 'why': 'only 3 free at Transcal'}]
        self.assertEqual(['AMZZ1 sizes S and XL: x.', 'AMZZ1 prepacks: y.', 'AMZZ2 size M: x.',
                          'AMZZ3: only S 2 and L 4 cartons free at Transcal.',
                          'AMZZ4 prepacks: only 3 free at Transcal.'], M.waiting_lines({'held': held}))

    def test_confirmed_cartons_point_at_amazons_product_sizes(self):
        warnings = ['FBA_INB_0166: WARNING: Box minimum cubic volume does not meet the expected minimum cubic inch '
                    '5369.87. [boxId: P1 - B3]']
        notes = M.amazon_notes(warnings, {'P1 - B3': 'AMZZSU901SLS'}, lambda style: '24x18x9', cartons_confirmed=True)
        self.assertIn("so Amazon's product sizes for these SKUs look too big", notes[0])
        self.assertNotIn('Tell me the real carton size', notes[0])

    def test_notes_from_two_plans_are_said_once(self):
        w = lambda b: f'FBA_INB_0166: WARNING: Box minimum cubic volume does not meet the expected minimum cubic inch 5369.87. [boxId: P1 - {b}]'
        notes = M.amazon_notes([w('B1'), w('B2')], {'P1 - B1': 'AMZZ1', 'P1 - B2': 'AMZZ1'}, None, True,
                               more=[([w('B1')], {'P1 - B1': 'AMZZ2'})])
        self.assertEqual(1, len(notes))
        self.assertIn('AMZZ1 (2 cartons', notes[0])
        self.assertIn('AMZZ2 (1 carton', notes[0])

    def test_amazons_reason_reads_plainly(self):
        import amazon_inbound as I
        err = I.InboundError('create the plan', 'FBA_INB_0128: ERROR: You already have high days of supply for this ASIN.')
        self.assertEqual('You already have high days of supply for this ASIN.', M.amazon_reason(err))

    def test_restocked_sizes_are_named(self):
        plan = {'restocks': [{'base': 'AMZZ1', 'size': 'LT'}, {'base': 'AMZZ1', 'size': 'M'}, {'base': 'AMZZ2', 'size': 'S'}]}
        self.assertEqual('Restocks sizes that ran out. Amazon lists them as Inactive until the stock arrives: '
                         'AMZZ1 M, LT; AMZZ2 S.', M.restock_line(plan))
        self.assertEqual('', M.restock_line({}))

    def test_html_is_escaped(self):
        _s, body, _t = self.email(meta_for=lambda b: {'brand': 'A&B <x>'})
        self.assertIn('A&amp;B &lt;x&gt;', body)

    def test_a_preview_has_no_warehouse_or_cost(self):
        _s, _b, text = M.proposal_email(sample_plan(), date(2026, 11, 23), extra=['Preview only.'])
        self.assertNotIn('Cost:', text)
        self.assertTrue(text.split('\n')[2].startswith('Preview only.'))


class AmazonNotesTests(unittest.TestCase):

    def test_small_box_warnings_become_one_sentence_and_noise_goes(self):
        warnings = ['FBA_INB_0166: WARNING: Box minimum cubic volume does not meet the expected minimum cubic inch '
                    f'4862.75. [boxId: P1 - B{n}]' for n in (3, 4, 5)]
        warnings += ['FBA_INB_0166: WARNING: Box minimum cubic volume does not meet the expected minimum cubic inch '
                     '5369.87. [boxId: P1 - B9]',
                     'BadRequest: WARNING: Since pallet and freight info has not been provided, we may not be able to '
                     'produce PCP-LTL options as part of GenerateTransportationOptions for the following shipment IDs: [sh1]',
                     'W1: WARNING: something new', 'W1: WARNING: something new']
        names = {'P1 - B3': 'AMZZPC407SLB', 'P1 - B4': 'AMZZPC407SLB', 'P1 - B5': 'AMZZPC407SLB', 'P1 - B9': 'AMZZPC405SLB'}
        notes = M.amazon_notes(warnings, names, lambda style: '24x18x9')
        self.assertEqual(2, len(notes))
        self.assertEqual('Amazon thinks some cartons are too small for what is inside: AMZZPC407SLB (3 cartons, Amazon '
                         'expects at least 4,863 cubic inches, sent as 24x18x9); AMZZPC405SLB (1 carton, Amazon expects at '
                         'least 5,370 cubic inches, sent as 24x18x9). Tell me the real carton size for these styles.', notes[0])
        self.assertEqual('Amazon note: something new (2 times)', notes[1])
        self.assertEqual([], M.amazon_notes([]))


class FailureEmailTests(unittest.TestCase):

    def test_amazons_own_words_without_the_http_wrapper(self):
        err = ('createInboundPlan: HTTP 400 BadRequest (ERROR: AMZZSU195SLP-S-FBA requires prepOwner but NONE was '
               'assigned. Accepted values: [AMAZON, SELLER])')
        subject, body, text = M.failure_email(sample_plan(), date(2026, 11, 30), err, 'A1130a')
        self.assertEqual('Amazon shipment could not be set up [ref A1130a]', subject)
        self.assertIn('What Amazon said: AMZZSU195SLP-S-FBA requires prepOwner but NONE was assigned.', text)
        self.assertNotIn('HTTP 400', text)
        self.assertIn('nothing was created at Amazon and nothing was sent', text)
        self.assertNotIn('try again on the next run', text)
        self.assertIn('<b>What Amazon said:</b>', body)

    def test_a_rule_refusal_says_so(self):
        import amazon_inbound as I
        err = I.RuleError('placement options', 'Amazon offered no placement without a fee. The cheapest was $61.20 '
                                               'for 1 warehouse')
        _subject, body, text = M.failure_email(sample_plan(), date(2026, 12, 1), err, 'A1201a')
        self.assertIn('keeps your rules (UPS only and a $0 placement fee), so nothing was set up', text)
        self.assertIn('Why: Amazon offered no placement without a fee. The cheapest was $61.20 for 1 warehouse', text)
        self.assertNotIn('placement options:', text)


class PantsTests(unittest.TestCase):
    # Dec 22 2026: pants are sized by waist and inseam and a carton is one full run of 14 sizes
    RUN_TEXT = ('30/28 2, 30/30 3, 30/32 3, 32/28 2, 32/30 3, 32/32 4, 34/28 2, 34/30 3, 34/32 5, 36/28 1, '
                '36/30 2, 36/32 3, 38/30 1, 38/32 2')

    def plan(self):
        from tests.test_amazon_planner import PANTS, PANTS_RUN, pants_listings
        return P.plan_shipment(pants_listings(), [P.StockRow(PANTS, 2016, 0)], lambda b: PANTS_RUN, {'launch': {PANTS: 5}})

    def test_the_email_spells_out_the_run(self):
        from tests.test_amazon_planner import PANTS
        plan = self.plan()
        self.assertEqual(f'5 prepacks ({self.RUN_TEXT})', M.packed_as(plan['styles'][0]))
        subject, body, text = M.proposal_email(plan, datetime(2026, 12, 22, 9, 0), ref='PREVIEW',
                                               meta_for=lambda b: {'brand': 'Testbrand', 'color': 'Black'})
        self.assertIn('5 cartons, 180 units (12/22)', subject)
        self.assertIn(f'{PANTS} (Testbrand, Black): 5 prepacks ({self.RUN_TEXT}). 5 cartons, 180 units.', text)
        self.assertIn(self.RUN_TEXT, body)
        self.assertNotIn('30282', text + body)                           # never a size with its count glued on
        self.assertNotIn('\u2014', text + body)

    def test_the_sku_list_has_one_row_per_size(self):
        import openpyxl
        from tests.test_amazon_planner import PANTS, PANTS_RUN, pants_sku
        ws = openpyxl.load_workbook(io.BytesIO(M.sku_list_xlsx(self.plan()))).active
        col = {name: i for i, name in enumerate(M.COLUMNS)}
        rows = [[c.value for c in r] for r in ws.iter_rows(min_row=2)]
        body, total = rows[:-1], rows[-1]
        self.assertEqual(list(PANTS_RUN), [r[col['Size']] for r in body])            # 14 sizes, waist then inseam
        self.assertEqual([pants_sku(s) for s in PANTS_RUN], [r[col['Amazon SKU']] for r in body])
        self.assertEqual([5 * q for q in PANTS_RUN.values()], [r[col['Qty Selected']] for r in body])
        self.assertEqual((PANTS, f'prepack of 36 ({self.RUN_TEXT})', 5),
                         (body[0][col['Warehouse SKU']], body[0][col['Packed as']], body[0][col['# of box']]))
        self.assertTrue(all(r[col['# of box']] is None and r[col['Warehouse SKU']] is None for r in body[1:]))
        self.assertEqual(['Total', 180, 5], [total[0], total[col['Qty Selected']], total[col['# of box']]])

    def test_waiting_and_restock_lines_name_pants_sizes(self):
        from tests.test_amazon_planner import PANTS
        plan = self.plan()
        self.assertEqual(f'New listing getting its first stock: {PANTS}. Amazon lists it as Inactive until the '
                         'stock arrives.', M.launch_line(plan))
        self.assertEqual('', M.restock_line(plan))                       # nothing ran out: it never had stock
        ran_out = {'restocks': [{'base': PANTS, 'size': s} for s in ('32/30', '38/32', '30/28')]}
        self.assertTrue(M.restock_line(ran_out).endswith(f': {PANTS} 30/28, 32/30, 38/32.'))
        held = {'held': [{'base': PANTS, 'what': '32/30', 'cartons': 2, 'why': 'only 2 free at Transcal'},
                         {'base': PANTS, 'what': '30/28', 'cartons': 1, 'why': 'only 4 free at Transcal'}]}
        self.assertEqual([f'{PANTS}: only 30/28 4 and 32/30 2 cartons free at Transcal.'], M.waiting_lines(held))


class NewListingTests(unittest.TestCase):
    # David, Dec 22 2026: the heads-up said "Restocks sizes that ran out" for brand-new listings and
    # listed every size of each. A new listing getting its first stock reads as a launch.
    NEW, NEW2 = 'AMZZPK903SSS', 'AMZZPK904SSS'
    RUN = {'S': 4, 'M': 12, 'L': 12, 'XL': 8}

    def new(self, base, sold=0, available=0):
        return [P.Listing(f'{base}-{s}', f'B0ZZ{base[6:9]}{s}', 'B0ZZPARENT', available, 0, sold, False) for s in self.RUN]

    def plan(self, lst, stock, **launch):
        return P.plan_shipment(lst, stock, lambda b: SLIM if b == BASE else self.RUN, {'launch': launch})

    def test_a_new_listing_reads_as_a_launch_not_a_restock(self):
        plan = self.plan(self.new(self.NEW), [P.StockRow(self.NEW, 36 * 28, 0)], **{self.NEW: 5})
        line = f'New listing getting its first stock: {self.NEW}. Amazon lists it as Inactive until the stock arrives.'
        self.assertEqual(line, M.launch_line(plan))
        self.assertEqual('', M.restock_line(plan))
        _subject, body, text = M.proposal_email(plan, date(2026, 12, 22), ref='PREVIEW')
        self.assertIn(f'Heads-up:\n- {line}', text)
        self.assertIn(line, body)
        self.assertNotIn('ran out', text + body)

    def test_new_listings_and_sizes_that_ran_out_each_get_their_own_line(self):
        ran_out = [x._replace(available=0, active=False) if x.sku == f'{BASE}-M-FBA' else x for x in listings()]
        lst = ran_out + self.new(self.NEW) + self.new(self.NEW2)
        stock = [P.StockRow(BASE, 360, 0), P.StockRow(self.NEW, 36 * 28, 0), P.StockRow(self.NEW2, 36 * 28, 0)]
        plan = self.plan(lst, stock, **{self.NEW: 5, self.NEW2: 5})
        self.assertEqual(f'New listings getting their first stock: {self.NEW} and {self.NEW2}. Amazon lists them as '
                         'Inactive until the stock arrives.', M.launch_line(plan))
        self.assertEqual('Restocks sizes that ran out. Amazon lists them as Inactive until the stock arrives: '
                         f'{BASE} M.', M.restock_line(plan))
        _subject, _body, text = M.proposal_email(plan, date(2026, 12, 22))
        heads = text.split('Heads-up:\n')[1].split('\n\n')[0].split('\n')
        self.assertTrue(heads[0].startswith('- New listings getting their first stock: '))
        self.assertTrue(heads[1].startswith('- Restocks sizes that ran out.'))

    def test_a_launch_style_that_has_sold_did_run_out(self):
        # still on its launch quantity (under 10 sold in 30 days), but it has sold: its empty sizes ran out
        plan = self.plan(self.new(self.NEW, sold=2), [P.StockRow(self.NEW, 36 * 28, 0)], **{self.NEW: 5})
        self.assertEqual('LAUNCH', plan['styles'][0]['tier'])
        self.assertEqual('', M.launch_line(plan))
        self.assertTrue(M.restock_line(plan).endswith(f': {self.NEW} S, M, L, XL.'))

    def test_a_plan_with_no_style_details_reads_as_before(self):
        plan = {'restocks': [{'base': 'AMZZ1', 'size': 'M'}]}
        self.assertEqual('', M.launch_line(plan))
        self.assertTrue(M.restock_line(plan).endswith(': AMZZ1 M.'))
        self.assertEqual('', M.launch_line({}))


if __name__ == '__main__':
    unittest.main()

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


def sample_plan():
    stock = [P.StockRow(BASE, 360, 0), P.StockRow(f'{BASE}-1515.53233', 144, 0)]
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
        self.assertEqual(['Total', 504, 14], [total[0], total[col['Qty Selected']], total[col['# of box']]])
        single = [r for r in body if r[col['Warehouse SKU']] == f'{BASE}-1515.53233'][0]
        self.assertEqual('36 of size M', single[col['Packed as']])
        self.assertEqual([144, 4, 10, 100, 3], single[col['Qty Selected']:col['Days left'] + 1])
        self.assertTrue(any(str(m) == 'A3:A7' or str(m).startswith('A2:') for m in ws.merged_cells.ranges))

    def test_filename(self):
        self.assertEqual('Amazon SKU List 11.23.xlsx', M.sku_list_filename(date(2026, 11, 23)))


class EmailTests(unittest.TestCase):

    def email(self, **kw):
        args = dict(fcs=[{'fc': 'TST1', 'city': 'TESTVILLE', 'state': 'ca', 'cartons': 14, 'units': 504}],
                    costs={'placement_fee': 10, 'shipping': 40.5, 'choices': [
                        {'shipments': 1, 'fee': 100.0, 'ups': 30.0, 'total': 130.0, 'chosen': False},
                        {'shipments': 2, 'fee': 10.0, 'ups': 40.5, 'total': 50.5, 'chosen': True}]},
                    meta_for=META.get, cartons_line='24x18x9 in, 22 lb.',
                    expires=datetime(2026, 11, 26, 13, 0))
        args.update(kw)
        return M.proposal_email(sample_plan(), date(2026, 11, 23), **args)

    def test_subject_summary_table_and_how_to_answer(self):
        subject, body, text = self.email()
        self.assertEqual('Amazon shipment for your OK: 14 cartons, 504 units (11/23)', subject)
        self.assertIn('Nothing has been sent yet.', text)
        self.assertIn('Amazon warehouse: TST1 in Testville, CA: 14 cartons, 504 units', text)
        self.assertIn('Cost: placement fee $10.00 + UPS $40.50 = $50.50 ($0.10 a unit)', text)
        self.assertIn('Other choices: 1 warehouse: $100.00 + UPS $30.00 = $130.00. The agent picks the cheapest total.', text)
        self.assertIn(f'{BASE} (Testbrand, White Solid): 10 prepacks (S4 M8 MT4 L4 LT8 XL8) + by size: M 4. '
                      '14 cartons, 504 units.', text)
        self.assertIn('YES to send it.', text)
        self.assertIn(f'"drop {BASE}"', text)                       # examples come from this shipment
        self.assertIn(f'"only 13 cartons of {BASE}"', text)
        self.assertIn('If there is no answer by Thursday, November 26, the draft is cancelled', text)
        self.assertNotIn('PENDING', text)
        for part in (subject, body, text):
            self.assertNotIn('—', part)                        # David: never em dashes
        self.assertIn('<table', body)

    def test_heads_up_when_every_free_carton_is_already_going(self):
        _s, _b, text = self.email()
        self.assertIn(f'{BASE} sells about 320 a month and has about 6 days left at Amazon. '
                      'This sends every free carton at Transcal (14). The next 720 arrive May 19, 2027.', text)
        _s, _b, text = self.email(meta_for=lambda b: {})
        self.assertIn('Nothing more is on order.', text)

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


if __name__ == '__main__':
    unittest.main()

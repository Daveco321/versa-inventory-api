"""amazon_pick_ticket.py: the Transcal pick ticket for Amazon shipments, in Transcal's
order-import layout. Synthetic styles, shipments and addresses only."""
import io
import os
import sys
import unittest
from datetime import date

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_pick_ticket as T  # noqa: E402

ADDR_1 = T.Address('100 Test Road', '', 'Testville', 'NJ', '07001')
ADDR_2 = T.Address('200 Sample Ave', 'Dock 4', 'Exampleton', 'CA', '90001')
PREPACK = {'AMZZST906SLS-S': 4, 'AMZZST906SLS-M': 8, 'AMZZST906SLS-MT': 4,
           'AMZZST906SLS-L': 4, 'AMZZST906SLS-LT': 8, 'AMZZST906SLS-XL': 8}


def two_shipments(expected=(None, None)):
    s1 = T.Shipment('FBATEST0001', 'TST1', ADDR_1, [
        T.Carton('AMZZSU903SLS-1515.53233', {'AMZZSU903SLS-M-FBA': 36}),
        T.Carton('AMZZLC904SSS', {'AMZZLC904SSS-S': 4, 'AMZZLC904SSS-M': 12, 'AMZZLC904SSS-L': 12, 'AMZZLC904SSS-XL': 8}),
        T.Carton('AMZZSU903SLS-1515.53233', {'AMZZSU903SLS-M-FBA': 36}),
        T.Carton('AMZZLC904SSS', {'AMZZLC904SSS-XL': 8, 'AMZZLC904SSS-L': 12, 'AMZZLC904SSS-M': 12, 'AMZZLC904SSS-S': 4}),
    ], expected_units=expected[0])
    s2 = T.Shipment('FBATEST0002', 'TST2', ADDR_2, [
        T.Carton('AMZZST906SLS', PREPACK),
        T.Carton('AMZZLC904SSS-M', {'AMZZLC904SSS-M': 36}),
    ], expected_units=expected[1])
    return [s1, s2]


class RowTests(unittest.TestCase):

    def test_rows_blocks_letters_and_order(self):
        rows = T.ticket_rows(two_shipments())
        self.assertEqual(5, len(rows))
        self.assertIsNone(rows[2])                                   # blank row between shipments
        self.assertEqual(['AMZZLC904SSS', 'AMZZSU903SLS-1515.53233'], [r['X'] for r in rows[:2]])
        self.assertEqual({'FBATEST0001-A'}, {r['A'] for r in rows[:2]} | {r['B'] for r in rows[:2]})
        self.assertEqual({'FBATEST0002-B'}, {r['A'] for r in rows[3:]})
        self.assertEqual([72, 72, 36, 36], [r['Y'] for r in rows if r])
        self.assertTrue(all(r['C'] == 'UPS' for r in rows if r))
        self.assertEqual(('TST1', '100 Test Road', None, 'Testville', 'NJ', '07001'),
                         tuple(rows[0][k] for k in 'KLMNOP'))
        self.assertEqual('Dock 4', rows[3]['M'])

    def test_notes_say_what_is_inside(self):
        rows = [r for r in T.ticket_rows(two_shipments()) if r]
        self.assertEqual('Amazon SKUs AMZZLC904SSS-S 8 / AMZZLC904SSS-M 24 / AMZZLC904SSS-L 24 / AMZZLC904SSS-XL 16'
                         ' - warehouse SKU is the style, packed in 36pc prepack cartons (S4/M12/L12/XL8) - 2 cartons',
                         rows[0]['I'])
        self.assertEqual('Amazon SKU AMZZSU903SLS-M-FBA (size M) - warehouse SKU differs - packed by size,'
                         ' 36pc per carton (2 cartons)', rows[1]['I'])
        # shipment 2: alphabetical by warehouse SKU, so the LC single-size row comes before the ST prepack
        self.assertEqual('Amazon SKU AMZZLC904SSS-M (size M) - packed by size, 36pc per carton (1 cartons)', rows[2]['I'])
        self.assertIn('(S4/M8/MT4/L4/LT8/XL8) - 1 cartons', rows[3]['I'])

    def test_units_must_match_amazon(self):
        T.ticket_rows(two_shipments(expected=(144, 72)))
        with self.assertRaises(T.TicketError):
            T.ticket_rows(two_shipments(expected=(144, 108)))

    def test_bad_input_is_refused(self):
        with self.assertRaises(T.TicketError):
            T.Carton('AMZZSU903SLS', {})
        with self.assertRaises(T.TicketError):
            T.Carton('AMZZSU903SLS', {'AMZZSU903SLS-M': 0})
        with self.assertRaises(T.TicketError):
            T.Shipment('FBATEST0003', 'TST3', T.Address('', '', 'Testville', 'NJ', '07001'),
                       [T.Carton('AMZZLC904SSS-M', {'AMZZLC904SSS-M': 36})])
        with self.assertRaises(T.TicketError):
            T.Shipment('FBATEST0003', 'TST3', ADDR_1, [])


class WorkbookTests(unittest.TestCase):

    def test_written_into_the_transcal_template(self):
        import openpyxl
        data = T.build_ticket(two_shipments())
        wb = openpyxl.load_workbook(io.BytesIO(data))
        self.assertEqual(['Order Import Template', 'Instructions', 'Country Values', 'State Values'], wb.sheetnames)
        ws = wb['Order Import Template']
        self.assertEqual('SKU', ws['X2'].value)
        self.assertEqual('Quantity', ws['Y2'].value)
        self.assertEqual('FBATEST0001-A', ws['A3'].value)
        self.assertEqual('AMZZLC904SSS', ws['X3'].value)
        self.assertEqual(72, ws['Y3'].value)
        self.assertEqual('07001', ws['P3'].value)                   # leading zero kept
        self.assertEqual('@', ws['P3'].number_format)
        self.assertIsNone(ws['A5'].value)                            # blank row
        self.assertEqual('FBATEST0002-B', ws['A6'].value)
        self.assertEqual(7, ws.max_row)

    def test_filename(self):
        self.assertEqual('Transcal Pick Ticket 11.23 - Amazon (2 FBA).xlsx',
                         T.ticket_filename(date(2026, 11, 23), 'Amazon (2 FBA)'))
        self.assertEqual('Transcal Pick Ticket 1.5 - Amazon.xlsx', T.ticket_filename(date(2027, 1, 5), 'Ama/zon'))


class PantsTests(unittest.TestCase):
    # Dec 22 2026: pants. Transcal holds the style only (prepack cartons, one full size run each);
    # Amazon's seller SKUs write the waist and inseam as four digits.
    RUN = {'3028': 2, '3030': 3, '3032': 3, '3228': 2, '3230': 3, '3232': 4, '3428': 2, '3430': 3, '3432': 5,
           '3628': 1, '3630': 2, '3632': 3, '3830': 1, '3832': 2}
    STYLE = 'AMZZPPP01SRS'

    def cartons(self, n=5):
        contents = {f'{self.STYLE}-{code}': q for code, q in reversed(list(self.RUN.items()))}   # any order in
        return [T.Carton(self.STYLE, contents) for _ in range(n)]

    def test_one_row_for_the_style_with_the_run_spelled_out(self):
        (row,) = T.ticket_rows([T.Shipment('FBATEST0009', 'TST9', ADDR_1, self.cartons(), expected_units=180)])
        self.assertEqual((self.STYLE, 180, 'UPS', 'TST9'), (row['X'], row['Y'], row['C'], row['K']))
        note = row['I']
        self.assertTrue(note.startswith(f'Amazon SKUs {self.STYLE}-3028 10 / {self.STYLE}-3030 15 / {self.STYLE}-3032 15 / '
                                        f'{self.STYLE}-3228 10 / '))            # waist, then inseam
        self.assertTrue(note.endswith(
            ' - warehouse SKU is the style, packed in 36pc prepack cartons (30/28 2, 30/30 3, 30/32 3, 32/28 2, '
            '32/30 3, 32/32 4, 34/28 2, 34/30 3, 34/32 5, 36/28 1, 36/30 2, 36/32 3, 38/30 1, 38/32 2) - 5 cartons'))
        self.assertEqual(14, note.count(f'{self.STYLE}-'))
        self.assertTrue(all(c.is_prepack and c.units == 36 for c in self.cartons()))

    def test_a_carton_of_one_pants_size_names_it(self):
        sized = f'{self.STYLE}-3230'
        (row,) = T.ticket_rows([T.Shipment('FBATEST0009', 'TST9', ADDR_1,
                                           [T.Carton(sized, {sized: 36}) for _ in range(5)])])
        self.assertEqual((sized, 180), (row['X'], row['Y']))
        self.assertEqual(f'Amazon SKU {sized} (size 32/30) - packed by size, 36pc per carton (5 cartons)', row['I'])

    def test_shirt_notes_read_as_before(self):
        rows = T.ticket_rows(two_shipments())
        self.assertIn('packed in 36pc prepack cartons (S4/M12/L12/XL8) - 2 cartons', rows[0]['I'])
        self.assertIn('(S4/M8/MT4/L4/LT8/XL8) - 1 cartons', [r for r in rows if r and r['X'] == 'AMZZST906SLS'][0]['I'])

    def test_the_workbook_takes_a_pants_ticket(self):
        import openpyxl
        data = T.build_ticket([T.Shipment('FBATEST0009', 'TST9', ADDR_1, self.cartons(), expected_units=180)])
        ws = openpyxl.load_workbook(io.BytesIO(data))['Order Import Template']
        self.assertEqual((self.STYLE, 180), (ws['X3'].value, ws['Y3'].value))
        self.assertIn('30/28 2, 30/30 3', ws['I3'].value)


if __name__ == '__main__':
    unittest.main()

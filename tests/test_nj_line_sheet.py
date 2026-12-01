"""NJ warehouse line sheets and "NJ only when asked" on the mailbox (David, Dec 1 2026).

"can you train ATS@versa-docs.com email to be able to fill out NJ warehouse requests in this
format? Like showing the sizes in NJ and prepack ... i want it to only give NJ when NJ is
specifically requested". The format is the Von Dutch NJ line sheet of Dec 1 2026; the expected
cell texts below are that sheet's own. Synthetic feeds; no test touches the network.

Run: python -B -m unittest tests.test_nj_line_sheet
"""
import io
import os
import sys
import unittest

import openpyxl

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import nj_line_sheet as N  # noqa: E402

VD_TT_SCALE = ('Prepack, 36 pcs per carton\nS x6, M x12, L x12, XL x6\n'
               '(worked out: each style came in S 36, M 72, L 72, XL 36)')


def lines(base, sep, sizes):
    return [(s, f'{base}{sep}{s}', n) for s, n in sizes]


class Sizes(unittest.TestCase):
    def test_size_label(self):
        self.assertEqual(N.size_label('TTVDAW003PSD-L', 'TTVDAW003PSD'), 'L')
        self.assertEqual(N.size_label('NOVDTS056PSP S', 'NOVDTS056PSP'), 'S')
        self.assertEqual(N.size_label('MCNMPP401SLS 15-15.5 32', 'MCNMPP401SLS'), '15-15.5 32')
        self.assertEqual(N.size_label('AMNASU371SLP-S-FBA', 'AMNASU371SLP'), 'S-FBA')
        self.assertEqual(N.size_label('NAU-008BLACK-18B', 'NAU-008BLACK-18B'), '')

    def test_size_order(self):
        key = N.size_sort_key
        self.assertEqual(sorted(['XL', 'S', 'L', 'M'], key=key), ['S', 'M', 'L', 'XL'])
        self.assertEqual(sorted(['M', 'S-FBA', 'S'], key=key), ['S', 'S-FBA', 'M'])
        self.assertEqual(sorted(['16-16.5 32/33', '15-15.5 34/35', '15-15.5 32/33'], key=key),
                         ['15-15.5 32/33', '15-15.5 34/35', '16-16.5 32/33'])
        self.assertEqual(sorted(['XL LONG', 'L SHORT', 'L'], key=key)[0], 'L')

    def test_whole_never_turns_unreadable_into_zero(self):
        self.assertEqual(N.whole('1,420'), 1420)
        self.assertEqual(N.whole(36), 36)
        self.assertEqual(N.whole(12.0), 12)
        self.assertIsNone(N.whole(''))
        self.assertIsNone(N.whole('n/a'))
        self.assertIsNone(N.whole(2.5))


class ThreePLFile(unittest.TestCase):
    HDR = ('Item', 'Style', 'Color', 'Description', 'Alt Item 1', 'Alt Item 2', 'Item Class',
           'Default Cfg', 'On Hand', 'On Hold', 'Open Order Units', 'Available', 'Open Orders')

    def test_reads_the_daily_file(self):
        rows = [self.HDR,
                ('TTVDTS048PSP-M', 'TTVDTS048P', 'BLACK/GREE', 'VON DUTCH', 'ASSORT', None, 'MENS SHIRTS',
                 '36', 34, 0, 2, 32, 1),
                ('NOVDTS056PSP S', 'NOVDTS056P', 'BEIGE', 'VON DUTCH', '5063672012080', None, 'MENS SHIRTS',
                 '12', '1,212', 0, 0, '1,212', 0),
                (None,)]
        got = N.parse_3pl_rows(rows)
        self.assertEqual(got['TTVDTS048PSP-M'], {'cfg': 36, 'alt': 'ASSORT', 'on_hand': 34,
                                                 'open_units': 2, 'available': 32})
        self.assertEqual(got['NOVDTS056PSP S']['on_hand'], 1212)
        self.assertEqual(len(got), 2)

    def test_reads_the_old_csv_names_too(self):
        got = N.parse_3pl_rows([('ITEM_ID', 'PIECES_ONHAND', 'DESCRIPTION', 'ALT_ITEM_ID1', 'ITEM_CLASS',
                                 'DEFAULT_CFG'),
                                ('BONAU001CF', '5', 'NAUTICA', 'ASSORTED', 'MENS SHIRTS', '18')])
        self.assertEqual(got['BONAU001CF'], {'cfg': 18, 'alt': 'ASSORTED', 'on_hand': 5})

    def test_a_file_without_the_pack_columns_is_refused(self):
        with self.assertRaises(ValueError):
            N.parse_3pl_rows([('Item', 'On Hand'), ('X', 1)])

    def test_reads_a_real_workbook(self):
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(self.HDR)
        ws.append(('TTVDAW003PSD-L', 'TTVDAW003P', 'CAMO', 'VON DUTCH', 'ASSORT', None, 'MENS SHIRTS',
                   '36', 72, 0, 0, 72, 0))
        buf = io.BytesIO()
        wb.save(buf)
        self.assertEqual(N.parse_3pl_workbook(buf.getvalue())['TTVDAW003PSD-L']['cfg'], 36)


class SizeScale(unittest.TestCase):
    def test_von_dutch_tt_prepack_reads_like_the_dec_1_sheet(self):
        ls = lines('TTVDTS075PSP', '-', [('S', 35), ('M', 68), ('L', 66), ('XL', 33)])
        pack = {sku: {'cfg': 36, 'alt': 'ASSORT'} for _l, sku, _n in ls}
        self.assertEqual(N.size_scale('TTVDTS075PSP', ls, pack), VD_TT_SCALE)

    def test_by_size(self):
        ls = lines('NOVDTS056PSP', ' ', [('S', 12), ('M', 33)])
        pack = {sku: {'cfg': 12, 'alt': '5063672012080'} for _l, sku, _n in ls}
        self.assertEqual(N.size_scale('NOVDTS056PSP', ls, pack), 'By size, 12 pcs per carton')

    def test_a_bare_prepack_counts_packs_and_a_known_scale_prints(self):
        ls = [('', 'BONAU001CF', 5)] + lines('BONAU001CF', ' ', [('16-16.5 32', 1323)])
        pack = {'BONAU001CF': {'cfg': 18, 'alt': 'ASSORTED'},
                'BONAU001CF 16-16.5 32': {'cfg': 18, 'alt': '012345678905'}}
        self.assertEqual(N.size_scale('BONAU001CF', ls, pack),
                         'Prepack 18F, 18 pcs per carton\n5 pcs on hand, less than one pack\n'
                         '32/33: 15-15.5 x1, 16-16.5 x3, 17-17.5 x2\n'
                         '34/35: 16-16.5 x3, 17-17.5 x4, 18-18.5 x5\n'
                         '(Banks, NJ Nautica sheet 4-18-25)\n'
                         'By size, 18 pcs per carton (1,323 pcs)')

    def test_a_bare_item_under_a_known_pack_code_is_a_prepack(self):
        """BONASU460RFP carries a UPC at the 3PL, yet it is Banks's 18F pack (the Nov 10 sheet)."""
        ls = [('', 'BONASU460RFP', 648)] + lines('BONASU460RFP', ' ', [('15-15.5 32', 107), ('17-17.5 32', 54)])
        pack = {'BONASU460RFP': {'cfg': 18, 'alt': '6465468203600'},
                'BONASU460RFP 15-15.5 32': {'cfg': 18, 'alt': '5056567373496'},
                'BONASU460RFP 17-17.5 32': {'cfg': 18, 'alt': '5056567373526'}}
        self.assertEqual(N.size_scale('BONASU460RFP', ls, pack),
                         'Prepack 18F, 18 pcs per carton\n648 pcs = 36 packs\n'
                         '32/33: 15-15.5 x1, 16-16.5 x3, 17-17.5 x2\n34/35: 16-16.5 x3, 17-17.5 x4, 18-18.5 x5\n'
                         '(Banks, NJ Nautica sheet 4-18-25)\nBy size, 18 pcs per carton (161 pcs)')
        self.assertEqual(N.sizes_text(ls, pack, 'BONASU460RFP').split('\n')[0], 'Prepack: 648')
        self.assertEqual(N.display_size('', {'alt': '1'}, 'ZZNASU001SLS'), 'One size')

    def test_an_unknown_prepack_says_so(self):
        ls = [('', 'PBDKST102SLS', 14)]
        pack = {'PBDKST102SLS': {'cfg': 14, 'alt': 'ASSORT'}}
        self.assertEqual(N.size_scale('PBDKST102SLS', ls, pack),
                         'Prepack, 14 pcs per carton\n14 pcs = 1 pack\nSize scale not on file')
        pack = {'PBDKST001SLS': {'cfg': 36, 'alt': 'ASSORT'}}
        self.assertEqual(N.size_scale('PBDKST001SLS', [('', 'PBDKST001SLS', 80)], pack).split('\n')[1],
                         '80 pcs = 2 packs + 8 pcs')

    def test_mixed_cartons_name_the_odd_sizes(self):
        ls = lines('NAU-008-BLACK', ' ', [('15-15.5 32', 9), ('16-16.5 32', 400)])
        pack = {'NAU-008-BLACK 15-15.5 32': {'cfg': 18, 'alt': '1'},
                'NAU-008-BLACK 16-16.5 32': {'cfg': 24, 'alt': '2'}}
        self.assertEqual(N.size_scale('NAU-008-BLACK', ls, pack),
                         'By size, 24 pcs per carton\n18 pcs per carton on 15-15.5 32')

    def test_email_notes_follow(self):
        ls = lines('KHGBWS002SLS', ' ', [('15-15.5 32', 16)])
        pack = {ls[0][1]: {'cfg': 16, 'alt': '1'}}
        self.assertEqual(N.size_scale('KHGBWS002SLS', ls, pack),
                         'By size, 16 pcs per carton\n'
                         'Email: Banks ordered these 18 to a carton, one size per carton (10-7-25)')

    def test_without_the_3pl_file_only_known_facts_print(self):
        ls = lines('TTVDTS076PSP', '-', [('S', 33)])
        self.assertEqual(N.size_scale('TTVDTS076PSP', ls, {}),
                         'Prepack\nS x6, M x12, L x12, XL x6\n'
                         '(worked out: each style came in S 36, M 72, L 72, XL 36)')
        self.assertEqual(N.size_scale('NOVDTS074PSP', lines('NOVDTS074PSP', ' ', [('S', 9)]), {}), '')

    def test_short_form(self):
        self.assertEqual(N.size_scale_short(VD_TT_SCALE), 'Prepack, 36 pcs per carton\nS x6, M x12, L x12, XL x6')
        self.assertEqual(N.size_scale_short('By size, 12 pcs per carton'), 'By size, 12 pcs per carton')
        self.assertEqual(N.size_scale_short('Prepack 18F, 18 pcs per carton\n648 pcs = 36 packs\n32/33: x'),
                         'Prepack 18F, 18 pcs per carton')


class Notes(unittest.TestCase):
    def test_sizes_that_are_gone(self):
        self.assertEqual(N.style_notes(lines('TTVDTS048PSP', '-', [('S', 17), ('M', 32)])), 'No L or XL left.')
        self.assertEqual(N.style_notes(lines('NOVDAW003PSD', ' ', [('M', 9)])), 'Only size M left.')
        self.assertEqual(N.style_notes(lines('X', '-', [('S', 1), ('M', 1), ('L', 1), ('XL', 1)])), '')
        self.assertEqual(N.style_notes(lines('X', ' ', [('15-15.5 32', 3)])), '')

    def test_fba_twins_and_demand(self):
        ls = [('S-FBA', 'AMNASU371SLP-S-FBA', 19)]
        self.assertEqual(N.style_notes(ls), 'Amazon FBA stock\nOnly size S left.')
        self.assertEqual(N.style_notes(lines('A', '-', [('S', 1), ('M', 1), ('L', 1), ('XL', 1)]),
                                       twins=['NOVDAW003PSD'], committed=-4800, allocated=0),
                         'Same design as NOVDAW003PSD.\nWhole style: 4,800 committed, 0 allocated.')

    def test_twins(self):
        bases = {'TTVDAW003PSD', 'NOVDAW003PSD', 'TTVDTS075PSP', 'NAU-008-BLACK'}
        self.assertEqual(N.twins_of('TTVDAW003PSD', bases), ['NOVDAW003PSD'])
        self.assertEqual(N.twins_of('TTVDTS075PSP', bases), [])
        self.assertEqual(N.twins_of('NAU-008-BLACK', bases), [])

    def test_cells(self):
        ls = lines('TTVDAW003PSD', '-', [('S', 36), ('M', 71), ('L', 72), ('XL', 35)])
        self.assertEqual(N.sizes_text(ls), 'S: 36\nM: 71\nL: 72\nXL: 35')
        self.assertEqual(N.size_skus_text(ls), 'TTVDAW003PSD-S\nTTVDAW003PSD-M\nTTVDAW003PSD-L\nTTVDAW003PSD-XL')
        self.assertEqual(N.sizes_text([('', 'P1', 18)], {'P1': {'alt': 'ASSORT'}}), 'Prepack: 18')
        self.assertEqual(N.size_skus_text([('', 'P1', 18)]), '')
        self.assertEqual(N.size_totals_text([ls, lines('Y', ' ', [('M', 9)])]), 'S: 36\nM: 80\nL: 72\nXL: 35')
        self.assertEqual(N.size_totals_text([lines('Y', ' ', [('15-15.5 32', 9)])]), '')


# ── The tool on the server ───────────────────────────────────────────────────
class FakeS3:
    def __init__(self):
        self.puts = {}

    def put_object(self, Bucket=None, Key=None, Body=None, ContentType=None, **_k):
        self.puts[Key] = Body


def _png():
    from PIL import Image
    buf = io.BytesIO()
    Image.new('RGB', (30, 30), (200, 30, 30)).save(buf, 'PNG')
    return buf.getvalue()


class ToolTests(unittest.TestCase):
    NAMES = ('_style_overrides', '_apo_color_map', '_nj_3pl_pack_info', 'download_images_for_items',
             'get_s3')

    @classmethod
    def setUpClass(cls):
        from tests._support import load_app
        cls.app = load_app()

    def setUp(self):
        a = self.app
        self.saved = {n: getattr(a, n) for n in self.NAMES}
        with a._inv_lock:
            self.saved_items = a._inventory.get('items')
        a._style_overrides = {}
        a._apo_color_map = lambda: {}
        self.s3 = FakeS3()
        a.get_s3 = lambda: self.s3
        png = _png()
        a.download_images_for_items = lambda items, url, use_cache=True: {
            i: {'image_data': io.BytesIO(png), 'x_scale': 1, 'y_scale': 1, 'x_offset': 0, 'y_offset': 0,
                'object_position': 1, 'url': None}
            for i, it in enumerate(items) if it['sku'] != 'NOVDAW003PSD'}
        self.pack = {}
        for base, sep, sizes, cfg, alt in (
                ('TTVDAW003PSD', '-', ('S', 'M', 'L', 'XL'), 36, 'ASSORT'),
                ('TTVDTS048PSP', '-', ('S', 'M', 'L'), 36, 'ASSORT'),
                ('NOVDAW003PSD', ' ', ('M',), 12, '5063672011977')):
            for s in sizes:
                self.pack[f'{base}{sep}{s}'] = {'cfg': cfg, 'alt': alt, 'on_hand': 10, 'available': 10}
        self.pack['TTVDTS048PSP-L'].update(on_hand=1, available=0)   # all of it on a 3PL order
        self.pack['TTVDTS048PSP-M'].update(on_hand=34, available=32)
        a._nj_3pl_pack_info = lambda force=False: (self.pack, 'VEGR_Inventory_2026-11-30.xlsx', None)
        rows = [
            {'sku': 'TTVDAW003PSD-S', 'nj': 36}, {'sku': 'TTVDAW003PSD-M', 'nj': 71},
            {'sku': 'TTVDAW003PSD-L', 'nj': 72}, {'sku': 'TTVDAW003PSD-XL', 'nj': 35},
            {'sku': 'TTVDTS048PSP-S', 'nj': 17}, {'sku': 'TTVDTS048PSP-M', 'nj': 32},
            {'sku': 'NOVDAW003PSD M', 'nj': 9},
            {'sku': 'ROVDSL007SLC', 'jtw': 4896},                     # Von Dutch, not in NJ
            {'sku': 'ZZVDTS001SLS', 'tr': 100, 'nj': -5},              # a negative never counts
            {'sku': 'NAU-008-BLACK L', 'brand_abbr': 'NAUTICA', 'nj': 400},
        ]
        with a._inv_lock:
            a._inventory['items'] = [dict({'brand_abbr': 'VD', 'jtw': 0, 'tr': 0, 'dcw': 0, 'qa': 0, 'nj': 0,
                                           'abfi': 0, 'incoming': 0, 'committed': 0, 'allocated': 0},
                                          **r) for r in rows]
            for it in a._inventory['items']:
                it['total_ats'] = sum(max(0, it[k]) for k in ('jtw', 'tr', 'dcw', 'qa', 'nj', 'abfi'))

    def tearDown(self):
        a = self.app
        for n, v in self.saved.items():
            setattr(a, n, v)
        with a._inv_lock:
            a._inventory['items'] = self.saved_items

    def book(self):
        self.assertEqual(1, len(self.s3.puts))
        key, body = next(iter(self.s3.puts.items()))
        return key, openpyxl.load_workbook(io.BytesIO(body))

    def test_von_dutch_in_nj(self):
        out = self.app._ai_tool_build_nj_line_sheet({'brands': ['Von Dutch']})
        self.assertEqual(out['total_styles'], 3)
        self.assertEqual(out['total_nj_units'], 214 + 49 + 9)
        self.assertEqual(out['pack_source'], 'VEGR_Inventory_2026-11-30.xlsx')
        self.assertEqual(out['pieces_on_3pl_open_orders_not_counted'],
                         {'TTVDTS048PSP-L': 1, 'TTVDTS048PSP-M': 2})
        key, wb = self.book()
        self.assertTrue(key.startswith('claude uploaded/Von Dutch NJ Line Sheet '), key)
        self.assertEqual(wb.sheetnames, ['Von Dutch NJ', 'By Size'])
        ws = wb['Von Dutch NJ']
        hdr = [c.value for c in ws[1]]
        self.assertEqual(hdr, ['IMAGE', 'SKU', 'Brand', 'Category', 'Color', 'Fit', 'Fabrication', 'NJ Units',
                               'Sizes in NJ', 'By Size SKUs', 'Size Scale', 'Notes'])
        col = {h: i for i, h in enumerate(hdr)}
        rows = [[c.value for c in r] for r in ws.iter_rows(min_row=2)]
        self.assertEqual([r[col['SKU']] for r in rows], ['TTVDAW003PSD', 'TTVDTS048PSP', 'NOVDAW003PSD', '3 styles'])
        camo, s048, s003, total = rows
        self.assertEqual(camo[col['Brand']], 'Von Dutch')
        self.assertEqual(camo[col['NJ Units']], 214)
        self.assertEqual(camo[col['Sizes in NJ']], 'S: 36\nM: 71\nL: 72\nXL: 35')
        self.assertEqual(camo[col['By Size SKUs']], 'TTVDAW003PSD-S\nTTVDAW003PSD-M\nTTVDAW003PSD-L\nTTVDAW003PSD-XL')
        self.assertEqual(camo[col['Size Scale']], VD_TT_SCALE)
        self.assertEqual(camo[col['Notes']], 'Same design as NOVDAW003PSD.')
        self.assertEqual(s048[col['Notes']], 'No L or XL left.')
        self.assertEqual(s003[col['Size Scale']], 'By size, 12 pcs per carton')
        self.assertEqual(s003[col['Notes']], 'Only size M left.\nSame design as TTVDAW003PSD.')
        self.assertEqual(s003[col['IMAGE']], 'No Image')
        self.assertEqual(total[col['IMAGE']], 'TOTAL')
        self.assertEqual(total[col['NJ Units']], '=SUM(H2:H4)')
        self.assertEqual(total[col['Sizes in NJ']], 'S: 53\nM: 112\nL: 72\nXL: 35')
        self.assertEqual(len(ws._images), 2)
        bs = wb['By Size']
        bh = [c.value for c in bs[1]]
        self.assertEqual(bh, ['IMAGE', 'SKU', 'Brand', 'Category', 'Color', 'Fit', 'Fabrication', 'Style NJ Units',
                              'Size', 'Size NJ Units', 'Size SKU', 'Size Scale', 'Notes'])
        brows = [[c.value for c in r] for r in bs.iter_rows(min_row=2)]
        bc = {h: i for i, h in enumerate(bh)}
        self.assertEqual([r[bc['Size SKU']] for r in brows[:-1]],
                         ['TTVDAW003PSD-S', 'TTVDAW003PSD-M', 'TTVDAW003PSD-L', 'TTVDAW003PSD-XL',
                          'TTVDTS048PSP-S', 'TTVDTS048PSP-M', 'NOVDAW003PSD M'])
        self.assertEqual([r[bc['Style NJ Units']] for r in brows[:-1]], [214, None, None, None, 49, None, 9])
        self.assertEqual(brows[0][bc['Size Scale']], 'Prepack, 36 pcs per carton\nS x6, M x12, L x12, XL x6')
        self.assertEqual(brows[-1][bc['Style NJ Units']], '=SUM(H2:H8)')
        self.assertEqual(brows[-1][bc['Size NJ Units']], '=SUM(J2:J8)')
        self.assertEqual(len(bs._images), 2)
        self.assertIn('A2:A5', [str(m) for m in bs.merged_cells.ranges])

    def test_cached_totals_show_without_recalculation(self):
        self.app._ai_tool_build_nj_line_sheet({'brands': ['VD']})
        body = next(iter(self.s3.puts.values()))
        wb = openpyxl.load_workbook(io.BytesIO(body), data_only=True)
        self.assertEqual(wb['Von Dutch NJ']['H5'].value, 272)
        self.assertEqual(wb['By Size']['J9'].value, 272)

    def test_every_brand_gets_its_own_tab(self):
        out = self.app._ai_tool_build_nj_line_sheet({})
        _key, wb = self.book()
        self.assertEqual(wb.sheetnames, ['Nautica NJ', 'Von Dutch NJ', 'By Size'])
        self.assertEqual(out['total_nj_units'], 672)
        self.assertNotIn('ZZVDTS001SLS', str(out))      # -5 in NJ is not stock

    def test_exact_styles_and_minimums(self):
        out = self.app._ai_tool_build_nj_line_sheet({'skus': ['TTVDTS048PSP', 'ROVDSL007SLC'],
                                                     'filename': 'Test NJ'})
        self.assertEqual(out['total_styles'], 1)
        self.assertEqual(out['skus_not_in_nj'], ['ROVDSL007SLC'])
        self.s3.puts.clear()
        out = self.app._ai_tool_build_nj_line_sheet({'brands': ['VD'], 'min_units': 50})
        self.assertEqual(out['total_styles'], 1)
        self.assertEqual(sorted(out['styles_below_min_units']), ['NOVDAW003PSD', 'TTVDTS048PSP'])

    def test_no_match_is_an_error_not_an_empty_file(self):
        out = self.app._ai_tool_build_nj_line_sheet({'brands': ['CHAPS']})
        self.assertIn('error', out)
        self.assertEqual({}, self.s3.puts)

    def test_the_tool_is_registered_for_every_surface(self):
        a = self.app
        self.assertIn('build_nj_line_sheet', [t['name'] for t in a._AI_AGENT_TOOLS])
        self.assertIs(a._AI_AGENT_TOOL_FNS['build_nj_line_sheet'], a._ai_tool_build_nj_line_sheet)
        self.assertNotIn('build_nj_line_sheet', a._AI_AGENT_ADMIN_TOOLS)
        self.assertIn('build_nj_line_sheet', a._AI_AGENT_TOOL_GUIDANCE_CORE)

    # ── NJ left out unless the email asks (the mailbox sets _exclude_nj) ──
    def test_exclude_nj_on_the_stock_tools(self):
        a = self.app
        with a._inv_lock:
            a._inventory['items'].append({'sku': 'ROVDSL007SLC-V', 'brand_abbr': 'VD', 'jtw': 0, 'tr': 0,
                                          'dcw': 0, 'qa': 0, 'nj': 24, 'abfi': 0, 'incoming': 0,
                                          'total_ats': 24, 'committed': 0, 'allocated': 0})
        full = a._ai_tool_query_inventory({'brands': ['VD'], 'stock': 'warehouse'})
        bare = a._ai_tool_query_inventory({'brands': ['VD'], 'stock': 'warehouse', '_exclude_nj': True})
        # (the full sum takes the synthetic -5 as the feed gives it; the real feed zeroes negatives)
        self.assertEqual(full['total_warehouse_units'], 4896 + 24 + 214 + 49 + 9 + 100 - 5)
        self.assertEqual(bare['total_warehouse_units'], 4896 + 100)
        self.assertEqual({r['style'] for r in bare['rows']}, {'ROVDSL007SLC', 'ZZVDTS001SLS'})
        row = next(r for r in bare['rows'] if r['style'] == 'ROVDSL007SLC')
        self.assertEqual((row['warehouse'], row['total_ats']), (4896, 4896))
        d = a._ai_tool_style_detail({'style': 'TTVDAW003PSD', '_exclude_nj': True})
        self.assertNotIn('nj', d['warehouse'])
        self.assertEqual((d['warehouse']['total'], d['total_ats'], d['size_variants']), (0, 0, []))
        self.assertEqual(a._ai_tool_style_detail({'style': 'TTVDAW003PSD'})['warehouse']['nj'], 214)
        s = a._ai_tool_brand_summary({'brand': 'VD', '_exclude_nj': True})
        self.assertEqual(s['summary']['warehouse_units'], 4896 + 100)

    def test_the_model_can_never_set_a_server_flag(self):
        f = self.app._ai_agent_tool_input
        self.assertEqual({'brands': ['VD']}, f('query_inventory', {'brands': ['VD'], '_exclude_nj': False}, True))


# ── The mailbox ──────────────────────────────────────────────────────────────
import email_agent as EA  # noqa: E402


class MailboxNJ(unittest.TestCase):
    def test_what_counts_as_asking_for_nj(self):
        yes = [('NJ Von Dutch', ''), ('Line sheet', 'Can you send me all the Von Dutch in NJ?'),
               ('Re: stock', 'what do we have in the new jersey warehouse'),
               ('Inventory', 'anything at Edison for Ross?'), ('', "send me Allen's warehouse stock"),
               ('Re: Fwd: nj inventory', 'thanks')]
        no = [('Nautica line sheet', 'Can I get a line sheet of Nautica in stock'),
              ('Re: VD', 'Thanks, send the warehouse one too.\n\nOn Mon, Nov 30, 2026 at 1:00 PM David '
                         '<david@example.test> wrote:\n> Here is the NJ sheet'),
              ('Re: VD', 'Perfect\n\nFrom: David\nSent: Monday, November 30, 2026\nTo: ATS\n'
                         'Subject: NJ stock\n\nNJ please'),
              ('INJECTION molds', 'NJORD shirts')]
        for subj, text in yes:
            self.assertTrue(EA._nj_requested(subj, text), (subj, text))
        for subj, text in no:
            self.assertFalse(EA._nj_requested(subj, text), (subj, text))

    def test_without_nj_the_stock_tools_drop_it_and_the_nj_sheet_refuses(self):
        seen = []
        self.addCleanup(EA._HOOKS.update, dict(EA._HOOKS))
        EA._HOOKS['tool_fns'] = {n: (lambda n: lambda p: seen.append((n, p)) or {'ok': n})(n)
                                 for n in ('query_inventory', 'style_detail', 'brand_summary',
                                           'build_nj_line_sheet', 'build_line_sheet')}
        fns = EA._email_tool_fns(False)
        fns['query_inventory']({'brands': ['VD']})
        fns['style_detail']({'style': 'TTVDAW003PSD'})
        self.assertIn('error', fns['build_nj_line_sheet']({}))
        self.assertEqual([('query_inventory', {'brands': ['VD'], '_exclude_nj': True}),
                          ('style_detail', {'style': 'TTVDAW003PSD', '_exclude_nj': True})], seen)
        seen.clear()
        fns = EA._email_tool_fns(True)
        fns['query_inventory']({'brands': ['VD']})
        self.assertEqual({'ok': 'build_nj_line_sheet'}, fns['build_nj_line_sheet']({'brands': ['VD']}))
        self.assertEqual([('query_inventory', {'brands': ['VD']}),
                          ('build_nj_line_sheet', {'brands': ['VD']})], seen)
        fns['build_line_sheet']({'tabs': [{}]})
        self.assertTrue(seen[-1][1]['customer_view'])            # customer view either way

    def test_the_run_gets_the_nj_sheet_only_when_asked(self):
        self.addCleanup(EA._HOOKS.update, dict(EA._HOOKS))
        EA._HOOKS.update({'agent_client': lambda: object(), 'model': lambda: 'z', 'guidance_core': '<<CORE>>',
                          'admin_tools': set(), 'tool_fns': {},
                          'tools': [{'name': 'query_inventory'}, {'name': 'build_nj_line_sheet'}]})
        seen = {}

        def run(client, convo, system, tools, model, max_tokens, admin_ok, label='', tool_fns=None):
            seen.update(tools=[t['name'] for t in tools], system=system[0]['text'])
            return {'final_text': '<p>ok</p>', 'artifacts': []}

        EA._HOOKS['agent_run'] = run
        ident = {'email': 'rep@example.test', 'name': 'Rep', 'tier': 'staff'}
        EA._compose_answer(ident, 'Von Dutch line sheet', 'Can I get the Von Dutch in stock', {}, collect=False)
        self.assertEqual(['query_inventory'], seen['tools'])
        self.assertIn('did not ask about NJ', seen['system'])
        EA._compose_answer(ident, 'Von Dutch', 'Can I get a line sheet of the Von Dutch in NJ', {}, collect=False)
        self.assertEqual(['query_inventory', 'build_nj_line_sheet'], seen['tools'])
        self.assertIn('the sender asked about NJ', seen['system'])


if __name__ == '__main__':
    unittest.main()

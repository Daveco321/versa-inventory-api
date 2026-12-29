"""Size packs read from packing lists and production orders (style_packs.py, pack_reader.py; Dec 28 2026).

Everything is synthetic: made-up styles, orders and quantities. No network, no real folders.
    python tests/test_style_packs.py
"""
import io
import json
import os
import shutil
import sys
import tempfile
import unittest

TMP = tempfile.mkdtemp(prefix='style-packs-test-')
os.environ['STYLE_PACK_DIR'] = os.path.join(TMP, 'packs')
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _support                                      # noqa: E402
A = _support.load_app()
import openpyxl                                      # noqa: E402
import pack_reader as R                              # noqa: E402
import style_packs as S                              # noqa: E402

SLIM = ['14-14.5 32/33', '15-15.5 32/33', '15-15.5 34/35', '16-16.5 32/33', '16-16.5 34/35', '17-17.5 34/35']


def book(rows, title='Sheet1'):
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = title
    for r in rows:
        ws.append(r)
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue()


def packing_list(style='ZZABCD101SLS', pack=(4, 12, 4, 4, 8, 4), cartons=10):
    return book([['PACKING LIST'], ['STYLE', 'COLOR', 'CTNS'] + SLIM + ['PCS/CTN', 'TOTAL'],
                 [style, 'BLUE', cartons, *pack, sum(pack), cartons * sum(pack)]])


def entry(kind, styles, date, ref='', name='file.xlsx'):
    return {'kind': kind, 'v': S.READER_VERSION[kind], 'name': name, 'date': date, 'ref': ref, 'styles': styles}


def pack(q, sizes=('S', 'M', 'L', 'XL'), master=None, inner=''):
    return {'sizes': [[s, n] for s, n in zip(sizes, q)], 'master_qty': master or sum(q), 'inner_qty': inner, 'units': 100}


class Reader(unittest.TestCase):
    def test_sizes_per_carton(self):
        r = R.read_packing_list(packing_list(), '26-001 PLS.xlsx')
        p = r['styles']['ZZABCD101SLS']
        self.assertEqual([q for _, q in p['sizes']], [4, 12, 4, 4, 8, 4])
        self.assertEqual((p['master_qty'], p['sizes'][0][0]), (36, '14-14.5 / 32-33'))

    def test_a_row_that_does_not_add_up_is_left_out(self):
        data = book([['STYLE', 'COLOR', 'CTNS'] + SLIM + ['PCS/CTN', 'TOTAL'],
                     ['ZZABCD101SLS', 'BLUE', 10, 4, 12, 4, 4, 8, 4, 40, 999]])
        r = R.read_packing_list(data, 'x.xlsx')
        self.assertNotIn('ZZABCD101SLS', r['styles'])

    def test_two_scales_on_top_of_the_sizes(self):
        """Some factories write both scales above the size names, so the headings sit two rows higher."""
        one, two = (8, 8, 4, 4, 4, 8), (4, 4, 4, 8, 8, 8)
        rows = [['ORDER'], ['STYLE', 'COLOUR', 'CARTON NO.', 'TTL CTN', *one, 'QTY PER CARTON', 'TOTAL QUANTITY'],
                [None] * 4 + list(two), [None] * 4 + SLIM, [],
                ['ZZABCD101SLS', 'WHITE', '1-224', 224, *[224 * x for x in one], 36, 8064],
                ['ZZABCD102SLS', 'RED', '225-270', 46, *[46 * x for x in two], 36, 1656],
                ['ZZABCD102SLS', 'RED', '271', 1, 2, 4, 1, 3, 2, 6, 18, 18]]     # what was left over
        r = R.read_packing_list(book(rows), '26-001 PLS.xlsx')
        for style, scale in (('ZZABCD101SLS', one), ('ZZABCD102SLS', two)):
            self.assertEqual([q for _, q in r['styles'][style]['sizes']], list(scale), r)
            self.assertEqual(r['styles'][style]['master_qty'], 36)

    def test_a_leftover_carton_never_stands_for_the_style(self):
        rows = [['STYLE', 'COLOR', 'CTNS'] + SLIM + ['PCS/CTN', 'TOTAL'],
                ['ZZABCD101SLS', 'BLUE', 10, 41, 120, 40, 40, 80, 40, 36, 361],     # not understood
                ['ZZABCD101SLS', 'BLUE', 1, 2, 4, 1, 3, 2, 6, 18, 18]]
        self.assertNotIn('ZZABCD101SLS', R.read_packing_list(book(rows), 'x.xlsx')['styles'])
        for q, units, left in (((6, 5, 3, 13, 1, 6), 34, True), ((2, 4, 1, 3, 2, 6), 18, True), ((3, 12, 4, 3, 9, 5), 36, True),
                               ((4, 12, 12, 8), 36, False), ((1, 1, 2, 3, 2), 603, False), ((1, 1, 1, 1, 2, 1), 700, False)):
            self.assertEqual(S._leftover({**pack(q, sizes='ABCDEF'), 'units': units}), left, q)

    def test_one_size_per_carton_is_not_a_size_scale(self):
        rows = [['STYLE', 'COLOR', 'CTNS'] + SLIM + ['PCS/CTN', 'TOTAL']]
        for i in range(6):
            rows.append(['ZZABCD101SLS', 'BLUE', 5] + [36 if j == i else None for j in range(6)] + [36, 180])
        r = R.read_packing_list(book(rows), 'x.xlsx')
        self.assertTrue(r['styles']['ZZABCD101SLS'].get('solid'))

    def test_order_with_a_scale_in_words(self):
        data = book([['STYLE #', 'DESCRIPTION', 'PREPACK', 'QTY'],
                     ['ZZABCD201SSS', 'POLO', 'PREPACK, 36 pcs / box S4 M12 L12 XL8', 720]])
        p = R.read_order(data, 'TF29001.xlsx')['styles']['ZZABCD201SSS']
        self.assertEqual([q for _, q in p['sizes']], [4, 12, 12, 8])
        self.assertEqual(p['master_qty'], 36)


class Resolve(unittest.TestCase):
    def test_the_newest_packing_list_wins_over_a_newer_order(self):
        st = 'ZZABCD201SSS'
        packs, src, odd = S.resolve({
            'a': entry('packing_list', {st: pack((6, 12, 12, 6))}, '2026-03-01', '26-010'),
            'b': entry('packing_list', {st: pack((4, 12, 12, 8))}, '2026-06-01', '26-020'),
            'c': entry('production_po', {st: pack((4, 16, 12, 4))}, '2026-11-01', 'TF26999')})
        self.assertEqual([q for _, q in packs[st]['sizes']], [4, 12, 12, 8])
        self.assertEqual((src[st]['kind'], src[st]['ref']), ('packing_list', '26-020'))
        self.assertEqual(src[st]['order_differs']['ref'], 'TF26999')
        self.assertEqual(odd, [st])

    def test_the_newest_order_when_there_is_no_list(self):
        st = 'ZZABCD201SSS'
        packs, src, _ = S.resolve({'a': entry('production_po', {st: pack((6, 12, 12, 6))}, '2026-01-01', 'TF26001'),
                                   'b': entry('production_po', {st: pack((4, 12, 12, 8))}, '2026-09-01', 'TF26200')})
        self.assertEqual([q for _, q in packs[st]['sizes']], [4, 12, 12, 8])
        self.assertEqual(src[st]['ref'], 'TF26200')

    def test_an_old_list_saved_again_later_stays_old(self):
        st = 'ZZABCD201SSS'
        packs, _, _ = S.resolve({'a': entry('packing_list', {st: pack((6, 12, 12, 6))}, '2026-12-01', '24-010'),
                                 'b': entry('packing_list', {st: pack((4, 12, 12, 8))}, '2026-06-01', '26-020')})
        self.assertEqual([q for _, q in packs[st]['sizes']], [4, 12, 12, 8])

    def test_short_sleeves_under_the_long_sleeve_headings(self):
        under = lambda q, heads: {'sizes': [list(x) for x in zip(heads, q)], 'master_qty': sum(q), 'inner_qty': '6', 'units': 3600}
        n32, n34 = ' / 32-33', ' / 34-35'
        packs, _, _ = S.resolve({'a': entry('packing_list', {
            'ZZABCD201SSS': under((6, 12, 12, 6), ('14-14.5' + n32, '15-15.5' + n32, '15-15.5' + n34, '16-16.5' + n32)),
            'ZZABCD202SSS': under((4, 12, 12, 8), ('14-14.5' + n32, '15-15.5' + n32, '16-16.5' + n32, '17-17.5' + n34)),
            'ZZABCD203SBS': under((27, 9), ('18-18.5' + n34, '19-19.5 / 36-37')),
            'ZZABCD204SSS': under((6, 12, 6, 12), ('14-14.5' + n32, '15-15.5' + n34, '16-16.5' + n32, '16-16.5' + n34)),
            'ZZABCD205SLS': under((6, 12, 12, 6), ('14-14.5' + n32, '15-15.5' + n32, '15-15.5' + n34, '16-16.5' + n32))},
            '2026-06-01', '26-020')})
        self.assertEqual(packs['ZZABCD201SSS']['sizes'], [['S', 6], ['M', 12], ['L', 12], ['XL', 6]])
        self.assertEqual(packs['ZZABCD202SSS']['sizes'], [['S', 4], ['M', 12], ['L', 12], ['XL', 8]])
        self.assertEqual(packs['ZZABCD203SBS']['sizes'], [['2XL', 27], ['3XL', 9]])
        self.assertNotIn('ZZABCD204SSS', packs)
        self.assertEqual(packs['ZZABCD205SLS']['sizes'][0][0], '14-14.5' + n32)

    def test_headings_of_another_fit_do_not_count(self):
        slim = {'sizes': [['14-14.5 / 32-33', 4], ['15-15.5 / 32-33', 8], ['16-16.5 / 34-35', 8]], 'master_qty': 20, 'units': 900}
        big = {'sizes': [['18-18.5 / 32-33', 2], ['18-18.5 / 34-35', 2], ['19-19.5 / 34-35', 2]], 'master_qty': 6, 'units': 900}
        tall = {'sizes': [['17-17.5 / 36-37', 2], ['18-18.5 / 36-37', 2], ['19-19.5 / 36-37', 2]], 'master_qty': 6, 'units': 900}
        packs, _, _ = S.resolve({'a': entry('packing_list', {
            'ZZABCD201RFS': slim, 'ZZABCD201SLS': slim, 'ZZABCD201TTS': big, 'ZZABCD201BBS': big, 'ZZABCD202TTS': tall,
            'ZZABCD202BBS': tall}, '2026-06-01', '26-020')})
        self.assertEqual(sorted(packs), ['ZZABCD201BBS', 'ZZABCD201SLS', 'ZZABCD202TTS'])

    def test_a_scale_written_as_a_ratio_is_the_same_scale(self):
        st = 'ZZABCD201SSS'
        ratio = {**pack((6, 12, 12, 6)), 'sizes': [['Small', 1], ['Medium', 2], ['Large', 2], ['XLarge', 1]], 'master_qty': 36}
        _, src, odd = S.resolve({'a': entry('packing_list', {st: pack((6, 12, 12, 6))}, '2026-06-01', '26-020'),
                                 'b': entry('production_po', {st: ratio}, '2026-09-01', 'TF26001')})
        self.assertEqual(odd, [])

    def test_only_production_orders_count_as_orders(self):
        st = 'ZZABCD201SSS'
        packs, _, _ = S.resolve({'a': entry('production_po', {st: pack((6, 12, 12, 6))}, '2026-09-01', '', 'Line Sheet.xlsx')})
        self.assertEqual(packs, {})

    def test_a_full_carton_customer_never_gets_five_pieces(self):
        small = pack((1, 3, 1), ('S', 'M', 'L'))
        packs, _, _ = S.resolve({'a': entry('production_po', {'ROABCD201SSS': small, 'WNABCD201SSS': small}, '2026-09-01', 'TF26001')})
        self.assertEqual(list(packs), ['WNABCD201SSS'])

    def test_an_order_without_a_carton_size_takes_the_customers_usual_one(self):
        rows = {f'HAABCD{i}RFS': pack((1, 2, 2, 1)) for i in range(301, 307)}
        said, unsaid = R.order_pack([('A', x) for x in ('S', 'M', 'L', 'XL')], [1, 2, 2, 1], 36, None), \
            R.order_pack([('A', x) for x in ('S', 'M', 'L', 'XL')], [1, 2, 2, 1], None, None)
        self.assertEqual((said['master_qty'], unsaid['master_qty'], unsaid.get('assumed'), said.get('assumed')), (36, 36, True, None))
        packs, _, _ = S.resolve({'a': entry('packing_list', rows, '2026-03-01', '26-010'),
                                 'b': entry('production_po', {'HAABCD201RFS': unsaid, 'HAABCD202RFS': said, 'ZZABCD203RFS': unsaid},
                                            '2026-09-01', 'TF26001')})
        self.assertEqual([packs[k]['master_qty'] for k in ('HAABCD201RFS', 'HAABCD202RFS', 'ZZABCD203RFS')], [6, 36, 36])
        self.assertEqual([q for _, q in packs['HAABCD201RFS']['sizes']], [1, 2, 2, 1])

    def test_solid_cartons_do_not_count(self):
        st = 'ZZABCD201SSS'
        packs, src, _ = S.resolve({'a': entry('packing_list', {st: {'solid': True, 'units': 5}}, '2026-06-01', '26-020'),
                                   'b': entry('production_po', {st: pack((4, 12, 12, 8))}, '2026-01-01', 'TF26001')})
        self.assertEqual(src[st]['kind'], 'production_po')


RULES = [{'id': 'r1', 'category': 'any', 'label': 'Generic', 'master_qty': 36, 'inner_qty': '6pc Inner',
          'sizes': [['14-14.5 (S)', 6], ['15-15.5 (M)', 12], ['16-16.5 (L)', 12], ['17-17.5 (XL)', 6]]}]
SECRET = ('26-777', 'TF26888', 'SECRET LIST', 'SECRET ORDER', 'packing_list', 'production_po', 'Packing list', 'Production order')


class Platform(unittest.TestCase):
    SAME, OTHER, ORDER, NONE = 'ZZDKPK301SSS', 'ZZDKPK302SSS', 'ZZDKPK303SSS', 'ZZDKPK304SSS'

    @classmethod
    def setUpClass(cls):
        S._publish({'files': {
            'l': entry('packing_list', {cls.SAME: pack((6, 12, 12, 6), inner='6'), cls.OTHER: pack((4, 12, 12, 8), inner='9')},
                       '2026-06-01', '26-777', 'SECRET LIST.xlsx'),
            'o': entry('production_po', {cls.ORDER: pack((4, 16, 12, 4), inner='9')}, '2026-06-01', 'TF26888', 'SECRET ORDER.xlsx')}})

    def setUp(self):
        S.set_switch(True, 'test')

    def rule(self, sku):
        it = A._annotate_items_for_prepack([{'sku': sku, 'brand_abbr': 'DKNY', 'brand': 'DKNY'}])[0]
        return A._prepack_rule_match(it, RULES)

    def test_switch_off_changes_nothing(self):
        S.set_switch(False, 'test')
        for s in (self.SAME, self.OTHER, self.ORDER, self.NONE):
            self.assertIs(self.rule(s), RULES[0])
        self.assertEqual(S.export_stamp(), 'off')
        self.assertFalse(S.staff_payload()['on'])

    def test_same_pack_keeps_the_rule(self):
        self.assertIs(self.rule(self.SAME), RULES[0])

    def test_another_pack_replaces_the_rule_and_keeps_its_size_names(self):
        r = self.rule(self.OTHER)
        self.assertEqual(r['sizes'], [['14-14.5 (S)', 4], ['15-15.5 (M)', 12], ['16-16.5 (L)', 12], ['17-17.5 (XL)', 8]])
        self.assertEqual((r['master_qty'], r['inner_qty']), (36, '9pc Inner'))

    def test_no_file_means_the_rule(self):
        self.assertIs(self.rule(self.NONE), RULES[0])

    def test_nothing_names_a_source_outside_the_staff_payload(self):
        for out in (self.rule(self.OTHER), self.rule(self.ORDER), S.pack_for(self.OTHER), S.plain_payload(),
                    S.catalog_payload(lambda s: True)):
            text = json.dumps(out)
            for w in SECRET:
                self.assertNotIn(w, text)
        for w in SECRET[:4] + (self.OTHER,):                # /health is open to anyone: counts only
            self.assertNotIn(w, json.dumps(S.health()))
        self.assertIn('26-777', json.dumps(S.staff_payload()))

    def test_catalog_gets_its_own_styles_only(self):
        out = S.catalog_payload(lambda s: s == self.OTHER)
        self.assertEqual(list(out['styles']), [self.OTHER])
        self.assertEqual(len(out['packs']), 1)

    def test_export_shows_the_packs_and_no_source(self):
        items = [{'sku': s, 'brand_abbr': 'DKNY', 'brand': 'DKNY', 'name': s, 'total_ats': 36, 'total_warehouse': 36, 'jtw': 36}
                 for s in (self.SAME, self.OTHER, self.ORDER, self.NONE)]
        real = A.download_images_for_items
        A.download_images_for_items = lambda *a, **k: {}
        try:
            for catalog in (False, True):
                data = A.build_brand_excel('DKNY', A._annotate_items_for_prepack(items), 'http://x.test', catalog_mode=catalog,
                                           prepack_defaults=RULES)
                wb = openpyxl.load_workbook(io.BytesIO(data))
                cells = [str(c.value) for ws in wb for row in ws.iter_rows() for c in row if c.value is not None]
                text = '\n'.join(cells)
                for w in SECRET:
                    self.assertNotIn(w, text)
                self.assertIn('Styles: ' + self.OTHER, text)
                self.assertIn('Styles: ' + self.ORDER, text)
                self.assertIn('Generic | 6pc Inner, 36 pcs / box', text)
        finally:
            A.download_images_for_items = real

    def test_override_tool_stays_on_top(self):
        it = A._annotate_items_for_prepack([{'sku': self.OTHER, 'brand_abbr': 'DKNY', '_override_size_pack': {'sizes': [['S', 36]], 'master_qty': 36}}])[0]
        self.assertEqual(it['_override_size_pack']['sizes'], [['S', 36]])

    def test_who_gets_sources(self):
        real_ident, real_load, real_scope = A._request_identity, A.load_prepack_defaults_from_s3, A._catalog_scope_for_slug
        A.load_prepack_defaults_from_s3 = lambda: None
        A._catalog_scope_for_slug = lambda slug: {'slug': slug, 'entry': {}, 'all': False, 'brands': set(), 'brands_norm': set(),
                                                  'styles': {self.OTHER}} if slug == 'good' else None
        c = A.app.test_client()
        try:
            for ident, url, code, sources in (
                    ({'tier': 'staff', 'is_admin': True}, '/prepack-defaults', 200, True),
                    ({'tier': 'staff'}, '/prepack-defaults?catalog_slug=good', 200, False),
                    ({'tier': 'machine'}, '/prepack-defaults', 200, False),
                    ({'tier': 'oo'}, '/prepack-defaults', 200, False),
                    (None, '/prepack-defaults?catalog_slug=good', 200, False)):
                A._request_identity = lambda ident=ident: ident
                r = c.get(url)
                self.assertEqual(r.status_code, code, (ident, url))
                text = r.get_data(as_text=True)
                self.assertEqual('26-777' in text, sources, (ident, url))
                self.assertEqual('SECRET' in text, sources, (ident, url))
                if ident is None:
                    self.assertEqual(list(r.get_json()['auto_packs']['styles']), [self.OTHER])
            for ident in ({'tier': 'machine'}, {'tier': 'oo'}, {'tier': 'factory'}):
                A._request_identity = lambda ident=ident: ident
                self.assertIn(c.get('/admin/style-packs').status_code, (401, 403), ident)
            A._request_identity = lambda: {'tier': 'staff'}
            self.assertEqual(c.get('/admin/style-packs').status_code, 200)
            self.assertEqual(c.post('/admin/style-packs', json={'on': False}).status_code, 403)
        finally:
            A._request_identity, A.load_prepack_defaults_from_s3, A._catalog_scope_for_slug = real_ident, real_load, real_scope

    def test_a_broken_read_cannot_empty_the_platform(self):
        old = S._read('resolved.json', {})
        big = {f'ZZDKPK{i:03d}SSS': pack((4, 12, 12, 8)) for i in range(100, 200)}
        try:
            S._publish({'files': {'l': entry('packing_list', big, '2026-06-01', '26-777')}})
            S._publish({'files': {'l': entry('packing_list', dict(list(big.items())[:10]), '2026-06-01', '26-777')}})
            self.assertEqual(S.health()['styles'], 100)
        finally:
            S._write('resolved.json', old)


class FakeAI:
    def __init__(self, answers):
        self.answers, self.calls = list(answers), 0
        self.messages = self

    def with_options(self, **k):
        return self

    def create(self, **k):
        self.calls += 1
        text = json.dumps({'scales': self.answers.pop(0)})
        B = type('B', (), {'type': 'text', 'text': text})
        U = type('U', (), {'input_tokens': 1, 'output_tokens': 1})
        return type('M', (), {'content': [B()], 'stop_reason': 'end_turn', 'usage': U()})()


class Pictures(unittest.TestCase):
    SCALE = {'picture': 1, 'title': 'SLIM', 'sizes': [{'size': 'S', 'pieces': 1}, {'size': 'M', 'pieces': 2}]}

    def test_two_looks_must_agree(self):
        other = dict(self.SCALE, sizes=[{'size': 'S', 'pieces': 2}, {'size': 'M', 'pieces': 2}])
        ai = FakeAI([[self.SCALE], [other]])
        self.assertIsNone(S.ask_pictures((lambda: ai, 'm'), [b'a'], {}, {}))

    def test_a_picture_is_read_once(self):
        ai, seen, usage = FakeAI([[self.SCALE], [self.SCALE]]), {}, {}
        a = S.ask_pictures((lambda: ai, 'm'), [b'a', b'b'], seen, usage)
        b = S.ask_pictures((lambda: ai, 'm'), [b'b', b'a'], seen, usage)
        self.assertEqual((len(a['scales']), len(b['scales']), ai.calls, usage['calls']), (1, 1, 2, 2))


class Run(unittest.TestCase):
    """A whole pass over a pretend Versa Docs and a pretend Dropbox."""

    def test_pass(self):
        old = S.PACK_DIR
        S.PACK_DIR = os.path.join(TMP, 'run')
        try:
            lists = {'k1': packing_list(), 'k2': b'not a workbook'}
            dbx_files = {'/lists/26-030 pls.xlsx': packing_list('ZZABCD102SLS', (4, 8, 4, 4, 8, 8))}

            class Resp:
                def __init__(self, code=200, js=None, content=b''):
                    self.status_code, self._j, self.content, self.text = code, js, content, ''

                def json(self):
                    return self._j

            class Http:
                def get(self, url, headers=None, timeout=None):
                    if '/rest/v1/files' in url:
                        return Resp(js=[{'storage_key': k, 'file_name': f'{k} PLS.xlsx', 'category': 'packing_list',
                                         'uploaded_at': '2026-05-01T00:00:00+00:00', 'source_po': ''} for k in lists]
                                    + [{'storage_key': 'k3', 'file_name': 'CANCELLED.xlsx', 'category': 'packing_list',
                                        'uploaded_at': '2026-05-01T00:00:00+00:00', 'source_po': ''}])
                    return Resp(content=lists[url.rsplit('/', 1)[1]])

                def post(self, url, json=None, headers=None, timeout=None):
                    if json.get('path') == '':
                        return Resp(js={'entries': [], 'has_more': False, 'cursor': 'c'})
                    return Resp(js={'entries': [{'.tag': 'file', 'path_lower': '/versa share files/packing lists/26-030 pls.xlsx',
                                                 'name': '26-030 PLS.xlsx', 'client_modified': '2026-06-01T00:00:00Z', 'rev': '1', 'size': 10,
                                                 'content_hash': 'h'}], 'has_more': False, 'cursor': 'c2'})
            S._runner['last_error'] = ''
            cfg = {'http': Http(), 'vd_base': 'http://vd.test', 'vd_anon': 'a', 'vd_token': lambda: 't', 'dbx_token': lambda: 'd',
                   'dbx_download': lambda p: dbx_files['/lists/26-030 pls.xlsx'], 'ai': None}
            self.assertEqual(S.run(cfg), 'ok')
            rep = S.report()
            self.assertEqual(sorted(rep['packs']), ['ZZABCD101SLS', 'ZZABCD102SLS'], rep)
            self.assertEqual(len(rep['unreadable_files']), 1)
            self.assertEqual(rep['left'], 0)
            self.assertFalse(S.active())                      # read, but not served until switched on
        finally:
            S.PACK_DIR = old
            S._sync()


def reading(kind, extract, name='TF26001.xlsx', at='2026-12-29T10:00:00+00:00', key='k9'):
    return {'storage_key': key, 'kind': kind, 'state': 'read', 'file_name': name, 'uploaded_at': at, 'read_at': at, 'extract': extract}


def order_reading(lines, scales):
    """lines: (order, style, units, scale[, case, inner]); scales: {id: [(size, pieces)]}"""
    return {'is_order': True, 'note': '',
            'lines': [{'production': x[0], 'style': x[1], 'units': x[2], 'scale': x[3], 'case_pack': (x + (36, 9))[4],
                       'inner_pack': (x + (36, 9))[5] if len(x) != 5 else 9, 'customer_po': '', 'note': ''} for x in lines],
            'scales': [{'id': k, 'title': '', 'from_picture': True, 'sizes': [{'size': a, 'pieces': n} for a, n in v]} for k, v in scales.items()]}


LETTERS = lambda *q: list(zip(('S', 'M', 'L', 'XL'), q))


class VersaDocs(unittest.TestCase):
    """One reading of a production order: Versa Docs' (Dec 29 2026)."""
    ST = 'ROABCD737SSS'

    def docs(self, extract, kind='production_po', name='TF26001.xlsx', date='2026-12-20'):
        e = S.docs_list(extract) if kind == 'packing_list' else S.docs_order(extract)
        return {**e, 'kind': 'packing_list' if kind == 'packing_list' else 'production_po', 'was': kind, 'name': name, 'date': date}

    def test_ratio_becomes_the_carton(self):
        d = S.docs_order(order_reading([('TF26001', 'BUABCD508SLP', 3600, 'A')], {'A': list(zip(SLIM, (1, 1, 1, 2, 2, 2)))}))
        self.assertEqual([q for _, q in d['styles']['BUABCD508SLP']['sizes']], [4, 4, 4, 8, 8, 8])
        self.assertEqual((d['styles']['BUABCD508SLP']['master_qty'], d['styles']['BUABCD508SLP']['inner_qty']), (36, '9'))

    def test_what_cannot_be_right_is_left_out(self):
        lines = [('TF26001', self.ST, 0, 'A'), ('TF26001', 'ROABCD738SSS', 100, ''), ('TF26001', 'ROABCD739RFS', 100, 'B'), ('TF26001', 'ROABCD740SSS', 100, 'C')]
        d = S.docs_order(order_reading(lines, {'A': LETTERS(1, 3, 3, 2), 'B': list(zip(SLIM, (1, 3, 1, 1, 2, 1))), 'C': [('S', 1), ('??', 2), ('L', 1)]}))
        self.assertEqual(d['styles'], {})

    def test_an_order_read_only_in_part_is_read_here_too(self):
        full = order_reading([('TF26001', self.ST, 100, 'A')], {'A': [('S 14-14.5', 1), ('M 15-15.5', 2), ('L 16-16.5', 2), ('XL 17.17.5', 1)]})
        d = S.docs_order(full)
        self.assertFalse(d['gaps'])
        self.assertEqual([q for _, q in d['styles'][self.ST]['sizes']], [6, 12, 12, 6])
        full['lines'].append(dict(full['lines'][0], style='ROABCD738SSS', scale=''))
        self.assertTrue(S.docs_order(full)['gaps'])

    def test_two_orders_packed_differently(self):
        a = self.docs(order_reading([('NB26176', self.ST, 3600, 'A', 36, 6)], {'A': LETTERS(1, 2, 2, 1)}), date='2026-12-21')
        b = self.docs(order_reading([('NB26178', self.ST, 972, 'A')], {'A': LETTERS(1, 3, 3, 2)}), date='2026-12-23')
        files = {'vd:a': entry('production_po', {}, '2026-12-21'), 'vd:b': entry('production_po', {}, '2026-12-23')}
        m = S.with_docs(files, {'a': a, 'b': b})
        packs, src, _ = S.resolve(m)
        po = S._by_order(m, packs)
        self.assertEqual({k: [q for _, q in v['sizes']] for k, v in po[self.ST].items()}, {'NB26176': [6, 12, 12, 6], 'NB26178': [4, 12, 12, 8]})
        coming = [('NB26176', 3600), ('NB26178', 972)]
        self.assertEqual(S._served(self.ST, packs, po, {self.ST: (0, coming)})[1], 'NB26176')     # nothing in stock: the bigger order
        self.assertEqual(S._served(self.ST, packs, po, {self.ST: (50, coming)}), (packs[self.ST], ''))   # stock: what the style is
        self.assertEqual(S._served(self.ST, packs, po, {})[1], '')
        self.assertEqual(S._served(self.ST, packs, po, {self.ST: (0, coming + [('PC26045', 9000)])})[1], '')   # the big one is not read

    def test_versa_docs_counts_for_orders_and_ours_fills_in(self):
        ours = {'vd:a': entry('production_po', {self.ST: pack((6, 12, 12, 6)), 'ROABCD001SSS': pack((4, 12, 12, 8)), 'ROABCD002SSS': {'solid': True}}, '2026-12-21', 'NB26176')}
        d = self.docs(order_reading([('NB26176', self.ST, 100, 'A'), ('NB26176', 'ROABCD002SSS', 100, 'A')], {'A': LETTERS(1, 3, 3, 2)}))
        got = S.with_docs(ours, {'a': d})['vd:a']['styles']
        self.assertEqual([q for _, q in got[self.ST]['sizes']], [4, 12, 12, 8])
        self.assertIn('ROABCD001SSS', got)
        self.assertTrue(got['ROABCD002SSS'].get('solid'))
        self.assertEqual(ours['vd:a']['styles'][self.ST]['sizes'][0][1], 6)      # what was read here is not touched

    def test_our_packing_list_reading_counts(self):
        ext = {'is_packing_list': True, 'shipment_ref': '26-164', 'note': '', 'sections': [{'production': 'TF26251', 'customer_po': '', 'stated_total': 1, 'sizes': SLIM,
               'rows': [{'style': s, 'color': '', 'cartons': 82, 'pcs_per_carton': 36, 'units': 2952, 'q': [328, 984, 328, 328, 656, 328]} for s in ('TMABCD005SLS', 'TMABCD006SLS')]}]}
        d = self.docs(ext, 'packing_list')
        self.assertEqual([q for _, q in d['styles']['TMABCD005SLS']['sizes']], [4, 12, 4, 4, 8, 4])
        ours = {'vd:a': entry('packing_list', {'TMABCD005SLS': pack((4, 8, 4, 4, 8, 8), SLIM)}, '2026-12-21')}
        got = S.with_docs(ours, {'a': d})['vd:a']['styles']
        self.assertEqual(got['TMABCD005SLS']['sizes'][1][1], 8)
        self.assertEqual(got['TMABCD006SLS']['sizes'][1][1], 12)

    def test_a_scale_that_does_not_fill_the_carton_is_refused(self):
        d = S.docs_order(order_reading([('TF26171', 'HPABCD001SLS', 3024, 'A')], {'A': list(zip(SLIM[:5], (1, 2, 1, 1, 2)))}))
        self.assertEqual((d['styles'], d['gaps']), ({}, True))

    def test_a_prepack_in_the_carton_column_of_a_full_carton_customer(self):
        nine = {'A': list(zip(SLIM, (1, 1, 1, 2, 2, 2)))}
        p = S.docs_order(order_reading([('TF26185', 'BUABCD022SLS', 3276, 'A', 9, None)], nine))['styles']['BUABCD022SLS']
        self.assertEqual(([q for _, q in p['sizes']], p['master_qty'], p['inner_qty']), ([4, 4, 4, 8, 8, 8], 36, '9'))
        self.assertEqual(S.docs_order(order_reading([('TF26148', 'HAABCD022SLS', 630, 'A', 9, None)], nine))['styles']['HAABCD022SLS']['master_qty'], 9)

    def test_v_stock_is_not_stock_for_the_pack(self):
        keep = (A._inventory.get('items'), A._production_data, dict(A._sp_stock_cache))
        try:
            A._inventory['items'] = [{'sku': 'BUABCD508SLP', 'jtw': 0}, {'sku': 'BUABCD508SLP-V', 'tr': 33}, {'sku': 'BUABCD509SLP', 'tr': 5}]
            A._production_data = [{'style': 'BUABCD508SLP', 'production': 'FR26008', 'units': 3600}]
            A._sp_stock_cache.update(at=0.0, data=None)
            st = A._style_pack_stock()
            self.assertEqual(st['BUABCD508SLP'], (0, [('FR26008', 3600)]))
            self.assertEqual(st['BUABCD509SLP'], (5, []))
        finally:
            A._inventory['items'], A._production_data = keep[0], keep[1]
            A._sp_stock_cache.clear()
            A._sp_stock_cache.update(keep[2])

    def test_our_copy_of_the_same_order_does_not_beat_versa_docs(self):
        st = 'HAABCD737SSS'
        d = self.docs(order_reading([('TF26148', st, 630, 'A', 9, None)], {'A': LETTERS(1, 3, 3, 2)}))
        files = {'vd:a': entry('production_po', {}, '2026-12-01'),
                 'dbx:copy': entry('production_po', {st: pack((4, 12, 12, 8))}, '2026-12-25', 'TF26148'),
                 'dbx:other': entry('production_po', {st: pack((2, 2, 3, 2))}, '2026-11-01', 'TF26001')}
        m = S.with_docs(files, {'a': d})
        self.assertEqual(S.order_packs(m)[st]['TF26148'][1]['master_qty'], 9)
        self.assertEqual(S.resolve(m)[0][st]['master_qty'], 9)
        self.assertIn(st, m['dbx:other']['styles'])

    def test_a_packing_list_shows_how_its_order_was_packed(self):
        row = lambda q, n: {'style': self.ST, 'color': '', 'cartons': n, 'pcs_per_carton': sum(q), 'units': n * sum(q), 'q': q}
        ext = lambda rows: {'shipment_ref': '26-200', 'sections': [{'production': 'NB26176', 'customer_po': '', 'sizes': ['S', 'M', 'L', 'XL'], 'rows': rows}]}
        po = self.docs(order_reading([('NB26176', self.ST, 100, 'A', 36, 6)], {'A': LETTERS(1, 2, 2, 1)}), date='2026-12-25')
        pl = self.docs(ext([row([4, 12, 12, 8], 90), row([0, 0, 6, 5], 1)]), 'packing_list', date='2026-12-20')
        files = {'vd:a': entry('production_po', {}, '2026-12-25'), 'vd:b': entry('packing_list', {}, '2026-12-20')}
        got = S.order_packs(S.with_docs(files, {'a': po, 'b': pl}))[self.ST]['NB26176']
        self.assertEqual([q for _, q in got[1]['sizes']], [4, 12, 12, 8])
        several = S.docs_list(ext([row([1, 1, 2, 2], 60), row([2, 2, 1, 1], 60)]))
        self.assertEqual((several['styles'], several['orders']), ({}, []))

    def test_a_file_taken_off_versa_docs_does_not_count(self):
        d = self.docs(order_reading([('NB26176', self.ST, 100, 'A')], {'A': LETTERS(1, 3, 3, 2)}))
        self.assertEqual(S.with_docs({}, {'gone': d}), {})

    def test_preview_on_and_back(self):
        """The whole pass: preview changes nothing and lists the change, on serves it and does not read the order here, off goes back."""
        old, old_fn, reads, mode = S.PACK_DIR, S._stock['fn'], [], {'platform': None}
        S.PACK_DIR = os.path.join(TMP, 'docs-run')
        rows = [reading('production_po', order_reading([('NB26178', self.ST, 972, 'A')], {'A': LETTERS(1, 3, 3, 2)}), key='po1'),
                reading('production_po', order_reading([('NB26176', self.ST, 3600, 'A', 36, 6)], {'A': LETTERS(1, 2, 2, 1)}), key='po2', at='2026-12-28T10:00:00+00:00')]
        names = {'po1': '2026-12-23T00:00:00+00:00', 'po2': '2026-12-21T00:00:00+00:00', 'fresh': S._now()}

        class Resp:
            def __init__(self, js=None, content=b''):
                self.status_code, self._j, self.content = 200, js, content

            def json(self):
                return self._j

        class Http:
            def get(self, url, headers=None, timeout=None):
                if '/app_settings' in url:
                    return Resp([{'v': {k: v for k, v in mode.items() if v}}])
                if '/pl_audit_docs' in url:
                    return Resp(rows if 'offset=0' in url else [])
                if '/rest/v1/files' in url:
                    return Resp([{'storage_key': k, 'file_name': k + '.xlsx', 'category': 'production_po', 'uploaded_at': d} for k, d in names.items()])
                reads.append(url.rsplit('/', 1)[1])
                st = self_st if reads[-1].startswith('po') else 'ROABCD999SSS'
                return Resp(content=book([['NB26178', None], ['STYLE', 'UNITS'], [st, 972], ['SIZE SCALE S-M-L-XL (1-2-2-1)']]))
        self_st = self.ST
        cfg = {'http': Http(), 'vd_base': 'http://vd.test', 'vd_anon': 'a', 'vd_token': lambda: 't', 'dbx_token': None, 'dbx_download': None, 'ai': None}

        def again():
            for n in ('index.json', 'docs.json'):
                j = S._read(n, None)
                if j:
                    j.update({'vd_at': 0, 'at': 0})
                    S._write(n, j)
            reads.clear()
            self.assertEqual(S.run(cfg), 'ok', S._runner)
            self.assertEqual(S._runner['last_error'], '')
        try:
            S._runner['last_error'] = ''
            S.set_switch(True)
            again()
            self.assertEqual(sorted(reads), ['fresh', 'po1', 'po2'])
            self.assertEqual(S._state['po'], {})
            before = S.pack_for(self.ST)
            S._stock['fn'] = lambda: {self.ST: (0, [('NB26176', 3600), ('NB26178', 972)])}
            ch = S.changes(lambda s, p: p, [self.ST])
            self.assertEqual(ch['readings'], 2)
            self.assertEqual([x['ref'] for x in ch['read_differently']], ['NB26178'])   # 1-2-2-1 here, 1-3-3-2 there
            self.assertEqual(S.pack_for(self.ST), before)
            b = S.changes_brief(lambda s, p: p, [self.ST])
            self.assertEqual((b['checked'], b['differ']), (1, 1))
            self.assertTrue(S.next_stamp())
            v0 = S.export_stamp()
            mode['platform'] = 'on'
            names['new'] = S._now()
            again()
            self.assertIsNone(S.next_stamp())
            self.assertEqual(reads, [])                       # po1 and po2 come from Versa Docs, the new one waits for it
            self.assertNotEqual(S.export_stamp(), v0)
            self.assertEqual([q for _, q in S.pack_for(self.ST)['sizes']], [6, 12, 12, 6])
            staff = S.staff_payload()
            self.assertEqual([q for _, q in staff['packs'][staff['po'][self.ST]['NB26178']][2]], [4, 12, 12, 8])
            self.assertEqual(staff['sources'][self.ST]['ref'], 'NB26176')
            for out in (S.plain_payload(), S.catalog_payload(lambda s: True), S.pack_for(self.ST), S.health()):
                self.assertNotIn('NB2617', json.dumps(out))
            names['new'] = '2026-12-01T00:00:00+00:00'        # Versa Docs never read it: read here after all
            again()
            self.assertEqual(reads, ['new'])
            mode['platform'] = 'off'
            again()
            self.assertEqual(sorted(reads), [])               # what was read here before is still there
            self.assertEqual(S._state['po'], {})
            self.assertEqual(S.pack_for(self.ST), before)
        finally:
            S.PACK_DIR, S._stock['fn'] = old, old_fn
            S._sync()


if __name__ == '__main__':
    try:
        unittest.main(verbosity=1)
    finally:
        shutil.rmtree(TMP, ignore_errors=True)

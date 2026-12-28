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


if __name__ == '__main__':
    try:
        unittest.main(verbosity=1)
    finally:
        shutil.rmtree(TMP, ignore_errors=True)

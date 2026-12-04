"""Amazon styles never reach a customer (Dec 4 2026).

Run: python -B -m unittest discover -s tests -t .

David: Amazon goods are not to be seen by customers. Not on a catalog link, not on
a catalog export, not on a staff or phone Customer View export, not on a
customer-view line sheet or stock deck. Amazon styles are the AM prefix (Amazon)
and the 1P prefix (Amazon 1P, Vendor Central). Admin views keep them.

All rows here are synthetic (ZZ serials); nothing carries a price, a cost or a
customer term. No test touches the network (tests._support blocks sockets before
app.py is imported).
"""
import time
import unittest
from contextlib import contextmanager

from tests._support import load_app

AMAZON = ['AMNAZZ901SLS', 'AMUSZZ902SLB', '1PDKZZ903SLP']
OTHERS = ['TJNAZZ904SLS', 'RODKZZ905SLS', 'BUUSZZ906SLB']


def inv_row(sku, brand='NAUTICA', wh=100, inc=0):
    return {'sku': sku, 'brand': brand, 'brand_abbr': brand, 'jtw': wh, 'tr': 0, 'dcw': 0, 'qa': 0,
            'total_warehouse': wh, 'incoming': inc, 'committed': 0, 'allocated': 0,
            'total_ats': wh + inc}


def export_row(sku, wh=100):
    return {'sku': sku, 'brand_abbr': 'ZZ', 'incoming': 0, 'total_ats': wh,
            'total_warehouse': wh, 'warehouse': 'TR', 'delivery': 'ATS'}


class AmazonStyleRule(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = load_app()

    def test_prefixes(self):
        is_am = self.app._is_amazon_style
        for s in ('AMNASU201SLS', 'amnasu201sls', ' AMNASU100SLP-L-FBA', '1PDKTS001SLS-S', '1pdkts001sls'):
            self.assertTrue(is_am(s), s)
        for s in ('TJNASU201SLS', 'TMNASU201SLS', 'XXAMZZ001SLS', 'A', '', None, '1961027', 'NAU-008-BLACK'):
            self.assertFalse(is_am(s), s)

    def test_drop_keeps_everything_else_in_order(self):
        rows = [export_row(s) for s in (OTHERS[0], AMAZON[0], OTHERS[1], AMAZON[2], OTHERS[2])]
        rows.insert(2, 'not a dict')
        out = self.app._drop_amazon_rows(rows)
        self.assertEqual([r if isinstance(r, str) else r['sku'] for r in out],
                         [OTHERS[0], 'not a dict', OTHERS[1], OTHERS[2]])
        self.assertEqual(len(rows), 6)   # the caller's list is untouched


class CatalogScope(unittest.TestCase):
    """What a catalog link's feeds carry."""

    @classmethod
    def setUpClass(cls):
        cls.app = load_app()

    def setUp(self):
        a = self.app
        self._saved = {k: getattr(a, k) for k in ('_hidden_landing_maps', '_authz_base_brand')}
        a._hidden_landing_maps = lambda: ({}, {})
        a._authz_base_brand = lambda base: 'NAUTICA'

    def tearDown(self):
        for k, v in self._saved.items():
            setattr(self.app, k, v)

    def scope(self, **kw):
        sc = {'slug': 'zz', 'entry': {}, 'all': False, 'brands': set(), 'brands_norm': set(), 'styles': set()}
        sc.update(kw)
        return sc

    def test_every_scope_shape_refuses_amazon(self):
        a = self.app
        scopes = [self.scope(all=True),
                  self.scope(brands={'NAUTICA', 'USPA', 'DKNY'}, brands_norm={'NAUTICA', 'USPA', 'DKNY'}),
                  # a catalog whose SKU list or Always Include names Amazon styles
                  self.scope(styles=set(AMAZON) | set(OTHERS))]
        for sc in scopes:
            for s in AMAZON:
                self.assertFalse(a._scope_has_style(sc, s), (s, sc))
                self.assertFalse(a._scope_has_item(sc, inv_row(s)), (s, sc))
                self.assertFalse(a._scope_has_style(sc, s + '-M'), (s, sc))
        # other styles are untouched
        self.assertTrue(a._scope_has_style(scopes[0], OTHERS[0]))
        self.assertTrue(a._scope_has_item(scopes[1], inv_row(OTHERS[0])))
        self.assertTrue(a._scope_has_style(scopes[2], OTHERS[1]))

    def test_inventory_feed(self):
        data = {'inventory': [inv_row(s) for s in AMAZON + OTHERS], 'item_count': 6}
        out = self.app._flt_inventory(data, self.scope(all=True))
        self.assertEqual(sorted(r['sku'] for r in out['inventory']), sorted(OTHERS))
        self.assertEqual(out['item_count'], 3)

    def test_production_feed_even_when_the_brand_is_in_scope(self):
        rows = [{'style': s, 'brand': 'NAUTICA', 'warehouse': 'TR', 'units': 500, 'production': 'ZZ26001'}
                for s in AMAZON + OTHERS]
        sc = self.scope(brands={'NAUTICA'}, brands_norm={'NAUTICA'})
        out = self.app._flt_production({'production': rows}, sc)
        self.assertEqual(sorted(r['style'] for r in out['production']), sorted(OTHERS))

    def test_overrides_allocations_apo_assignments(self):
        a, sc = self.app, self.scope(all=True)
        ov = a._flt_overrides({'overrides': {s: {'color': 'White'} for s in AMAZON + OTHERS}}, sc)
        self.assertEqual(sorted(ov['overrides']), sorted(OTHERS))
        al = a._flt_alloc({'allocations': [{'sku': s, 'qty': 5} for s in AMAZON + OTHERS]}, sc)
        self.assertEqual(sorted(r['sku'] for r in al['allocations']), sorted(OTHERS))
        apo = a._flt_apo({'apo': [{'style': s, 'qty': 5} for s in AMAZON + OTHERS]}, sc)
        self.assertEqual(sorted(r['style'] for r in apo['apo']), sorted(OTHERS))
        self.assertEqual(apo['count'], 3)
        de = a._flt_deductions({'assignments': {s: 'warehouse' for s in AMAZON + OTHERS}}, sc)
        self.assertEqual(sorted(de['assignments']), sorted(OTHERS))
        su = a._flt_suppression({'overrides': AMAZON + OTHERS}, sc)
        self.assertEqual(sorted(su['overrides']), sorted(OTHERS))


class CustomerExports(unittest.TestCase):
    """Every customer-format export payload: catalog links, staff and phone Customer View."""

    @classmethod
    def setUpClass(cls):
        cls.app = load_app()

    @contextmanager
    def ledger(self):
        a = self.app
        keep_rows, keep_retry = a._production_data, a._ledger_retry_after
        a._production_data = [{'style': 'ZZLEDGER01SLS', 'warehouse': 'TR', 'units': 1, 'production': 'ZZ1'}]
        a._ledger_retry_after = time.time() + 300
        try:
            yield
        finally:
            a._production_data = keep_rows
            a._ledger_retry_after = keep_retry

    def scrub(self, rows, view_mode, scope=None):
        with self.ledger(), self.app.app.app_context():
            if scope is not None:
                self.app.g._catalog_scope = scope
            return self.app._customer_export_scrub([dict(r) for r in rows], view_mode, True, True, True)

    def test_scrub_drops_amazon_in_every_view(self):
        rows = [export_row(s) for s in AMAZON + OTHERS]
        for vm in ('all', 'ats', 'incoming'):
            for scope in (None, {'all': True}):
                out = self.scrub(rows, vm, scope)
                self.assertEqual(sorted(r['sku'] for r in out), sorted(OTHERS), (vm, scope))
                self.assertEqual([r['total_ats'] for r in out], [100, 100, 100])

    def test_routes(self):
        """POST /export, /export-multi and /export-overseas-summary: customer format drops
        Amazon styles, the admin format keeps them."""
        a = self.app
        seen = {}
        saved = {k: getattr(a, k) for k in ('build_brand_excel', 'build_multi_brand_excel',
                                            'build_overseas_summary_excel', '_fresh_prepack_defaults')}
        a.build_brand_excel = lambda fname, data, *x, **k: seen.__setitem__('single', [r['sku'] for r in data]) or b'x'
        a.build_multi_brand_excel = lambda tabs, *x, **k: seen.__setitem__(
            'multi', [[r['sku'] for r in t['items']] for t in tabs]) or b'x'
        a.build_overseas_summary_excel = lambda fname, data, *x, **k: seen.__setitem__(
            'summary', [r['sku'] for r in data]) or b'x'
        a._fresh_prepack_defaults = lambda: [{'id': 'zz'}]
        rows = [export_row(s) for s in AMAZON + OTHERS]
        try:
            with self.ledger():
                c = a.app.test_client()
                for cust in (True, False):
                    r = c.post('/export', json={'data': rows, 'catalog_mode': cust, 'view_mode': 'ats',
                                                'nj_stripped': True, 'abfi_stripped': True,
                                                'hidden_landing_stripped': True})
                    self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:300])
                    self.assertEqual(sorted(seen['single']), sorted(OTHERS if cust else AMAZON + OTHERS))
                    r = c.post('/export-multi', json={'brands': [{'brand_name': 'Z', 'items': rows}],
                                                      'catalog_mode': cust, 'view_mode': 'ats',
                                                      'nj_stripped': True, 'abfi_stripped': True,
                                                      'hidden_landing_stripped': True})
                    self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:300])
                    self.assertEqual(sorted(seen['multi'][0]), sorted(OTHERS if cust else AMAZON + OTHERS))
                    r = c.post('/export-overseas-summary', json={'data': rows, 'catalog_mode': cust})
                    self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:300])
                    self.assertEqual(sorted(seen['summary']), sorted(OTHERS if cust else AMAZON + OTHERS))
                # a customer sheet of Amazon styles only has nothing to print
                r = c.post('/export', json={'data': [export_row(s) for s in AMAZON], 'catalog_mode': True,
                                            'view_mode': 'ats', 'nj_stripped': True, 'abfi_stripped': True})
                self.assertEqual(r.status_code, 400)
        finally:
            for k, v in saved.items():
                setattr(a, k, v)


class LineSheets(unittest.TestCase):
    """build_line_sheet (MCP connector, platform chat, mailbox)."""

    @classmethod
    def setUpClass(cls):
        cls.app = load_app()

    def setUp(self):
        a = self.app
        self._saved = {k: getattr(a, k) for k in (
            '_ai_agent_agg_inventory', '_ai_agent_enrich', 'build_multi_brand_excel', 'get_s3',
            '_production_data', '_fresh_prepack_defaults', '_hidden_landing_maps', '_pres_stock_cards')}
        self.built = {}
        agg = {}
        for s in AMAZON + OTHERS:
            r = inv_row(s, brand='NAUTICA', wh=300)
            r.update(style=s, nj=0, abfi=0)
            agg[s] = r
        a._ai_agent_agg_inventory = lambda: agg
        a._ai_agent_enrich = lambda r: ('White Solid', 'Slim Fit', 'Poly')
        a._production_data = []
        a._fresh_prepack_defaults = lambda: None
        a._hidden_landing_maps = lambda: ({}, {})
        a._pres_stock_cards = lambda source, cv, spec, params: {
            'cards': [{'sku': s, 'base': s, 'number': 300} for s in agg
                      if not (cv and a._is_amazon_style(s)) and (not spec['sku_set'] or s in spec['sku_set'])],
            'stats': {'orders_feed_ok': True}}

        def fake_excel(tabs, *args, **kw):
            self.built['tabs'] = tabs
            return b'xlsx'
        a.build_multi_brand_excel = fake_excel

        class S3:
            def put_object(_s, **kw):
                pass
        a.get_s3 = lambda: S3()

    def tearDown(self):
        for k, v in self._saved.items():
            setattr(self.app, k, v)

    def skus(self):
        return sorted(it['sku'] for t in self.built['tabs'] for it in t['items'])

    def test_curated_list_names_what_it_left_off(self):
        out = self.app._ai_tool_build_line_sheet({'customer_view': True, 'tabs': [
            {'title': 'Picks', 'skus': AMAZON + OTHERS, 'stock': 'warehouse'}]})
        self.assertNotIn('error', out)
        self.assertEqual(self.skus(), sorted(OTHERS))
        entry = next(e for e in out['tabs'] if e.get('tab') == 'Picks')
        self.assertEqual(entry['amazon_styles_left_off'], AMAZON)

    def test_filter_tab_counts_what_it_left_off(self):
        out = self.app._ai_tool_build_line_sheet({'customer_view': True, 'tabs': [
            {'title': 'All', 'brand': 'NAUTICA', 'stock': 'warehouse'}]})
        self.assertEqual(self.skus(), sorted(OTHERS))
        entry = next(e for e in out['tabs'] if e.get('tab') == 'All')
        self.assertEqual(entry['amazon_styles_left_off'], 3)

    def test_an_amazon_only_tab_explains_itself(self):
        out = self.app._ai_tool_build_line_sheet({'customer_view': True, 'tabs': [
            {'title': 'Amz', 'skus': AMAZON, 'stock': 'warehouse'},
            {'title': 'Rest', 'skus': OTHERS, 'stock': 'warehouse'}]})
        entry = next(e for e in out['tabs'] if e.get('tab') == 'Amz')
        self.assertTrue(entry.get('skipped'))
        self.assertEqual(entry['amazon_styles_left_off'], AMAZON)

    def test_split_by_brand_ignores_amazon_in_customer_view(self):
        agg = self.app._ai_agent_agg_inventory()
        agg['AMDKZZ907SLS'] = dict(inv_row('AMDKZZ907SLS', brand='DKNY', wh=9000), style='AMDKZZ907SLS',
                                   nj=0, abfi=0)
        tabs = self.app._line_sheet_split_by_brand({'stock': 'warehouse', 'split_by_brand': True},
                                                   customer_view=True)
        self.assertEqual([t['title'] for t in tabs], ['Nautica'])   # no Amazon-only DKNY tab

    def test_admin_sheet_keeps_amazon(self):
        out = self.app._ai_tool_build_line_sheet({'tabs': [
            {'title': 'Picks', 'skus': AMAZON + OTHERS, 'stock': 'warehouse'}]})
        self.assertNotIn('error', out)
        self.assertEqual(self.skus(), sorted(AMAZON + OTHERS))
        self.assertFalse(any('amazon_styles_left_off' in e for e in out['tabs']))


if __name__ == '__main__':
    unittest.main()

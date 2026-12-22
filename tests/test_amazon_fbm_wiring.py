"""The daily FBM stock update inside the API (Dec 22 2026): its two routes, who may call them, the
gate entries and the NJ stock the server hands the agent. Offline; synthetic styles and made-up
addresses only."""
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _support import load_app  # noqa: E402

OWNER, HELPER = 'owner@example.test', 'helper@example.test'


class FakeAgent:
    def __init__(self):
        self.calls = []

    def settings(self):
        return {'david': OWNER, 'approvers': [OWNER, HELPER]}

    def fbm_update(self, now=None, dry_run=False, force=False):
        self.calls.append((dry_run, force))
        return {'status': 'dry_run' if dry_run else 'updated', 'day': '2026-12-23',
                'counts': {'listings': 3, 'raise': 2, 'lower': 1}, 'rows': [{'sku': 'AMZZSU901SLS-M-FBM'}]}

    def fbm_last(self):
        return {'status': 'dry_run', 'rows': [{'sku': 'AMZZSU901SLS-M-FBM', 'amazon': 0, 'nj': 6, 'target': 4}]}


class FbmRouteTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.a = load_app()

    def setUp(self):
        a = self.a
        self.saved = {n: getattr(a, n) for n in ('_request_identity', '_amazon_agent', '_inventory')}
        self.ident = {'tier': 'machine'}
        a._request_identity = lambda: self.ident
        self.agent = FakeAgent()
        a._amazon_agent = self.agent
        self.client = a.app.test_client()

    def tearDown(self):
        self._wait()
        for n, v in self.saved.items():
            setattr(self.a, n, v)

    def _wait(self):
        for _ in range(200):
            t = self.a._amz_job['thread']
            if t is None or not t.is_alive():
                return
            time.sleep(0.02)

    def test_registered_and_gated(self):
        rules = {r.rule for r in self.a.app.url_map.iter_rules()}
        self.assertIn('/admin/amazon/fbm', rules)
        self.assertIn('/admin/amazon/fbm/last', rules)
        self.assertIn('/admin/amazon/fbm/last', self.a._AUTHZ_MACHINE_EXTRA)
        self.assertNotIn('/admin/amazon/fbm', self.a._AUTHZ_MACHINE_EXTRA)      # the write route is POST only
        self.assertEqual(405, self.client.get('/admin/amazon/fbm').status_code)
        self.assertEqual(405, self.client.post('/admin/amazon/fbm/last', json={}).status_code)

    def test_it_is_a_preview_unless_asked(self):
        for body, want in (({}, (True, False)), ({'force': True}, (True, False)),
                           ({'dry_run': 'false'}, (True, False)),      # only a real false writes
                           ({'dry_run': False}, (False, False)), ({'dry_run': False, 'force': True}, (False, True))):
            r = self.client.post('/admin/amazon/fbm', json=body)
            self.assertEqual(202, r.status_code)
            self.assertEqual(want, (r.get_json()['dry_run'], r.get_json()['force']))
            self._wait()
            self.assertEqual(want, self.agent.calls[-1])
        last = self.a._amz_job['last']
        self.assertEqual((True, False, 'updated'), (last['fbm'], last['dry_run'], last['result']['status']))
        self.assertNotIn('rows', last['result'])                    # the job note carries counts, not listings

    def test_only_david_or_the_machine_key_may_run_it(self):
        self.ident = {'tier': 'staff', 'email': HELPER}             # an approver, not David
        self.assertEqual(403, self.client.post('/admin/amazon/fbm', json={}).status_code)
        self.assertEqual(200, self.client.get('/admin/amazon/fbm/last').status_code)
        self.ident = {'tier': 'staff', 'email': 'colleague@example.test'}
        self.assertEqual(403, self.client.get('/admin/amazon/fbm/last').status_code)
        self.ident = {'tier': 'staff', 'email': OWNER.upper()}
        self.assertEqual(202, self.client.post('/admin/amazon/fbm', json={}).status_code)
        self._wait()
        self.assertEqual([(True, False)], self.agent.calls)

    def test_the_gate_lets_the_machine_key_through(self):
        a = self.a
        saved = a.AUTH_MODE
        try:
            a.AUTH_MODE = 'on'
            self.assertEqual(202, self.client.post('/admin/amazon/fbm', json={}).status_code)
            self._wait()
            self.assertEqual(4, self.client.get('/admin/amazon/fbm/last').get_json()['rows'][0]['target'])
            self.ident = None
            self.assertEqual(401, self.client.post('/admin/amazon/fbm', json={}).status_code)
            self.assertEqual(401, self.client.get('/admin/amazon/fbm/last').status_code)
        finally:
            a.AUTH_MODE = saved

    def _count_file(self, header, rows):
        import io
        import openpyxl
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.append(header)
        for r in rows:
            ws.append(r)
        buf = io.BytesIO()
        wb.save(buf)
        return buf.getvalue()

    def test_the_agent_gets_the_nj_warehouses_own_newest_count(self):
        a = self.a
        saved = {n: getattr(a, n) for n in ('_nj_dropbox_json', '_dropbox_download_path')}
        asked = []
        entries = [{'.tag': 'file', 'name': 'VEGR_Inventory_2026-12-21.xlsx', 'path_lower': '/x/old.xlsx',
                    'server_modified': '2026-12-22T03:07:10Z'},
                   {'.tag': 'file', 'name': 'VEGR_Inventory_2026-12-22.xlsx', 'path_lower': '/x/new.xlsx',
                    'server_modified': '2026-12-23T03:07:10Z'},
                   {'.tag': 'file', 'name': 'notes.xlsx', 'path_lower': '/x/notes.xlsx'},
                   {'.tag': 'folder', 'name': 'VEGR_Inventory_2026-12-30.xlsx'}]
        head = ['Item', 'Style', 'Alt Item 1', 'Default Cfg', 'On Hand', 'On Hold', 'Open Order Units', 'Available']
        data = self._count_file(head, [['AMZZSU901SLS-M-FBA', 'AMZZSU901SLS', '', 36, 9, 0, 3, 6],
                                       ['AMZZSU902SLP 15-15.5 32', 'AMZZSU902SLP', '', 18, 22, 0, 0, 22],
                                       ['AMZZSU903SLS-L', 'AMZZSU903SLS', '', 36, 0, 0, 2, -2],
                                       ['AMZZSU904SLS-L', 'AMZZSU904SLS', '', 36, 1, 0, 0, None], [None] * 8])
        try:
            a._nj_dropbox_json = lambda url, body, timeout=20: {'entries': entries, 'has_more': False}
            a._dropbox_download_path = lambda path, timeout=60: (asked.append(path), data)[1]
            got = a._amz_nj_stock()
            self.assertEqual(['/x/new.xlsx'], asked)                      # the newest count, by its date
            self.assertEqual(('2026-12-23T03:07:10Z', 'VEGR_Inventory_2026-12-22.xlsx'),
                             (got['synced_at'], got['file']))             # when the warehouse counted
            self.assertEqual([('AMZZSU901SLS-M-FBA', 6), ('AMZZSU902SLP 15-15.5 32', 22), ('AMZZSU903SLS-L', -2),
                              ('AMZZSU904SLS-L', 0)], got['rows'])        # what it has free, not what is on hand
            self.assertNotIn('problem', got)
            # a count that cannot be read is a problem, never an older number
            a._dropbox_download_path = lambda path, timeout=60: None
            bad = a._amz_nj_stock()
            self.assertEqual(([], None), (bad['rows'], bad['synced_at']))
            self.assertIn('could not download', bad['problem'])
            a._dropbox_download_path = lambda path, timeout=60: self._count_file(head[:5], [['AMZZSU901SLS-M-FBA', '', '', 36, 9]])
            self.assertIn('no Available column', a._amz_nj_stock()['problem'])
            a._nj_dropbox_json = lambda url, body, timeout=20: {'entries': [], 'has_more': False}
            self.assertIn('no VEGR_Inventory', a._amz_nj_stock()['problem'])
        finally:
            for n, v in saved.items():
                setattr(a, n, v)


if __name__ == '__main__':
    unittest.main()

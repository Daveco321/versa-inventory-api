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

    def test_the_agent_gets_every_rows_own_nj_figure(self):
        self.a._inventory = {'items': [{'sku': 'AMZZSU901SLS-M-FBA', 'nj': 6, 'tr': 300},
                                       {'sku': 'AMZZSU901SLS', 'nj': 0, 'tr': 720},
                                       {'sku': 'AMZZSU902SLP-14-32', 'nj': '22'},
                                       {'sku': 'AMZZSU903SLS-L', 'nj': -3}, {'sku': 'AMZZSU904SLS-L'}, {'sku': ' '}],
                             'last_sync': '2026-12-23T15:02:00.123456Z'}
        got = self.a._amz_nj_stock()
        self.assertEqual('2026-12-23T15:02:00.123456Z', got['synced_at'])
        self.assertEqual([('AMZZSU901SLS-M-FBA', 6), ('AMZZSU901SLS', 0), ('AMZZSU902SLP-14-32', 22),
                          ('AMZZSU903SLS-L', -3), ('AMZZSU904SLS-L', 0)], got['rows'])
        self.a._inventory = {'items': [], 'last_sync': None}
        self.assertEqual({'rows': [], 'synced_at': None}, self.a._amz_nj_stock())


if __name__ == '__main__':
    unittest.main()

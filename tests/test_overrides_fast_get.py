"""GET /overrides from a per-version cache (Dec 3 2026).

A colour and photo saved in the style editor did not show on the cards: the
30MB overrides file took longer than the desktop's 20 s wait, three
tries in a row, so the page ran with no overrides at all. The route used to
download, parse and serialise the whole file on every call. Now it checks the S3
version with a HEAD, reloads only when that moved, and reuses one body per version."""
import base64
import json
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _support import load_app


class _S3:
    def __init__(self, etag):
        self.etag = etag
        self.heads = 0
        self.fail = False

    def head_object(self, **_k):
        self.heads += 1
        if self.fail:
            raise RuntimeError('S3 unreachable')
        return {'ETag': '"%s"' % self.etag}


class FastOverridesGet(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.app = load_app()
        cls.client = cls.app.app.test_client()

    def keep(self, obj, name):
        self.addCleanup(setattr, obj, name, getattr(obj, name))

    def setUp(self):
        a = self.app
        for n in ('_style_overrides', '_s3_overrides_etag', 'get_s3', '_overrides_loaded',
                  'load_overrides_from_s3', '_worker_initialized', '_load_saved_catalogs_cached'):
            self.keep(a, n)
        a._worker_initialized = True
        import email_agent
        self.keep(email_agent, '_sweeper_started')
        email_agent._sweeper_started = True
        a._overrides_loaded = True
        self.addCleanup(a._ovr_full.update, dict(a._ovr_full))
        a._ovr_full.update(etag=None, body=None)
        photo = 'data:image/jpeg;base64,' + base64.b64encode(b'\xff\xd8beige\xff\xd9' * 50).decode()
        self.map1 = {
            'ZZOVR001SSB': {'color': 'Desert Sand Solid', 'image': photo},
            'ZZOVR001SSS': {'color': 'Desert Sand Solid', 'image': photo},
            'ZZOVR002SLS': {'fit': 'Slim Fit'},
        }
        a._style_overrides = self.map1
        a._s3_overrides_etag = 'e1'
        self.s3 = _S3('e1')
        a.get_s3 = lambda: self.s3
        self.loads = []
        a.load_overrides_from_s3 = lambda: self.loads.append(1)

    def get(self, path='/overrides'):
        r = self.client.get(path)
        self.assertEqual(200, r.status_code, r.data[:200])
        return r

    def test_same_bytes_as_before_and_no_reload(self):
        r = self.get()
        with self.app.app.test_request_context('/'):
            old = self.app.jsonify({"overrides": self.map1}).get_data()
        self.assertEqual(old, r.data)                       # identical to the old jsonify body
        self.assertEqual('application/json', r.mimetype)
        self.assertEqual(self.map1, json.loads(r.data)['overrides'])
        self.assertEqual([], self.loads)                    # version unchanged: no 30MB re-read
        self.assertEqual(1, self.s3.heads)                  # but the version WAS checked

    def test_body_built_once_per_version(self):
        a = self.app
        calls = []
        real = a.jsonify
        a.jsonify = lambda *x, **k: (calls.append(1), real(*x, **k))[1]
        self.addCleanup(setattr, a, 'jsonify', real)
        b1 = self.get().data
        b2 = self.get().data
        self.assertEqual(b1, b2)
        self.assertEqual(1, len(calls))
        self.assertEqual(2, self.s3.heads)

    def test_a_save_on_another_worker_shows_at_once(self):
        a = self.app
        self.get()
        new = dict(self.map1, ZZOVR003SLS={'color': 'Navy Solid'})

        def reload():
            self.loads.append(1)
            a._style_overrides = new
            a._s3_overrides_etag = 'e2'
        a.load_overrides_from_s3 = reload
        self.s3.etag = 'e2'
        body = json.loads(self.get().data)
        self.assertEqual(new, body['overrides'])
        self.assertEqual([1], self.loads)
        self.get()
        self.assertEqual([1], self.loads)                   # e2 is cached now

    def test_a_save_on_this_worker_rebuilds_the_body(self):
        a = self.app
        self.get()
        a._style_overrides = dict(self.map1, ZZOVR004SLS={'color': 'Black Solid'})
        a._s3_overrides_etag = 'e3'                          # what save_overrides_to_s3 leaves
        self.s3.etag = 'e3'
        body = json.loads(self.get().data)
        self.assertEqual('Black Solid', body['overrides']['ZZOVR004SLS']['color'])
        self.assertEqual([], self.loads)

    def test_unreadable_version_falls_back_to_a_full_reload(self):
        self.s3.fail = True
        body = json.loads(self.get().data)
        self.assertEqual(self.map1, body['overrides'])
        self.assertEqual([1], self.loads)
        self.get()
        self.assertEqual([1, 1], self.loads)                # every call, like the old route

    def test_no_version_means_no_caching(self):
        a = self.app
        a._s3_overrides_etag = None
        self.s3.fail = True
        self.get()
        a._style_overrides = {'ZZOVR009SLS': {'fit': 'Slim Fit'}}
        body = json.loads(self.get().data)
        self.assertEqual({'ZZOVR009SLS': {'fit': 'Slim Fit'}}, body['overrides'])
        self.assertIsNone(a._ovr_full['body'])

    def test_waits_for_a_worker_still_loading(self):
        a = self.app
        a._overrides_loaded = False

        def finish():
            a._overrides_loaded = True
        t = threading.Timer(0.3, finish)
        t.start()
        self.addCleanup(t.cancel)
        self.assertEqual(self.map1, json.loads(self.get().data)['overrides'])

    def test_catalog_link_gets_only_its_styles(self):
        a = self.app
        a._load_saved_catalogs_cached = lambda max_age=60: [
            {'slug': 'zzcatov1', 'name': 'Z Test', 'url': 'https://x.test/?skus=ZZOVR001SSB'}]
        seen = []
        real = a._flt_overrides
        a._flt_overrides = lambda d, s: (seen.append(1), real(d, s))[1]
        self.addCleanup(setattr, a, '_flt_overrides', real)
        r = self.get('/overrides?catalog_slug=zzcatov1')
        self.assertEqual('zzcatov1', r.headers.get('X-Catalog-Scope'))
        self.assertEqual(['ZZOVR001SSB'], list(json.loads(r.data)['overrides']))
        self.assertEqual(1, len(seen))                      # filtered once, in the route
        self.assertIsNone(a._ovr_full['body'])              # the full body was never built

    def test_unknown_catalog_slug_still_refused_when_auth_is_on(self):
        a = self.app
        self.keep(a, 'AUTH_MODE')
        a.AUTH_MODE = 'on'
        a._load_saved_catalogs_cached = lambda max_age=60: []
        r = self.client.get('/overrides?catalog_slug=zznope99')
        self.assertEqual(401, r.status_code)

    def test_other_scoped_feeds_are_still_filtered(self):
        a = self.app
        a._load_saved_catalogs_cached = lambda max_age=60: [
            {'slug': 'zzcatov2', 'name': 'Z Test', 'url': 'https://x.test/?skus=ZZOVR001SSB'}]
        with a.app.test_request_context('/deduction-assignments?catalog_slug=zzcatov2'):
            a.g.pop('_catalog_scope', None)
            a.authz_gate()
            resp = a.jsonify({'assignments': {'ZZOVR001SSB': 'warehouse', 'ZZOVR002SLS': 'overseas'}})
            resp = a.apply_catalog_scope(resp)
        self.assertEqual({'ZZOVR001SSB': 'warehouse'}, json.loads(resp.get_data())['assignments'])

    def test_lite_feed_is_unchanged(self):
        a = self.app
        self.addCleanup(a._ovr_lite.update, dict(a._ovr_lite))
        a._ovr_lite.update(etag=None, body=None, by_hash={}, checked=0.0, retired={})
        body = json.loads(self.get('/overrides?lite=1').data)
        self.assertTrue(body['lite'])
        self.assertTrue(body['overrides']['ZZOVR001SSB']['image'].startswith('/image/ovr/'))


if __name__ == '__main__':
    unittest.main()

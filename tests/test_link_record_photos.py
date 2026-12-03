"""/image for a style whose override record holds a LINK to its own STYLE OVERRIDES
file (Dec 3 2026). _fetch_raw_image base64-decoded the record's image field without
checking it was a data: photo. For about one link in four that decode does not fail
and returned 72 bytes of junk, which /image served as the photo. A link record now
goes on to the S3 file, the same photo the link points at."""
import base64
import binascii
import os
import sys
import unittest
from io import BytesIO

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from _support import load_app

from PIL import Image


def _jpeg(color):
    out = BytesIO()
    Image.new('RGB', (40, 50), color).save(out, format='JPEG', quality=90)
    return out.getvalue()


class _Resp:
    def __init__(self, status, content=b'', ct=''):
        self.status_code = status
        self.content = content
        self.headers = {'Content-Type': ct}


class LinkRecordPhotos(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.app = load_app()
        cls.client = cls.app.app.test_client()

    def keep(self, obj, name):
        self.addCleanup(setattr, obj, name, getattr(obj, name))

    def setUp(self):
        a = self.app
        for n in ('_style_overrides', 'http_requests', '_worker_initialized'):
            self.keep(a, n)
        a._worker_initialized = True
        import email_agent
        self.keep(email_agent, '_sweeper_started')
        email_agent._sweeper_started = True
        saved_web = dict(a._web_img_cache)
        self.addCleanup(lambda: (a._web_img_cache.clear(), a._web_img_cache.update(saved_web)))
        a._thumb_drop()
        self.addCleanup(a._thumb_drop)
        self.link_of = lambda k: f'{a.S3_OVERRIDES_IMG_URL}/{k}.jpg'
        # a key whose link base64-decodes WITHOUT an error, like TMDKPK055SLP-V's
        self.key = None
        for i in range(1, 400):
            k = f'ZZDKPK{i:03d}SLP-V'
            try:
                base64.b64decode(self.link_of(k))
            except (binascii.Error, ValueError):
                continue
            self.key = k
            break
        self.assertIsNotNone(self.key)
        self.file_photo = _jpeg((200, 180, 150))
        self.gets = []

        class FakeHttp:
            def get(s, url, headers=None, timeout=None):
                self.gets.append(url)
                if url == self.link_of(self.key):
                    return _Resp(200, self.file_photo, 'image/jpeg')
                return _Resp(404)
        a.http_requests = FakeHttp()

    def test_the_link_decodes_to_junk_without_the_fix(self):
        junk = base64.b64decode(self.link_of(self.key))
        self.assertLess(len(junk), 100)
        self.assertNotEqual(b'\xff\xd8', junk[:2])

    def test_a_link_record_serves_its_own_file(self):
        a = self.app
        a._style_overrides = {self.key: {'image': self.link_of(self.key), 'color': 'Tan'}}
        raw, ct = a._fetch_raw_image(self.key, 'DKNY')
        self.assertEqual(self.file_photo, raw)
        self.assertEqual('image/jpeg', ct)
        self.assertEqual(self.link_of(self.key), self.gets[0])

    def test_the_route_serves_the_photo_not_junk(self):
        a = self.app
        a._style_overrides = {self.key: {'image': self.link_of(self.key)}}
        a._web_img_cache.pop(self.key, None)
        r = self.client.get('/image/' + self.key + '?brand=DKNY')
        self.assertEqual(200, r.status_code)
        self.assertEqual(self.file_photo, r.data)

    def test_an_embedded_photo_still_wins(self):
        a = self.app
        mine = _jpeg((10, 20, 30))
        a._style_overrides = {self.key: {'image': 'data:image/jpeg;base64,' + base64.b64encode(mine).decode()}}
        raw, ct = a._fetch_raw_image(self.key, 'DKNY')
        self.assertEqual(mine, raw)
        self.assertEqual([], self.gets)

    def test_a_record_without_a_photo_falls_through(self):
        a = self.app
        a._style_overrides = {self.key: {'color': 'Tan'}}
        raw, _ct = a._fetch_raw_image(self.key, 'DKNY')
        self.assertEqual(self.file_photo, raw)


if __name__ == '__main__':
    unittest.main()

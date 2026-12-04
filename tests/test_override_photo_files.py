"""Override photos become S3 files after a save (Dec 3 2026).

A photo saved in the style editor arrives embedded (base64) in style_overrides.json.
Once nobody has saved overrides for a minute, _ovr_photos_to_files writes each one to
STYLE OVERRIDES/<KEY>.jpg (read back) and turns that record's image into the link of
its own file. Keys with spaces (size rows such as 'KHGBWS001RFB 16-16.5 32') move too:
every reader handles such a name. Synthetic keys (ZZ); no test touches the network.

Run: python -B -m unittest tests.test_override_photo_files
"""
import base64
import hashlib
import io
import json
import unittest
from datetime import datetime, timedelta, timezone

from tests._support import load_app


def _jpeg_bytes(color):
    from PIL import Image
    buf = io.BytesIO()
    Image.new('RGB', (8, 8), color).save(buf, 'JPEG')
    return buf.getvalue()


def _uri(b):
    return 'data:image/jpeg;base64,' + base64.b64encode(b).decode()


class _Body:
    def __init__(self, b):
        self.b = b

    def read(self):
        return self.b


class FakeS3:
    """The overrides file plus the STYLE OVERRIDES folder, with conditional writes."""

    def __init__(self, app, overrides, saved_ago=300, files=None):
        self.app = app
        self.objects = {}
        self.puts = []
        self.on_photo_put = None
        self.fail_keys = set()
        self.set_overrides(overrides, saved_ago)
        for name, b in (files or {}).items():
            self._store(app._OVR_IMG_PREFIX + name, b, 3600)

    def _store(self, key, body, ago=0):
        self.objects[key] = (body, hashlib.md5(body).hexdigest(),
                             datetime.now(timezone.utc) - timedelta(seconds=ago))

    def set_overrides(self, data, ago=300):
        self._store(self.app.S3_OVERRIDES_KEY, json.dumps(data).encode('utf-8'), ago)

    def overrides(self):
        return json.loads(self.objects[self.app.S3_OVERRIDES_KEY][0])

    def file(self, name):
        got = self.objects.get(self.app._OVR_IMG_PREFIX + name)
        return got[0] if got else None

    def head_object(self, Bucket, Key):
        from botocore.exceptions import ClientError
        if Key not in self.objects:
            raise ClientError({'Error': {'Code': '404'}}, 'HeadObject')
        b, e, m = self.objects[Key]
        return {'ETag': f'"{e}"', 'ContentLength': len(b), 'LastModified': m}

    def get_object(self, Bucket, Key):
        b, e, _m = self.objects[Key]
        return {'Body': _Body(b), 'ETag': f'"{e}"'}

    def put_object(self, Bucket, Key, Body, ContentType=None, IfMatch=None):
        from botocore.exceptions import ClientError
        body = Body if isinstance(Body, bytes) else Body.encode('utf-8')
        if IfMatch is not None and Key in self.objects and IfMatch.strip('"') != self.objects[Key][1]:
            raise ClientError({'Error': {'Code': 'PreconditionFailed'}}, 'PutObject')
        if Key.startswith(self.app._OVR_IMG_PREFIX):
            name = Key[len(self.app._OVR_IMG_PREFIX):]
            if name in self.fail_keys:
                raise OSError('upload failed')
            if self.on_photo_put:
                hook, self.on_photo_put = self.on_photo_put, None
                hook()
        self._store(Key, body)
        self.puts.append((Key, IfMatch))
        return {'ETag': '"%s"' % self.objects[Key][1]}

    def list_objects_v2(self, Bucket, Prefix, MaxKeys=1000, ContinuationToken=None):
        return {'Contents': [{'Key': k, 'ETag': f'"{e}"', 'Size': len(b)}
                             for k, (b, e, _m) in self.objects.items() if k.startswith(Prefix)],
                'IsTruncated': False}


SPACE = 'KHZZWS901RFB 16-16.5 32'


class _Base(unittest.TestCase):
    NAMES = ('get_s3', '_style_overrides', '_s3_overrides_etag', '_overrides_loaded',
             '_invalidate_cloudfront', '_backup_overrides_to_s3', 'trigger_background_generation',
             '_ovr_auto_schedule', 'http_requests', '_worker_initialized')

    @classmethod
    def setUpClass(cls):
        cls.app = load_app()

    def setUp(self):
        a = self.app
        self.saved = {n: getattr(a, n) for n in self.NAMES}
        self.seen = dict(a._s3_etag_seen)
        self.img = dict(a._img_cache)
        self.web = dict(a._web_img_cache)
        a._invalidate_cloudfront = lambda paths: None
        a._backup_overrides_to_s3 = lambda d: None
        a.trigger_background_generation = lambda: None
        a._overrides_loaded = True
        a._worker_initialized = True              # no start-up sync in these tests
        import email_agent
        self.addCleanup(setattr, email_agent, '_sweeper_started', email_agent._sweeper_started)
        email_agent._sweeper_started = True
        with a._overrides_lock:
            a._style_overrides = {}
            a._s3_overrides_etag = None
        self.photo = {n: _jpeg_bytes(c) for n, c in
                      (('A', 'red'), ('B', 'blue'), ('E', 'green'), ('Z', 'white'))}

    def tearDown(self):
        a = self.app
        for n, v in self.saved.items():
            setattr(a, n, v)
        a._s3_etag_seen.clear()
        a._s3_etag_seen.update(self.seen)
        a._img_cache.clear()
        a._img_cache.update(self.img)
        a._web_img_cache.clear()
        a._web_img_cache.update(self.web)

    def use(self, s3):
        self.app.get_s3 = lambda: s3
        return s3

    def link(self, key, photo):
        """The link a moved record gets: its own file, versioned by the photo."""
        return self.app._ovr_link(key, hashlib.md5(self.photo[photo]).hexdigest())


class NameRule(_Base):

    def plan(self, overrides, **kw):
        plan, _data = self.app._ovr_move_plan(overrides, {}, **kw)
        return {w['file']: w['action'] for w in plan['writes']}, {k['key'] for k in plan['kept']}

    def test_a_size_row_with_spaces_gets_its_own_file_and_no_base_copy(self):
        writes, kept = self.plan({SPACE: {'image': _uri(self.photo['A'])},
                                  '4W-ZZBL 2XL': {'image': _uri(self.photo['B'])},
                                  'BLZZ9270 L': {'image': _uri(self.photo['E'])}})
        self.assertEqual({SPACE + '.jpg': 'new', '4W-ZZBL 2XL.jpg': 'new', 'BLZZ9270 L.jpg': 'new'}, writes)
        self.assertEqual(set(), kept)

    def test_names_that_cannot_be_files_stay_embedded(self):
        bad = ['ZZ..A', 'ZZA//B', 'ZZA/./B', 'ZZPREFIX-', 'zzlower', ' ZZLEAD', 'ZZTRAIL ', 'ZZ+PLUS', 'ZZ#1']
        writes, kept = self.plan({k: {'image': _uri(self.photo['A'])} for k in bad})
        self.assertEqual({}, writes)
        self.assertEqual(set(bad), kept)

    def test_links(self):
        a = self.app
        self.assertEqual(a.S3_OVERRIDES_IMG_URL + '/BUZZLC059SSB.jpg', a._ovr_link('BUZZLC059SSB'))
        self.assertEqual(a.S3_OVERRIDES_IMG_URL + '/NAU-008-WHITE.jpg', a._ovr_link('NAU-008-WHITE'))
        self.assertEqual(a.S3_OVERRIDES_IMG_URL + '/KHZZWS901RFB%2016-16.5%2032.jpg', a._ovr_link(SPACE))
        self.assertEqual(a.S3_OVERRIDES_IMG_URL + '/BUZZLC059SSB.jpg?v=0123abcd',
                         a._ovr_link('BUZZLC059SSB', '0123abcdef0123abcdef0123abcdef01'))


class PhotosToFiles(_Base):

    def start_map(self):
        link_d = self.app._ovr_link('ZZDD')
        return {'ZZA': {'image': _uri(self.photo['A']), 'color': 'Tan Solid'},
                SPACE: {'image': _uri(self.photo['B'])},
                'ZZC': {'color': 'Navy'},
                'ZZDD': {'image': link_d},
                'ZZE-': {'image': _uri(self.photo['E'])}}

    def test_photos_move_and_every_other_field_stays(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map()))
        before = s3.overrides()
        res = a._ovr_photos_to_files()
        self.assertEqual('done', res['status'], res)
        self.assertEqual(sorted(['ZZA', SPACE]), res['linked'])
        self.assertEqual(self.photo['A'], s3.file('ZZA.jpg'))
        self.assertEqual(self.photo['B'], s3.file(SPACE + '.jpg'))
        after = s3.overrides()
        self.assertEqual({'image': self.link('ZZA', 'A'), 'color': 'Tan Solid'}, after['ZZA'])
        self.assertEqual({'image': self.link(SPACE, 'B')}, after[SPACE])
        for k in ('ZZC', 'ZZDD', 'ZZE-'):          # no photo, a link already, a prefix record
            self.assertEqual(before[k], after[k])
        self.assertEqual([{'key': 'ZZE-', 'reason': 'key cannot be used as a file name'}], res['kept'])
        # the overrides write was conditional, and the state before was backed up first
        ovr_puts = [p for p in s3.puts if p[0] == a.S3_OVERRIDES_KEY]
        self.assertEqual(1, len(ovr_puts))
        self.assertIsNotNone(ovr_puts[0][1])
        self.assertEqual(before, json.loads(s3.objects[res['backup']][0]))
        # this worker holds the new map
        with a._overrides_lock:
            self.assertEqual(after, a._style_overrides)

    def test_nothing_happens_while_people_are_saving(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map(), saved_ago=20))
        res = a._ovr_photos_to_files()
        self.assertEqual('busy', res['status'])
        self.assertEqual([], s3.puts)

    def test_a_save_during_the_uploads_wins_and_the_next_pass_finishes(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map()))
        staff = dict(self.start_map(), ZZZ={'image': _uri(self.photo['Z'])})
        s3.on_photo_put = lambda: s3.set_overrides(staff, ago=0)
        res = a._ovr_photos_to_files()
        self.assertEqual('busy', res['status'], res)
        self.assertEqual(staff, s3.overrides())                  # the staff save is untouched
        self.assertEqual(self.photo['A'], s3.file('ZZA.jpg'))     # the files stay
        # later, once saving is quiet: no photo is uploaded twice
        s3.set_overrides(staff, ago=300)
        n_before = len(s3.puts)
        res = a._ovr_photos_to_files()
        self.assertEqual('done', res['status'], res)
        uploaded = [k for k, _m in s3.puts[n_before:] if k.startswith(a._OVR_IMG_PREFIX)]
        self.assertEqual([a._OVR_IMG_PREFIX + 'ZZZ.jpg'], uploaded)
        after = s3.overrides()
        self.assertEqual(self.link('ZZA', 'A'), after['ZZA']['image'])
        self.assertEqual(self.link('ZZZ', 'Z'), after['ZZZ']['image'])

    def test_a_conflicting_write_changes_nothing(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map()))
        real = a.save_overrides_to_s3
        res = {}

        def save_but_someone_was_faster(snap, if_match=None):
            s3.set_overrides(dict(self.start_map(), ZZQ={'color': 'Q'}), ago=0)
            return real(snap, if_match=if_match)
        a.save_overrides_to_s3 = save_but_someone_was_faster
        try:
            res = a._ovr_photos_to_files()
        finally:
            a.save_overrides_to_s3 = real
        self.assertEqual('busy', res['status'], res)
        self.assertEqual('Q', s3.overrides()['ZZQ']['color'])
        self.assertTrue(s3.overrides()['ZZA']['image'].startswith('data:'))

    def test_an_identical_file_is_not_uploaded_again(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map(), files={'ZZA.jpg': self.photo['A']}))
        res = a._ovr_photos_to_files()
        self.assertEqual('done', res['status'], res)
        self.assertEqual([SPACE], [w['key'] for w in res['written']])
        self.assertEqual(self.link('ZZA', 'A'), s3.overrides()['ZZA']['image'])

    def test_an_older_file_under_the_key_is_replaced(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map(), files={'ZZA.jpg': self.photo['Z']}))
        res = a._ovr_photos_to_files()
        self.assertEqual({'ZZA': 'overwrite', SPACE: 'new'}, {w['key']: w['action'] for w in res['written']})
        self.assertEqual(self.photo['A'], s3.file('ZZA.jpg'))

    def test_a_failed_upload_keeps_that_photo_embedded(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map()))
        s3.fail_keys = {SPACE + '.jpg'}
        res = a._ovr_photos_to_files()
        self.assertEqual('done', res['status'], res)
        self.assertEqual([SPACE], [f['key'] for f in res['failed']])
        after = s3.overrides()
        self.assertEqual(self.link('ZZA', 'A'), after['ZZA']['image'])
        self.assertEqual(self.start_map()[SPACE], after[SPACE])

    def test_nothing_to_move(self):
        a = self.app
        s3 = self.use(FakeS3(a, {'ZZC': {'color': 'Navy'}, 'ZZE-': {'image': _uri(self.photo['E'])}}))
        res = a._ovr_photos_to_files()
        self.assertEqual('nothing', res['status'])
        self.assertEqual([], s3.puts)

    def test_a_trial_moves_only_the_keys_asked_for(self):
        a = self.app
        s3 = self.use(FakeS3(a, self.start_map()))
        res = a._ovr_photos_to_files(only={SPACE})
        self.assertEqual([SPACE], res['linked'])
        after = s3.overrides()
        self.assertTrue(after['ZZA']['image'].startswith('data:'))
        self.assertEqual(self.link(SPACE, 'B'), after[SPACE]['image'])

    def test_export_caches_of_moved_photos_are_dropped(self):
        a = self.app
        self.use(FakeS3(a, self.start_map()))
        a._img_cache['sku:' + SPACE] = None          # 'checked, it has no own file' from before
        a._img_cache['ZZA'] = {'raw_bytes': b'old fallback'}
        a._web_img_cache['ZZA'] = (b'old', 'image/jpeg')
        res = a._ovr_photos_to_files()
        self.assertEqual('done', res['status'])
        self.assertNotIn('sku:' + SPACE, a._img_cache)
        self.assertNotIn('ZZA', a._img_cache)
        self.assertNotIn('ZZA', a._web_img_cache)


class ReadersOfASpaceKeyFile(_Base):

    def test_an_export_reads_the_same_file_the_link_points_to(self):
        import requests
        a = self.app
        gets = []
        photo = self.photo['B']

        class Resp:
            status_code = 200
            headers = {'Content-Type': 'image/jpeg'}
            content = photo

        class Http:
            def get(s, url, headers=None, timeout=None):
                gets.append(url)
                return Resp()
        a.http_requests = Http()
        with a._overrides_lock:
            a._style_overrides = {SPACE: {'image': a._ovr_link(SPACE)}}
        a._img_cache.pop('sku:' + SPACE, None)
        got = a.get_image_cached({'sku': SPACE, 'brand_abbr': 'BEENE'}, '')
        self.assertIsNotNone(got)
        self.assertEqual(1, len(gets))
        # requests sends the space as %20: exactly the file of the record's link
        self.assertEqual(a._ovr_link(SPACE), requests.Request('GET', gets[0]).prepare().url)
        self.assertTrue(self.link(SPACE, 'B').startswith(a._ovr_link(SPACE) + '?v='))


    def test_the_photo_audit_finds_the_file_of_a_versioned_space_link(self):
        import image_audit as ia
        a = self.app
        md5 = hashlib.md5(self.photo['B']).hexdigest()
        L = {'ovr': {SPACE + '.jpg': (md5, len(self.photo['B']))}, 'brand': {}, 'sync': {}, 'swatch': {}}
        ph = ia.resolve_photo({'sku': SPACE}, 'BEENE', {SPACE: {'image': a._ovr_link(SPACE, md5)}}, L, set())
        self.assertEqual('ALL INVENTORY Photos/STYLE OVERRIDES/' + SPACE + '.jpg', ph['key'])
        self.assertEqual(md5, ph['etag'])

class SaveSchedulesThePass(_Base):

    def post(self, payload):
        a = self.app
        s3 = self.use(FakeS3(a, {'ZZOLD': {'color': 'Old'}}))
        calls = []
        a._ovr_auto_schedule = lambda *args, **kw: calls.append(args)
        a.load_overrides_from_s3, real_load = (lambda: self._load(s3)), a.load_overrides_from_s3
        try:
            r = a.app.test_client().post('/overrides', json={'overrides': payload})
        finally:
            a.load_overrides_from_s3 = real_load
        self.assertEqual(200, r.status_code, r.get_data(as_text=True)[:300])
        return calls, s3

    def _load(self, s3):
        a = self.app
        with a._overrides_lock:
            a._style_overrides = s3.overrides()
            a._s3_overrides_etag = s3.objects[a.S3_OVERRIDES_KEY][1]

    def test_a_save_with_a_photo_schedules_a_pass_and_keeps_the_photo_for_now(self):
        calls, s3 = self.post({'ZZNEW': {'image': _uri(self.photo['A']), 'color': 'Red'}})
        self.assertEqual(1, len(calls))
        # what the page sent is what the server holds when the page checks its save
        self.assertEqual({'image': _uri(self.photo['A']), 'color': 'Red'}, s3.overrides()['ZZNEW'])

    def test_a_save_without_a_photo_schedules_nothing(self):
        calls, _s3 = self.post({'ZZNEW': {'color': 'Red'}, 'ZZL': {'image': self.app._ovr_link('ZZL')}})
        self.assertEqual([], calls)


if __name__ == '__main__':
    unittest.main()

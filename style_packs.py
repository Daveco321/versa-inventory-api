"""
style_packs.py: the size scale each style really ships in, kept up to date from the factories' files.

David, Dec 28 2026: "Fix my inventory platforms and AI BOTS and exports size scales to be correct and
automatically update based on production POs and packing lists, and have it site its source on the
inventory platform ... Don't show sources anywhere on customer catalogs, exports, or ai agent exports".

Where a style's size scale comes from, first one that has it:
    1. the Override Tool pack (set by hand; checked by the callers, never here)
    2. the newest packing list with the style: what was really packed
    3. the newest production order with the style
    4. the Prepack Defaults rules, then the built-in scales (both unchanged)

What is read
    - packing lists and production orders filed on Versa Docs, with the office sign-in that its
      5 minute production refresh brings along (handed over in memory, never on disk);
    - the packing list and production order folders on Dropbox, with this API's own Dropbox access.
Each file is read once (pack_reader.py) and only its result is kept. The whole pass runs outside the web
server ("python style_packs.py run", started by the 5 minute refresh), so it never adds to its memory.

Where it is kept
    STYLE_PACK_DIR on the shared disk, so every worker and a restarted server see the same packs.
    Nothing goes to S3: that bucket is public and the sources name factories and orders.

The switch
    switch.json {"on": true|false}. Off (the default until David's packs were checked): the files are
    read and the report is built, and nothing on the platform changes. STYLE_PACKS=off forces it off.

SOURCES ARE STAFF ONLY. pack_for() and catalog_payload() never carry one; only staff_payload() does.
"""
import hashlib
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import reduce
from math import gcd
from urllib.parse import quote

import pack_reader as _pr

PACK_DIR = os.environ.get('STYLE_PACK_DIR', '/var/data/style_packs')
READERS = 2                        # files read at the same time
READER_VERSION = {'packing_list': 3, 'production_po': 4}     # raise one to have those files read again with a better reader
MAX_FILE = 40 * 1024 * 1024
READ_SECONDS = 150                 # one workbook
RUN_SECONDS = 40 * 60              # one background run (a sign-in lasts an hour)
VD_LIST_GAP = 20 * 60              # seconds between two looks at Versa Docs' file list
DBX_LIST_GAP = 60 * 60             # and at the Dropbox folders
LISTS_FROM = os.environ.get('STYLE_PACK_LISTS_FROM', '2024-01-01')
ORDERS_FROM = os.environ.get('STYLE_PACK_ORDERS_FROM', '2025-01-01')
DBX_LISTS = os.environ.get('STYLE_PACK_DBX_LISTS', '/Versa Share Files/Packing Lists')
KINDS = ('packing_list', 'production_po')
KIND_LABEL = {'packing_list': 'Packing list', 'production_po': 'Production order'}

_SKIP_PATH = re.compile(r'cancel|template|recap|~\$|conflict|discrep|(?:^|/)old(?:/|\b)|testing|backup|leftover|'
                        r'left over|inspection|swatch|\bspecs?\b|container|invoice(?!.*(?:pl\b|packing))|documents/|archive/|warehouse list|'
                        r'ticket|\bupc|sample|copy of|- copy', re.I)

_SKIP_NAME = re.compile(r'cancel|template|discrep|recap|containers? detail', re.I)

_lock = threading.RLock()
_state = {'stamp': None, 'packs': {}, 'src': {}, 'version': '', 'on': False, 'counts': {}, 'changed_at': 0.0}
_runner = {'last_error': '', 'done': 0}      # of the running pass
_child = {'proc': None, 'at': 0.0}


def _now():
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


# ── Disk ─────────────────────────────────────────────────────────────────────
def _path(name):
    return os.path.join(PACK_DIR, name)


def _write(name, obj):
    os.makedirs(PACK_DIR, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.sp-', suffix='.json', dir=PACK_DIR)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(obj, f, ensure_ascii=False, separators=(',', ':'))
        os.replace(tmp, _path(name))
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _read(name, default):
    try:
        with open(_path(name), encoding='utf-8') as f:
            return json.load(f)
    except (OSError, ValueError):
        return default


def _stamp(name):
    try:
        st = os.stat(_path(name))
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def forced_off():
    return str(os.environ.get('STYLE_PACKS', '')).strip().lower() in ('off', '0', 'false')


def _sync():
    """Follow the shared files: whichever worker read the last document, all of them serve its result."""
    stamp = (_stamp('resolved.json'), _stamp('switch.json'))
    with _lock:
        if stamp == _state['stamp']:
            return
    data = _read('resolved.json', None)
    sw = _read('switch.json', {})
    with _lock:
        if stamp == _state['stamp']:
            return
        if data is None and stamp[0] is not None:
            _state['stamp'] = stamp          # unreadable for a moment: keep the last good packs
            return
        data = data or {}
        _state.update(stamp=stamp, packs=data.get('packs') or {}, src=data.get('src') or {},
                      version=data.get('version') or '', counts=data.get('counts') or {},
                      on=bool(sw.get('on')) and not forced_off(),
                      changed_at=max(float(data.get('changed_at') or 0), float(sw.get('at') or 0)))


def active():
    _sync()
    with _lock:
        return _state['on'] and bool(_state['packs'])


def changed_at():
    """When the packs served last changed (epoch); cached exports older than this are rebuilt."""
    _sync()
    with _lock:
        return _state['changed_at'] if _state['on'] else 0.0


def export_stamp():
    """Part of what a pre-built export is made from: changes when the packs served change."""
    _sync()
    with _lock:
        return _state['version'] if _state['on'] else 'off'


def set_switch(on, who=''):
    _write('switch.json', {'on': bool(on), 'at': time.time(), 'by': str(who or '')[:80]})
    _sync()


# ── Style numbers ────────────────────────────────────────────────────────────
def base_of(sku):
    m = _pr.STYLE.search(str(sku or '').upper().split(' ')[0])
    return m.group(1) if m else ''


# ── What the platform asks for ───────────────────────────────────────────────
def pack_for(sku):
    """{'sizes','master_qty','inner_qty'} of a style, or None. Never a source."""
    if not active():
        return None
    b = base_of(sku)
    with _lock:
        p = _state['packs'].get(b) if b else None
    return {'sizes': [list(x) for x in p['sizes']], 'master_qty': p['master_qty'], 'inner_qty': p['inner_qty']} if p else None


def _canon(sizes, master=None):
    """Comparable form of a pack: size keys with their pieces per carton, or None."""
    keys, qty = [], []
    for s in sizes or []:
        try:
            name, q = s[0], int(float(s[1] or 0))
        except (TypeError, ValueError, IndexError):
            return None
        if q <= 0:
            continue
        k = _pr.parse_size(str(name))
        if not k:
            return None
        keys.append(k)
        qty.append(q)
    final = _pr.settle(keys) if keys else None
    if not final:
        return None
    try:
        m = int(float(master)) if master not in (None, '') else sum(qty)
    except (TypeError, ValueError):
        m = sum(qty)
    return tuple(sorted(zip(final, _pr._ratio(qty)))), m


def same_pack(a, b):
    ca, cb = _canon((a or {}).get('sizes'), (a or {}).get('master_qty')), _canon((b or {}).get('sizes'), (b or {}).get('master_qty'))
    return bool(ca and cb and ca == cb)


_FIT_NAMES = {'SL': 'Slim Fit', 'RF': 'Regular Fit', 'TF': 'Tailored Fit', 'MF': 'Modern Fit', 'CF': 'Classic Fit',
              'BT': 'Big & Tall', 'WB': 'Big & Tall', 'BB': 'Big Fit', 'TT': 'Tall Fit', 'SS': 'Slim Fit', 'SR': 'Regular Fit',
              'SB': 'Big', 'ST': 'Tall', 'TB': 'Big & Tall'}


def _label(item, pack):
    """The heading of an export grid: garment, fit and the ratio. Nothing about where it came from."""
    cat, fit = item.get('_export_category') or '', item.get('_export_fit') or ''
    ratio = '-'.join(str(q) for _, q in pack['sizes'])
    kind = {_pr.parse_size(str(s))[0] for s, _ in pack['sizes'] if _pr.parse_size(str(s))}
    if kind == {'C'} or cat == 'blazers':
        name = 'Blazers'
    elif kind == {'W'}:
        name = 'Pants'
    elif cat == 'pants' and kind == {'A'}:
        name = 'Pants'
    elif fit in _FIT_NAMES and cat != 'sportswear':
        sleeve = 'Short Sleeve' if fit in ('SS', 'SR', 'SB', 'ST', 'TB') else 'Long Sleeve'
        name = f'{_FIT_NAMES[fit]} {sleeve}'
    else:
        name = 'Sportswear' if cat == 'sportswear' else (_FIT_NAMES.get(fit) or 'Size Scale')
    if kind == {'A'} and pack['sizes']:
        name += f" ({pack['sizes'][0][0]} to {pack['sizes'][-1][0]})" if len(pack['sizes']) > 1 else ''
    return f'{name} ({ratio})'


def rule_for(item, matched):
    """The pack an export uses for an item: the matched rule when the factory files say the same or say
    nothing, else a rule-shaped dict with the files' pack. Same shape as a Prepack Defaults rule."""
    pack = pack_for(item.get('sku'))
    if not pack:
        return matched
    if matched and same_pack(pack, matched):
        return matched
    named = {}
    for s in (matched or {}).get('sizes') or []:      # keep the platform's own size names ("14-14.5 (S)")
        try:
            c = _canon([[s[0], 1]])
            if c:
                named[c[0][0][0]] = str(s[0])
        except (TypeError, IndexError):
            continue
    sizes = []
    for s, q in pack['sizes']:
        c = _canon([[s, 1]])
        sizes.append([named.get(c[0][0][0], s) if c else s, q])
    pack = dict(pack, sizes=sizes)
    key = hashlib.md5(json.dumps([sizes, pack['master_qty'], pack['inner_qty'], _label(item, pack)]).encode()).hexdigest()[:12]
    inner = f"{pack['inner_qty']}pc Inner" if pack['inner_qty'] else ''
    return {'id': 'auto-' + key, 'label': _label(item, pack), 'sizes': sizes, 'master_qty': pack['master_qty'],
            'inner_qty': inner, '_auto': True}


def _payload(keep=None):
    _sync()
    with _lock:
        if not _state['on']:
            return {'on': False, 'version': '', 'packs': [], 'styles': {}}
        packs, table, styles = _state['packs'], [], {}
        idx = {}
        for style, p in packs.items():
            if keep is not None and not keep(style):
                continue
            row = [p['master_qty'], p['inner_qty'], p['sizes']]
            k = json.dumps(row)
            if k not in idx:
                idx[k] = len(table)
                table.append(row)
            styles[style] = idx[k]
        return {'on': True, 'version': _state['version'], 'packs': table, 'styles': styles}


def catalog_payload(keep):
    """Packs of the styles a customer link shows. No sources."""
    return _payload(keep)


def plain_payload():
    """Packs for the signed-in helpers (open orders, reports). No sources."""
    return _payload()


def staff_payload():
    """Packs with where each came from: office sign-ins only."""
    out = _payload()
    if out['on']:
        with _lock:
            out['sources'] = {s: _state['src'][s] for s in out['styles'] if s in _state['src']}
    return out


# ── Working out each style's pack ────────────────────────────────────────────
def _file_date(date, ref):
    """A file's date. A list or order of an earlier year that was only saved again later keeps its own year."""
    d = str(date or '')[:19]
    m = re.match(r'(?:[A-Z]{2})?(2\d)', str(ref or ''))
    if m and d[:4].isdigit() and int('20' + m.group(1)) + 1 < int(d[:4]):
        return f'20{m.group(1)}-12-31'
    return d


def _leftover(p):
    """A carton packed with whatever was left over (6-5-3-13-1-6 = 34 pieces) is not a size scale."""
    q = [n for _, n in p.get('sizes') or [] if n]
    g = reduce(gcd, q) if q else 1
    master = p.get('master_qty') or sum(q)
    if g == 1 and p.get('units') and p['units'] <= 2 * master and len(q) > 1:
        return True                          # one or two cartons in an uneven split
    return sum(q) // g > 24 and master % 12 != 0


# These customers take 12 pieces or more per carton: an order that seems to say 5 or 8 was misread.
_FULL_CARTONS = {'RO', 'BU', 'TJ', 'TM', 'CI', 'MB'}


def _small_carton_customers(lists):
    """Customers whose packing lists show one pack per carton (6, 9 or 10 pieces) nearly every time."""
    n, small = {}, {}
    for style, es in lists.items():
        c = style[:2]
        n[c] = n.get(c, 0) + 1
        small[c] = small.get(c, 0) + ((es[0]['pack'].get('master_qty') or 99) <= 12)
    return {c for c in n if n[c] >= 5 and small[c] >= 0.8 * n[c]}


def _own_carton(p):
    """An order that names no carton, for such a customer: one pack per carton, not the usual 36."""
    ratio = _pr._ratio([q for _, q in p['sizes']])
    if not p.get('assumed') or not 5 <= sum(ratio) <= 12:
        return p
    return {**p, 'sizes': [[s, r] for (s, _), r in zip(p['sizes'], ratio)], 'master_qty': sum(ratio), 'inner_qty': ''}


def resolve(files):
    """{style: pack}, {style: source}, [exceptions] from everything read so far."""
    lists, orders = {}, {}
    for f in files.values():
        kind = f.get('kind')
        for style, p in (f.get('styles') or {}).items():
            if not p.get('sizes') or _leftover(p):
                continue
            p = _pr.pack_for_fit(style, p)
            if not p:
                continue
            ref = p.get('ref') or f.get('ref') or ''
            if kind == 'production_po' and (not _pr.ORDER_REF.search(ref) or
                                            (style[:2] in _FULL_CARTONS and (p.get('master_qty') or 0) < 12)):
                continue                     # a line sheet or a customer's buy filed with the orders; a misread scale
            e = {'pack': p, 'kind': kind, 'name': f.get('name') or '', 'ref': ref, 'date': _file_date(f.get('date'), ref),
                 'units': p.get('units') or 0}
            (lists if kind == 'packing_list' else orders).setdefault(style, []).append(e)
    small = _small_carton_customers(lists)
    for style, es in orders.items():
        if style[:2] in small:
            for e in es:
                e['pack'] = _own_carton(e['pack'])
    packs, src, odd = {}, {}, []
    order_key = lambda e: (e['date'][:10], e['units'], e['name'])
    for style in sorted(set(lists) | set(orders)):
        ls = sorted(lists.get(style, []), key=order_key, reverse=True)
        os_ = sorted(orders.get(style, []), key=order_key, reverse=True)
        best = ls[0] if ls else os_[0]
        p = dict(sizes=[list(x) for x in best['pack']['sizes']], master_qty=best['pack']['master_qty'],
                 inner_qty=best['pack'].get('inner_qty') or '')
        if not p['inner_qty']:
            # the list shows the carton; the order says how it is split into inner packs
            for o in os_:
                if same_pack(o['pack'], p) and o['pack'].get('inner_qty'):
                    p['inner_qty'] = o['pack']['inner_qty']
                    break
        packs[style] = p
        s = {'kind': best['kind'], 'ref': best['ref'], 'file': best['name'][:120], 'date': best['date'][:10]}
        if best['pack'].get('note'):
            s['note'] = best['pack']['note']
        if ls:
            older = next((x for x in ls[1:] if not _same_run(x['pack'], best['pack'])), None)
            if older:
                s['before'] = {'file': older['name'][:120], 'date': older['date'][:10],
                               'pack': '-'.join(str(q) for _, q in older['pack']['sizes'])}
            if os_ and not _same_run(os_[0]['pack'], best['pack']):
                s['order_differs'] = {'ref': os_[0]['ref'], 'file': os_[0]['name'][:120], 'date': os_[0]['date'][:10],
                                      'pack': '-'.join(str(q) for _, q in os_[0]['pack']['sizes'])}
                odd.append(style)
        src[style] = s
    return packs, src, odd


def _same_run(a, b):
    """Same pieces in the same order and carton, whatever the sizes are called (a blazer's 38R is its M)."""
    ra, rb = (_pr._ratio([q for _, q in x['sizes']]) for x in (a, b))
    return (list(ra) == list(rb) and a.get('master_qty') == b.get('master_qty')) or same_pack(a, b)


def _publish(index):
    files = index['files']
    packs, src, odd = resolve(files)
    old = _read('resolved.json', {}) or {}
    # a broken read must never empty the platform
    before = len(old.get('packs') or {})
    if before >= 50 and len(packs) < before * 0.7:
        _runner['last_error'] = f'refused: styles fell from {before} to {len(packs)}'
        return False
    version = hashlib.md5(json.dumps(packs, sort_keys=True).encode()).hexdigest()[:12]
    from_list = sum(1 for s in src.values() if s['kind'] == 'packing_list')
    counts = {'styles': len(packs), 'from_packing_lists': from_list, 'from_production_orders': len(packs) - from_list,
              'order_and_list_differ': len(odd), 'files_read': sum(1 for f in files.values() if _current(f)),
              'files_with_packs': sum(1 for f in files.values() if any(p.get('sizes') for p in (f.get('styles') or {}).values())),
              'files_not_readable': sum(1 for f in files.values() if f.get('error')),
              'updated_at': _now()}
    same = version == old.get('version')
    _write('resolved.json', {'version': version, 'packs': packs, 'src': src, 'counts': counts,
                             'changed_at': old.get('changed_at') if same and old.get('changed_at') else time.time()})
    _sync()
    return not same


# ── Reading one file ─────────────────────────────────────────────────────────
_SCALE_SCHEMA = {
    'type': 'object', 'additionalProperties': False, 'required': ['scales'],
    'properties': {'scales': {'type': 'array', 'items': {
        'type': 'object', 'additionalProperties': False, 'required': ['picture', 'title', 'sizes'],
        'properties': {
            'picture': {'type': 'integer'},
            'title': {'type': 'string'},
            'sizes': {'type': 'array', 'items': {
                'type': 'object', 'additionalProperties': False, 'required': ['size', 'pieces'],
                'properties': {'size': {'type': 'string'}, 'pieces': {'type': 'integer'}}}}}}}}}

_PICTURE_PROMPT = """These pictures were pasted into a garment production order. Some may show a SIZE SCALE: a small table or line saying how many pieces of each size go in one pack (for example neck sizes across the top, sleeve lengths down the side and a piece count in each cell; or "S M L XL" with "1 2 2 1" under it; or "size scale 2x-3x-4x (2-2-2)").

Report every size scale with its printed piece counts:
- picture: the number of the picture it is in.
- title: the heading of that table exactly as printed, with words such as WHITE, SOLID/PRINTED, SLIM FIT, REGULAR FIT or BIG & TALL.
- sizes: one entry per size that has a count. Write neck and sleeve as "15-15.5 / 32-33", letters as "M" or "2XL", waist and length as "32 x 30", chest as "40R".
If a table has both a ratio column and a quantity column, use the ratio. Leave empty cells out. Two tables with different headings are two scales.

Tables that list sizes without piece counts (measurement or size conversion charts), swatch cards, labels, emails and logos are not size scales: leave them out. When no picture shows a size scale, return an empty list. Never estimate a number you cannot read."""


def _ask_once(client, model, pictures, usage):
    import base64
    content = []
    for i, p in enumerate(pictures, 1):
        content.append({'type': 'text', 'text': f'Picture {i}:'})
        content.append({'type': 'image', 'source': {'type': 'base64', 'media_type': 'image/jpeg',
                                                    'data': base64.standard_b64encode(p).decode()}})
    content.append({'type': 'text', 'text': _PICTURE_PROMPT})
    r = client.with_options(timeout=150.0, max_retries=2).messages.create(
        model=model, max_tokens=8000, messages=[{'role': 'user', 'content': content}],
        extra_body={'output_config': {'effort': 'medium', 'format': {'type': 'json_schema', 'schema': _SCALE_SCHEMA}}})
    usage['calls'] = usage.get('calls', 0) + 1
    usage['in'] = usage.get('in', 0) + (r.usage.input_tokens or 0)
    usage['out'] = usage.get('out', 0) + (r.usage.output_tokens or 0)
    if r.stop_reason != 'end_turn':
        return None
    try:
        got = json.loads(next(b.text for b in r.content if b.type == 'text'))
    except (StopIteration, ValueError):
        return None
    return [s for s in got.get('scales') or [] if s.get('sizes') and 1 <= int(s.get('picture') or 0) <= len(pictures)]


def _flat(scales):
    return sorted(json.dumps([s['picture'], sorted([str(x.get('size')).replace(' ', '').upper(), x.get('pieces')]
                                                   for x in s['sizes'] if x.get('pieces'))]) for s in scales)


def ask_pictures(ai, pictures, seen, usage):
    """{'scales': [...]} from an order's pictures, or None when they were not read the same way twice.
    seen: {md5 of a picture: its scales}, kept over files: the same size break table is pasted into many orders."""
    keys = [hashlib.md5(p).hexdigest() for p in pictures]
    new = [i for i, k in enumerate(keys) if k not in seen]
    if new:
        client, send = ai[0](), [pictures[i] for i in new]
        first = _ask_once(client, ai[1], send, usage)
        if first is None:
            return None
        if first:                       # a scale counts only when a second look says the same
            again = _ask_once(client, ai[1], send, usage)
            if again is None or _flat(again) != _flat(first):
                return None
        for n, i in enumerate(new, 1):
            seen[keys[i]] = [{'title': s.get('title') or '', 'sizes': s['sizes']} for s in first if s['picture'] == n]
    return {'scales': [s for k in keys for s in seen[k]]}


def read_document(kind, name, data, ai=None, seen=None, usage=None, known=()):
    """One file's result for the index. ai = (client getter, model) for scales that are pictures;
    known: styles a packing list already answers, which need no picture reading."""
    if len(data) > MAX_FILE:
        return {'error': 'too big'}
    with tempfile.TemporaryDirectory(prefix='packs-') as tmp:
        src, out = os.path.join(tmp, 'f.bin'), os.path.join(tmp, 'out.json')
        with open(src, 'wb') as f:
            f.write(data)
        reader = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'pack_reader.py')
        try:
            r = subprocess.run([sys.executable, reader, kind, src, name, out, tmp], timeout=READ_SECONDS,
                               stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                               env={**os.environ, 'OPENBLAS_NUM_THREADS': '1', 'OMP_NUM_THREADS': '1'})
        except subprocess.TimeoutExpired:
            return {'error': 'took too long'}
        if r.returncode != 0 or not os.path.exists(out):
            tail = (r.stderr or b'').decode('utf-8', 'replace').strip().splitlines()
            return {'error': (tail[-1] if tail else 'could not be read')[:160]}
        with open(out, encoding='utf-8') as f:
            res = json.load(f)
        need = [s for s in res.get('open') or {} if s not in known]
        if kind == 'production_po' and need and res.get('pictures') and ai:
            pics = []
            for i in range(int(res['pictures'])):
                p = os.path.join(tmp, f'p{i}.jpg')
                if os.path.exists(p):
                    with open(p, 'rb') as f:
                        pics.append(f.read())
            try:
                answer = ask_pictures(ai, pics, seen if seen is not None else {}, usage if usage is not None else {})
                res = _pr.apply_picture_scales(res, answer)
                if answer is None:
                    res['problems'].append('the size scale picture was not read the same way twice')
            except Exception as e:
                res['ai_error'] = f'{type(e).__name__}'[:60]
    styles = {}
    for s, p in (res.get('styles') or {}).items():
        styles[s] = p
    e = {'ref': res.get('ref') or '', 'styles': styles, 'problems': (res.get('problems') or [])[:12]}
    if res.get('open'):
        e['open'] = {s: v.get('why') or '' for s, v in list(res['open'].items())[:150]}
    if res.get('ai_error'):
        e['retry'] = True          # the AI was not reachable: this file is read again on a later run
        e['problems'].append('picture reader not reachable: ' + res['ai_error'])
    return e


# ── Finding the files ────────────────────────────────────────────────────────
def _vd_list(http, base, anon, token, since):
    """New packing list and production order files on Versa Docs (one row per style there, one per file here)."""
    h = {'apikey': anon, 'Authorization': f'Bearer {token}'}
    out, off = {}, 0
    while True:
        q = (f"{base.rstrip('/')}/rest/v1/files?select=storage_key,file_name,category,uploaded_at,source_po"
             f"&category=in.({','.join(KINDS)})&deleted_at=is.null&order=uploaded_at.desc,id.desc&limit=1000&offset={off}")
        if since:
            q += '&uploaded_at=gte.' + quote(since)
        r = http.get(q, headers=h, timeout=60)
        if r.status_code != 200:
            raise RuntimeError(f'files list HTTP {r.status_code}')
        rows = r.json()
        for x in rows:
            k = x.get('storage_key')
            n = str(x.get('file_name') or '')
            if k and n.lower().endswith(('.xlsx', '.xls', '.xlsm', '.pdf')) and not _SKIP_NAME.search(n):
                out.setdefault('vd:' + k, {'kind': x['category'], 'name': x['file_name'], 'date': x.get('uploaded_at') or '',
                                           'po': x.get('source_po') or ''})
        if len(rows) < 1000:
            return out
        off += 1000


def _vd_get(http, base, anon, token, key):
    r = http.get(f"{base.rstrip('/')}/storage/v1/object/authenticated/packs/{quote(key)}",
                 headers={'apikey': anon, 'Authorization': f'Bearer {token}'}, timeout=120)
    if r.status_code != 200:
        raise RuntimeError(f'download HTTP {r.status_code}')
    return r.content


def _dbx(http, token, call, body):
    r = http.post('https://api.dropboxapi.com/2/files/' + call, timeout=90, json=body,
                  headers={'Authorization': f'Bearer {token()}', 'Content-Type': 'application/json'})
    if r.status_code != 200:
        raise RuntimeError(f'Dropbox {call} HTTP {r.status_code}')
    return r.json()


def _dbx_folders(http, token):
    """The packing list folder, and the production order folders at the top of the Dropbox."""
    out = [(DBX_LISTS, 'packing_list', LISTS_FROM)]
    j = _dbx(http, token, 'list_folder', {'path': '', 'limit': 2000})
    ents = list(j.get('entries') or [])
    while j.get('has_more'):
        j = _dbx(http, token, 'list_folder/continue', {'cursor': j['cursor']})
        ents += j.get('entries') or []
    for e in ents:
        n = e.get('name') or ''
        if e.get('.tag') == 'folder' and re.search(r'production orders', n, re.I) and 'conflict' not in n.lower():
            out.append((e['path_lower'], 'production_po', ORDERS_FROM))
    return out


def _dbx_list(http, token, cursors):
    """Files added or changed since the last look (Dropbox keeps the place with a cursor)."""
    found, gone = {}, []
    for path, kind, since in _dbx_folders(http, token):
        cur = cursors.get(path)
        try:
            j = _dbx(http, token, 'list_folder/continue', {'cursor': cur}) if cur else None
        except RuntimeError:
            j = None                         # the place was lost: list the folder again
        if j is None:
            j = _dbx(http, token, 'list_folder', {'path': path, 'recursive': True, 'limit': 2000})
        while True:
            for e in j.get('entries') or []:
                p = e.get('path_lower') or ''
                if e.get('.tag') == 'deleted':
                    gone.append(p)
                    continue
                if e.get('.tag') != 'file' or not p.endswith(('.xlsx', '.xls', '.xlsm')):
                    continue
                rel = p[len(path):]
                d = e.get('client_modified') or ''
                if _SKIP_PATH.search(rel) or d[:10] < since or (e.get('size') or 0) > MAX_FILE:
                    continue
                found['dbx:' + p] = {'kind': kind, 'name': e.get('name') or '', 'date': d, 'rev': e.get('rev') or '',
                                     'hash': e.get('content_hash') or ''}
            cursors[path] = j.get('cursor')
            if not j.get('has_more'):
                break
            j = _dbx(http, token, 'list_folder/continue', {'cursor': j['cursor']})
    return found, gone


# ── The background run ───────────────────────────────────────────────────────
class _DiskLock:
    """One reader at a time over every worker."""

    def __enter__(self):
        os.makedirs(PACK_DIR, exist_ok=True)
        self.fh = open(_path('reader.lock'), 'a+')
        try:
            import fcntl
            fcntl.flock(self.fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except ImportError:
            pass
        except OSError:
            self.fh.close()
            self.fh = None
        return self.fh is not None

    def __exit__(self, *a):
        if self.fh:
            self.fh.close()


def _current(f):
    return f.get('v') == READER_VERSION.get(f.get('kind'))


def _needs(old, new):
    if not old or not _current(old):
        return True
    if old.get('retry') and old.get('tries', 0) < 4:
        return True
    return bool(new.get('rev')) and old.get('rev') != new['rev']


def _status(phase, left=0):
    _write('status.json', {'phase': phase, 'at': time.time(), 'left': left, 'host': socket.gethostname(), **_runner})


def run(cfg, seconds=RUN_SECONDS):
    """One pass: look for new files, read what has not been read, publish. cfg: http, vd_base, vd_anon,
    vd_token() or '', dbx_token() or None, dbx_download(path), ai (client getter, model) or None."""
    t0 = time.time()
    with _DiskLock() as mine:
        if not mine:
            return 'busy'
        index = _read('index.json', None) or {'files': {}, 'cursors': {}, 'todo': {}, 'vd_at': 0, 'dbx_at': 0, 'vd_newest': ''}
        files, todo = index['files'], index.setdefault('todo', {})
        tok = cfg['vd_token']()
        _status('listing')
        if tok and time.time() - index.get('vd_at', 0) > VD_LIST_GAP:
            since = ''
            if index.get('vd_newest') and time.time() - index.get('vd_full_at', 0) < 86400:
                since = (datetime.fromisoformat(index['vd_newest'].replace('Z', '+00:00')) - timedelta(days=2)).astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
            else:
                index['vd_full_at'] = time.time()
            got = _vd_list(cfg['http'], cfg['vd_base'], cfg['vd_anon'], tok, since)
            if not since:                    # the whole list: files taken off Versa Docs stop counting
                have = [k for k in files if k.startswith('vd:')]
                missing = [k for k in have if k not in got]
                if got and len(missing) <= max(20, len(have) * 0.3):
                    for k in missing:
                        files.pop(k)
            for k, v in got.items():
                if _needs(files.get(k), v):
                    todo[k] = v
                index['vd_newest'] = max(index.get('vd_newest') or '', v['date'])
            index['vd_at'] = time.time()
        if cfg.get('dbx_token') and time.time() - index.get('dbx_at', 0) > DBX_LIST_GAP:
            try:
                got, gone = _dbx_list(cfg['http'], cfg['dbx_token'], index.setdefault('cursors', {}))
                for p in gone:               # a file, or a folder with everything in it
                    for k in [k for k in files if k == 'dbx:' + p or k.startswith('dbx:' + p + '/')]:
                        files.pop(k)
                    for k in [k for k in todo if k == 'dbx:' + p or k.startswith('dbx:' + p + '/')]:
                        todo.pop(k)
                for k, v in got.items():
                    if _needs(files.get(k), v):
                        todo[k] = v
                index['dbx_at'] = time.time()
            except Exception as e:
                _runner['last_error'] = f'Dropbox: {e}'[:200]
        for k, f in files.items():           # a better reader reads everything again
            if not _current(f) and k not in todo:
                todo[k] = {x: f.get(x) for x in ('kind', 'name', 'date', 'rev', 'po', 'hash')}
        _write('index.json', index)
        # Versa Docs first, then Dropbox; packing lists before orders; newest first
        queue = sorted(todo, key=lambda k: todo[k].get('date') or '', reverse=True)
        queue.sort(key=lambda k: (0 if k.startswith('vd:') else 1, 0 if todo[k]['kind'] == 'packing_list' else 1))
        read = {f.get('hash'): f for f in files.values() if f.get('hash') and _current(f)}
        _status('reading', len(todo))
        fails, saved_at = 0, time.time()
        seen, usage = _read('pictures.json', {}) or {}, index.setdefault('ai', {})
        known = {s for f in files.values() if f.get('kind') == 'packing_list'
                 for s, p in (f.get('styles') or {}).items() if p.get('sizes')}

        def one(k):
            m = todo[k]
            entry = {**m, 'v': READER_VERSION.get(m['kind']), 'read_at': _now()}
            twin = read.get(m.get('hash')) if m.get('hash') else None
            if twin and twin.get('kind') == m['kind']:
                entry.update({x: twin[x] for x in ('ref', 'styles', 'problems', 'open', 'error') if x in twin})
                return entry
            if k.startswith('vd:'):
                tok = cfg['vd_token']()
                if not tok:
                    return None
                data = _vd_get(cfg['http'], cfg['vd_base'], cfg['vd_anon'], tok, k[3:])
            else:
                data = cfg['dbx_download'](k[4:])
                if data is None:
                    raise RuntimeError('Dropbox download failed')
            entry.update(read_document(m['kind'], m['name'], data, cfg.get('ai'), seen, usage, known))
            if entry.get('retry'):
                entry['tries'] = (files.get(k) or {}).get('tries', 0) + 1
            return entry

        def results():
            """The queue's files in order, READERS at a time."""
            with ThreadPoolExecutor(READERS) as pool:
                ahead, left = [], iter(queue)
                while True:
                    while len(ahead) < READERS and time.time() - t0 <= seconds and fails < 8:
                        k = next(left, None)
                        if k is None:
                            break
                        ahead.append((k, pool.submit(one, k)))
                    if not ahead:
                        return
                    yield ahead.pop(0)

        for k, job in results():
            m = todo[k]
            try:
                entry = job.result()
            except Exception as e:
                fails += 1
                _runner['last_error'] = f'{type(e).__name__}: {e}'[:200]
                continue
            if entry is None:
                continue
            files[k] = entry
            todo.pop(k, None)
            if m.get('hash'):
                read[m['hash']] = entry
            if entry['kind'] == 'packing_list':
                known.update(s for s, p in (entry.get('styles') or {}).items() if p.get('sizes'))
            _runner['done'] += 1
            if time.time() - saved_at > 90:
                _write('pictures.json', seen)
                _write('index.json', index)
                _publish(index)
                _status('reading', len(todo))
                saved_at = time.time()
        _write('pictures.json', seen)
        index['last_run'] = {'at': _now(), 'left': len(todo), 'seconds': int(time.time() - t0)}
        _write('index.json', index)
        _publish(index)
        _status('idle', len(todo))
        return 'ok'


def _dbx_get(http, token, path):
    r = http.post('https://content.dropboxapi.com/2/files/download', timeout=180,
                  headers={'Authorization': f'Bearer {token()}', 'Dropbox-API-Arg': json.dumps({'path': path})})
    return r.content if r.status_code == 200 else None


def _due():
    """Is there anything for a pass to do? Asked on every refresh, so it only looks at small files."""
    st = _read('status.json', {})
    if st.get('phase') in ('listing', 'reading') and time.time() - st.get('at', 0) < 300 \
            and st.get('host') == socket.gethostname():
        return False                          # one is going, here or in another worker (a new deploy starts afresh)
    return bool(st.get('left')) or time.time() - st.get('at', 0) > VD_LIST_GAP


def kick(vd_base, vd_anon, vd_token, dbx_token, model):
    """Start a pass in its own process when one is due. The sign-ins go through its input, never on disk
    or on a command line."""
    if not (os.environ.get('RENDER') or os.environ.get('STYLE_PACKS_PASS') == 'local'):
        return False                          # only the live server reads; tests and local copies never do
    p = _child['proc']
    if p is not None and p.poll() is None:
        return False
    if not vd_token or not _due() or time.time() - _child['at'] < 60:
        return False
    _child['at'] = time.time()
    p = subprocess.Popen([sys.executable, os.path.abspath(__file__), 'run'], stdin=subprocess.PIPE,
                         cwd=os.path.dirname(os.path.abspath(__file__)))
    p.stdin.write(json.dumps({'vd_base': vd_base, 'vd_anon': vd_anon, 'vd_token': vd_token,
                              'dbx_token': dbx_token or '', 'model': model or ''}).encode())
    p.stdin.close()
    _child['proc'] = p
    return True


def _main():
    import requests
    if hasattr(os, 'nice'):
        os.nice(10)                           # the web server goes first
    c = json.loads(sys.stdin.buffer.read())
    key, made = os.environ.get('ANTHROPIC_API_KEY') or os.environ.get('CLAUDE_API_KEY'), []

    def client():
        if not made:
            import anthropic
            made.append(anthropic.Anthropic(api_key=key))
        return made[0]
    dbx = (lambda: c['dbx_token']) if c.get('dbx_token') else None
    try:
        out = run({'http': requests, 'vd_base': c['vd_base'], 'vd_anon': c['vd_anon'], 'vd_token': lambda: c['vd_token'],
                   'dbx_token': dbx, 'dbx_download': lambda path: _dbx_get(requests, dbx, path),
                   'ai': (client, c['model']) if key and c.get('model') else None})
        print(f"[style-packs] pass {out}: {_runner['done']} files read {_runner['last_error']}", flush=True)
    except Exception as e:
        _runner['last_error'] = f'{type(e).__name__}: {e}'[:200]
        print(f"[style-packs] pass failed: {_runner['last_error']}", flush=True)
        _status('idle')


# ── Status ───────────────────────────────────────────────────────────────────
def health():
    """Counts only: /health is open to anyone."""
    try:
        _sync()
        with _lock:
            c = dict(_state['counts'])
            return {'on': _state['on'], 'forced_off': forced_off(), 'version': _state['version'], **c}
    except Exception as e:
        return {'on': False, 'error': type(e).__name__}


def report():
    """Everything an admin needs to check the packs (staff only)."""
    _sync()
    index = _read('index.json', {}) or {}
    files = index.get('files') or {}
    with _lock:
        packs, src = dict(_state['packs']), dict(_state['src'])
    unread, open_ = [], {}
    for k, f in files.items():
        if f.get('error'):
            unread.append({'file': f.get('name'), 'kind': f.get('kind'), 'date': (f.get('date') or '')[:10], 'why': f['error']})
        for s, why in (f.get('open') or {}).items():
            if s not in packs:
                open_.setdefault(s, {'file': f.get('name'), 'date': (f.get('date') or '')[:10], 'why': why})
    return {'health': health(), 'pass': _read('status.json', {}),
            'left': len(index.get('todo') or {}), 'last_run': index.get('last_run'), 'picture_reading': index.get('ai'),
            'packs': packs, 'sources': src, 'unreadable_files': unread, 'styles_without_a_scale': open_}


if __name__ == '__main__' and sys.argv[1:] == ['run']:
    _main()

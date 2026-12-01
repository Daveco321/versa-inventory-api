"""NJ warehouse line sheets: the pure part (David, Dec 1 2026).

David, after the Von Dutch NJ line sheet of Dec 1 2026: "can you train ATS@versa-docs.com
email to be able to fill out NJ warehouse requests in this format? Like showing the sizes in
NJ and prepack ... i want it to only give NJ when NJ is specifically requested".

The format is that sheet's, itself the layout of the Nov 10 2026 NJ line sheet David approved
(he added the By Size SKUs and Size Scale columns himself): one row per style with its photo,
the NJ units, the sizes in NJ, every size's own SKU and how the goods are packed, then a
By Size tab with one line per size.

Where the numbers come from
- NJ units: the feed's nj field per SKU, the hourly ATS file's NJ column. It equals the 3PL's
  AVAILABLE (on hand minus the units on the 3PL's own open orders): all 760 NJ rows matched on
  Dec 1 2026. Negatives never count.
- Pack: the 3PL's daily file (Dropbox 3PL-Backup/Inventory/VEGR_Inventory_<date>.xlsx).
  Default Cfg = pieces per carton; Alt Item 1 = the UPC, or ASSORT / ASSORTED for a prepack.
- KNOWN_PACKS: prepack scales and pack notes Banks sent, as printed on the Nov 10 2026 sheet.
  The Von Dutch TT scale was worked out from the Jan 26 2026 NJ Von Dutch sheet, where every TT
  style stood at S 36, M 72, L 72, XL 36 in 36-piece cartons; the sheet says so.

Nothing here touches the network: app.py fetches, this module parses and composes text."""

import re
from collections import Counter
from io import BytesIO

# ── Sizes ────────────────────────────────────────────────────────────────────
LETTER_SIZES = ('XXS', 'XS', 'S', 'M', 'MT', 'L', 'LT', 'XL', 'XLT', 'XXL', '2XL', '2XLT',
                'XXXL', '3XL', '3XLT', '4XL', '4XLT', '5XL', '5XLT', '6XL')
_LETTER_IDX = {s: i for i, s in enumerate(LETTER_SIZES)}
_CORE_FOUR = ('S', 'M', 'L', 'XL')


def size_label(sku, base):
    """The size part of a feed SKU: 'TTVDAW003PSD-L' -> 'L', 'NOVDTS056PSP S' -> 'S',
    'MCNMPP401SLS 15-15.5 32' -> '15-15.5 32', 'AMNASU371SLP-S-FBA' -> 'S-FBA'.
    '' when the SKU is the style itself (a bare item such as a prepack)."""
    s = str(sku or '').strip().upper()
    b = str(base or '').strip().upper()
    rest = s[len(b):] if b and s.startswith(b) else ''
    return rest.lstrip(' -').strip()


def _core(label):
    lab = str(label or '').strip().upper()
    if lab.endswith('-FBA'):
        lab = lab[:-4].rstrip(' -')
    return lab


def is_letter_size(label):
    lab = _core(label)
    return bool(lab) and lab in _LETTER_IDX


def size_sort_key(label):
    """S, M, L, XL in that order; neck/sleeve and waist sizes by their numbers; the rest
    alphabetical. An -FBA line follows the plain line of the same size."""
    lab = str(label or '').strip().upper()
    fba = lab.endswith('-FBA')
    core = _core(lab)
    first = re.split(r'[\s/]+', core)[0] if core else ''
    if first in _LETTER_IDX:
        return (0, _LETTER_IDX[first], core, fba)
    nums = tuple(float(x) for x in re.findall(r'\d+(?:\.\d+)?', core))
    if nums:
        return (1, nums, core, fba)
    return (2, (), core, fba)


# ── The 3PL's daily file ─────────────────────────────────────────────────────
_ASSORT = frozenset(('ASSORT', 'ASSORTED'))
_HDR = {
    'item': ('item', 'item_id'),
    'cfg': ('default cfg', 'default_cfg'),
    'alt': ('alt item 1', 'alt_item_id1'),
    'on_hand': ('on hand', 'pieces_onhand'),
    'open_units': ('open order units',),
    'available': ('available',),
}


def whole(v):
    """A whole number, or None for anything unreadable. Never 0 for a value that could not be
    read (the Nov 10 2026 lesson: '1,420' parsed as 0 hid three real lines)."""
    if v is None or isinstance(v, bool):
        return None
    if isinstance(v, (int, float)):
        return int(v) if float(v) == int(v) else None
    s = str(v).strip().replace(',', '')
    if not s:
        return None
    try:
        f = float(s)
    except ValueError:
        return None
    return int(f) if f == int(f) else None


def parse_3pl_rows(rows):
    """{SKU: {'cfg', 'alt', 'on_hand', 'open_units', 'available'}} from the rows of the 3PL
    file (first row = header). Columns are found by name, either spelling the 3PL has used."""
    it = iter(rows)
    hdr = next(it, None)
    if not hdr:
        return {}
    names = [str(h or '').strip().lower() for h in hdr]
    ix = {}
    for key, aliases in _HDR.items():
        for a in aliases:
            if a in names:
                ix[key] = names.index(a)
                break
    if not all(k in ix for k in ('item', 'cfg', 'alt')):
        raise ValueError(f'3PL file columns not found (have {[n for n in names if n][:15]})')
    out = {}
    width = len(names)
    for r in it:
        r = tuple(r or ()) + (None,) * max(0, width - len(r or ()))
        item = r[ix['item']]
        if item is None or not str(item).strip():
            continue
        rec = {'cfg': whole(r[ix['cfg']]), 'alt': str(r[ix['alt']] or '').strip().upper()}
        for k in ('on_hand', 'open_units', 'available'):
            if k in ix:
                rec[k] = whole(r[ix[k]])
        out[str(item).strip().upper()] = rec
    return out


def parse_3pl_workbook(data):
    import openpyxl
    wb = openpyxl.load_workbook(BytesIO(data), read_only=True, data_only=True)
    try:
        return parse_3pl_rows(wb.worksheets[0].iter_rows(values_only=True))
    finally:
        wb.close()


# ── What is known about the packs (the Nov 10 2026 NJ sheet) ─────────────────
_NAUTICA_SHEET = '(Banks, NJ Nautica sheet 4-18-25)'
_SCALE_18B = ['32/33: 14-14.5 x2, 15-15.5 x3, 16-16.5 x1', '34/35: 15-15.5 x2, 16-16.5 x5, 17-17.5 x5']
_SCALE_18C = ['32/33: 14-14.5 x2, 15-15.5 x3, 16-16.5 x2', '34/35: 15-15.5 x2, 16-16.5 x4, 17-17.5 x5']
_SCALE_18F = ['32/33: 15-15.5 x1, 16-16.5 x3, 17-17.5 x2', '34/35: 16-16.5 x3, 17-17.5 x4, 18-18.5 x5']
_VD_TT = {'scale': ['S x6, M x12, L x12, XL x6'],
          'source': '(worked out: each style came in S 36, M 72, L 72, XL 36)'}
_N_AMBE = 'Email: re-sorted to pack by size at NJ (Banks 2-26-25)'
_N_KHGB = 'Email: Banks ordered these 18 to a carton, one size per carton (10-7-25)'
_N_TGCH = 'Email: re-packed by single size for drop ship (Banks 1-13-25)'
_N_MACYS_COM = "Email: listed as prepack on Banks's Macys.com list of 3-3-26"
_N_NORD = "Email: Banks's Nordstrom form of 7-7-26 lists a 9-pc prepack 1-3-1-1-2-1"

KNOWN_PACKS = {
    'BONAU001CF': {'pack_code': '18F', 'scale': _SCALE_18F, 'source': _NAUTICA_SHEET},
    'BONAU432CF': {'pack_code': '18F', 'scale': _SCALE_18F, 'source': _NAUTICA_SHEET},
    'BONASU460RFP': {'pack_code': '18F', 'scale': _SCALE_18F, 'source': _NAUTICA_SHEET},
    'BONASU352SL': {'pack_code': '18C', 'scale': _SCALE_18C, 'source': _NAUTICA_SHEET},
    'BONASU573SLP': {'pack_code': '18C', 'scale': _SCALE_18C, 'source': _NAUTICA_SHEET},
    'NAU-008BLACK-18B': {'pack_code': '18B', 'scale': _SCALE_18B, 'source': _NAUTICA_SHEET},
    'NAU-008WHITE-18B': {'pack_code': '18B', 'scale': _SCALE_18B, 'source': _NAUTICA_SHEET},
    'BONAU100CF': {'notes': ['Email: original box is 48 pcs, one size per box (Banks 1-31-25)']},
    'NAU-008-WHITE': {'notes': ["Email: the Macy's lot is 24 to a case, by size (Banks 5-13-25)"]},
    'BOS-VER-BLK': {'pack_code': '18D',
                    'scale': ['32/33: 14-14.5 x2, 15-15.5 x4, 16-16.5 x2',
                              '34/35: 15-15.5 x2, 16-16.5 x4, 17-17.5 x4'],
                    'source': '(Banks, email 4-11-25)',
                    'notes': ['Email: Banks took the odd 12 pcs for a leftover, not a full pack (4-11-25)']},
}
for _s in ('TTVDAW003PSD', 'TTVDAW050WSP', 'TTVDTS048PSP', 'TTVDTS056PSP', 'TTVDTS063PSS',
           'TTVDTS066PSS', 'TTVDTS069PSS', 'TTVDTS070PSS', 'TTVDTS075PSP', 'TTVDTS076PSP'):
    KNOWN_PACKS[_s] = dict(_VD_TT)
for _s in ('AMBEAW360SLP', 'AMBEAW457SLP', 'AMBECD395SLS', 'AMBECD396SLS', 'AMBECD435SLS',
           'AMBEST506SLP', 'AMBETS299SLD'):
    KNOWN_PACKS[_s] = {'notes': [_N_AMBE]}
for _s in ('KHGBWS002RFB', 'KHGBWS002SLS', 'KHGBWS012RFC', 'KHGBWS012SLS', 'KHGBWS021RFB',
           'KHGBWS021SLS', 'KHGBWS028RFC', 'KHGBWS028SLS'):
    KNOWN_PACKS[_s] = {'notes': [_N_KHGB]}
for _s in ('TGCHPT022SLS', 'TGCHPT085SLP', 'TGCHPT175SLP', 'TGCHPT223SLP', 'TGCHPT232SLP',
           'TGCHPT235SLP', 'TGCHPT238SLP', 'TGCHPT241SLP', 'TGCHPT309SLS', 'TGCHYD087SLY',
           'TGCHYD091SLY', 'TGCHYD092SLY', 'TGCHYD158SLY', 'TGCHYD312SLY'):
    KNOWN_PACKS[_s] = {'notes': [_N_TGCH]}
for _s in ('TJKLCD017SLS', 'TJKLCD019SLS', 'TJKLCY007SLY', 'TJKLCY008SLY', 'TJKLCY014SLY',
           'TJKLCY018SLY', 'TMDKPK001SLS', 'TMDKPK002SLS', 'TMDKPK005SLS'):
    KNOWN_PACKS[_s] = {'notes': [_N_MACYS_COM]}
for _s in ('RODKPK022SLS', 'RODKPK088SLP', 'RODKPK167SLP'):
    KNOWN_PACKS[_s] = {'notes': [_N_NORD]}


# ── Cell text ────────────────────────────────────────────────────────────────
def is_prepack(label, pack_rec, base=None):
    """A prepack line: the 3PL marks it ASSORT / ASSORTED, or it is the bare style number of a
    style with a known prepack code (BONASU460RFP carries a UPC at the 3PL, yet it is Banks's
    18F pack; the Nov 10 2026 rule)."""
    if (pack_rec or {}).get('alt') in _ASSORT:
        return True
    return not label and bool(KNOWN_PACKS.get(str(base or '').upper(), {}).get('pack_code'))


def display_size(label, pack_rec=None, base=None):
    """The size as the sheet prints it. A bare item has no size: a prepack says so."""
    if label:
        return label
    return 'Prepack' if is_prepack(label, pack_rec, base) else 'One size'


def sizes_text(lines, pack=None, base=None):
    """'S: 36\\nM: 71 ...' for the Sizes in NJ cell. lines = [(label, sku, units)] in order."""
    pack = pack or {}
    return '\n'.join(f'{display_size(lab, pack.get(sku), base)}: {n:,}' for lab, sku, n in lines)


def size_skus_text(lines):
    """Every size line's own SKU, one per line, in the same order as the sizes; blank when the
    style has no by-size SKU (Nov 10 2026)."""
    return '\n'.join(sku for lab, sku, _n in lines if lab)


def _most_units(pairs):
    """The value carrying the most units in [(value, units)]; ties go to the smaller value."""
    tot = Counter()
    for v, n in pairs:
        tot[v] += n
    return max(tot, key=lambda v: (tot[v], -v))


def size_scale(base, lines, pack):
    """The Size Scale cell: how the style's NJ goods are packed.
    lines = [(label, sku, units)]; pack = {SKU: 3PL record} (may be empty when the 3PL file
    could not be read: then only what KNOWN_PACKS holds is printed)."""
    known = KNOWN_PACKS.get(str(base or '').upper(), {})
    recs = [(lab, sku, n, (pack or {}).get(str(sku).upper())) for lab, sku, n in lines]
    have = [x for x in recs if x[3] and x[3].get('cfg')]
    out = []
    if not have:
        if known.get('scale'):
            out.append(f"Prepack {known['pack_code']}" if known.get('pack_code') else 'Prepack')
            out.extend(known['scale'])
            if known.get('source'):
                out.append(known['source'])
        out.extend(known.get('notes') or [])
        return '\n'.join(out)
    pre = [x for x in have if is_prepack(x[0], x[3], base)]
    bys = [x for x in have if not is_prepack(x[0], x[3], base)]
    if pre:
        cfg = _most_units((x[3]['cfg'], x[2]) for x in pre)
        code = known.get('pack_code')
        out.append(f'Prepack {code}, {cfg} pcs per carton' if code else f'Prepack, {cfg} pcs per carton')
        if all(not x[0] for x in pre):
            # The 3PL item IS the pack: say how many packs the units make.
            units = sum(x[2] for x in pre)
            packs, rest = divmod(units, cfg)
            if packs == 0:
                out.append(f'{units:,} pcs on hand, less than one pack')
            else:
                out.append(f"{units:,} pcs = {packs:,} pack{'s' if packs != 1 else ''}"
                           + (f' + {rest:,} pcs' if rest else ''))
        if known.get('scale'):
            out.extend(known['scale'])
            if known.get('source'):
                out.append(known['source'])
        else:
            out.append('Size scale not on file')
    if bys:
        main = _most_units((x[3]['cfg'], x[2]) for x in bys)
        sized = any(x[0] for x in bys)
        head = f'By size, {main} pcs per carton' if sized else f'{main} pcs per carton'
        if pre:
            head += f' ({sum(x[2] for x in bys):,} pcs)'
        out.append(head)
        for other in sorted({x[3]['cfg'] for x in bys} - {main}):
            labs = [display_size(x[0], x[3], base) for x in bys if x[3]['cfg'] == other]
            out.append(f"{other} pcs per carton on {', '.join(labs)}")
    out.extend(known.get('notes') or [])
    return '\n'.join(out)


def size_scale_short(text):
    """The By Size tab's version (its rows are short): the pack line, plus a letter-size
    scale line when there is one ('S x6, M x12, L x12, XL x6')."""
    lines = [l for l in str(text or '').split('\n') if l.strip()]
    if not lines:
        return ''
    out = [lines[0]]
    if len(lines) > 1 and re.match(r'^[A-Z0-9]+ x\d', lines[1]):
        out.append(lines[1])
    return '\n'.join(out)


def twins_of(base, bases):
    """Styles on the same sheet that are the same design under another customer prefix
    (characters 3-12 equal: brand, fabric, serial, fit and collar)."""
    b = str(base or '').upper()
    if len(b) != 12 or not b[2:4].isalpha():
        return []
    return sorted(o for o in bases if o != b and len(o) == 12 and o[2:] == b[2:])


def style_notes(lines, twins=(), committed=0, allocated=0):
    """The Notes cell: Amazon FBA stock, sizes that are gone, the same design under another
    prefix, and demand on the style (committed/allocated cover the whole style, every
    warehouse; NJ is the warehouse used last)."""
    out = []
    if any(str(sku).upper().endswith('-FBA') for _lab, sku, _n in lines):
        out.append('Amazon FBA stock')
    core = [_core(lab) for lab, _sku, _n in lines if lab]
    if core and len(core) == len(lines) and all(c in _CORE_FOUR for c in core):
        have = set(core)
        if len(have) == 1:
            out.append(f'Only size {core[0]} left.')
        else:
            missing = [s for s in _CORE_FOUR if s not in have]
            if missing:
                out.append('No ' + ' or '.join(missing) + ' left.')
    if twins:
        out.append('Same design as ' + ', '.join(twins) + '.')
    c, a = abs(int(committed or 0)), abs(int(allocated or 0))
    if c or a:
        out.append(f'Whole style: {c:,} committed, {a:,} allocated.')
    return '\n'.join(out)


def size_totals_text(groups):
    """'S: 170\\nM: 390 ...' over every style, only when every line is a letter size."""
    tot = Counter()
    for lines in groups:
        for lab, _sku, n in lines:
            if not is_letter_size(lab):
                return ''
            tot[_core(lab)] += n
    return '\n'.join(f'{s}: {tot[s]:,}' for s in sorted(tot, key=lambda s: _LETTER_IDX[s]))

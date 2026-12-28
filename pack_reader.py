"""
pack_reader.py: reads the size scale of each style out of factory packing lists and production orders.

David, Dec 28 2026: "Fix my inventory platforms and AI BOTS and exports size scales to be correct and
automatically update based on production POs and packing lists".

Pure functions: bytes in, plain dicts out. No network, no app imports, so it can be run on its own
(style_packs.py runs it in a separate process, one file at a time, so a big workbook never adds to the
web server's memory).

A pack (per style):
    {"sizes": [["15-15.5 / 32-33", 8], ...],   # pieces per master carton
     "master_qty": 36, "inner_qty": "9",
     "ref": "TF26275", "units": 7200, "note": "..."}
A style whose cartons each hold ONE size is reported as {"solid": True}: that is not a size scale.
Anything that does not add up is left out and listed under "problems"; nothing is guessed.
"""
import io
import json
import re
import sys
import zipfile
from collections import OrderedDict
from functools import reduce
from math import gcd

STYLE = re.compile(r'(?<![A-Z0-9])([A-Z]{6}\d{3}[A-Z]{3}|[A-Z]{7}\d{2}[A-Z]{3})(?![A-Z0-9])')
ORDER_REF = re.compile(r'(?<![A-Z0-9])((?:TF|DP|PC|NB|FR|NK)\s?2\d{4})(?!\d)')
LIST_REF = re.compile(r'(?<![A-Z0-9])((?:PC|TF|DP|FR|NB|NK)?\s?2\d-\d{3}(?:-\d)?)(?!\d)')

# ── Sizes ────────────────────────────────────────────────────────────────────
_ALPHA = OrderedDict([
    ('EXTRA LARGE', 'XL'), ('X-LARGE', 'XL'), ('XLARGE', 'XL'), ('SMALL', 'S'), ('MEDIUM', 'M'), ('LARGE', 'L'),
    ('XXXL', '3XL'), ('XXL', '2XL'), ('XXS', 'XXS'), ('XLT', 'XLT'), ('XXLT', '2XLT'),
    ('2XLT', '2XLT'), ('3XLT', '3XLT'), ('4XLT', '4XLT'), ('2XL', '2XL'), ('3XL', '3XL'), ('4XL', '4XL'), ('5XL', '5XL'),
    ('6XL', '6XL'), ('2X', '2XL'), ('3X', '3XL'), ('4X', '4XL'), ('5X', '5XL'), ('6X', '6XL'),
    ('XS', 'XS'), ('XL', 'XL'), ('ST', 'ST'), ('MT', 'MT'), ('LT', 'LT'), ('S', 'S'), ('M', 'M'), ('L', 'L')])
# Lists for Mexico use Spanish letters: chica, mediana, grande, extra grande; T = tall
_SPANISH = {'CH': 'S', 'M': 'M', 'MT': 'MT', 'G': 'L', 'GT': 'LT', 'EG': 'XL', 'EGT': 'XLT', 'EEG': '2XL'}
_ALPHA_ORDER = ['XXS', 'XS', 'S', 'ST', 'M', 'MT', 'L', 'LT', 'XL', 'XLT', '2XL', '2XLT', '3XL', '3XLT', '4XL', '4XLT', '5XL', '6XL']
_ALPHA_RE = re.compile(r'(?<![A-Z0-9])(' + '|'.join(sorted((re.escape(k) for k in _ALPHA), key=len, reverse=True)) + r')(?![A-Z0-9])')
_SLEEVE = re.compile(r'(?<![\d.])(3[0-9])\s*[-/]\s*(3[0-9])(?![\d.])')
_NECK = re.compile(r'(?<![\d.])(1[3-9]|2[0-4])(\.5|\s?1/2)?(?:\s*[-/ ]\s*(1[3-9]|2[0-4])(\.5|\s?1/2)?)?(?![\d.])')
_WAIST = re.compile(r'^\D{0,8}?(2[6-9]|3\d|4\d|5\d)\s*([X/*])\s*(2[6-9]|3\d)\s*$')
_CHEST = re.compile(r'(?<![\d.])(3[4-9]|4\d|5\d|6[0-2])\s*(?:X\s*)?(SHORT|REGULAR|REG|LONG|S|R|L)(?![A-Z])')
NECK_ALPHA = {'14': 'S', '15': 'M', '16': 'L', '17': 'XL', '18': '2XL', '19': '3XL', '20': '4XL', '22': '5XL'}


def _txt(v):
    if v is None:
        return ''
    if isinstance(v, float) and v == int(v):
        v = int(v)
    return re.sub(r'\s+', ' ', str(v).replace('–', '-').replace('—', '-').replace('\\', '/')).strip()


def parse_size(text):
    """('N', neck, sleeve) | ('K', neck) | ('A', letter) | ('W', waist, length) | ('C', chest, S/R/L) | ('V', sleeve) | None"""
    t = _txt(text).upper()
    if not t or len(t) > 60 or not re.search(r'[A-Z0-9]', t):
        return None
    if STYLE.search(t) or re.search(r'\d{4}', t.replace('.', '')):
        return None
    m = _WAIST.match(t)
    if m and (m.group(2) != '/' or int(m.group(3)) != int(m.group(1)) + 1):
        return ('W', m.group(1), m.group(3))
    sleeve = None
    for m in _SLEEVE.finditer(t):
        if int(m.group(2)) == int(m.group(1)) + 1:
            sleeve = m.group(1)
            t = (t[:m.start()] + ' ' + t[m.end():]).strip()
            break
    alpha = _ALPHA_RE.search(t)
    m = _CHEST.search(t)
    if m and not sleeve:
        return ('C', m.group(1), m.group(2)[0])
    m = _NECK.search(t)
    neck = None
    if m:
        a, half, b = m.group(1), bool(m.group(2)), m.group(3)
        # "14-14.5", "14/14.5", "14 14.5" are the pair 14; "18.5" on its own is the half size
        if b is None:
            neck = a + ('.5' if half else '')
        elif b == a:
            neck = a
        else:
            return None
        rest = (t[:m.start()] + ' ' + t[m.end():])
    else:
        rest = t
    if re.search(r'\d{2}', _ALPHA_RE.sub(' ', rest)):
        return None                                      # more numbers than a size has
    words = re.sub(r'[^A-Z]', ' ', _ALPHA_RE.sub(' ', rest)).split()
    if any(w not in ('BIG', 'TALL', 'FIT', 'SLIM', 'REGULAR', 'SIZE', 'NECK', 'SLEEVE', 'LONG', 'SHORT', 'X', 'PCS', 'PC', 'CLASSIC') for w in words):
        return None
    if neck and sleeve:
        return ('N', neck, sleeve)
    if neck:
        return ('K', neck)
    if sleeve:
        return ('V', sleeve)
    if alpha:
        return ('A', _ALPHA[alpha.group(1)])
    return None


def _num(v):
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v) if v == v else None
    s = str(v).strip().replace(',', '')
    if re.fullmatch(r'-?\d+(?:\.\d+)?', s):
        return float(s)
    return None


def _ratio(q):
    pos = [int(x) for x in q if x > 0]
    g = reduce(gcd, pos) if pos else 1
    return tuple(int(x) // g for x in q)


def settle(keys, fit=''):
    """Turn the header's size keys into final ones: letters with talls (S M MT L LT XL) are neck/sleeve
    sizes, a neck on its own is the short sleeve letter. None when the set does not make sense."""
    kinds = {k[0] for k in keys}
    if len(set(keys)) != len(keys):
        return None
    if kinds == {'A'}:
        letters = [k[1] for k in keys]
        if any(x.endswith('T') for x in letters):
            xl_split = 'XLT' in letters
            table = {'S': ('14', '32'), 'ST': ('14', '34'), 'M': ('15', '32'), 'MT': ('15', '34'), 'L': ('16', '32'),
                     'LT': ('16', '34'), 'XL': ('17', '32' if xl_split else '34'), 'XLT': ('17', '34'),
                     '2XL': ('18', '32' if '2XLT' in letters else '34'), '2XLT': ('18', '34')}
            if all(x in table for x in letters):
                out = [('N',) + table[x] for x in letters]
                return out if len(set(out)) == len(out) else None
        return list(keys)
    if kinds == {'K'}:
        out = [('A', NECK_ALPHA[k[1]]) if k[1] in NECK_ALPHA else None for k in keys]
        return out if None not in out else None
    if len(kinds) == 1 and kinds <= {'N', 'W', 'C'}:
        return list(keys)
    return None


def size_label(k):
    def pair(n):
        return n if '.' in n else f'{n}-{n}.5'
    if k[0] == 'N':
        s = int(k[2])
        return f'{pair(k[1])} / {s}-{s + 1}'
    if k[0] == 'W':
        return f'{k[1]} x {k[2]}'
    if k[0] == 'C':
        return f"{k[1]} x {({'S': 'Short', 'R': 'Reg', 'L': 'Long'})[k[2]]}"
    return k[1]


def _sort_key(k):
    if k[0] == 'A':
        return (0, _ALPHA_ORDER.index(k[1]) if k[1] in _ALPHA_ORDER else 99, 0)
    if k[0] == 'C':
        return (0, 'SRL'.index(k[2]), float(k[1]))
    return (0, float(k[1]), float(k[2]))


def make_pack(keys, qty, master=None, inner=None):
    """A pack from final size keys and pieces per carton (or a ratio when master says the carton size)."""
    pairs = sorted(((k, int(q)) for k, q in zip(keys, qty) if q > 0), key=lambda p: _sort_key(p[0]))
    if not pairs:
        return None
    total = sum(q for _, q in pairs)
    per = sum(_ratio([q for _, q in pairs]))
    if master and master != total:
        if master % total:
            if master % per:
                master = total
            else:
                g = total // per
                pairs = [(k, q // g) for k, q in pairs]
                total = per
        if master % total == 0:
            pairs = [(k, q * (master // total)) for k, q in pairs]
    master = sum(q for _, q in pairs)
    if not (inner and 5 <= inner < master and master % inner == 0 and inner % per == 0):
        inner = per if 5 <= per < master and master % per == 0 else None
    return {'sizes': [[size_label(k), q] for k, q in pairs], 'master_qty': master, 'inner_qty': str(inner) if inner else ''}


# ── Workbooks ────────────────────────────────────────────────────────────────
def grids(data, name=''):
    """Visible sheets as lists of rows (cell values only)."""
    if data[:4] == b'\xd0\xcf\x11\xe0':
        import xlrd
        book = xlrd.open_workbook(file_contents=data, on_demand=True)
        for s in book.sheets():
            if getattr(s, 'visibility', 0):
                continue
            yield s.name, [[(s.cell_value(r, c) if s.cell_value(r, c) != '' else None) for c in range(s.ncols)]
                           for r in range(min(s.nrows, 4000))]
        return
    import openpyxl
    wb = openpyxl.load_workbook(io.BytesIO(data), data_only=True, read_only=True)
    try:
        for ws in wb.worksheets:
            if ws.sheet_state != 'visible':
                continue
            try:
                ws.reset_dimensions()
            except Exception:
                pass
            rows, blank = [], 0
            for row in ws.iter_rows(values_only=True, max_col=80):
                r = list(row)
                while r and r[-1] is None:
                    r.pop()
                blank = 0 if r else blank + 1
                rows.append(r)
                if blank > 300 or len(rows) >= 4000:
                    break
            yield ws.title, rows
    finally:
        wb.close()


def _styles_in(row):
    out = []
    for v in row:
        if isinstance(v, str):
            for m in STYLE.finditer(v.upper()):
                if m.group(1) not in out:
                    out.append(m.group(1))
    return out


# ── Packing lists ────────────────────────────────────────────────────────────
MAX_CARTON = 144        # more pieces than this on a row are totals, not one carton
_H_CTNS = re.compile(r"NO\.?\s*OF\s*CARTON|TTL\s*CTN|TOTAL\s*C(?:AR)?TN|^#?\s*CTNS?\b(?!\s*(?:NO|#|MEAS))|CTN\s*QTY|CARTON\s*QTY|Q'?TY\s*/?\s*CTNS?$|箱数|CARTONS$")
_H_PER = re.compile(r"PER\s*(?:CTN|CARTON)|/\s*CTN|/\s*CARTON|PCS\s*PER|件数|PER C")


def _size_header(rows, i):
    """The size columns that start at row i: ([(col, key)...], next row) or None.
    Sizes may be split over up to three rows (neck above sleeve, letter above neck)."""
    row = rows[i]
    if _styles_in(row):
        return None

    def spanish(cells):
        up = {c: _txt(v).upper() for c, v in cells}
        return {c: _SPANISH[t] for c, t in up.items() if t in _SPANISH} if {'CH', 'G'} <= set(up.values()) else {}

    cells = [(c, v) for c, v in enumerate(row) if isinstance(v, str) or (isinstance(v, (int, float)) and not isinstance(v, bool))]
    es = spanish(cells)
    if es:
        cols = {c: t for c, t in es.items()}
    else:
        cols = {c: _txt(v) for c, v in cells if isinstance(v, str) and parse_size(v)}
    if len(cols) < 3 and not (len(cols) == 2 and _two_sizes_ok([(c, parse_size(t) or ('',)) for c, t in cols.items()])):
        return None
    end = i + 1
    for k in range(i + 1, min(i + 4, len(rows))):
        nxt = rows[k]
        if _styles_in(nxt):
            break
        parts = {c: _txt(v) for c, v in enumerate(nxt) if isinstance(v, str) and parse_size(v)}
        if len(parts) < 3:
            if any(_txt(v) for v in nxt):
                break
            continue
        have = {c: parse_size(t) for c, t in cols.items()}
        more = {c: parse_size(t) for c, t in parts.items()}
        if all(x and x[0] == 'V' for x in more.values()):
            # sleeves under necks: a neck that spans two columns belongs to both
            new = {}
            for c in sorted(parts):
                left = [x for x in cols if x <= c]
                if left:
                    new[c] = cols[max(left)] + ' ' + parts[c]
            cols, end = new, k + 1
        elif set(parts) & set(cols) and {x[0] for x in more.values() if x} != {x[0] for x in have.values() if x}:
            cols = {c: (cols[c] + ' ' + parts.get(c, '')).strip() for c in cols}
            end = k + 1
        else:
            break
    keys = [(c, parse_size(t)) for c, t in sorted(cols.items())]
    keys = [(c, k) for c, k in keys if k]
    # one kind only: a stray "38" or "S" outside the size block is not a size column
    kinds = {}
    for _, k in keys:
        kinds[k[0]] = kinds.get(k[0], 0) + 1
    if not kinds:
        return None
    main = max(kinds, key=kinds.get)
    keys = _block([(c, k) for c, k in keys if k[0] == main])
    if main == 'V' or len(keys) < 2 or (len(keys) == 2 and not _two_sizes_ok(keys)):
        return None
    return keys, end


def _block(keys):
    """The longest run of neighbouring size columns: the L of "L x W x H" further right is not a size."""
    runs = [[]]
    for c, k in keys:
        if runs[-1] and c - runs[-1][-1][0] > 2:
            runs.append([])
        runs[-1].append((c, k))
    return max(runs, key=len)


def _two_sizes_ok(keys):
    """Big & Tall often ships in two sizes only (2XL and 3XL)."""
    return all(k[0] == 'N' for _, k in keys) or all(k[0] == 'A' and k[1][0] in '2345' for _, k in keys)


def _header_text(rows, i, end, width, size_cols=()):
    """Every column's heading: the size rows and the row above them. Rows that only hold the scales
    (8-8-4-4-4-8 over 4-4-4-8-8-8) are looked past, the headings sit on top of them."""
    top, out = max(0, i - 1), []
    while top > 0 and i - top < 5 and any(_txt(v) for v in rows[top]) and \
            all(c in size_cols and _num(v) for c, v in enumerate(rows[top]) if _txt(v)):
        top -= 1
    for c in range(width):
        out.append(' '.join(_txt(rows[k][c]) for k in range(top, end) if c < len(rows[k]) and rows[k][c] is not None).upper().strip())
    return out


def read_packing_list(data, name=''):
    """{'styles': {STYLE: pack or {'solid': True}}, 'problems': [...], 'ref': 'PC26-626'}"""
    seen, problems, odd = {}, [], {}
    any_style = set()
    file_ref = _list_ref(name)
    for sheet, rows in grids(data, name):
        if re.search(r'CONTAINER|INVOICE|PROFORMA|RAW MATERIAL', sheet.upper()):
            continue
        sheet_style = (_styles_in([sheet]) or [None])[0]
        head = None
        last = sheet_style
        i = 0
        while i < len(rows):
            row = rows[i]
            h = _size_header(rows, i) if row else None
            if h:
                keys, end = h
                cols = [c for c, _ in keys]
                hdr = _header_text(rows, i, end, max(len(rows[k]) for k in range(max(0, i - 4), end)), cols)
                head = {'cols': cols, 'keys': [k for _, k in keys],
                        'ctns': next((c for c, t in enumerate(hdr) if c not in cols and _H_CTNS.search(t) and not _H_PER.search(t)), None),
                        'per': next((c for c, t in enumerate(hdr) if c not in cols and _H_PER.search(t)), None)}
                last = sheet_style
                i = end
                continue
            st = _styles_in(row)
            any_style.update(st)
            if st:
                last = st[0]
            i += 1
            if not head:
                continue
            words = ' '.join(_txt(v).upper() for v in row if isinstance(v, str))
            if not st and re.search(r'\bTOTAL\b|合计|小计', words):
                if not sheet_style:
                    last = None
                continue
            if not last:
                continue
            q = [_num(row[c]) if c < len(row) else None for c in head['cols']]
            if any(x is not None and (x < 0 or x != int(x)) for x in q):
                continue
            q = [int(x or 0) for x in q]
            s = sum(q)
            if s <= 0:
                continue
            others = {c: _num(v) for c, v in enumerate(row) if c not in head['cols'] and _num(v)}
            vals = list(others.values())
            per_col = others.get(head['per']) if head['per'] is not None else None
            ctn_col = others.get(head['ctns']) if head['ctns'] is not None else None
            ctn_col = ctn_col if ctn_col and ctn_col == int(ctn_col) else None
            carton, n, master = None, None, None
            # pieces per carton m: the row's own cartons x m = its total. m can be a multiple of the sizes
            # when they show one inner pack (1-2-2-1 with 36 per carton, or 12 pieces x 3 packs)
            ms = [m for m in sorted({s, *vals}) if m >= s and m == int(m) and m % s == 0 and m <= MAX_CARTON
                  and ctn_col and ctn_col * m in vals and ctn_col * m >= m]
            if ms and s <= MAX_CARTON:
                carton, n, master = q, ctn_col, int(per_col if per_col in ms else s if s in ms else ms[-1])
            elif per_col is None and ctn_col and ctn_col > 1 and s in vals and s % ctn_col == 0 and s / ctn_col in vals \
                    and all(x % ctn_col == 0 for x in q):
                n, master = ctn_col, int(s // ctn_col)                            # totals, with the carton size on the row
                carton = [int(x // n) for x in q]
            elif s <= MAX_CARTON and (per_col == s or (per_col is None and s in vals)):
                n2 = [v for v in vals if v >= 1 and v == int(v) and s * v in vals and v != s]
                carton, n, master = q, ctn_col or (n2[0] if n2 else 1), s         # sizes are per carton
            elif per_col and per_col == int(per_col) and s % per_col == 0 and (ctn_col is None or ctn_col * per_col == s):
                n, master = s / per_col, int(per_col)                             # sizes are the totals of n cartons
                if all(x % n == 0 for x in q):
                    carton = [int(x // n) for x in q]
                elif sum(1 for x in q if x) == 1:
                    carton = [int(per_col) if x else 0 for x in q]
            elif per_col is None and ctn_col and s % ctn_col == 0 and s in vals and all(x % ctn_col == 0 for x in q):
                n, master = ctn_col, int(s // ctn_col)
                carton = [int(x // n) for x in q]
            if not carton:
                o = odd.setdefault(last, [sheet[:30], 0])
                o[1] += s if st else 0            # a line without its style number can be a total
                continue
            e = seen.setdefault(last, {})
            k = (tuple(head['keys']), _ratio(carton))
            d = e.setdefault(k, {'units': 0, 'cartons': {}, 'inner': {}})
            d['units'] += int(n * master)
            d['cartons'][master] = d['cartons'].get(master, 0) + int(n)
            if master > sum(carton):
                d['inner'][sum(carton)] = d['inner'].get(sum(carton), 0) + int(n)
    styles = {}
    for style, packs in seen.items():
        mixed = {k: v for k, v in packs.items() if sum(1 for x in k[1] if x) >= 2}
        solid_units = sum(v['units'] for k, v in packs.items() if k not in mixed)
        mixed_units = sum(v['units'] for v in mixed.values())
        if not mixed or solid_units > mixed_units:
            styles[style] = {'solid': True, 'units': solid_units + mixed_units}
            continue
        (keys, ratio), top = max(mixed.items(), key=lambda kv: kv[1]['units'])
        if top['units'] < mixed_units / 2:
            styles[style] = {'mixed': True, 'units': mixed_units}
            problems.append(f'{style}: packed several ways, no main one')
            continue
        used = [(k, r) for k, r in zip(keys, ratio) if r]
        final = settle([k for k, _ in used]) if used[0][0][0] != 'A' else None
        if used[0][0][0] == 'A':
            full = settle(list(keys))
            final = [full[list(keys).index(k)] for k, _ in used] if full else None
        if not final:
            problems.append(f'{style}: size names not understood')
            continue
        master = max(top['cartons'].items(), key=lambda kv: kv[0] * kv[1])[0]
        inner = max(top['inner'], key=top['inner'].get) if top['inner'] else None
        p = make_pack(final, [r for _, r in used], master=master, inner=inner)
        if not p:
            continue
        p['units'] = mixed_units
        if odd.get(style, ('', 0))[1] > mixed_units:
            continue                 # only a leftover carton of it was understood, not its main rows
        share = top['units'] / mixed_units
        if share < 0.9:
            p['note'] = f'{round(share * 100)}% of the units packed this way'
        styles[style] = p
    problems += [f'{s}: the rows of {sh} do not add up' for s, (sh, _) in odd.items() if s not in styles]
    missing = sorted(any_style - set(styles))
    return {'styles': styles, 'problems': _uniq(problems)[:40], 'ref': file_ref, 'unread': missing[:200]}


def _uniq(items):
    return list(dict.fromkeys(items))


def _list_ref(name):
    m = LIST_REF.search(name.upper())
    if m:
        return re.sub(r'\s', '', m.group(1))
    m = ORDER_REF.search(name.upper())
    return re.sub(r'\s', '', m.group(1)) if m else ''


# ── Production orders ────────────────────────────────────────────────────────
SLIM6 = [('N', '14', '32'), ('N', '15', '32'), ('N', '15', '34'), ('N', '16', '32'), ('N', '16', '34'), ('N', '17', '34')]
REG7 = [('N', '15', '32'), ('N', '15', '34'), ('N', '16', '32'), ('N', '16', '34'), ('N', '17', '32'), ('N', '17', '34'), ('N', '18', '34')]
_A = r'(?:EXTRA\s*LARGE|X-?LARGE|SMALL|MEDIUM|LARGE|XXXL|XXL|[2-6]XLT|[2-6]XL|[2-6]X|XLT|XS|XL|ST|MT|LT|S|M|L)'
_PAIR_AN = re.compile(rf'(?<![A-Z0-9])({_A})\s*[:=(-]?\s*(\d{{1,2}})(?![\dA-Z.])')
_PAIR_NA = re.compile(rf'(?<![A-Z0-9.-])(\d{{1,2}})\s*[-]?\s*({_A})(?![A-Z0-9])')
_ALPHA_LIST = re.compile(rf'(?<![A-Z0-9])({_A}(?:\s*[-/,|]\s*{_A}){{2,}})(?![A-Z0-9])')
_NUM_LIST = re.compile(r'(?<![\d.])(\d{1,2}(?:\s*[-/,|]\s*\d{1,2}){2,})(?![\d.])')


def _letters(text):
    out = []
    for m in _ALPHA_RE.finditer(re.sub(r'\s+', ' ', re.sub(r'EXTRA\s+LARGE', 'EXTRA LARGE', text))):
        out.append(('A', _ALPHA[m.group(1)]))
    return out


def text_scale(text):
    """A size scale written as words: "S4 M12 L12 XL8", "1S / 2M / 2L / 1XL", "2x-3x-4x (2-2-2)",
    "SMALL/MEDIUM/LARGE/EXTRA LARGE 1/2/2/1", "SL PPK (1,2,1,1,2,2)". Returns (keys, qty) or None."""
    t = _txt(text).upper()
    if len(t) < 5 or len(t) > 1500:
        return None
    for rx, order in ((_PAIR_AN, (1, 2)), (_PAIR_NA, (2, 1))):
        hits = [(('A', _ALPHA[re.sub(r'\s+', ' ', m.group(order[0]))]), int(m.group(order[1])))
                for m in rx.finditer(t) if re.sub(r'\s+', ' ', m.group(order[0])) in _ALPHA]
        run = []
        for k, n in hits:
            if k in [x for x, _ in run]:
                break
            run.append((k, n))
        if len(run) >= 3 and all(0 < n <= 48 for _, n in run) and sum(n for _, n in run) in _SUMS:
            keys = settle([k for k, _ in run])
            if keys:
                return keys, [n for _, n in run]
    lists = [_letters(m.group(1)) for m in _ALPHA_LIST.finditer(t)]
    nums = [[int(x) for x in re.findall(r'\d+', m.group(1))] for m in _NUM_LIST.finditer(t)]
    for ks in lists:
        for ns in nums:
            if len(ks) == len(ns) and len(set(ks)) == len(ks) and sum(ns) in _SUMS and all(n > 0 for n in ns):
                keys = settle(ks)
                if keys:
                    return keys, ns
    if re.search(r'\bSL(IM)?\b', t):
        for ns in nums:
            if len(ns) == 6 and sum(ns) in (9, 12, 18, 36) and all(n > 0 for n in ns):
                return list(SLIM6), ns
    return None


_SUMS = {5, 6, 8, 9, 10, 12, 14, 15, 18, 20, 24, 30, 36, 48, 50, 60, 72}


def _cell_scales(rows):
    """Every size scale written in cells: [{'keys','qty','title','row'}]"""
    out = []
    used_rows = set()
    n = len(rows)

    def title(i):
        t = []
        for k in range(max(0, i - 3), i + 1):
            for v in rows[k]:
                if isinstance(v, str) and re.search(r'SCALE|PPK|PREPACK|PRE-PACK|FIT|SLEEVE|INNER|BLAZER|PANT|VEST|WHITE|SOLID|PRINT|BIG|TALL|RATIO', v.upper()):
                    t.append(_txt(v)[:80])
        return ' | '.join(t)[-240:]

    for i in range(n):
        row = rows[i]
        if not row or i in used_rows or _styles_in(row):
            continue
        # neck across, sleeve down the side
        necks = [(c, parse_size(v)) for c, v in enumerate(row) if isinstance(v, str) and (parse_size(v) or ('',))[0] == 'K']
        if len(necks) >= 3:
            keys, qty, rws = [], [], []
            for k in range(i + 1, min(i + 6, n)):
                side = [parse_size(v) for c, v in enumerate(rows[k]) if c < necks[0][0] and isinstance(v, str)]
                side = [x for x in side if x and x[0] == 'V']
                if not side:
                    if keys:
                        break
                    continue
                for c, nk in necks:
                    v = _num(rows[k][c]) if c < len(rows[k]) else None
                    if v and v == int(v) and 0 < v <= 48:
                        keys.append(('N', nk[1], side[0][1]))
                        qty.append(int(v))
                rws.append(k)
            if len(keys) >= 3 and sum(qty) in _SUMS and len(set(keys)) == len(keys):
                out.append({'keys': keys, 'qty': qty, 'title': title(i), 'row': i})
                used_rows.update(rws)
                continue
        # one line of sizes with a line of pieces under it
        h = _size_header(rows, i)
        if h:
            cols = [c for c, _ in h[0]]
            final = settle([k for _, k in h[0]])
            if final:
                for k in range(h[1], min(h[1] + 8, n)):
                    if _styles_in(rows[k]):
                        break
                    q = [_num(rows[k][c]) if c < len(rows[k]) else None for c in cols]
                    have = [x for x in q if x is not None]
                    if len(have) >= max(3, len(cols) - 1) and all(x == int(x) and 0 <= x <= 48 for x in have) \
                            and sum(1 for x in have if x > 0) >= 3 and int(sum(have)) in _SUMS:
                        out.append({'keys': final, 'qty': [int(x or 0) for x in q], 'title': title(i), 'row': i})
                        used_rows.update(range(i, k + 1))
                        break
    # sizes down the side: "S | 14-14.5 | 32/33 | 1"
    run = []

    def flush():
        ks = [k for k, _, _ in run]
        final = settle(ks) if len(run) >= 3 else None
        qs = [q for _, q, _ in run]
        if final and sum(qs) in _SUMS:
            out.append({'keys': final, 'qty': qs, 'title': title(run[0][2]), 'row': run[0][2]})
        run.clear()

    for i in range(n):
        row = rows[i]
        got = None
        if row and not _styles_in(row) and i not in used_rows:
            words, q = [], None
            for v in row[:12]:
                if v is None:
                    continue
                x = _num(v) if not isinstance(v, str) else None
                if x is not None and words:
                    q = x
                    break
                if isinstance(v, str):
                    if not parse_size(v) and not parse_size(' '.join(words + [_txt(v)])):
                        if words:
                            x = _num(v)
                            if x is not None:
                                q = x
                        break
                    words.append(_txt(v))
            k = parse_size(' '.join(words)) if words else None
            if k and k[0] != 'V' and q and q == int(q) and 0 < q <= 48 and k not in [x for x, _, _ in run]:
                got = (k, int(q), i)
        if got:
            run.append(got)
        else:
            flush()
    flush()
    return out


def fit_of(style):
    return style[-3:-1]


_SHORT = {'SS', 'SR', 'SB', 'ST', 'TB'}
_BIG = {'BT', 'BB', 'TT', 'WB', 'SB', 'ST', 'TB'}


def pack_for_fit(style, pack):
    """One list often has a single row of headings for every style on it. A short sleeve typed under the long
    sleeve headings (14/32, 15/32...) gets its letters: one column per neck, the neck says which; four sizes in
    the first four columns are S M L XL. None when the headings cannot be this fit's (a regular fit from 14, a
    tall without tall sleeves). Any other pack comes back as it is."""
    keys, fit = [parse_size(str(x)) for x, _ in pack['sizes']], fit_of(style)
    if not keys or any(not k or k[0] != 'N' for k in keys):
        return pack
    if fit not in _SHORT:
        necks, sleeves = [float(k[1]) for k in keys], [int(k[2]) for k in keys]
        wrong = (fit == 'RF' and min(necks) < 15) or (fit == 'TT' and max(sleeves) < 36) or (fit == 'BB' and min(sleeves) > 35)
        return None if wrong else pack
    letters = [NECK_ALPHA.get(k[1]) for k in keys]
    if None in letters or len(set(letters)) != len(letters):
        if keys != SLIM6[:4]:
            return None
        letters = ['S', 'M', 'L', 'XL']
    return {**pack, 'sizes': [[x, q] for x, (_, q) in zip(letters, pack['sizes'])]}


def scale_suits(style, keys, title=''):
    """False when a scale cannot be this style's (a slim scale on a regular fit, a big scale on a slim fit...)."""
    fit = fit_of(style)
    if style[2:4] == 'VD' and style[4:6] in ('WB', 'BT'):
        fit = 'BT'
    kinds = {k[0] for k in keys}
    t = title.upper()
    pants = style[4:5] == 'P' and fit in ('SE', 'SH', 'CE', 'CH', 'CR', 'SC')
    if kinds == {'W'}:
        return fit not in ('SL', 'RF', 'SS')
    if kinds == {'N'}:
        if fit in _SHORT or pants or fit in ('BR', 'DB'):
            return False
        necks = [float(k[1]) for k in keys]
        if fit in _BIG:
            return min(necks) >= 17
        if min(necks) >= 18:
            return False
        if fit == 'RF' and min(necks) < 15:
            return False
        if fit == 'SL' and max(necks) >= 18:
            return False
    if kinds == {'A'}:
        if pants:
            return False
        letters = [k[1] for k in keys]
        big_only = all(x[0] in '2345' for x in letters)
        if fit in _BIG:
            return big_only or 'BIG' in t or not any(x in ('S', 'M') for x in letters)
        if big_only:
            return False
    if kinds == {'C'}:
        return fit in ('BR', 'DB', 'BT') or style[4:5] in ('P', 'B')
    if 'SHORT SLEEVE' in t and 'LONG' not in t and fit not in _SHORT:
        return False
    if 'LONG SLEEVE' in t and 'SHORT' not in t and fit in _SHORT:
        return False
    return True


def _pick(style, desc, scales):
    """The one scale of a sheet that belongs to a style, or (None, reason)."""
    ok = [s for s in scales if scale_suits(style, s['keys'], s.get('title', ''))]
    distinct = {}
    for s in ok:
        order = sorted(zip(s['keys'], _ratio(s['qty'])), key=lambda p: _sort_key(p[0]))
        distinct.setdefault(tuple((k, q) for k, q in order if q), s)
    if len(distinct) == 1:
        return next(iter(distinct.values())), ''
    if not distinct:
        return None, 'no scale for this fit'
    fit = fit_of(style)
    words = {'SL': r'SLIM', 'RF': r'REGULAR', 'TF': 'TAILORED', 'MF': 'MODERN', 'SS': r'SHORT', 'SR': r'SHORT'}.get(fit)
    if words:
        named = {k: s for k, s in distinct.items() if re.search(words, s.get('title', '').upper())}
        if len(named) == 1:
            return next(iter(named.values())), ''
    # "WHITE" and "SOLID/PRINTED" scales side by side: the order's own colour says which
    d = desc.upper()
    white = bool(re.search(r'\bWHITE SOLID\b|\bSOLID WHITE\b|^\s*WHITE\s*$', d))
    w = {k: s for k, s in distinct.items() if re.search(r'WHITE', s.get('title', '').upper())
         and not re.search(r'SOLID|PRINT', s.get('title', '').upper())}
    o = {k: s for k, s in distinct.items() if re.search(r'SOLID|PRINT', s.get('title', '').upper())
         and not re.search(r'WHITE', s.get('title', '').upper())}
    if len(w) == 1 and len(o) == 1 and len(distinct) == 2 and d:
        return next(iter((w if white else o).values())), ''
    return None, 'more than one size scale on the order'


_SKIP_SHEET = re.compile(r'LINE\s*SHEET|SWATCH|UPC|ARTWORK|SAMPL|FABRIC|SPEC|PICTURE|PHOTO', re.I)
_SOLID_TEXT = re.compile(r'EACH SIZE IN ITS OWN|PACKED BY SIZE|SOLID SIZE|ONE SIZE PER CARTON|SOLID PACK', re.I)


_ALL_SOLID = re.compile(r'ALL PACKED BY SIZE|ALL STYLES.{0,20}(?:SOLID SIZE|BY SIZE)', re.I)


def _order_ref(*texts):
    for t in texts:
        m = ORDER_REF.search(str(t or '').upper())
        if m:
            return re.sub(r'\s', '', m.group(1))
    return ''


def _order_sheet(sheet, rows, name):
    """Styles of one sheet with what their own row says about the pack."""
    styles = OrderedDict()
    cols = {}
    for i, row in enumerate(rows):
        for c, v in enumerate(row):
            if isinstance(v, str):
                t = re.sub(r'\s+', ' ', v.upper())
                if len(t) < 60:
                    if re.search(r'CASE PACK|^MASTER (?:PACK|QTY|CARTON)', t):
                        cols['master'] = c
                    elif re.search(r'^INNERS?\b', t):
                        cols['inner'] = c
        st = _styles_in(row[:6])
        # the order table: a style in one of the first columns, on a row with quantities
        if len(st) != 1 or not any(isinstance(v, (int, float)) and not isinstance(v, bool) for v in row):
            continue
        s = st[0]
        e = styles.setdefault(s, {'desc': '', 'master': None, 'inner': None, 'text': None, 'solid': False})
        words = [_txt(v) for v in row if isinstance(v, str)]
        e['desc'] = (e['desc'] + ' | ' + ' | '.join(w for w in words if len(w) < 80))[:400]
        for k in ('master', 'inner'):
            c = cols.get(k)
            v = _num(row[c]) if c is not None and c < len(row) else None
            if v and v == int(v) and 1 < v <= 144:
                e[k] = int(v)
        for w in words:
            if _SOLID_TEXT.search(w):
                e['solid'] = True
            got = text_scale(w) if not e['text'] else None
            if got:
                e['text'] = {'keys': got[0], 'qty': got[1], 'title': w[:120]}
    return styles


def _stated_pack(rows):
    """(master, inner) from sentences such as "Shirts must be packed in 9 PIECE prepacks / master of 36 pieces"."""
    master = inner = None
    for row in rows:
        for v in row:
            if not isinstance(v, str) or len(v) > 600:
                continue
            t = v.upper()
            m = re.search(r'MASTER\s*(?:CARTON|CASE|PACK|OF)*\s*(?:OF)?\s*(\d{1,3})\s*(?:PC|PIECE)|(\d{1,3})\s*PC?S?\.?\s*(?:PIECE)?\s*MASTER', t)
            if m and not master:
                master = int(m.group(1) or m.group(2))
            m = re.search(r'PACKED IN\s*(\d{1,2})\s*(?:PC|PIECE)', t)
            if m and not inner:
                inner = int(m.group(1))
    if inner and inner >= 24:
        master, inner = master or inner, None
    return master, inner


def read_order(data, name=''):
    """{'styles': {STYLE: pack}, 'problems': [...], 'open': {STYLE: {...}}, 'pictures': [...]}
    'open' holds the styles whose scale is not in the cells: read_order_pictures' answer completes them."""
    sheets = []
    for sheet, rows in grids(data, name):
        if not rows:
            continue
        sheets.append((sheet, rows))
    styles, problems, open_styles = {}, [], {}
    file_scales = []
    prepared = []
    for sheet, rows in sheets:
        table = {} if _SKIP_SHEET.search(sheet) else _order_sheet(sheet, rows, name)
        scales = _cell_scales(rows)
        for i, row in enumerate(rows):
            if _styles_in(row):
                continue
            for v in row:
                if isinstance(v, str) and re.search(r'SCALE|PREPACK|PRE-PACK|PPK|PACK BREAK|INNER|SIZES', v.upper()):
                    got = text_scale(v)
                    if got:
                        scales.append({'keys': got[0], 'qty': got[1], 'title': _txt(v)[:160], 'row': i})
        file_scales += scales
        prepared.append((sheet, rows, table, scales))
    for sheet, rows, table, scales in prepared:
        if not table:
            continue
        master0, inner0 = _stated_pack(rows)
        by_size = any(isinstance(v, str) and _ALL_SOLID.search(v) for r in rows if not _styles_in(r) for v in r)
        ref = _order_ref(sheet, name, *[v for r in rows[:9] for v in r if isinstance(v, str)])
        for s, e in table.items():
            if e['solid'] or by_size:
                styles[s] = {'solid': True, 'ref': ref}
                continue
            pick, why = (e['text'], '') if e['text'] and scale_suits(s, e['text']['keys']) else _pick(s, e['desc'], scales or file_scales)
            master = e['master'] or master0
            inner = e['inner'] or inner0
            if not pick:
                open_styles[s] = {'sheet': sheet, 'ref': ref, 'desc': e['desc'], 'master': master, 'inner': inner, 'why': why}
                continue
            p = order_pack(pick['keys'], pick['qty'], master, inner)
            if not p:
                open_styles[s] = {'sheet': sheet, 'ref': ref, 'desc': e['desc'], 'master': master, 'inner': inner, 'why': 'the scale does not fit the carton'}
                continue
            p['ref'] = ref
            styles[s] = p
            open_styles.pop(s, None)
    for s in list(open_styles):
        if s in styles:
            open_styles.pop(s)
    return {'styles': styles, 'problems': _uniq(problems)[:40], 'open': open_styles, 'ref': _order_ref(name)}


def order_pack(keys, qty, master, inner):
    per = sum(_ratio(qty))
    total = sum(qty)
    assumed = not master and total < 24          # the order names no carton: 36 is only the usual one
    if not master:
        master = total if total >= 24 or 36 % per else 36
    if master % per:
        master = total
    p = make_pack(keys, qty, master=master, inner=inner)
    if p and assumed:
        p['assumed'] = True
    return p


# ── Pictures inside an order (many orders carry the size scale as a picture) ─
def order_pictures(data, limit=8):
    """The pictures that can hold a size scale: [{'sheet','ext','data','w','h'}], smallest sheets' strips first."""
    if data[:2] != b'PK':
        return []
    import posixpath
    from xml.etree import ElementTree as ET
    from PIL import Image
    out = []
    z = zipfile.ZipFile(io.BytesIO(data))
    names = set(z.namelist())

    def rels(part):
        p = posixpath.join(posixpath.dirname(part), '_rels', posixpath.basename(part) + '.rels')
        if p not in names:
            return {}
        r = {}
        for e in ET.fromstring(z.read(p)):
            if e.get('TargetMode') == 'External':
                continue
            tgt = e.get('Target') or ''
            r[e.get('Id')] = tgt.lstrip('/') if tgt.startswith('/') else posixpath.normpath(posixpath.join(posixpath.dirname(part), tgt))
        return r

    ns_r = '{http://schemas.openxmlformats.org/officeDocument/2006/relationships}'
    wb = ET.fromstring(z.read('xl/workbook.xml'))
    wr = rels('xl/workbook.xml')
    seen = set()
    for sh in wb.iter('{http://schemas.openxmlformats.org/spreadsheetml/2006/main}sheet'):
        if sh.get('state') in ('hidden', 'veryHidden') or _SKIP_SHEET.search(sh.get('name') or ''):
            continue
        part = wr.get(sh.get(ns_r + 'id'))
        if not part:
            continue
        for d in rels(part).values():
            if 'drawing' not in d or not d.endswith('.xml') or d not in names:
                continue
            for media in rels(d).values():
                if '/media/' not in media or media in seen or media not in names:
                    continue
                seen.add(media)
                raw = z.read(media)
                try:
                    im = Image.open(io.BytesIO(raw))
                    w, h = im.size
                except Exception:
                    continue
                if w < 180 or h < 40 or len(raw) > 4_000_000:
                    continue
                out.append({'sheet': sh.get('name') or '', 'w': w, 'h': h, 'data': raw})
    # size scale strips are small; full page swatch cards are big
    out.sort(key=lambda p: p['w'] * p['h'])
    keep = []
    for p in out[:limit]:
        im = Image.open(io.BytesIO(p['data'])).convert('RGB')
        k = min(1.0, 1100 / max(im.size))
        if k < 1:
            im = im.resize((int(im.size[0] * k), int(im.size[1] * k)))
        elif max(im.size) < 700:
            im = im.resize((im.size[0] * 2, im.size[1] * 2))
        buf = io.BytesIO()
        im.save(buf, 'JPEG', quality=88)
        keep.append({'sheet': p['sheet'], 'data': buf.getvalue()})
    return keep


def apply_picture_scales(result, answer):
    """Put the scales read from the pictures on the styles that were still open. Every scale is checked the
    same way as one read from cells; an answer that does not add up is dropped."""
    scales = []
    for s in (answer or {}).get('scales') or []:
        keys, qty = [], []
        for pair in s.get('sizes') or []:
            k = parse_size(str(pair.get('size') or ''))
            q = pair.get('pieces')
            if not k or not isinstance(q, int) or q < 0 or q > 72:
                keys = []
                break
            if q:
                keys.append(k)
                qty.append(q)
        final = settle(keys) if len(keys) >= 2 else None
        if not final or sum(qty) not in _SUMS:
            result['problems'].append('a size scale picture could not be used')
            continue
        scales.append({'keys': final, 'qty': qty, 'title': str(s.get('title') or '')[:200]})
    for s, e in list(result.get('open', {}).items()):
        pick, why = _pick(s, e.get('desc', ''), scales)
        if not pick:
            e['why'] = why if scales else 'no size scale found on the order'
            continue
        p = order_pack(pick['keys'], pick['qty'], e.get('master'), e.get('inner'))
        if p:
            p['ref'] = e.get('ref', '')
            p['note'] = 'read from the picture on the order'
            result['styles'][s] = p
            result['open'].pop(s)
    return result


def read_pdf_order(data, name=''):
    """A production order saved as a PDF: its styles from the text, its size scale from the text when it is
    there, else from the pages as pictures (result['pages'], completed by apply_picture_scales)."""
    import fitz
    doc = fitz.open(stream=data, filetype='pdf')
    lines = [ln for pg in doc for ln in pg.get_text().splitlines() if ln.strip()][:6000]
    rows = [[ln] for ln in lines]
    ref = _order_ref(name, *lines[:60])
    master, inner = _stated_pack(rows)
    scales = []
    for i, ln in enumerate(lines):
        if re.search(r'SCALE|PREPACK|PRE-PACK|PPK|INNER', ln.upper()):
            got = text_scale(ln)
            if got:
                scales.append({'keys': got[0], 'qty': got[1], 'title': ln[:160], 'row': i})
    styles, open_ = {}, {}
    for st in OrderedDict.fromkeys(x for r in rows for x in _styles_in(r)):
        pick, why = _pick(st, '', scales) if scales else (None, 'the scale is not in the text')
        p = order_pack(pick['keys'], pick['qty'], master, inner) if pick else None
        if p:
            styles[st] = dict(p, ref=ref)
        else:
            open_[st] = {'sheet': '', 'ref': ref, 'desc': '', 'master': master, 'inner': inner, 'why': why}
    pages = []
    if open_:
        for pg in list(doc)[:6]:
            k = min(1.6, 1300 / max(pg.rect.width, pg.rect.height, 1))
            pages.append({'sheet': '', 'data': pg.get_pixmap(matrix=fitz.Matrix(k, k)).tobytes('jpeg')})
    return {'styles': styles, 'problems': [], 'open': open_, 'ref': ref, 'pages': pages}


def read_file(kind, data, name=''):
    if data[:5] == b'%PDF-':
        return read_pdf_order(data, name) if kind == 'production_po' else {'styles': {}, 'problems': ['a PDF list'], 'ref': ''}
    return read_order(data, name) if kind == 'production_po' else read_packing_list(data, name)


if __name__ == '__main__':      # style_packs.py: python pack_reader.py <kind> <file> <name> <out.json> [<picture folder>]
    _kind, _path, _name, _out = sys.argv[1:5]
    with open(_path, 'rb') as _f:
        _data = _f.read()
    try:                        # a broken workbook must not take the web server's memory with it
        import resource
        resource.setrlimit(resource.RLIMIT_AS, (800 * 1024 * 1024, 800 * 1024 * 1024))
    except (ImportError, ValueError, OSError):
        pass
    # openpyxl loads numpy when it finds it, only to recognise numpy numbers. On a server with many
    # cores that alone reserves more memory than the limit above, and every file fails.
    sys.modules['numpy'] = None
    _res = read_file(_kind, _data, _name)
    _pages = _res.pop('pages', None)
    if _kind == 'production_po' and _res.get('open') and len(sys.argv) > 5:
        import os
        _n = 0
        for _p in (_pages if _pages is not None else order_pictures(_data)):
            with open(os.path.join(sys.argv[5], f'p{_n}.jpg'), 'wb') as _f:
                _f.write(_p['data'])
            _n += 1
        _res['pictures'] = _n
    with open(_out, 'w', encoding='utf-8') as _f:
        json.dump(_res, _f)

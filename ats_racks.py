"""ATS Rack Report (David, Dec 22 2026): what belongs on the two sample racks the team
shows customers, and what changed since the last report.

  - Warehouse rack: every style with warehouse ATS.
  - Overseas rack:  every style with ATS on production, with each delivery's ex-factory
    date and arrival-to-warehouse date.
  - A style is on a rack only with 35 units or more of ATS there (David: "dont show
    anything with ATS under 35"), judged on the style's total for that rack.
  - Added / removed: this report's rack list against the one the last report saved.

The numbers are the customer catalog's own (tjx_ats.TjxAtsBuilder on the anonymous catalog
feeds): smart routed, no NJ or ABFI stock, no lots landing there, no Amazon styles, no
by-size rows. Pure: no app import, so it is unit tested with synthetic feeds. app.py
gathers the feeds, draws the PDF and serves /export-ats-racks."""
from datetime import date

MIN_UNITS = 35
SNAPSHOT_VERSION = 1
MAX_DELIVERIES = 12          # per style in a saved snapshot (a card prints fewer)


def _iso(d):
    return d.isoformat() if d else None


def _d(v):
    """ISO text (or a date) -> date, else None."""
    if isinstance(v, date):
        return v
    try:
        return date.fromisoformat(str(v)[:10])
    except (TypeError, ValueError):
        return None


def fmt_date(v):
    """'Jan 5, 2027' or 'TBD'."""
    d = _d(v)
    return f'{d:%b} {d.day}, {d.year}' if d else 'TBD'


def sort_key(sku):
    """Fabric code, then serial, then the style number: the same design under two customer
    prefixes (RODKPK001SLS, TJDKPK001SLS) sits side by side, the way it hangs on a rack."""
    s = str(sku or '').upper()
    base = s.split('-')[0]
    if len(base) >= 9:
        return (0, base[4:6], base[6:9], s)
    return (1, '', '', s)


def rack_key(sku):
    """One hanger per style: a -V row (the same style in partial cartons) counts with its
    style, so TMNACT001SLS and TMNACT001SLS-V are one card with their ATS added up."""
    s = str(sku or '').strip().upper()
    return s[:-2] if s.endswith('-V') and len(s) > 2 else s


def _stock(row):
    return sum(_num(row.get(k)) for k in ('jtw', 'tr', 'dcw', 'qa', 'nj', 'abfi'))


def _num(v):
    try:
        return float(v) if v not in (None, '') else 0.0
    except (TypeError, ValueError):
        return 0.0


def _fob_pickup_etd(builder, sku, ref):
    """The ledger ex-factory date (or None) of this style's undated FOB Pickup lot on
    production `ref`; False when the undated lot is not an FOB Pickup one."""
    try:
        lots = builder.prod_by_style.get(str(sku or '').upper()) or []
    except Exception:
        return False
    hit = False
    for p in lots:
        raw = p.get('raw') or {}
        if p.get('etd') or p.get('arrival') or not raw.get('fob_pickup'):
            continue
        if str(p.get('production') or '').strip() != str(ref or '').strip():
            continue
        d = _d(raw.get('etd_raw'))
        if d:
            return d
        hit = None
    return hit


def build_racks(builder, is_sized=None, min_units=MIN_UNITS):
    """-> {'warehouse': [card], 'overseas': [card], 'gross': {SKU: [warehouse on hand, incoming,
    warehouse ATS, overseas ATS]}}.

    card: sku, brand (key), brand_full, color, fabrication, ats, and
      warehouse card: warehouses ('JTW, TR')
      overseas card:  deliveries [{'etd', 'arrival' (ISO or None), 'ats', 'ref'}], soonest first.
    Cards come grouped by brand in the platform's brand order, then by fabric and serial.
    `gross` lists every style in the feed (not only the ones on a rack), so a style that left
    a rack can say why."""
    sized = is_sized or (lambda sku: False)
    d = builder.display
    wh_by, os_by, order_wh, order_os = {}, {}, [], []
    gross = {}

    def card_base(item, key):
        sku = str(item.get('sku') or '')
        brand = item.get('brand_abbr')
        try:
            fabrication = d.fabric(sku)[1] or ''
        except Exception:
            fabrication = ''
        try:
            color = d.color_display(sku, brand) or ''
        except Exception:
            color = ''
        # 'own': the card's details come from the style's own row, not from its -V row
        return {'sku': key, 'brand': brand, 'brand_full': item.get('brand_full') or brand or '',
                'color': color, 'fabrication': fabrication, 'ats': 0, 'own': sku.upper() == key}

    def card_for(by, order, item, extra):
        key = rack_key(item.get('sku'))
        c = by.get(key)
        if c is None:
            c = by[key] = dict(card_base(item, key), **extra)
            order.append(key)
        elif not c['own'] and str(item.get('sku') or '').upper() == key:
            keep = {k: c[k] for k in ('ats', 'warehouses', 'deliveries') if k in c}
            c.clear()
            c.update(card_base(item, key), **keep)
        return c

    def g(key):
        return gross.setdefault(key, [0, 0, 0, 0])

    for row in builder.inventory:
        sku = str(row.get('sku') or '')
        if not sku or sized(sku):
            continue
        e = g(rack_key(sku))
        e[0] += int(_stock(row))
        e[1] += int(_num(row.get('incoming')))

    for item in builder.with_brands(builder.ats_items()):
        sku = str(item.get('sku') or '')
        if not sku or sized(sku):
            continue
        c = card_for(wh_by, order_wh, item, {'warehouses': []})
        c['ats'] += int(_num(item.get('total_ats')))
        for lab, k in (('JTW', 'jtw'), ('TR', 'tr'), ('DCW', 'dcw'), ('QA', 'qa')):
            if _num(item.get(k)) > 0 and lab not in c['warehouses']:
                c['warehouses'].append(lab)

    inc_items = [it for it in builder.with_brands(builder.incoming_items())
                 if it.get('sku') and not sized(str(it.get('sku')))]
    for row in builder.flow_rows(inc_items):
        c = card_for(os_by, order_os, row, {'deliveries': []})
        units = int(_num(row.get('total_ats')))
        if units <= 0:
            continue
        c['ats'] += units
        etd, arr = _iso(row.get('_flow_etd')), _iso(row.get('_flow_arrival'))
        ref = str(row.get('_flow_production') or '')
        fob = False
        if not etd and not arr:
            # An FOB Pickup lot (ledger warehouse FOB) never gets an arrival: the customer
            # collects at the factory. Its own ex-factory date is on the ledger line.
            fob_etd = _fob_pickup_etd(builder, row.get('sku'), ref)
            if fob_etd is not False:
                fob, etd = True, _iso(fob_etd)
        same = next((x for x in c['deliveries']
                     if x['etd'] == etd and x['arrival'] == arr and bool(x.get('fob')) == fob), None)
        if same:        # the style and its -V row on one delivery: one line
            same['ats'] += units
        else:
            dl = {'etd': etd, 'arrival': arr, 'ats': units, 'ref': ref}
            if fob:
                dl['fob'] = True
            c['deliveries'].append(dl)

    for key, c in wh_by.items():
        g(key)[2] = c['ats']
    for key, c in os_by.items():
        g(key)[3] = c['ats']

    def finish(by, order):
        cards = [by[k] for k in order if by[k]['ats'] >= min_units]
        for c in cards:
            c.pop('own', None)
            if 'warehouses' in c:
                c['warehouses'] = ', '.join(c['warehouses'])
            else:
                c['deliveries'].sort(key=lambda x: (x['arrival'] or x['etd'] or '9999', x['etd'] or '9999'))
        cards.sort(key=lambda c: (d.brand_sort_key(c['brand']), sort_key(c['sku'])))
        return cards

    return {'warehouse': finish(wh_by, order_wh), 'overseas': finish(os_by, order_os), 'gross': gross}


# ── the saved copy one report leaves for the next ──
def snapshot(racks, day, as_of=None, min_units=MIN_UNITS):
    """What the next report compares against: each rack's styles (enough to draw a card for a
    style that has since left) and every style's on-hand / incoming / ATS."""
    def wh(c):
        return {'a': c['ats'], 'b': c['brand'], 'n': c['brand_full'], 'f': c['fabrication'], 'c': c['color']}

    def ov(c):
        return dict(wh(c), d=[[x['etd'], x['arrival'], x['ats']] + ([1] if x.get('fob') else [])
                              for x in c['deliveries'][:MAX_DELIVERIES]])
    return {'v': SNAPSHOT_VERSION, 'day': _iso(_d(day)), 'asOf': as_of, 'min': min_units,
            'wh': {c['sku'].upper(): wh(c) for c in racks['warehouse']},
            'os': {c['sku'].upper(): ov(c) for c in racks['overseas']},
            'g': {k: list(v) for k, v in (racks.get('gross') or {}).items() if any(v)}}


def valid_snapshot(s):
    return (isinstance(s, dict) and isinstance(s.get('wh'), dict) and isinstance(s.get('os'), dict)
            and bool(s.get('day')))


def _card_from_snapshot(sku, e):
    c = {'sku': sku, 'brand': e.get('b'), 'brand_full': e.get('n') or e.get('b') or '',
         'color': e.get('c') or '', 'fabrication': e.get('f') or '', 'ats': int(e.get('a') or 0)}
    if 'd' in e:
        c['deliveries'] = [dict({'etd': x[0], 'arrival': x[1], 'ats': int(x[2] or 0), 'ref': ''},
                                **({'fob': True} if len(x) > 3 and x[3] else {}))
                           for x in (e.get('d') or []) if isinstance(x, (list, tuple)) and len(x) >= 3]
    return c


def diff(prev, racks, min_units=MIN_UNITS, brand_sort=None):
    """Rack changes since `prev` (a snapshot) -> {'warehouse': {'added': [...], 'removed': [...]},
    'overseas': {...}}. Every entry is a card plus 'why': a short plain reason.
    Added cards are today's; removed cards are drawn from the snapshot (what the rack held)."""
    out = {'warehouse': {'added': [], 'removed': []}, 'overseas': {'added': [], 'removed': []}}
    if not valid_snapshot(prev):
        return out
    gross_now = racks.get('gross') or {}
    gross_then = prev.get('g') or {}
    now_wh = {c['sku'].upper(): c for c in racks['warehouse']}
    now_os = {c['sku'].upper(): c for c in racks['overseas']}
    then_wh, then_os = prev['wh'], prev['os']

    def then(sku):
        v = gross_then.get(sku)
        return [int(x or 0) for x in v] if isinstance(v, (list, tuple)) and len(v) >= 4 else None

    def now(sku):
        v = gross_now.get(sku)
        return [int(x or 0) for x in v] if isinstance(v, (list, tuple)) and len(v) >= 4 else [0, 0, 0, 0]

    for sku, c in now_wh.items():
        if sku in then_wh:
            continue
        t = then(sku)
        if sku in then_os or (t and t[0] <= 0 and t[1] > 0):
            why = 'Arrived from overseas'
        elif not t or t[0] <= 0:
            why = 'New in the warehouse'
        else:
            why = 'Back in ATS'           # the stock was there, sold or held, and is free again
        out['warehouse']['added'].append(dict(c, why=why))
    for sku, e in then_wh.items():
        if sku in now_wh:
            continue
        n = now(sku)
        if n[0] <= 0:
            why = 'No stock left in the warehouse'
        elif n[2] <= 0:
            why = 'Sold or allocated in full'
        else:
            why = f'Only {n[2]:,} left, under {min_units}'
        out['warehouse']['removed'].append(dict(_card_from_snapshot(sku, e), why=why))
    for sku, c in now_os.items():
        if sku in then_os:
            continue
        t = then(sku)
        why = 'New on production' if (not t or t[1] <= 0) else 'Back in ATS'
        out['overseas']['added'].append(dict(c, why=why))
    for sku, e in then_os.items():
        if sku in now_os:
            continue
        n = now(sku)
        if n[1] <= 0:
            why = ('Arrived in the warehouse' if sku in now_wh
                   else 'Arrived and sold or allocated' if n[0] > 0 else 'No longer on production')
        elif n[3] <= 0:
            why = 'Sold or allocated in full'
        else:
            why = f'Only {n[3]:,} left, under {min_units}'
        out['overseas']['removed'].append(dict(_card_from_snapshot(sku, e), why=why))
    bs = brand_sort or (lambda b: str(b or ''))
    for rack in out.values():
        for lst in rack.values():
            lst.sort(key=lambda c: (bs(c.get('brand')), sort_key(c['sku'])))
    return out


def summarize(racks, changes=None):
    """Per brand (platform order kept from the cards) and in total: styles and units on each
    rack, and how many styles were added to / removed from each."""
    brands, order = {}, []

    def row(c):
        key = c.get('brand') or ''
        if key not in brands:
            brands[key] = {'brand': key, 'name': c.get('brand_full') or key,
                           'wh_styles': 0, 'wh_units': 0, 'os_styles': 0, 'os_units': 0,
                           'wh_added': 0, 'wh_removed': 0, 'os_added': 0, 'os_removed': 0}
            order.append(key)
        return brands[key]
    for c in racks['warehouse']:
        r = row(c)
        r['wh_styles'] += 1
        r['wh_units'] += c['ats']
    for c in racks['overseas']:
        r = row(c)
        r['os_styles'] += 1
        r['os_units'] += c['ats']
    for rack, pre in (('warehouse', 'wh'), ('overseas', 'os')):
        for kind in ('added', 'removed'):
            for c in ((changes or {}).get(rack) or {}).get(kind) or []:
                row(c)[f'{pre}_{kind}'] += 1
    rows = [brands[k] for k in order]
    total = {'brand': '', 'name': 'TOTAL'}
    for f in ('wh_styles', 'wh_units', 'os_styles', 'os_units', 'wh_added', 'wh_removed', 'os_added', 'os_removed'):
        total[f] = sum(r[f] for r in rows)
    return {'brands': rows, 'total': total}

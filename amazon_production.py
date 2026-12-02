"""
amazon_production.py: the weekly production check for Amazon (David, Dec 1 2026: "start making
production orders based on selling on Amazon, what we are sold out on and have coming in or what we
have coming in is not enough ... making sure we always have enough in stock"; "i just need to know
what needs more or less production"; "it should also check versa docs for the new production to not
send me duplicates once this is already in").

Two lists for David and Mark (they decide, nothing is ordered here):
    MORE  styles whose stock at Amazon + free AM warehouse stock + production already in Versa Docs
          does not cover 8 months of sales: what to produce, in whole 36-pc cartons.
    LESS  styles with more than 12 months of sales on hand and coming, that still have production
          not shipped: how much of it could come off.
Production already in Versa Docs is supply, so a style that was placed is never asked for again.

The rules are David's (Sep 9, Oct 2 and Oct 14 2026 production plans), ported from the Oct 14 engine:
    - exact AM warehouse SKUs only; -V partial cartons are ignored; a base row is a prepack pool split
      by the style's prepack spec, a sized row (neck/sleeve or letter, -FBA included) is that size
    - held units (committed + other customers' allocations) come off the warehouse first, then off
      production; Amazon's own APO is Amazon's supply, never a hold
    - every Amazon child must last 8 months (243 days) at its 30-day rate; a child nearly out at
      Amazon (under 12) takes its best month of the last year; a listed child at zero gets 180 or more
    - seasonal (David, Dec 1 2026): each month's rate is the higher of the 30-day rate and the same
      month last year
    - a style out at Amazon that really sold last Q4 gets a floor of last Q4 x 8/3, from 720 to 1,512
    - prepack styles trigger at style level (36 or more short): cartons = max(ceil(gap / 36), 20) in
      the platform's prepack spec; the main Nautica listing (parent B0DV8CLJ9F) is made BY SIZE: each
      short size up to whole cartons, then one carton at a time to the size with the least cover
      against its sales mix, up to the style gap and never under 720
    - never Ben Sherman, Geoffrey Beene, Reebok or Chaps, nor the styles David keeps out (listed in the
      agent's encrypted settings, never in this public file); pants are not planned
Pure functions: everything comes in as plain data, nothing is read or sent here.
"""
import io
import math
from datetime import date

import amazon_skus as K

CARTON = 36
DEFAULTS = {
    'target_days': 243,            # 8 months a child must last
    'zero_floor': 180,             # a listed child at zero at Amazon gets at least this much
    'min_style': 720,              # whole-style minimum: 20 cartons
    'max_floor': 1512,             # the sold-out floor's top
    'nearly_out': 12,              # under this at Amazon, a child's best month counts
    'less_months': 12,             # more than this many months on hand and coming = LESS
    'bysize_parents': ['B0DV8CLJ9F'],
    'excluded_brands': {'BE': 'Ben Sherman', 'GB': 'Geoffrey Beene', 'RB': 'Reebok', 'CH': 'Chaps'},
    'excluded_styles': [],         # David's list lives in the agent settings (production_rules)
    'excluded_prefixes': [],       # AM-prefixed programs that are not Amazon's (settings too)
    'seasonal': True,
}
_PANTS_FABRICS = ('PT', 'DP', 'PP')


def settings_of(overrides=None):
    s = dict(DEFAULTS)
    s.update({k: v for k, v in dict(overrides or {}).items() if k in DEFAULTS})
    return s


def ceil36(x):
    return int(math.ceil(max(0, x) / CARTON)) * CARTON


def round36(x):
    return int(round(x / CARTON)) * CARTON


def ym(d):
    return f'{d.year:04d}-{d.month:02d}'


def add_months(month, n):
    y, m = int(month[:4]), int(month[5:7]) + int(n)
    y += (m - 1) // 12
    m = (m - 1) % 12 + 1
    return f'{y:04d}-{m:02d}'


def months_ahead(today, n):
    """This month and the n-1 after it, as 'YYYY-MM'."""
    return [add_months(ym(today), i) for i in range(n)]


def last_q4(today):
    """The last finished October to December (today in Dec 2026: Q4 2025)."""
    y = today.year - 1
    return [f'{y}-10', f'{y}-11', f'{y}-12']


def split_by_ratio(units, ratio):
    """Largest-remainder split of units across sizes by ratio."""
    if units <= 0 or not ratio:
        return {k: 0 for k in (ratio or {})}
    tot = sum(ratio.values())
    raw = {k: units * v / tot for k, v in ratio.items()}
    out = {k: int(math.floor(x)) for k, x in raw.items()}
    left = units - sum(out.values())
    for k in sorted(raw, key=lambda k: -(raw[k] - out[k]))[:left]:
        out[k] += 1
    return out


def is_pants(base):
    return base[4:6] in _PANTS_FABRICS or K.fit_code(base) == 'SR'


def excluded(base, s):
    """'' when the style may be planned, else why not."""
    if not base.startswith(K.AMAZON_PREFIX):
        return 'not an AM style'
    if base in set(s['excluded_styles']) or any(base.startswith(p) for p in s['excluded_prefixes']):
        return 'kept out of Amazon production'
    name = dict(s['excluded_brands']).get(base[2:4])
    if name:
        return f'{name} is never produced for Amazon'
    if is_pants(base):
        return 'pants: sized by waist and inseam, not planned here'
    return ''


def _alpha(size, base):
    return K.alpha_size(size, K.fit_code(base)) if size else None


def plan(listings, warehouse, lots, ratio_of, today, overrides=None):
    """MORE and LESS production.
    listings: [{'sku', 'asin', 'parent', 'sellable', 'inbound', 'sold30', 'months': {'YYYY-MM': units}}]
        one per Amazon seller SKU (FBA and FBM twins are merged per size here)
    warehouse: [{'sku', 'on', 'incoming', 'committed', 'allocated', 'amazon_apo'}] every exact AM row;
        incoming = production in Versa Docs not landed yet
    lots: [{'style', 'units', 'etd', 'arrival', 'ref', 'factory', 'po'}] open production lots (dates
        as date objects or None), for the factory, the dates and what could still be cut
    ratio_of: base -> {size: pieces in one 36-pc carton} or None
    Returns {'more', 'less', 'covered', 'skipped', 'no_sales_yet', 'totals'}."""
    s = settings_of(overrides)
    today = today if isinstance(today, date) else today.date()
    ahead8, ahead12, q4 = months_ahead(today, 8), months_ahead(today, 12), last_q4(today)
    year_back = [add_months(ym(today), -i) for i in range(1, 13)]
    recent3 = year_back[:3]
    scale = s['target_days'] / 240.0                     # 8 calendar months = 243 days

    # Amazon children, FBA and FBM twins merged per (style, size)
    kids, unparsed = {}, []
    for li in listings:
        p = K.split_sku(li['sku'])
        if not p.base.startswith(K.AMAZON_PREFIX):
            continue
        size = _alpha(p.size, p.base) if p.size else None
        if p.size and not size:
            unparsed.append(li['sku'])
            continue
        if not size:
            continue                                     # a base-level Amazon listing: no size to plan
        c = kids.setdefault((p.base, size), {'size': size, 'skus': [], 'parents': set(), 'sellable': 0,
                                             'inbound': 0, 'sold30': 0, 'months': {}})
        c['skus'].append(li['sku'])
        if li.get('parent'):
            c['parents'].add(li['parent'])
        c['sellable'] += int(li.get('sellable') or 0)
        c['inbound'] += int(li.get('inbound') or 0)
        c['sold30'] += int(li.get('sold30') or 0)
        for m, u in (li.get('months') or {}).items():
            c['months'][m] = c['months'].get(m, 0) + int(u or 0)

    # every exact AM warehouse row, held units off the warehouse first, then off production
    wh = {}
    for r in warehouse:
        sku = K.norm_sku(r['sku'])
        if not sku.startswith(K.AMAZON_PREFIX) or K.is_partial_carton(sku):
            continue
        p = K.split_sku(sku)
        on, inc = max(0, int(r.get('on') or 0)), max(0, int(r.get('incoming') or 0))
        others = max(0, abs(int(r.get('allocated') or 0)) - int(r.get('amazon_apo') or 0))
        held = abs(int(r.get('committed') or 0)) + others
        held_wh = min(held, on)
        held_os = min(max(0, held - held_wh), inc)
        w = wh.setdefault(p.base, {'pool_on': 0, 'pool_inc': 0, 'size_on': {}, 'size_inc': {}, 'unknown': [],
                                   'held': 0})
        w['held'] += held
        if not p.size:
            w['pool_on'] += on - held_wh
            w['pool_inc'] += inc - held_os
            continue
        size = _alpha(p.size, p.base)
        if not size:
            w['unknown'].append(sku)
            continue
        w['size_on'][size] = w['size_on'].get(size, 0) + on - held_wh
        w['size_inc'][size] = w['size_inc'].get(size, 0) + inc - held_os

    lots_by = {}
    for lot in lots:
        b = K.base_of(lot.get('style'))
        if b.startswith(K.AMAZON_PREFIX):
            lots_by.setdefault(b, []).append(lot)

    bases = sorted({b for b, _sz in kids} | set(wh))
    more, less, covered, skipped, no_sales = [], [], [], [], []
    for base in bases:
        why = excluded(base, s)
        if why:
            skipped.append({'base': base, 'why': why})
            continue
        mine = {sz: c for (b, sz), c in kids.items() if b == base}
        w = wh.get(base) or {'pool_on': 0, 'pool_inc': 0, 'size_on': {}, 'size_inc': {}, 'unknown': [], 'held': 0}
        style_lots = sorted(lots_by.get(base, []), key=lambda x: (x.get('arrival') or x.get('etd') or date.max))
        if not mine:
            if w['pool_inc'] or any(w['size_inc'].values()):
                no_sales.append({'base': base, 'why': 'production coming but no Amazon listing yet',
                                 'coming': w['pool_inc'] + sum(w['size_inc'].values()), 'lots': style_lots})
            continue
        ratio = dict(ratio_of(base) or {})
        parents = sorted({p for c in mine.values() for p in c['parents']})
        bysize = bool(set(parents) & set(s['bysize_parents']))
        pool_on = split_by_ratio(w['pool_on'], ratio) if ratio else {}
        pool_inc = split_by_ratio(w['pool_inc'], ratio) if ratio else {}
        sizes = sorted(set(mine) | set(w['size_on']) | set(w['size_inc']) | set(ratio), key=K.size_rank)
        rows = []
        for sz in sizes:
            c = mine.get(sz)
            fba = (c['sellable'] + c['inbound']) if c else 0
            # a size nearly out takes its best month of the last 3, not of the year (a holiday
            # peak is not a run rate)
            best = max([c['months'].get(m, 0) for m in recent3] or [0]) if c else 0
            vel = (max(c['sold30'], best) if c['sellable'] < s['nearly_out'] else c['sold30']) if c else 0
            ly = [c['months'].get(add_months(m, -12), 0) for m in ahead8] if c else [0] * 8
            whs = w['size_on'].get(sz, 0) + pool_on.get(sz, 0)
            prs = w['size_inc'].get(sz, 0) + pool_inc.get(sz, 0)
            rates = [max(vel, x) if s['seasonal'] else vel for x in ly]
            target = sum(rates) * scale
            sold_year = sum(c['months'].get(m, 0) for m in year_back) if c else 0
            if c and fba == 0 and (c['sold30'] or sold_year):
                # a size at zero that sold in the last year gets the floor; a listing that never
                # sold does not (MRP hid those; the All Listings report shows every one)
                target = max(target, s['zero_floor'])
            rows.append({'size': sz, 'skus': sorted(c['skus']) if c else [], 'listed': bool(c),
                         'sold30': c['sold30'] if c else 0, 'vel30': vel, 'last_year_8': sum(ly),
                         'at_amazon': fba, 'sellable': c['sellable'] if c else 0, 'warehouse': whs, 'coming': prs,
                         'supply': fba + whs + prs, 'target': round(target),
                         'short': max(0, round(target) - (fba + whs + prs)) if c else 0,
                         'q4': sum(c['months'].get(m, 0) for m in q4) if c else 0})
        listed = [r for r in rows if r['listed']]
        demand30 = sum(r['vel30'] for r in listed)
        sold30 = sum(r['sold30'] for r in listed)
        supply = sum(r['supply'] for r in rows)
        at_amz = sum(r['at_amazon'] for r in rows)
        ly_months = [sum(mine[r['size']]['months'].get(add_months(m, -12), 0) for r in listed) for m in ahead8]
        style_rates = [max(demand30, x) if s['seasonal'] else demand30 for x in ly_months]
        style_target = sum(style_rates) * scale
        q4_units = sum(r['q4'] for r in listed)
        zero = [r['size'] for r in listed if r['at_amazon'] == 0]
        starved = q4_units > 0 and (at_amz == 0 or demand30 == 0 or
                                    (demand30 * 3 < q4_units / 9.0 and len(zero) * 2 >= len(listed)))
        floor = min(s['max_floor'], max(s['min_style'], round36(q4_units * 8 / 3.0))) if starved else 0
        gap = max(0, round(max(style_target, floor) - supply))
        need = sum(r['short'] for r in rows)
        history = sum(c['months'].get(m, 0) for c in mine.values() for m in year_back)
        if history == 0 and sold30 == 0 and q4_units == 0:     # no sign of demand in a year: nothing to plan
            if sum(r['coming'] for r in rows):
                no_sales.append({'base': base, 'why': 'listed, no Amazon sales in a year',
                                 'coming': sum(r['coming'] for r in rows), 'lots': style_lots})
            continue
        # the monthly rate the evidence shows (30 days, last year's same months, or for a style sold
        # out at Amazon last Q4's pace), for the months of stock; the 720 floor is a minimum, not a rate
        rate = max(style_target / (8 * scale), (q4_units / 3.0) if starved else 0)
        raw_floor = min(s['max_floor'], round36(q4_units * 8 / 3.0)) if starved else 0
        style = {'base': base, 'brand': base[2:4], 'fit': K.fit_code(base), 'parents': parents, 'bysize': bysize,
                 'ratio': ratio, 'rows': rows, 'sold30': sold30, 'demand30': demand30, 'supply': supply,
                 'at_amazon': at_amz, 'warehouse': sum(r['warehouse'] for r in rows),
                 'coming': sum(r['coming'] for r in rows), 'last_year_8': sum(ly_months),
                 'target': round(max(style_target, floor)), 'starved': starved, 'floor': floor, 'q4': q4_units,
                 'lots': style_lots, 'factories': sorted({x.get('factory') for x in style_lots if x.get('factory')}),
                 'unknown_wh': w['unknown'], 'held': w['held'], 'notes': [], 'rate': round(rate, 1),
                 # the last 3 full months' average, next to the 30 days (a holiday month runs high)
                 'avg3': round(sum(c['months'].get(m, 0) for c in mine.values() for m in recent3) / 3.0),
                 'months_now': round(supply / rate, 1) if rate else None, 'your_call': False}
        unlisted = [sz for sz in ratio if sz not in mine]
        if unlisted:
            style['notes'].append('no Amazon listing for size ' + ', '.join(sorted(unlisted, key=K.size_rank)))
        triggered = gap >= CARTON or (bysize and need >= s['min_style'] / 2)
        if triggered:
            produce = {}
            if bysize:
                produce = {r['size']: ceil36(r['short']) for r in rows if r['short'] > 0}
                if starved:
                    mix = {r['size']: r['q4'] for r in listed if r['q4']}
                else:
                    mix = {r['size']: r['vel30'] for r in listed if r['vel30']}
                mix = mix or dict(ratio)
                sup = {r['size']: r['supply'] for r in rows}
                want = max(sum(produce.values()), ceil36(gap) if gap > sum(produce.values()) else 0, s['min_style'])
                total = sum(produce.values())
                while total < want and mix:
                    sz = min(mix, key=lambda k: ((sup.get(k, 0) + produce.get(k, 0)) / mix[k], K.size_rank(k)))
                    produce[sz] = produce.get(sz, 0) + CARTON
                    total += CARTON
                style['packed_as'] = 'by size'
            elif ratio and sum(ratio.values()) == CARTON:
                cartons = max(int(math.ceil(gap / CARTON)), s['min_style'] // CARTON) if gap else 0
                produce = {sz: q * cartons for sz, q in ratio.items()} if cartons else {}
                style['packed_as'] = 'prepacks (' + ' '.join(f'{k}{ratio[k]}' for k in sorted(ratio, key=K.size_rank)) + ')'
                off = [r['size'] for r in listed if r['size'] not in ratio and r['short']]
                if off:
                    style['notes'].append('Amazon size ' + ', '.join(off) + ' is not in the prepack')
            else:
                style['notes'].append('needs production but has no 36-pc prepack rule')
                skipped.append({'base': base, 'why': 'no 36-pc prepack rule', 'gap': gap})
                continue
            produce = {k: v for k, v in produce.items() if v}
            units = sum(produce.values())
            for r in rows:
                r['produce'] = produce.get(r['size'], 0)
            if bysize:
                style['notes'].insert(0, 'short sizes: ' + ', '.join(
                    f'{k} {v:,}' for k, v in sorted(produce.items(), key=lambda kv: K.size_rank(kv[0]))))
            after = round((supply + units) / rate, 1) if rate else None
            # the 20-carton minimum can mean years of stock for a slow seller: David's call, as in
            # his Oct 2 sheet ("slow sellers, your call"), kept out of the totals. Only when the
            # minimum made the lot bigger than the need: a by-size style short in one size is not slow.
            needed = max(ceil36(max(0, round(max(style_target, raw_floor) - supply))),
                         sum(ceil36(r['short']) for r in rows) if bysize else 0)
            style.update(produce=produce, units=units, cartons=units // CARTON, gap=gap, months_after=after,
                         your_call=bool(units > needed and (after is None or after > s['less_months'])))
            more.append(style)
            continue
        # LESS: over 12 months on hand and coming, with production still to ship. A lot is never cut
        # under the 720 minimum: either the stock without it already covers 8 months and all of it
        # could go, or it keeps at least 720.
        ly12 = [sum(mine[r['size']]['months'].get(add_months(m, -12), 0) for r in listed) for m in ahead12]
        demand12 = sum(max(demand30, x) if s['seasonal'] else demand30 for x in ly12)
        unshipped = [x for x in style_lots if not x.get('etd') or x['etd'] > today]
        open_units = sum(int(x.get('units') or 0) for x in unshipped)
        if open_units and supply > demand12:
            if supply - open_units >= style['target']:
                cut = open_units
            else:
                cut = max(0, min(supply - style['target'], open_units - s['min_style'])) // CARTON * CARTON
            if cut >= CARTON:
                if K.fit_code(base) == 'SS':
                    style['notes'].append('short sleeve: sells mostly in spring and summer')
                style.update(cut=cut, cut_cartons=cut // CARTON, unshipped=unshipped, months_12=round(demand12),
                             open_units=open_units, all_of_it=cut == open_units)
                less.append(style)
                continue
        covered.append(base)
    more.sort(key=lambda x: (x['your_call'], x['brand'], -x['units']))
    less.sort(key=lambda x: (x['brand'], -x['cut']))
    main = [x for x in more if not x['your_call']]
    call = [x for x in more if x['your_call']]
    return {'more': more, 'less': less, 'covered': covered, 'skipped': skipped, 'no_sales_yet': no_sales,
            'unparsed': unparsed,
            'totals': {'more_styles': len(main), 'more_units': sum(x['units'] for x in main),
                       'more_cartons': sum(x['cartons'] for x in main), 'your_call_styles': len(call),
                       'your_call_units': sum(x['units'] for x in call), 'less_styles': len(less),
                       'less_units': sum(x['cut'] for x in less), 'covered': len(covered)}}


def inputs_json(listings, warehouse, lots, ratio_of):
    """plan()'s inputs as plain JSON (a dry run keeps them, encrypted, to check a rule change on)."""
    bases = {K.split_sku(x['sku']).base for x in listings} | {K.split_sku(K.norm_sku(r['sku'])).base for r in warehouse}
    return {'listings': listings, 'warehouse': warehouse,
            'lots': [{k: (v.isoformat() if isinstance(v, date) else v) for k, v in x.items()} for x in lots],
            'ratios': {b: ratio_of(b) for b in sorted(bases) if b.startswith(K.AMAZON_PREFIX)}}


def months_needed(today):
    """The calendar months the check reads: the year before this month, last Q4 and last year's
    version of the next 12 months (today in Dec 2026: Oct 2025 to Nov 2026)."""
    today = today if isinstance(today, date) else today.date()
    want = {add_months(ym(today), -i) for i in range(1, 13)} | set(last_q4(today))
    want |= {add_months(m, -12) for m in months_ahead(today, 12)}
    return sorted(m for m in want if m < ym(today))


# ── the email David and Mark get ─────────────────────────────────────────────
def email(result, when, meta_for=None, notes=None):
    """(subject, html) for the weekly check. For David and Mark only: nothing is ordered."""
    import html as _html
    e = _html.escape
    meta_for = meta_for or (lambda base: {})
    t = result['totals']
    subject = (f"Amazon production check: {t['more_styles']} style{'' if t['more_styles'] == 1 else 's'} need more, "
               f"{t['less_styles']} could use less ({when.month}/{when.day})")
    cell = 'padding:5px 9px;border-bottom:1px solid #e5e7eb;vertical-align:top'
    num = cell + ';text-align:right;white-space:nowrap'
    head = 'padding:6px 9px;background:#ADD8E6;text-align:left;white-space:nowrap'

    def table(cols, rows):
        h = ''.join(f'<th style="{head}">{e(c)}</th>' for c in cols)
        b = ''.join('<tr>' + ''.join(f'<td style="{num if isinstance(v, (int, float)) else cell}">'
                                     f'{e(f"{v:,}" if isinstance(v, int) else str(v))}</td>' for v in r) + '</tr>'
                    for r in rows)
        return f'<table style="border-collapse:collapse">{h and "<tr>" + h + "</tr>"}{b}</table>'

    def look(base):
        m = meta_for(base) or {}
        return ', '.join(x for x in (m.get('brand'), m.get('color')) if x)

    def more_row(x):
        note = []
        if x.get('repeat_since'):
            note.append(f"also on the {x['repeat_since']} list, not in Versa Docs yet")
        if x.get('starved'):
            note.append(f"sold out at Amazon, planned on last Q4 ({x['q4']:,} sold)")
        note += x['notes']
        months = f"{x['months_now']} to {x['months_after']}" if x['months_now'] is not None else 'no sales yet'
        return [x['base'], look(x['base']), x['packed_as'], x['units'], x['cartons'], x['sold30'], x['avg3'],
                x['at_amazon'], x['warehouse'], x['coming'], months, ', '.join(x['factories']) or 'none open',
                '; '.join(note)]
    more_rows = [more_row(x) for x in result['more'] if not x['your_call']]
    call_rows = [more_row(x) for x in result['more'] if x['your_call']]
    less_rows = [[x['base'], look(x['base']), x['sold30'], x['supply'], x['open_units'], x['cut'],
                  ('all of it: stock covers 8 months without it' if x.get('all_of_it') else 'keeps the 720 minimum')
                  + ('; ' + '; '.join(x['notes']) if x['notes'] else ''), _lot_text(x['unshipped'])]
                 for x in result['less']]
    p = 'margin:0 0 10px'
    body = [f'<p style="{p}">Your weekly Amazon production check. <b>Nothing has been ordered.</b> '
            'Production already in Versa Docs counts as coming in, so a style you placed is not asked for again.</p>',
            f'<p style="{p}"><b>More production:</b> {t["more_styles"]} styles, {t["more_units"]:,} units '
            f'({t["more_cartons"]} cartons). <b>Your call:</b> {t["your_call_styles"]} slow sellers where 20 cartons '
            f'would be over a year of stock ({t["your_call_units"]:,} units). <b>Less production:</b> '
            f'{t["less_styles"]} styles, {t["less_units"]:,} units could come off. {t["covered"]} more styles are '
            'covered for 8 months.</p>']
    body += [f'<p style="{p}">{e(n)}</p>' for n in (notes or []) if n]
    cols = ['Style', 'Brand, color', 'Packed as', 'Produce', 'Cartons', 'Sold 30 days', 'Avg month (last 3)',
            'At Amazon', 'Warehouse', 'Coming in', 'Months of stock', 'Factory', 'Note']
    if more_rows:
        body.append('<p style="margin:16px 0 6px;font-size:15px"><b>Needs more production</b> (8 months of sales, '
                    'whole 36-piece cartons, at least 20 cartons a style)</p>')
        body.append(table(cols, more_rows))
    if call_rows:
        body.append('<p style="margin:16px 0 6px;font-size:15px"><b>Your call: slow sellers</b> (they need some, '
                    'but the 20-carton minimum would be over a year of stock)</p>')
        body.append(table(cols, call_rows))
    if less_rows:
        body.append('<p style="margin:16px 0 6px;font-size:15px"><b>Could use less production</b> (over 12 months '
                    'on hand and coming; only production not shipped yet can come off)</p>')
        body.append(table(['Style', 'Brand, color', 'Sold 30 days', 'On hand and coming', 'Not shipped yet',
                           'Could come off', 'Why', 'Lots not shipped'], less_rows))
    body.append(f'<p style="margin:16px 0 0">Attached: every size, one tab per Amazon parent ASIN. '
                'This goes to you and Mark only.</p>')
    return subject, ('<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827;max-width:1100px">'
                     + ''.join(body) + '</div>')


# ── the spreadsheet David and Mark get ───────────────────────────────────────
def _lot_text(lots):
    out = []
    for x in lots:
        d = x.get('arrival') or x.get('etd')
        when = (f"lands {d:%b %d, %Y}" if x.get('arrival') else f"ships {d:%b %d, %Y}") if d else 'no date'
        out.append(f"{x.get('ref') or x.get('po') or 'lot'} {x.get('factory') or ''} {int(x.get('units') or 0):,} u, "
                   f"{when}".replace('  ', ' '))
    return '; '.join(out)


def workbook(result, when, meta_for=None):
    """xlsx bytes in David's replenishment layout: Production Summary first, then one tab per
    Amazon parent ASIN (styles that need more, one row per size), then Less Production."""
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    head_fill = PatternFill('solid', fgColor='ADD8E6')
    style_fill = PatternFill('solid', fgColor='F0F4F8')
    thin = Side(style='thin', color='BFBFBF')
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    bold = Font(bold=True)
    wrap = Alignment(wrap_text=True, vertical='top')
    meta_for = meta_for or (lambda base: {})

    def header(ws, row, names, widths=None):
        for i, n in enumerate(names, start=1):
            c = ws.cell(row=row, column=i, value=n)
            c.fill, c.font, c.border, c.alignment = head_fill, bold, border, wrap
        if widths:
            for i, wd in enumerate(widths, start=1):
                ws.column_dimensions[get_column_letter(i)].width = wd

    def put(ws, row, values, fill=None, font=None):
        for i, v in enumerate(values, start=1):
            c = ws.cell(row=row, column=i, value=v)
            c.border, c.alignment = border, wrap
            if fill:
                c.fill = fill
            if font:
                c.font = font

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'Production Summary'
    t = result['totals']
    ws['A1'] = f'Amazon production check {when:%m.%d.%y}'
    ws['A1'].font = Font(bold=True, size=14)
    ws['A2'] = (f"More production: {t['more_styles']} styles, {t['more_units']:,} units ({t['more_cartons']} cartons). "
                f"Less production: {t['less_styles']} styles, {t['less_units']:,} units could come off.")
    cols = ['Brand', 'Style', 'Color', 'Parent ASIN', 'Packed as', 'Units to produce', 'Cartons', 'Sold 30 days',
            'Avg month (last 3)', 'Same 8 months last year', 'At Amazon', 'Warehouse (free)', 'Coming in',
            'Months of stock now', 'Months after', 'Factory', 'Notes']
    header(ws, 4, cols, [14, 16, 28, 14, 26, 11, 9, 9, 10, 12, 10, 11, 10, 10, 9, 16, 40])
    r = 5
    for x in result['more']:
        m = meta_for(x['base']) or {}
        notes = list(x['notes'])
        if x.get('starved'):
            notes.insert(0, f"sold out at Amazon: planned on last Q4 ({x['q4']:,} sold)")
        if x.get('repeat_since'):
            notes.insert(0, f"also on the {x['repeat_since']} list, not in Versa Docs yet")
        if x['your_call']:
            notes.insert(0, f"YOUR CALL: 20 cartons is {x['months_after']} months of stock")
        put(ws, r, [m.get('brand') or x['brand'], x['base'], m.get('color') or '', ', '.join(x['parents']),
                    x['packed_as'], x['units'], x['cartons'], x['sold30'], x['avg3'], x['last_year_8'], x['at_amazon'],
                    x['warehouse'], x['coming'], x['months_now'], x['months_after'], ', '.join(x['factories']),
                    '; '.join(notes)])
        r += 1
    put(ws, r, ['Total (not counting your call)', '', '', '', '', t['more_units'], t['more_cartons']], font=bold)
    r += 1
    put(ws, r, ['Your call (slow sellers)', '', '', '', '', t['your_call_units'], t['your_call_units'] // CARTON],
        font=bold)
    ws.freeze_panes = 'A5'

    by_parent = {}
    for x in result['more']:
        by_parent.setdefault(x['parents'][0] if x['parents'] else 'No parent ASIN', []).append(x)
    for parent in sorted(by_parent):
        sh = wb.create_sheet(title=parent[:31])
        sh['A1'] = f'Parent ASIN {parent}'
        sh['A1'].font = Font(bold=True, size=13)
        header(sh, 3, ['Style', 'Size', 'Amazon SKU', 'Sold 30 days', 'Same 8 months last year', 'At Amazon',
                       'Warehouse (free)', 'Coming in', 'Needs for 8 months', 'Produce', 'Cartons', 'Notes'],
               [16, 7, 26, 9, 12, 10, 11, 10, 11, 10, 9, 44])
        row = 4
        for x in by_parent[parent]:
            m = meta_for(x['base']) or {}
            put(sh, row, [x['base'], '', f"{m.get('brand') or x['brand']}, {m.get('color') or ''}".strip(', '),
                          x['sold30'], x['last_year_8'], x['at_amazon'], x['warehouse'], x['coming'], x['target'],
                          x['units'], x['cartons'],
                          f"{x['packed_as']}. Factory: {', '.join(x['factories']) or 'not in Versa Docs'}. "
                          + (_lot_text(x['lots']) if x['lots'] else 'Nothing coming.')], fill=style_fill, font=bold)
            row += 1
            for rr in x['rows']:
                put(sh, row, ['', rr['size'], ', '.join(rr['skus']) or 'not listed', rr['sold30'], rr['last_year_8'],
                              rr['at_amazon'], rr['warehouse'], rr['coming'], rr['target'] if rr['listed'] else '',
                              rr.get('produce', 0), '', ''])
                row += 1
            row += 1
        sh.freeze_panes = 'A4'

    ls = wb.create_sheet(title='Less Production')
    header(ls, 1, ['Brand', 'Style', 'Color', 'Sold 30 days', 'Next 12 months of sales', 'On hand and coming',
                   'Production not shipped', 'Could come off (units)', 'Cartons', 'Why', 'Lots not shipped'],
           [14, 16, 28, 9, 12, 12, 12, 12, 9, 36, 60])
    r = 2
    for x in result['less']:
        m = meta_for(x['base']) or {}
        why = ('all of it: stock covers 8 months without it' if x.get('all_of_it') else 'keeps the 720 minimum')
        put(ls, r, [m.get('brand') or x['brand'], x['base'], m.get('color') or '', x['sold30'], x['months_12'],
                    x['supply'], x['open_units'], x['cut'], x['cut_cartons'],
                    why + ('; ' + '; '.join(x['notes']) if x['notes'] else ''), _lot_text(x['unshipped'])])
        r += 1
    ls.freeze_panes = 'A2'
    ns = wb.create_sheet(title='Coming, not on Amazon')
    header(ns, 1, ['Style', 'Why', 'Coming in', 'Lots'], [16, 40, 11, 80])
    r = 2
    for x in result['no_sales_yet']:
        put(ns, r, [x['base'], x['why'], x['coming'], _lot_text(x.get('lots') or [])])
        r += 1
    ns.freeze_panes = 'A2'
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()

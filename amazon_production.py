"""
amazon_production.py: the weekly production check for Amazon (David, Dec 1 2026: "start making
production orders based on selling on Amazon, what we are sold out on and have coming in or what we
have coming in is not enough ... making sure we always have enough in stock"; "i just need to know
what needs more or less production"; "it should also check versa docs for the new production to not
send me duplicates once this is already in").

Two lists for David and Mark (they decide, nothing is ordered here):
    MORE  styles with under 6 months of sales at Amazon + free AM warehouse stock + production
          already in Versa Docs: the next production run, in whole 36-pc cartons.
    LESS  styles with more than 12 months of sales on hand and coming, that still have production
          not shipped: how much of it could come off.
Production already in Versa Docs is supply, so a style that was placed is never asked for again.

Production cycles (David, Dec 2 2026: "3 month avg is a good referance point... but i need enough
inventory each production cycle to last 6-8 months ideally"):
    - a size sells at its average of the last 3 full months; a size nearly out at Amazon (under 12)
      takes its best of those months, or its average over the months it clearly had stock in its
      last 2 years when that is higher (amazon_planner.stock_months, never more than the middle of
      its best 3 months, the rule before: David, Dec 21 2026, a print that launched in October and
      sold out was made for 8 months of its holiday pace); a listing that started selling inside them is averaged over the months it
      sold; each month ahead takes the higher of that and the same month last year
    - a style needs a run when what is on hand and coming covers under 6 months. The next production
      cycle (production not shipped yet plus the run) is at least 6 months of sales, and the run
      brings everything to 8 months (243 days)
    - LESS keeps a cycle whole: production not shipped is cut only down to the larger of 6 months of
      sales, what 8 months needs and the 540 minimum (all of it when the stock without it covers 8)
The rest are David's rules from his Sep 9, Oct 2 and Oct 14 2026 production plans:
    - exact AM warehouse SKUs only; -V partial cartons are ignored; a base row is a prepack pool split
      by the style's prepack spec, a sized row (neck/sleeve or letter, -FBA included) is that size
    - held units (committed + other customers' allocations) come off the warehouse first, then off
      production; Amazon's own APO is Amazon's supply, never a hold
    - a listed child at zero at Amazon that sold in the last year gets 180 or more
    - a style out at Amazon that really sold last Q4 gets a floor of last Q4 x 8/3, or of 8 months at
      its average over the months it had stock when that is lower (Dec 21 2026: last Q4 is the
      holiday pace), from 540 to 1,512
    - units other customers hold (allocations, open orders) never count, and a style that needs
      production says who holds them and how many (Dec 21 2026: lots coming in read as "not
      counted" when another customer's allocation had them)
    - prepack styles: cartons = max(ceil(run / 36), 15) in the platform's prepack spec; the main
      Nautica listing (parent B0DV8CLJ9F) is made BY SIZE: each size under 6 months gets its own
      cycle in whole cartons, then one carton at a time to the size with the least cover against its
      sales mix, up to the style's run and never under 540
    - every style that needs production gets at least 540 (15 cartons), slow sellers included, in the
      totals (David, Dec 3 2026: "adjust the slow sellers to 540 total and include them. you can set
      the min to 540"); a slow seller's note says how many months the 540 covers
    - never Ben Sherman, Geoffrey Beene, Reebok or Chaps, nor the styles David keeps out (listed in the
      agent's encrypted settings, never in this public file); pants are not planned
The sheet is by brand with a swatch per style and its sizes under it ("S 14-14.5 32/33").
Pure functions: everything comes in as plain data, nothing is read or sent here.
"""
import io
import math
import re
from datetime import date

import amazon_planner as PL
import amazon_skus as K

CARTON = 36
DEFAULTS = {
    'target_days': 243,            # 8 months: what is on hand and coming plus a new run reaches this
    'reorder_months': 6,           # a style needs a run when it has less than this on hand and coming
    'cycle_months': 6,             # each production cycle lasts at least this many months of sales
    'rate_months': 3,              # the monthly rate is the average of the last 3 full months
    'zero_floor': 180,             # a listed child at zero at Amazon gets at least this much
    'min_style': 540,              # whole-style minimum: 15 cartons (David, Dec 3 2026, was 720 / 20)
    'max_floor': 1512,             # the sold-out floor's top
    'nearly_out': 12,              # under this at Amazon, a child's best month counts
    'less_months': 12,             # more than this many months on hand and coming = LESS
    'bysize_parents': ['B0DV8CLJ9F'],
    'excluded_brands': {'BE': 'Ben Sherman', 'GB': 'Geoffrey Beene', 'RB': 'Reebok', 'CH': 'Chaps'},
    'excluded_styles': [],         # David's list lives in the agent settings (production_rules)
    'excluded_prefixes': [],       # AM-prefixed programs that are not Amazon's (settings too)
    'seasonal': True,
    'stock_average': True,         # sold out: its average over the months it had stock, not its best months (Dec 21 2026)
}
# the platform's own bottoms rule (app.py _py_is_bottom): a P##X serial is dress pants for every
# brand, and these fabric codes are sportswear bottoms. SR is a regular-fit SHORT SLEEVE shirt and
# DP, PP and PT are shirt fabrics (Dec 2 2026 audit: they were wrongly skipped as pants).
_BOTTOM_FABRICS = ('BA', 'BC', 'BH', 'BR')


def settings_of(overrides=None):
    s = dict(DEFAULTS)
    s.update({k: v for k, v in dict(overrides or {}).items() if k in DEFAULTS})
    extra = s.get('excluded_brands') or {}
    if not isinstance(extra, dict):                     # a list of brand codes
        extra = {str(c).upper(): str(c).upper() for c in extra}
    s['excluded_brands'] = dict(DEFAULTS['excluded_brands'], **{str(k).upper(): v for k, v in extra.items()})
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
    b = str(base or '').upper()
    if len(b) >= 10 and b[6] == 'P' and b[7].isdigit() and b[8].isdigit() and b[9].isalpha():
        return True
    return len(b) >= 6 and b[4:6] in _BOTTOM_FABRICS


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


def _month(m):
    """'2026-10' -> 'Oct 2026'."""
    return date(int(m[:4]), int(m[5:7]), 1).strftime('%b %Y')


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
    two_years = [add_months(ym(today), -i) for i in range(1, 25)]   # the sales history read (Dec 14 2026)
    recent = year_back[:max(1, int(s['rate_months']))]   # the full months the rate averages
    scale = s['target_days'] / 240.0                     # 8 calendar months = 243 days
    reorder, cycle_m = float(s['reorder_months']), float(s['cycle_months'])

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
    wh, spill = {}, {}
    for r in warehouse:
        sku = K.norm_sku(r['sku'])
        if not sku.startswith(K.AMAZON_PREFIX):
            continue
        on, inc = max(0, int(r.get('on') or 0)), max(0, int(r.get('incoming') or 0))
        others = max(0, abs(int(r.get('allocated') or 0)) - int(r.get('amazon_apo') or 0))
        held = abs(int(r.get('committed') or 0)) + others
        if K.is_partial_carton(sku):                     # -V: its units never count, a bigger hold still does
            if held > on + inc:
                b = K.base_of(sku[:-2])
                spill[b] = spill.get(b, 0) + held - on - inc
            continue
        p = K.split_sku(sku)
        held_wh = min(held, on)
        held_os = min(max(0, held - held_wh), inc)
        if held > held_wh + held_os:                     # more held than this row has: the style's other rows
            spill[p.base] = spill.get(p.base, 0) + held - held_wh - held_os
        w = wh.setdefault(p.base, {'pool_on': 0, 'pool_inc': 0, 'size_on': {}, 'size_inc': {}, 'unknown': [],
                                   'held': 0, 'held_on': 0, 'held_inc': 0, 'holders': {}})
        w['held'] += held
        w['held_on'] += held_wh
        w['held_inc'] += held_os
        if r.get('held_by'):                             # {customer: units}, the same on every row of a style
            w['holders'] = dict(r['held_by'])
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
    for b, extra in spill.items():                       # warehouse first, then production, largest first
        w = wh.get(b)
        if not w:
            continue
        for kind in ('on', 'inc'):
            take = min(extra, w['pool_' + kind])
            w['pool_' + kind] -= take
            w['held_' + kind] += take
            extra -= take
            for sz in sorted(w['size_' + kind], key=lambda z: (-w['size_' + kind][z], K.size_rank(z))):
                take = min(extra, w['size_' + kind][sz])
                w['size_' + kind][sz] -= take
                w['held_' + kind] += take
                extra -= take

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
        short_sleeve = K.fit_code(base) in _SHORT_SLEEVE_FITS
        w = wh.get(base) or {'pool_on': 0, 'pool_inc': 0, 'size_on': {}, 'size_inc': {}, 'unknown': [], 'held': 0,
                             'held_on': 0, 'held_inc': 0, 'holders': {}}
        style_lots = sorted(lots_by.get(base, []), key=lambda x: (x.get('arrival') or x.get('etd') or date.max))
        if not mine:
            if w['pool_inc'] or any(w['size_inc'].values()):
                no_sales.append({'base': base, 'why': 'production coming but no Amazon listing yet',
                                 'coming': w['pool_inc'] + sum(w['size_inc'].values()), 'lots': style_lots})
            continue
        ratio = dict(ratio_of(base) or {})
        parents = sorted({p for c in mine.values() for p in c['parents']})
        bysize = bool(set(parents) & set(s['bysize_parents']))
        # with no prepack rule a base row still counts: split by the style's own sales mix (Dec 2 2026 audit:
        # production placed at the base style of a by-size listing was asked for again)
        weights = ratio or {sz: sum(c['months'].values()) for sz, c in mine.items()}
        weights = weights if any(weights.values()) else {sz: 1 for sz in mine}
        pool_on = split_by_ratio(w['pool_on'], weights)
        pool_inc = split_by_ratio(w['pool_inc'], weights)
        sizes = sorted(set(mine) | set(w['size_on']) | set(w['size_inc']) | set(ratio), key=K.size_rank)
        # production not shipped yet is the start of the next production cycle: a run adds to it
        unshipped = [x for x in style_lots if not x.get('etd') or x['etd'] > today]
        open_units = sum(int(x.get('units') or 0) for x in unshipped)
        open_by_size = {}
        for x in unshipped:
            p = K.split_sku(x.get('style'))
            one = _alpha(p.size, base) if p.size else None
            parts = ({one: int(x.get('units') or 0)} if one else
                     split_by_ratio(int(x.get('units') or 0), ratio) if ratio else {})
            for k, v in parts.items():
                open_by_size[k] = open_by_size.get(k, 0) + v
        # the rate: each size's average of the last full months; a listing that started selling
        # inside them is averaged over the months it has sold
        sold_in = sorted(m for c in mine.values() for m, u in c['months'].items() if u)
        window = [m for m in recent if sold_in and m >= sold_in[0]] or recent
        rows = []
        for sz in sizes:
            c = mine.get(sz)
            fba = (c['sellable'] + c['inbound']) if c else 0
            avg = sum(c['months'].get(m, 0) for m in window) / float(len(window)) if c else 0.0
            # a size nearly out at Amazon takes its best of those months: the days it had nothing to
            # sell hold its average down; and what it sold in stock over its last 2 years when that is
            # higher, so a size that sold out is made for what it sells, not for the months it had
            # nothing to sell (David, Dec 14 2026: "it should reflect on this when giving me
            # production orders to submit to my factory")
            # ... and that is its average over the months it clearly had stock, not its best months: a
            # print that launched in October and sold out is not made for 8 months of its holiday pace
            # (David, Dec 21 2026, after the same fix on the shipment side: "Update it"). Never more
            # than its best-months pace, which was the rule before: the average only brings a figure
            # down. A short sleeve takes no year-round figure (its pace without the season is 0): its
            # summer months would set its winter ones.
            best = max([c['months'].get(m, 0) for m in window] or [0]) if c else 0
            if c and c['sellable'] < s['nearly_out']:
                in_stock = PL.pace_of_series(c['months'], ym(today), short_sleeve, seasonal=False)
                if s['stock_average'] and in_stock:
                    in_stock = min(in_stock, PL.stock_months(c['months'], ym(today))[0])
                base_rate = max(avg, best, in_stock)
            else:
                base_rate = avg if c else 0.0
            ly = [c['months'].get(add_months(m, -12), 0) for m in ahead8] if c else [0] * 8
            whs = w['size_on'].get(sz, 0) + pool_on.get(sz, 0)
            prs = w['size_inc'].get(sz, 0) + pool_inc.get(sz, 0)
            rates = [max(base_rate, x) if s['seasonal'] else base_rate for x in ly]
            target = sum(rates) * scale
            size_rate = sum(rates) / 8.0
            sold_year = sum(c['months'].get(m, 0) for m in two_years) if c else 0
            floored = False
            if c and fba == 0 and (c['sold30'] or sold_year) and target < s['zero_floor']:
                # a size at zero that sold in the last 2 years gets the floor; a listing that never
                # sold does not (MRP hid those; the All Listings report shows every one)
                target, floored = s['zero_floor'], True
            supply = fba + whs + prs
            short = max(0, round(target) - supply) if c else 0
            rows.append({'size': sz, 'skus': sorted(c['skus']) if c else [], 'listed': bool(c),
                         'sold30': c['sold30'] if c else 0, 'avg3': round(avg, 1), 'base_rate': base_rate,
                         'last_year_8': sum(ly), 'at_amazon': fba, 'sellable': c['sellable'] if c else 0,
                         'warehouse': whs, 'coming': prs, 'supply': supply, 'target': round(target), 'short': short,
                         # under 6 months (or at zero under its floor) a size runs low; its run then makes
                         # its cycle, with what is not shipped yet, at least 6 months of its sales
                         'low': bool(short) and (supply < reorder * size_rate * scale or floored),
                         'cycle_full': round(cycle_m * size_rate * scale),
                         'cycle': max(0, round(cycle_m * size_rate * scale) - open_by_size.get(sz, 0)),
                         'q4': sum(c['months'].get(m, 0) for m in q4) if c else 0})
        listed = [r for r in rows if r['listed']]
        base_rate = sum(r['base_rate'] for r in listed)
        sold30 = sum(r['sold30'] for r in listed)
        supply = sum(r['supply'] for r in rows)
        at_amz = sum(r['at_amazon'] for r in rows)
        ly_months = [sum(mine[r['size']]['months'].get(add_months(m, -12), 0) for r in listed) for m in ahead8]
        style_rates = [max(base_rate, x) if s['seasonal'] else base_rate for x in ly_months]
        style_target = sum(style_rates) * scale
        q4_units = sum(r['q4'] for r in listed)
        zero = [r['size'] for r in listed if r['at_amazon'] == 0]
        starved = q4_units > 0 and (at_amz == 0 or base_rate == 0 or
                                    (base_rate * 3 < q4_units / 9.0 and len(zero) * 2 >= len(listed)))
        # what a sold-out style sells a month: its average over the months it had stock in its last 2
        # years (Dec 21 2026); before that, last Q4's pace, which was the holiday pace for 8 months
        series = {}
        for c in mine.values():
            for m, u in c['months'].items():
                series[m] = series.get(m, 0) + int(u or 0)
        stock_avg, stock_n = PL.stock_months(series, ym(today)) if s['stock_average'] else (0.0, 0)
        by_average = bool(starved and stock_n and stock_avg < q4_units / 3.0)   # only ever brings it down
        out_rate = (stock_avg if by_average else q4_units / 3.0) if starved else 0.0
        floor = min(s['max_floor'], max(s['min_style'], round36(out_rate * 8))) if starved else 0
        gap = max(0, round(max(style_target, floor) - supply))
        history = sum(c['months'].get(m, 0) for c in mine.values() for m in two_years)
        if history == 0 and sold30 == 0 and q4_units == 0:     # no sign of demand in 2 years: nothing to plan
            if sum(r['coming'] for r in rows):
                no_sales.append({'base': base, 'why': 'listed, no Amazon sales in 2 years',
                                 'coming': sum(r['coming'] for r in rows), 'lots': style_lots})
            continue
        # the monthly rate the evidence shows (the last 3 months, last year's same months, or for a
        # style sold out at Amazon last Q4's pace), for the months of stock; the 540 floor is a
        # minimum, not a rate
        ev = style_target / (8 * scale)
        rate = max(ev, out_rate)
        raw_floor = min(s['max_floor'], round36(out_rate * 8)) if starved else 0
        cycle_full = round(cycle_m * ev * scale)          # 6 months of sales: the least a cycle is
        cycle = max(0, cycle_full - open_units)           # what a run adds to production not shipped yet
        low = rate > 0 and supply < reorder * rate * scale
        q4_drives = starved and (out_rate > ev or floor > style_target)
        style = {'base': base, 'brand': base[2:4], 'fit': K.fit_code(base), 'parents': parents, 'bysize': bysize,
                 'ratio': ratio, 'rows': rows, 'sold30': sold30, 'base_rate': round(base_rate, 1), 'supply': supply,
                 'at_amazon': at_amz, 'warehouse': sum(r['warehouse'] for r in rows),
                 'coming': sum(r['coming'] for r in rows), 'last_year_8': sum(ly_months),
                 'target': round(max(style_target, floor)), 'starved': starved, 'q4_drives': q4_drives,
                 'floor': floor, 'q4': q4_units,
                 # sold out: what it averaged a month over how many months in stock (None: last Q4's pace)
                 'stock_avg': int(round(stock_avg)) if by_average else None,
                 'stock_months': stock_n if by_average else None,
                 'held_on': w.get('held_on', 0), 'held_inc': w.get('held_inc', 0), 'holders': dict(w.get('holders') or {}),
                 'lots': style_lots, 'factories': sorted({x.get('factory') for x in style_lots if x.get('factory')}),
                 'unshipped': unshipped, 'open_units': open_units,
                 'unknown_wh': w['unknown'], 'held': w['held'], 'notes': [], 'rate': round(rate, 1),
                 # the last 3 full months' average, next to the 30 days (a holiday month runs high)
                 'avg3': round(sum(r['avg3'] for r in listed)),
                 'months_now': round(supply / rate, 1) if rate else None, 'your_call': False}
        if len(window) < len(recent):
            style['notes'].append(f"selling since {_month(sold_in[0])}: averaged over {len(window)} "
                                  f"month{'' if len(window) == 1 else 's'}")
        unlisted = [sz for sz in ratio if sz not in mine]
        if unlisted:
            style['notes'].append('no Amazon listing for size ' + ', '.join(sorted(unlisted, key=K.size_rank)))
        size_runs = {r['size']: ceil36(max(r['short'], r['cycle'])) for r in rows if r['low']} if bysize else {}
        style_run = low and gap >= CARTON
        if style_run or sum(size_runs.values()) >= s['min_style'] / 2:
            run = max(gap, cycle) if style_run else 0
            produce = {}
            if bysize:
                produce = dict(size_runs)
                if starved:
                    mix = {r['size']: r['q4'] for r in listed if r['q4']}
                else:
                    mix = {r['size']: r['base_rate'] for r in listed if r['base_rate']}
                mix = mix or dict(ratio) or {r['size']: 1 for r in listed}
                sup = {r['size']: r['supply'] for r in rows}
                want = max(sum(produce.values()), ceil36(run), s['min_style'])
                total = sum(produce.values())
                while total < want and mix:
                    sz = min(mix, key=lambda k: ((sup.get(k, 0) + produce.get(k, 0)) / mix[k], K.size_rank(k)))
                    produce[sz] = produce.get(sz, 0) + CARTON
                    total += CARTON
                style['packed_as'] = 'by size'
            elif ratio and sum(ratio.values()) == CARTON:
                cartons = max(int(math.ceil(run / CARTON)), s['min_style'] // CARTON) if run else 0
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
            run_months = round(units / rate, 1) if rate else None
            # the 540 minimum can be over a year of sales for a slow seller. David, Dec 3 2026: "adjust the
            # slow sellers to 540 total and include them": in the totals, with a note saying so. Only when
            # the minimum made the run bigger than the need: a by-size style short in one size is not slow.
            need_raw = max(0, round(max(style_target, raw_floor) - supply))
            needed = max(ceil36(max(need_raw, cycle)) if style_run else 0, sum(size_runs.values()))
            style.update(produce=produce, units=units, cartons=units // CARTON, gap=gap, run=run,
                         months_after=after, run_months=run_months, your_call=False)
            held_note = holders_note(style['held_on'], style['held_inc'], style['holders'])
            if held_note:
                style['notes'].append(held_note)
            slow = units > needed and (run_months is None or run_months > s['less_months'])
            if slow:
                style['notes'].insert(0, f"slow seller: the {s['min_style']:,} minimum is "
                                      + (f"{run_months} months of sales" if run_months else 'more than a year of sales'))
            elif units > needed and open_units and after is not None and after > s['less_months']:
                style['notes'].append(f"with the {open_units:,} not shipped yet, the {s['min_style']:,} minimum makes "
                                      f"{after} months: adding to that production may suit better")
            more.append(style)
            continue
        # LESS: over 12 months on hand and coming, with production still to ship. A cycle stays whole:
        # what is not shipped is cut only down to the larger of 6 months of sales, what 8 months
        # needs and the 540 minimum; all of it could go when the stock without it covers 8 months.
        ly12 = [sum(mine[r['size']]['months'].get(add_months(m, -12), 0) for r in listed) for m in ahead12]
        pace = max(base_rate, out_rate)
        demand12 = sum(max(pace, x) if s['seasonal'] else pace for x in ly12)
        if open_units and supply > demand12:
            rest = supply - open_units
            keep_why = ''
            if bysize:
                # made by size: each size keeps what its own cycle needs, so a run that filled a
                # size hole is never called too much the week after
                keep = sum(min(open_by_size.get(r['size'], 0), max(r['target'] - (r['supply'] - open_by_size[r['size']]),
                                                                     r['cycle_full']))
                           for r in rows if open_by_size.get(r['size']) and r['supply'] - open_by_size[r['size']] < r['target'])
                cut = max(0, open_units - max(keep, s['min_style'])) // CARTON * CARTON if keep else open_units
                keep_why = 'what its sizes need' if keep >= s['min_style'] else f"the {s['min_style']:,} minimum"
            elif rest >= style['target']:
                cut = open_units
            else:
                need8 = style['target'] - rest
                keep = max(s['min_style'], need8, round(cycle_m * rate * scale))
                cut = max(0, open_units - keep) // CARTON * CARTON
                keep_why = ('6 months of sales' if keep == round(cycle_m * rate * scale) else
                            'what 8 months needs' if keep == need8 else f"the {s['min_style']:,} minimum")
            if cut >= CARTON:
                if K.fit_code(base) == 'SS':
                    style['notes'].append('short sleeve: sells mostly in spring and summer')
                style.update(cut=cut, cut_cartons=cut // CARTON, months_12=round(demand12),
                             all_of_it=cut == open_units, keeps=open_units - cut, keep_why=keep_why)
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


def holders_note(held_on, held_inc, holders):
    """'' or the note that says other customers hold part of a style's stock or production, so a
    reader sees why units the platform shows are not counted (Dec 21 2026: three lots coming in
    showed as 0 because another customer's allocation held them, and read as a miss twice).
    holders: {customer: units}, the largest first; with no names it says 'other customers'."""
    parts = []
    if held_on:
        parts.append(f'{int(held_on):,} at the warehouse')
    if held_inc:
        parts.append(f'{int(held_inc):,} coming in')
    if not parts:
        return ''
    names = [str(k).strip() for k, _v in sorted((holders or {}).items(), key=lambda kv: (-abs(int(kv[1] or 0)), str(kv[0])))
             if str(k).strip()]
    who = ', '.join(names[:4]) + (' and others' if len(names) > 4 else '') if names else 'other customers'
    return f"held for {who}, not counted: {' and '.join(parts)}"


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


def history_months(today):
    """The older months of the 2-year sales history (Dec 14 2026: a size that sold out is judged on
    what it sold in stock over its last 2 years): the 24 full months before this one that
    months_needed does not read. Read best effort: a month Amazon cannot give holds nothing back."""
    today = today if isinstance(today, date) else today.date()
    need = set(months_needed(today))
    return sorted(m for m in (add_months(ym(today), -i) for i in range(1, 25)) if m not in need)


# ── brands and sizes as David reads them ─────────────────────────────────────
BRAND_NAMES = {'NA': 'Nautica', 'US': 'U.S. Polo Assn.', 'DK': 'DKNY', 'EB': 'Eddie Bauer', 'VC': 'Vince Camuto',
               'KL': 'Karl Lagerfeld', 'VD': 'Von Dutch'}
_NECKS = {'S': '14-14.5', 'M': '15-15.5', 'L': '16-16.5', 'XL': '17-17.5', 'XXL': '18-18.5', 'XXXL': '19-19.5'}
_SHORT_SLEEVE_FITS = ('SS', 'SR', 'SB', 'ST', 'TB')    # the platform's short-sleeve fit codes
RULES_TEXT = ("Each style sells at its average of the last 3 full months (a size nearly sold out at Amazon takes "
              "its best of those months, or its average over the months it had stock in its last 2 years when that is "
              "higher, "
              "and a month ahead takes last year's same month when that was higher). "
              "A style gets a run when it has under 6 months on hand and coming. Each production cycle (production "
              "not shipped yet plus the new run) is at least 6 months of sales and brings the style to 8 months.")


def by_brand(items, meta_for=None):
    """[(brand name, [items])]: brands A to Z, each brand's items in the order given (David, Dec 2
    2026: "the production summary needs to be broken down by brand")."""
    meta_for = meta_for or (lambda base: {})
    groups, names = {}, {}
    for x in items:
        code = x['base'][2:4]
        groups.setdefault(code, []).append(x)
        if not names.get(code):
            names[code] = str((meta_for(x['base']) or {}).get('brand') or '').strip()
    return sorted(((names.get(c) or BRAND_NAMES.get(c, c), xs) for c, xs in groups.items()),
                  key=lambda g: g[0].upper())


_TAB_ORDER = ['NAUTICA', 'DKNY', 'EDDIE BAUER', 'VINCE CAMUTO', 'BEN SHERMAN', 'GEOFFREY BEENE', 'U.S. POLO ASSN.',
              'CHAPS', 'REEBOK']


def sheet_tabs(items, meta_for=None):
    """[(tab title, [items])] for the production sheet: one tab per brand, Nautica first in David's brand
    order (the rest A to Z), and the styles of a listing made by size (item 'bysize') on their own tab
    right after their brand, named by the listing's parent ASIN."""
    out, used = [], set()

    def title(text):
        t = re.sub(r'[\[\]:*?/\\]', ' ', str(text)).strip()[:31] or 'Brand'
        base, n = t, 2
        while t.lower() in used:
            t = base[:31 - len(f' {n}')] + f' {n}'
            n += 1
        used.add(t.lower())
        return t
    groups = by_brand(items, meta_for)
    rank = {b: i for i, b in enumerate(_TAB_ORDER)}
    groups.sort(key=lambda g: (rank.get(g[0].upper(), len(rank)), g[0].upper()))
    for brand, xs in groups:
        plain = [x for x in xs if not x.get('bysize')]
        sized = [x for x in xs if x.get('bysize')]
        if plain:
            out.append((title(brand), plain))
        if sized:
            parents = sorted({p for x in sized for p in x.get('parents') or []})
            out.append((title(f"{brand} by size {' '.join(parents[:2])}".strip()), sized))
    return out


CATEGORY_ORDER = ('Long sleeve', 'Short sleeve', 'Dress pants')


def category_of(base):
    """The section a style sits in on its tab (David, Dec 3 2026: "seperate on the same tab, when there are
    different sleeve lengths or if something is a different catagory in general (short sleeve, long sleeve,
    dress pants, etc...)"): dress pants by the platform's pants rule, short sleeve by the fit code."""
    if is_pants(base):
        return 'Dress pants'
    if K.fit_code(base) in _SHORT_SLEEVE_FITS:
        return 'Short sleeve'
    return 'Long sleeve'


def manual_adds(adds, warehouse=(), lots=(), today=None):
    """Production David asks for by hand that the plan cannot work out itself, shown on the sheet like a
    planned style (David, Dec 3 2026, the USPA dress pants: a new listing whose last lot went to another
    customer, "put those in production again, make sure they match the size scale of the original
    production order"). Each add, in the agent's encrypted settings ('production_adds'): {'style', 'run':
    {size: pieces in one carton, in carton order}, 'cartons', 'note'?, 'factory'?, 'parent'?}. Whole cartons
    of that run. An add drops off once Versa Docs has new production for the style of at least its units:
    a lot not shipped yet (no ETD, or an ETD after today). A lot already on the water was in view when the
    add was made (David, Dec 4 2026: make up what other customers take out of a lot in transit).
    Free stock and coming in are the style's own (other customers' holds taken off)."""
    free, coming, placed = {}, {}, {}
    for r in warehouse or []:
        b = K.base_of(K.norm_sku(r.get('sku')))
        on, inc = max(0, int(r.get('on') or 0)), max(0, int(r.get('incoming') or 0))
        held = abs(int(r.get('committed') or 0)) + max(0, abs(int(r.get('allocated') or 0)) - int(r.get('amazon_apo') or 0))
        free[b] = free.get(b, 0) + max(0, on - held)
        coming[b] = coming.get(b, 0) + max(0, inc - max(0, held - on))
    for lot in lots or []:
        etd = lot.get('etd')
        if today and hasattr(etd, 'year') and date(etd.year, etd.month, etd.day) <= today:
            continue                                     # shipped already: it was there when the add was made
        b = K.base_of(lot.get('style'))
        placed[b] = placed.get(b, 0) + max(0, int(lot.get('units') or 0))
    out = []
    for a in adds or []:
        if not isinstance(a, dict):
            continue
        style = K.base_of(K.norm_sku(a.get('style')))
        try:
            run = {str(k).strip(): int(v) for k, v in dict(a.get('run') or {}).items() if int(v or 0) > 0}
            cartons = int(a.get('cartons') or 0)
        except (TypeError, ValueError):
            continue
        if not style or not run or cartons <= 0:
            continue
        units = sum(run.values()) * cartons
        if placed.get(style, 0) >= units:
            continue                                     # Versa Docs has it now
        rows = [{'size': sz, 'skus': [f"{style}-{re.sub(r'[^0-9A-Z]', '', sz.upper())}"], 'produce': q * cartons,
                 'listed': False, 'sellable': 0, 'base_rate': 0, 'avg3': 0, 'sold30': 0, 'at_amazon': 0,
                 'warehouse': 0, 'coming': 0} for sz, q in run.items()]
        out.append({'base': style, 'brand': style[2:4], 'parents': [str(a.get('parent') or 'new listing')],
                    'bysize': False, 'your_call': False, 'added': True,
                    'packed_as': f'full size runs ({len(run)} sizes, {sum(run.values())} a carton)', 'rows': rows,
                    'units': units, 'cartons': cartons, 'sold30': 0, 'avg3': 0, 'at_amazon': 0,
                    'warehouse': free.get(style, 0), 'coming': coming.get(style, 0), 'months_now': None,
                    'months_after': None, 'factories': [str(a['factory'])] if a.get('factory') else [],
                    'notes': [str(a['note'])] if a.get('note') else []})
    return out


def size_label(size, base, rule_label=None):
    """The Amazon letter size with its dress-shirt neck and sleeve: 'S 14-14.5 32/33' (David, Dec 2
    2026). From the style's prepack rule when it names them ('14-14.5 / 32-33', '14-14.5 (S)'), else
    the standard scale (his Oct 28 size scales): talls and every XXL are 34/35, a slim XL is 34/35,
    a regular XL 32/33, and short sleeve is neck only."""
    sz = str(size or '').strip().upper()
    t = str(rule_label or '').strip().upper()
    m = re.match(r'^(\d{2}(?:\.5)?-\d{2}(?:\.5)?)\s*/\s*(\d{2})-(\d{2})$', t)
    if m:
        return f'{sz} {m.group(1)} {m.group(2)}/{m.group(3)}'
    m = re.match(r'^(\d{2}(?:\.5)?-\d{2}(?:\.5)?)\s*\(', t) or re.search(r'\((\d{2}(?:\.5)?-\d{2}(?:\.5)?)\)', t)
    if m:
        return f'{sz} {m.group(1)}'
    if sz in _NECKS:
        letter, tall = sz, False
    elif sz.endswith('T') and sz[:-1] in _NECKS:
        letter, tall = sz[:-1], True
    else:
        return sz
    fit = K.fit_code(base)
    if fit in _SHORT_SLEEVE_FITS:
        return f'{sz} {_NECKS[letter]}'
    long_sleeve = tall or letter in ('XXL', 'XXXL') or (fit == 'SL' and letter == 'XL')
    return f"{sz} {_NECKS[letter]} {'34/35' if long_sleeve else '32/33'}"


def _keep_text(x):
    if x.get('all_of_it'):
        return 'all of it: the stock without it covers 8 months'
    return f"keeps {x.get('keeps', 0):,} ({x.get('keep_why') or 'the minimum'})"


# ── the email David and Mark get ─────────────────────────────────────────────
def email(result, when, meta_for=None, notes=None, replaces=None):
    """(subject, html) for the weekly check: a short summary, one line per tab of the attached sheet (David,
    Dec 3 2026: "i just need a sheet, one tab per brand, and seperate tabs for the nautica listing thats done
    by size"). For David with the watchers copied: nothing is ordered. replaces: when the check was sent
    again the same week, the earlier one's day and time; the subject and first line say it replaces it."""
    import html as _html
    e = _html.escape
    tabs = sheet_tabs(result['more'], meta_for)
    main = [x for x in result['more'] if not x['your_call']]
    n = len(main)
    subject = (f"Amazon production check: {n} style{'' if n == 1 else 's'} need{'s' if n == 1 else ''} production "
               f"({when.month}/{when.day})")
    if replaces:
        subject = 'Updated: ' + subject
    cell = 'padding:5px 9px;border-bottom:1px solid #e5e7eb;vertical-align:top'
    num = cell + ';text-align:right;white-space:nowrap'
    head = 'padding:6px 9px;background:#ADD8E6;text-align:left;white-space:nowrap'
    headr = head + ';text-align:right'
    p = 'margin:0 0 10px'
    rows = ''
    for title, xs in tabs:
        m = [x for x in xs if not x['your_call']]
        rows += (f'<tr><td style="{cell}">{e(title)}</td><td style="{num}">{len(m)}</td>'
                 f'<td style="{num}">{sum(x["units"] for x in m):,}</td><td style="{num}">{sum(x["cartons"] for x in m)}</td></tr>')
    rows += (f'<tr><td style="{cell}"><b>Total</b></td><td style="{num}"><b>{len(main)}</b></td>'
             f'<td style="{num}"><b>{sum(x["units"] for x in main):,}</b></td>'
             f'<td style="{num}"><b>{sum(x["cartons"] for x in main)}</b></td></tr>')
    table = (f'<table style="border-collapse:collapse"><tr><th style="{head}">Tab</th><th style="{headr}">Styles</th>'
             f'<th style="{headr}">Units</th><th style="{headr}">Cartons</th></tr>{rows}</table>')
    body = [f'<p style="{p}"><b>This replaces the check sent {e(replaces)}.</b> Use this one.</p>'] if replaces else []
    body += [f'<p style="{p}">Your weekly Amazon production check. <b>Nothing has been ordered.</b> Orders and '
             'allocations for other customers count as gone, and production already in Versa Docs counts as coming '
             'in, so a style you placed is not asked for again.</p>']
    body.append(table if tabs else f'<p style="{p}">No style needs production this week.</p>')
    body.append(f'<p style="margin:10px 0">{e(RULES_TEXT)}</p>')
    body += [f'<p style="{p}">{e(x)}</p>' for x in (notes or []) if x]
    body.append('<p style="margin:16px 0 0">Attached: the production sheet, one tab per brand and the Nautica listing '
                'made by size on its own tab, with a swatch for every style and its sizes under it. Every style gets '
                'at least 540 (15 cartons); a slow seller is in at that minimum and its note says how many months it '
                'covers. This goes only to you and the people copied on it.</p>')
    return subject, ('<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827;max-width:900px">'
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


SWATCH_PX = 96          # a swatch fits in this square, inside column A
_SWATCH_COL_PX = 110    # column A (width 15) in pixels


def workbook(result, when, meta_for=None, photos=None, labels_for=None):
    """xlsx bytes in David's format, always (Dec 3 2026: "i just need a sheet, one tab per brand, and seperate
    tabs for the nautica listing thats done by size... the agent should always follow that format please"):
    one tab per brand with the styles to produce, and a listing made by size (settings bysize_parents, the
    main Nautica listing) on its own tab after its brand. Nothing else: no summary, no less-production and
    no coming-in tabs. Every style row has its swatch beside it and its sizes on the rows under it ("S 14-14.5
    32/33"); the parent ASIN is a column. Slow sellers are in at the 540 minimum, their note saying how many
    months it covers. photos: {base: image bytes}; labels_for: base -> {letter size: the prepack rule's size
    label}."""
    import openpyxl
    from openpyxl.drawing.image import Image as XLImage
    from openpyxl.drawing.spreadsheet_drawing import AnchorMarker, OneCellAnchor
    from openpyxl.drawing.xdr import XDRPositiveSize2D
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter
    from openpyxl.utils.units import pixels_to_EMU

    head_fill = PatternFill('solid', fgColor='ADD8E6')
    section_fill = PatternFill('solid', fgColor='1F3864')
    brand_fill = PatternFill('solid', fgColor='D9E1F2')
    style_fill = PatternFill('solid', fgColor='F0F4F8')
    total_fill = PatternFill('solid', fgColor='FFF2CC')
    thin = Side(style='thin', color='BFBFBF')
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    bold = Font(bold=True)
    white = Font(bold=True, color='FFFFFF', size=12)
    wrap = Alignment(wrap_text=True, vertical='top')
    middle = Alignment(horizontal='center', vertical='center', wrap_text=True)
    meta_for = meta_for or (lambda base: {})
    photos = photos or {}
    block_pt = (SWATCH_PX + 12) * 0.75           # the rows beside a swatch, in points, at least

    def header(ws, row, names, widths):
        for i, n in enumerate(names, start=1):
            c = ws.cell(row=row, column=i, value=n)
            c.fill, c.font, c.border, c.alignment = head_fill, bold, border, wrap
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

    def band(ws, row, text, ncols, fill, font):
        put(ws, row, [text] + [None] * (ncols - 1), fill=fill, font=font)
        ws.merge_cells(start_row=row, start_column=1, end_row=row, end_column=ncols)
        ws.cell(row=row, column=1).alignment = Alignment(vertical='center')
        ws.row_dimensions[row].height = 20

    def swatch(ws, row, base, nrows):
        """The style's photo in column A beside its rows, inside them, so it sorts and filters with them."""
        if nrows > 1:
            ws.merge_cells(start_row=row, start_column=1, end_row=row + nrows - 1, end_column=1)
        ws.cell(row=row, column=1).alignment = middle
        have = sum(ws.row_dimensions[i].height or 15 for i in range(row, row + nrows))
        if have < block_pt:
            # a short block (a short-sleeve style has 4 sizes) gets the room the swatch needs; its
            # style row keeps two lines so 'Packed as' is never cut
            top = 30 if nrows > 1 else block_pt
            each = math.ceil(max(0, block_pt - top) / (nrows - 1)) if nrows > 1 else 0
            ws.row_dimensions[row].height = max(ws.row_dimensions[row].height or 15, top)
            for i in range(row + 1, row + nrows):
                ws.row_dimensions[i].height = max(ws.row_dimensions[i].height or 15, each)
        img = None
        if photos.get(base):
            try:
                img = XLImage(io.BytesIO(photos[base]))
            except Exception:
                img = None
        if img is None:
            ws.cell(row=row, column=1, value='no photo')
            return
        k = min(SWATCH_PX / float(img.width or 1), SWATCH_PX / float(img.height or 1))
        img.width, img.height = max(1, int(img.width * k)), max(1, int(img.height * k))
        img.anchor = OneCellAnchor(
            _from=AnchorMarker(col=0, colOff=pixels_to_EMU(max(0, (_SWATCH_COL_PX - img.width) // 2)),
                               row=row - 1, rowOff=pixels_to_EMU(5)),
            ext=XDRPositiveSize2D(pixels_to_EMU(img.width), pixels_to_EMU(img.height)))
        ws.add_image(img)

    def printable(ws, title_rows):
        """Landscape, one page wide, the header repeated on every page."""
        ws.page_setup.orientation = 'landscape'
        ws.page_setup.fitToWidth, ws.page_setup.fitToHeight = 1, 0
        ws.sheet_properties.pageSetUpPr.fitToPage = True
        ws.print_title_rows = title_rows

    def notes_of(x):
        out = list(x['notes'])
        if x.get('q4_drives') and x.get('stock_avg'):
            n = int(x.get('stock_months') or 0)
            out.insert(0, f"sold out at Amazon: planned on the {x['stock_avg']:,} a month it averaged over its {n} "
                          f"month{'' if n == 1 else 's'} in stock")
        elif x.get('q4_drives'):
            out.insert(0, f"sold out at Amazon: planned on last Q4 ({x['q4']:,} sold)")
        if x.get('repeat_since'):
            out.insert(0, f"also on the {x['repeat_since']} list, not in Versa Docs yet")
        return '; '.join(out)

    wb = openpyxl.Workbook()
    wb.remove(wb.active)
    cols = ['Swatch', 'Style', 'Color', 'Parent ASIN', 'Packed as', 'Size', 'Amazon SKU', 'Produce', 'Cartons',
            'Sold 30 days', 'Avg month (last 3)', 'At Amazon', 'Warehouse (free)', 'Coming in',
            'Months of stock now', 'Months after', 'Factory', 'Notes']
    nc = len(cols)
    widths = [15, 15, 24, 13, 22, 18, 24, 9, 8, 8, 9, 9, 11, 9, 9, 8, 13, 44]

    def fill_tab(title, items):
        ws = wb.create_sheet(title=title)
        main = [x for x in items if not x['your_call']]
        call = [x for x in items if x['your_call']]
        ws['A1'] = f'{title}: Amazon production {when:%m.%d.%y}'
        ws['A1'].font = Font(bold=True, size=14)
        line = (f"{len(main)} style{'' if len(main) == 1 else 's'} to produce: {sum(x['units'] for x in main):,} units "
                f"({sum(x['cartons'] for x in main)} cartons).")
        if call:
            line += (f" Your call: {len(call)} slow seller{'' if len(call) == 1 else 's'}, "
                     f"{sum(x['units'] for x in call):,} units, at the bottom (not in the total).")
        ws['A2'] = line
        ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=nc)
        header(ws, 4, cols, widths)
        r = 5

        def style_block(x):
            nonlocal r
            m = meta_for(x['base']) or {}
            labels = dict((labels_for(x['base']) if labels_for else None) or {})
            top = r
            put(ws, r, [None, x['base'], m.get('color') or '', ', '.join(x['parents']), x['packed_as'], 'All sizes', '',
                        x['units'], x['cartons'], x['sold30'], x['avg3'], x['at_amazon'], x['warehouse'], x['coming'],
                        x['months_now'], x['months_after'], ', '.join(x['factories']) or 'none open', notes_of(x)],
                fill=style_fill, font=bold)
            r += 1
            for rr in x['rows']:
                note = ''
                if rr['listed'] and rr['sellable'] < DEFAULTS['nearly_out'] and rr['base_rate'] - rr['avg3'] >= 5:
                    note = f"nearly out at Amazon, best month {round(rr['base_rate']):,}"
                fba = [k for k in rr['skus'] if k.upper().endswith('-FBA')]
                put(ws, r, [None, '', '', '', '', size_label(rr['size'], x['base'], labels.get(rr['size'])),
                            (fba or rr['skus'] or ['not listed on Amazon'])[0], rr.get('produce', 0), None,
                            rr['sold30'], int(round(rr['avg3'])), rr['at_amazon'], rr['warehouse'], rr['coming'],
                            None, None, None, note])
                r += 1
            swatch(ws, top, x['base'], r - top)

        for cat in CATEGORY_ORDER:                     # long sleeve, short sleeve, dress pants apart
            xs = [x for x in main if category_of(x['base']) == cat]
            if not xs:
                continue
            band(ws, r, cat.upper(), nc, brand_fill, bold)
            r += 1
            for x in xs:
                style_block(x)
        put(ws, r, [None, f'{title} total', f"{len(main)} style{'' if len(main) == 1 else 's'}", None, None, None, None,
                    sum(x['units'] for x in main), sum(x['cartons'] for x in main)], fill=total_fill, font=bold)
        r += 2
        if call:
            band(ws, r, 'YOUR CALL: SLOW SELLERS (not in the total above)', nc, section_fill, white)
            r += 1
            for x in call:
                style_block(x)
            put(ws, r, [None, 'Your call total', f"{len(call)} style{'' if len(call) == 1 else 's'}", None, None, None,
                        None, sum(x['units'] for x in call), sum(x['cartons'] for x in call)], fill=total_fill, font=bold)
        ws.freeze_panes = 'A5'
        printable(ws, '4:4')

    tabs = sheet_tabs(result['more'], meta_for)
    for title, items in tabs:
        fill_tab(title, items)
    if not tabs:
        ws = wb.create_sheet(title='Nothing to produce')
        ws['A1'] = f'Amazon production {when:%m.%d.%y}: no style needs production this week.'
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()

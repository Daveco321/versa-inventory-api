"""
amazon_planner.py: decides what the Amazon agent proposes to send from Transcal to Amazon
FBA, in whole 36-piece cartons. It only proposes: David confirms every shipment by email
before anything is created at Amazon or sent to Transcal (David, Nov 23 2026).

Pure: every input is passed in, so the same code runs on live SP-API data, an MRP export
or a test fixture.

    plan_shipment(listings, stock, prepack_for, settings=None) -> dict
        listings     [Listing(sku, asin, parent, available, inbound, sold30, active=True, processing=0)]
                     one per Amazon seller SKU (FBA and FBM twins included); at Amazon =
                     available + inbound + processing (units Amazon is still processing or
                     moving between its warehouses, Dec 7 2026)
        stock        [StockRow(sku, transcal, hold)] AM warehouse rows; transcal = units
                     available at Transcal, hold = units promised to anyone but Amazon
                     (open orders in A2000 plus other customers' APO allocations)
        prepack_for  callable(base) -> {letter size: units in one 36-pc carton} or None
                     (the platform's prepack rules; see ratio_from_rule)
    ratio_from_rule(rule, fit) -> ({size: units per 36}, '') or (None, reason)

How a style is judged (David's team model, the Sep 2026 Q4 replens):
    velocity     units sold in the last 30 days across the style's Amazon SKUs, FBM twins included
    tier         HOT >= 300 sold -> target 1,512 at Amazon; STRONG 100+ -> 1,008;
                 MODERATE 30+ -> 720; SLOW 10+ -> 504; under 10 -> nothing is sent
    launch       a new listing has no sales to plan from, so a style David gives a launch quantity
                 (settings 'launch': {style: cartons}) is kept at that many cartons at Amazon until
                 it sells 10 in 30 days, as prepacks, with no 8-month cap (David, Dec 4 2026: the
                 first DKNY short sleeve shipment, "5 cartons each")
    at Amazon    available + inbound (reserved is ignored)
    skipped      240+ days of cover at Amazon, or less than one carton short of the target
    size targets the target split 70% by each size's own sales, 30% by the prepack ratio
    cartons      prepack cartons first, enough for the neediest size (sending extra of the
                 other sizes is fine), then single-size cartons for sizes still short,
                 neediest size first. Never more than Transcal has free. Every carton is
                 36 pieces, and a prepack always carries the platform's prepack ratio.
    cap          a style never gets more cartons than it takes to reach its target
                 (ceil(gap / 36)). Without it, a fast size that has only 4 pieces in each
                 prepack pulled in years of stock of every other size (David, Nov 30 2026).
    5 cartons    every carton type (a style's prepack, or one size of a style) goes as at least
                 5 identical cartons, so Amazon splits the shipment over about 5 warehouses with
                 NO placement fee (David, Dec 1 2026: "the agent MUST make sure that we use UPS
                 only, and that there are $0 in placement fees"; Amazon's rule for its free
                 "Amazon-optimized" split; every 5-warehouse shipment Jul-Sep 2026 had it). A type
                 that needs fewer is raised to 5 when Transcal has 5 free, the style's cap has
                 room, and (one size) 5 cartons are not more than a year of that size's sales.
    leftovers    when Transcal has fewer than 5 cartons of a type, what Amazon needs of it goes
                 in a SECOND shipment that pays the placement fee (David, Dec 1 2026: "it CAN
                 ignore the 5 carton rule if we dont have enough in the warehouse ... make those
                 into 1 shipment with placement fees. this way we can seperate which ones will
                 have a placement and which dont"). plan['cartons'] = the $0 shipment,
                 plan['leftovers'] = the shipment with a fee, plan['totals'] = both.
                 Anything else short of 5 (a slow size, a style nearly at its target) waits for
                 a later shipment, and plan['held'] says why.
    8 months     after a shipment, a style never holds more than max_cover_days (240) of its sales
                 at Amazon, and single-size cartons never take one size past 240 days of that size's
                 sales (David, Dec 1 2026: the tier target alone pushed slow USPA PC styles to 11 to 18
                 months). A prepack carries every size in its ratio, so a slow size inside prepacks
                 can pass 8 months when its style needs them (Dec 2 2026 audit: said plainly here).
    ran out      Amazon marks an FBA listing Inactive once it hits zero, so a size with no Active
                 listing is restocked through an Inactive one that has nothing at Amazon (the style's
                 usual SKU form first); plan['restocks'] names them. Such a size sold nothing because
                 it was out, so its share of the target comes from the prepack ratio, not its zero.
                 An Inactive listing that still holds units at Amazon never gets more.
    size holes   a style that is full as a whole (240+ days, at its target, or at 8 months) still
                 gets single-size cartons for a size with under a month at Amazon, up to the months
                 the rest of the style holds and never past 8 months of that size's sales; no
                 prepacks. A size nearly out at Amazon (under 12) is judged on its best month of
                 the last 3 (best_month, the agent's monthly sales), since its 30 days are held down
                 (David, Dec 2 2026: the main listing's S sat at 0 at Amazon with single-size S
                 cartons free at Transcal while the style had about 9 months)
    held units   units committed to open orders or allocated to other customers never ship; a hold
                 bigger than its own row's stock comes off the style's other rows (Dec 1 2026).
    never sent   -V partial cartons, store accounts' stock (non-AM), AMNASU201WH1/WH2/WH3,
                 sizes no Amazon listing can take, and the brands in excluded_brands: Ben Sherman
                 (AMBE...) and Chaps (AMCH...) never go to Amazon (David, Dec 1 2026)
"""
import math
import re
from collections import Counter, namedtuple

import amazon_skus as K
from amazon_pick_ticket import Carton

Listing = namedtuple('Listing', 'sku asin parent available inbound sold30 active processing')
Listing.__new__.__defaults__ = (True, 0)
StockRow = namedtuple('StockRow', 'sku transcal hold')

DEFAULTS = {
    'tiers': ((300, 1512, 'HOT'), (100, 1008, 'STRONG'), (30, 720, 'MODERATE'), (10, 504, 'SLOW')),
    'cover_skip_days': 240,
    'velocity_weight': 0.7,
    'excluded_bases': ('AMNASU201WH1', 'AMNASU201WH2', 'AMNASU201WH3'),
    'cap_at_target': True,
    'min_identical_cartons': 5,     # Amazon's free split needs 5+ identical cartons of each carton type
    'max_cover_days': 240,          # never more than this many days of a style's or a size's sales at Amazon after a shipment (David, Dec 1 2026)
    'leftover_shipment': True,      # types Transcal has fewer than 5 of go in a second shipment that pays the fee
    'size_hole_days': 30,           # a size under this many days at Amazon is filled even when its style is full (Dec 2 2026)
    'nearly_out': 12,               # under this at Amazon a size's best month of the last 3 is its pace (with best_month)
    'launch': {},                   # {style: cartons} for a new listing that has not sold 10 in 30 days yet (Dec 4 2026)
    # brands the agent never ships, by the brand code in the style # (AM + code): David, Dec 1
    # 2026: "i dont want this agent to ever do ben sherman as a brand, or chaps"
    'excluded_brands': {'BE': 'Ben Sherman', 'CH': 'Chaps'},
}


def excluded_brand(base, settings=None):
    """The brand name when this style's brand is one the agent never ships (or a listing never
    made), else ''. The brand code sits after the 2-letter customer prefix: AM BE YD161RFP."""
    cfg = dict(DEFAULTS)
    cfg.update(settings or {})
    brands = cfg.get('excluded_brands') or {}
    if not isinstance(brands, dict):
        brands = {str(b).upper(): str(b).upper() for b in brands}
    code = K.norm_sku(base)[2:4]
    return brands.get(code, '') if code else ''


def _ceil(x):
    """Whole cartons for x, without float dust: 443.99999/4 must not become 112 cartons."""
    return int(math.ceil(round(x, 6)))


def min_cartons(settings=None):
    """The fewest identical cartons a carton type may ship as (planner settings, default 5)."""
    cfg = dict(DEFAULTS)
    cfg.update(settings or {})
    try:
        return max(1, int(cfg.get('min_identical_cartons') or 1))
    except (TypeError, ValueError):
        return 1


def carton_types(cartons):
    """Identical cartons (same Amazon SKUs and quantities) grouped, first seen first:
    [(contents dict, number of cartons, first warehouse SKU)]."""
    out, where = [], {}
    for c in cartons:
        key = tuple(sorted(c.contents.items()))
        if key in where:
            out[where[key]][1] += 1
        else:
            where[key] = len(out)
            out.append([dict(c.contents), 1, c.warehouse_sku])
    return [tuple(x) for x in out]


def fit_cartons(counts, n, minimum):
    """How many cartons of each carton type to keep when a style is cut to n cartons. Every kept
    type keeps at least `minimum` (Amazon's free split); types are given most needed first.
    counts: [cartons per type]. Returns a list of the same length."""
    out = [0] * len(counts)
    usable = [i for i, c in enumerate(counts) if c >= minimum]
    chosen = usable[:max(0, min(len(usable), n // minimum))]
    left = n - minimum * len(chosen)
    for i in chosen:
        out[i] = minimum
    for i in chosen:
        more = min(counts[i] - minimum, left)
        out[i] += more
        left -= more
    return out


_WORD_SIZE = {'SMALL': 'S', 'MEDIUM': 'M', 'LARGE': 'L', 'X-LARGE': 'XL', 'XLARGE': 'XL',
              'XX-LARGE': 'XXL', 'XXLARGE': 'XXL', 'XXX-LARGE': 'XXXL'}
_LETTERS = set(K.SIZE_TOKENS)


def rule_size(label, fit=''):
    """A prepack rule's size label as an Amazon letter size, or None.
    '15-15.5 / 34-35' (by fit), '15-15.5 (M)', 'S (14-14.5)', 'Medium', 'XL'."""
    t = str(label or '').strip().upper()
    m = re.match(r'^(\d{2})-(\d{2})(?:\.5)?\s*/\s*(\d{2})-(\d{2})$', t)
    if m:
        return K.neck_to_alpha(f'{m.group(1)}{m.group(2)}.5{m.group(3)}{m.group(4)}', fit)
    m = re.search(r'\(([A-Z0-9]{1,4})\)', t)
    if m and m.group(1) in _LETTERS:
        return m.group(1)
    m = re.match(r'^([A-Z0-9]{1,4})\s*\(', t)
    if m and m.group(1) in _LETTERS:
        return m.group(1)
    if t in _WORD_SIZE:
        return _WORD_SIZE[t]
    if t in _LETTERS:
        return t
    return None


def ratio_from_rule(rule, fit=''):
    """({size: units in one 36-pc carton}, '') from a prepack rule or an Override Tool size
    pack, or (None, reason). Rules written per inner (9 = 1/3/3/2) are scaled to 36."""
    if not rule or not rule.get('sizes'):
        return None, 'no prepack rule'
    pairs = []
    for entry in rule.get('sizes') or []:
        try:
            label, qty = entry[0], int(entry[1])
        except (TypeError, ValueError, IndexError):
            return None, 'prepack rule has an unreadable size line'
        size = rule_size(label, fit)
        if size is None:
            return None, f'prepack size "{label}" has no Amazon letter size'
        if qty > 0:
            pairs.append((size, qty))
    per = sum(q for _s, q in pairs)
    try:
        master = int(rule.get('master_qty') or K.CARTON_UNITS)
    except (TypeError, ValueError):
        master = K.CARTON_UNITS
    if per <= 0:
        return None, 'prepack rule has no sizes'
    if master != K.CARTON_UNITS or master % per:
        return None, f'prepack rule is not a {K.CARTON_UNITS}-piece carton'
    ratio = {}
    for size, q in pairs:
        ratio[size] = ratio.get(size, 0) + q * (master // per)
    return ratio, ''


def _span(days):
    days = int(days)
    return f'{days // 30} months' if days % 30 == 0 else f'{days} days'


def _style(sku):
    """The style a warehouse row belongs to: AMZZSU901SLS for its -1616.53233, -L-FBA and -V rows."""
    s = K.norm_sku(sku)
    if s.endswith('-V'):
        s = s[:-2]
    return K.base_of(s)


def _round_up(minimum, free, room, cover_cap, room_why, cover_why):
    """(cartons, why) for a carton type that wants fewer than `minimum` cartons. It goes as
    `minimum` when Transcal has that many free, the style's cap has room for them and (one
    size) that many stay inside the cover limit; otherwise (0, the reason)."""
    if free < minimum:
        return 0, f'only {free} free at Transcal'
    if room is not None and room < minimum:
        return 0, room_why
    if cover_cap is not None and cover_cap < minimum:
        return 0, cover_why
    return minimum, ''


def _pick_listing(listings, prefer_marker='FBA'):
    """(listing, restock) for one size, or None. An Active listing when there is one (never the
    FBM twin; the best seller first, then the -FBA program SKU). Amazon marks an FBA listing
    Inactive once it runs out, so with no Active one an Inactive listing with nothing at Amazon
    is restocked (restock True; the style's usual SKU form first). An Inactive listing that still
    holds units at Amazon is inactive for another reason and never gets more (David, Dec 1 2026)."""
    fba = [x for x in listings if K.split_sku(x.sku).marker != 'FBM']
    live = [x for x in fba if x.active]
    if live:
        return sorted(live, key=lambda x: (-int(x.sold30 or 0), K.split_sku(x.sku).marker != 'FBA', x.sku))[0], False
    out = [x for x in fba if not _at_amazon(x)]
    if out:
        return sorted(out, key=lambda x: (-int(x.sold30 or 0), K.split_sku(x.sku).marker != prefer_marker,
                                          K.split_sku(x.sku).marker != 'FBA', x.sku))[0], True
    return None


def _at_amazon(x):
    """One listing's units at Amazon: sellable, inbound, and what Amazon is still processing or
    moving between its warehouses (Dec 7 2026: units in FC processing were read as none)."""
    return int(x.available or 0) + int(x.inbound or 0) + int(getattr(x, 'processing', 0) or 0)


def _days(units, sold30):
    return None if not sold30 else round(units / (sold30 / 30.0))


def _tier(velocity, tiers):
    for floor, target, name in tiers:
        if velocity >= floor:
            return target, name
    return None, None


def plan_shipment(listings, stock, prepack_for, settings=None, best_month=None):
    """best_month: {seller SKU: units in its best month of the last 3 full months} (optional): a size
    nearly out at Amazon is judged on what it sold while in stock, not on its held-down 30 days."""
    cfg = dict(DEFAULTS)
    cfg.update(settings or {})
    excluded = {K.norm_sku(b) for b in cfg['excluded_bases']}
    w = float(cfg['velocity_weight'])
    minimum = min_cartons(settings)
    max_cover = int(cfg['max_cover_days']) if cfg.get('max_cover_days') else None
    use_leftovers = bool(cfg.get('leftover_shipment', True)) and minimum > 1

    # Amazon side, by style and letter size
    by_base = {}
    for x in listings:
        parts = K.split_sku(x.sku)
        if not parts.base.startswith(K.AMAZON_PREFIX):
            continue
        size = K.alpha_size(parts.size, K.fit_code(parts.base)) if parts.size else ''
        if size is None:
            continue
        by_base.setdefault(parts.base, {}).setdefault(size, []).append(x)

    # Transcal side: free units per prepack pool and per single-size row. Units held for anyone
    # but Amazon (open orders, other customers' allocations) never ship, and a hold bigger than
    # its own row's stock (a style-level allocation while the stock sits in the size rows) comes
    # off the style's other rows too (David, Dec 1 2026: "make sure it knows not to take units
    # that are allocated or committed against").
    pool, singles, unreadable, spill = {}, {}, [], {}
    for r in stock:
        sku = K.norm_sku(r.sku)
        if not sku.startswith(K.AMAZON_PREFIX):
            continue
        have, hold = max(0, int(r.transcal or 0)), max(0, int(r.hold or 0))
        if hold > have:
            spill[_style(sku)] = spill.get(_style(sku), 0) + hold - have
        if not K.is_amazon_stock(sku):
            continue
        free = have - min(have, hold)
        parts = K.split_sku(sku)
        if not parts.size:
            pool[parts.base] = pool.get(parts.base, 0) + free
            continue
        size = K.alpha_size(parts.size, K.fit_code(parts.base))
        if not size:
            unreadable.append(sku)
            continue
        singles.setdefault(parts.base, {}).setdefault(size, []).append([sku, free])
    for base, extra in spill.items():
        take = min(extra, pool.get(base, 0))
        if take:
            pool[base] -= take
            extra -= take
        for row in sorted((row for rows in singles.get(base, {}).values() for row in rows), key=lambda row: (-row[1], row[0])):
            if extra <= 0:
                break
            take = min(extra, row[1])
            row[1] -= take
            extra -= take

    styles, cartons, leftovers, skipped, held_list, restocks = [], [], [], [], [], []
    bases = sorted(set(pool) | set(singles))
    for base in bases:
        free_total = pool.get(base, 0) + sum(f for rows in singles.get(base, {}).values() for _s, f in rows)
        if free_total < K.CARTON_UNITS:
            continue                                   # nothing whole to send: not worth a line
        if base in excluded:
            skipped.append({'base': base, 'reason': 'kept out of Amazon shipments (WH1/WH2/WH3 rule)'})
            continue
        brand_out = excluded_brand(base, settings)
        if brand_out:
            skipped.append({'base': base, 'reason': f'{brand_out} never goes to Amazon (David, Dec 1 2026)'})
            continue
        sizes = by_base.get(base)
        if not sizes:
            skipped.append({'base': base, 'reason': 'not listed on Amazon'})
            continue
        fit = K.fit_code(base)
        sold = {s: sum(int(x.sold30 or 0) for x in xs) for s, xs in sizes.items()}
        at_amz = {s: sum(_at_amazon(x) for x in xs if K.split_sku(x.sku).marker != 'FBM')
                  for s, xs in sizes.items()}
        velocity = sum(sold.values())
        at_amazon = sum(at_amz.values())
        target, tier = _tier(velocity, cfg['tiers'])
        launch = _launch_cartons(cfg, base)
        if not target and launch:
            target, tier = launch * K.CARTON_UNITS, 'LAUNCH'
        if not target:
            skipped.append({'base': base, 'reason': f'sold only {velocity} in 30 days'})
            continue
        days = _days(at_amazon, velocity)
        gap = target - at_amazon
        # why the style as a whole needs nothing; its sizes are still looked at (step 3 below)
        full = ''
        if days is not None and days >= cfg['cover_skip_days']:
            full = f'Amazon has {at_amazon} (about {days} days)'
        elif gap < K.CARTON_UNITS:
            full = f'Amazon has {at_amazon} of the {target} target'
        cap = _ceil(gap / float(K.CARTON_UNITS)) if cfg.get('cap_at_target', True) and not full else None

        ratio = prepack_for(base)
        ratio = dict(ratio) if ratio else None
        all_sizes = set(s for s in sizes if s) | set(ratio or {})
        # A size with nothing at Amazon and no sales has been out of stock: its zero says
        # nothing about demand, so its share comes from the prepack ratio (or an even split).
        dark = {s for s in all_sizes if s in sizes and not sold.get(s, 0) and not at_amz.get(s, 0)}
        even = 1.0 / len(all_sizes) if all_sizes else 0.0
        share, est = {}, {}
        for s in all_sizes:
            by_ratio = (ratio.get(s, 0) / float(K.CARTON_UNITS)) if ratio else None
            if s in dark:
                by_sales = by_ratio if by_ratio is not None else even
                est[s] = velocity * by_sales               # what it would sell a month in stock
                lately = float(sum(int((best_month or {}).get(x.sku) or 0) for x in sizes.get(s, [])))
                if lately:                                 # it sold in stock lately: that, not the ratio's guess
                    est[s] = lately                        # (Dec 2 2026 audit: 3 a month got 252 units)
            else:
                by_sales = sold.get(s, 0) / velocity if velocity else 0.0
                est[s] = float(sold.get(s, 0))
                if best_month and s in sizes and at_amz.get(s, 0) < int(cfg.get('nearly_out') or 0):
                    # nearly out at Amazon: its 30 days are held down by the days it had nothing to
                    # sell, so its best month of the last 3 counts, as in the production check (Dec 2 2026)
                    est[s] = max(est[s], float(sum(int(best_month.get(x.sku) or 0) for x in sizes[s])))
            share[s] = w * by_sales + (1.0 - w) * (by_ratio if by_ratio is not None else by_sales)
        total_share = sum(share.values()) or 1.0
        need = {s: max(0.0, target * share[s] / total_share - at_amz.get(s, 0)) for s in all_sizes}
        est_velocity = sum(est.values())

        # never more than max_cover days of the style's sales at Amazon after the shipment
        cover_bound = False
        if max_cover is not None and not full and tier != 'LAUNCH':    # a launch has no sales to cover
            cover_cap = int(max(0.0, est_velocity / 30.0 * max_cover - at_amazon) // K.CARTON_UNITS)
            if cover_cap <= 0:
                full = f'Amazon has {at_amazon} (about {days} days): more would be over {_span(max_cover)} of its sales'
            elif cap is None or cover_cap < cap:
                cap, cover_bound = cover_cap, True
        markers = Counter(K.split_sku(x.sku).marker for xs in sizes.values() for x in xs
                          if x.active and K.split_sku(x.sku).marker != 'FBM').most_common(1)
        prefer = markers[0][0] if markers else 'FBA'
        target_size, restock = {}, set()
        for s in all_sizes:
            got = _pick_listing(sizes.get(s, []), prefer)
            if got:
                target_size[s] = got[0]
                if got[1]:
                    restock.add(s)
        notes, held = [], []
        cover_why = f'more would be over {_span(max_cover)} of its sales at Amazon' if max_cover else ''

        # 1) prepack cartons from the style's pool (k for the $0 shipment, k_left for the leftovers)
        k = k_left = 0
        pool_cartons = pool.get(base, 0) // K.CARTON_UNITS
        if ratio and pool_cartons and not full:
            missing = sorted((s for s in ratio if s not in target_size), key=K.size_rank)
            if missing:
                notes.append('prepack not sent: no Amazon listing can take size ' + ', '.join(missing))
            else:
                wants = [_ceil(need[s] / ratio[s]) for s in ratio if need.get(s, 0) > 0 and ratio[s] > 0]
                want = min(pool_cartons, max(wants) if wants else 0)
                capped = cap is not None and want > cap
                if capped:
                    want = cap
                if 0 < want < minimum and pool_cartons < minimum and use_leftovers:
                    k_left = want                          # Transcal has fewer than 5: the leftover shipment
                elif 0 < want < minimum:
                    k, why = _round_up(minimum, pool_cartons, cap, None,
                                       cover_why if cover_bound else f'Amazon is less than {minimum} cartons short of its target', '')
                    if not k:
                        held.append({'what': 'prepacks', 'cartons': want, 'why': why})
                else:
                    k = want
                    if capped:
                        notes.append(f'held to {cap} cartons so Amazon has no more than {_span(max_cover)} of its sales'
                                     if cover_bound else f'held to {cap} cartons so Amazon reaches about its {target:,} target')
        elif pool_cartons and not ratio and not full:
            notes.append('prepack not sent: no prepack rule matches this style')
        sent = ({s: (k + k_left) * ratio.get(s, 0) for s in all_sizes} if ((k or k_left) and ratio)
                else {s: 0 for s in all_sizes})
        style_cartons, style_leftovers = [], []
        lines = []
        for n, leftover in ((k, False), (k_left, True)):
            if not n:
                continue
            contents = {target_size[s].sku: ratio[s] for s in sorted(ratio, key=K.size_rank)}
            (style_leftovers if leftover else style_cartons).extend(Carton(base, contents) for _ in range(n))
            for s in sorted(ratio, key=K.size_rank):
                lines.append({'warehouse_sku': base, 'amazon_sku': target_size[s].sku, 'size': s,
                              'kind': 'prepack', 'units': n * ratio[s], 'cartons': n, 'leftover': leftover,
                              'restock': s in restock})

        # 2) single-size cartons for sizes still short, the neediest first (it matters once the cap
        #    bites); each size goes as at least `minimum` identical cartons, as leftovers when
        #    Transcal has fewer, or waits; and never past the cover limit for that size
        room = None if cap is None else cap - k - k_left
        for s in ([] if full else sorted(all_sizes, key=lambda z: (-(need.get(z, 0) - sent.get(z, 0)), K.size_rank(z)))):
            short = need.get(s, 0) - sent.get(s, 0)
            if short <= 0:
                continue
            rows = sorted(singles.get(base, {}).get(s, []), key=lambda r: (-r[1], r[0]))
            available = sum(f // K.CARTON_UNITS for _sku, f in rows)
            if not available:
                continue
            listing = target_size.get(s)
            if listing is None:
                notes.append(f'size {s} not sent: no Amazon listing can take it')
                continue
            wanted = min(_ceil(short / K.CARTON_UNITS), available)
            size_cap = None
            if max_cover is not None:
                size_cap = int(max(0.0, est.get(s, 0.0) / 30.0 * max_cover - at_amz.get(s, 0) - sent.get(s, 0))
                               // K.CARTON_UNITS)
            want = wanted if room is None else min(wanted, room)
            if size_cap is not None:
                want = min(want, size_cap)
            if want <= 0:
                if size_cap == 0 and (room is None or room > 0) and short >= K.CARTON_UNITS:
                    held.append({'what': s, 'cartons': wanted, 'why': f'more would be over {_span(max_cover)} of its sales'})
                continue                               # the style's cap or the size's cover is used up
            leftover = False
            if want < minimum:
                if short < K.CARTON_UNITS:
                    continue                           # short less than one carton: never worth 5
                if available < minimum and use_leftovers:
                    leftover = True                    # Transcal has fewer than 5: the leftover shipment
                else:
                    want, why = _round_up(minimum, available, room, size_cap,
                                          cover_why if cover_bound else
                                          f'the rest of this shipment brings the style within {minimum} cartons of its target',
                                          f'{minimum} cartons would be over {_span(max_cover or 0)} of its sales')
                    if not want:
                        held.append({'what': s, 'cartons': wanted, 'why': why})
                        continue
            for row in rows:
                if want <= 0:
                    break
                n = min(want, row[1] // K.CARTON_UNITS)
                if n <= 0:
                    continue
                row[1] -= n * K.CARTON_UNITS
                want -= n
                if room is not None:
                    room -= n
                sent[s] = sent.get(s, 0) + n * K.CARTON_UNITS
                (style_leftovers if leftover else style_cartons).extend(
                    Carton(row[0], {listing.sku: K.CARTON_UNITS}) for _ in range(n))
                lines.append({'warehouse_sku': row[0], 'amazon_sku': listing.sku, 'size': s,
                              'kind': 'single', 'units': n * K.CARTON_UNITS, 'cartons': n, 'leftover': leftover,
                              'restock': s in restock})

        # 3) the style as a whole is full, but one size can still be out (David, Dec 2 2026: the main
        #    Nautica listing had S at 0 at Amazon with single-size S cartons free at Transcal, and the
        #    style's 9 months kept every size off the shipment). A size with under a month at
        #    Amazon goes in single-size cartons up to the months the rest of its style holds, never
        #    past 8 months of its own sales. No prepacks: the other sizes are full. 5+ identical
        #    cartons as always (leftovers when Transcal has fewer).
        why = why_text(velocity, at_amazon, days, tier, target)
        if True:                                       # full or not: a style just under its target can hold one too
            hole_days = float(cfg.get('size_hole_days') or 0)
            style_days = at_amazon / (est_velocity / 30.0) if est_velocity else 0.0
            fill_days = min(style_days, float(max_cover)) if max_cover else style_days
            filled = []
            for s in sorted(all_sizes, key=lambda z: (at_amz.get(z, 0) / est[z] if est.get(z) else 10 ** 9,
                                                      K.size_rank(z))):
                rate = est.get(s, 0.0) / 30.0                  # a day, at its in-stock pace
                if rate <= 0 or at_amz.get(s, 0) >= rate * hole_days or sent.get(s, 0):
                    continue                                   # not a hole, or the steps above already sent it
                rows = sorted(singles.get(base, {}).get(s, []), key=lambda r: (-r[1], r[0]))
                available = sum(f // K.CARTON_UNITS for _sku, f in rows)
                if not available:
                    continue
                listing = target_size.get(s)
                if listing is None:
                    notes.append(f'size {s} not sent: no Amazon listing can take it')
                    continue
                want = min(int(max(0.0, rate * fill_days - at_amz.get(s, 0)) // K.CARTON_UNITS), available)
                if want <= 0:
                    continue                                   # not a carton's worth inside its months
                leftover = False
                if want < minimum:
                    size_cap = (int(max(0.0, rate * max_cover - at_amz.get(s, 0)) // K.CARTON_UNITS)
                                if max_cover is not None else None)
                    if 0 < want and available < minimum and use_leftovers:
                        leftover = True                    # Transcal has fewer than 5: the leftover shipment
                    else:
                        n, why_not = _round_up(minimum, available, None, size_cap, '',
                                               f'{minimum} cartons would be over {_span(max_cover or 0)} of its sales')
                        if not n:
                            if not any(h['what'] == s for h in held):
                                held.append({'what': s, 'cartons': want, 'why': why_not})
                            continue
                        want = n
                for row in rows:
                    if want <= 0:
                        break
                    n = min(want, row[1] // K.CARTON_UNITS)
                    if n <= 0:
                        continue
                    row[1] -= n * K.CARTON_UNITS
                    want -= n
                    sent[s] = sent.get(s, 0) + n * K.CARTON_UNITS
                    (style_leftovers if leftover else style_cartons).extend(
                        Carton(row[0], {listing.sku: K.CARTON_UNITS}) for _ in range(n))
                    lines.append({'warehouse_sku': row[0], 'amazon_sku': listing.sku, 'size': s,
                                  'kind': 'single', 'units': n * K.CARTON_UNITS, 'cartons': n, 'leftover': leftover,
                                  'restock': s in restock})
                left = at_amz.get(s, 0)
                filled.append(f"{s} ({'out' if not left else f'{left} left'} at Amazon, about "
                              f"{round(est[s]):,} a month in stock)")
            if filled:
                months = round(fill_days / 30.0, 1)
                sizes_txt = '; '.join(filled)
                gone = {f.split(' ')[0] for f in filled}
                held = [h for h in held if h['what'] not in gone]   # sent after all: not "waiting"
                if full:
                    why = (f"The style has about {round(style_days)} days at Amazon, but size{'s' if len(filled) > 1 else ''} "
                           + sizes_txt + f" ran low: sent up to about {months:g} months of "
                           + ('their' if len(filled) > 1 else 'its') + ' sales.')
                    notes.append('size hole: no prepacks, the other sizes are full')
                else:
                    notes.append(f"size hole: {sizes_txt} ran low; sent up to about {months:g} months of its sales")

        held_list += [dict(h, base=base) for h in held]
        if not style_cartons and not style_leftovers:
            reason = '; '.join(notes + [f"{h['what']} wait ({h['why']})" for h in held])
            if full:
                reason = full + ('; ' + reason if reason else '')
            skipped.append({'base': base, 'reason': reason or 'the sizes Amazon needs are not free at Transcal'})
            continue
        lines.sort(key=lambda ln: (ln['leftover'], ln['kind'] != 'prepack', K.size_rank(ln['size'])))
        for ln in lines:
            s = ln['size']
            ln['at_amazon'] = at_amz.get(s, 0)
            ln['sold30'] = sold.get(s, 0)
            ln['days_left'] = _days(at_amz.get(s, 0), sold.get(s, 0))
        for s in sorted({ln['size'] for ln in lines if ln['restock']}, key=K.size_rank):
            restocks.append({'base': base, 'size': s, 'sku': target_size[s].sku})
        every = style_cartons + style_leftovers
        styles.append({'base': base, 'fit': fit, 'tier': tier, 'target': target, 'velocity': velocity,
                       'est_velocity': round(est_velocity, 1),
                       'at_amazon': at_amazon, 'days_left': days, 'gap': gap, 'cap': cap,
                       'free_cartons': free_total // K.CARTON_UNITS,
                       'prepack_cartons': k + k_left, 'single_cartons': len(every) - k - k_left,
                       'leftover_cartons': len(style_leftovers),
                       'cartons': len(every), 'units': sum(c.units for c in every), 'lines': lines, 'notes': notes,
                       'held': held, 'why': why, 'size_hole': bool(full)})
        cartons += style_cartons
        leftovers += style_leftovers

    styles.sort(key=lambda st: (st['days_left'] if st['days_left'] is not None else 10 ** 6, st['base']))
    every = cartons + leftovers
    return {'styles': styles, 'cartons': cartons, 'leftovers': leftovers, 'skipped': skipped,
            'unreadable_sizes': unreadable, 'held': held_list, 'restocks': restocks, 'min_cartons': minimum,
            'totals': {'styles': len(styles), 'cartons': len(every), 'units': sum(c.units for c in every)}}


def _launch_cartons(cfg, base):
    """The launch quantity David set for this style (cartons), else 0."""
    try:
        return max(0, int(dict(cfg.get('launch') or {}).get(base) or 0))
    except (TypeError, ValueError):
        return 0


def why_text(velocity, at_amazon, days, tier, target):
    """One plain sentence for the email: why this style is on the shipment."""
    if tier == 'LAUNCH':
        return (f'New listing: sold {velocity:,} in the last 30 days. Amazon has {at_amazon:,} including inbound. '
                f'Launch quantity David set: {target // K.CARTON_UNITS} cartons ({target:,} units).')
    left = 'none left' if not at_amazon else (f'about {days} days left' if days is not None else 'no recent sales')
    return (f'Sold {velocity:,} in the last 30 days. Amazon has {at_amazon:,} including inbound ({left}). '
            f'Target for a {tier.lower()} seller is {target:,}.')


def free_stock(stock):
    """{warehouse SKU: units free to ship} exactly as plan_shipment reads Transcal: AM rows only, no
    -V partial cartons, held units off their own row first, and a hold bigger than its row off the
    style's prepack pool, then its size rows, largest first (Dec 2 2026 audit: the leftover
    re-proposal took holds off their own row only)."""
    free, spill = {}, {}
    for r in stock:
        sku = K.norm_sku(r.sku)
        if not sku.startswith(K.AMAZON_PREFIX):
            continue
        have, hold = max(0, int(r.transcal or 0)), max(0, int(r.hold or 0))
        if hold > have:
            spill[_style(sku)] = spill.get(_style(sku), 0) + hold - have
        if not K.is_amazon_stock(sku):
            continue
        free[sku] = free.get(sku, 0) + have - min(have, hold)
    for base, extra in spill.items():
        rows = [base] + sorted((k for k in free if k != base and _style(k) == base), key=lambda k: (-free[k], k))
        for k in rows:
            if extra <= 0:
                break
            take = min(extra, free.get(k, 0))
            if take:
                free[k] -= take
                extra -= take
    return free

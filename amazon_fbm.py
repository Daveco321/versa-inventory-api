"""
amazon_fbm.py: the daily FBM stock update (David, Dec 22 2026: "an agent that automatically updates
my Amazon FBM inventory every single day with the most updated inventory in NJ, this way theres no
more errors").

FBM (merchant fulfilled) orders ship from the NJ warehouse, so the quantity an FBM listing shows on
Amazon should be what NJ holds for that size. Every morning the agent reads

    the FBM listings    Amazon's All Listings report, fulfillment channel DEFAULT: which listings
                        there are. FBA listings are never read here and never touched.
    Amazon's quantity   each of those listings asked for one by one, live. The report's own number
                        can be half an hour or more behind, and it stays behind the agent's own
                        changes (seen Dec 22 2026: the report still showed the old numbers half an
                        hour after Amazon's pages showed the new ones).
    NJ stock            the NJ warehouse's own nightly count, item by item (what it has free: on
                        hand less its own open orders), and when that count was taken
    Amazon orders       merchant-fulfilled order lines the count does not show as gone: lines not
                        shipped yet, and lines bought after the count was taken (shipped or not),
                        summed per SKU in memory

and sets every listing to    NJ, less those orders, less what is held back    (never under 0).

David's rules (Dec 22 2026):
  * quantities only, and only on listings that exist ("only update what we have listed on Amazon
    now"): nothing is created, no price or text is changed, no FBA listing is touched.
  * no brand is left out ("theres no brand exclusion"): Ben Sherman and Nautica are matched to NJ
    like everything else. The agent's brand rule for shipments and new listings does not apply here.
  * a size NJ has no row for holds nothing in NJ, so its listing goes to 0.
  * NJ negatives never count.

The agent's own care:
  * a style another marketplace sells from the same NJ units (rules 'shared': SKU prefix -> units
    held back per size) keeps a small cushion, so one shirt cannot sell on two sites between updates.
  * two FBM listings on the same NJ units (an old twin SKU): one carries the stock (the one live
    now, else the -FBM one) and the other stays at 0, so the units are not offered twice.
  * the quantity is merged into the listing (Amazon's `merge` patch), so the handling time and the
    restock date a listing carries stay as they are.
  * nothing is written when the NJ count looks wrong (not read, older than last night's, or far
    under the last update's) or when Amazon could not be read: David hears about it instead.
  * the count is read from the warehouse's own file, never from a copy of it: the audit of the
    first update (Dec 22 2026) found the hourly inventory file takes a new count up on weekday
    mornings only, so a copy can be a day or a weekend old while looking fresh.

    read_amazon(client, now, days, since) -> (fbm listings, {SKU core: order units}, problems)
    read_live(client, seller_id, listings) -> Amazon's live quantity on every listing
    nj_index(rows)                        -> NJ units by SKU, tags and size spellings set aside
    plan(listings, index, open, rules)    -> every FBM listing with what it should show and why
    hold_reasons(plan, stock, last, ...)  -> why nothing may be written today ([] = go)
    apply(client, seller_id, rows)        -> writes each change, reading the listing first
    check_access(client, seller_id, rows) -> proves the write path without changing anything
    email(result, now)                    -> (subject, html)

No seller id, address or account number is written in this file: this repository is public.
"""
import html as _html
import re
from datetime import datetime, timedelta, timezone

import amazon_skus as K
import amazon_spapi as S

MERCHANT_CHANNEL = S.MERCHANT_CHANNEL          # Amazon's code for stock the seller ships itself

DEFAULTS = {
    'hold_back': 0,           # units kept off Amazon on every size
    'shared': {'AMNA': 2},    # SKU prefix -> units held back per size: the NJ Nautica sizes are on
                              # Walmart too, and Walmart's count is not tied to Amazon's
    'order_days': 14,         # how far back open FBM orders are looked for
    'stale_hours': 30,        # an NJ count older than this is not last night's and is not trusted
    'count_lag_hours': 6,     # an Amazon order bought up to this long before the count may not have
                              # reached the warehouse when it counted, so it is taken off as well
    'max_drop': 0.5,          # the NJ units behind the FBM listings may not fall by more than this
    'drop_floor': 50,         # share since the last update (when that update saw this many or more)
}

_MARKER = re.compile(r'-(FBA|FBM)$', re.I)
_DONE = ('shipped', 'cancel')                  # order and item statuses that hold no stock any more


def rules_of(overrides=None):
    r = dict(DEFAULTS)
    for k, v in dict(overrides or {}).items():
        if k in DEFAULTS and v is not None:
            r[k] = v
    shared = {}
    for prefix, units in dict(r.get('shared') or {}).items():
        p = K.norm_sku(prefix)
        if p:
            shared[p] = max(0, _int(units))
    r['shared'] = shared
    for k in ('hold_back', 'order_days', 'stale_hours', 'count_lag_hours', 'drop_floor'):
        r[k] = max(0, _int(r[k]))
    try:
        r['max_drop'] = min(1.0, max(0.0, float(r['max_drop'])))
    except (TypeError, ValueError):
        r['max_drop'] = DEFAULTS['max_drop']
    return r


def _int(v):
    try:
        return int(float(str(v).replace(',', '').strip() or 0))
    except (TypeError, ValueError):
        return 0


def core(sku):
    """A SKU as both sides spell it: upper case, spaces around dashes closed up, and the -FBA or
    -FBM tag off (Amazon's 'AMZZSU901SLS-L-FBM' is NJ's 'AMZZSU901SLS-L-FBA')."""
    return _MARKER.sub('', K.norm_sku(sku))


def _size_key(c):
    """(base, letter size) for a SKU whose size the agent can read (a neck and sleeve code and its
    letter are one size), else None: such a SKU only ever matches its own spelling."""
    parts = K.split_sku(c)
    if not parts.size:
        return None
    letter = K.alpha_size(parts.size, K.fit_code(parts.base))
    return (parts.base, letter) if letter else None


def _group_key(sku):
    c = core(sku)
    return _size_key(c) or c


# ─────────────────────────────────────────────────────────────────────────────
# Reading
# ─────────────────────────────────────────────────────────────────────────────
def fbm_listings(rows):
    """The merchant-fulfilled listings of the All Listings report, each with the quantity Amazon
    shows now. FBA listings (channel AMAZON_NA) are left out here, so nothing later can reach them."""
    out, seen = [], set()
    for r in rows or []:
        sku = str(r.get('seller-sku') or '').strip()
        if not sku or sku in seen:
            continue
        if str(r.get('fulfillment-channel') or '').strip().upper() != MERCHANT_CHANNEL:
            continue
        seen.add(sku)
        out.append({'sku': sku, 'asin': str(r.get('asin1') or '').strip(),
                    'status': str(r.get('status') or '').strip(), 'quantity': max(0, _int(r.get('quantity'))),
                    'title': str(r.get('item-name') or '').strip()[:120]})
    return out


def open_units(rows, since=None):
    """{SKU core: units} on merchant-fulfilled order lines the NJ count does not show as gone:
    lines not shipped yet, and (since: a UTC time) lines bought at or after that moment even when
    they have shipped, because the warehouse counted before it knew of them. Cancelled lines never
    count. Summed per SKU; no order number, name or address is kept."""
    out = {}
    for r in rows or []:
        if 'merchant' not in str(r.get('fulfillment-channel') or '').lower():
            continue
        states = [str(r.get(k) or '').strip().lower() for k in ('order-status', 'item-status')]
        if any(x.startswith('cancel') for x in states):
            continue
        if any(x.startswith('shipped') for x in states):
            bought = _bought(r) if since is not None else None
            if bought is None or bought < since:
                continue                                # shipped before the count: NJ no longer has it
        c = core(r.get('sku'))
        qty = _int(r.get('quantity'))
        if c and qty > 0:
            out[c] = out.get(c, 0) + qty
    return out


def _bought(row):
    """When an order line was bought (UTC), from the report's purchase-date; None when unreadable."""
    text = str(row.get('purchase-date') or '').strip()
    if not text:
        return None
    try:
        t = datetime.fromisoformat(text.replace('Z', '+00:00'))
    except ValueError:
        return None
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def read_amazon(client, now=None, days=14, since=None):
    """(fbm listings, order units, problems). since: when the NJ count was taken (less the time
    an order needs to reach the warehouse), see open_units. A report Amazon cannot build is named
    in problems and the caller then writes nothing: a guess at either number is how listings go
    wrong."""
    now = now or datetime.now(timezone.utc)
    listings, open_by, problems = [], {}, []
    try:
        data = client.run_report(S.REPORT_ALL_LISTINGS)
        if data is None:
            problems.append('all listings report: Amazon sent none')
        else:
            listings = fbm_listings(S.parse_tsv(data))
    except S.SpApiError as e:
        problems.append(f'all listings report: {e}')
    try:
        data = client.run_report(S.REPORT_ORDERS_BY_DATE, start=now - timedelta(days=max(1, int(days))), end=now)
        open_by = open_units(S.parse_tsv(data), since) if data is not None else {}   # None: no orders in the window
    except S.SpApiError as e:
        problems.append(f'orders report: {e}')
    return listings, open_by, problems


def read_live(client, seller_id, listings):
    """Put Amazon's live quantity on every FBM listing, asked for one listing at a time: the
    report read_amazon uses says which listings exist, but its quantities can be half an hour or
    more old. A listing that cannot be read keeps the report's number and is marked 'unread'.
    Parent and other Incomplete listings are not asked for: they hold no stock. Returns
    (listings asked for, listings that could not be read)."""
    asked = missed = 0
    for l in listings or []:
        if str(l.get('status') or '').strip().lower() == 'incomplete':
            continue
        asked += 1
        try:
            live = client.listing(seller_id, l['sku'])
        except S.SpApiError:
            l['unread'] = True
            missed += 1
            continue
        if live.get('quantity') is not None:
            l['quantity'] = max(0, _int(live['quantity']))
    return asked, missed


def nj_index(rows):
    """NJ stock ready for matching, from (SKU, NJ units) rows of the platform's inventory.
    Rows of one SKU core add up (a plain row and its -FBA row are the same shirts). A negative
    never counts (David's standing rule for NJ)."""
    exact, by_size, total = {}, {}, 0
    for sku, units in rows or []:
        c = core(sku)
        if not c:
            continue
        n = max(0, _int(units))
        exact[c] = exact.get(c, 0) + n
        total += n
        key = _size_key(c)
        if key:
            by_size.setdefault(key, set()).add(c)
    return {'exact': exact, 'by_size': by_size, 'total': total, 'rows': len(exact)}


def nj_units(index, sku):
    """(units, matched) for one listing SKU: NJ's rows of the same SKU core, plus rows that spell
    the same size another way. matched False: NJ has no row for it at all."""
    c = core(sku)
    cores = set()
    if c in index['exact']:
        cores.add(c)
    key = _size_key(c)
    if key:
        cores |= index['by_size'].get(key, set())
    return sum(index['exact'][x] for x in cores), bool(cores)


# ─────────────────────────────────────────────────────────────────────────────
# The plan
# ─────────────────────────────────────────────────────────────────────────────
def _hold_back(sku, rules):
    s = K.norm_sku(sku)
    hits = [(len(p), n) for p, n in rules['shared'].items() if s.startswith(p)]
    return max(rules['hold_back'], max(hits)[1]) if hits else rules['hold_back']


def _carrier(group):
    """Of several FBM listings on the same NJ units, the one that carries the stock: the one with
    units on Amazon now, then an Active one, then the -FBM SKU, then by name."""
    return sorted(group, key=lambda l: (-(l['quantity'] > 0), -(l['status'].lower() == 'active'),
                                         -(K.split_sku(l['sku']).marker == 'FBM'), l['sku']))[0]


def plan(listings, index, open_by=None, rules=None):
    """Every FBM listing with what it should show. Returns {'rows', 'counts', 'nj_units'}; a row is
    {'sku', 'asin', 'title', 'status', 'amazon', 'nj', 'matched', 'open', 'held_back', 'target',
     'change', 'why'}. nj_units: the NJ units behind all the FBM listings, for the next day's check."""
    r = rules_of(rules)
    open_by = dict(open_by or {})
    groups = {}
    for l in listings or []:
        groups.setdefault(_group_key(l['sku']), []).append(l)
    rows, nj_total = [], 0
    for key, group in groups.items():
        carrier = _carrier(group)
        units, matched = nj_units(index, carrier['sku'])
        nj_total += units
        on_order = sum(open_by.get(c, 0) for c in {core(l['sku']) for l in group})
        hold = _hold_back(carrier['sku'], r)
        free = max(0, units - on_order)
        target = max(0, free - hold)
        for l in group:
            mine = l is carrier
            t = target if mine else 0
            if not mine:
                why = f"same NJ units as {carrier['sku']}, which carries the stock"
            elif not matched:
                why = 'NJ has no stock under this SKU'
            elif units <= 0:
                why = 'NJ has none'
            else:                                   # the open-order and held-back columns carry the numbers
                why = 'also sold on another site' if hold and free and _shared(l['sku'], r) else ''
            rows.append({'sku': l['sku'], 'asin': l['asin'], 'title': l['title'], 'status': l['status'],
                         'amazon': l['quantity'], 'nj': units, 'matched': bool(matched),
                         'open': on_order if mine else 0, 'held_back': min(hold, free) if mine else 0,
                         'target': t, 'change': t - l['quantity'], 'why': why})
    rows.sort(key=_row_order)
    return {'rows': rows, 'counts': counts(rows), 'nj_units': nj_total}


def _shared(sku, rules):
    s = K.norm_sku(sku)
    return any(s.startswith(p) for p in rules['shared'])


def _row_order(row):
    parts = K.split_sku(row['sku'])
    return (parts.base, K.size_rank(K.alpha_size(parts.size, K.fit_code(parts.base)) or parts.size), row['sku'])


def counts(rows):
    c = {'listings': len(rows), 'raise': 0, 'lower': 0, 'same': 0, 'switched_on': 0, 'switched_off': 0,
         'units_before': 0, 'units_after': 0, 'set': 0, 'failed': 0}
    for x in rows:
        c['units_before'] += x['amazon']
        c['units_after'] += x['target']
        if x['change'] > 0:
            c['raise'] += 1
            c['switched_on'] += x['amazon'] == 0
        elif x['change'] < 0:
            c['lower'] += 1
            c['switched_off'] += x['target'] == 0
        else:
            c['same'] += 1
        c['set'] += x.get('result') == 'set'
        c['failed'] += x.get('result') == 'failed'
    return c


def hold_reasons(result, stock, last=None, rules=None, now=None, problems=None):
    """Why nothing may be written today, in plain words ([] = go). stock: {'rows', 'synced_at'}:
    NJ's count and when it was taken ('problem' when it could not be read); last: the last update
    kept in the agent's state ({'nj_units'})."""
    r = rules_of(rules)
    now = now or datetime.now(timezone.utc)
    why = [f'Amazon could not be read ({p})' for p in (problems or [])[:3]]
    rows = (stock or {}).get('rows') or []
    if (stock or {}).get('problem'):
        why.append(f"the NJ warehouse's count could not be read ({str(stock['problem'])[:150]})")
    elif not rows or not any(_int(n) > 0 for _s, n in rows):
        why.append('the NJ stock was not loaded on the server')
    else:
        age = _age_hours((stock or {}).get('synced_at'), now)
        if age is None:
            why.append('the server does not know when it last read the NJ stock')
        elif age > r['stale_hours']:
            why.append(f"NJ's newest count is {int(age)} hours old, so last night's is missing")
    if not problems and not result['rows']:
        why.append('Amazon listed no FBM listings at all')
    before = _int((last or {}).get('nj_units'))
    if before >= r['drop_floor'] and result['nj_units'] < before * (1.0 - r['max_drop']):
        why.append(f"NJ shows {result['nj_units']:,} units behind the FBM listings, down from {before:,} at the "
                   'last update')
    return why


def _age_hours(stamp, now):
    try:
        t = datetime.strptime(str(stamp)[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc)
    except (TypeError, ValueError):
        return None
    return max(0.0, (now - t).total_seconds() / 3600.0)


# ─────────────────────────────────────────────────────────────────────────────
# Writing
# ─────────────────────────────────────────────────────────────────────────────
def apply(client, seller_id, rows):
    """Write every row whose quantity must change, one listing at a time. The listing is read
    first: Amazon may show the right number by now, and the product type comes from Amazon instead
    of being guessed. The number written is the planned one, whatever Amazon shows: a sale is
    already off it through the orders report, and taking the difference to Amazon's number off as
    well would count that sale twice. Each row gets 'result': 'set', 'already' (Amazon shows the
    target now) or 'failed' (with 'error'). Never raises for one SKU."""
    for row in rows:
        if not row.get('change'):
            continue
        try:
            live = client.listing(seller_id, row['sku'])
            if live['quantity'] is not None:
                row['amazon'] = live['quantity']
                row['change'] = row['target'] - live['quantity']
                if not row['change']:
                    row['result'] = 'already'
                    continue
            res = client.set_listing_quantity(seller_id, row['sku'], live['product_type'], row['target'])
            if res['status'] == 'ACCEPTED' and not res['errors']:
                row['result'] = 'set'
            else:
                row['result'] = 'failed'
                row['error'] = ('; '.join(res['errors']) or f"Amazon answered {res['status'] or 'nothing'}")[:300]
        except S.SpApiError as e:
            row['result'] = 'failed'
            row['error'] = _reason(e)
    return rows


def check_access(client, seller_id, rows):
    """Proves the agent may change an FBM quantity without changing one: it reads one listing and
    asks Amazon to VALIDATE a patch that sets the quantity the listing already has (validation
    mode saves nothing, and even a saved patch of the same number would change nothing).
    {'ok': True | False | None, 'detail', 'sku'}; None: nothing to try it on."""
    if not str(seller_id or '').strip():
        return {'ok': None, 'detail': 'the seller id is not set yet'}
    for row in rows or []:
        try:
            live = client.listing(seller_id, row['sku'])
        except S.SpApiError as e:
            return {'ok': False, 'sku': row['sku'], 'detail': 'could not read the listing: ' + _reason(e)}
        if live['quantity'] is None:
            continue                                   # no merchant quantity on it: try the next one
        try:
            res = client.set_listing_quantity(seller_id, row['sku'], live['product_type'], live['quantity'],
                                              preview=True)
        except S.SpApiError as e:
            return {'ok': False, 'sku': row['sku'], 'detail': 'Amazon refused the test: ' + _reason(e)}
        if res['status'] == 'VALID' and not res['errors']:
            return {'ok': True, 'sku': row['sku'], 'detail': 'Amazon accepts quantity updates from the agent'}
        return {'ok': False, 'sku': row['sku'],
                'detail': ('; '.join(res['errors']) or f"Amazon answered {res['status'] or 'nothing'}")[:300]}
    return {'ok': None, 'detail': 'no FBM listing to try it on'}


def _reason(err):
    """Amazon's own words for a refusal, without the operation name."""
    text = ' '.join(x for x in (str(getattr(err, 'code', '') or ''), str(getattr(err, 'message', '') or '')) if x)
    status = int(getattr(err, 'status', 0) or 0)
    return (f'HTTP {status} {text}' if status else (text or str(err)))[:300]


# ─────────────────────────────────────────────────────────────────────────────
# The email
# ─────────────────────────────────────────────────────────────────────────────
def _plural(n, word):
    return f"{n:,} {word}{'' if n == 1 else 's'}"


def email(result, now=None, held=None, preview=False):
    """(subject, html). A real update lists every listing it changed; held: the reasons nothing was
    changed; preview: what an update would do, nothing written."""
    e = _html.escape
    now = now or datetime.now(timezone.utc)
    day = _ny(now)
    stamp = f'{day.month}/{day.day}'
    rows = result.get('rows') or []
    done = [x for x in rows if x.get('result') == 'set']
    failed = [x for x in rows if x.get('result') == 'failed']
    wanted = [x for x in rows if x['change']] if preview or held else done
    cell = 'padding:5px 9px;border-bottom:1px solid #e5e7eb;vertical-align:top'
    num = cell + ';text-align:right;white-space:nowrap'
    head = 'padding:6px 9px;background:#ADD8E6;text-align:left;white-space:nowrap'
    headr = head + ';text-align:right'
    grey = ';color:#6b7280'

    if held:
        subject = f'Amazon FBM stock NOT updated ({stamp})'
        lead = ('<p>I did not change any FBM quantity on Amazon today, because something does not look right:</p>'
                '<ul>' + ''.join(f'<li>{e(w)}</li>' for w in held) + '</ul>'
                '<p>The listings stay as they were. I will try again within the hour, until 8pm.</p>')
    elif preview:
        subject = f"Preview: Amazon FBM stock update, {_plural(len(wanted), 'listing')} would change ({stamp})"
        lead = (f"<p>Preview only. Nothing was changed on Amazon. An update now would change "
                f"{_plural(len(wanted), 'FBM listing')} out of {len(rows):,}.</p>")
    else:
        subject = f"Amazon FBM stock updated: {_plural(len(done), 'listing')} changed ({stamp})"
        lead = (f"<p>I matched your FBM listings on Amazon to what NJ holds. {_plural(len(done), 'listing')} "
                f"changed, {len(rows) - len(done) - len(failed):,} were already right.</p>")
        if failed:
            subject = f"Amazon FBM stock: {_plural(len(failed), 'listing')} could not be updated ({stamp})" \
                if not done else subject
            lead += f"<p><b>{_plural(len(failed), 'listing')} could not be updated</b> (listed at the bottom).</p>"

    def table(items, last_col):
        cols = ['Amazon SKU', 'Listing', 'NJ has', 'Amazon orders', 'Held back', 'Amazon had', last_col, 'Note']
        h = ''.join(f'<th style="{headr if c in cols[2:7] else head}">{e(c)}</th>' for c in cols)
        body = ''
        for x in items:
            off = ';color:#b91c1c' if x['target'] == 0 and x['amazon'] > 0 else ''
            body += (f'<tr><td style="{cell};white-space:nowrap">{e(x["sku"])}</td>'
                     f'<td style="{cell}{grey}">{e(x["title"][:60])}</td>'
                     f'<td style="{num}">{x["nj"]:,}</td><td style="{num}">{x["open"] or ""}</td>'
                     f'<td style="{num}">{x["held_back"] or ""}</td><td style="{num}">{x["amazon"]:,}</td>'
                     f'<td style="{num}{off}"><b>{x["target"]:,}</b></td>'
                     f'<td style="{cell}{grey}">{e(x.get("error") or x["why"])}</td></tr>')
        return f'<table style="border-collapse:collapse;margin:6px 0 12px"><tr>{h}</tr>{body}</table>'

    parts = [lead]
    if wanted:
        up = sum(1 for x in wanted if x['change'] > 0)
        off = sum(1 for x in wanted if x['target'] == 0)
        verb = 'would go' if preview or held else 'went'
        parts.append(f'<p>{up:,} {verb} up, {len(wanted) - up:,} {verb} down ({off:,} to zero).</p>')
        parts.append(table(wanted, 'Would show' if preview or held else 'Amazon now'))
    if failed and not (preview or held):
        parts.append('<p><b>Could not be updated</b> (Amazon still shows the old number):</p>')
        parts.append(table(failed, 'Should show'))
    counted = _counted_text(result.get('counted_at'))
    parts.append(f'<p style="font-size:12px{grey}">Each number is what NJ had free at its last count{counted}, less '
                 'Amazon orders that count does not show yet (not shipped, or placed after it), less anything '
                 'held back. Only FBM quantities change: no FBA listing, price or new listing.</p>')
    return subject, ('<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827;max-width:1000px">'
                     + ''.join(parts) + '</div>')


def _counted_text(stamp):
    """' (Monday, December 21 at 10:07 PM)' for the email, '' when the time is unknown."""
    try:
        t = _ny(datetime.strptime(str(stamp)[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc))
    except (TypeError, ValueError):
        return ''
    return f" ({t:%A, %B} {t.day} at {t.hour % 12 or 12}:{t.minute:02d} {'AM' if t.hour < 12 else 'PM'})"


def _ny(dt):
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        from zoneinfo import ZoneInfo
        return dt.astimezone(ZoneInfo('America/New_York'))
    except Exception:                               # no time zone data: Eastern standard time
        return dt.astimezone(timezone(timedelta(hours=-5)))

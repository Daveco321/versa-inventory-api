"""
amazon_profit.py: the daily Amazon profit email (David, Dec 3 2026: "Yes, start it"). Yesterday and
the month so far, by brand and parent listing like MRP, for the people it is addressed to only.

    pacific(), day_window(day)                  Seller Central's day: midnight to midnight Pacific
    order_lines(rows, tz) -> [line]             Amazon's orders report as order lines, in memory only
    avg_prices(lines) -> price_of(sku)          a listing's average price, for orders still pending
    fee_estimator(model) -> estimate(sku, sales, units)
    build(lines, shipped, estimate, price_of, refunds, asin_of, parent_of, cost_of, ads=None) -> period
    email(day, yday, mtd, account, notes) -> (subject, html)

How each number is made:
  Sales     the item price on Amazon's orders report (what MRP calls sales). An order still pending
            payment has no price yet and takes its listing's average price this month.
  Promos    the seller's promotions on those orders.
  Fees      what Amazon charged when it shipped the order. An order not charged yet takes the
            listing's own recent fees: its referral rate on the price plus its other fees per unit
            (its style's, then the whole account's, when the listing has shipped none).
  Refunds   money given back in the period (the day Amazon booked it), less the fees it returned.
            A returned shirt that goes back on sale is not added back.
  Ad spend  from the Amazon Ads API once Amazon approves it; until then the column is left out and
            the month shows the ads Amazon billed with the other account costs.
  Cost      units x the P&L's landed cost per unit for the style; blank when the P&L has none.
  Profit    sales - promos - fees - refunds - ad spend - cost.

Pure functions: plain data in, plain data or html out. Nothing is read or sent here. Order numbers
ride in memory to match an order to its fees and never leave this module's return values.
"""
import html as _html
import re
from datetime import datetime, timedelta, timezone

import amazon_reports as R
import amazon_skus as K


_STYLE = re.compile(r'^[A-Z]{6}\d{3}[A-Z0-9]{3}')


def style_of(sku):
    """The 12-character style number of an Amazon SKU, whatever the size part looks like:
    AMNASU201SLS-S-FBA, AMBEAW360SLP-16-34 and KHGBWS001SLS 15-15.5 34 (Dec 3 2026)."""
    b = str(K.base_of(sku) or '').upper()
    m = _STYLE.match(b)
    return m.group(0) if m else b.split(' ')[0]


def pacific():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo('America/Los_Angeles')
    except Exception:                               # no time zone data: Pacific standard time
        return timezone(timedelta(hours=-8))


def day_window(day, tz=None):
    """[start, end) in UTC of one Pacific calendar day (a date), DST included."""
    tz = tz or pacific()
    start = datetime(day.year, day.month, day.day, tzinfo=tz)
    nxt = day + timedelta(days=1)
    end = datetime(nxt.year, nxt.month, nxt.day, tzinfo=tz)
    return start.astimezone(timezone.utc), end.astimezone(timezone.utc)


def _when(stamp):
    s = str(stamp or '').strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace('Z', '+00:00'))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def order_lines(rows, tz=None):
    """[{'order', 'sku', 'asin', 'units', 'sales', 'promo', 'priced', 'day'}] from the orders report:
    cancelled orders and lines, and other channels, left out exactly as amazon_reports.order_sums
    does. 'day' is the Pacific date of the purchase. In memory only."""
    tz = tz or pacific()
    out = []
    for r in rows:
        if str(r.get('order-status') or '').strip().lower() == 'cancelled':
            continue
        if str(r.get('item-status') or '').strip().lower() == 'cancelled':
            continue
        channel = str(r.get('sales-channel') or '').strip().lower()
        if channel and not channel.startswith('amazon.'):
            continue
        sku = str(r.get('sku') or '').strip()
        when = _when(r.get('purchase-date'))
        if not sku or when is None:
            continue
        price = str(r.get('item-price') or '').strip()
        out.append({'order': str(r.get('amazon-order-id') or '').strip(), 'sku': sku,
                    'asin': str(r.get('asin') or '').strip().upper(), 'units': R._int(r.get('quantity')),
                    'sales': R._money(price), 'promo': abs(R._money(r.get('item-promotion-discount'))),
                    'priced': bool(price), 'day': when.astimezone(tz).date()})
    return out


def avg_prices(lines):
    """price_of(sku) -> a unit price for an order Amazon has not priced yet (pending payment): the
    listing's average this period, else its style's, else None."""
    by_sku, by_base = {}, {}
    for ln in lines:
        if ln['priced'] and ln['units'] > 0 and ln['sales'] > 0:
            for d, k in ((by_sku, ln['sku']), (by_base, style_of(ln['sku']))):
                p = d.setdefault(k, [0.0, 0])
                p[0] += ln['sales']
                p[1] += ln['units']

    def price_of(sku):
        for d, k in ((by_sku, sku), (by_base, style_of(sku))):
            if k in d and d[k][1]:
                return d[k][0] / d[k][1]
        return None
    return price_of


def fee_estimator(model):
    """estimate(sku, sales, units) -> Amazon's fees (negative dollars) for units it has not charged
    yet, from what it really charged on shipped units: the listing's own rates, else its style's,
    else the whole account's. None when nothing has shipped at all."""
    zero = {'principal': 0.0, 'commission': 0.0, 'other': 0.0, 'qty': 0}
    by_base, total = {}, dict(zero)
    for sku, m in model.items():
        b = by_base.setdefault(style_of(sku), dict(zero))
        for k in zero:
            b[k] += m[k]
            total[k] += m[k]

    def estimate(sku, sales, units):
        for m in (model.get(sku), by_base.get(style_of(sku)), total):
            if m and m['qty'] > 0:
                rate = m['commission'] / m['principal'] if m['principal'] > 0 else 0.0
                return rate * sales + m['other'] / m['qty'] * units
        return None
    return estimate


def _parent(sku, asin, asin_of, parent_of):
    asin = str(asin_of(sku) or asin or '').upper()
    return str(parent_of(asin) or '').upper() or asin or style_of(sku)


def build(lines, shipped, estimate, price_of, refunds, asin_of, parent_of, cost_of, ads=None):
    """One period by parent listing: {'rows': [...], 'totals': {...}}. lines: this period's order
    lines; shipped: {(order, sku): {'qty', 'fees'}}; refunds: {sku: {'units', 'amount'}} booked in the
    period; cost_of(style) -> landed cost per unit or None; ads: {parent ASIN: spend} or None (not
    connected). Costs come out as positive dollars; profit and margin may be negative."""
    groups = {}

    def group(sku, asin):
        p = _parent(sku, asin, asin_of, parent_of)
        g = groups.get(p)
        if g is None:
            g = groups[p] = {'asin': p, 'units': 0, 'sales': 0.0, 'sales_est': 0.0, 'promo': 0.0, 'fees': 0.0,
                             'fees_est': 0.0, 'refunds': 0.0, 'refund_units': 0, 'cogs': 0.0, 'no_cost_units': 0,
                             'no_fee_units': 0, 'styles': {}, 'brands': {}}
        g['styles'].setdefault(style_of(sku), 0)
        return g
    for ln in lines:
        g = group(ln['sku'], ln['asin'])
        units, sales = ln['units'], ln['sales']
        if not ln['priced']:
            p = price_of(ln['sku'])
            sales = (p or 0.0) * units
            g['sales_est'] += sales
        g['units'] += units
        g['styles'][style_of(ln['sku'])] += units
        g['sales'] += sales
        g['promo'] += ln['promo']
        s = shipped.get((ln['order'], ln['sku']))
        actual, rest = 0.0, units
        if s and s.get('qty', 0) > 0:
            actual, rest = s['fees'], max(0, units - s['qty'])
        est = 0.0
        if rest > 0:
            got = estimate(ln['sku'], sales * rest / units if units else 0.0, rest)
            if got is None:
                g['no_fee_units'] += rest
            else:
                est = got
        g['fees'] += -(actual + est)
        g['fees_est'] += -est
        cost = cost_of(style_of(ln['sku']))
        if cost:
            g['cogs'] += float(cost) * units
        else:
            g['no_cost_units'] += units
        b = R.brand_of(ln['sku'])
        g['brands'][b] = g['brands'].get(b, 0.0) + sales + units
    for sku, r in (refunds or {}).items():
        g = group(sku, '')
        g['refunds'] += -float(r.get('amount') or 0.0)
        g['refund_units'] += int(r.get('units') or 0)
        b = R.brand_of(sku)
        g['brands'][b] = g['brands'].get(b, 0.0) + 0.001
    rows = []
    for g in groups.values():
        ad = None if ads is None else float(ads.get(g['asin'], 0.0))
        profit = g['sales'] - g['promo'] - g['fees'] - g['refunds'] - (ad or 0.0) - g['cogs']
        row = {k: (round(v, 2) if isinstance(v, float) else v) for k, v in g.items() if k not in ('styles', 'brands')}
        row.update(brand=max(g['brands'], key=lambda b: g['brands'][b]) if g['brands'] else 'Other',
                   styles=sorted(g['styles'], key=lambda x: (-g['styles'][x], x)),     # best sellers first
                   ads=None if ad is None else round(ad, 2), profit=round(profit, 2),
                   margin=round(profit / g['sales'], 4) if g['sales'] else None)
        rows.append(row)
    order = {b: i for i, b in enumerate(R.BRAND_ORDER)}
    rows.sort(key=lambda r: (order.get(r['brand'], len(order)), r['brand'], -r['sales'], r['asin']))
    keys = ('units', 'sales', 'sales_est', 'promo', 'fees', 'fees_est', 'refunds', 'refund_units', 'cogs',
            'no_cost_units', 'no_fee_units', 'profit')
    totals = {k: round(sum(r[k] for r in rows), 2) if not k.endswith('units') else sum(r[k] for r in rows)
              for k in keys}
    totals['ads'] = None if ads is None else round(sum(r['ads'] or 0.0 for r in rows), 2)
    totals['margin'] = round(totals['profit'] / totals['sales'], 4) if totals['sales'] else None
    totals['listings'] = len(rows)
    return {'rows': rows, 'totals': totals}


# ── the email ────────────────────────────────────────────────────────────────
def _money(v, blank='-'):
    if v is None:
        return blank
    v = float(v)
    if abs(v) < 0.5:
        return '$0'
    return f'-${abs(v):,.0f}' if v < 0 else f'${v:,.0f}'


def _pct(v):
    return '-' if v is None else f'{v * 100:.1f}%'


def _day_text(day):
    return f'{day:%a %b} {day.day}'


def email(day, yday, mtd, account=None, notes=None):
    """(subject, html). day: the Pacific date "yesterday" covers; yday and mtd: build() results for
    that day and for the month up to it; account: {label: dollars} booked this month that no listing
    carries (negative = a cost). Money in whole dollars."""
    e = _html.escape
    account = {k: v for k, v in (account or {}).items() if abs(v) >= 0.5}
    t, m = yday['totals'], mtd['totals']
    acct = round(sum(account.values()), 2)
    after = round(m['profit'] + acct, 2)
    subject = (f"Amazon profit {_day_text(day)}: {_money(t['sales'])} sales, {_money(t['profit'])} profit "
               f"(month to date {_money(after)})")
    cell = 'padding:5px 9px;border-bottom:1px solid #e5e7eb;vertical-align:top'
    num = cell + ';text-align:right;white-space:nowrap'
    head = 'padding:6px 9px;background:#ADD8E6;text-align:left;white-space:nowrap'
    headr = head + ';text-align:right'
    band = 'padding:6px 9px;background:#1F3864;color:#ffffff;font-weight:bold'
    red = ';color:#b91c1c'
    ads_on = mtd['totals'].get('ads') is not None
    first = day.replace(day=1)
    span = _day_text(first) if first == day else f'{first:%b} {first.day} to {day.day}'

    def money_td(v, profit=False):
        style = num + (red if profit and v is not None and v < -0.5 else '')
        return f'<td style="{style}">{e(_money(v))}</td>'

    # the summary reads like a statement: sales, then each cost as a minus, then profit
    lines = [('Sales', t['sales'], m['sales'], False), ('Units', t['units'], m['units'], None),
             ('Promotions', -t['promo'], -m['promo'], False), ('Amazon fees', -t['fees'], -m['fees'], False),
             ('Refunds', -t['refunds'], -m['refunds'], False)]
    if ads_on:
        lines.append(('Ad spend', -(t['ads'] or 0.0), -(m['ads'] or 0.0), False))
    lines += [('Cost of goods', -t['cogs'], -m['cogs'], False), ('Profit', t['profit'], m['profit'], True)]
    summary = (f'<table style="border-collapse:collapse;margin:4px 0 6px"><tr><th style="{head}"></th>'
               f'<th style="{headr}">{e(_day_text(day))}</th><th style="{headr}">Month to date ({e(span)})</th></tr>')
    for label, a, b, profit in lines:
        if profit is None:
            summary += (f'<tr><td style="{cell}">{label}</td><td style="{num}">{a:,}</td>'
                        f'<td style="{num}">{b:,}</td></tr>')
        else:
            lab = f'<b>{label}</b>' if profit else label
            summary += f'<tr><td style="{cell}">{lab}</td>{money_td(a, profit)}{money_td(b, profit)}</tr>'
    summary += (f'<tr><td style="{cell}">Margin</td><td style="{num}">{_pct(t["margin"])}</td>'
                f'<td style="{num}">{_pct(m["margin"])}</td></tr>')
    if account:
        for label, v in sorted(account.items(), key=lambda kv: kv[1]):
            summary += (f'<tr><td style="{cell};color:#4b5563">{e(label)} (whole account)</td><td style="{num}"></td>'
                        f'<td style="{num};color:#4b5563">{e(_money(v))}</td></tr>')
        summary += (f'<tr><td style="{cell}"><b>Profit after account costs</b></td><td style="{num}"></td>'
                    f'{money_td(after, True)}</tr>')
    summary += '</table>'

    cols = ['Listing', 'Units', 'Sales', 'Promos', 'Fees', 'Refunds'] + (['Ad spend'] if ads_on else []) + \
           ['Cost', 'Profit', 'Margin']

    def table(period):
        rows = [r for r in period['rows'] if r['units'] or r['sales'] or r['refunds']]
        if not rows:
            return '<p style="margin:0 0 10px;color:#4b5563">No orders.</p>'
        h = ''.join(f'<th style="{head if c == "Listing" else headr}">{e(c)}</th>' for c in cols)
        body, brand = '', None
        for r in rows:
            if r['brand'] != brand:
                brand = r['brand']
                body += f'<tr><td colspan="{len(cols)}" style="{band}">{e(brand)}</td></tr>'
            styles = r['styles'][:2]
            more = len(r['styles']) - len(styles)
            label = e(', '.join(styles) + (f' +{more}' if more > 0 else ''))
            label += f'<br><span style="color:#6b7280;font-size:12px">{e(r["asin"])}</span>'
            cost = _money(r['cogs']) + ('*' if r['no_cost_units'] else '')
            body += (f'<tr><td style="{cell}">{label}</td><td style="{num}">{r["units"]:,}</td>{money_td(r["sales"])}'
                     f'{money_td(r["promo"])}{money_td(r["fees"])}{money_td(r["refunds"])}'
                     + (money_td(r['ads']) if ads_on else '') +
                     f'<td style="{num}">{e(cost)}</td>{money_td(r["profit"], True)}'
                     f'<td style="{num}">{_pct(r["margin"])}</td></tr>')
        return f'<table style="border-collapse:collapse"><tr>{h}</tr>{body}</table>'

    p = 'margin:0 0 10px'
    body = [summary]
    say = []
    if t['fees_est'] or m['fees_est']:
        say.append(f"{_money(t['fees_est'])} of yesterday's fees and {_money(m['fees_est'])} of the month's are "
                   "estimates: orders Amazon has not charged yet, at each listing's own recent fees.")
    if t['sales_est'] or m['sales_est']:
        say.append(f"{_money(t['sales_est'])} of yesterday's sales ({_money(m['sales_est'])} this month) are orders "
                   "still pending payment, at the listing's average price.")
    if m['no_cost_units']:
        say.append(f"{m['no_cost_units']:,} units this month have no cost in the P&L (marked *), so their profit "
                   "leaves cost out.")
    if not ads_on:
        say.append('Ad spend by listing starts once Amazon approves the Ads API connection. Until then the month '
                   'shows the ads Amazon billed with the other account costs.')
    say += [n for n in (notes or []) if n]
    body += [f'<p style="{p};color:#4b5563;font-size:13px">{e(s)}</p>' for s in say]
    body.append(f'<p style="margin:16px 0 6px;font-size:15px"><b>{e(_day_text(day))} by listing</b></p>')
    body.append(table(yday))
    body.append(f'<p style="margin:16px 0 6px;font-size:15px"><b>Month to date by listing</b> ({e(span)})</p>')
    body.append(table(mtd))
    body.append('<p style="margin:16px 0 0;color:#4b5563;font-size:13px">Days run midnight to midnight Pacific time, '
                'like Seller Central. Sales are the item prices on Amazon\'s orders (as MRP shows them). Fees are '
                'what Amazon charged when it shipped each order. Refunds are counted on the day Amazon booked them, '
                'less the fees it gave back; a returned shirt that goes back on sale is not added back. Cost is the '
                "P&L's landed cost per unit for each style. This goes only to the people it is addressed to.</p>")
    return subject, ('<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827;max-width:1000px">'
                     + ''.join(body) + '</div>')

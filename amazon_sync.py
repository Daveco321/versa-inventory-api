"""
amazon_sync.py: one read-only pull of what the Amazon agent needs from Amazon, turned into
the planner's Listing rows.

    pull(client, now=None, days=30) -> snapshot
        listings  [[seller SKU exactly as listed, ASIN, status, channel, title]]
                  from the All Listings report (every listing, inactive and zero stock included:
                  MRP's export drops sizes with no stock and no sales, which made sizes look unlisted)
        fba       {seller SKU: [available, inbound, reserved, unfulfillable, processing]} from FBA
                  inventory. processing = the part of reserved that Amazon is still processing (FC
                  processing) or moving between its warehouses (FC transfer): not sellable yet, but
                  no shipment is needed for it either, so it counts as at Amazon. Units reserved for
                  customer orders are sold already and stay out (Dec 7 2026).
        sold      {seller SKU: units ordered in the last `days` days}, cancelled lines left out
        at, days, counts, problems
    listings_from(snapshot) -> [amazon_planner.Listing]

Data kept to the minimum (Amazon's Data Protection Policy): the orders report is summed per SKU
in memory and dropped. No order number, city or zip is ever stored. A report that fails is
named in `problems` instead of stopping the pull, and the planner then works with what came back.
"""
from datetime import datetime, timedelta, timezone

import amazon_spapi as S
from amazon_planner import Listing

SNAPSHOT_VERSION = 1


def _int(v):
    try:
        return int(float(str(v).replace(',', '').strip() or 0))
    except (TypeError, ValueError):
        return 0


def _fba_rows(summaries):
    out = {}
    for s in summaries or []:
        sku = str(s.get('sellerSku') or '').strip()
        if not sku:
            continue
        d = s.get('inventoryDetails') or {}
        inbound = (_int(d.get('inboundWorkingQuantity')) + _int(d.get('inboundShippedQuantity'))
                   + _int(d.get('inboundReceivingQuantity')))
        res = d.get('reservedQuantity') or {}
        reserved = _int(res.get('totalReservedQuantity'))
        # Dec 7 2026: hundreds of units of one size sat in FC processing with 0 available and
        # 0 inbound, so the planner read the size as out and asked for more cartons. Those units
        # need no shipment: they count as at Amazon. Customer-order reservations are sales.
        processing = _int(res.get('fcProcessingQuantity')) + _int(res.get('pendingTransshipmentQuantity'))
        unsellable = _int((d.get('unfulfillableQuantity') or {}).get('totalUnfulfillableQuantity'))
        row = out.setdefault(sku, [0, 0, 0, 0, 0])
        row[0] += _int(d.get('fulfillableQuantity'))
        row[1] += inbound
        row[2] += reserved
        row[3] += unsellable
        row[4] += processing
    return out


def processing_of(row):
    """Units of one fba row that Amazon is processing or moving between warehouses (0 for a
    snapshot taken before Dec 7 2026, whose rows had four numbers)."""
    return _int(row[4]) if row and len(row) > 4 else 0


def _listing_rows(rows):
    out = []
    for r in rows:
        sku = str(r.get('seller-sku') or '').strip()
        if sku:
            out.append([sku, str(r.get('asin1') or '').strip(), str(r.get('status') or '').strip(),
                        str(r.get('fulfillment-channel') or '').strip(), str(r.get('item-name') or '').strip()[:200]])
    return out


def _sold_rows(rows):
    sold = {}
    for r in rows:
        if str(r.get('order-status') or '').strip().lower() == 'cancelled':
            continue
        if str(r.get('item-status') or '').strip().lower() == 'cancelled':
            continue
        channel = str(r.get('sales-channel') or '').strip().lower()
        if channel and not channel.startswith('amazon.'):
            continue                                   # multi-channel (non-Amazon) orders are not Amazon demand
        sku = str(r.get('sku') or '').strip()
        if sku:
            sold[sku] = sold.get(sku, 0) + _int(r.get('quantity'))
    return sold


def pull(client, now=None, days=30):
    """Everything the agent reads from Amazon in one go. Never raises for one failed report."""
    now = now or datetime.now(timezone.utc)
    snap = {'v': SNAPSHOT_VERSION, 'at': now.strftime('%Y-%m-%dT%H:%M:%SZ'), 'days': int(days),
            'listings': [], 'fba': {}, 'sold': {}, 'problems': []}
    try:
        snap['listings'] = _listing_rows(S.parse_tsv(client.run_report(S.REPORT_ALL_LISTINGS)))
    except S.SpApiError as e:
        snap['problems'].append(f'all listings report: {e}')
    try:
        snap['fba'] = _fba_rows(client.inventory_summaries())
    except S.SpApiError as e:
        snap['problems'].append(f'FBA inventory: {e}')
    try:
        data = client.run_report(S.REPORT_ORDERS_BY_DATE, start=now - timedelta(days=int(days)), end=now)
        snap['sold'] = _sold_rows(S.parse_tsv(data))
    except S.SpApiError as e:
        snap['problems'].append(f'orders report: {e}')
    snap['counts'] = {'listings': len(snap['listings']), 'fba_skus': len(snap['fba']),
                      'sold_skus': len(snap['sold']), 'units_sold': sum(snap['sold'].values()),
                      'api_calls': getattr(client, 'calls', None)}
    return snap


def _month_range(month, now):
    start = datetime(int(month[:4]), int(month[5:7]), 1, tzinfo=timezone.utc)
    nxt = datetime(start.year + start.month // 12, start.month % 12 + 1, 1, tzinfo=timezone.utc)
    return start, min(nxt, now)


def monthly_sales(client, months, now=None, poll_every=20.0, timeout=2400.0, on_month=None):
    """({'YYYY-MM': {seller SKU: units ordered}}, problems) for each calendar month asked (the
    current one up to now), for the weekly production check. Every month's orders report is
    requested first and then collected, so Amazon builds them side by side. Summed per SKU in
    memory like pull(): no order number, city or zip is kept. A month Amazon cancels (no orders)
    comes back empty; one that fails is left out and named in problems. on_month(month, sums) is
    called as each month arrives, so the caller can keep it even if the server restarts."""
    now = now or datetime.now(timezone.utc)
    pending, out, problems = {}, {}, []
    for m in months:
        start, end = _month_range(m, now)
        if start >= now:
            continue
        try:
            pending[m] = client.create_report(S.REPORT_ORDERS_BY_DATE, start, end)
        except S.SpApiError as e:
            problems.append(f'orders report {m}: {e}')
    deadline = client._clock() + float(timeout)
    while pending:
        for m, report_id in list(pending.items()):
            try:
                rep = client.get_report(report_id)
                status = str(rep.get('processingStatus') or '')
                if status == 'DONE':
                    data = client.download_document(client.get_report_document(rep.get('reportDocumentId')))
                    out[m] = _sold_rows(S.parse_tsv(data))
                elif status == 'CANCELLED':
                    out[m] = {}
                elif status == 'FATAL':
                    problems.append(f'orders report {m}: Amazon could not build it')
                else:
                    continue
                if on_month and m in out:
                    on_month(m, out[m])
            except S.SpApiError as e:
                problems.append(f'orders report {m}: {e}')
            del pending[m]
        if pending:
            if client._clock() >= deadline:
                problems += [f'orders report {m}: too slow' for m in sorted(pending)]
                break
            client._sleep(float(poll_every))
    return out, problems


def listings_from(snapshot):
    """Planner rows: one per seller SKU in the All Listings report, plus any FBA SKU it lacks.
    Only an 'Active' listing can receive a shipment. Units Amazon is still processing or moving
    between its warehouses ride along as `processing` and count as at Amazon."""
    fba = snapshot.get('fba') or {}
    sold = snapshot.get('sold') or {}
    out, seen = [], set()
    for sku, asin, status, _channel, _title in snapshot.get('listings') or []:
        if sku in seen:
            continue
        seen.add(sku)
        f = fba.get(sku) or [0, 0, 0, 0, 0]
        out.append(Listing(sku, asin, None, f[0], f[1], sold.get(sku, 0), status.lower() == 'active',
                           processing_of(f)))
    for sku, f in fba.items():
        if sku not in seen:
            seen.add(sku)
            out.append(Listing(sku, '', None, f[0], f[1], sold.get(sku, 0), False, processing_of(f)))
    return out


def order_lines(client, start, end, tz=None, poll_every=20.0, timeout=2400.0):
    """([order line], problems) for orders placed in [start, end) (UTC), for the daily profit email
    (Dec 3 2026): amazon_profit.order_lines keeps the order number, SKU, ASIN, units, price, promotion
    and Pacific purchase day of each line, in memory only; every other column (city, zip) is dropped
    as the report is read."""
    import amazon_profit as PF
    if start >= end:
        return [], []
    try:
        report_id = client.create_report(S.REPORT_ORDERS_BY_DATE, start, end)
    except S.SpApiError as e:
        return [], [f'orders report: {e}']
    deadline = client._clock() + float(timeout)
    while True:
        try:
            rep = client.get_report(report_id)
        except S.SpApiError as e:
            return [], [f'orders report: {e}']
        status = str(rep.get('processingStatus') or '')
        if status == 'DONE':
            try:
                data = client.download_document(client.get_report_document(rep.get('reportDocumentId')))
            except S.SpApiError as e:
                return [], [f'orders report: {e}']
            return PF.order_lines(S.parse_tsv(data), tz), []
        if status == 'CANCELLED':                   # Amazon cancels a report with no orders in it
            return [], []
        if status == 'FATAL':
            return [], ['orders report: Amazon could not build it']
        if client._clock() >= deadline:
            return [], ['orders report: too slow']
        client._sleep(float(poll_every))


def _money(v):
    try:
        return float(str(v).replace(',', '').replace('$', '').strip() or 0)
    except (TypeError, ValueError):
        return 0.0


def fee_preview_rows(rows):
    """{seller SKU: {'price', 'referral', 'fulfillment'}} from Amazon's fee preview report: the price
    Amazon priced the fees at, its referral fee and its FBA fulfilment fee per unit, for the daily
    profit email's orders Amazon has not charged yet (Dec 3 2026)."""
    out = {}
    for r in rows:
        sku = str(r.get('sku') or '').strip()
        if not sku:
            continue
        price = _money(r.get('sales-price')) or _money(r.get('your-price'))
        fulfil = _money(r.get('expected-fulfillment-fee-per-unit') or r.get('expected-domestic-fulfilment-fee-per-unit'))
        out[sku] = {'price': price, 'referral': _money(r.get('estimated-referral-fee-per-unit')),
                    'fulfillment': fulfil}
    return out


def fee_preview(client, poll_every=20.0, timeout=1800.0):
    """({seller SKU: {'price', 'referral', 'fulfillment'}}, problems): Amazon's fee preview for every FBA
    SKU, the fees Seller Central shows for each listing at its current price."""
    try:
        data = client.run_report(S.REPORT_FEE_PREVIEW, poll_every=poll_every, timeout=timeout)
    except S.SpApiError as e:
        return {}, [f'fee preview: {e}']
    if data is None:
        return {}, ['fee preview: Amazon returned none']
    return fee_preview_rows(S.parse_tsv(data)), []


def month_order_sums(client, month, now=None, poll_every=20.0, timeout=2400.0):
    """({seller SKU: {'units', 'sales', 'promo'}}, problems) for one calendar month ('YYYY-MM',
    the current one up to now): Amazon's orders report summed per SKU in memory, for the monthly
    report (Dec 2 2026). No order number, buyer or address is kept."""
    import amazon_reports as R
    now = now or datetime.now(timezone.utc)
    start, end = _month_range(month, now)
    if start >= now:
        return {}, [f'orders report {month}: the month has not started']
    try:
        report_id = client.create_report(S.REPORT_ORDERS_BY_DATE, start, end)
    except S.SpApiError as e:
        return {}, [f'orders report {month}: {e}']
    deadline = client._clock() + float(timeout)
    while True:
        try:
            rep = client.get_report(report_id)
        except S.SpApiError as e:
            return {}, [f'orders report {month}: {e}']
        status = str(rep.get('processingStatus') or '')
        if status == 'DONE':
            data = client.download_document(client.get_report_document(rep.get('reportDocumentId')))
            return R.order_sums(S.parse_tsv(data)), []
        if status == 'CANCELLED':
            return {}, []
        if status == 'FATAL':
            return {}, [f'orders report {month}: Amazon could not build it']
        if client._clock() >= deadline:
            return {}, [f'orders report {month}: too slow']
        client._sleep(float(poll_every))

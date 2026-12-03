"""
amazon_finance.py: Amazon's money for Versa's own seller account, from the Finances API (v0
listFinancialEvents), for the daily Amazon profit email (David, Dec 3 2026: "Yes, start it").

    events(client, after, before) -> ({list name: [event]}, problems)   every event posted in the window
    item_money(item, adjustment=False) -> one shipped or refunded item's money
    shipped_lines(evs) -> {(order id, seller SKU): {'qty', 'principal', 'fees'}}
    fee_model(evs) -> {seller SKU: {'principal', 'commission', 'other', 'qty'}}
    refunds(evs, start, end) -> {seller SKU: {'units', 'amount'}}       posted in [start, end)
    account_costs(evs, start, end) -> ({label: dollars}, not_counted)   costs no listing carries

Signs follow Amazon: money Amazon pays the seller is positive, a fee or a refund is negative.
Taxes are left out everywhere: Amazon collects and pays sales tax as the marketplace facilitator.
"fees" on an item is every Amazon fee (the referral fee, FBA fulfilment, closing fees) plus what
the buyer paid for shipping or gift wrap, which Amazon charges back as a fee of the same size.

DATA KEPT TO THE MINIMUM (Amazon's Data Protection Policy, as in amazon_sync): order numbers are
used in memory to match an order's fees to its line, and are never stored, logged or emailed. The
Finance and Accounting role carries no buyer name or address, and none is read.

Pure functions apart from events(), which only reads.
"""
from datetime import datetime, timezone

import amazon_spapi as S

API = '/finances/v0/financialEvents'
OP = 'listFinancialEvents'
PAGE = 100

SHIPMENTS = 'ShipmentEventList'
REFUND_LISTS = ('RefundEventList', 'GuaranteeClaimEventList', 'ChargebackEventList')
# lists account_costs() turns into dollars; any other list Amazon sends is counted and named instead
_ACCOUNT_LISTS = ('ServiceFeeEventList', 'ProductAdsPaymentEventList', 'CouponPaymentEventList',
                  'SellerDealPaymentEventList', 'RemovalShipmentEventList', 'AdjustmentEventList')
# tax corrections: left out like every tax (Amazon collects and pays sales tax)
_TAX_LISTS = ('RetrochargeEventList', 'TaxWithholdingEventList')
_KNOWN = set(_ACCOUNT_LISTS) | set(REFUND_LISTS) | set(_TAX_LISTS) | {SHIPMENTS}


def _amt(c):
    """Dollars from an Amazon Currency object ({'CurrencyAmount': 1.5}) or a plain number."""
    if isinstance(c, dict):
        c = c.get('CurrencyAmount', c.get('currencyAmount', c.get('Amount')))
    try:
        return float(c or 0)
    except (TypeError, ValueError):
        return 0.0


def _is_tax(kind):
    return 'tax' in str(kind or '').lower()


def _when(stamp):
    """An Amazon time stamp as a UTC datetime, or None."""
    s = str(stamp or '').strip()
    if not s:
        return None
    try:
        dt = datetime.fromisoformat(s.replace('Z', '+00:00'))
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _inside(stamp, start, end):
    """True when the time stamp falls in [start, end); a missing bound is open. No stamp: True (the
    fetch window already bounds it)."""
    t = _when(stamp)
    if t is None:
        return True
    return (start is None or t >= start) and (end is None or t < end)


def _us(e):
    """An event of the Amazon.com marketplace (or one that names none): an Amazon.ca or Amazon.com.mx
    order shipped from US stock is booked in its own currency and is left out (Dec 3 2026)."""
    name = str(e.get('MarketplaceName') or '').strip().lower()
    return not name or name == 'amazon.com'


def _iso(dt):
    return dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def events(client, after, before, max_pages=800):
    """Every financial event Amazon posted in [after, before) (UTC datetimes; Amazon wants `before`
    at least 2 minutes in the past): ({list name: [event]}, problems). A page that fails ends the
    pull and is named in problems, and the caller must not treat the window as complete."""
    out, problems = {}, []
    params = {'PostedAfter': _iso(after), 'PostedBefore': _iso(before), 'MaxResultsPerPage': PAGE}
    for _ in range(int(max_pages)):
        try:
            body = client.call('GET', API, OP, params=params)
        except S.SpApiError as e:
            problems.append(f'finance events: {e}')
            return out, problems
        payload = body.get('payload') if isinstance(body.get('payload'), dict) else body
        for name, items in ((payload or {}).get('FinancialEvents') or {}).items():
            if isinstance(items, list) and items:
                out.setdefault(name, []).extend(x for x in items if isinstance(x, dict))
        token = (payload or {}).get('NextToken')
        if not token:
            return out, problems
        params = {'NextToken': token}
    problems.append('finance events: more pages than expected, the rest were not read')
    return out, problems


def item_money(item, adjustment=False):
    """One shipped item (or, adjustment=True, one refunded item): principal (the item price), other
    (shipping and gift wrap the buyer paid), fees (every Amazon fee), commission (the referral fee
    alone), chargeback (Amazon taking back the shipping or gift wrap the buyer paid it, on FBA orders),
    promo (the seller's promotions), qty. Taxes left out."""
    sfx = 'AdjustmentList' if adjustment else 'List'
    charges = item.get('ItemCharge' + sfx) or []
    fees = item.get('ItemFee' + sfx) or []
    promos = item.get('Promotion' + sfx) or []
    principal = other = fee = commission = chargeback = promo = 0.0
    for c in charges:
        kind = str(c.get('ChargeType') or '')
        if _is_tax(kind):
            continue
        if kind == 'Principal':
            principal += _amt(c.get('ChargeAmount'))
        else:
            other += _amt(c.get('ChargeAmount'))
    for f in fees:
        kind = str(f.get('FeeType') or '')
        if _is_tax(kind):
            continue
        fee += _amt(f.get('FeeAmount'))
        if kind == 'Commission':
            commission += _amt(f.get('FeeAmount'))
        if 'chargeback' in kind.lower():
            chargeback += _amt(f.get('FeeAmount'))
    for p in promos:
        promo += _amt(p.get('PromotionAmount'))
    try:
        qty = abs(int(item.get('QuantityShipped') or 0))
    except (TypeError, ValueError):
        qty = 0
    return {'principal': principal, 'other': other, 'fees': fee, 'commission': commission, 'chargeback': chargeback,
            'promo': promo, 'qty': qty}


def cost_fees(m):
    """Amazon's own fees on an item (the referral fee, FBA fulfilment, closing fees), as MRP counts them:
    shipping and gift wrap the buyer paid, and Amazon taking them back, pass through and are left out
    (Dec 3 2026: counting the shipping credit without its promotion made fees look about 14% low)."""
    return m['fees'] - m['chargeback']


def _event_level(e):
    """Fees Amazon books on the order or shipment instead of an item (rare for FBA); taxes and
    chargebacks left out like on the item."""
    total = 0.0
    for name in ('ShipmentFeeList', 'OrderFeeList'):
        total += sum(_amt(f.get('FeeAmount')) for f in e.get(name) or []
                     if not _is_tax(f.get('FeeType')) and 'chargeback' not in str(f.get('FeeType') or '').lower())
    return total


def shipped_lines(evs):
    """{(order id, seller SKU): {'qty', 'principal', 'fees'}} from the shipment events: what Amazon
    really charged on each order line it shipped. fees = Amazon's own fees (cost_fees). Held in
    memory only."""
    out = {}
    for e in evs.get(SHIPMENTS) or []:
        if not _us(e):
            continue
        order = str(e.get('AmazonOrderId') or '').strip()
        items = [it for it in e.get('ShipmentItemList') or [] if str(it.get('SellerSKU') or '').strip()]
        if not order or not items:
            continue
        extra = _event_level(e)
        shares = [max(1, item_money(it)['qty']) for it in items]
        for it, share in zip(items, shares):
            m = item_money(it)
            x = out.setdefault((order, str(it['SellerSKU']).strip()), {'qty': 0, 'principal': 0.0, 'fees': 0.0})
            x['qty'] += m['qty']
            x['principal'] += m['principal']
            x['fees'] += cost_fees(m) + extra * share / sum(shares)
    return out


def fee_model(evs):
    """{seller SKU: {'principal', 'commission', 'other', 'qty'}}: what each listing's shipped units
    really cost in fees, for estimating orders Amazon has not charged yet. The referral fee goes with
    the price (commission / principal), every other fee goes with the unit (other / qty)."""
    out = {}
    for e in evs.get(SHIPMENTS) or []:
        if not _us(e):
            continue
        for it in e.get('ShipmentItemList') or []:
            sku = str(it.get('SellerSKU') or '').strip()
            m = item_money(it)
            if not sku or m['qty'] <= 0:
                continue
            x = out.setdefault(sku, {'principal': 0.0, 'commission': 0.0, 'other': 0.0, 'qty': 0})
            x['principal'] += m['principal']
            x['commission'] += m['commission']
            x['other'] += cost_fees(m) - m['commission']
            x['qty'] += m['qty']
    return out


def refunds(evs, start=None, end=None):
    """{seller SKU: {'units', 'amount'}} for refunds (and A-to-z claims and chargebacks) posted in
    [start, end): amount = the money given back less the fees Amazon returned (negative)."""
    out = {}
    for name in REFUND_LISTS:
        for e in evs.get(name) or []:
            if not _inside(e.get('PostedDate'), start, end) or not _us(e):
                continue
            for it in e.get('ShipmentItemAdjustmentList') or []:
                sku = str(it.get('SellerSKU') or '').strip()
                if not sku:
                    continue
                m = item_money(it, adjustment=True)
                x = out.setdefault(sku, {'units': 0, 'amount': 0.0})
                x['units'] += m['qty']
                x['amount'] += m['principal'] + m['other'] + m['fees'] + m['promo']
    return out


def _service_label(kind):
    k = str(kind or '').lower()
    if 'storage' in k:
        return 'FBA storage'
    if 'inbound' in k or 'transportation' in k or 'placement' in k:
        return 'Inbound shipping and placement'
    if 'subscription' in k:
        return 'Seller subscription'
    if 'return' in k:
        return 'Returns processing'                 # FBACustomerReturnPerUnitFee: Amazon's fee per returned unit
    if 'removal' in k or 'disposal' in k:
        return 'Removals and disposals'
    return 'Other Amazon service fees'


def account_costs(evs, start=None, end=None):
    """({label: dollars}, {list name: events not counted}) for money no listing carries: storage,
    inbound shipping, the seller subscription, ads Amazon billed, coupons, deals, removals and
    reimbursements. Service fees carry no date, so the window the events were read in decides."""
    out, skipped = {}, {}

    def add(label, v):
        if v:
            out[label] = out.get(label, 0.0) + v
    for e in evs.get('ServiceFeeEventList') or []:
        for f in e.get('FeeList') or []:
            if not _is_tax(f.get('FeeType')):
                add(_service_label(f.get('FeeType')), _amt(f.get('FeeAmount')))
    for e in evs.get('ProductAdsPaymentEventList') or []:
        if not _inside(e.get('postedDate') or e.get('PostedDate'), start, end):
            continue
        v = _amt(e.get('baseValue')) if e.get('baseValue') is not None else _amt(e.get('transactionValue'))
        kind = str(e.get('transactionType') or '').lower()
        if kind == 'charge' and v > 0:
            v = -v
        elif 'refund' in kind and v < 0:
            v = -v
        add('Ads billed by Amazon', v)
    for e in evs.get('CouponPaymentEventList') or []:
        if _inside(e.get('PostedDate'), start, end):
            add('Coupons', _amt(e.get('TotalAmount')))
    for e in evs.get('SellerDealPaymentEventList') or []:
        if _inside(e.get('postedDate') or e.get('PostedDate'), start, end):
            add('Deals', _amt(e.get('totalAmount') or e.get('TotalAmount')))
    for e in evs.get('RemovalShipmentEventList') or []:
        if _inside(e.get('PostedDate'), start, end):
            add('Removals and disposals', sum(_amt(i.get('FeeAmount')) for i in e.get('RemovalShipmentItemList') or []))
    for e in evs.get('AdjustmentEventList') or []:
        if _inside(e.get('PostedDate'), start, end):
            add('Reimbursements and adjustments', _amt(e.get('AdjustmentAmount')))
    for name, items in evs.items():
        if name not in _KNOWN and items:
            skipped[name] = len(items)
    return {k: round(v, 2) for k, v in out.items()}, skipped


def fee_kinds(evs):
    """{'units', 'fees': {FeeType: dollars}, 'charges': {ChargeType: dollars}, 'promotions': dollars} over
    every shipped item: what each kind of Amazon money comes to, for checking the fee rules."""
    out = {'units': 0, 'fees': {}, 'charges': {}, 'promotions': 0.0}
    for e in evs.get(SHIPMENTS) or []:
        for it in e.get('ShipmentItemList') or []:
            try:
                out['units'] += abs(int(it.get('QuantityShipped') or 0))
            except (TypeError, ValueError):
                pass
            for f in it.get('ItemFeeList') or []:
                k = str(f.get('FeeType') or '?')
                out['fees'][k] = round(out['fees'].get(k, 0.0) + _amt(f.get('FeeAmount')), 2)
            for c in it.get('ItemChargeList') or []:
                k = str(c.get('ChargeType') or '?')
                out['charges'][k] = round(out['charges'].get(k, 0.0) + _amt(c.get('ChargeAmount')), 2)
            out['promotions'] = round(out['promotions'] + sum(_amt(p.get('PromotionAmount'))
                                                              for p in it.get('PromotionList') or []), 2)
    return out


def service_fee_kinds(evs):
    """{FeeType: dollars} of the service fees in these events (no date of their own), for checking."""
    out = {}
    for e in evs.get('ServiceFeeEventList') or []:
        for f in e.get('FeeList') or []:
            k = str(f.get('FeeType') or '?')
            out[k] = round(out.get(k, 0.0) + _amt(f.get('FeeAmount')), 2)
    return out

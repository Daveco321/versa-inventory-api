"""
amazon_inbound.py: Amazon FBA shipments through the Fulfillment Inbound API v2024-03-20
(Amazon's "Send to Amazon" as an API), for Transcal cartons the agent planned.

David's rule (Nov 23 2026): the agent may set up an UNCONFIRMED draft before asking him, so his
email shows the real Amazon warehouses, the placement fee and the UPS cost. Nothing is confirmed,
charged or sent until he replies YES.

David's rule (Dec 1 2026): "the agent MUST make sure that we use UPS only, and that there are $0
in placement fees". Amazon's free placement ("Amazon-optimized splits", usually 5 warehouses) needs
5 or more identical cartons of every carton type, so a plan that breaks that is never sent to
Amazon, only a $0 placement option is ever taken, and only Amazon's partnered UPS quotes are used.
When Amazon offers no such option the draft is cancelled and RuleError says why.
The one exception (David, same day): cartons Transcal has fewer than 5 of go in a separate
LEFTOVER draft (free_only=False) that may pay a placement fee; it takes the cheapest total
(placement fee + UPS), still UPS only, so the fees stay apart from the $0 shipment.

    create_draft(client, name, source_address, cartons, box_spec, ready_start, min_identical=5,
                 free_only=True)
        createInboundPlan -> packing option -> box contents -> the $0 placement option (or, for
        leftovers, the cheapest total) -> UPS partnered small-parcel quotes. Returns a JSON-safe
        draft with kind 'free' or 'leftovers'; confirms NOTHING.
    confirm_draft(client, draft)
        confirmPlacementOption -> confirmTransportationOptions -> FBA shipment ids -> box labels.
    cancel_draft(client, inbound_plan_id)
    ticket_shipments(draft, confirmed=None) -> [amazon_pick_ticket.Shipment] for the Transcal ticket
    packing_list_csv(confirmed_shipment) -> CSV bytes (which SKUs go in which labelled box) or None

Every Amazon step is asynchronous (an operationId to poll). A failed step raises InboundError
naming the step and Amazon's own problem text, so the email can say exactly what went wrong.
Written to Amazon's v2024-03-20 reference; the first live drafts are checked by hand.
"""
import csv
import io
import re
import time
from datetime import datetime, timedelta, timezone

import amazon_skus as K
from amazon_pick_ticket import Address, Carton, Shipment

API = '/inbound/fba/2024-03-20'
LABELS_V0 = '/fba/inbound/v0/shipments/{}/labels'
PARTNERED = 'AMAZON_PARTNERED_CARRIER'
SMALL_PARCEL = 'GROUND_SMALL_PARCEL'
BOX_CONTENT = 'BOX_CONTENT_PROVIDED'
DEFAULT_PAGE_TYPE = 'PackageLabel_Thermal'      # thermal labels, works with partnered UPS


class InboundError(Exception):
    rule = False

    def __init__(self, step, message):
        self.step = step
        self.message = str(message)[:600]
        super().__init__(f'{step}: {self.message}')


class RuleError(InboundError):
    """Amazon (or the plan) cannot meet David's shipping rules: $0 placement, UPS only."""
    rule = True


class RefusedSkus(InboundError):
    """Amazon would not take these seller SKUs into a plan (for example a listing that is closed,
    not just out of stock). The agent leaves their cartons out and asks again. high_supply: the
    refusal was FBA_INB_0128 ("You already have high days of supply for this ASIN"), which may
    not say which product; the agent then leaves out the one with the most days of supply."""

    def __init__(self, step, message, skus, high_supply=False):
        super().__init__(step, message)
        self.skus = list(skus)
        self.high_supply = bool(high_supply)


class ConfirmedNoFiles(InboundError):
    """Amazon confirmed the placement and UPS, then a later step (FBA id, box list, labels)
    failed: the shipments exist at Amazon and only their files are missing. confirm_draft can be
    called again: it never confirms a step twice (Dec 1 2026: the first YES confirmed, then the
    label download was refused)."""
    confirmed = True


HIGH_SUPPLY = 'FBA_INB_0128'


def refused_skus(text, mskus):
    """Our seller SKUs that an Amazon error names, matched whole ('X-M' never matches 'X-MT')."""
    text = str(text or '')
    return sorted(m for m in set(mskus) if m and re.search(r'(?<![A-Za-z0-9-])' + re.escape(m) + r'(?![A-Za-z0-9-])', text))


FREE = 0.004                         # a placement fee at or under this is $0


def is_ups(carrier):
    """True for Amazon's partnered UPS (alpha code UPSN, or a name like 'UPS' / 'United Parcel Service')."""
    if isinstance(carrier, dict):
        code = str(carrier.get('alphaCode') or '').upper()
        if code.startswith('UPS'):
            return True
        carrier = carrier.get('name')
    name = str(carrier or '').upper()
    return 'UPS' in re.findall(r'[A-Z]+', name) or 'UNITED PARCEL' in name


# FC street addresses read off real FBA box labels (Jul-Sep 2026 tickets). Amazon's own address
# for a partnered-UPS shipment can be empty or not the real dock before confirmation, so a known
# label address wins; a new FC falls back to what Amazon returns.
KNOWN_FC = {
    'SWF2': ('557 Tuckahoe Road', 'Yonkers', 'NY', '10710'),
    'RDU2': ('2150 US HWY 70 Business West', 'Smithfield', 'NC', '27577'),
    'LGB8': ('1568 N Linden Ave', 'Rialto', 'CA', '92376'),
    'FWA4': ('9798 Smith Road', 'Fort Wayne', 'IN', '46809'),
    'PSP3': ('20821 Krameria Avenue', 'March Air Reserve Base', 'CA', '92518'),
    'ONT8': ('24300 Nandina Ave', 'Moreno Valley', 'CA', '92551'),
    'AVP1': ('550 Oak Ridge Road', 'Hazle Township', 'PA', '18202'),
    'FTW1': ('33333 Lyndon B Johnson Fwy', 'Dallas', 'TX', '75241'),
    'LAX9': ('11263 Oleander Ave', 'Fontana', 'CA', '92337'),
    'VGT2': ('6401 Howdy Wells Ave', 'Las Vegas', 'NV', '89115'),
    'GYR2': ('17341 W Minnezona Ave', 'Goodyear', 'AZ', '85395'),
    'PSC2': ('1351 S Road 40 E', 'Pasco', 'WA', '99301'),
    'IND9': ('1151 S Graham Rd', 'Greenwood', 'IN', '46143'),
    'MDW2': ('250 Emerald Dr', 'Joliet', 'IL', '60433'),
    'ABQ2': ('6251 Pioneer Trail NW', 'Los Lunas', 'NM', '87031'),
}


def fc_address(fc, amazon_address=None):
    """(address dict, source): a label-verified address when the FC is known, else Amazon's,
    else a placeholder that points Transcal at the box labels."""
    known = KNOWN_FC.get(str(fc or '').upper())
    if known:
        return {'line1': known[0], 'line2': '', 'city': known[1], 'state': known[2], 'zip': known[3]}, 'label-verified'
    a = amazon_address or {}
    addr = {'line1': a.get('addressLine1') or '', 'line2': a.get('addressLine2') or '',
            'city': a.get('city') or '', 'state': a.get('stateOrProvinceCode') or '',
            'zip': str(a.get('postalCode') or '')}
    if addr['line1'] and addr['city'] and addr['state'] and addr['zip']:
        return addr, 'amazon'
    return {'line1': f'Amazon {fc} (address on the box labels)', 'line2': '', 'city': 'See box labels',
            'state': 'NA', 'zip': '00000'}, 'missing'


# ── plumbing ─────────────────────────────────────────────────────────────────
def _sleep_clock(client):
    return getattr(client, '_sleep', time.sleep), getattr(client, '_clock', time.monotonic)


def _problem_text(p):
    """'CODE: message [details]' for one Amazon operation problem. The details often name the
    SKU or ASIN a problem is about, which the agent needs to leave the right cartons out."""
    text = f"{p.get('code')}: {p.get('message')}"
    details = p.get('details')
    return f'{text} [{details}]' if details else text


def wait(client, operation_id, step, timeout=600.0, poll=2.0):
    """Poll an async operation. Returns its WARNING problems; raises on FAILED or timeout."""
    sleep, clock = _sleep_clock(client)
    deadline = clock() + timeout
    while True:
        op = client.call('GET', f'{API}/operations/{operation_id}', 'getInboundOperationStatus')
        status = str(op.get('operationStatus') or '')
        problems = op.get('operationProblems') or []
        if status == 'SUCCESS':
            return [_problem_text(p) for p in problems]
        if status == 'FAILED':
            text = '; '.join(_problem_text(p) for p in problems) or 'Amazon gave no reason'
            raise InboundError(step, text)
        if clock() >= deadline:
            raise InboundError(step, 'Amazon did not finish in time')
        sleep(poll)


def _post_and_wait(client, path, op, step, body=None, method='POST'):
    r = client.call(method, path, op, body=body)
    op_id = r.get('operationId')
    if not op_id:
        raise InboundError(step, 'Amazon returned no operation id')
    return r, wait(client, op_id, step)


def _paged(client, path, op, key, page_size, params=None, max_pages=100):
    out, token = [], None
    for _ in range(max_pages):
        q = dict(params or {})
        q['pageSize'] = page_size
        if token:
            q['paginationToken'] = token
        body = client.call('GET', path, op, params=q)
        out.extend(body.get(key) or [])
        token = (body.get('pagination') or {}).get('nextToken')
        if not token:
            return out
    return out


def _net_fee(option):
    """Fees minus discounts, in the option's currency (Amazon Incentive objects)."""
    total = 0.0
    for inc in (option.get('fees') or []) + (option.get('discounts') or []):
        amt = float(((inc.get('value') or {}).get('amount')) or 0)
        total += -amt if str(inc.get('type') or '').upper() == 'DISCOUNT' else amt
    return round(total, 2)


def _currency(option):
    for inc in (option.get('fees') or []) + (option.get('discounts') or []):
        code = (inc.get('value') or {}).get('code')
        if code:
            return code
    return 'USD'


def ready_window_start(now=None, days_ahead=1):
    """Next business day at 16:00 UTC (morning in California), Amazon's yyyy-MM-ddTHH:mmZ."""
    d = (now or datetime.now(timezone.utc)) + timedelta(days=days_ahead)
    while d.weekday() >= 5:
        d += timedelta(days=1)
    return d.replace(hour=16, minute=0, second=0, microsecond=0).strftime('%Y-%m-%dT%H:%MZ')


# ── owners (US: never AMAZON) ────────────────────────────────────────────────
_NO_PREP = ('ITEM_NO_PREP', 'NONE')
_OWNER_PROBLEM = re.compile(r'(?:^|[\s:;(])([^\s:;(][^:;()]*?) requires (prepOwner|labelOwner) but (\w+) was assigned\.?'
                            r'\s*Accepted values:\s*\[([A-Z_,\s]*)\]')
OWNER_RETRIES = 12


def owners_for(client, mskus, label_default='NONE', categories=None):
    """{msku: (labelOwner, prepOwner)} from Amazon's prep details.
    Prep: every AM SKU leaves Transcal already prepped, labelled and ready to ship (David, Nov 30
    2026), so prep is SELLER unless Amazon says the item needs no prep at all. Shirts come back
    as FC_PROVIDED with no prep type listed, and Amazon still wants an owner for those.
    Labels: Versa ships manufacturer barcodes (no FNSKU sticker, David Aug 2026), so labels are
    NONE unless Amazon asks for a seller label. Amazon's own constraints always win."""
    out = {}
    mskus = list(dict.fromkeys(mskus))
    for i in range(0, len(mskus), 100):
        chunk = mskus[i:i + 100]
        body = client.call('GET', f'{API}/items/prepDetails', 'listPrepDetails',
                           params={'marketplaceId': client.config.marketplace_id, 'mskus': chunk})
        for d in body.get('mskuPrepDetails') or []:
            raw = list(d.get('prepTypes') or [])
            category = str(d.get('prepCategory') or '').upper()
            if categories is not None and category:
                categories[str(d.get('msku'))] = category          # the packing list's "Prep type"
            no_prep = (raw and all(t in _NO_PREP for t in raw)) or (not raw and category == 'NONE')
            prep = 'NONE' if no_prep else 'SELLER'
            prep = {'NONE_ONLY': 'NONE', 'SELLER_ONLY': 'SELLER', 'AMAZON_ONLY': 'AMAZON'}.get(
                d.get('prepOwnerConstraint'), prep)
            label = {'NONE_ONLY': 'NONE', 'SELLER_ONLY': 'SELLER', 'AMAZON_ONLY': 'AMAZON'}.get(
                d.get('labelOwnerConstraint'), label_default)
            out[str(d.get('msku'))] = (label, prep)
    for m in mskus:
        out.setdefault(m, (label_default, 'SELLER'))
    return out


def _fix_owners(owners, message):
    """Amazon refused an owner and said which values it takes ("X requires prepOwner but NONE was
    assigned. Accepted values: [AMAZON, SELLER]"). Take SELLER when it is allowed (the units leave
    ready and labelled), else NONE, AMAZON only when it is the one choice. Returns what changed."""
    changed = []
    for sku, field, _given, accepted in _OWNER_PROBLEM.findall(str(message or '')):
        sku = sku.strip()
        m = sku if sku in owners else next((k for k in owners if K.norm_sku(k) == K.norm_sku(sku)), None)
        ok = [a.strip() for a in accepted.split(',') if a.strip()]
        if m is None or not ok:
            continue
        pick = 'SELLER' if 'SELLER' in ok else ('NONE' if 'NONE' in ok else ok[0])
        label, prep = owners[m]
        new = (pick, prep) if field == 'labelOwner' else (label, pick)
        if new != owners[m]:
            owners[m] = new
            changed.append(m)
    return changed


# ── the draft ────────────────────────────────────────────────────────────────
MAX_PLACEMENTS_PRICED = 4          # Amazon usually offers 1 to 3 placement options; UPS is priced for each


def _spec_of(box_spec):
    """box_spec is one {'length','width','height','weight_lb'} for every carton, or a function
    warehouse SKU -> that dict (USPA PC cartons are bigger than the shirts' 24x18x9)."""
    if callable(box_spec):
        return box_spec
    return lambda _sku: box_spec


def _carton_groups(cartons, spec_of=None):
    """Identical cartons (same contents and same box) grouped: [(contents, count, spec, warehouse SKU)]."""
    spec_of = spec_of or (lambda _sku: None)
    groups = []
    for c in cartons:
        spec = spec_of(c.warehouse_sku)
        for g in groups:
            if g[0] == c.contents and g[2] == spec:
                g[1] += 1
                break
        else:
            groups.append([dict(c.contents), 1, spec, c.warehouse_sku])
    return groups


def _quote(option):
    return float((((option.get('quote') or {}).get('cost') or {}).get('amount')) or 0)


def _assign(cartons, shipment_items):
    """Give each carton to the shipment whose items cover it. Amazon places whole boxes, so the
    shipments' item totals are sums of our boxes; a carton that fits nowhere means Amazon split
    the boxes differently and the draft cannot be trusted."""
    left = {sid: dict(items) for sid, items in shipment_items.items()}
    placed = {sid: [] for sid in shipment_items}
    order = sorted(cartons, key=lambda c: (-len(c.contents), c.warehouse_sku))
    for c in order:
        for sid in placed:
            if all(left[sid].get(m, 0) >= q for m, q in c.contents.items()):
                for m, q in c.contents.items():
                    left[sid][m] -= q
                placed[sid].append(c)
                break
        else:
            raise InboundError('placement', f'Amazon did not place a whole carton of {c.warehouse_sku}')
    extra = {sid: {m: q for m, q in v.items() if q} for sid, v in left.items()}
    if any(extra.values()):
        raise InboundError('placement', f'Amazon placed units outside the planned cartons: {extra}')
    return placed


def short_types(cartons, minimum):
    """'AMZZSU901SLS size M (2)' for each carton type with fewer than `minimum` identical cartons."""
    out = []
    for contents, n, _spec, wh in _carton_groups(cartons):
        if n < minimum:
            what = K.base_of(wh) + (f' size {K.show_size(K.split_sku(next(iter(contents))).size)}'
                                    if len(contents) == 1 else ' prepack')
            out.append(f'{what} ({n})')
    return out


def create_draft(client, name, source_address, cartons, box_spec, ready_start, label_default='NONE', min_identical=5,
                 free_only=True, asins=None):
    """Set up an UNCONFIRMED inbound plan for these cartons and price it. Confirms nothing.
    source_address: Amazon AddressInput dict (Transcal). box_spec: {'length','width','height',
    'weight_lb'} for a 36-pc carton, or a function warehouse SKU -> that dict.
    free_only (the main shipment): only a $0 placement option is taken (Amazon's free split,
    David Dec 1 2026); when Amazon offers several, the cheapest UPS wins. free_only=False (the
    leftovers, fewer than 5 cartons at Transcal): every offered option is priced and the
    cheapest total (placement fee + UPS) wins. A carton type with fewer than min_identical
    identical cartons stops the plan before Amazon is asked. asins: {seller SKU: ASIN}, so a
    refusal that names an ASIN still says which cartons to leave out (RefusedSkus).
    Returns a JSON-safe draft dict."""
    spec_of = _spec_of(box_spec)
    if not cartons:
        raise InboundError('plan', 'no cartons')
    short = short_types(cartons, max(1, int(min_identical or 1)))
    if short:
        raise RuleError('plan', f'every carton type needs at least {min_identical} identical cartons for a $0 '
                                f'placement fee, and these have fewer: {", ".join(short)}')
    units = {}
    for c in cartons:
        for m, q in c.contents.items():
            units[m] = units.get(m, 0) + q
    categories = {}
    owners = owners_for(client, list(units), label_default, categories)
    warnings = []

    for attempt in range(OWNER_RETRIES + 1):
        items = [{'msku': m, 'quantity': q, 'labelOwner': owners[m][0], 'prepOwner': owners[m][1]}
                 for m, q in sorted(units.items())]
        try:
            r, w = _post_and_wait(client, f'{API}/inboundPlans', 'createInboundPlan', 'create the plan', body={
                'destinationMarketplaces': [client.config.marketplace_id], 'sourceAddress': source_address,
                'items': items, 'name': str(name)[:40]})
            break
        except Exception as e:                  # Amazon names an item whose owner it will not take: fix, retry
            if attempt < OWNER_RETRIES and _fix_owners(owners, str(e)):
                continue
            text = str(e)
            named = refused_skus(text, units)
            if not named and asins:             # a refusal that names the ASIN instead of the SKU
                named = sorted(m for m in units if asins.get(m) and refused_skus(text, [asins[m]]))
            if named or HIGH_SUPPLY in text:    # Amazon will not take these at all: the caller drops them
                raise RefusedSkus('create the plan', getattr(e, 'message', text), named,
                                  high_supply=HIGH_SUPPLY in text) from e
            raise
    warnings += w
    plan_id = r.get('inboundPlanId')
    draft = {'inbound_plan_id': plan_id, 'name': str(name)[:40], 'warnings': warnings,
             'kind': 'free' if free_only else 'leftovers', 'prep_types': categories,
             'owners': {m: list(v) for m, v in owners.items()},
             'box_spec': dict(box_spec) if not callable(box_spec) else None}
    try:
        _, w = _post_and_wait(client, f'{API}/inboundPlans/{plan_id}/packingOptions',
                              'generatePackingOptions', 'packing options')
        warnings += w
        options = _paged(client, f'{API}/inboundPlans/{plan_id}/packingOptions', 'listPackingOptions',
                         'packingOptions', 20)
        usable = [o for o in options if o.get('status') == 'OFFERED' and _packs_by_box_content(o)]
        if not usable:
            raise InboundError('packing options', 'Amazon offered no packing option with box contents and UPS')
        packing = sorted(usable, key=_net_fee)[0]
        draft['packing_option_id'] = packing['packingOptionId']
        _, w = _post_and_wait(client, f"{API}/inboundPlans/{plan_id}/packingOptions/{packing['packingOptionId']}/confirmation",
                              'confirmPackingOption', 'packing option')
        warnings += w

        groups = {}
        for gid in packing.get('packingGroups') or []:
            rows = _paged(client, f'{API}/inboundPlans/{plan_id}/packingGroups/{gid}/items',
                          'listPackingGroupItems', 'items', 100)
            groups[gid] = {str(x.get('msku')) for x in rows}
        packings, box_names = [], {}
        for gid, mskus in groups.items():
            mine = [c for c in cartons if set(c.contents) <= mskus]
            if mine:
                grouped = _carton_groups(mine, spec_of)
                n_box = 0
                for _contents, n, _spec, wh in grouped:           # Amazon names boxes 'P1 - B1', 'P1 - B2', ...
                    for _ in range(n):
                        n_box += 1
                        box_names[f'P{len(packings) + 1} - B{n_box}'] = K.base_of(wh)
                packings.append({'packingGroupId': gid, 'boxes': [
                    {'contentInformationSource': BOX_CONTENT,
                     'dimensions': {'length': spec['length'], 'width': spec['width'],
                                    'height': spec['height'], 'unitOfMeasurement': 'IN'},
                     'weight': {'unit': 'LB', 'value': spec['weight_lb']},
                     'quantity': n,
                     'items': [{'msku': m, 'quantity': q, 'labelOwner': owners[m][0], 'prepOwner': owners[m][1]}
                               for m, q in sorted(contents.items())]}
                    for contents, n, spec, _wh in grouped]})
        draft['box_names'] = box_names
        boxed = sum(b['quantity'] for p in packings for b in p['boxes'])
        if boxed != len(cartons):
            raise InboundError('box contents', 'Amazon split one carton\'s sizes across packing groups')
        _, w = _post_and_wait(client, f'{API}/inboundPlans/{plan_id}/packingInformation',
                              'setPackingInformation', 'box contents', body={'packageGroupings': packings})
        warnings += w

        _, w = _post_and_wait(client, f'{API}/inboundPlans/{plan_id}/placementOptions',
                              'generatePlacementOptions', 'placement options')
        warnings += w
        options = _paged(client, f'{API}/inboundPlans/{plan_id}/placementOptions', 'listPlacementOptions',
                         'placementOptions', 20)
        offered = [o for o in options if o.get('status') == 'OFFERED' and o.get('shipmentIds')]
        if not offered:
            raise InboundError('placement options', 'Amazon offered no placement option')
        draft['placement_offers'] = sorted(({'shipments': len(o['shipmentIds']), 'fee': _net_fee(o)} for o in offered),
                                           key=lambda x: (x['fee'], -x['shipments']))
        if free_only:
            free = [o for o in offered if _net_fee(o) <= FREE]      # $0 placement only (David, Dec 1 2026)
            if not free:
                cheapest = draft['placement_offers'][0]
                raise RuleError('placement options',
                                f"Amazon offered no placement without a fee. The cheapest was ${cheapest['fee']:,.2f} "
                                f"for {cheapest['shipments']} warehouse{'' if cheapest['shipments'] == 1 else 's'}")
            offered = sorted(free, key=lambda o: -len(o['shipmentIds']))[:MAX_PLACEMENTS_PRICED]
        else:                                               # leftovers: the fee is expected, the total decides
            offered = sorted(offered, key=lambda o: (_net_fee(o), len(o['shipmentIds'])))[:MAX_PLACEMENTS_PRICED]
        choices, last_error = [], None
        for o in offered:                                   # UPS for every option priced: the cheapest total wins
            try:
                _, w = _post_and_wait(client, f'{API}/inboundPlans/{plan_id}/transportationOptions',
                                      'generateTransportationOptions', 'UPS quotes', body={
                                          'placementOptionId': o['placementOptionId'],
                                          'shipmentTransportationConfigurations': [
                                              {'shipmentId': sid, 'readyToShipWindow': {'start': ready_start}}
                                              for sid in o['shipmentIds']]})
                transport = _paged(client, f'{API}/inboundPlans/{plan_id}/transportationOptions',
                                   'listTransportationOptions', 'transportationOptions', 20,
                                   params={'placementOptionId': o['placementOptionId']})
                option_picks = _pick_transport(transport, o['shipmentIds'])
            except Exception as e:
                last_error = e
                continue
            warnings += [x for x in w if x not in warnings]
            ups = round(sum(_quote(option_picks[sid]) for sid in o['shipmentIds']), 2)
            choices.append({'option': o, 'picks': option_picks, 'fee': _net_fee(o), 'ups': ups})
        if not choices:
            raise last_error or RuleError('UPS quotes', 'Amazon offered no partnered UPS quote')
        best = min(choices, key=lambda c: (round(c['fee'] + c['ups'], 2), len(c['option']['shipmentIds'])))
        placement, picks = best['option'], best['picks']
        draft.update(placement_option_id=placement['placementOptionId'], placement_fee=best['fee'],
                     currency=_currency(placement))
        draft['placement_choices'] = [{'shipments': len(c['option']['shipmentIds']), 'fee': c['fee'], 'ups': c['ups'],
                                       'total': round(c['fee'] + c['ups'], 2), 'chosen': c is best} for c in choices]

        items_by_shipment, dest = {}, {}
        for sid in placement['shipmentIds']:
            rows = _paged(client, f'{API}/inboundPlans/{plan_id}/shipments/{sid}/items', 'listShipmentItems',
                          'items', 1000)
            items_by_shipment[sid] = {}
            for x in rows:
                m = str(x.get('msku'))
                items_by_shipment[sid][m] = items_by_shipment[sid].get(m, 0) + int(x.get('quantity') or 0)
            dest[sid] = (client.call('GET', f'{API}/inboundPlans/{plan_id}/shipments/{sid}', 'getShipment')
                         .get('destination') or {})
        placed = _assign(cartons, items_by_shipment)

        draft['shipments'] = []
        for i, sid in enumerate(placement['shipmentIds']):
            d = dest[sid]
            t = picks[sid]
            fc = str(d.get('warehouseId') or f'FC{i + 1}').upper()
            addr, source = fc_address(fc, d.get('address'))
            draft['shipments'].append({
                'shipment_id': sid, 'fc': fc, 'address': addr, 'address_source': source,
                'cartons': [[c.warehouse_sku, c.contents] for c in placed[sid]],
                'transport_option_id': t['transportationOptionId'],
                'carrier': ((t.get('carrier') or {}).get('name') or 'UPS'),
                'shipping_cost': float((((t.get('quote') or {}).get('cost') or {}).get('amount')) or 0)})
        draft['shipping_cost'] = round(sum(s['shipping_cost'] for s in draft['shipments']), 2)
        draft['warnings'] = warnings
        return draft
    except Exception:
        try:
            cancel_draft(client, plan_id)        # never leave a half-built plan sitting in Seller Central
        except Exception:
            pass
        raise


def _packs_by_box_content(option):
    for conf in option.get('supportedConfigurations') or []:
        if BOX_CONTENT not in (conf.get('boxPackingMethods') or []):
            continue
        for req in conf.get('shippingRequirements') or []:
            if req.get('solution') == PARTNERED and SMALL_PARCEL in (req.get('modes') or []):
                return True
    for s in option.get('supportedShippingConfigurations') or []:         # older field, same meaning
        if s.get('shippingSolution') == PARTNERED and s.get('shippingMode') == SMALL_PARCEL:
            return True
    return not option.get('supportedConfigurations')


def _pick_transport(options, shipment_ids):
    """Cheapest partnered UPS small-parcel quote per shipment (UPS only: David, Dec 1 2026; one
    carrier for all the shipments: Amazon's rule)."""
    by_ship = {}
    for o in options:
        if o.get('shippingSolution') != PARTNERED or o.get('shippingMode') != SMALL_PARCEL:
            continue
        if o.get('preconditions') or not is_ups(o.get('carrier')):
            continue
        by_ship.setdefault(o.get('shipmentId'), []).append(o)
    carriers = None
    for sid in shipment_ids:
        names = {((o.get('carrier') or {}).get('alphaCode') or (o.get('carrier') or {}).get('name')) for o in by_ship.get(sid, [])}
        carriers = names if carriers is None else carriers & names
    if not carriers:
        raise RuleError('UPS quotes', 'Amazon offered no partnered UPS quote for every warehouse')
    carrier = sorted(carriers)[0]
    picks = {}
    for sid in shipment_ids:
        mine = [o for o in by_ship[sid]
                if ((o.get('carrier') or {}).get('alphaCode') or (o.get('carrier') or {}).get('name')) == carrier]
        picks[sid] = sorted(mine, key=lambda o: float((((o.get('quote') or {}).get('cost') or {}).get('amount')) or 0))[0]
    return picks


# ── checking a draft against Amazon, read-only ──────────────────────────────
def _expired(stamp, now):
    """True when an Amazon ISO time ('2026-12-02T18:19:46Z', '...46.123Z') is past."""
    if not stamp:
        return False
    try:
        t = datetime.strptime(str(stamp)[:19], '%Y-%m-%dT%H:%M:%S').replace(tzinfo=timezone.utc)
    except ValueError:
        return False
    return t <= now


def verify_draft(client, draft, now=None):
    """What Amazon holds for an unconfirmed draft right now, read-only (David, Dec 1 2026: "make
    sure there are actually no placement fees ... also make sure the pick ticket is accurate").
    Checks the chosen placement option (still offered, not expired, $0 for the main shipment),
    each shipment's items against the cartons the pick ticket holds, and each UPS quote (still
    there, UPS, not expired). Returns {'kind', 'placement', 'shipments', 'transport', 'problems'};
    an empty problems list means confirming now ships exactly what David approved."""
    now = now or datetime.now(timezone.utc)
    plan_id = draft['inbound_plan_id']
    kind = draft.get('kind') or 'free'
    out = {'inbound_plan_id': plan_id, 'kind': kind, 'plan_status': None, 'placement': None, 'shipments': [],
           'transport': [], 'problems': []}
    problems = out['problems']
    out['plan_status'] = str(client.call('GET', f'{API}/inboundPlans/{plan_id}', 'getInboundPlan').get('status') or '')
    if out['plan_status'] and out['plan_status'] != 'ACTIVE':
        problems.append(f"the plan is {out['plan_status']} at Amazon")
    options = _paged(client, f'{API}/inboundPlans/{plan_id}/placementOptions', 'listPlacementOptions',
                     'placementOptions', 20)
    mine = next((o for o in options if o.get('placementOptionId') == draft.get('placement_option_id')), None)
    if mine is None:
        problems.append('Amazon no longer lists the placement option this proposal chose')
    else:
        fee = _net_fee(mine)
        out['placement'] = {'status': mine.get('status'), 'fee': fee, 'shipments': len(mine.get('shipmentIds') or []),
                            'expiration': mine.get('expiration'),
                            'others': [{'fee': _net_fee(o), 'shipments': len(o.get('shipmentIds') or []),
                                        'status': o.get('status')} for o in options if o is not mine]}
        if kind != 'leftovers' and fee > FREE:
            problems.append(f'the placement fee is ${fee:,.2f}, not $0')
        if str(mine.get('status') or '') not in ('OFFERED', 'ACCEPTED'):
            problems.append(f"the placement option is {mine.get('status')}")
        if _expired(mine.get('expiration'), now):
            problems.append(f"the placement offer expired at {mine.get('expiration')}")
        if sorted(mine.get('shipmentIds') or []) != sorted(s['shipment_id'] for s in draft['shipments']):
            problems.append('the placement option no longer has the same shipments')
    for s in draft['shipments']:
        rows = _paged(client, f"{API}/inboundPlans/{plan_id}/shipments/{s['shipment_id']}/items", 'listShipmentItems',
                      'items', 1000)
        live, ours = {}, {}
        for x in rows:
            m = str(x.get('msku'))
            live[m] = live.get(m, 0) + int(x.get('quantity') or 0)
        for _wh, contents in s['cartons']:
            for m, q in contents.items():
                ours[m] = ours.get(m, 0) + int(q)
        info = _shipment(client, plan_id, s['shipment_id'])
        out['shipments'].append({'shipment_id': s['shipment_id'], 'fc': s['fc'], 'cartons': len(s['cartons']),
                                 'units': sum(ours.values()), 'amazon_units': sum(live.values()), 'matches': live == ours,
                                 'status': info.get('status'), 'fba_id': info.get('shipmentConfirmationId'),
                                 'ups_chosen': info.get('selectedTransportationOptionId')})
        if live != ours:
            diff = sorted(m for m in set(live) | set(ours) if live.get(m, 0) != ours.get(m, 0))
            problems.append(f"{s['fc']}: Amazon expects different units than the pick ticket for {', '.join(diff[:5])}")
    transport = _paged(client, f'{API}/inboundPlans/{plan_id}/transportationOptions', 'listTransportationOptions',
                       'transportationOptions', 20, params={'placementOptionId': draft.get('placement_option_id')})
    by_id = {o.get('transportationOptionId'): o for o in transport}
    for s in draft['shipments']:
        o = by_id.get(s.get('transport_option_id'))
        if o is None:
            problems.append(f"{s['fc']}: Amazon no longer has the UPS quote")
            continue
        quote = o.get('quote') or {}
        out['transport'].append({'fc': s['fc'], 'carrier': (o.get('carrier') or {}).get('name'),
                                 'solution': o.get('shippingSolution'), 'mode': o.get('shippingMode'),
                                 'cost': _quote(o), 'expiration': quote.get('expiration')})
        if not is_ups(o.get('carrier')) or o.get('shippingSolution') != PARTNERED:
            problems.append(f"{s['fc']}: the quote is not Amazon's partnered UPS")
        if _expired(quote.get('expiration'), now):
            problems.append(f"{s['fc']}: the UPS quote expired at {quote.get('expiration')}")
    return out


# ── after David's YES ────────────────────────────────────────────────────────
def _placement_status(client, plan_id, option_id):
    options = _paged(client, f'{API}/inboundPlans/{plan_id}/placementOptions', 'listPlacementOptions',
                     'placementOptions', 20)
    return str(next((o.get('status') for o in options if o.get('placementOptionId') == option_id), '') or '')


def _shipment(client, plan_id, shipment_id):
    return client.call('GET', f'{API}/inboundPlans/{plan_id}/shipments/{shipment_id}', 'getShipment')


def confirm_draft(client, draft, page_type=DEFAULT_PAGE_TYPE):
    """Confirm placement and UPS, then read the FBA shipment ids and download the box labels.
    A step Amazon already holds is not confirmed twice (placement ACCEPTED, a UPS choice on every
    shipment), so calling it again after ConfirmedNoFiles only reads the files.
    Returns {'shipments': [{'shipment_id', 'confirmation_id', 'fc', 'boxes', 'labels_pdf'}], 'warnings'}."""
    plan_id = draft['inbound_plan_id']
    warnings = []
    accepted = _placement_status(client, plan_id, draft['placement_option_id']) == 'ACCEPTED'
    if not accepted:
        _, w = _post_and_wait(client, f"{API}/inboundPlans/{plan_id}/placementOptions/{draft['placement_option_id']}/confirmation",
                              'confirmPlacementOption', 'confirm placement')
        warnings += w
    infos = {s['shipment_id']: _shipment(client, plan_id, s['shipment_id']) for s in draft['shipments']}
    if not all(i.get('selectedTransportationOptionId') for i in infos.values()):
        try:
            _, w = _post_and_wait(client, f'{API}/inboundPlans/{plan_id}/transportationOptions/confirmation',
                                  'confirmTransportationOptions', 'confirm UPS', body={'transportationSelections': [
                                      {'shipmentId': s['shipment_id'], 'transportationOptionId': s['transport_option_id']}
                                      for s in draft['shipments']]})
            warnings += w
        except Exception:
            if not accepted:
                raise
            # picked up after an earlier YES: Amazon may already hold the UPS choice; the files decide
        infos = {}
    try:                                    # confirmed at Amazon from here on: a failure only loses files
        out = []
        sleep, _clock = _sleep_clock(client)
        for s in draft['shipments']:
            info = infos.get(s['shipment_id']) or _shipment(client, plan_id, s['shipment_id'])
            conf = info.get('shipmentConfirmationId')
            if not conf:
                raise InboundError('shipment id', f"Amazon has not issued an FBA id for {s['fc']} yet")
            dest = info.get('destination') or {}
            fc = str(dest.get('warehouseId') or s['fc']).upper()
            addr, source = fc_address(fc, dest.get('address'))
            boxes = _paged(client, f"{API}/inboundPlans/{plan_id}/shipments/{s['shipment_id']}/boxes",
                           'listShipmentBoxes', 'boxes', 1000)
            n_boxes = sum(int(b.get('quantity') or 1) for b in boxes) or len(s['cartons'])
            box_list = _box_list(boxes)
            box_ids = [b['box_id'] for b in box_list if b['box_id']]
            pdf = _fetch_labels(client, conf, page_type, n_boxes, box_ids)
            # every box needs its FBA label AND its UPS label (Transcal prints both; Seller Central's
            # file has 2 pages a box): when the pages fall short, ask for Amazon's unified format
            ups_missing = 0 < pdf_pages(pdf) < 2 * n_boxes
            if ups_missing and page_type != UNIFIED_PAGE_TYPE:
                other = _fetch_labels(client, conf, UNIFIED_PAGE_TYPE, n_boxes, box_ids)
                if pdf_pages(other) >= 2 * n_boxes:
                    pdf, ups_missing = other, False
            fc_addr = addr
            printed = label_ship_to(pdf)        # the ticket takes the address printed on the labels
            if printed:
                addr, source = printed, 'label'
            out.append({'shipment_id': s['shipment_id'], 'confirmation_id': conf, 'fc': fc,
                        'address': addr, 'address_source': source, 'fc_address': fc_addr,
                        'boxes': n_boxes, 'labels_pdf': pdf,
                        'label_pages': pdf_pages(pdf), 'ups_labels_missing': ups_missing,
                        'name': info.get('name') or f"{draft.get('name', '')}-{fc}", 'workflow': plan_id,
                        'box_list': box_list})
            sleep(0.5)
        return {'shipments': out, 'warnings': warnings}
    except Exception as e:
        raise ConfirmedNoFiles(getattr(e, 'step', 'box labels'), getattr(e, 'message', None) or str(e)) from e


UNIFIED_PAGE_TYPE = 'PackageLabel_Thermal_Unified'


def _fetch_labels(client, conf, page_type, n_boxes, box_ids=None):
    """The box labels PDF for one FBA shipment. A shipment made with v2024-03-20 must name its
    boxes (Amazon: "Value null at 'cartonIdList'", Dec 1 2026): PackageLabelsToPrint = the box
    IDs listShipmentBoxes gives, in label order."""
    params = {'PageType': page_type, 'LabelType': 'UNIQUE', 'NumberOfPackages': n_boxes}
    if box_ids:
        params['PackageLabelsToPrint'] = ','.join(box_ids)
    labels = client.call('GET', LABELS_V0.format(conf), 'getLabels', params=params)
    url = ((labels.get('payload') or {}).get('DownloadURL'))
    if not url:
        raise InboundError('box labels', f'Amazon returned no label file for {conf}')
    return client.download_document({'url': url})          # the link lives 15 seconds: fetch at once


_CITY_LINE = re.compile(r'^(.+?),\s*([A-Za-z]{2})\s+(\d{5}(?:-\d{4})?)$')


def label_ship_to(pdf):
    """The SHIP TO address printed on the first FBA box label: where the boxes really go. For a
    warehouse Amazon routes "via UPS" it is not the warehouse's own address (Dec 1 2026: two of the
    five went to UPS addresses in other towns), and David's ticket rule is the label's address.
    {'line1','line2','city','state','zip','label_name'} or None."""
    try:
        import pymupdf
    except ImportError:
        try:
            import fitz as pymupdf
        except ImportError:
            return None
    try:
        doc = pymupdf.open(stream=pdf, filetype='pdf')
        lines = [x.strip() for x in doc[0].get_text().splitlines() if x.strip()]
    except Exception:
        return None
    if 'SHIP TO:' not in lines:
        return None
    rest = lines[lines.index('SHIP TO:') + 1:]
    if rest and rest[0].upper().startswith('FBA:'):
        rest = rest[1:]
    if len(rest) < 3:
        return None
    name, street = rest[0], []
    for x in rest[1:5]:
        m = _CITY_LINE.match(x)
        if m:
            if not street:
                return None
            return {'line1': street[0], 'line2': ' '.join(street[1:]), 'city': m.group(1).strip(),
                    'state': m.group(2).upper(), 'zip': m.group(3), 'label_name': name}
        street.append(x)
    return None


def pdf_pages(data):
    """Pages in a PDF, counted from its page objects (0 when they cannot be seen, e.g. packed in
    object streams). Seller Central's partnered-UPS label file has 2 a box: FBA label, UPS label."""
    return len(re.findall(rb'/Type\s*/Page(?![s\w])', data or b''))


def _box_list(boxes):
    """Amazon's boxes for one shipment (listShipmentBoxes), JSON-safe, in box-ID order: the order
    of the label pages. Each: {'box_id', 'quantity', 'items': [{'msku','asin','fnsku','quantity'}],
    'length', 'width', 'height', 'weight'}."""
    out = []
    for b in boxes or []:
        dims = b.get('dimensions') or {}
        out.append({'box_id': str(b.get('boxId') or ''), 'quantity': int(b.get('quantity') or 1),
                    'items': [{'msku': str(i.get('msku') or ''), 'asin': str(i.get('asin') or ''),
                               'fnsku': str(i.get('fnsku') or ''), 'quantity': int(i.get('quantity') or 0)}
                              for i in (b.get('items') or [])],
                    'length': dims.get('length'), 'width': dims.get('width'), 'height': dims.get('height'),
                    'weight': (b.get('weight') or {}).get('value')})
    out.sort(key=lambda b: b['box_id'])
    return out


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return ''
    return str(int(f)) if f == int(f) else f'{f:g}'


def packing_list_csv(shipment, titles=None, prep_types=None):
    """The packing list Transcal gets with every Amazon shipment, in the layout of the CSV Send to
    Amazon gives once a shipment is created (Workflow name, Shipment ID, Shipment name, Ship to,
    Boxes, SKUs, Units, then SKU | Title | ASIN | FNSKU | Condition | Prep type | Total units |
    Box n units, then the Box ID, weight and size rows): which Amazon SKUs go in which box, under
    the box IDs printed on the labels. Built only from Amazon's own box list, never guessed: a
    wrong guess would put labels on the wrong boxes. titles / prep_types: {seller SKU: text}.
    Returns CSV bytes, or None when Amazon did not return box IDs and contents."""
    boxes = shipment.get('box_list') or []
    if not boxes or any(not b.get('box_id') or not b.get('items') for b in boxes):
        return None
    cols = []
    for b in boxes:
        q = max(1, int(b.get('quantity') or 1))
        cols.append((b['box_id'] if q == 1 else f"{b['box_id']} x{q}", b, q))
    skus = {}
    for _name, b, _q in cols:
        for it in b['items']:
            row = skus.setdefault(it['msku'], {'asin': it.get('asin', ''), 'fnsku': it.get('fnsku', ''), 'per_box': {}})
            row['per_box'][_name] = row['per_box'].get(_name, 0) + int(it['quantity'])
    n_boxes = sum(q for _n, _b, q in cols)
    total = sum(q * sum(int(i['quantity']) for i in b['items']) for _n, b, q in cols)
    a = shipment.get('fc_address') or shipment.get('address') or {}     # the warehouse, as Seller Central's CSV
    ship_to = ', '.join(x for x in (str(a.get('city') or '').upper(), str(a.get('state') or '').upper()) if x)
    titles, prep_types = titles or {}, prep_types or {}
    buf = io.StringIO()
    w = csv.writer(buf, quoting=csv.QUOTE_ALL, lineterminator='\n')
    w.writerow(['Workflow name', shipment.get('workflow', '')])
    w.writerow(['Shipment ID', shipment.get('confirmation_id', '')])
    w.writerow(['Shipment name', shipment.get('name', '')])
    w.writerow(['Ship to', ship_to])
    w.writerow(['Boxes', n_boxes])
    w.writerow(['SKUs', len(skus)])
    w.writerow(['Units', total])
    w.writerow([])
    w.writerow([])
    w.writerow([])
    w.writerow([f'Individual units ({n_boxes} boxes)'])
    w.writerow(['SKU', 'Title', 'ASIN', 'FNSKU', 'Condition', 'Prep type', 'Total units']
               + [f'Box {i + 1} units' for i in range(len(cols))])
    for msku in sorted(skus):
        r = skus[msku]
        per = [r['per_box'].get(name, '') for name, _b, _q in cols]
        tot = sum(r['per_box'].get(name, 0) * q for name, _b, q in cols)
        w.writerow([msku, titles.get(msku, ''), r['asin'], r['fnsku'], 'New', prep_types.get(msku, ''), tot] + per)
    w.writerow([])
    blank = [''] * 6
    w.writerow(blank + ['Box ID'] + [name for name, _b, _q in cols])
    for label, key in (('Box weight (lb):', 'weight'), ('Box length (inch):', 'length'),
                       ('Box width (inch):', 'width'), ('Box height (inch):', 'height')):
        w.writerow(blank + [label] + [_num(b.get(key)) for _n, b, _q in cols])
    return buf.getvalue().encode('utf-8')


def cancel_draft(client, inbound_plan_id):
    r = client.call('PUT', f'{API}/inboundPlans/{inbound_plan_id}/cancellation', 'cancelInboundPlan')
    op_id = r.get('operationId')
    return wait(client, op_id, 'cancel the draft') if op_id else []


def ticket_shipments(draft, confirmed=None):
    """Transcal ticket shipments from a draft. Before David's YES there is no FBA id yet, so the
    reference reads PENDING-<FC>; after confirmation it is the real FBA shipment id."""
    done = {s['shipment_id']: s for s in ((confirmed or {}).get('shipments') or [])}
    out = []
    for s in draft['shipments']:
        c_ship = done.get(s['shipment_id']) or {}
        a = c_ship.get('address') or s['address']
        fc = c_ship.get('fc') or s['fc']
        cartons = [Carton(wh, contents) for wh, contents in s['cartons']]
        ref = c_ship.get('confirmation_id') or f'PENDING-{fc}'
        out.append(Shipment(ref, fc, Address(a['line1'], a['line2'], a['city'], a['state'], a['zip']), cartons,
                            expected_units=sum(c.units for c in cartons)))
    return out

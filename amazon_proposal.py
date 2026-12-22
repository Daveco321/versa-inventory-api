"""
amazon_proposal.py: what David receives before any Amazon shipment happens (David, Nov 23
2026: "it should send me an email first confirming what it wants to do and attach the amazon
list of SKUs it wants to ship as well as the transcal pick ticket").

    sku_list_xlsx(plan, meta_for)               -> xlsx bytes: the Amazon SKU list attachment
    sku_list_filename(when)                     -> 'Amazon SKU List 11.23.xlsx'
    proposal_email(plan, when, parts, ...)      -> (subject, html, text); one table per shipment
                                                   (no placement fee / leftovers with a fee)
    failure_email(plan, when, error, ref)       -> (subject, html, text) when Amazon refuses a draft
    amazon_notes(warnings, box_names, box_for)  -> plain sentences for Amazon's draft warnings
    launch_line(plan) / restock_line(plan)      -> the heads-up sentence for new listings getting their
                                                   first stock / for sizes that ran out at Amazon
    packed_as(style)                            -> '11 prepacks (M4 MT8 L4 ...)' or 'by size: S 2, M 5'

The SKU list follows David's own ship-tool export (Sep 4 2026: Warehouse SKU | Amazon SKU |
Brand | Color | Fit | Fabrication | Qty Selected | # of box) with the size and the packing spelled
out, and why each line is there. A prepack's warehouse SKU, packing and box count are merged over
its size rows, so one carton is never read as one per size (Nov 30 2026).
meta_for(base) -> {'brand', 'color', 'fit', 'fabrication', 'incoming', 'next_arrival',
'next_units'} comes from the platform; every key is optional.

Copy rules (David): plain words, short sentences, no em dashes.
"""
import html
import io
import re
from datetime import date, datetime

import amazon_skus as K

COLUMNS = ('Warehouse SKU', 'Amazon SKU', 'Size', 'Brand', 'Color', 'Fit', 'Fabrication', 'Packed as',
           'Qty Selected', '# of box', 'Shipment', 'At Amazon now', 'Sold last 30 days', 'Days left', 'Why')
WIDTHS = (26, 26, 7, 16, 26, 14, 30, 28, 12, 9, 16, 13, 15, 10, 60)
SHIPMENT_NAMES = {False: 'No placement fee', True: 'Leftovers, fee'}
_COL = {name: i for i, name in enumerate(COLUMNS, start=1)}

_CUBE = re.compile(r'minimum cubic inch\s*([\d,]+(?:\.\d+)?).*?\[boxId:\s*([^\]]+)\]', re.I | re.S)
_NOISE = ('pcp-ltl', 'pallet and freight info')
_CODE_PREFIX = re.compile(r'^\s*[A-Za-z0-9_]+:\s*(?:WARNING|INFO|ERROR):\s*', re.I)


def _d(when):
    d = when or date.today()
    return d.date() if isinstance(d, datetime) else d


def _money(x):
    return f'${float(x or 0):,.2f}'


def _nice_date(value):
    """'2027-05-19' or a date -> 'May 19, 2027'; anything else as given."""
    if isinstance(value, datetime):
        value = value.date()
    if isinstance(value, date):
        return f'{value:%B} {value.day}, {value.year}'
    try:
        return _nice_date(datetime.strptime(str(value)[:10], '%Y-%m-%d').date())
    except ValueError:
        return str(value)


def _plural(n, word):
    return f'{n:,} {word}' + ('' if n == 1 else 's')


def sku_list_filename(when=None):
    d = _d(when)
    return f'Amazon SKU List {d.month}.{d.day}.xlsx'


def _ratio_text(st):
    """'M4 MT8 L4 LT4 XL4 XLT8 XXL4': pieces of each size in one prepack carton. Pants sizes end in
    a digit, so their run reads '30/28 2, 30/30 3, 30/32 3 ...' (Dec 22 2026)."""
    return K.pack_text((K.show_size(ln['size']), ln['units'] // ln['cartons']) for ln in st.get('lines') or []
                       if ln.get('kind') == 'prepack' and ln.get('cartons'))


def packed_as(st):
    bits = []
    n = int(st.get('prepack_cartons') or 0)
    if n:
        ratio = _ratio_text(st)
        bits.append(_plural(n, 'prepack') + (f' ({ratio})' if ratio else ''))
    singles = {}
    for ln in st.get('lines') or []:
        if ln.get('kind') == 'single':
            singles[ln['size']] = singles.get(ln['size'], 0) + int(ln['cartons'])
    if singles:
        bits.append('by size: ' + ', '.join(f'{s} {c}' for s, c in singles.items()))
    return ' + '.join(bits)


def _days_text(at_amazon, sold30, days):
    if days is None:
        return ''
    if not at_amazon and sold30:
        return 'out'
    return days


def sku_list_xlsx(plan, meta_for=None):
    """One row per warehouse SKU and Amazon SKU, styles in the order of the plan (most urgent
    first). The style's reason sits on its first row. A total row closes the sheet."""
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = 'Amazon SKUs'
    head_fill = PatternFill('solid', fgColor='ADD8E6')
    style_fill = PatternFill('solid', fgColor='F0F4F8')
    thin = Side(style='thin', color='BFBFBF')
    box = Border(left=thin, right=thin, top=thin, bottom=thin)
    bold = Font(name='Calibri', size=11, bold=True)
    plain = Font(name='Calibri', size=11)
    for i, (name, width) in enumerate(zip(COLUMNS, WIDTHS), start=1):
        c = ws.cell(row=1, column=i, value=name)
        c.font, c.fill, c.border = bold, head_fill, box
        c.alignment = Alignment(vertical='center', wrap_text=True)
        ws.column_dimensions[c.column_letter].width = width
    ws.freeze_panes = 'A2'
    r = 2
    total_units = total_boxes = 0
    by_shipment = {False: [0, 0], True: [0, 0]}      # leftover? -> [units, boxes]
    for st in plan.get('styles') or []:
        meta = (meta_for(st['base']) if meta_for else None) or {}
        ratio = _ratio_text(st)
        groups = {}                      # (prepack warehouse SKU, leftover) -> [first row, last row]
        for i, ln in enumerate(st['lines']):
            prepack = ln['kind'] == 'prepack'
            leftover = bool(ln.get('leftover'))
            gkey = (ln['warehouse_sku'], leftover)
            first_of_group = prepack and gkey not in groups
            if prepack:
                groups.setdefault(gkey, [r, r])[1] = r
                packing = (f"prepack of 36 ({ratio})" if ratio else 'prepack of 36') if first_of_group else None
                cartons = ln['cartons'] if first_of_group else None
                wh = ln['warehouse_sku'] if first_of_group else None
                if first_of_group:
                    total_boxes += ln['cartons']
                    by_shipment[leftover][1] += ln['cartons']
            else:
                packing, cartons, wh = f"36 of size {ln['size']}", ln['cartons'], ln['warehouse_sku']
                total_boxes += ln['cartons']
                by_shipment[leftover][1] += ln['cartons']
            by_shipment[leftover][0] += ln['units']
            values = {'Warehouse SKU': wh, 'Amazon SKU': ln['amazon_sku'], 'Size': ln.get('size', ''),
                      'Brand': meta.get('brand', ''), 'Color': meta.get('color', ''), 'Fit': meta.get('fit', ''),
                      'Fabrication': meta.get('fabrication', ''), 'Packed as': packing, 'Qty Selected': ln['units'],
                      '# of box': cartons, 'Shipment': SHIPMENT_NAMES[leftover], 'At Amazon now': ln.get('at_amazon', 0),
                      'Sold last 30 days': ln.get('sold30', 0),
                      'Days left': _days_text(ln.get('at_amazon', 0), ln.get('sold30', 0), ln.get('days_left')),
                      'Why': st['why'] if i == 0 else ''}
            for name, col in _COL.items():
                c = ws.cell(row=r, column=col, value=values[name])
                c.font, c.border = plain, box
                c.alignment = Alignment(vertical='top', wrap_text=name in ('Why', 'Packed as'))
                if i == 0:
                    c.fill = style_fill
            total_units += ln['units']
            r += 1
        for a, b in groups.values():
            if b > a:
                for name in ('Warehouse SKU', 'Packed as', '# of box', 'Shipment'):
                    ws.merge_cells(start_row=a, start_column=_COL[name], end_row=b, end_column=_COL[name])
                    ws.cell(row=a, column=_COL[name]).alignment = Alignment(vertical='center', wrap_text=True)
    if by_shipment[True][1]:                         # two shipments: a subtotal for each, then the total
        for leftover in (False, True):
            ws.cell(row=r, column=1, value=f'Total, {SHIPMENT_NAMES[leftover].lower()}').font = bold
            ws.cell(row=r, column=_COL['Qty Selected'], value=by_shipment[leftover][0]).font = bold
            ws.cell(row=r, column=_COL['# of box'], value=by_shipment[leftover][1]).font = bold
            r += 1
    ws.cell(row=r, column=1, value='Total').font = bold
    ws.cell(row=r, column=_COL['Qty Selected'], value=total_units).font = bold
    ws.cell(row=r, column=_COL['# of box'], value=total_boxes).font = bold
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def amazon_notes(warnings, box_names=None, box_for=None, cartons_confirmed=False, more=()):
    """Amazon's draft warnings in plain words. 'Box minimum cubic volume' warnings become one
    sentence naming the styles (box_names maps Amazon's 'P1 - B8' to our carton's style); the
    pallet/LTL notice is dropped (these go UPS small parcel); anything else is said once.
    more: further (warnings, box_names) pairs, one per other Amazon plan of the same proposal
    (each plan names its boxes 'P1 - B1' again), so every note is still said once."""
    small, seen = {}, {}
    for warns, names in [(warnings, box_names)] + list(more or ()):
        for w in warns or []:
            text = str(w)
            if any(n in text.lower() for n in _NOISE):
                continue
            m = _CUBE.search(text)
            if m:
                need = float(m.group(1).replace(',', ''))
                style = (names or {}).get(m.group(2).strip()) or ''
                n, most = small.get(style, (0, 0.0))
                small[style] = (n + 1, max(most, need))
                continue
            clean = _CODE_PREFIX.sub('', re.sub(r'\s*\[boxId:[^\]]*\]', '', text)).strip()
            if clean:
                seen[clean] = seen.get(clean, 0) + 1
    out = []
    if small:
        parts = []
        for style, (n, need) in sorted(small.items(), key=lambda kv: (-kv[1][0], kv[0])):
            sent = box_for(style) if (box_for and style) else ''
            who = style or 'other cartons'
            parts.append(f'{who} ({_plural(n, "carton")}, Amazon expects at least {need:,.0f} cubic inches'
                         + (f', sent as {sent}' if sent else '') + ')')
        tail = ("The cartons are the right size (confirmed Dec 1 2026), so Amazon's product sizes for these SKUs "
                'look too big. Worth checking in Seller Central, since product size sets the FBA fee.'
                if cartons_confirmed else 'Tell me the real carton size for these styles.')
        out.append('Amazon thinks some cartons are too small for what is inside: ' + '; '.join(parts) + '. ' + tail)
    for text, n in seen.items():
        out.append(f'Amazon note: {text}' + (f' ({n} times)' if n > 1 else ''))
    return out


def _amazon_reason(error):
    """Amazon's own words from an error like 'createInboundPlan: HTTP 400 BadRequest (ERROR: X)'."""
    s = str(error or '').strip()
    m = re.match(r'^\w+: HTTP \d+ \w+ \((.*)\)\s*$', s, re.S)
    if m:
        s = m.group(1)
    return re.sub(r'^\s*ERROR:\s*', '', s).strip() or 'Amazon gave no reason'


def amazon_reason(error):
    """What went wrong, in plain words: a rule refusal's own message, else Amazon's own words
    without the step name and the problem code ('FBA_INB_0128: ERROR: You already have ...')."""
    if getattr(error, 'rule', False):
        return str(getattr(error, 'message', '') or error)
    message = getattr(error, 'message', None)
    if message is not None:
        return _CODE_PREFIX.sub('', _amazon_reason(message)).strip() or 'Amazon gave no reason'
    return _amazon_reason(error)


def failure_email(plan, when=None, error='', ref=None):
    """(subject, html, text) when Amazon will not even set up the unconfirmed draft."""
    t = plan.get('totals') or {}
    rule = bool(getattr(error, 'rule', False))          # UPS only and $0 placement (David, Dec 1 2026)
    reason = amazon_reason(error)
    label = 'Why' if rule else 'What Amazon said'
    subject = 'Amazon shipment could not be set up' + (f' [ref {ref}]' if ref else '')
    lines = [('Amazon did not offer a shipment that keeps your rules (UPS only and a $0 placement fee), so nothing '
              'was set up at Amazon and nothing was sent.') if rule else
             'Amazon turned down the shipment draft, so nothing was created at Amazon and nothing was sent.',
             f'{label}: {reason}',
             f"The plan was {_plural(t.get('cartons', 0), 'carton')} ({t.get('units', 0):,} units, "
             f"{_plural(t.get('styles', 0), 'style')}). The Amazon SKU list is attached."]
    e = html.escape
    body = ('<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827">'
            f'<p>{e(lines[0])}</p>'
            f'<p><b>{e(label)}:</b> {e(reason)}</p>'
            f'<p>{e(lines[2])}</p></div>')
    return subject, body, '\n\n'.join(lines)


def _first_stock(plan):
    """The styles on this shipment that are new listings getting their first stock: a launch
    quantity David set, nothing at Amazon (inbound included) and no sales in 30 days. Their
    listings are Inactive because they never had stock, not because they ran out."""
    return [st['base'] for st in plan.get('styles') or []
            if st.get('tier') == 'LAUNCH' and not st.get('at_amazon') and not st.get('velocity')]


def launch_line(plan):
    """One sentence naming the new listings this shipment brings their first stock. They are
    Inactive at Amazon like a size that ran out, but nothing ran out: the heads-up used to say
    'Restocks sizes that ran out' for them and list every size (David, Dec 22 2026)."""
    inactive = {r['base'] for r in plan.get('restocks') or []}
    new = [b for b in _first_stock(plan) if b in inactive]
    if not new:
        return ''
    one = len(new) == 1
    return (f"New listing{'' if one else 's'} getting {'its' if one else 'their'} first stock: {_and(new)}. "
            f"Amazon lists {'it' if one else 'them'} as Inactive until the stock arrives.")


def restock_line(plan):
    """One sentence naming the sizes this shipment brings back: Amazon lists an FBA size as
    Inactive once it runs out, and the agent restocks it anyway (David, Dec 1 2026). A new listing
    getting its first stock is not one of them (launch_line names it)."""
    first = set(_first_stock(plan))
    by = {}
    for r in plan.get('restocks') or []:
        if r['base'] not in first:
            by.setdefault(r['base'], []).append(r['size'])
    if not by:
        return ''
    parts = [f"{b} {', '.join(sorted(set(sizes), key=K.size_rank))}" for b, sizes in by.items()]
    return ('Restocks sizes that ran out. Amazon lists them as Inactive until the stock arrives: '
            + '; '.join(parts) + '.')


def _heads_up(plan, meta_for):
    """Styles about to run out at Amazon that this shipment cannot fill: every free carton at
    Transcal is already on it. The new listings and the sizes it brings back come first."""
    out = [x for x in (launch_line(plan), restock_line(plan)) if x]
    # styles back after being out at Amazon: their 30 days say nothing, so what they sold in stock
    # sized them (Dec 14 2026)
    # (Dec 21 2026: a style that gets fewer than 8 months of its best pace shows the average of the
    # months it had stock, which is what sized it)
    back = [st for st in plan.get('styles') or [] if st.get('in_stock_pace')]
    if back:
        def sold_in_stock(st):
            if st.get('stock_average') and st.get('stock_months'):
                n = int(st['stock_months'])
                return (f"{st['base']} about {int(st['stock_average']):,} (its average over {n} "
                        f"month{'' if n == 1 else 's'} in stock)")
            return (f"{st['base']} about {int(st['in_stock_pace']):,}"
                    + (f" (out of {', '.join(st.get('out_sizes') or [])})" if st.get('at_amazon') else ''))
        out.append('Back after being out at Amazon, sent on what each sold a month in stock: '
                   + '; '.join(sold_in_stock(st) for st in back) + '.')
    # a style that is full at Amazon but sends a size that ran out says why (Dec 2 2026)
    out += [f"{st['base']}: {st['why']}" for st in plan.get('styles') or [] if st.get('size_hole') and st.get('why')]
    for st in plan.get('styles') or []:
        days = st.get('days_left')
        if days is None or days >= 30:
            continue
        free = st.get('free_cartons')
        if free is None or st['cartons'] < free:
            continue
        if st.get('at_amazon', 0) + st['units'] >= st.get('target', 0):
            continue
        meta = (meta_for(st['base']) if meta_for else None) or {}
        when = 'is out at Amazon' if not days else f'has about {_plural(days, "day")} left at Amazon'
        pace = int(st.get('in_stock_pace') or 0)          # out at Amazon: its 30 days say little (Dec 14 2026)
        average = int(st.get('stock_average') or 0)       # what it averaged over its months in stock (Dec 21 2026)
        sells = (f'averaged about {average:,} a month in stock' if average and pace > int(st.get('velocity') or 0)
                 else f'sold about {pace:,} a month in stock' if pace > int(st.get('velocity') or 0)
                 else f"sells about {st.get('velocity', 0):,} a month")
        txt = f"{st['base']} {sells} and {when}. This sends every free carton at Transcal ({st['cartons']})."
        if meta.get('next_arrival') and meta.get('next_units'):
            txt += f" The next {int(meta['next_units']):,} arrive {_nice_date(meta['next_arrival'])}."
        elif meta.get('incoming'):
            txt += f" {int(meta['incoming']):,} are on order with no arrival date yet."
        else:
            txt += ' Nothing more is on order.'
        out.append(txt)
    return out


def _examples(plan):
    """Two reply examples taken from this shipment; the cut keeps 5+ cartons of each carton type."""
    styles = plan.get('styles') or []
    minimum = int(plan.get('min_cartons') or 5)
    drop = styles[-1]['base'] if styles else 'AMNASU207SLS'
    big = next((st for st in styles if st.get('cartons', 0) > minimum), None)
    cap_text = (f"only {max(minimum, big['cartons'] - 5)} cartons of {big['base']}" if big
                else f'only {minimum} cartons of {drop}')
    return f'"drop {drop}"', f'"{cap_text}"'


def _and(items):
    items = [str(x) for x in items]
    return items[0] if len(items) == 1 else ', '.join(items[:-1]) + ' and ' + items[-1]


_ONLY_FREE = re.compile(r'^only (\d+) free at Transcal$')


def waiting_lines(plan):
    """Carton types left for a later shipment because they could not go as 5+ identical cartons
    (Amazon's rule for a $0 placement fee). One line per style: the sizes Transcal has too few of
    ('AMZZ1: only S 2 and L 4 cartons free at Transcal.'), then one line per other reason."""
    held = plan.get('held') or []
    free, groups = {}, {}
    for h in held:
        m = _ONLY_FREE.match(str(h.get('why') or ''))
        if m and h['what'] != 'prepacks':
            free.setdefault(h['base'], []).append((h['what'], int(m.group(1))))
        else:
            groups.setdefault((h['base'], h['why']), []).append(h['what'])
    out = []
    for base in dict.fromkeys(h['base'] for h in held):
        if base in free:
            sizes = sorted(free[base], key=lambda x: K.size_rank(x[0]))
            out.append(f"{base}: only {_and([f'{s} {n}' for s, n in sizes])} "
                       f"carton{'' if len(sizes) == 1 and sizes[0][1] == 1 else 's'} free at Transcal.")
        for (b, why), whats in groups.items():
            if b != base:
                continue
            sizes = sorted((w for w in whats if w != 'prepacks'), key=K.size_rank)
            bits = (['prepacks'] if 'prepacks' in whats else []) + (
                [('size ' if len(sizes) == 1 else 'sizes ') + _and(sizes)] if sizes else [])
            out.append(f"{base} {' and '.join(bits)}: {why}.")
    return out


def _part_styles(plan, leftover):
    """One shipment's styles: only their $0 lines (leftover False) or their leftover lines (True),
    with the cartons, units and prepack/single counts of those lines alone."""
    out = []
    for st in plan.get('styles') or []:
        lines = [ln for ln in st.get('lines') or [] if bool(ln.get('leftover')) == leftover]
        if not lines:
            continue
        pre = next((int(ln['cartons']) for ln in lines if ln.get('kind') == 'prepack'), 0)
        single = sum(int(ln['cartons']) for ln in lines if ln.get('kind') != 'prepack')
        out.append(dict(st, lines=lines, prepack_cartons=pre, single_cartons=single, cartons=pre + single,
                        units=sum(int(ln['units']) for ln in lines)))
    return out


def _fc_text(x):
    place = ', '.join(p for p in (str(x.get('city') or '').title(), str(x.get('state') or '').upper()) if p)
    return f"{x['fc']}" + (f' in {place}' if place else '') + f": {_plural(x['cartons'], 'carton')}"


def proposal_email(plan, when=None, parts=None, ref=None, extra=None, notes=None,
                   meta_for=None, cartons_line=None, expires=None):
    """(subject, html, text) for the confirmation email.
    parts: one per unconfirmed Amazon draft, the $0 shipment first: {'kind': 'free' | 'leftovers',
    'fcs': [{'fc', 'city', 'state', 'cartons', 'units'}], 'placement_fee', 'shipping'}. None for a
    preview (no warehouses or costs yet). UPS only and a $0 placement fee; the leftovers are sizes
    out or about to run out at Amazon that cannot go as 5 identical cartons, so they go apart and pay
    the fee (David, Dec 1 and Dec 14 2026). Transcal gets both on one pick ticket (Dec 14 2026).
    ref: the proposal reference a reply is matched on. extra: sentences that go first (what
    changed). notes: Amazon's warnings in plain words. expires: when an unanswered draft is cancelled."""
    d = _d(when)
    t = plan.get('totals') or {}
    n_styles, n_cartons, n_units = t.get('styles', 0), t.get('cartons', 0), t.get('units', 0)
    subject = f'Amazon shipment for your OK: {n_cartons} cartons, {n_units:,} units ({d.month}/{d.day})'
    if ref:
        subject += f' [ref {ref}]'
    extra = [str(x) for x in (extra or []) if x]
    notes = [str(x) for x in (notes or []) if x]
    minimum = int(plan.get('min_cartons') or 5)
    shipments = [(kind, styles) for kind, styles in (('free', _part_styles(plan, False)),
                                                     ('leftovers', _part_styles(plan, True))) if styles]
    two = len(shipments) == 2
    by_kind = {(p.get('kind') or 'free'): p for p in parts or []}

    summary = []
    if two:
        summary.append(('Total', f'{_plural(n_cartons, "carton")}, {n_units:,} units, {_plural(n_styles, "style")}, '
                                 'from Transcal, in 2 shipments'))
    sections = []
    for i, (kind, styles) in enumerate(shipments, start=1):
        c = sum(st['cartons'] for st in styles)
        u = sum(st['units'] for st in styles)
        why = ('' if kind == 'free' else
               ' These sizes are out or about to run out at Amazon, and there are not '
               f'{minimum} identical cartons of each to send, so Amazon charges a placement fee.')
        if two:
            label = f'Shipment {i}'
            what = f'{_plural(c, "carton")}, {u:,} units.' + (' No placement fee.' if kind == 'free' else why)
            title = f'Shipment {i}: no placement fee' if kind == 'free' else f'Shipment {i}: leftovers, with a placement fee'
        else:
            label = 'Shipment'
            what = (f'{_plural(c, "carton")}, {u:,} units, {_plural(len(styles), "style")}, from Transcal.' + why)
            title = 'What it sends' if kind == 'free' else 'What it sends: leftovers, with a placement fee'
        summary.append((label, what))
        p = by_kind.get(kind)
        if p:
            fee, ups = float(p.get('placement_fee') or 0), float(p.get('shipping') or 0)
            per = f', {_money((fee + ups) / u)} a unit' if u else ''
            summary.append(('Cost', f'UPS {_money(ups)}{per}. Placement fee {_money(fee)}.' if fee <= 0.004 else
                                    f'UPS {_money(ups)} + placement fee {_money(fee)} = {_money(fee + ups)}{per}.'))
            fcs = p.get('fcs') or []
            if fcs:
                summary.append(('Amazon warehouse' + ('' if len(fcs) == 1 else 's'), '; '.join(_fc_text(x) for x in fcs)))
        rows = []
        for st in styles:
            meta = (meta_for(st['base']) if meta_for else None) or {}
            look = ', '.join(x for x in (meta.get('brand'), meta.get('color')) if x)
            days = st.get('days_left')
            days_txt = '' if days is None else ('out' if not days and (st.get('velocity') or not st.get('at_amazon'))
                                                else str(days))
            sold, at_amz = st.get('velocity', 0), st.get('at_amazon', 0)
            if st.get('size_hole'):
                # a size that ran out on a style that is full: the numbers of the sizes it sends,
                # not the style's months (Dec 2 2026)
                one = {ln['size']: ln for ln in st.get('lines') or []}
                sold = sum(int(ln.get('sold30') or 0) for ln in one.values())
                at_amz = sum(int(ln.get('at_amazon') or 0) for ln in one.values())
                days_txt = 'out' if not at_amz else (str(round(at_amz / (sold / 30.0))) if sold else '')
            rows.append((st['base'], look, packed_as(st), st['cartons'], st['units'], sold, at_amz, days_txt))
        sections.append((title, rows))
    if cartons_line:
        summary.append(('Cartons', cartons_line))

    heads = _heads_up(plan, meta_for)
    waiting = waiting_lines(plan)
    drop_ex, cap_ex = _examples(plan)
    answer = [('YES', ('to send both shipments. The agent confirms them at Amazon and sends Transcal one email with '
                       'one pick ticket and all the box labels.') if two else
                      'to send it. The agent confirms it at Amazon and sends Transcal the pick ticket and box labels.'),
              ('NO', 'to cancel it. Nothing ships.')]
    if two:
        answer.append(('NO LEFTOVERS', 'to send only shipment 1, with no placement fee.'))
    answer.append(('Or say what to change,', f'for example {drop_ex} or {cap_ex}.'))
    after = ('Attached: the Amazon SKU list and the Transcal pick ticket'
             + (', both shipments on one ticket, as Transcal will get it.' if two else '.')
             + ' The FBA shipment numbers fill in after your YES.')
    expiry = (f'If there is no answer by {expires:%A, %B} {expires.day}, the draft is cancelled and nothing ships.'
              if expires else '')

    # plain text
    lines = ['An Amazon shipment is ready for your OK. Nothing has been sent yet.', '']
    lines += extra + ([''] if extra else [])
    lines += [f'{k}: {v}' for k, v in summary]
    for title, rows in sections:
        lines += ['', f'{title}:']
        for base, look, packs, ctn, units, sold, at_amz, days_txt in rows:
            left = '' if not days_txt else (', out of stock' if days_txt == 'out' else f', days left {days_txt}')
            lines.append(f'{base}' + (f' ({look})' if look else '') + f': {packs}. {ctn} cartons, {units:,} units. '
                         f'Sold {sold:,} in 30 days, {at_amz:,} at Amazon{left}.')
    if heads:
        lines += ['', 'Heads-up:'] + [f'- {h}' for h in heads]
    if waiting:
        lines += ['', 'Waiting for a later shipment:'] + [f'- {w}' for w in waiting]
    if notes:
        lines += ['', 'Amazon notes:'] + [f'- {n}' for n in notes]
    lines += ['', after, '', 'To answer, reply to this email:'] + [f'{k} {v}' for k, v in answer]
    if expiry:
        lines += ['', expiry]
    text = '\n'.join(lines)

    e = html.escape
    cell = 'padding:6px 10px;border-bottom:1px solid #e5e7eb;vertical-align:top'
    num = cell + ';text-align:right;white-space:nowrap'
    head = 'padding:6px 10px;background:#ADD8E6;text-align:left;white-space:nowrap'
    summary_html = ''.join(
        f'<tr><td style="padding:4px 14px 4px 0;color:#4b5563;white-space:nowrap;vertical-align:top">{e(k)}</td>'
        f'<td style="padding:4px 0">{e(v)}</td></tr>' for k, v in summary)
    section = 'margin:18px 0 6px;font-size:15px'
    tables = ''
    for title, rows in sections:
        body_rows = ''.join(
            f'<tr><td style="{cell};font-weight:600;white-space:nowrap">{e(base)}</td><td style="{cell}">{e(look)}</td>'
            f'<td style="{cell}">{e(packs)}</td><td style="{num}">{ctn}</td><td style="{num}">{units:,}</td>'
            f'<td style="{num}">{sold:,}</td><td style="{num}">{at_amz:,}</td><td style="{num}">{e(days_txt)}</td></tr>'
            for base, look, packs, ctn, units, sold, at_amz, days_txt in rows)
        tables += (
            f'<p style="{section}"><b>{e(title)}</b></p>'
            '<table style="border-collapse:collapse">'
            f'<tr><th style="{head}">Style</th><th style="{head}">Brand, color</th><th style="{head}">Packed as</th>'
            f'<th style="{head};text-align:right">Cartons</th><th style="{head};text-align:right">Units</th>'
            f'<th style="{head};text-align:right">Sold 30 days</th><th style="{head};text-align:right">At Amazon</th>'
            f'<th style="{head};text-align:right">Days left</th></tr>'
            f'{body_rows}</table>')
    body = (
        '<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827;max-width:900px">'
        '<p style="margin:0 0 12px">An Amazon shipment is ready for your OK. <b>Nothing has been sent yet.</b></p>'
        + ''.join(f'<p style="margin:0 0 10px"><b>{e(x)}</b></p>' for x in extra)
        + f'<table style="border-collapse:collapse;margin:0 0 6px">{summary_html}</table>'
        + tables
        + (f'<p style="{section}"><b>Heads-up</b></p><ul style="margin:0;padding-left:20px">'
           + ''.join(f'<li style="margin:0 0 4px">{e(h)}</li>' for h in heads) + '</ul>' if heads else '')
        + (f'<p style="{section}"><b>Waiting for a later shipment</b></p><ul style="margin:0;padding-left:20px">'
           + ''.join(f'<li style="margin:0 0 4px">{e(w)}</li>' for w in waiting) + '</ul>' if waiting else '')
        + (f'<p style="{section}"><b>Amazon notes</b></p><ul style="margin:0;padding-left:20px">'
           + ''.join(f'<li style="margin:0 0 4px">{e(n)}</li>' for n in notes) + '</ul>' if notes else '')
        + f'<p style="margin:16px 0 8px">{e(after)}</p>'
        '<p style="margin:0 0 4px"><b>To answer, reply to this email:</b></p>'
        '<ul style="margin:0;padding-left:20px">'
        + ''.join(f'<li style="margin:0 0 4px"><b>{e(k)}</b> {e(v)}</li>' for k, v in answer) + '</ul>'
        + (f'<p style="margin:12px 0 0;color:#6b7280">{e(expiry)}</p>' if expiry else '')
        + '</div>')
    return subject, body, text

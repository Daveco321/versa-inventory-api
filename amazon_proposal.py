"""
amazon_proposal.py: what David receives before any Amazon shipment happens (David, Nov 23
2026: "it should send me an email first confirming what it wants to do and attach the amazon
list of SKUs it wants to ship as well as the transcal pick ticket").

    sku_list_xlsx(plan, meta_for)               -> xlsx bytes: the Amazon SKU list attachment
    sku_list_filename(when)                     -> 'Amazon SKU List 11.23.xlsx'
    proposal_email(plan, when, ...)             -> (subject, html, text)
    failure_email(plan, when, error, ref)       -> (subject, html, text) when Amazon refuses a draft
    amazon_notes(warnings, box_names, box_for)  -> plain sentences for Amazon's draft warnings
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
           'Qty Selected', '# of box', 'At Amazon now', 'Sold last 30 days', 'Days left', 'Why')
WIDTHS = (26, 26, 7, 16, 26, 14, 30, 28, 12, 9, 13, 15, 10, 60)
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
    """'M4 MT8 L4 LT4 XL4 XLT8 XXL4': pieces of each size in one prepack carton."""
    return ' '.join(f"{ln['size']}{ln['units'] // ln['cartons']}" for ln in st.get('lines') or []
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
    for st in plan.get('styles') or []:
        meta = (meta_for(st['base']) if meta_for else None) or {}
        ratio = _ratio_text(st)
        groups = {}                      # prepack warehouse SKU -> [first row, last row]
        for i, ln in enumerate(st['lines']):
            prepack = ln['kind'] == 'prepack'
            first_of_group = prepack and ln['warehouse_sku'] not in groups
            if prepack:
                groups.setdefault(ln['warehouse_sku'], [r, r])[1] = r
                packing = (f"prepack of 36 ({ratio})" if ratio else 'prepack of 36') if first_of_group else None
                cartons = ln['cartons'] if first_of_group else None
                wh = ln['warehouse_sku'] if first_of_group else None
                if first_of_group:
                    total_boxes += ln['cartons']
            else:
                packing, cartons, wh = f"36 of size {ln['size']}", ln['cartons'], ln['warehouse_sku']
                total_boxes += ln['cartons']
            values = {'Warehouse SKU': wh, 'Amazon SKU': ln['amazon_sku'], 'Size': ln.get('size', ''),
                      'Brand': meta.get('brand', ''), 'Color': meta.get('color', ''), 'Fit': meta.get('fit', ''),
                      'Fabrication': meta.get('fabrication', ''), 'Packed as': packing, 'Qty Selected': ln['units'],
                      '# of box': cartons, 'At Amazon now': ln.get('at_amazon', 0),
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
                for name in ('Warehouse SKU', 'Packed as', '# of box'):
                    ws.merge_cells(start_row=a, start_column=_COL[name], end_row=b, end_column=_COL[name])
                    ws.cell(row=a, column=_COL[name]).alignment = Alignment(vertical='center', wrap_text=True)
    ws.cell(row=r, column=1, value='Total').font = bold
    ws.cell(row=r, column=_COL['Qty Selected'], value=total_units).font = bold
    ws.cell(row=r, column=_COL['# of box'], value=total_boxes).font = bold
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def amazon_notes(warnings, box_names=None, box_for=None):
    """Amazon's draft warnings in plain words. 'Box minimum cubic volume' warnings become one
    sentence naming the styles (box_names maps Amazon's 'P1 - B8' to our carton's style); the
    pallet/LTL notice is dropped (these go UPS small parcel); anything else is said once."""
    small, seen = {}, {}
    for w in warnings or []:
        text = str(w)
        if any(n in text.lower() for n in _NOISE):
            continue
        m = _CUBE.search(text)
        if m:
            need = float(m.group(1).replace(',', ''))
            style = (box_names or {}).get(m.group(2).strip()) or ''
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
        out.append('Amazon thinks some cartons are too small for what is inside: ' + '; '.join(parts)
                   + '. Tell me the real carton size for these styles.')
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


def failure_email(plan, when=None, error='', ref=None):
    """(subject, html, text) when Amazon will not even set up the unconfirmed draft."""
    t = plan.get('totals') or {}
    rule = bool(getattr(error, 'rule', False))          # UPS only and $0 placement (David, Dec 1 2026)
    reason = str(getattr(error, 'message', '') or error) if rule else _amazon_reason(error)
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


def _heads_up(plan, meta_for):
    """Styles about to run out at Amazon that this shipment cannot fill: every free carton at
    Transcal is already on it."""
    out = []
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
        txt = (f"{st['base']} sells about {st.get('velocity', 0):,} a month and {when}. This sends every free carton "
               f"at Transcal ({st['cartons']}).")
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


def proposal_email(plan, when=None, fcs=None, ref=None, extra=None, costs=None, notes=None,
                   meta_for=None, cartons_line=None, expires=None):
    """(subject, html, text) for the confirmation email.
    fcs: [{'fc', 'city', 'state', 'cartons', 'units'}] from the unconfirmed Amazon draft.
    costs: {'placement_fee', 'shipping', 'warehouses'} (UPS only, $0 placement: David, Dec 1 2026).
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

    summary = [('Shipment', f'{_plural(n_cartons, "carton")}, {n_units:,} units, {_plural(n_styles, "style")}, '
                            'from Transcal')]
    for x in fcs or []:
        place = ', '.join(p for p in (str(x.get('city') or '').title(), str(x.get('state') or '').upper()) if p)
        summary.append(('Amazon warehouse', f"{x['fc']}" + (f' in {place}' if place else '')
                        + f": {_plural(x['cartons'], 'carton')}, {x['units']:,} units"))
    if costs:
        fee, ups = float(costs.get('placement_fee') or 0), float(costs.get('shipping') or 0)
        per = f', {_money((fee + ups) / n_units)} a unit' if n_units else ''
        summary.append(('Cost', f'UPS {_money(ups)}{per}. Placement fee {_money(fee)}.'))
    if cartons_line:
        summary.append(('Cartons', cartons_line))

    rows = []
    for st in plan.get('styles') or []:
        meta = (meta_for(st['base']) if meta_for else None) or {}
        look = ', '.join(x for x in (meta.get('brand'), meta.get('color')) if x)
        days = st.get('days_left')
        days_txt = '' if days is None else ('out' if not days and st.get('velocity') else str(days))
        rows.append((st['base'], look, packed_as(st), st['cartons'], st['units'], st.get('velocity', 0),
                     st.get('at_amazon', 0), days_txt))
    heads = _heads_up(plan, meta_for)
    waiting = waiting_lines(plan)
    wait_intro = (f"Every carton type ships as {int(plan.get('min_cartons') or 5)} or more identical cartons, so the "
                  'placement fee is $0. These could not make that this time:')
    drop_ex, cap_ex = _examples(plan)
    answer = [('YES', 'to send it. The agent confirms it at Amazon and sends Transcal the pick ticket and box labels.'),
              ('NO', 'to cancel it. Nothing ships.'),
              ('Or say what to change,', f'for example {drop_ex} or {cap_ex}.')]
    after = 'Attached: the Amazon SKU list and the Transcal pick ticket. The FBA shipment numbers fill in after your YES.'
    expiry = (f'If there is no answer by {expires:%A, %B} {expires.day}, the draft is cancelled and nothing ships.'
              if expires else '')

    # plain text
    lines = ['An Amazon shipment is ready for your OK. Nothing has been sent yet.', '']
    lines += extra + ([''] if extra else [])
    lines += [f'{k}: {v}' for k, v in summary] + ['']
    for base, look, packs, ctn, units, sold, at_amz, days_txt in rows:
        left = '' if not days_txt else (', out of stock' if days_txt == 'out' else f', days left {days_txt}')
        lines.append(f'{base}' + (f' ({look})' if look else '') + f': {packs}. {ctn} cartons, {units:,} units. '
                     f'Sold {sold:,} in 30 days, {at_amz:,} at Amazon{left}.')
    if heads:
        lines += ['', 'Heads-up:'] + [f'- {h}' for h in heads]
    if waiting:
        lines += ['', 'Waiting for a later shipment:', wait_intro] + [f'- {w}' for w in waiting]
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
    table = ''.join(
        f'<tr><td style="{cell};font-weight:600;white-space:nowrap">{e(base)}</td><td style="{cell}">{e(look)}</td>'
        f'<td style="{cell}">{e(packs)}</td><td style="{num}">{ctn}</td><td style="{num}">{units:,}</td>'
        f'<td style="{num}">{sold:,}</td><td style="{num}">{at_amz:,}</td><td style="{num}">{e(days_txt)}</td></tr>'
        for base, look, packs, ctn, units, sold, at_amz, days_txt in rows)
    section = 'margin:18px 0 6px;font-size:15px'
    body = (
        '<div style="font-family:Calibri,Arial,sans-serif;font-size:14px;color:#111827;max-width:900px">'
        '<p style="margin:0 0 12px">An Amazon shipment is ready for your OK. <b>Nothing has been sent yet.</b></p>'
        + ''.join(f'<p style="margin:0 0 10px"><b>{e(x)}</b></p>' for x in extra)
        + f'<table style="border-collapse:collapse;margin:0 0 6px">{summary_html}</table>'
        f'<p style="{section}"><b>What it sends</b></p>'
        '<table style="border-collapse:collapse">'
        f'<tr><th style="{head}">Style</th><th style="{head}">Brand, color</th><th style="{head}">Packed as</th>'
        f'<th style="{head};text-align:right">Cartons</th><th style="{head};text-align:right">Units</th>'
        f'<th style="{head};text-align:right">Sold 30 days</th><th style="{head};text-align:right">At Amazon</th>'
        f'<th style="{head};text-align:right">Days left</th></tr>'
        f'{table}</table>'
        + (f'<p style="{section}"><b>Heads-up</b></p><ul style="margin:0;padding-left:20px">'
           + ''.join(f'<li style="margin:0 0 4px">{e(h)}</li>' for h in heads) + '</ul>' if heads else '')
        + (f'<p style="{section}"><b>Waiting for a later shipment</b></p><p style="margin:0 0 4px">{e(wait_intro)}</p>'
           '<ul style="margin:0;padding-left:20px">'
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

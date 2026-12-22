"""The ATS Rack Report PDF (David, Dec 22 2026): a summary page, the styles to add to and
pull from each rack since the last report, then every style on the Warehouse rack and on the
Overseas rack, brand by brand. A card carries what David asked for and nothing else: the
photo, the style number, the fabrication and the delivery (in the warehouse now, or each
delivery's ex-factory date and arrival-to-warehouse date).

Pure drawing: the caller passes photo(sku, brand) -> small JPEG bytes or None and
logo(brand key) -> PNG bytes or None, so app.py owns every fetch."""
from io import BytesIO

from reportlab.lib.colors import HexColor
from reportlab.lib.pagesizes import landscape, letter
from reportlab.lib.utils import ImageReader, simpleSplit
from reportlab.pdfbase.pdfmetrics import stringWidth
from reportlab.pdfgen import canvas as pdf_canvas

import ats_racks

COLS, ROWS = 6, 3
PER_PAGE = COLS * ROWS
CARD_DELIVERIES = 3          # delivery lines printed on a card; the rest read '+ N more'

INK, MUTED, FAINT = HexColor('#16181d'), HexColor('#475569'), HexColor('#94a3b8')
LINE, LINE2, IMG_BG = HexColor('#e2e8f0'), HexColor('#f1f5f9'), HexColor('#f8fafc')
GREEN, GREEN_BG, GREEN_LN = HexColor('#047857'), HexColor('#ecfdf5'), HexColor('#a7f3d0')
RED, RED_BG, RED_LN = HexColor('#b91c1c'), HexColor('#fef2f2'), HexColor('#fecaca')
AMBER, AMBER_BG, AMBER_LN = HexColor('#b45309'), HexColor('#fffbeb'), HexColor('#fde68a')
NAVY, WHITE = HexColor('#1e3a8a'), HexColor('#ffffff')

RACK_NAME = {'warehouse': 'Warehouse Rack', 'overseas': 'Overseas Rack'}
SECTION_TITLE = {('warehouse', 'added'): 'Add to the Warehouse Rack',
                 ('warehouse', 'removed'): 'Pull from the Warehouse Rack',
                 ('overseas', 'added'): 'Add to the Overseas Rack',
                 ('overseas', 'removed'): 'Pull from the Overseas Rack'}
SECTION_ORDER = (('warehouse', 'added'), ('warehouse', 'removed'), ('overseas', 'added'), ('overseas', 'removed'))


def _fit(text, font, size, width):
    text = str(text or '')
    if stringWidth(text, font, size) <= width:
        return text
    while text and stringWidth(text + '...', font, size) > width:
        text = text[:-1]
    return text.rstrip() + '...'


def _wrap(text, font, size, width, max_lines):
    lines = simpleSplit(str(text or ''), font, size, width) or []
    if len(lines) > max_lines:
        lines = lines[:max_lines - 1] + [' '.join(lines[max_lines - 1:])]
    return [_fit(ln, font, size, width) for ln in lines]


def _short(v):
    """'Jan 5, 2027' or 'TBD' for a card's date cell."""
    return ats_racks.fmt_date(v)


def render(report, photo, logo=None, tick=None):
    """report: {'date_label', 'since_label' (or ''), 'as_of_label', 'min_units', 'racks',
    'changes', 'summary', 'has_baseline'}. Returns (pdf bytes, page count)."""
    PW, PH = landscape(letter)
    M = 24.0
    X0, X1, YT, YB = M, PW - M, PH - M, M
    racks, changes, summary = report['racks'], report.get('changes') or {}, report['summary']
    min_units = int(report.get('min_units') or ats_racks.MIN_UNITS)
    date_label = report.get('date_label') or ''
    since = report.get('since_label') or ''
    has_base = bool(report.get('has_baseline'))
    new_keys = {rack: {c['sku'].upper() for c in ((changes.get(rack) or {}).get('added') or [])}
                for rack in ('warehouse', 'overseas')}

    readers = {}

    def reader(data):
        if not data:
            return None
        key = id(data)
        if key not in readers:
            try:
                readers[key] = (ImageReader(BytesIO(data)), data)   # keep data alive: id() stays unique
            except Exception:
                readers[key] = (None, data)
        return readers[key][0]

    photos = {}

    def photo_of(c):
        key = (c['sku'], c.get('brand') or '')
        if key not in photos:
            try:
                photos[key] = photo(c['sku'], c.get('brand') or '')
            except Exception:
                photos[key] = None
        return photos[key]

    # ── the page list ──
    pages = [('cover', None, None, None, 1, 1)]
    for rack, kind in SECTION_ORDER:
        cards = (changes.get(rack) or {}).get(kind) or []
        parts = (len(cards) + PER_PAGE - 1) // PER_PAGE
        for i in range(parts):
            pages.append(('change', (rack, kind), cards, cards[i * PER_PAGE:(i + 1) * PER_PAGE], i + 1, parts))
    for rack in ('warehouse', 'overseas'):
        groups, order = {}, []
        for c in racks[rack]:
            k = c.get('brand') or ''
            if k not in groups:
                groups[k] = []
                order.append(k)
            groups[k].append(c)
        for k in order:
            cards = groups[k]
            parts = (len(cards) + PER_PAGE - 1) // PER_PAGE
            for i in range(parts):
                pages.append(('book', (rack, k), cards, cards[i * PER_PAGE:(i + 1) * PER_PAGE], i + 1, parts))
    total = len(pages)

    buf = BytesIO()
    c = pdf_canvas.Canvas(buf, pagesize=(PW, PH), pageCompression=1)
    c.setTitle(f'ATS Rack Report {date_label}')
    c.setAuthor('Versa Group')

    def footer(n):
        c.setStrokeColor(LINE)
        c.setLineWidth(0.75)
        c.line(X0, YB + 10.5, X1, YB + 10.5)
        c.setFont('Helvetica', 6.4)
        c.setFillColor(FAINT)
        c.drawString(X0, YB + 3, f'Versa Group LLC  ·  ATS Rack Report  ·  styles with {min_units} or more units of ATS')
        c.drawRightString(X1, YB + 3, f'{date_label}  ·  Page {n} of {total}')

    def header(title, meta, logo_png=None, tag=None):
        lh = 28.0
        hy = YT - lh
        xx = X0
        lg = reader(logo_png) if logo_png else None
        if lg:
            lw, lhh = lg.getSize()
            dw = min(100.0, lw * lh / float(lhh))
            dh = dw * lhh / float(lw)
            c.drawImage(lg, xx, hy + (lh - dh) / 2, dw, dh, mask='auto')
            xx += dw + 9
        if tag:
            text, fg, bg, ln = tag
            tw = stringWidth(text, 'Helvetica-Bold', 9) + 14
            c.setFillColor(bg)
            c.setStrokeColor(ln)
            c.setLineWidth(0.9)
            c.roundRect(xx, hy + lh / 2 - 8.5, tw, 17, 5, stroke=1, fill=1)
            c.setFillColor(fg)
            c.setFont('Helvetica-Bold', 9)
            c.drawString(xx + 7, hy + lh / 2 - 3.2, text)
            xx += tw + 9
        c.setFillColor(INK)
        c.setFont('Helvetica-Bold', 15)
        c.drawString(xx, hy + lh / 2 - 5.2, _fit(title, 'Helvetica-Bold', 15, max(60.0, X1 - xx - 250)))
        c.setFillColor(MUTED)
        c.setFont('Helvetica-Bold', 7.2)
        c.drawRightString(X1, hy + lh / 2 + 2.4, f'ATS Rack Report  ·  {date_label}')
        c.setFont('Helvetica', 7.2)
        c.drawRightString(X1, hy + lh / 2 - 8.0, meta)
        rule_y = hy - 4.5
        c.setStrokeColor(INK)
        c.setLineWidth(2.25)
        c.line(X0, rule_y, X1, rule_y)
        return rule_y

    def draw_card(cd, x, y, w, h, rack, mode):
        """mode: 'book' | 'added' | 'removed'."""
        px, pt, pb = 6.0, 4.0, 5.0
        iw = w - 2 * px
        f_sku, f_txt, f_dt, f_hd = 8.8, 6.5, 6.6, 5.2
        rows = [('text', (_fit(cd['sku'], 'Courier-Bold', f_sku, iw), 'Courier-Bold', f_sku, INK), f_sku * 1.3)]
        if mode != 'book':
            rows.append(('text', (_fit(str(cd.get('brand_full') or '').upper(), 'Helvetica-Bold', f_hd + 0.6, iw),
                                  'Helvetica-Bold', f_hd + 0.6, NAVY), (f_hd + 0.6) * 1.45))
        for ln in _wrap(cd.get('fabrication'), 'Helvetica', f_txt, iw, 2):
            rows.append(('text', (ln, 'Helvetica', f_txt, MUTED), f_txt * 1.28))
        if rack == 'warehouse':
            if mode == 'removed':
                pass
            else:
                rows.append(('pill', ('In warehouse now', GREEN, GREEN_BG, GREEN_LN), f_dt + 7.5))
        else:
            dl = cd.get('deliveries') or []
            shown = dl[:CARD_DELIVERIES]
            rows.append(('dates', (shown, len(dl) - len(shown)),
                         (f_hd * 1.7) + f_dt * 1.4 * max(1, len(shown)) + (f_dt * 1.3 if len(dl) > len(shown) else 0) + 2))
        if mode in ('added', 'removed') and cd.get('why'):
            col = GREEN if mode == 'added' else RED
            for ln in _wrap(cd['why'], 'Helvetica-Bold', f_txt, iw, 2):
                rows.append(('text', (ln, 'Helvetica-Bold', f_txt, col), f_txt * 1.3))
        info_h = pt + pb + sum(r[2] for r in rows)
        img_h = max(10.0, h - info_h)
        c.saveState()
        path = c.beginPath()
        path.roundRect(x, y, w, h, 6.5)
        c.clipPath(path, stroke=0, fill=0)
        c.setFillColor(IMG_BG)
        c.rect(x, y + info_h, w, img_h, stroke=0, fill=1)
        c.setFillColor(WHITE)
        c.rect(x, y, w, info_h, stroke=0, fill=1)
        ph = reader(photo_of(cd))
        if ph:
            ow, oh = ph.getSize()
            sc = min((w - 4) / float(ow), (img_h - 4) / float(oh))
            dw, dh = ow * sc, oh * sc
            c.drawImage(ph, x + (w - dw) / 2, y + info_h + (img_h - dh) / 2, dw, dh)
        else:
            c.setFillColor(FAINT)
            c.setFont('Helvetica-Bold', 6.5)
            c.drawCentredString(x + w / 2, y + info_h + img_h / 2 - 2.5, 'Photo coming soon')
        c.restoreState()
        c.setStrokeColor(LINE2)
        c.setLineWidth(0.75)
        c.line(x, y + info_h, x + w, y + info_h)
        edge = {'added': GREEN_LN, 'removed': RED_LN}.get(mode, LINE)
        c.setStrokeColor(edge)
        c.setLineWidth(1.4 if mode != 'book' else 1.0)
        c.roundRect(x, y, w, h, 6.5, stroke=1, fill=0)
        if mode == 'book' and has_base and cd['sku'].upper() in new_keys.get(rack, ()):
            tw = stringWidth('NEW', 'Helvetica-Bold', 6.2) + 8
            c.setFillColor(GREEN)
            c.roundRect(x + w - tw - 4, y + h - 13.5, tw, 10, 3, stroke=0, fill=1)
            c.setFillColor(WHITE)
            c.setFont('Helvetica-Bold', 6.2)
            c.drawString(x + w - tw, y + h - 11, 'NEW')
        cur = y + info_h - pt
        tx = x + px
        for kind, pl, ht in rows:
            if kind == 'text':
                t, font, size, col = pl
                c.setFont(font, size)
                c.setFillColor(col)
                c.drawString(tx, cur - ht / 2 - size * 0.34, t)
            elif kind == 'pill':
                t, fg, bg, ln = pl
                tw = stringWidth(t, 'Helvetica-Bold', f_dt) + 10
                ph_ = f_dt + 4.4
                c.setFillColor(bg)
                c.setStrokeColor(ln)
                c.setLineWidth(0.75)
                c.roundRect(tx, cur - ht / 2 - ph_ / 2, tw, ph_, 4, stroke=1, fill=1)
                c.setFillColor(fg)
                c.setFont('Helvetica-Bold', f_dt)
                c.drawString(tx + 5, cur - ht / 2 - f_dt * 0.34, t)
            else:
                shown, more = pl
                half = iw / 2.0
                top = cur - 1
                c.setFont('Helvetica-Bold', f_hd)
                c.setFillColor(FAINT)
                c.drawString(tx, top - f_hd * 1.7 / 2 - f_hd * 0.34, 'EX-FACTORY')
                c.drawString(tx + half, top - f_hd * 1.7 / 2 - f_hd * 0.34, 'IN WAREHOUSE')
                ry = top - f_hd * 1.7
                if not shown:
                    shown = [{'etd': None, 'arrival': None}]
                for dl_ in shown:
                    c.setFont('Helvetica-Bold', f_dt)
                    c.setFillColor(INK)
                    c.drawString(tx, ry - f_dt * 1.4 / 2 - f_dt * 0.34, _short(dl_.get('etd')))
                    c.setFillColor(AMBER)
                    c.drawString(tx + half, ry - f_dt * 1.4 / 2 - f_dt * 0.34,
                                 'FOB pickup' if dl_.get('fob') else _short(dl_.get('arrival')))
                    ry -= f_dt * 1.4
                if more > 0:
                    c.setFont('Helvetica-Oblique', f_dt - 0.4)
                    c.setFillColor(MUTED)
                    c.drawString(tx, ry - f_dt * 1.3 / 2 - f_dt * 0.34,
                                 f"+ {more} more deliver{'ies' if more != 1 else 'y'}")
            cur -= ht

    def grid(chunk, rule_y, rack, mode):
        gtop, gbot, gap = rule_y - 1.2 - 7, YB + 10.5 + 6, 6.5
        cw = (X1 - X0 - gap * (COLS - 1)) / COLS
        chh = (gtop - gbot - gap * (ROWS - 1)) / ROWS
        for idx, cd in enumerate(chunk):
            r, k = divmod(idx, COLS)
            draw_card(cd, X0 + k * (cw + gap), gtop - r * (chh + gap) - chh, cw, chh, rack, mode)

    def cover():
        c.setFillColor(INK)
        c.setFont('Helvetica-Bold', 26)
        c.drawString(X0, YT - 30, 'ATS Rack Report')
        c.setFont('Helvetica', 11)
        c.setFillColor(MUTED)
        sub = date_label
        if report.get('as_of_label'):
            sub += f"  ·  inventory as of {report['as_of_label']}"
        c.drawString(X0, YT - 48, sub)
        c.setFont('Helvetica', 9)
        line2 = (f'Changes since the report of {since}.' if has_base and since
                 else 'First report: this list is the starting point. Changes show from the next report on.')
        c.drawString(X0, YT - 62, line2 + f'  Only styles with {min_units} or more units of ATS are listed.')
        c.setStrokeColor(INK)
        c.setLineWidth(2.25)
        c.line(X0, YT - 72, X1, YT - 72)
        t = summary['total']
        boxes = [('WAREHOUSE RACK', f"{t['wh_styles']:,} styles", f"{t['wh_units']:,} units", NAVY, HexColor('#eef2ff'), HexColor('#c7d2fe')),
                 ('OVERSEAS RACK', f"{t['os_styles']:,} styles", f"{t['os_units']:,} units", HexColor('#0e7490'), HexColor('#ecfeff'), HexColor('#a5f3fc'))]
        if has_base:
            boxes += [('ADD TO THE RACKS', f"{t['wh_added'] + t['os_added']:,} styles",
                       f"{t['wh_added']:,} warehouse  ·  {t['os_added']:,} overseas", GREEN, GREEN_BG, GREEN_LN),
                      ('PULL FROM THE RACKS', f"{t['wh_removed'] + t['os_removed']:,} styles",
                       f"{t['wh_removed']:,} warehouse  ·  {t['os_removed']:,} overseas", RED, RED_BG, RED_LN)]
        bw = (X1 - X0 - 10 * (len(boxes) - 1)) / len(boxes)
        by = YT - 72 - 12 - 54
        for i, (lab, big, small, fg, bg, ln) in enumerate(boxes):
            bx = X0 + i * (bw + 10)
            c.setFillColor(bg)
            c.setStrokeColor(ln)
            c.setLineWidth(1)
            c.roundRect(bx, by, bw, 54, 8, stroke=1, fill=1)
            c.setFillColor(fg)
            c.setFont('Helvetica-Bold', 7.5)
            c.drawString(bx + 10, by + 40, lab)
            c.setFont('Helvetica-Bold', 17)
            c.drawString(bx + 10, by + 20, big)
            c.setFont('Helvetica', 8.5)
            c.drawString(bx + 10, by + 8, small)
        # by-brand table
        # Brand | Warehouse rack: styles, units (, add, pull) | Overseas rack: the same
        per = ['Styles', 'Units'] + (['Add', 'Pull'] if has_base else [])
        heads = ['Brand'] + per + per
        keys = (['name', 'wh_styles', 'wh_units'] + (['wh_added', 'wh_removed'] if has_base else [])
                + ['os_styles', 'os_units'] + (['os_added', 'os_removed'] if has_base else []))
        rows_ = summary['brands'] + [summary['total']]
        ty = by - 14
        avail = ty - (YB + 22)
        rh = min(15.0, avail / (len(rows_) + 2.4))
        fs = min(8.6, rh * 0.6)
        first_w = 170.0
        cwid = (X1 - X0 - first_w) / (len(heads) - 1)
        half_n = len(per)
        for gi, (lab, fg, bg) in enumerate((('WAREHOUSE RACK', NAVY, HexColor('#eef2ff')),
                                            ('OVERSEAS RACK', HexColor('#0e7490'), HexColor('#ecfeff')))):
            gx = X0 + first_w + cwid * half_n * gi
            c.setFillColor(bg)
            c.rect(gx + 3, ty - rh, cwid * half_n - 6, rh, stroke=0, fill=1)
            c.setFillColor(fg)
            c.setFont('Helvetica-Bold', fs - 0.4)
            c.drawCentredString(gx + cwid * half_n / 2, ty - rh / 2 - fs * 0.34, lab)
        ty -= rh
        c.setFillColor(HexColor('#f1f5f9'))
        c.rect(X0, ty - rh, X1 - X0, rh, stroke=0, fill=1)
        c.setFont('Helvetica-Bold', fs - 0.6)
        c.setFillColor(MUTED)
        for i, hd in enumerate(heads):
            if i == 0:
                c.drawString(X0 + 6, ty - rh / 2 - fs * 0.34, hd.upper())
            else:
                c.drawRightString(X0 + first_w + cwid * i - 12, ty - rh / 2 - fs * 0.34, hd.upper())
        yy = ty - rh
        for ri, r in enumerate(rows_):
            is_total = ri == len(rows_) - 1
            if is_total:
                c.setFillColor(HexColor('#f1f5f9'))
                c.rect(X0, yy - rh, X1 - X0, rh, stroke=0, fill=1)
            elif ri % 2:
                c.setFillColor(HexColor('#fafbfc'))
                c.rect(X0, yy - rh, X1 - X0, rh, stroke=0, fill=1)
            for i, k in enumerate(keys):
                v = r.get(k)
                bold = is_total or i == 0
                c.setFont('Helvetica-Bold' if bold else 'Helvetica', fs)
                if i == 0:
                    c.setFillColor(INK)
                    c.drawString(X0 + 6, yy - rh / 2 - fs * 0.34, _fit(v, 'Helvetica-Bold', fs, first_w - 10))
                else:
                    n = int(v or 0)
                    col = INK
                    if k.endswith('_added') and n:
                        col = GREEN
                    elif k.endswith('_removed') and n:
                        col = RED
                    elif not n:
                        col = FAINT
                    c.setFillColor(col)
                    c.drawRightString(X0 + first_w + cwid * i - 12, yy - rh / 2 - fs * 0.34, f'{n:,}')
            c.setStrokeColor(LINE2)
            c.setLineWidth(0.5)
            c.line(X0, yy - rh, X1, yy - rh)
            yy -= rh

    for pi, (kind, key, cards, chunk, part, parts) in enumerate(pages):
        if pi:
            c.showPage()
        if tick:
            try:
                tick()
            except Exception:
                pass
        if kind == 'cover':
            cover()
        elif kind == 'change':
            rack, ch = key
            n = len(cards)
            meta = f"{n:,} style{'s' if n != 1 else ''}"
            if since:
                meta += f'  ·  since {since}'
            if parts > 1:
                meta += f'  ·  {part} of {parts}'
            tag = (('ADD', GREEN, GREEN_BG, GREEN_LN) if ch == 'added' else ('PULL', RED, RED_BG, RED_LN))
            rule_y = header(SECTION_TITLE[key], meta, tag=tag)
            grid(chunk, rule_y, rack, ch)
        else:
            rack, bkey = key
            n = len(cards)
            units = sum(int(x.get('ats') or 0) for x in cards)
            meta = f"{n:,} style{'s' if n != 1 else ''}  ·  {units:,} units"
            if parts > 1:
                meta += f'  ·  {part} of {parts}'
            name = (cards[0].get('brand_full') or bkey) if cards else bkey
            lg = None
            if logo:
                try:
                    lg = logo(bkey)
                except Exception:
                    lg = None
            rule_y = header(f'{RACK_NAME[rack]}  ·  {name}', meta, logo_png=lg)
            grid(chunk, rule_y, rack, 'book')
        footer(pi + 1)
    c.save()
    return buf.getvalue(), total

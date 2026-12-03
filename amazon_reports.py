"""
amazon_reports.py: the monthly Amazon report David builds by hand from MyRealProfit (one tab a month
in his Amazon_Report_<Mon>.xlsx), built from Amazon's own data instead (David, Dec 2 2026: "start
working on new tasks that it could be good at doing, like my monthly amazon reports that i use MRP
for, or the daily profit email").

One row per parent listing (MRP's "Group by Parent"): brand, average price, gross sales, units and
expenses. Sales and units come from Amazon's orders report. Expenses (Amazon's fees, refunds,
storage, advertising) come from the finance and ads data once those are connected; until then the
row says so and the tab's expense formulas are left for David.

The tab is his layout exactly (16 columns, header row 1, data from row 2, a blank spacer row, then
a "Total:" row in column E). K, L and M are his formulas: Discounts =J+(0.02*H)-(I*5.5), Net
Profit+COG =H-K, net unit price =L/I. Rows go by brand (Nautica first, then DKNY, Eddie Bauer,
Vince Camuto, Ben Sherman, Geoffrey Beene, U.S. Polo Assn., Chaps, Reebok, then any other), with
the biggest sales first inside each brand.

Pure functions: plain data in, plain data or xlsx bytes out. Nothing is read or sent here.
"""
import io
from datetime import date

import amazon_skus as K

BRANDS = {'NA': 'Nautica', 'NT': 'Nautica', 'DK': 'DKNY', 'EB': 'Eddie Bauer', 'VC': 'Vince Camuto',
          'BE': 'Ben Sherman', 'GB': 'Geoffrey Beene', 'US': 'U.S. Polo Assn.', 'CH': 'Chaps', 'RB': 'Reebok',
          'KL': 'Karl Lagerfeld', 'VD': 'Von Dutch'}
BRAND_ORDER = ['Nautica', 'DKNY', 'Eddie Bauer', 'Vince Camuto', 'Ben Sherman', 'Geoffrey Beene', 'U.S. Polo Assn.',
               'Chaps', 'Reebok']
COLUMNS = ('Invoice Date', 'Customer', 'SKU', 'Territory', 'Distribution Method', 'Brand', 'Unit Price', 'Gross Sales',
           'Quantity', 'Expenses', 'Discounts', 'Net Profit+COG', 'Unit Price', 'Exemption Reason', 'FOB', 'Currency')
INVOICE_DATE = date(2026, 1, 2)          # the same constant on every tab of his workbook
TERRITORY = 'United States of America, its territories and possessions'
EXPENSE_NOTE = 'Returns, Advertising, FBA Costs, Referral Fees, Storage Fees'


def _money(v):
    try:
        return float(str(v).replace(',', '').strip() or 0)
    except (TypeError, ValueError):
        return 0.0


def _int(v):
    try:
        return int(float(str(v).strip() or 0))
    except (TypeError, ValueError):
        return 0


def order_sums(rows):
    """{seller SKU: {'units', 'sales', 'promo', 'asin'}} from Amazon's orders report rows: cancelled orders
    and lines left out, and orders from other channels (multi-channel fulfilment) too, exactly as
    the agent counts units sold. sales = the item price Amazon reports for the line (all units);
    promo = the item promotion discount. No order number, buyer or address is kept."""
    out = {}
    for r in rows:
        if str(r.get('order-status') or '').strip().lower() == 'cancelled':
            continue
        if str(r.get('item-status') or '').strip().lower() == 'cancelled':
            continue
        # Amazon.com only (Dec 3 2026): Amazon.ca and Amazon.com.mx orders shipped from US stock come
        # through in their own currency and are not in MRP's US numbers
        channel = str(r.get('sales-channel') or '').strip().lower()
        if channel and channel != 'amazon.com':
            continue
        if str(r.get('currency') or 'USD').strip().upper() not in ('', 'USD'):
            continue
        sku = str(r.get('sku') or '').strip()
        if not sku:
            continue
        s = out.setdefault(sku, {'units': 0, 'sales': 0.0, 'promo': 0.0, 'asin': ''})
        s['asin'] = s['asin'] or str(r.get('asin') or '').strip().upper()
        s['units'] += _int(r.get('quantity'))
        s['sales'] += _money(r.get('item-price'))
        s['promo'] += abs(_money(r.get('item-promotion-discount')))
    return out


def brand_of(sku):
    """The brand name from the style number: AM + brand code (AMNA... -> Nautica)."""
    base = K.base_of(sku)
    return BRANDS.get(base[2:4], base[2:4] or 'Other')


def by_parent(sums, parent_of, asin_of, expenses=None):
    """MRP's "Group by Parent": one row per parent listing (a standalone listing is its own parent).
    sums: {sku: {'units', 'sales', 'promo'}}; asin_of: sku -> ASIN; parent_of: ASIN -> parent ASIN
    or ''; expenses: {parent ASIN: dollars} when the finance and ads data are connected, else None.
    Rows are in David's brand order, biggest sales first inside a brand."""
    groups = {}
    for sku, s in sums.items():
        if not s['units'] and not s['sales']:
            continue
        asin = str(asin_of(sku) or s.get('asin') or '').upper()      # a listing since closed keeps its order's ASIN
        parent = str(parent_of(asin) or '').upper() or asin or K.base_of(sku)
        g = groups.setdefault(parent, {'asin': parent, 'units': 0, 'sales': 0.0, 'promo': 0.0, 'skus': [], 'brands': {}})
        g['units'] += s['units']
        g['sales'] += s['sales']
        g['promo'] += s.get('promo', 0.0)
        g['skus'].append(sku)
        b = brand_of(sku)
        g['brands'][b] = g['brands'].get(b, 0.0) + s['sales'] + s['units']
    rows = []
    for g in groups.values():
        brand = max(g['brands'], key=lambda b: g['brands'][b]) if g['brands'] else 'Other'
        exp = None if expenses is None else round(float(expenses.get(g['asin'], 0.0)), 2)
        rows.append({'asin': g['asin'], 'brand': brand, 'units': g['units'], 'sales': round(g['sales'], 2),
                     'promo': round(g['promo'], 2), 'price': round(g['sales'] / g['units'], 2) if g['units'] else 0.0,
                     'expenses': exp, 'skus': sorted(g['skus'])})
    order = {b: i for i, b in enumerate(BRAND_ORDER)}
    rows.sort(key=lambda r: (order.get(r['brand'], len(order)), r['brand'], -r['sales']))
    return rows


def month_tab(rows, month, tab_name=None):
    """xlsx bytes: one tab in David's monthly layout for `month` ('YYYY-MM'). Expenses left blank
    (and K, L, M with them) for rows that have none yet."""
    import openpyxl
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    y, m = int(month[:4]), int(month[5:7])
    name = tab_name or f"Amazon Report {date(y, m, 1):%B}"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = name[:31]
    head_fill = PatternFill('solid', fgColor='ADD8E6')
    thin = Side(style='thin', color='BFBFBF')
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    for i, c in enumerate(COLUMNS, start=1):
        cell = ws.cell(row=1, column=i, value=c)
        cell.font, cell.fill, cell.border = Font(bold=True), head_fill, border
        cell.alignment = Alignment(wrap_text=True, vertical='top')
    for i, w in enumerate((12, 10, 10, 30, 14, 16, 10, 12, 10, 12, 12, 14, 10, 40, 12, 8), start=1):
        ws.column_dimensions[get_column_letter(i)].width = w
    r = 2
    for row in rows:
        values = [INVOICE_DATE, 'Amazon', 'Assorted', TERRITORY, 'Amazon 3P', row['brand'], row['price'],
                  round(row['sales']), row['units'], None if row.get('expenses') is None else round(row['expenses'])]
        for i, v in enumerate(values, start=1):
            ws.cell(row=r, column=i, value=v).border = border
        ws.cell(row=r, column=1).number_format = 'm/d/yyyy'
        if row.get('expenses') is not None:
            ws.cell(row=r, column=11, value=f'=J{r}+(0.02*H{r})-(I{r}*5.5)')
            ws.cell(row=r, column=12, value=f'=H{r}-K{r}')
            ws.cell(row=r, column=13, value=f'=L{r}/I{r}' if row['units'] else None)
        for i, v in ((14, EXPENSE_NOTE), (15, 'Amazon FBA'), (16, 'USD')):
            ws.cell(row=r, column=i, value=v)
        for i in range(11, 17):
            ws.cell(row=r, column=i).border = border
        r += 1
    last = r - 1
    total = r + 1                                  # a blank spacer row, then the totals
    ws.cell(row=total, column=5, value='Total: ').font = Font(bold=True)
    if last >= 2:
        for col in 'HIJKL':
            c = ws[f'{col}{total}']
            c.value = f'=SUM({col}2:{col}{last})'
            c.font = Font(bold=True)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def compare(rows, reference):
    """Each parent's sales and units next to a reference month (David's MRP rows: [{asin, sales,
    units, ...}]), for checking the agent's numbers against MRP's before it replaces MRP."""
    ref = {str(x['asin']).upper(): x for x in reference}
    mine = {r['asin']: r for r in rows}
    out = []
    for asin in sorted(set(ref) | set(mine), key=lambda a: -float((ref.get(a) or mine.get(a) or {}).get('sales', 0))):
        a, b = mine.get(asin) or {}, ref.get(asin) or {}
        out.append({'asin': asin, 'brand': a.get('brand') or b.get('brand'),
                    'sales': a.get('sales', 0.0), 'mrp_sales': b.get('sales', 0), 'units': a.get('units', 0),
                    'mrp_units': b.get('units', 0)})
    return out

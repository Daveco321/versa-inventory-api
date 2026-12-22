"""ATS Rack Report (David, Dec 22 2026): the rack lists, the saved copy and the changes
between two reports. Offline, synthetic styles only (ZZ customer prefix)."""
import os
import sys
import unittest
from datetime import date, datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import ats_racks  # noqa: E402
import ats_racks_pdf  # noqa: E402
from tjx_ats import TjxAtsBuilder  # noqa: E402
from tjx_display import TjxDisplay  # noqa: E402

NOW = datetime(2026, 12, 22, 9, 0)


def inv(sku, brand='DKNY', jtw=0, tr=0, incoming=0, committed=0):
    return {'sku': sku, 'brand': brand, 'brand_abbr': brand, 'brand_full': brand, 'jtw': jtw, 'tr': tr, 'dcw': 0,
            'qa': 0, 'incoming': incoming, 'committed': committed, 'allocated': 0}


def lot(style, units, etd=None, arrival=None, ref='TF26900', wh='TR', **extra):
    row = {'production': ref, 'poName': '', 'style': style, 'units': units, 'brand': 'DKNY', 'etd': etd,
           'etd_raw': etd, 'arrival': arrival, 'port_dated': bool(arrival), 'fob_flag': False, 'fob_note': '',
           'shipmentNo': '', 'warehouse': wh, 'fob_pickup': False}
    row.update(extra)
    return row


def build(inventory, production, orders=None):
    display = TjxDisplay({}, {}, [], catalog_customers=[])
    b = TjxAtsBuilder(inventory, production, [], [], [], {}, [], orders if orders is not None else [],
                      display, NOW)
    return ats_racks.build_racks(b, lambda sku: sku.endswith('-M'))


class RackLists(unittest.TestCase):
    def test_a_style_is_on_a_rack_only_with_35_units_or_more(self):
        racks = build([inv('ZZDKPK901SLS', jtw=35), inv('ZZDKPK902SLS', jtw=34),
                       inv('ZZDKPK903SLS', incoming=500), inv('ZZDKPK904SLS', incoming=20)],
                      [lot('ZZDKPK903SLS', 500, '2027-01-05'), lot('ZZDKPK904SLS', 20, '2027-01-05')])
        self.assertEqual([c['sku'] for c in racks['warehouse']], ['ZZDKPK901SLS'])
        self.assertEqual([c['sku'] for c in racks['overseas']], ['ZZDKPK903SLS'])

    def test_overseas_card_carries_ex_factory_and_arrival_per_delivery(self):
        racks = build([inv('ZZDKPK903SLS', incoming=900)],
                      [lot('ZZDKPK903SLS', 600, '2027-02-01', ref='TF26901'),
                       lot('ZZDKPK903SLS', 300, '2026-12-14', '2027-01-20', ref='TF26902')])
        c = racks['overseas'][0]
        self.assertEqual(c['ats'], 900)
        # soonest arrival first; an undated-port lot arrives ex-factory + 55 days
        self.assertEqual([(d['etd'], d['arrival'], d['ats']) for d in c['deliveries']],
                         [('2026-12-14', '2027-01-20', 300), ('2027-02-01', '2027-03-28', 600)])

    def test_a_partial_carton_row_counts_with_its_style(self):
        racks = build([inv('ZZDKPK905SLS', jtw=20), inv('ZZDKPK905SLS-V', tr=20)], [])
        self.assertEqual([(c['sku'], c['ats'], c['warehouses']) for c in racks['warehouse']],
                         [('ZZDKPK905SLS', 40, 'JTW, TR')])
        self.assertEqual(racks['gross']['ZZDKPK905SLS'][:3], [40, 0, 40])

    def test_by_size_rows_are_left_out(self):
        racks = build([inv('ZZDKPK906SLS-M', jtw=500)], [])
        self.assertEqual(racks['warehouse'], [])
        self.assertNotIn('ZZDKPK906SLS-M', racks['gross'])

    def test_fob_pickup_lot_prints_its_ledger_date_and_no_arrival(self):
        racks = build([inv('ZZDKPK907SLS', incoming=400)],
                      [lot('ZZDKPK907SLS', 400, None, None, wh='FOB', fob_pickup=True, fob_flag=True,
                           fob_note='FOB Pickup', etd_raw='2027-03-10')])
        d = racks['overseas'][0]['deliveries'][0]
        self.assertEqual((d['etd'], d['arrival'], d.get('fob')), ('2027-03-10', None, True))

    def test_cards_sort_by_brand_then_fabric_and_serial(self):
        racks = build([inv('ZZDKTS002SLS', jtw=100), inv('YYDKPK001SLS', jtw=100), inv('ZZDKPK001SLS', jtw=100),
                       inv('ZZNASU001SLS', brand='NAUTICA', jtw=100)], [])
        self.assertEqual([c['sku'] for c in racks['warehouse']],
                         ['ZZNASU001SLS', 'YYDKPK001SLS', 'ZZDKPK001SLS', 'ZZDKTS002SLS'])


class Changes(unittest.TestCase):
    def setUp(self):
        self.then = build([inv('ZZDKPK901SLS', jtw=500),                      # stays
                           inv('ZZDKPK902SLS', jtw=500),                      # sells out
                           inv('ZZDKPK903SLS', jtw=500),                      # drops under 35
                           inv('ZZDKPK904SLS', incoming=900),                 # lands
                           inv('ZZDKPK905SLS', incoming=900),                 # cancelled off production
                           inv('ZZDKPK906SLS', jtw=600, committed=-600)],     # held, freed later
                          [lot('ZZDKPK904SLS', 900, '2026-11-01'), lot('ZZDKPK905SLS', 900, '2027-02-01')])
        self.snap = ats_racks.snapshot(self.then, '2026-12-15', '2026-12-15T09:00:00')
        self.now = build([inv('ZZDKPK901SLS', jtw=500),
                          inv('ZZDKPK902SLS', jtw=500, committed=-500),
                          inv('ZZDKPK903SLS', jtw=20),
                          inv('ZZDKPK904SLS', jtw=900),
                          inv('ZZDKPK906SLS', jtw=600),
                          inv('ZZDKPK907SLS', incoming=300),                  # new production
                          inv('ZZDKPK908SLS', jtw=300)],                      # new in the warehouse
                         [lot('ZZDKPK907SLS', 300, '2027-03-01')])
        self.ch = ats_racks.diff(self.snap, self.now)

    def why(self, rack, kind):
        return {c['sku']: c['why'] for c in self.ch[rack][kind]}

    def test_added_to_the_warehouse_rack(self):
        self.assertEqual(self.why('warehouse', 'added'),
                         {'ZZDKPK904SLS': 'Arrived from overseas', 'ZZDKPK906SLS': 'Back in ATS',
                          'ZZDKPK908SLS': 'New in the warehouse'})

    def test_removed_from_the_warehouse_rack(self):
        self.assertEqual(self.why('warehouse', 'removed'),
                         {'ZZDKPK902SLS': 'Sold or allocated in full', 'ZZDKPK903SLS': 'Only 20 left, under 35'})

    def test_overseas_rack_changes(self):
        self.assertEqual(self.why('overseas', 'added'), {'ZZDKPK907SLS': 'New on production'})
        self.assertEqual(self.why('overseas', 'removed'),
                         {'ZZDKPK904SLS': 'Arrived in the warehouse', 'ZZDKPK905SLS': 'No longer on production'})

    def test_a_removed_card_is_drawn_from_the_saved_copy(self):
        gone = next(c for c in self.ch['overseas']['removed'] if c['sku'] == 'ZZDKPK905SLS')
        self.assertEqual((gone['ats'], gone['deliveries'][0]['etd'], gone['deliveries'][0]['arrival']),
                         (900, '2027-02-01', '2027-03-28'))

    def test_nothing_changes_against_itself_and_none_without_a_saved_copy(self):
        same = ats_racks.diff(ats_racks.snapshot(self.now, '2026-12-22'), self.now)
        self.assertEqual([len(same[r][k]) for r in same for k in same[r]], [0, 0, 0, 0])
        none = ats_racks.diff(None, self.now)
        self.assertEqual([len(none[r][k]) for r in none for k in none[r]], [0, 0, 0, 0])
        self.assertFalse(ats_racks.valid_snapshot({'wh': {}}))

    def test_summary_counts_styles_units_and_changes(self):
        s = ats_racks.summarize(self.now, self.ch)
        t = s['total']
        self.assertEqual((t['wh_styles'], t['wh_units'], t['os_styles'], t['os_units']), (4, 2300, 1, 300))
        self.assertEqual((t['wh_added'], t['wh_removed'], t['os_added'], t['os_removed']), (3, 2, 1, 2))
        self.assertEqual(sum(r['wh_styles'] for r in s['brands']), 4)

    def test_snapshot_survives_json(self):
        import json
        snap = json.loads(json.dumps(ats_racks.snapshot(self.then, date(2026, 12, 15))))
        self.assertTrue(ats_racks.valid_snapshot(snap))
        again = ats_racks.diff(snap, self.now)
        self.assertEqual({c['sku'] for c in again['warehouse']['removed']}, {'ZZDKPK902SLS', 'ZZDKPK903SLS'})


class Pdf(unittest.TestCase):
    def test_pdf_draws_every_section_and_no_em_dash(self):
        then = build([inv('ZZDKPK901SLS', jtw=500), inv('ZZDKPK905SLS', incoming=900)],
                     [lot('ZZDKPK905SLS', 900, '2027-02-01')])
        now = build([inv('ZZDKPK901SLS', jtw=500), inv('ZZDKPK908SLS', jtw=300),
                     inv('ZZDKPK907SLS', incoming=300)], [lot('ZZDKPK907SLS', 300, '2027-03-01')])
        ch = ats_racks.diff(ats_racks.snapshot(then, '2026-12-15'), now)
        report = {'date_label': 'Dec 22, 2026', 'since_label': 'Dec 15, 2026', 'as_of_label': 'Dec 22, 2026 9:00 AM ET',
                  'min_units': 35, 'racks': now, 'changes': ch, 'summary': ats_racks.summarize(now, ch),
                  'has_baseline': True}
        pdf, pages = ats_racks_pdf.render(report, lambda sku, brand: None)
        self.assertTrue(pdf.startswith(b'%PDF'))
        # cover + add WH + add OS + pull OS + warehouse book + overseas book
        self.assertEqual(pages, 6)
        for mod in (ats_racks_pdf, ats_racks):
            with open(mod.__file__, encoding='utf-8') as f:
                self.assertNotIn('—', f.read())


if __name__ == '__main__':
    unittest.main()

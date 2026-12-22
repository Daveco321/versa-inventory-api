"""amazon_skus.py: David's Amazon SKU rules (AM prefix, prepack vs single size, -FBA/-FBM,
neck/sleeve to letter sizes, -V partial cartons). Synthetic style numbers only."""
import os
import sys
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import amazon_skus as K  # noqa: E402


class SplitTests(unittest.TestCase):

    def test_spacing_and_case_are_normalised(self):
        self.assertEqual('AMZZOX975SLB-XL', K.norm_sku(' amzzox975slb - xl '))

    def test_markers_and_sizes(self):
        self.assertEqual(('AMZZSU901SLS', 'L', 'FBA'), tuple(K.split_sku('AMZZSU901SLS-L-FBA')))
        self.assertEqual(('AMZZSU901SLS', 'M', 'FBM'), tuple(K.split_sku('AMZZSU901SLS-M-FBM')))
        self.assertEqual(('AMZZSU901SLS', '', ''), tuple(K.split_sku('AMZZSU901SLS')))
        self.assertEqual(('AMZZSU901SLS', 'MT', ''), tuple(K.split_sku('AMZZSU901SLS-MT')))
        self.assertEqual(('AMZZSU901SLS', 'XXL', 'FBA'), tuple(K.split_sku('amzzsu901sls - xxl - fba')))

    def test_neck_codes_stay_as_written(self):
        self.assertEqual(('AMZZCD902RFB', '1616.53233', ''), tuple(K.split_sku('AMZZCD902RFB-1616.53233')))
        self.assertEqual(('AMZZSU903SLS', '1515.553435', ''), tuple(K.split_sku('AMZZSU903SLS-1515.553435')))

    def test_fit_codes(self):
        self.assertEqual('SL', K.fit_code('AMZZSU901SLS'))
        self.assertEqual('RF', K.fit_code('AMZZCD902RFB'))
        self.assertEqual('SS', K.fit_code('AMZZLC904SSS'))
        self.assertEqual('', K.fit_code('NOSERIAL'))


class NeckTests(unittest.TestCase):

    def test_three_ways_of_writing_mt(self):
        for code in ('1515.53435', '1515.3435', '1515.553435'):
            self.assertEqual('MT', K.neck_to_alpha(code, 'SL'), code)
        self.assertEqual('15-15.5 / 34-35', K.parse_neck('1515.553435').label)

    def test_slim_scale(self):
        expect = {'1414.53233': 'S', '1515.53233': 'M', '1515.53435': 'MT', '1616.53233': 'L',
                  '1616.53435': 'LT', '1717.53435': 'XL'}
        for code, size in expect.items():
            self.assertEqual(size, K.neck_to_alpha(code, 'SL'), code)

    def test_regular_scale_has_talls_and_no_xxlt(self):
        codes = ['1515.53233', '1515.53435', '1616.53233', '1616.53435', '1717.53233', '1717.53435', '1818.53435']
        self.assertEqual(['M', 'MT', 'L', 'LT', 'XL', 'XLT', 'XXL'], [K.neck_to_alpha(c, 'RF') for c in codes])

    def test_unknown_codes_are_not_guessed(self):
        self.assertIsNone(K.neck_to_alpha('1515.52930', 'SL'))     # unknown sleeve
        self.assertIsNone(K.neck_to_alpha('2020.53233', 'SL'))     # unknown neck
        self.assertIsNone(K.neck_to_alpha('XL', 'SL'))
        self.assertIsNone(K.alpha_size('1515.52930', 'SL'))
        self.assertEqual('LT', K.alpha_size('lt', 'SL'))


class StockTests(unittest.TestCase):

    def test_only_am_whole_cartons_are_amazon_stock(self):
        self.assertTrue(K.is_amazon_stock('AMZZSU901SLS'))
        self.assertTrue(K.is_amazon_stock('amzzsu901sls-1515.53233'))
        self.assertFalse(K.is_amazon_stock('ROZZSU901SLS'))          # a store account's goods
        self.assertFalse(K.is_amazon_stock('AMZZSU901SLS-V'))        # partial carton
        self.assertTrue(K.is_partial_carton('BUZZYD905RFD - V'))

    def test_size_order(self):
        sizes = ['XXL', 'LT', 'S', 'XL', 'MT', 'M', 'XLT', 'L', 'ODD']
        self.assertEqual(['S', 'M', 'MT', 'L', 'LT', 'XL', 'XLT', 'XXL', 'ODD'], sorted(sizes, key=K.size_rank))

    def test_alpha_index_keeps_the_exact_warehouse_row(self):
        idx = K.alpha_index(['AMZZSU903SLS-1515.553435', 'AMZZSU903SLS-1616.53233', 'AMZZSU903SLS',
                             'AMZZLC904SSS-M', 'AMZZSU903SLS-1515.52930'])
        self.assertEqual(['AMZZSU903SLS-1515.553435'], idx[('AMZZSU903SLS', 'MT')])
        self.assertEqual(['AMZZSU903SLS-1616.53233'], idx[('AMZZSU903SLS', 'L')])
        self.assertEqual(['AMZZLC904SSS-M'], idx[('AMZZLC904SSS', 'M')])
        self.assertEqual(3, len(idx))       # the base row and the unknown code are not sizes


class PantsTests(unittest.TestCase):
    # Dec 22 2026: the first Amazon pants. Amazon's seller SKU writes waist and inseam as four
    # digits (style-3028); every pants size used to come back unread, so pants were never planned.
    RUN = ['30/28', '30/30', '30/32', '32/28', '32/30', '32/32', '34/28', '34/30', '34/32', '36/28', '36/30',
           '36/32', '38/30', '38/32']

    def test_the_seller_sku_is_waist_then_inseam(self):
        self.assertEqual(('AMZZPPP01SRS', '3028', ''), tuple(K.split_sku('AMZZPPP01SRS-3028')))
        self.assertEqual(('AMZZPPP01SRS', '3832', 'FBA'), tuple(K.split_sku('amzzppp01srs - 3832 - fba')))
        self.assertEqual('30/28', K.alpha_size('3028', 'SR'))
        self.assertEqual('38/32', K.alpha_size('3832', 'SR'))
        self.assertEqual('30/28', K.alpha_size('30/28', 'SR'))           # already read: stays as it is
        self.assertEqual(self.RUN, [K.alpha_size(s.replace('/', ''), 'SR') for s in self.RUN])

    def test_however_a_pants_size_is_written(self):
        for text in ('3028', '30X28', '30x28', '30 x 28', '30/28', '30 / 28', '30W 28L', '30W x 28L'):
            self.assertEqual('30/28', K.waist_size(text), text)
        self.assertEqual('30/28', K.show_size('3028'))
        self.assertEqual('MT', K.show_size('MT'))
        self.assertEqual('', K.show_size(''))

    def test_a_number_that_is_no_pants_size_is_not_guessed(self):
        for text in ('1515', '2030', '3040', '6230', '30', '302', '30288', 'XL', '', None,
                     '1515.53233', '15-15.5 / 34-35', '38 x Reg'):
            self.assertIsNone(K.waist_size(text), text)
        self.assertIsNone(K.alpha_size('1515', 'SL'))                    # still an unread neck code

    def test_shirt_sizes_read_as_before(self):
        self.assertEqual('M', K.alpha_size('1515.53233', 'SL'))
        self.assertEqual('XLT', K.alpha_size('1717.53435', 'RF'))
        self.assertEqual('XL', K.alpha_size('xl', 'SL'))

    def test_sizes_sort_by_waist_then_inseam_after_the_letter_sizes(self):
        mixed = ['38/32', '32/28', 'XL', '30/32', '3030', '30/28', 'S', '34/30', 'ODD']
        self.assertEqual(['S', 'XL', '30/28', '3030', '30/32', '32/28', '34/30', '38/32', 'ODD'],
                         sorted(mixed, key=K.size_rank))
        self.assertEqual(self.RUN, sorted(reversed(self.RUN), key=K.size_rank))

    def test_pants_are_known_by_their_serial_not_their_fit(self):
        self.assertTrue(K.is_pants('AMZZPPP01SRS'))                      # P01 serial; SR here is no sleeve
        self.assertTrue(K.is_pants('amzzppp10srs-3028'[:12]))
        self.assertTrue(K.is_pants('AMZZBA905SLS'))                      # a bottoms fabric
        self.assertFalse(K.is_pants('AMZZPK903SRS'))                     # a short sleeve shirt in the SR fit
        self.assertFalse(K.is_pants('AMZZSU901SLS'))
        self.assertFalse(K.is_pants(''))
        self.assertEqual('SR', K.fit_code('AMZZPPP01SRS'))

    def test_a_carton_mix_reads_clearly(self):
        self.assertEqual('S4 M8 MT4', K.pack_text([('S', 4), ('M', 8), ('MT', 4)]))
        self.assertEqual('S4/M8/MT4', K.pack_text([('S', 4), ('M', 8), ('MT', 4)], '/'))
        self.assertEqual('30/28 2, 30/30 3, 30/32 3', K.pack_text([('30/28', 2), ('30/30', 3), ('30/32', 3)], '/'))
        self.assertEqual('', K.pack_text([]))

    def test_a_sized_pants_row_at_the_warehouse_is_found(self):
        # the platform writes a sized pants row style-32X30; Amazon's seller SKU is style-3230
        self.assertEqual(('AMZZPPP01SRS', '32X30', ''), tuple(K.split_sku('amzzppp01srs - 32x30')))
        self.assertEqual('AMZZPPP01SRS', K.base_of('AMZZPPP01SRS-44X30'))
        self.assertEqual('32/30', K.alpha_size('32X30', 'SR'))
        idx = K.alpha_index(['AMZZPPP01SRS', 'AMZZPPP01SRS-32X30', 'AMZZPPP01SRS-3230-FBA', 'AMZZPPP01SRS-99X99'])
        self.assertEqual({('AMZZPPP01SRS', '32/30'): ['AMZZPPP01SRS-32X30', 'AMZZPPP01SRS-3230-FBA']}, idx)
        self.assertFalse(K.is_amazon_stock('AMZZPPP01SRS-44X30-V'))      # a partial carton, as ever


if __name__ == '__main__':
    unittest.main()

"""Tests for Niger ECVMA 2014–15 sub-100g full-tiya cereal quotes (GH #2636).

Two tiers:
  1. Synthetic tests (always run, data-free): verify ``screen_full_tiya_cereal_grams``,
     ``flag_sub_100g_full_tiya_cereals``, ``full_tiya_cereal_lookup``, and
     ``compare_full_tiya_withholding`` preserve native values by default and
     accurately report removed/changed cells and log price-per-kg shifts under
     the opt-in 100 g review screen.
  2. Held-data aggregate verification (runs when Niger 2011–12 and 2014–15 CS07
     blobs are present locally or S3 credentials are configured; skips cleanly
     at collection time in data-free CI): pins the exact GH #2636 counts,
     neighbor-slot structure, 2011–12 zero-count check, and withholding shift.
"""
from __future__ import annotations

import os
import sys

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.paths import countries_root, data_root


def _load_niger_diagnostics():
    mod_dir = str(countries_root() / 'Niger' / '_')
    if mod_dir not in sys.path:
        sys.path.insert(0, mod_dir)
    import niger_diagnostics
    return niger_diagnostics


def _niger_cs07_available() -> bool:
    """True if required Niger 2011–12 & 2014–15 CS07 L1 blobs exist locally."""
    if os.environ.get('AWS_ACCESS_KEY_ID') and os.environ.get('AWS_SECRET_ACCESS_KEY'):
        return True
    base = countries_root() / 'Niger'
    cache = data_root() / 'dvc-cache'
    required = (
        '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta.dvc',
        '2011-12/Data/NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta.dvc',
        '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta.dvc',
        '2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/COMPRIXC07P2.dta.dvc',
    )
    for rel in required:
        sidecar = base / rel
        if not sidecar.is_file():
            return False
        meta = yaml.safe_load(sidecar.read_text(encoding='utf-8'))
        md5 = meta['outs'][0]['md5']
        if not (cache / md5[:2] / md5[2:]).is_file():
            return False
    return True


_requires_cs07 = pytest.mark.skipif(
    not _niger_cs07_available(),
    reason='requires Niger 2011-12 & 2014-15 CS07 blobs in L1 cache or S3 creds',
)


def _synthetic_community_prices() -> pd.DataFrame:
    """Synthetic CS07 community_prices covering all three GH #2636 patterns."""
    rows = [
        # Site S1 visit 1: normal peer maize + sub-100g millet (23.2 g, decimal shift)
        ('2014-15', 'S1', 'Maïs en grain', 'Gramme', '7013', 1, 1, 800.0, 2360.0),
        ('2014-15', 'S1', 'Mil', 'Gramme', '7022', 1, 1, 600.0, 23.2),
        # Site S2 visit 2: slot 1 normal gram (2905 g) + slot 2 sub-100g (1 g) on same row
        ('2014-15', 'S2', 'Maïs en grain', 'Gramme', '7013', 2, 1, 400.0, 2905.0),
        ('2014-15', 'S2', 'Maïs en grain', 'Gramme', '7013', 2, 2, 450.0, 1.0),
        # Site S3 visit 2: 7013 has 1 g, 7014 has normal 2837 g -> cell survives, median moves
        ('2014-15', 'S3', 'Maïs en grain', 'Gramme', '7013', 2, 1, 900.0, 1.0),
        ('2014-15', 'S3', 'Maïs en grain', 'Gramme', '7014', 2, 1, 900.0, 2837.0),
        # Site S4 visit 2: sole reading for Sorgho at 3 g -> withholding removes cell
        ('2014-15', 'S4', 'Sorgho', 'Gramme', '7053', 2, 1, 300.0, 3.0),
        # Non-gram unit (Kg) and non-tiya variety (7011 sack) must be ignored
        ('2014-15', 'S4', 'Mil', 'Kg', '7022', 2, 1, 350.0, 3.0),
        ('2014-15', 'S4', 'Maïs en grain', 'Gramme', '7011', 2, 1, 500.0, 50.0),
        # Non-positive quantity / price must be ignored
        ('2014-15', 'S4', 'Mil', 'Gramme', '7022', 2, 1, 500.0, 0.0),
    ]
    df = pd.DataFrame(
        rows, columns=['t', 'v', 'j', 'u', 'variety', 'visit', 'obs', 'Price', 'Quantity']
    )
    return df.set_index(['t', 'v', 'j', 'u', 'variety', 'visit', 'obs'])


class TestFullTiyaSynthetic:
    def test_screen_preserves_input_and_flags_sub_100g_only(self):
        nd = _load_niger_diagnostics()
        cp = _synthetic_community_prices()
        before = cp.copy(deep=True)

        screened = nd.screen_full_tiya_cereal_grams(cp, threshold_g=100.0, waves=('2014-15',))
        # Input DataFrame is never mutated.
        assert cp.equals(before)
        # 7 positive gram full-tiya cereal rows (Kg, sack 7011, and zero qty excluded).
        assert len(screened) == 7
        flagged = nd.flag_sub_100g_full_tiya_cereals(cp, threshold_g=100.0, waves=('2014-15',))
        assert len(flagged) == 4
        assert flagged['Quantity'].tolist() == [23.2, 1.0, 1.0, 3.0]

        # On Site S2 variety 7013, slot 2 (1 g) shares the row with slot 1 (2905 g).
        s2_flag = flagged.loc[flagged['v'].eq('S2')].iloc[0]
        assert int(s2_flag['sibling_slots_n']) == 2
        assert float(s2_flag['sibling_max_g']) == pytest.approx(2905.0)
        assert float(s2_flag['same_site_cereal_median_g']) == pytest.approx(2905.0)

        # On Site S4 Sorgho, no >=100 g cereal peer exists in that site/visit.
        s4_flag = flagged.loc[flagged['v'].eq('S4')].iloc[0]
        assert int(s4_flag['sibling_slots_n']) == 1
        assert pd.isna(s4_flag['same_site_cereal_median_g'])

    def test_lookup_default_preserves_native_values_and_withholding_is_opt_in(self):
        nd = _load_niger_diagnostics()
        cp = _synthetic_community_prices()

        native = nd.full_tiya_cereal_lookup(cp, min_quantity_g=None, waves=('2014-15',))
        # 5 cells: (S1, Maïs, 1), (S1, Mil, 1), (S2, Maïs, 2), (S3, Maïs, 2), (S4, Sorgho, 2).
        assert len(native) == 5
        # S1 Mil keeps the native 23.2 g reading -> 600 / 0.0232 XOF/kg.
        assert float(native.loc[('2014-15', 'S1', 'Mil', 1), 'mass_kg']) == pytest.approx(0.0232)
        assert float(native.loc[('2014-15', 'S1', 'Mil', 1), 'price_per_kg']) == pytest.approx(600.0 / 0.0232)

        # Withholding visit-2 sub-100g slots removes (S4, Sorgho, 2) and changes S2 & S3.
        cmp = nd.compare_full_tiya_withholding(cp, threshold_g=100.0, visits=(2,), waves=('2014-15',))
        assert cmp['flagged_slots'] == 3
        assert len(cmp['removed_cells']) == 1
        assert ('2014-15', 'S4', 'Sorgho', 2) in cmp['removed_cells'].index
        assert len(cmp['changed_cells']) == 2
        assert ('2014-15', 'S2', 'Maïs en grain', 2) in cmp['changed_cells'].index
        assert ('2014-15', 'S3', 'Maïs en grain', 2) in cmp['changed_cells'].index
        # Check exact log shift on S2: before median ppk = mean(400/2.905, 450/0.001) = 225068.85,
        # after = 400/2.905 = 137.6936 -> abs(log(before/after)) = 7.3991.
        s2_before_ppk = 0.5 * (400.0 / 2.905 + 450.0 / 0.001)
        s2_after_ppk = 400.0 / 2.905
        expected_dlog = abs(np.log(s2_before_ppk) - np.log(s2_after_ppk))
        assert cmp['max_abs_dlog_price_per_kg'] == pytest.approx(expected_dlog, rel=1e-6)
        assert round(cmp['max_abs_dlog_price_per_kg'], 2) == 7.40

    def test_invalid_thresholds_raise(self):
        nd = _load_niger_diagnostics()
        cp = _synthetic_community_prices()
        with pytest.raises(ValueError, match='positive'):
            nd.screen_full_tiya_cereal_grams(cp, threshold_g=0)
        with pytest.raises(ValueError, match='positive'):
            nd.full_tiya_cereal_lookup(cp, min_quantity_g=-5)


@_requires_cs07
class TestNigerHeldCS07TiyaGrams:
    def test_2014_15_and_2011_12_counts_and_native_preservation(self):
        import lsms_library as ll

        nd = _load_niger_diagnostics()
        niger = ll.Country('Niger')
        cp = niger.community_prices(waves=['2011-12', '2014-15'])

        # 2011-12 visits 1 & 2 have zero sub-100g full-tiya cereal gram slots.
        s11 = nd.screen_full_tiya_cereal_grams(cp, threshold_g=100.0, waves=('2011-12',))
        assert int(s11['visit'].eq(1).sum()) == 524
        assert int(s11['visit'].eq(2).sum()) == 568
        assert int(s11['sub_threshold_gram'].sum()) == 0

        # 2014-15 visit 1: 1 of 942; visit 2: 7 of 1,133.
        s14 = nd.screen_full_tiya_cereal_grams(cp, threshold_g=100.0, waves=('2014-15',))
        assert int(s14['visit'].eq(1).sum()) == 942
        assert int(s14['visit'].eq(2).sum()) == 1133

        flagged = s14.loc[s14['sub_threshold_gram']].copy()
        assert len(flagged) == 8
        v1 = flagged.loc[flagged['visit'].eq(1)]
        v2 = flagged.loc[flagged['visit'].eq(2)]
        assert len(v1) == 1
        assert v1['variety'].iloc[0] == '7022'
        assert float(v1['Price'].iloc[0]) == pytest.approx(600.0)
        assert float(v1['Quantity'].iloc[0]) == pytest.approx(23.2, abs=1e-4)
        assert float(v1['price_per_kg'].iloc[0]) == pytest.approx(25862.07, abs=0.5)

        assert len(v2) == 7
        assert set(v2['variety']) == {'7013', '7014', '7022', '7053'}
        assert int(v2['Quantity'].eq(1.0).sum()) == 4
        assert int(v2['Quantity'].eq(3.0).sum()) == 3
        assert float(v2['Price'].min()) == pytest.approx(300.0)
        assert float(v2['Price'].max()) == pytest.approx(900.0)
        assert int(v2['obs'].eq(1).sum()) == 6
        assert int(v2['obs'].eq(2).sum()) == 1
        # All 8 native readings are preserved without inferred-gram derivation.
        assert flagged['second_entry_disagrees'].eq(False).all()
        assert flagged['Derivation'].isna().all()

    def test_neighbor_slot_structure_on_the_8_raw_rows(self):
        nd = _load_niger_diagnostics()
        raw_11 = nd.inspect_cs07_neighbor_slots('2011-12', threshold_g=100.0)
        assert raw_11.empty

        raw_14 = nd.inspect_cs07_neighbor_slots('2014-15', threshold_g=100.0)
        assert len(raw_14) == 8
        assert int(raw_14['visit'].eq(1).sum()) == 1
        assert int(raw_14['visit'].eq(2).sum()) == 7
        assert (raw_14['unit_code'] == 2).all()
        # Exactly one row (visit 2, variety 7013, slot 2 at 450 XOF / 1 g) shares
        # CS07Q03 == 2 with a gram-scale sibling slot (slot 1 at 400 XOF / 2,905 g).
        with_sib = raw_14.loc[raw_14['has_gram_scale_sibling']]
        assert len(with_sib) == 1
        assert int(with_sib['visit'].iloc[0]) == 2
        assert with_sib['variety'].iloc[0] == '7013'
        assert int(with_sib['slot'].iloc[0]) == 2
        assert float(with_sib['slot1_price'].iloc[0]) == pytest.approx(400.0)
        assert float(with_sib['slot1_qty'].iloc[0]) == pytest.approx(2905.0)
        assert float(with_sib['slot2_price'].iloc[0]) == pytest.approx(450.0)
        assert float(with_sib['slot2_qty'].iloc[0]) == pytest.approx(1.0)
        # All other 7 rows have zero positive sibling slots on the same row.
        assert int(raw_14['n_positive_sibling_slots'].eq(0).sum()) == 7

    def test_withholding_diagnostic_reproduces_gh2636_shifts(self):
        import lsms_library as ll

        nd = _load_niger_diagnostics()
        cp = ll.Country('Niger').community_prices(waves=['2014-15'])

        # Visit-2 withholding diagnostic (exact GH #2636 wording):
        cmp_v2 = nd.compare_full_tiya_withholding(cp, threshold_g=100.0, visits=(2,), waves=('2014-15',))
        assert cmp_v2['flagged_slots'] == 7
        assert len(cmp_v2['removed_cells']) == 4
        assert (cmp_v2['removed_cells'].index.get_level_values('visit') == 2).all()
        assert len(cmp_v2['changed_cells']) == 2
        assert round(cmp_v2['max_abs_dlog_price_per_kg'], 2) == 7.40

        # Withholding all 8 (visits 1 & 2) also removes the 1 visit-1 Mil cell.
        cmp_all = nd.compare_full_tiya_withholding(cp, threshold_g=100.0, visits=None, waves=('2014-15',))
        assert cmp_all['flagged_slots'] == 8
        assert len(cmp_all['removed_cells']) == 5
        assert len(cmp_all['changed_cells']) == 2
        assert round(cmp_all['max_abs_dlog_price_per_kg'], 2) == 7.40

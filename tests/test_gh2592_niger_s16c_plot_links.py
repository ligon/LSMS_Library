"""Tests for Niger EHCVM 2021–22 Section 16C vs 16A plot-link audit (GH #2592).

Two tiers:
  1. Synthetic edge-case tests (always run, data-free): verify all 5 plot-link
     checks, partial vs complete share sums > 100, unmatched 16C plot keys,
     household conflict propagation, and preservation of native codes/shares.
  2. Held-data verification (runs when Niger 2021–22 s16a/s16c/s16d blobs are
     present locally or S3 credentials are configured; skips cleanly at
     collection time in data-free CI): pins every aggregate count in GH #2592,
     exact 1:1 ``production_obs == SourceObservation`` linkage, opt-in
     ``crop_production`` screening without mutation, and conservation of all
     1,818 Section 16D sales totalling 104,959,545 FCFA.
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


def _niger_2021_s16_available() -> bool:
    """True if Niger 2021–22 s16a/s16c/s16d L1 blobs exist locally."""
    if os.environ.get('AWS_ACCESS_KEY_ID') and os.environ.get('AWS_SECRET_ACCESS_KEY'):
        return True
    base = countries_root() / 'Niger' / '2021-22' / 'Data'
    cache = data_root() / 'dvc-cache'
    for name in ('s16a_me_ner2021.dta.dvc', 's16c_me_ner2021.dta.dvc', 's16d_me_ner2021.dta.dvc'):
        sidecar = base / name
        if not sidecar.is_file():
            return False
        meta = yaml.safe_load(sidecar.read_text(encoding='utf-8'))
        md5 = meta['outs'][0]['md5']
        if not (cache / md5[:2] / md5[2:]).is_file():
            return False
    return True


_requires_s16 = pytest.mark.skipif(
    not _niger_2021_s16_available(),
    reason='requires Niger 2021-22 s16a/s16c/s16d blobs in L1 cache or S3 creds',
)


def _synthetic_s16a_s16c():
    """Synthetic 16A/16C fixture exercising every GH #2592 condition."""
    s16a = pd.DataFrame([
        # HH 1-1 (vague 1): plot 1_1 clean (2 crops, principal=1, shares 60+40=100)
        dict(grappe=1, menage=1, vague=1, s16aq00=1, s16aq02=1, s16aq03=1, s16aq07=2, s16aq08=1),
        # HH 1-2 (vague 1): plot 1_1 count mismatch (16A says 2, 16C has 3) + repeated crop + shares>100 (complete)
        dict(grappe=1, menage=2, vague=1, s16aq00=1, s16aq02=1, s16aq03=1, s16aq07=2, s16aq08=1),
        # HH 1-3 (vague 1): plot 1_1 principal crop absent (16A says 5, 16C has 2) + both stand types + shares>100 with blank
        dict(grappe=1, menage=3, vague=1, s16aq00=1, s16aq02=1, s16aq03=1, s16aq07=2, s16aq08=5),
        # HH 1-4 (vague 1): has matched plot 1_1 (clean) AND unmatched plot 2_1 in 16C -> HouseholdPlotConflict is NA
        dict(grappe=1, menage=4, vague=1, s16aq00=1, s16aq02=1, s16aq03=1, s16aq07=1, s16aq08=1),
        # HH 2-1 (vague 2): clean pure stand
        dict(grappe=2, menage=1, vague=2, s16aq00=1, s16aq02=1, s16aq03=1, s16aq07=1, s16aq08=3),
    ])
    s16c = pd.DataFrame([
        # Uncoded blank row at source_pos=0 (must be captured before filter, excluded from coded)
        dict(grappe=1, menage=1, vague=1, s16cq02=np.nan, s16cq03=np.nan, s16cq04=np.nan, s16cq07=np.nan, s16cq08=np.nan),
        # HH 1-1 plot 1_1: clean mixed stand
        dict(grappe=1, menage=1, vague=1, s16cq02=1, s16cq03=1, s16cq04=1, s16cq07=2, s16cq08=60.0),
        dict(grappe=1, menage=1, vague=1, s16cq02=1, s16cq03=1, s16cq04=2, s16cq07=2, s16cq08=40.0),
        # HH 1-2 plot 1_1: 3 lines (count mismatch), crop 1 repeated, complete shares 50+40+30=120 > 100
        dict(grappe=1, menage=2, vague=1, s16cq02=1, s16cq03=1, s16cq04=1, s16cq07=2, s16cq08=50.0),
        dict(grappe=1, menage=2, vague=1, s16cq02=1, s16cq03=1, s16cq04=1, s16cq07=2, s16cq08=40.0),
        dict(grappe=1, menage=2, vague=1, s16cq02=1, s16cq03=1, s16cq04=2, s16cq07=2, s16cq08=30.0),
        # HH 1-3 plot 1_1: principal crop 5 absent, both stands (1 & 2), partial shares (110 + NaN > 100)
        dict(grappe=1, menage=3, vague=1, s16cq02=1, s16cq03=1, s16cq04=2, s16cq07=1, s16cq08=np.nan),
        dict(grappe=1, menage=3, vague=1, s16cq02=1, s16cq03=1, s16cq04=3, s16cq07=2, s16cq08=110.0),
        # HH 1-4 plot 1_1 (clean) and plot 2_1 (unmatched to 16A)
        dict(grappe=1, menage=4, vague=1, s16cq02=1, s16cq03=1, s16cq04=1, s16cq07=1, s16cq08=np.nan),
        dict(grappe=1, menage=4, vague=1, s16cq02=2, s16cq03=1, s16cq04=4, s16cq07=1, s16cq08=np.nan),
        # HH 2-1 plot 1_1 (vague 2, clean)
        dict(grappe=2, menage=1, vague=2, s16cq02=1, s16cq03=1, s16cq04=3, s16cq07=1, s16cq08=np.nan),
    ])
    return s16a, s16c


class TestPlotLinksSynthetic:
    def test_five_checks_and_unmatched_key_edge_cases(self):
        nd = _load_niger_diagnostics()
        s16a, s16c = _synthetic_s16a_s16c()
        obs = pd.Series([f'row:dvc:synth:{k}' for k in range(len(s16c))], dtype='string')

        lines, plots = nd.niger_2021_s16c_plot_checks_from_raw(s16a, s16c, source_obs=obs)
        # 11 raw rows -> 10 coded rows, source_pos starts at 1 (0 was uncoded).
        assert len(lines) == 10
        assert lines['source_pos'].tolist() == list(range(1, 11))
        assert lines['SourceObservation'].is_unique
        # Shares are never rescaled and codes are preserved.
        hh2_shares = lines.loc[lines['i'].eq('E_1002'), 'percent_planted'].tolist()
        assert hh2_shares == [50.0, 40.0, 30.0]

        # 6 distinct plot keys: 5 matched, 1 unmatched.
        assert len(plots) == 6
        assert int(plots['MatchedTo16A'].sum()) == 5
        assert int((~plots['MatchedTo16A']).sum()) == 1

        # Clean HH 1-1 plot 1_1
        p11 = plots.loc[('2021-22', 'E_1001', '1_1')]
        assert bool(p11['MatchedTo16A']) is True
        assert bool(p11['AnyFiveChecks']) is False
        assert bool(p11['HouseholdPlotConflict']) is False

        # HH 1-2 plot 1_1: count mismatch, repeated crop, complete shares > 100
        p12 = plots.loc[('2021-22', 'E_1002', '1_1')]
        assert bool(p12['CropCountMismatch']) is True
        assert bool(p12['PrincipalCropAbsent']) is False
        assert bool(p12['RepeatedCropCode']) is True
        assert bool(p12['SharesOver100']) is True
        assert bool(p12['PartialShares']) is False
        assert bool(p12['AnyFiveChecks']) is True

        # HH 1-3 plot 1_1: principal absent, both stand types, partial shares > 100
        p13 = plots.loc[('2021-22', 'E_1003', '1_1')]
        assert bool(p13['CropCountMismatch']) is False
        assert bool(p13['PrincipalCropAbsent']) is True
        assert bool(p13['BothStandTypes']) is True
        assert bool(p13['SharesOver100']) is True
        assert bool(p13['PartialShares']) is True
        assert bool(p13['AnyFiveChecks']) is True

        # HH 1-4: plot 2_1 is unmatched -> 16A checks NA; household conflict is NA on BOTH plots
        p14_unmatched = plots.loc[('2021-22', 'E_1004', '2_1')]
        assert bool(p14_unmatched['MatchedTo16A']) is False
        assert pd.isna(p14_unmatched['CropCountMismatch'])
        assert pd.isna(p14_unmatched['PrincipalCropAbsent'])
        assert pd.isna(p14_unmatched['HouseholdPlotConflict'])
        assert pd.isna(plots.loc[('2021-22', 'E_1004', '1_1'), 'HouseholdPlotConflict'])

    def test_s16d_reconciliation_synthetic_with_exact_duplicates(self):
        nd = _load_niger_diagnostics()
        s16d = pd.DataFrame([
            dict(grappe=1, menage=1, s16dq01=1, s16dq06=10000.0),
            dict(grappe=1, menage=1, s16dq01=1, s16dq06=10000.0),  # exact dup
            dict(grappe=1, menage=2, s16dq01=2, s16dq06=25000.0),
            dict(grappe=1, menage=3, s16dq01=3, s16dq06=np.nan),
        ])
        cp = pd.DataFrame(
            [
                ('2021-22', 'E_1001', '1_1', 'Mil', 'Tiya', 'shelled', 'row:dvc:x:0', 10000.0),
                ('2021-22', 'E_1002', 'Farm-level', 'Sorgho', 'Unknown', 'unknown_condition', 'unresolved_observation', 25000.0),
            ],
            columns=['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs', 'Value_sold'],
        ).set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs'])
        rec = nd.reconcile_niger_2021_s16d_sales(cp, s16d_codes=s16d)
        assert rec['n_raw_s16d'] == 4
        assert rec['n_dedup_s16d'] == 3
        assert rec['n_sales_s16d'] == 2
        assert rec['total_fcfa_s16d'] == pytest.approx(35000.0)
        assert rec['reconciles'] is True


@_requires_s16
class TestNiger2021HeldPlotLinks:
    def test_exact_gh2592_counts_and_fieldwork_group_1_scope(self):
        from lsms_library.local_tools import get_dataframe

        nd = _load_niger_diagnostics()
        base = countries_root() / 'Niger' / '2021-22' / 'Data'
        raw_s16c = get_dataframe(base / 's16c_me_ner2021.dta', convert_categoricals=False, missing_codes=False)
        assert len(raw_s16c) == 16468

        lines, plots = nd.niger_2021_plot_link_flags(include_lines=True)
        assert len(lines) == 12933
        assert lines['SourceObservation'].is_unique
        assert len(plots) == 5727

        matched = plots.loc[plots['MatchedTo16A']]
        unmatched = plots.loc[~plots['MatchedTo16A']]
        assert len(matched) == 5723
        assert len(unmatched) == 4
        assert int(unmatched['n_lines'].sum()) == 9
        assert (unmatched['FieldworkGroup'] == 1).all()

        # Exact GH #2592 matched-key counts:
        assert int(matched['CropCountMismatch'].sum()) == 1654
        assert int(matched['PrincipalCropAbsent'].sum()) == 867
        assert int(matched['Either16ADiscrepancy'].sum()) == 1865
        assert int(matched['SharesOver100'].sum()) == 554
        assert int((matched['SharesOver100'] & ~matched['PartialShares']).sum()) == 526
        assert int((matched['SharesOver100'] & matched['PartialShares']).sum()) == 28
        assert int(matched['RepeatedCropCode'].sum()) == 554
        assert int(matched['BothStandTypes'].sum()) == 156

        flagged = matched.loc[matched['AnyFiveChecks']]
        assert len(flagged) == 1887
        assert int(flagged['n_lines'].sum()) == 4294
        assert flagged.index.get_level_values('i').nunique() == 772
        # Every flagged key is in fieldwork group 1.
        assert (flagged['FieldworkGroup'] == 1).all()

    def test_crop_production_1to1_link_opt_in_screen_and_s16d_reconciliation(self):
        import lsms_library as ll
        from lsms_library.country import Wave

        nd = _load_niger_diagnostics()
        niger = ll.Country('Niger')
        w21 = Wave('2021-22', '2021-22', niger)
        cp21 = w21.grab_data('crop_production')
        pl21 = w21.grab_data('plantings')

        # production_obs is unique across all 12,933 served plot rows and matches
        # plantings.SourceObservation 1:1.
        assert cp21.index.is_unique
        is_farm = cp21.index.get_level_values('plot_id') == 'Farm-level'
        assert int((~is_farm).sum()) == 12933
        assert int(is_farm.sum()) == 553
        plot_obs = cp21.index.get_level_values('production_obs')[~is_farm]
        assert plot_obs.is_unique
        assert set(plot_obs) == set(pl21['SourceObservation'])

        # Attach opt-in plot-link flags onto a copy of crop_production without mutation.
        cp_before = cp21.copy(deep=True)
        screened = nd.niger_2021_plot_link_flags(crop_production=cp21)
        assert cp21.equals(cp_before)
        assert screened.index.equals(cp21.index)
        # All original numeric values and sales are preserved bit-for-bit.
        assert screened['Quantity'].equals(cp21['Quantity'])
        assert screened['Value_sold'].equals(cp21['Value_sold'])
        # Farm-level rows carry NA on all plot-link flags.
        assert screened.loc[is_farm, list(nd.PLOT_LINK_FLAG_COLUMNS)].isna().all().all()
        # Plot-level flags match plantings 1:1 on all 12,933 coded lines.
        pl_by_obs = pl21.set_index('SourceObservation')
        sc_plot = screened.loc[~is_farm]
        sc_obs = sc_plot.index.get_level_values('production_obs')
        for col in ('CropCountMismatch', 'PrincipalCropAbsent', 'RepeatedCropCode',
                    'BothStandTypes', 'SharesOver100', 'PartialShares', 'HouseholdPlotConflict'):
            assert sc_plot[col].reset_index(drop=True).equals(
                pl_by_obs.loc[sc_obs, col].reset_index(drop=True)
            ), col

        # All 1,818 Section 16D household-crop sales reconcile to 104,959,545 FCFA.
        rec = nd.reconcile_niger_2021_s16d_sales(cp21)
        assert rec['n_raw_s16d'] == 12232
        assert rec['n_sales_s16d'] == 1818
        assert rec['n_sales_served'] == 1818
        assert rec['total_fcfa_s16d'] == pytest.approx(104959545.0)
        assert rec['total_fcfa_served'] == pytest.approx(104959545.0)
        assert rec['n_plot_row_sales'] == 1265
        assert rec['plot_row_fcfa'] == pytest.approx(68629070.0)
        assert rec['n_farm_level_sales'] == 553
        assert rec['farm_level_fcfa'] == pytest.approx(36330475.0)
        assert rec['reconciles'] is True

    def test_data_scheme_qualifies_2021_22_plot_match_completeness(self):
        scheme_text = (countries_root() / 'Niger' / '_' / 'data_scheme.yml').read_text(encoding='utf-8')
        assert 'verified 100% join on the EHCVM waves' not in scheme_text
        assert 'fieldwork group 1' in scheme_text
        assert 'GH #2592' in scheme_text
        assert '104,959,545' in scheme_text

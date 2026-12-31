"""GH #1696 audit tests: non-ISA EHCVM parcel ``fertilizer_rate`` (Senegal,
CotedIvoire), ``s16a`` parcel rollout readiness (Benin, Togo, Guinea-Bissau),
and Guinea-Bissau Portuguese DAP labels.

Offline tests use prefixed synthetic IDs (``syn_hh_*`` / ``syn_ea_*``) only.
Held-data tests are marked ``@pytest.mark.requires_s3`` and share one
module-scoped report.
"""
from __future__ import annotations

import unittest.mock
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _ehcvm_nonisa_parcel_fertilizer_audit as audit
from lsms_library import transformations as T


def _synthetic_ehcvm_parcel_frames(
    country: str,
    *,
    labelled: bool = False,
    attrs: bool = True,
    dap_label: str = 'DAP',
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build synthetic EHCVM ``{field}_{parcel}`` frames with prefixed non-numeric IDs."""
    rows = [
        # Parcel 1_1: 100% mass-convertible (Urea 10 kg on 2 ha -> 2.3 N kg/ha, 5.0 prod kg/ha)
        ('2018-19', 'syn_hh_01', '1_1', 'Urea', '(not crop-specific)', 'Kilogramme', 10.0),
        # Parcel 1_2: same field '1', different parcel '2' (NPK 20 kg on 4 ha -> 0.85 N, 5.0 prod)
        ('2018-19', 'syn_hh_01', '1_2', 'NPK', '(not crop-specific)', 'Kilogramme', 20.0),
        # Parcel 2_1: mixed partial-mass (DAP catch-all 30 kg + Urea 2 generic Sac on 10 ha)
        ('2018-19', 'syn_hh_02', '2_1', dap_label, '(not crop-specific)', 'Kilogramme', 30.0),
        ('2018-19', 'syn_hh_02', '2_1', 'Urea', '(not crop-specific)', 'Sac', 2.0),
        # Parcel 2_2: 0% convertible (generic Sac only)
        ('2018-19', 'syn_hh_02', '2_2', 'NPK', '(not crop-specific)', 'Sac', 3.0),
        # Farm-level s16b household row: must never receive a parcel rate
        ('2018-19', 'syn_hh_01', 'Farm-level', 'Urea', '(not crop-specific)', 'Kilogramme', 99.0),
    ]
    pi = pd.DataFrame(
        rows,
        columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity'],
    ).set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])
    pf = pd.DataFrame(
        {
            't': ['2018-19'] * 4,
            'i': ['syn_hh_01', 'syn_hh_01', 'syn_hh_02', 'syn_hh_02'],
            'plot_id': ['1_1', '1_2', '2_1', '2_2'],
            'Area': [2.0, 4.0, 10.0, 5.0],
        }
    ).set_index(['t', 'i', 'plot_id'])
    if labelled:
        pi = pd.concat({country: pi}, names=['country'])
        pf = pd.concat({country: pf}, names=['country'])
    elif attrs:
        pi.attrs['country'] = pf.attrs['country'] = country
    return pi, pf


class TestOfflineLiteralLandKeyAndPartialMass:
    """Offline synthetic tests for `_FERTILIZER_LITERAL_LAND_COUNTRIES` and partial-mass."""

    @pytest.mark.parametrize('country', ['Senegal', 'CotedIvoire'])
    def test_current_nonisa_default_truncates_at_underscore_and_warns(self, country):
        assert country not in T._FERTILIZER_LITERAL_LAND_COUNTRIES
        assert country in T._YIELD_LITERAL_LAND_COUNTRIES
        pi, pf = _synthetic_ehcvm_parcel_frames(country)
        with pytest.warns(T.PlotGrainMismatchWarning, match='NO value in common'):
            got = T.fertilizer_rate(pi, pf, nutrient='N', on='parcel')
        assert got.empty
        # Explicit on='plot' joins whole keys cleanly
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            by_plot = T.fertilizer_rate(pi, pf, nutrient='N', on='plot')
        assert list(by_plot.index.get_level_values('plot_id')) == ['1_1', '1_2', '2_1']
        assert 'Farm-level' not in by_plot.index.get_level_values('plot_id')

    @pytest.mark.parametrize('country', ['Senegal', 'CotedIvoire'])
    @pytest.mark.parametrize('labelled', [False, True])
    @pytest.mark.parametrize('nutrient', ['N', 'product'])
    def test_simulated_literal_inclusion_matches_on_plot_exact(
        self, country, labelled, nutrient
    ):
        pi, pf = _synthetic_ehcvm_parcel_frames(
            country,
            labelled=labelled,
            dap_label='DAP et autres engrais inorganiques' if country == 'Senegal' else 'DAP',
        )
        sim_set = T._FERTILIZER_LITERAL_LAND_COUNTRIES | frozenset({country})
        with unittest.mock.patch.object(T, '_FERTILIZER_LITERAL_LAND_COUNTRIES', sim_set):
            with warnings.catch_warnings():
                warnings.simplefilter('error', T.PlotGrainMismatchWarning)
                got = T.fertilizer_rate(pi, pf, nutrient=nutrient, on='parcel')
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            expected = T.fertilizer_rate(pi, pf, nutrient=nutrient, on='plot').rename_axis(
                index={'plot_id': 'parcel'}
            )
        pd.testing.assert_frame_equal(got, expected, check_exact=True)
        # Distinct parcels of field '1' keep their own areas (no field pooling)
        parcels = list(got.index.get_level_values('parcel'))
        assert parcels == ['1_1', '1_2', '2_1']
        assert 'Farm-level' not in parcels
        assert '2_2' not in parcels
        if nutrient == 'N':
            np.testing.assert_allclose(
                got['Nitrogen_kg_per_ha'].to_numpy(),
                [10.0 * 0.46 / 2.0, 20.0 * 0.17 / 4.0, 30.0 * 0.18 / 10.0],
            )
            if country == 'Senegal':
                assert 'DAP et autres engrais inorganiques' in got.attrs['nitrogen_assumed_share']
        else:
            np.testing.assert_allclose(
                got['Fertilizer_kg_per_ha'].to_numpy(),
                [10.0 / 2.0, 20.0 / 4.0, 30.0 / 10.0],
            )
            assert 'nitrogen_assumed_share' not in got.attrs

    def test_synthetic_partial_mass_record_separates_full_partial_and_none(self):
        pi, _ = _synthetic_ehcvm_parcel_frames(
            'Senegal',
            dap_label='DAP et autres engrais inorganiques',
        )
        # Drop Farm-level to inspect parcel-only partial accounting cleanly
        pi_parcels = pi.loc[pi.index.get_level_values('plot_id') != 'Farm-level']
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            nk = T.nitrogen_kg(pi_parcels)
        pp = nk.attrs['nitrogen_partial_plots']
        assert pp['plots_served'] == 3
        assert pp['plots_partial'] == 1
        assert pp['plots_none'] == 1
        assert pp['lines_omitted']['no_unit_factor'] == 2
        assert pp['partial']['no_unit_factor'] == [['2018-19', 'syn_hh_02', '2_1']]
        assert pp['none']['no_unit_factor'] == [['2018-19', 'syn_hh_02', '2_2']]

    def test_synthetic_guinea_bissau_portuguese_dap_both_waves_unmatched_until_keyed(self):
        rows = [
            ('2018-19', 'syn_hh_01', '1_1', 'DAP e outros adubos inorgânicos', '(not crop-specific)', 'Quilograma', 10.0),
            ('2021-22', 'syn_hh_02', '1_1', 'DAP e outros fertilizantes inorgânicos', '(not crop-specific)', 'Quilograma', 20.0),
            ('2018-19', 'syn_hh_01', '1_2', 'Urea', '(not crop-specific)', 'Quilograma', 5.0),
        ]
        pi = pd.DataFrame(
            rows,
            columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity'],
        ).set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])
        pi.attrs['country'] = 'Guinea-Bissau'
        pi.attrs['unit_kg'] = {'quilograma': 1.0, 'grama': 0.001}

        with pytest.warns(T.NutrientCoverageWarning):
            nk_base = T.nitrogen_kg(pi)
        unmatched = nk_base.attrs['nitrogen_input_match']['unmatched_labels']
        assert 'DAP e outros adubos inorgânicos' in unmatched
        assert 'DAP e outros fertilizantes inorgânicos' in unmatched
        # 'adubo' is in _FERTILIZER_LABEL_HINTS, so 2018-19 counts as no_share;
        # 'fertilizante' is not, so the 2021-22 spelling is not counted there.
        assert 'adubo' in T._FERTILIZER_LABEL_HINTS
        assert 'fertilizante' not in T._FERTILIZER_LABEL_HINTS
        assert nk_base.attrs['nitrogen_partial_plots']['lines_omitted']['no_share'] == 1
        np.testing.assert_allclose(nk_base['Nitrogen_kg'].sum(), 5.0 * 0.46)

        ext = dict(T._NITROGEN_CONTENT)
        ext['dap e outros adubos inorgânicos'] = 0.18
        ext['dap e outros fertilizantes inorgânicos'] = 0.18
        with warnings.catch_warnings():
            warnings.simplefilter('error', T.NutrientCoverageWarning)
            nk_ext = T.nitrogen_kg(pi, nitrogen_content=ext)
        assert len(nk_ext) == 3
        np.testing.assert_allclose(nk_ext['Nitrogen_kg'].sum(), 5.0 * 0.46 + 30.0 * 0.18)


class TestOfflineProjection:
    def test_a_wave_without_a_dap_label_is_refused(self):
        with pytest.raises(ValueError, match='2021-22'):
            audit.build_s16a_parcel_plot_inputs(
                'Senegal', ['2018-19', '2021-22'], dap_label_by_wave={'2018-19': 'DAP'}
            )

    @pytest.fixture
    def tiny_country(self, monkeypatch):
        """Two raw households, two parcels each, in the shape of Senegal 2018-19."""
        s16a = pd.DataFrame({
            'grappe': [1, 1, 1, 1], 'menage': [1, 1, 2, 2],
            's16aq02': [1, 1, 1, 1], 's16aq03': [1, 2, 1, 2],
            's16aq22': [2, 2, 2, 2],
        })
        state = {'ids': {}, 'area': [2.0, 4.0, 1.0, 5.0], 'pid': ['1_1', '1_2', '1_1', '1_2']}

        def features(country):
            hh = audit.format_ehcvm_household_id(country, '2018-19', s16a)
            return pd.DataFrame({'t': '2018-19', 'i': hh, 'plot_id': state['pid'],
                                 'Area': state['area']}).set_index(['t', 'i', 'plot_id'])

        monkeypatch.setattr(audit, 'load_updated_ids', lambda c: state['ids'])
        monkeypatch.setattr(audit, 'load_s16a_pair', lambda c, w: (s16a, s16a))
        monkeypatch.setattr(audit, 'load_country_plot_features', features)
        return state

    def test_key_presence_counts_absent_and_repeated_keys(self, tiny_country):
        got = audit.audit_s16a_key_presence('Senegal', '2018-19')
        assert (got['matched_keys'], got['in_s16a_not_pf'], got['in_pf_not_s16a']) == (4, 0, 0)
        assert (got['dup_keys'], got['plot_features_dup_keys']) == (0, 0)

        tiny_country['pid'] = ['1_1', '1_1', '1_1', '1_3']
        got = audit.audit_s16a_key_presence('Senegal', '2018-19')
        assert (got['matched_keys'], got['in_s16a_not_pf'], got['in_pf_not_s16a']) == (2, 2, 1)
        assert (got['plot_features_rows'], got['plot_features_dup_keys']) == (4, 1)

    def test_a_crosswalk_that_merges_households_is_counted(self, tiny_country):
        tiny_country['ids'] = {'2018-19': {'1002': '1001'}}
        got = audit.audit_s16a_key_presence('Senegal', '2018-19')
        assert got['households_merged_by_updated_ids'] == 1
        assert got['dup_keys'] == 2


class TestOfflineCacheClosureAndNoCoupling:
    """Offline AST, `_BUILD_TRANSFORMS`, and `framework_imports_fingerprint` closure checks."""

    def test_no_build_closure_or_script_reaches_the_audit(self):
        res = audit.audit_build_closure_coupling()
        assert res['build_transforms_checked'] == len(_build_registry._BUILD_TRANSFORMS)
        assert res['build_transforms_hits'] == []
        assert res['country_script_ast_hits'] == []
        assert res['country_script_text_hits'] == []
        assert res['framework_imports_fingerprint_moved'] == []
        assert res['framework_importers_of_audit_module'] == []
        assert res['no_coupling_found'] is True


@pytest.fixture(scope='module')
def held_full_audit() -> dict:
    """The full read-only audit, run once for this module."""
    return audit.run_full_audit()


@pytest.mark.requires_s3
class TestHeldPartASenegalAndCotedIvoire:
    """Held-data verification for GH #1696 Item 4 Step 1 & Item 2 (Senegal, CotedIvoire)."""

    @pytest.mark.parametrize('country', ['Senegal', 'CotedIvoire'])
    def test_served_plot_inputs_currently_lacks_plot_id(self, held_full_audit, country):
        info = held_full_audit['served_grain'][country]
        assert info['plot_inputs_has_plot_id'] is False
        assert "no 'plot_id' level" in (info['current_fertilizer_rate_error'] or '')
        assert info['plot_inputs_waves'] == ['2018-19', '2021-22']
        assert info['plot_features_waves'] == ['2018-19', '2021-22']

    def test_cotedivoire_cilss_waves_have_zero_plot_interaction(self, held_full_audit):
        cilss = held_full_audit['cotedivoire_cilss']
        assert cilss['zero_interaction'] is True
        assert set(cilss['per_wave']) == {'1985-86', '1986-87', '1987-88', '1988-89'}

    @pytest.mark.parametrize(
        'country,wave,expected_matched',
        [
            ('Senegal', '2018-19', 7712),
            ('Senegal', '2021-22', 6112),
            ('CotedIvoire', '2018-19', 14415),
            ('CotedIvoire', '2021-22', 15220),
        ],
    )
    def test_s16a_parcel_keys_are_all_present_in_plot_features(
        self, held_full_audit, country, wave, expected_matched
    ):
        ki = held_full_audit['key_presence'][f'{country}/{wave}']
        assert ki['bad_keys'] == 0
        assert ki['dup_keys'] == 0
        assert ki['plot_features_dup_keys'] == 0
        assert ki['households_merged_by_updated_ids'] == 0
        assert ki['all_keys_field_parcel_format'] is True
        assert ki['plot_features_wired'] is True
        assert ki['matched_keys'] == expected_matched
        assert ki['in_s16a_not_pf'] == 0
        assert ki['match_pct'] == 100.0

    @pytest.mark.parametrize(
        'country,w18_rows,w21_rows',
        [
            ('Senegal', 911, 678),
            ('CotedIvoire', 1228, 1056),
        ],
    )
    def test_literal_land_key_fertilizer_rate_before_and_after(
        self, held_full_audit, country, w18_rows, w21_rows
    ):
        res = held_full_audit['part_a_fertilizer_rates'][country]
        assert res['currently_in_literal_set'] is False
        assert res['augmented_on_parcel_n_rows'] == 0
        assert res['augmented_on_parcel_product_rows'] == 0
        assert res['augmented_on_parcel_mismatch_warnings'] == 2
        assert res['simulated_on_parcel_mismatch_warnings'] == 0
        for flag in (
            'literal_equals_plot_n', 'literal_equals_plot_product',
            'literal_equals_plot_pooled_n', 'literal_equals_plot_pooled_product',
            'pooled_equals_country_n', 'pooled_equals_country_product',
        ):
            assert res[flag] is True, flag
        assert res['farm_level_excluded'] is True
        assert res['by_wave']['2018-19']['N']['rows'] == w18_rows
        assert res['by_wave']['2021-22']['N']['rows'] == w21_rows
        assert res['pooled']['N']['rows'] == w18_rows + w21_rows
        assert res['pooled']['product']['rows'] == w18_rows + w21_rows

    @pytest.mark.parametrize('country', ['Senegal', 'CotedIvoire'])
    def test_partial_mass_counts_equal_rate_counts(self, held_full_audit, country):
        pm = held_full_audit['part_a_partial_mass'][country]
        fr = held_full_audit['part_a_fertilizer_rates'][country]
        for w in ('2018-19', '2021-22'):
            bw = pm['by_wave'][w]
            assert (
                bw['full_mass_convertible']
                + bw['mixed_partial_mass']
                + bw['all_unconvertible']
                == bw['inorganic_positive_parcels']
            )
            pos_a = bw['with_positive_area']  # counts only, not the same parcels by key
            assert (
                pos_a['full_mass_convertible'] + pos_a['mixed_partial_mass']
                == fr['by_wave'][w]['N']['rows']
            )
            assert bw['mixed_partial_mass'] > 0
            assert bw['all_unconvertible'] > bw['full_mass_convertible']


@pytest.mark.requires_s3
class TestHeldPartBBeninTogoAndGuineaBissau:
    """Held-data verification for GH #1696 Item 4 Step 2 (Benin, Togo, Guinea-Bissau)."""

    @pytest.mark.parametrize('country', ['Benin', 'Togo', 'Guinea-Bissau'])
    def test_served_plot_inputs_currently_s16b_only(self, held_full_audit, country):
        info = held_full_audit['served_grain'][country]
        assert info['plot_inputs_has_plot_id'] is False
        assert "no 'plot_id' level" in (info['current_fertilizer_rate_error'] or '')

    @pytest.mark.parametrize(
        'country,wave,wired,expected_matched',
        [
            ('Benin', '2018-19', True, 7588),
            ('Benin', '2021-22', True, 7554),
            ('Togo', '2018', True, 9553),
            ('Togo', '2021-22', True, 9182),
            ('Guinea-Bissau', '2018-19', True, 9873),
            ('Guinea-Bissau', '2021-22', False, 0),
        ],
    )
    def test_part_b_s16a_key_presence(
        self, held_full_audit, country, wave, wired, expected_matched
    ):
        ki = held_full_audit['key_presence'][f'{country}/{wave}']
        assert ki['bad_keys'] == 0
        assert ki['dup_keys'] == 0
        assert ki['plot_features_dup_keys'] == 0
        assert ki['households_merged_by_updated_ids'] == 0
        assert ki['all_keys_field_parcel_format'] is True
        assert ki['plot_features_wired'] is wired
        if wired:
            assert ki['matched_keys'] == expected_matched
            assert ki['in_s16a_not_pf'] == 0
            assert ki['match_pct'] == 100.0
        else:
            assert ki['s16a_content_rows'] == 9030

    def test_benin_2021_s16aq29d1_pattern_and_unlabelled_codes(self, held_full_audit):
        b21 = held_full_audit['part_b_s16a_readiness']['Benin/2021-22']
        anom = b21['s16aq29d1_anomaly']
        assert anom['is_binary_01_only'] is True
        assert anom['positive_when_q27_no'] == 3541
        assert anom['positive_when_q27_yes'] == 3
        assert anom['zero_when_q29d2_populated'] == 11
        assert anom['q29d2_populated_total'] == 13
        # Unlabelled numeric unit codes 5..10 appear in Benin 2021-22 s16aq29a2/c2/d2
        assert 's16aq29a2' in b21['unlabelled_unit_codes']
        assert 's16aq29c2' in b21['unlabelled_unit_codes']
        assert 's16aq29d2' in b21['unlabelled_unit_codes']
        # Corralling code 98 on s16aq24a
        assert b21['sentinels']['eq_98']['s16aq24a'] == 307

        b18 = held_full_audit['part_b_s16a_readiness']['Benin/2018-19']
        assert b18['sentinels']['eq_9999']['s16aq29d1'] == 26
        assert b18['sentinels']['eq_9999']['s16aq24a'] == 2

    def test_togo_sentinels_and_no_weight_in_used_unit_labels(self, held_full_audit):
        t18 = held_full_audit['part_b_s16a_readiness']['Togo/2018']
        t21 = held_full_audit['part_b_s16a_readiness']['Togo/2021-22']
        assert t21['sentinels']['eq_98']['s16aq24a'] == 134
        assert t18['unlabelled_unit_codes'] == {}
        assert t21['unlabelled_unit_codes'] == {}
        assert t18['stated_weight_sacks'] == {}
        assert t21['stated_weight_sacks'] == {}

    def test_guinea_bissau_portuguese_dap_lexical_split_and_excel_forms(self, held_full_audit):
        gnb = held_full_audit['guinea_bissau_portuguese_dap']
        assert gnb['in_current_nitrogen_content'] == {'2018-19': False, '2021-22': False}
        assert gnb['s16b']['2018-19']['inorganic_codes'][6]['labels'] == [
            'DAP e outros adubos inorgânicos'
        ]
        assert gnb['s16b']['2018-19']['inorganic_codes'][6]['applied_rows'] == 41
        assert gnb['s16b']['2021-22']['inorganic_codes'][6]['labels'] == [
            'DAP e outros fertilizantes inorgânicos'
        ]
        assert gnb['s16b']['2021-22']['inorganic_codes'][6]['applied_rows'] == 52

        cf = gnb['served_2018_19_s16b_counterfactual']
        assert cf['base_rows'] == 189
        assert cf['with_portuguese_dap_rows'] == 204
        assert cf['delta_rows'] == 15
        assert cf['delta_nitrogen_kg'] == pytest.approx(81.98856, rel=1e-4)

        ex = gnb['excel_questionnaires_2018_19']
        v1 = ex['gnb_ehcvm1_qnr_household_excel_vague1.xlsx']
        v2 = ex['gnb_ehcvm1_qnr_household_excel_vague2.xlsx']
        assert v1 == v2
        assert 'DAP ou outros adubos químicos' in v1['s16a_q29d_prompt']
        assert 'DAP e outros adubos inorgânicos' in v1['s16b_code6_row']

        # Large recorded values; the unit they are in is not established here (#1531)
        assert gnb['s16a_dap']['2018-19']['positive_parcels'] == 111
        assert gnb['s16a_dap']['2021-22']['positive_parcels'] == 149
        assert gnb['s16a_dap']['2021-22']['s16aq47_gt_100'] == 5990

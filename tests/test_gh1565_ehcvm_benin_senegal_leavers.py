"""Tests for GH #1565: Benin & Senegal 2021-22 panel leavers audit and #1908 simulation.

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data):
     - Exercise ``departed_members_1908`` (flagging, missing-reason tolerance,
       and all three ``ValueError`` refusals).
     - Exercise ``classify_s01_rows`` and ``analyze_s01_anatomy`` separating
       explicit coded leavers, missing-reason leavers, blank preload ghost
       slots, uninterviewed households, and Senegal-style leaked leavers.
     - Exercise ``simulate_1908_adoption`` on a two-wave synthetic roster
       (verifying non-mutation, ``roster_to_characteristics`` equality,
       ``df[df['Departed'].ne(True)]`` filtering, and ``_expand_kinship``).
     - Check statically that no build closure or builder reaches the audit.
  2. ``@pytest.mark.requires_s3`` held-data verification tests:
     - Pin Benin 2021-22's 6,138 leavers (6,137 / 6,138 coded reasons, 14
       labels, 0 blank ghosts, 0 live demographics) and exact
       ``household_characteristics`` invariance.
     - Pin Senegal 2021-22's 15,202 non-``ehcvm_individu`` decomposition
       (15,202 / 15,202 explicit coded leavers across 15 labels, 0 blank
       preload ghosts, 1 leaked leaver with live ``s01q02`` currently served
       in 63,531 vs 63,530) and exact ``household_characteristics`` invariance.
"""
from __future__ import annotations

import ast
import pathlib
import re
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import (
    _build_registry,
    _ehcvm_benin_senegal_leavers_audit as aud,
)
from lsms_library.paths import countries_root
from lsms_library.transformations import roster_to_characteristics


_HEX64_RE = re.compile(r'^[0-9a-f]{64}$')


SYNTHETIC_CLUSTER_IDS = frozenset({'9901', '9909'})
SYNTHETIC_HOUSEHOLD_IDS = frozenset({'9901001', '9901002', 'E2_9901002', '9909009'})


def _synthetic_s01_s00_ind():
    """Synthetic EHCVM-2 s01 + s00 + ehcvm_individu covering every audit branch."""
    s00 = pd.DataFrame({
        'grappe': [9901, 9901],
        'menage': [1, 2],
        'PanelHH': ['Menage Panel', 'Nouveau Ménage'],
        's00q07d': ['Oui', 'Non'],
        's00q07e': ['Oui', 'Non'],
    })
    # Rows:
    # 0: HH (9901,1) pid 1 - preloaded stayer (oui)
    # 1: HH (9901,1) pid 2 - new member (s01q00aa NA, live demog populated)
    # 2: HH (9901,1) pid 3 - explicit coded leaver (non, reason Mariage, all live blank)
    # 3: HH (9901,1) pid 4 - explicit leaver missing reason (non, reason NA, all live blank)
    # 4: HH (9901,1) pid 5 - Senegal-style leaked leaver (non, reason Déménagement, live s01q02 filled!)
    # 5: HH (9901,2) pid 1 - preloaded stayer (oui)
    # 6: HH (9901,2) pid 2 - true blank preload ghost (s01q00aa NA, all live blank, preload filled)
    # 7: HH (9909,9) pid 1 - uninterviewed household absent from s00
    s01 = pd.DataFrame({
        'grappe': [9901, 9901, 9901, 9901, 9901, 9901, 9901, 9909],
        'menage': [1, 1, 1, 1, 1, 2, 2, 9],
        'vague': [1, 1, 1, 1, 1, 2, 2, 2],
        'membres__id': [1, 2, 3, 4, 5, 1, 2, 1],
        's01q00aa': ['oui', pd.NA, 'non', 'non', 'non', 'oui', pd.NA, pd.NA],
        's01q00b': [pd.NA, pd.NA, 'Mariage', pd.NA, 'Déménagement', pd.NA, pd.NA, pd.NA],
        's01q00b_autre': ['', '', '', '', '', '', '', ''],
        's01q00c': [np.nan, np.nan, 12.0, np.nan, 20.0, np.nan, np.nan, np.nan],
        's01q01': ['Masculin', 'Féminin', pd.NA, pd.NA, pd.NA, 'Féminin', pd.NA, pd.NA],
        's01q02': ['Chef de ménage', 'Conjoint ( e )', pd.NA, pd.NA, 'Autres Parents du CM/Conjoint', 'Chef de ménage', pd.NA, pd.NA],
        's01q03a': [1.0, 2.0, np.nan, np.nan, np.nan, 3.0, np.nan, np.nan],
        's01q03b': ['Janvier', 'Février', pd.NA, pd.NA, pd.NA, 'Mars', pd.NA, pd.NA],
        's01q03c': [1980.0, 1985.0, np.nan, np.nan, np.nan, 1990.0, np.nan, np.nan],
        's01q04a': [41.0, 36.0, np.nan, np.nan, np.nan, 31.0, np.nan, np.nan],
        's01q07': ['Marié(e) monogame', 'Marié(e) monogame', pd.NA, pd.NA, pd.NA, 'Célibataire', pd.NA, pd.NA],
        's01q12': ['Oui', 'Oui', pd.NA, pd.NA, pd.NA, 'Oui', pd.NA, pd.NA],
        's01q13': [pd.NA, pd.NA, pd.NA, pd.NA, pd.NA, pd.NA, pd.NA, pd.NA],
        's01qpreload_pid': [1.0, np.nan, 3.0, 4.0, 5.0, 1.0, 2.0, np.nan],
        's01qpreload_sex': ['Masculin', pd.NA, 'Féminin', 'Masculin', 'Masculin', 'Féminin', 'Féminin', pd.NA],
        's01qpreload_age': [38.0, np.nan, 20.0, 15.0, 44.0, 28.0, 10.0, np.nan],
        's01qpreload_relation': ['Chef de ménage', pd.NA, 'Fils, Fille', 'Fils, Fille', 'Frère, sœur', 'Chef de ménage', 'Fils, Fille', pd.NA],
    })
    s01_codes = s01.copy()
    s01_codes['s01q00b'] = [np.nan, np.nan, 2.0, np.nan, 15.0, np.nan, np.nan, np.nan]
    ind = pd.DataFrame({
        'grappe': [9901, 9901, 9901],
        'menage': [1, 1, 2],
        'numind': [1, 2, 1],
    })
    return s01, s01_codes, s00, ind


def _synthetic_two_wave_served_roster():
    """Minimal two-wave served roster (2018-19 + 2021-22) with 1 Senegal-style leaked leaver."""
    idx = pd.MultiIndex.from_tuples(
        [
            ('2018-19', '9901', '9901001', '1'),
            ('2018-19', '9901', '9901001', '2'),
            ('2021-22', '9901', '9901001', '1'),
            ('2021-22', '9901', '9901001', '2'),
            ('2021-22', '9901', '9901001', '5'),  # leaked leaver carrying live Relationship only
            ('2021-22', '9901', 'E2_9901002', '1'),
        ],
        names=['t', 'v', 'i', 'pid'],
    )
    return pd.DataFrame({
        'Sex': pd.array(['m', 'f', 'm', 'f', pd.NA, 'f'], dtype='string'),
        'Age': pd.array([38.0, 33.0, 41.0, 36.0, pd.NA, 31.0], dtype='Float64'),
        'Relationship': pd.array([
            'Chef De Ménage', 'Conjoint ( E )',
            'Chef De Ménage', 'Conjoint ( E )',
            'Autres Parents Du Cm/Conjoint',
            'Chef De Ménage',
        ], dtype='string'),
        'MonthsSpent': pd.array([12.0, 12.0, 12.0, 12.0, pd.NA, 12.0], dtype='Float64'),
        'Generation': pd.array([0, 0, 0, 0, pd.NA, 0], dtype='Int64'),
        'Distance': pd.array([0, 0, 0, 0, pd.NA, 0], dtype='Int64'),
        'Affinity': pd.array(['consanguineal', 'affinal', 'consanguineal', 'affinal', pd.NA, 'consanguineal'], dtype='string'),
    }, index=idx)


class TestOfflineSynthetic:
    def test_departed_members_1908_contract_and_refusals(self):
        dep, reason = aud.departed_members_1908(
            pd.Series(['oui', 'NON', None, ' non ', 'OUI', 'non']),
            pd.Series([None, 'Mariage', None, '  Déménagement ', '', None]),
            pd.Series([12.0, np.nan, 0.0, np.nan, 12.0, np.nan]),
            country='Synthetic',
        )
        assert dep.tolist() == [False, True, False, True, False, True]
        assert str(dep.dtype) == 'boolean'
        assert str(reason.dtype) == 'string'
        assert reason.iloc[1] == 'Mariage'
        assert reason.iloc[3] == 'Déménagement'
        # Missing reason on a leaver (Benin's 1 row) is permitted and stays NA
        assert pd.isna(reason.iloc[5])
        assert reason.isna().tolist() == [True, False, True, False, True, True]

        with pytest.raises(ValueError, match='unknown answers'):
            aud.departed_members_1908(pd.Series(['PEUT-ETRE']), pd.Series([None]), pd.Series([np.nan]))

        with pytest.raises(ValueError, match='s01q00b'):
            aud.departed_members_1908(pd.Series(['oui']), pd.Series(['Mariage']), pd.Series([12.0]))

        with pytest.raises(ValueError, match='registered derivation key'):
            aud.departed_members_1908(pd.Series(['non']), pd.Series(['Mariage']), pd.Series([12.0]))

    def test_classify_separates_coded_leavers_missing_reasons_and_blank_ghosts(self):
        s01, s01_codes, s00, ind = _synthetic_s01_s00_ind()
        cls = aud.classify_s01_rows(s01, s00_labelled=s00, ind_labelled=ind)
        assert cls['row_class'].tolist() == [
            'current_member_preloaded',
            'current_member_new',
            'explicit_leaver_coded_reason',
            'explicit_leaver_missing_reason',
            'explicit_leaver_coded_reason',
            'current_member_preloaded',
            'blank_preload_ghost',
            'uninterviewed_household_row',
        ]
        # Row 4 is the Senegal-style leaked leaver carrying live s01q02
        assert cls['leaver_leaks_past_sar_dropna'].tolist() == [
            False, False, False, False, True, False, False, False,
        ]

        anatomy = aud.analyze_s01_anatomy(
            'Senegal', s01, s01_codes, s00, ind,
            raw_hh_ids=pd.Series(['9901001', '9901001', '9901001', '9901001', '9901001', '9901002', '9901002', '9909009']),
            linked_raw_ids={'9901001'},
        )
        c = anatomy['counts']
        assert c['s01q00aa_non'] == 3
        assert c['explicit_leaver_coded_reason'] == 2
        assert c['explicit_leaver_missing_reason'] == 1
        assert c['blank_preload_ghost'] == 1
        assert c['uninterviewed_household_row'] == 1
        assert c['leaver_leaks_past_sar_dropna'] == 1
        assert c['coded_reason_rate'] == pytest.approx(2 / 3)
        assert c['linked_leaver_rows'] == 3
        assert c['unlinked_leaver_rows'] == 0

    def test_equal_totals_do_not_hide_a_swap(self):
        """One departed person kept in ``individu`` and one member left out: same totals."""
        s01, codes, s00, _ = _synthetic_s01_s00_ind()
        s01, codes = s01.iloc[:6], codes.iloc[:6]
        ind = s01.loc[s01['s01q00aa'].ne('non').fillna(True), ['grappe', 'menage', 'membres__id']]
        ind = ind.rename(columns={'membres__id': 'numind'}).reset_index(drop=True)
        good = aud.analyze_s01_anatomy('Senegal', s01, codes, s00, ind)['counts']
        assert (good['absent_not_departed'], good['departed_not_absent']) == (0, 0)

        swapped = ind.copy()
        swapped.loc[swapped['numind'].eq(2), 'numind'] = 3
        bad = aud.analyze_s01_anatomy('Senegal', s01, codes, s00, swapped)['counts']
        assert bad['not_in_individu_rows'] == good['not_in_individu_rows']
        assert (bad['absent_not_departed'], bad['departed_not_absent']) == (1, 1)
        assert bad['individu_keys_not_in_s01'] == 0

        with pytest.raises(ValueError, match='repeated person keys'):
            aud.analyze_s01_anatomy('Senegal', s01, codes, s00, pd.concat([ind, ind.iloc[:1]]))

    def test_simulation_accepts_a_roster_that_already_flags_its_leavers(self):
        s01, _, _, _ = _synthetic_s01_s00_ind()
        args = dict(updated_ids_map={'9901002': 'E2_9901002'},
                    relationship_formatter=aud._senegal_relationship_formatter)
        once = aud.simulate_1908_adoption(
            'Senegal', _synthetic_two_wave_served_roster(), s01.iloc[:6], **args)
        again = aud.simulate_1908_adoption('Senegal', once['simulated_roster'], s01.iloc[:6], **args)
        pd.testing.assert_frame_equal(again['simulated_roster'], once['simulated_roster'])
        assert again['summary']['added_leaver_rows'] == 0
        assert again['summary']['hc_bit_identical'] is True
        assert again['summary']['current_filter_matches_true_members'] is True

    def test_1908_simulation_preserves_household_characteristics_and_does_not_mutate(self):
        s01, _, _, _ = _synthetic_s01_s00_ind()
        # Keep only interviewed HH rows (exclude uninterviewed row 7 and blank ghost row 6 for clean s01)
        s01_clean = s01.iloc[:6].copy()
        served = _synthetic_two_wave_served_roster()
        served_before = served.copy(deep=True)
        s01_before = s01_clean.copy(deep=True)

        sim = aud.simulate_1908_adoption(
            'Senegal',
            served,
            s01_clean,
            wave='2021-22',
            updated_ids_map={'9901002': 'E2_9901002'},
            relationship_formatter=aud._senegal_relationship_formatter,
            blank_leaver_live_relationship=False,
        )
        # Zero mutation of inputs
        pd.testing.assert_frame_equal(served, served_before, check_exact=True)
        pd.testing.assert_frame_equal(s01_clean, s01_before, check_exact=True)

        s = sim['summary']
        assert s['served_wave_rows'] == 4  # 3 true members + 1 leaked leaver
        assert s['simulated_wave_rows'] == 6  # 3 true members + 3 departed
        assert s['simulated_departed_rows'] == 3
        assert s['added_leaver_rows'] == 2
        assert s['leaked_leaver_rows_reclassified'] == 1
        assert s['dropped_by_all_null_finalizer'] == 0
        assert s['index_is_unique'] is True
        assert s['departed_months_all_na'] is True
        assert s['departed_live_relationship_count'] == 1
        assert s['departed_kinship_nonnull'] == {'Generation': 0, 'Distance': 0, 'Affinity': 0}
        assert s['departed_coded_reason_count'] == 2
        assert s['departed_missing_reason_count'] == 1
        assert s['current_reason_all_na'] is True
        assert s['prior_wave_departed_and_reason_all_na'] is True
        assert s['hc_bit_identical'] is True
        assert s['current_filter_matches_true_members'] is True
        assert s['current_filter_matches_full_served'] is False  # 1 leaked leaver properly moved to Departed=True
        assert s['wave_bare_ne_true_matches_true_members'] is True

        # Confirm NA-safe filter keeps 2018-19 (Departed NA) AND 2021-22 current members,
        # while within 2021-22 bare df[df['Departed'].ne(True)] matches exact current members.
        sim_df = sim['simulated_roster']
        current = sim_df[sim_df['Departed'].ne(True).fillna(True)]
        assert len(current.xs('2018-19', level='t')) == 2
        assert len(current.xs('2021-22', level='t')) == 3
        sim_2021 = sim_df.xs('2021-22', level='t')
        assert len(sim_2021[sim_2021['Departed'].ne(True)]) == 3
        pd.testing.assert_frame_equal(
            roster_to_characteristics(sim_df),
            roster_to_characteristics(served),
            check_exact=True,
        )

        # Also test blank_leaver_live_relationship=True option
        sim_blank = aud.simulate_1908_adoption(
            'Senegal',
            served,
            s01_clean,
            wave='2021-22',
            updated_ids_map={'9901002': 'E2_9901002'},
            relationship_formatter=aud._senegal_relationship_formatter,
            blank_leaver_live_relationship=True,
        )
        assert sim_blank['summary']['departed_live_relationship_count'] == 0
        assert sim_blank['summary']['hc_bit_identical'] is True
        assert sim_blank['summary']['current_filter_matches_true_members'] is True

    def test_static_reach_and_deterministic_hashes(self):
        target_mod = 'lsms_library._ehcvm_benin_senegal_leavers_audit'
        target_leaf = '_ehcvm_benin_senegal_leavers_audit'

        # 1. Verify EVERY _BUILD_TRANSFORMS entry point closure excludes our audit module
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f'empty closure for {name}'
            assert not any(target_mod in p or target_leaf in p for p in parts), (
                f'{target_mod} leaked into build transform closure {name}'
            )

        # 2. AST-check framework modules and Benin/Senegal builders for zero imports
        pkg_root = pathlib.Path(ll.__file__).parent
        files_to_check = [
            pkg_root / '__init__.py',
            pkg_root / 'country.py',
            pkg_root / 'transformations.py',
            pkg_root / 'ehcvm.py',
            pkg_root / 'local_tools.py',
            countries_root() / 'Benin' / '2021-22' / '_' / 'mapping.py',
            countries_root() / 'Benin' / '2021-22' / '_' / 'people_last7days.py',
            countries_root() / 'Benin' / '_' / 'benin.py',
            countries_root() / 'Senegal' / '2021-22' / '_' / 'mapping.py',
            countries_root() / 'Senegal' / '_' / 'senegal.py',
        ]
        for path in files_to_check:
            tree = ast.parse(path.read_text(encoding='utf-8'))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all(target_leaf not in alias.name for alias in node.names), str(path)
                elif isinstance(node, ast.ImportFrom):
                    assert target_leaf not in (node.module or ''), str(path)
                    assert all(target_leaf not in alias.name for alias in node.names), str(path)

        # 3. Deterministic 64-hex cache hashes (no hardcoded hex strings)
        for country_name in ('Benin', 'Senegal'):
            c = ll.Country(country_name)
            h1 = c._table_cache_hash('household_roster', c.waves)
            h2 = c._table_cache_hash('household_roster', c.waves)
            assert _HEX64_RE.match(h1) and h1 == h2
            for w in ('2018-19', '2021-22'):
                wh1 = c[w]._input_hash('household_roster')
                wh2 = c[w]._input_hash('household_roster')
                assert _HEX64_RE.match(wh1) and wh1 == wh2


@pytest.fixture(scope='module')
def held_audit():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return aud.run_gh1565_benin_senegal_audit()


@pytest.mark.requires_s3
class TestHeldDataGH1565:
    def test_benin_2021_leaver_anatomy_and_reason_distribution(self, held_audit):
        ben = held_audit['Benin']
        c = ben['anatomy']['counts']
        assert c['s01_total_rows'] == 48798
        assert c['s01_unique_hh'] == 8032
        assert c['s00_unique_hh'] == 8032
        assert c['individu_total_rows'] == 42660
        assert c['in_s00_rows'] == 48798
        assert c['not_in_s00_rows'] == 0
        assert c['in_individu_rows'] == 42660
        assert c['not_in_individu_rows'] == 6138
        assert c['individu_keys_not_in_s01'] == 0
        assert c['absent_not_departed'] == c['departed_not_absent'] == 0
        assert c['s01q00aa_oui'] == 31592
        assert c['s01q00aa_non'] == 6138
        assert c['s01q00aa_na'] == 11068
        assert c['explicit_leaver_coded_reason'] == 6137
        assert c['explicit_leaver_missing_reason'] == 1
        assert c['blank_preload_ghost'] == 0
        assert c['uninterviewed_household_row'] == 0
        assert c['all_blank_sar_rows'] == 6138
        assert c['leaver_leaks_past_sar_dropna'] == 0
        assert c['non_leaver_all_blank_live'] == 0
        assert c['coded_reason_rate'] == pytest.approx(6137 / 6138)
        assert c['n_distinct_coded_reasons'] == 14
        assert c['leaver_hh_total'] == 2860
        assert c['leaver_hh_partial_attrition'] == 2779
        assert c['leaver_hh_all_preloaded_left'] == 81
        assert c['leaver_hh_zero_active_members'] == 0
        # Linked counts moved with the 45 preloaded-roster links of GH #1738
        # (was 5,837 / 301 rows and 2,739 / 121 households).
        assert c['linked_leaver_rows'] == 5851
        assert c['unlinked_leaver_rows'] == 287
        assert c['linked_leaver_hhs'] == 2748
        assert c['unlinked_leaver_hhs'] == 112
        assert c['s04a_leaver_rows'] == 6138
        assert c['s04a_leaver_nonempty_answers'] == 0

        # Live column completeness on Benin's 6,138 leavers
        comp = ben['anatomy']['live_completeness_on_leavers']
        for col in ('s01q01', 's01q02', 's01q03a', 's01q03b', 's01q03c', 's01q04a', 's01q12', 's01q13'):
            assert comp[col] == 0, col
        assert comp['s01q00b'] == 6137
        assert comp['s01q00c'] == 6135
        assert comp['s01q00b_autre'] == 345
        assert comp['s01q07'] == 4
        assert ben['anatomy']['preload_completeness_by_status'] == {}

        # Exact 14-code DepartureReason counts (+ 1 NA)
        r_df = ben['anatomy']['reason_distribution']
        coded = {str(r['label']): int(r['count']) for _, r in r_df.iterrows() if pd.notna(r['label'])}
        assert coded == {
            'Mariage': 1069,
            'Migration dans le pays (santé, famille, etc.)': 957,
            'Poursuivre les études ailleurs dans le pays': 922,
            'Décès (Autre cause)': 678,
            'Chercher du travail ailleurs  dans le pays': 632,
            'Etait visiteur': 462,
            "Autre migration pour l'étranger": 396,
            'Autres à préciser': 387,
            'Divorce/Séparation': 255,
            'Affectation ou autre emploi ailleurs dans le pays': 231,
            "Poursuivre les études ailleurs à l'étranger": 116,
            'Décès (COVID-19)': 25,
            'Perte de son emploi': 6,
            'Migration à.cause du COVID-19': 1,
        }
        assert sum(coded.values()) == 6137
        na_rows = r_df[r_df['label'].isna()]
        assert len(na_rows) == 1 and int(na_rows.iloc[0]['count']) == 1

    def test_benin_2021_1908_simulation_and_characteristics_invariance(self, held_audit):
        sim = held_audit['Benin']['simulation']
        assert sim['simulated_total_rows'] == sim['served_total_rows'] + sim['added_leaver_rows']
        assert sim['simulated_total_rows'] == 91141
        assert sim['simulated_wave_rows'] == 48798
        assert sim['simulated_departed_rows'] == 6138
        assert sim['simulated_current_wave_rows'] == 42660
        assert sim['added_leaver_rows'] + sim['leaked_leaver_rows_reclassified'] == 6138
        assert sim['dropped_by_all_null_finalizer'] == 0
        assert sim['index_is_unique'] is True
        assert sim['departed_months_all_na'] is True
        assert sim['departed_sex_all_na'] is True
        assert sim['departed_age_all_na'] is True
        assert sim['departed_live_relationship_count'] == 0
        assert sim['departed_coded_reason_count'] == 6137
        assert sim['departed_missing_reason_count'] == 1
        assert sim['current_reason_all_na'] is True
        assert sim['prior_wave_departed_and_reason_all_na'] is True
        assert sim['hc_rows_total'] == 16011
        assert sim['hc_rows_wave'] == 8019
        assert sim['hc_bit_identical'] is True
        assert sim['api_hc_bit_identical'] is True
        assert sim['current_filter_matches_true_members'] is True
        assert sim['wave_bare_ne_true_matches_true_members'] is True

    def test_senegal_2021_15202_decomposition_zero_ghosts_and_one_leaked_leaver(self, held_audit):
        sen = held_audit['Senegal']
        c = sen['anatomy']['counts']
        assert c['s01_total_rows'] == 78732
        assert c['s01_unique_hh'] == 7120
        assert c['s00_unique_hh'] == 7120
        assert c['individu_total_rows'] == 63530
        assert c['in_s00_rows'] == 78732
        assert c['not_in_s00_rows'] == 0
        assert c['in_individu_rows'] == 63530
        assert c['not_in_individu_rows'] == 15202
        assert c['individu_keys_not_in_s01'] == 0
        assert c['absent_not_departed'] == c['departed_not_absent'] == 0
        assert c['s01q00aa_oui'] == 47045
        assert c['s01q00aa_non'] == 15202
        assert c['s01q00aa_na'] == 16485

        # Every row absent from individu is a recorded departure with a coded reason.
        assert c['explicit_leaver_coded_reason'] == 15202
        assert c['explicit_leaver_missing_reason'] == 0
        assert c['blank_preload_ghost'] == 0
        assert c['uninterviewed_household_row'] == 0
        assert c['all_blank_sar_rows'] == 15201
        assert c['leaver_leaks_past_sar_dropna'] == 1
        assert c['non_leaver_all_blank_live'] == 0
        assert c['coded_reason_rate'] == pytest.approx(1.0)
        assert c['n_distinct_coded_reasons'] == 15
        assert c['leaver_hh_total'] == 4610
        assert c['leaver_hh_partial_attrition'] == 4469
        assert c['leaver_hh_all_preloaded_left'] == 141
        assert c['leaver_hh_zero_active_members'] == 0
        assert c['linked_leaver_rows'] == 14837
        assert c['unlinked_leaver_rows'] == 365
        assert c['linked_leaver_hhs'] == 4470
        assert c['unlinked_leaver_hhs'] == 140
        assert c['s04a_leaver_rows'] == 0
        assert c['s04a_leaver_nonempty_answers'] == 0

        # Live vs preload completeness on Senegal's 15,202 leavers
        comp = sen['anatomy']['live_completeness_on_leavers']
        for col in ('s01q01', 's01q03a', 's01q03b', 's01q03c', 's01q04a', 's01q07', 's01q12', 's01q13'):
            assert comp[col] == 0, col
        assert comp['s01q02'] == 1  # the leaver with a live relationship
        assert comp['s01q00b'] == 15202
        assert comp['s01q00c'] == 15202
        assert comp['s01q00b_autre'] == 952

        preload = sen['anatomy']['preload_completeness_by_status']
        assert preload['non'] == {
            's01qpreload_pid': 15202,
            's01qpreload_sex': 15130,
            's01qpreload_age': 15129,
            's01qpreload_relation': 15201,
        }
        # Reconciles GH #813's exact figure: 15,200 of the 15,201 dropped rows carry s01qpreload_relation
        assert preload['dropped_by_sar_dropna']['s01qpreload_relation'] == 15200

        # Exact 15-code DepartureReason counts (Burkina/Benin's 14 + code 15 Déménagement)
        r_df = sen['anatomy']['reason_distribution']
        coded = {str(r['label']): int(r['count']) for _, r in r_df.iterrows() if pd.notna(r['label'])}
        assert coded == {
            'Poursuivre les études ailleurs dans le pays': 2830,
            'Migration dans le pays (santé, famille, etc.)': 1871,
            'Chercher du travail ailleurs  dans le pays': 1748,
            'Mariage': 1735,
            'Etait visiteur': 1671,
            'Autres à préciser': 1031,
            'Divorce/Séparation': 1023,
            'Déménagement': 992,
            'Décès (Autre cause)': 961,
            'Affectation ou autre emploi ailleurs dans le pays': 702,
            "Autre migration pour l'étranger": 390,
            "Poursuivre les études ailleurs à l'étranger": 132,
            'Décès (COVID-19)': 78,
            'Perte de son emploi': 30,
            'Migration à.cause du COVID-19': 8,
        }
        assert sum(coded.values()) == 15202
        assert r_df['label'].isna().sum() == 0

    def test_senegal_2021_1908_simulation_and_characteristics_invariance(self, held_audit):
        sim = held_audit['Senegal']['simulation']
        assert sim['simulated_total_rows'] == sim['served_total_rows'] + sim['added_leaver_rows']
        assert sim['simulated_total_rows'] == 144851
        assert sim['simulated_wave_rows'] == 78732
        assert sim['simulated_departed_rows'] == 15202
        assert sim['simulated_current_wave_rows'] == 63530
        assert sim['added_leaver_rows'] + sim['leaked_leaver_rows_reclassified'] == 15202
        assert sim['dropped_by_all_null_finalizer'] == 0
        assert sim['index_is_unique'] is True
        assert sim['departed_months_all_na'] is True
        assert sim['departed_sex_all_na'] is True
        assert sim['departed_age_all_na'] is True
        assert sim['departed_live_relationship_count'] == 1
        assert sim['departed_kinship_nonnull'] == {'Generation': 0, 'Distance': 0, 'Affinity': 0}
        assert sim['departed_coded_reason_count'] == 15202
        assert sim['departed_missing_reason_count'] == 0
        assert sim['current_reason_all_na'] is True
        assert sim['prior_wave_departed_and_reason_all_na'] is True
        assert sim['hc_rows_total'] == 14265
        assert sim['hc_rows_wave'] == 7115
        assert sim['hc_bit_identical'] is True
        assert sim['api_hc_bit_identical'] is True
        assert sim['current_filter_matches_true_members'] is True
        assert sim['wave_bare_ne_true_matches_true_members'] is True

        # Blanking the 1 leaked leaver's live Relationship gives identical characteristics invariance
        sim_blank = held_audit['Senegal']['simulation_blank_leaver_rel']
        assert sim_blank is not None
        assert sim_blank['departed_live_relationship_count'] == 0
        assert sim_blank['hc_bit_identical'] is True
        assert sim_blank['current_filter_matches_true_members'] is True

        # Synthetic IDs in offline tests are disjoint from real Benin & Senegal sample() IDs
        for cname in ('Benin', 'Senegal'):
            smp = ll.Country(cname, preload_panel_ids=False).sample()
            real_i = {str(x) for x in smp.index.get_level_values('i').unique()}
            real_v = {str(x) for x in smp['v'].dropna().unique()}
            assert SYNTHETIC_HOUSEHOLD_IDS.isdisjoint(real_i), cname
            assert SYNTHETIC_CLUSTER_IDS.isdisjoint(real_v), cname

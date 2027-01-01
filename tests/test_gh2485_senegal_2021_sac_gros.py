"""Tests for GH #2485: Senegal 2021-22 plot_inputs "Sac Gros" audit.

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data): exercise
     every Tier 1 / Tier 2 / direct-conflict / Tier 3 classification branch,
     sack-priced mineral-fertilizer screening, cross-EHCVM unit-code shift
     detection, counterfactual seed_kg/nitrogen_kg computation without input
     mutation, and the production dependency on the two frame classifiers.
  2. ``@pytest.mark.requires_s3`` held-data verification tests: pin the 5,452
     positive ``s16bq03b == 2`` count (5,487 total raw / 289 still served as ``Sac Gros``), the
     2,065 / 2,434 exact purchase match, the 1,196 mineral-fertilizer
     breakdown, the 15 uncorrected sack-priced kg purchases on ``Sac Gros``
     (16 at ``ratio >= 20``, 15 strictly ``> 20``), the 9-release cross-EHCVM
     code-2 table, and exact ``seed_kg`` / ``nitrogen_kg`` sensitivity deltas.
"""
from __future__ import annotations

import ast
from contextlib import redirect_stderr, redirect_stdout
from functools import wraps
from hashlib import sha256
from io import StringIO
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from tests._held_checks import private_held_check
from lsms_library import (
    _build_registry as br,
    _senegal_2021_sac_gros_audit as aud,
    ehcvm,
    local_tools as lt,
    s16b_corrections,
)
from lsms_library.countries.Senegal._ import s16b_2021 as adapter
from lsms_library.paths import countries_root


def _synthetic_s16b_and_s16a():
    """Minimal synthetic Senegal-2021-shaped s16b + s16a covering every rule branch."""
    # Baseline normal kg purchases to establish per-input medians (>= 5 obs each)
    base_rows = []
    # 6 Urea (3) normal kg purchases at 250 FCFA/kg (not s16bq03b==2, use s16bq03b==1)
    for m in range(1, 7):
        base_rows.append(dict(
            grappe=1, menage=m, vague=1, s16bq01=3, s16bq02=1,
            s16bq03a=50.0, s16bq03b=1, s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan,
            s16bq08=1, s16bq09a=50.0, s16bq09b=2, s16bq09c=12500.0,
        ))
    # 6 NPK (5) normal kg purchases at 240 FCFA/kg
    for m in range(1, 7):
        base_rows.append(dict(
            grappe=2, menage=m, vague=1, s16bq01=5, s16bq02=1,
            s16bq03a=50.0, s16bq03b=1, s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan,
            s16bq08=1, s16bq09a=50.0, s16bq09b=2, s16bq09c=12000.0,
        ))

    # Test cases on s16bq03b == 2 (each distinct (grappe, menage, s16bq01)):
    test_rows = [
        # (10,1) Urea: exact kg purchase + s16a kg agree -> likely_kilograms
        dict(grappe=10, menage=1, vague=1, s16bq01=3, s16bq02=1, s16bq03a=100.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=100.0, s16bq09b=2, s16bq09c=25000.0),
        # (10,2) NPK: 50x kg purchase (bought 100 kg, used 2) + s16a 2 Sac agree -> likely_sacks
        dict(grappe=10, menage=2, vague=2, s16bq01=5, s16bq02=1, s16bq03a=2.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=100.0, s16bq09b=2, s16bq09c=24000.0),
        # (10,3) NPK: sack-priced purchase (3 for 45,000 = 15,000/unit >= 20*240) + s16a 3 Sac -> likely_sacks
        dict(grappe=10, menage=3, vague=1, s16bq01=5, s16bq02=1, s16bq03a=3.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=3.0, s16bq09b=2, s16bq09c=45000.0),
        # (10,4) NPK: sack-priced purchase (4 for 36,000 = 9,000/unit), used 200 (50*4) + s16a 4 Sac -> likely_kilograms
        dict(grappe=10, menage=4, vague=1, s16bq01=5, s16bq02=1, s16bq03a=200.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=4.0, s16bq09b=2, s16bq09c=36000.0),
        # (10,5) Urea: direct conflict (sack-priced 2 for 22,000 vs s16a 2 Kg) -> open_ambiguous
        dict(grappe=10, menage=5, vague=1, s16bq01=3, s16bq02=1, s16bq03a=2.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=1, s16bq09a=2.0, s16bq09b=2, s16bq09c=22000.0),
        # (10,6) Urea: Tier-3 fert kg (unpurchased, no s16a, 150 on 1 ha -> 150 kg/ha vs 7500) -> likely_kilograms
        dict(grappe=10, menage=6, vague=1, s16bq01=3, s16bq02=1, s16bq03a=150.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,7) Urea: Tier-3 fert sack (unpurchased, no s16a, 2 on 2 ha -> 1 vs 50 kg/ha, q<=15) -> likely_sacks
        dict(grappe=10, menage=7, vague=2, s16bq01=3, s16bq02=1, s16bq03a=2.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,8) Urea: Tier-3 fert large q=50 on 12 ha (4.17 kg/ha, q>15 guard blocks false sack!) -> open_ambiguous
        dict(grappe=10, menage=8, vague=1, s16bq01=3, s16bq02=1, s16bq03a=50.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,9) Millet seed (11): unpurchased 10 on 2 ha (5 kg/ha vs 250 > 50) -> likely_kilograms
        dict(grappe=10, menage=9, vague=1, s16bq01=11, s16bq02=1, s16bq03a=10.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,10) Maize seed (13): unpurchased 2 on 8 ha (0.25 kg/ha, 12.5 kg/ha as sack) -> open_ambiguous (never false sack!)
        dict(grappe=10, menage=10, vague=1, s16bq01=13, s16bq02=1, s16bq03a=2.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,11) Groundnut seed (19): gifted 50 kg exact match -> likely_kilograms
        dict(grappe=10, menage=11, vague=1, s16bq01=19, s16bq02=1, s16bq03a=50.0, s16bq03b=2,
             s16bq05=1, s16bq07a=50.0, s16bq07b=2, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,12) Organic manure (1): uncorroborated -> open_ambiguous
        dict(grappe=10, menage=12, vague=1, s16bq01=1, s16bq02=1, s16bq03a=50.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,13) Organic manure (1): corroborated by s16aq24b == 2 (Sac Gros) -> likely_sacks
        dict(grappe=10, menage=13, vague=2, s16bq01=1, s16bq02=1, s16bq03a=10.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,14) Phyto (8): unpurchased 2 on 1 ha (2 kg/ha vs 100 > 30) -> likely_kilograms
        dict(grappe=10, menage=14, vague=1, s16bq01=8, s16bq02=1, s16bq03a=2.0, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        # (10,15) Missing quantity on s16bq03b == 2: excluded from positive classification
        dict(grappe=10, menage=15, vague=1, s16bq01=11, s16bq02=1, s16bq03a=np.nan, s16bq03b=2,
             s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
    ]
    s16b = pd.DataFrame(base_rows + test_rows)

    s16a = pd.DataFrame([
        dict(grappe=10, menage=1, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=100.0, s16aq29a2=1, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=2, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=2.0, s16aq29c2=3, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=3, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=3.0, s16aq29c2=3, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=4, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=4.0, s16aq29c2=3, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=5, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=2.0, s16aq29a2=1, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=6, s16aq09a=1.0, s16aq09b=1, s16aq47=1.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=7, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=8, s16aq09a=12.0, s16aq09b=1, s16aq47=12.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=9, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=10, s16aq09a=8.0, s16aq09b=1, s16aq47=8.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=11, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=12, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
        dict(grappe=10, menage=13, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=10.0, s16aq24b=2),
        dict(grappe=10, menage=14, s16aq09a=1.0, s16aq09b=1, s16aq47=1.0, s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan, s16aq24a=np.nan, s16aq24b=np.nan),
    ])
    return s16b, s16a


class TestOfflineSynthetic:
    def test_prestated_classification_all_tiers_and_guards(self):
        s16b, s16a = _synthetic_s16b_and_s16a()
        out = aud.classify_sac_gros_lines(s16b, s16a, reviewed_use_records=())
        assert len(out) == 14  # (10,15) has NaN quantity and is excluded
        by_m = out.set_index('menage')['classification'].to_dict()
        reasons = out.set_index('menage')['reason'].to_dict()

        assert by_m[1] == 'likely_kilograms' and reasons[1].startswith('direct_agree:')
        assert by_m[2] == 'likely_sacks' and reasons[2].startswith('direct_agree:')
        assert by_m[3] == 'likely_sacks' and 'sack_priced_purchase_match' in reasons[3]
        assert by_m[4] == 'likely_kilograms' and 'sack_priced_purchase_x50_used' in reasons[4]
        assert by_m[5] == 'open_ambiguous' and reasons[5].startswith('direct_conflict:')
        assert by_m[6] == 'likely_kilograms' and reasons[6] == 'rate_fert_kg'
        assert by_m[7] == 'likely_sacks' and reasons[7] == 'rate_fert_sack'
        # Large q=50 on 12 ha must NOT trigger rate_fert_sack!
        assert by_m[8] == 'open_ambiguous' and reasons[8] == 'rate_fert_ambiguous'
        assert by_m[9] == 'likely_kilograms' and reasons[9] == 'rate_seed_kg'
        # Secondary crop 2 kg on 8 ha must NOT falsely trigger likely_sacks!
        assert by_m[10] == 'open_ambiguous' and reasons[10] == 'rate_seed_ambiguous'
        assert by_m[11] == 'likely_kilograms' and 'kg_gift_exact_match' in reasons[11]
        assert by_m[12] == 'open_ambiguous' and reasons[12] == 'organic_uncorroborated'
        assert by_m[13] == 'likely_sacks' and 's16a_org_sg_match' in reasons[13]
        assert by_m[14] == 'likely_kilograms' and reasons[14] == 'rate_phyto_kg'

    def test_sack_priced_mineral_detector_separates_reviewed_and_uncorrected(self):
        s16b, s16a = _synthetic_s16b_and_s16a()
        # Records 15, 16, 17 (1-based) are menages 3, 4, 5 (all >= 20x median)
        sp = aud.find_sack_priced_mineral_purchases(s16b, s16a, reviewed_purchase_records=(15,))
        assert len(sp) == 3
        assert int(sp['in_gh2214_reviewed'].sum()) == 1
        assert int((~sp['in_gh2214_reviewed']).sum()) == 2
        ev = sp.set_index('menage')['evidence_class'].to_dict()
        assert ev[3] == 'gh2214_already_corrected'
        assert ev[4] == 'uncorrected_s16a_sacks'
        assert ev[5] == 'uncorrected_s16a_kg_conflict'

    def test_cross_ehcvm_unit_code_shift_detector(self):
        codes = pd.DataFrame({
            's16bq02': [1, 1, 1, 2],
            's16bq03a': [50.0, 2.0, 10.0, np.nan],
            's16bq03b': [2, 2, 1, np.nan],
            's16bq09a': [50.0, 100.0, 10.0, np.nan],
            's16bq09b': [2, 2, 1, np.nan],
        })
        shifted_labels = pd.DataFrame({
            's16bq03b': ['Sac Gros', 'Sac Gros', 'Kg', pd.NA],
            's16bq09b': ['Kilogramme', 'Kilogramme', 'Gramme', pd.NA],
        })
        normal_labels = pd.DataFrame({
            's16bq03b': ['Kilogramme', 'Kilogramme', 'Gramme', pd.NA],
            's16bq09b': ['Kilogramme', 'Kilogramme', 'Gramme', pd.NA],
        })
        r_shift = aud.audit_ehcvm_unit_code_2_from_frames('Senegal', '2021-22', codes, shifted_labels)
        r_norm = aud.audit_ehcvm_unit_code_2_from_frames('Benin', '2021-22', codes, normal_labels)
        assert r_shift['has_numbering_shift'] is True
        assert r_norm['has_numbering_shift'] is False
        assert (r_shift['both_code2_pos'], r_shift['q_used_eq_q_bought'], r_shift['q_used_x50_eq_q_bought']) == (2, 1, 1)

    def test_counterfactual_scenarios_do_not_mutate_input_and_compute_impact(self):
        s16b, s16a = _synthetic_s16b_and_s16a()
        classified = aud.classify_sac_gros_lines(s16b, s16a, reviewed_use_records=())
        sp = aud.find_sack_priced_mineral_purchases(s16b, s16a, reviewed_purchase_records=(15,))

        # Synthetic served plot_inputs for menages 1, 5, 9, 10
        pi = pd.DataFrame({
            't': ['2021-22'] * 4,
            'i': ['10001', '10005', '10009', '10010'],
            'input': ['Urea', 'Urea', 'Seed', 'Seed'],
            'crop': ['(not crop-specific)', '(not crop-specific)', 'Mil', 'Maïs'],
            'u': ['Sac Gros'] * 4,
            'Quantity': [100.0, 2.0, 10.0, 2.0],
            'Quantity_purchased': [100.0, 2.0, np.nan, np.nan],
            's16bq09a': [100.0, 2.0, np.nan, np.nan],
            'grappe': [10, 10, 10, 10],
            'menage': [1, 5, 9, 10],
            's16bq01': [3, 3, 11, 13],
        }).set_index(['t', 'i', 'input', 'crop', 'u'])
        pf = pd.DataFrame({
            't': ['2021-22'] * 4,
            'i': ['10001', '10005', '10009', '10010'],
            'plot_id': ['1_1'] * 4,
            'Area': [2.0, 2.0, 2.0, 8.0],
        }).set_index(['t', 'i', 'plot_id'])

        pi_before = pi.copy(deep=True)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            imp = aud.summarize_seed_and_nitrogen_impact(pi, pf, classified, sack_priced=sp)
        pd.testing.assert_frame_equal(pi, pi_before)

        cur_n = imp[(imp['scenario'] == 'current') & (imp['metric'] == 'nitrogen_kg')].iloc[0]
        kg_n = imp[(imp['scenario'] == 'likely_kg_amb_unchanged') & (imp['metric'] == 'nitrogen_kg')].iloc[0]
        sp_n = imp[(imp['scenario'] == 'likely_kg_plus_15_sack_priced') & (imp['metric'] == 'nitrogen_kg')].iloc[0]
        assert cur_n['total_kg'] == 0.0
        assert kg_n['total_kg'] == pytest.approx(46.0)  # 100 kg Urea * 0.46
        assert sp_n['total_kg'] == pytest.approx(92.0)  # + 2 sacks * 50 kg * 0.46 for menage 5

        kg_s = imp[(imp['scenario'] == 'likely_kg_amb_unchanged') & (imp['metric'] == 'seed_kg')].iloc[0]
        na_s = imp[(imp['scenario'] == 'likely_kg_amb_na') & (imp['metric'] == 'seed_kg')].iloc[0]
        assert kg_s['total_kg'] == na_s['total_kg'] == pytest.approx(10.0)
        assert kg_s['omitted_no_unit_factor'] == 1 and kg_s['omitted_missing_quantity'] == 0
        assert na_s['omitted_no_unit_factor'] == 0 and na_s['omitted_missing_quantity'] == 1

    def test_only_the_frame_classifiers_enter_the_build(self):
        target = 'lsms_library._senegal_2021_sac_gros_audit'
        for fn in (lt.get_dataframe, s16b_corrections.correct_s16b, ehcvm.served_unit_labels):
            names = {p.split('=', 1)[0] for p in br._closure_parts(fn, set())}
            assert not any(n.startswith(target) for n in names)
        for rel in ('2021-22/_/plot_inputs.py', '2018-19/_/plot_inputs.py', '_/s16b_2021.py'):
            path = countries_root() / 'Senegal' / rel
            tree = ast.parse(path.read_text(encoding='utf-8'))
            imported = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all(target not in name.name for name in node.names)
                if isinstance(node, ast.ImportFrom) and node.module == target:
                    imported.update(name.name for name in node.names)
            # The guard for probable kilograms reads the classifier's own
            # price screen, rate ceiling and farm area, and the flag on 16C
            # kilograms its seed ceiling, so they are build inputs too.
            expected = ({'classify_sac_gros_lines', 'find_sack_priced_mineral_purchases',
                         'MIN_PER_INPUT_PRICE_OBS', 'SACK_PRICE_MEDIAN_MULTIPLE',
                         'SACK_PRICE_MIN_FCFA', 'RATE_UPPER_KG_HA', 'compute_farm_area_ha',
                         '_seed_rate_ceiling'}
                        if rel == '_/s16b_2021.py' else set())
            assert imported == expected
            assert br.framework_imports_fingerprint((str(path),))


@pytest.fixture
def decisions(monkeypatch):
    """Use the release mechanism with a hand-classified invented set."""
    raw, plots = _synthetic_s16b_and_s16a()
    # Exact threshold, with a different use unit.
    extra = raw.iloc[[0]].assign(menage=90, s16bq03b=3, s16bq09a=1., s16bq09c=5000.)
    raw = pd.concat([raw, extra], ignore_index=True)
    monkeypatch.setattr(aud, '_default_gh2214_senegal_2021_records',
                        lambda: (frozenset([15]), frozenset([13])))
    # +4 = unresolved purchase. The first sack-priced purchase was reviewed.
    marks = [0] * 12 + [1, 2, 2, 5, 7, 1, 2, 3, 1, 3, 1, 3, 2, 1, 0] + [4]
    digest = sha256(bytes(marks))
    selected = raw.loc[np.array(marks) != 0, ['grappe', 'menage', 's16bq01']]
    digest.update(selected.to_numpy(dtype='<i8').tobytes())
    monkeypatch.setattr(adapter, '_DECISION_DIGEST', digest.hexdigest())
    rows = raw.copy()
    rows['u'] = raw.s16bq03b.map(adapter.USED_UNITS)
    rows.loc[12, 'u'] = 'Kg'
    rows['Unit_purchased'] = raw.s16bq09b.map({2: 'Kg'})
    rows['Derivation'] = pd.Series(pd.NA, index=raw.index, dtype='string')
    rows.loc[12, 'Derivation'] = '::plot_inputs::use-from-plot-sacks'
    rows = rows.assign(i=rows.index.astype(str), t='2021-22', input='Input', crop='Crop',
                       Quantity=rows.s16bq03a, Quantity_purchased=rows.s16bq09a,
                       Value_purchased=rows.s16bq09c).set_index(adapter.INDEX)
    return rows, raw, plots


def test_reclassification_keeps_prior_keys_and_cash_and_respects_row_order(decisions):
    original, raw, plots = decisions
    before = original.copy()
    revised = adapter.derive_sac_gros(original.iloc[::-1], raw, plots).iloc[::-1]
    pd.testing.assert_frame_equal(original, before)
    old = before.reset_index().drop(columns=['u', 'Derivation'])
    new = revised.reset_index()
    pd.testing.assert_frame_equal(new[old.columns], old)
    assert new['u_native'].tolist() == raw.s16bq03b.map(adapter.USED_UNITS).tolist()
    assert new.index[new['Purchase_sack_price_unresolved']].tolist() == [15, 16, 27]
    assert new.index[new.Derivation.str.contains(adapter._PRICE_KEY, na=False)].tolist() == [15, 16, 27]
    kg = new.Derivation.str.contains(adapter._USE_KEY, na=False)
    assert new.index[kg].tolist() == [12, 15, 17, 20, 22, 25]
    assert new.loc[kg, 'u'].eq('Kg').all()
    # The mineral likely sacks (NPK 13 and 14, urea 18) are stated at 50 kg by
    # the second ruling of 2026-12-31 (tests/test_gh2485_senegal_fertiliser_sack_50kg.py).
    stated = new.Derivation.str.contains(adapter.SACK_50KG_KEY, na=False)
    assert new.index[stated].tolist() == [13, 14, 18] and not (stated & kg).any()
    assert new.loc[stated, 'u'].eq(adapter.SACK_50KG_UNIT).all()
    assert new.loc[~kg & ~stated, 'u'].tolist() == new.loc[~kg & ~stated, 'u_native'].tolist()
    assert new.loc[12, 'Derivation'].split('+') == [before.Derivation.iloc[12], adapter._USE_KEY]
    assert set(new.loc[15, 'Derivation'].split('+')) == {adapter._USE_KEY, adapter._PRICE_KEY}
    prior = aud.apply_classification_scenario(
        revised, aud.classify_sac_gros_lines(raw, plots), scenario='before_2485_units')
    assert prior.index.equals(before.index)


def test_same_totals_moved_to_other_records_require_review(decisions):
    frame, raw, plots = decisions
    order = np.arange(len(raw))
    order[12:14] = [13, 12]
    with pytest.raises(adapter.S16b2021Error, match='changed 16B decisions'):
        adapter.derive_sac_gros(frame, raw.iloc[order], plots)
    # Even the same decisions at every position cannot authorize new members.
    changed = raw.copy()
    changed.loc[27, 'menage'] += 10
    with pytest.raises(adapter.S16b2021Error, match='changed 16B decisions'):
        adapter.derive_sac_gros(frame, changed, plots)


def test_incomplete_key_and_new_index_collision_are_refused(decisions):
    frame, raw, plots = decisions
    broken = frame.copy()
    broken.loc[broken.index[0], 'menage'] = np.nan
    with pytest.raises(adapter.S16b2021Error, match='keys disagree'):
        adapter.derive_sac_gros(broken, raw, plots)
    clash = frame.reset_index()
    clash.loc[15, 'i'] = clash.loc[0, 'i']
    assert not clash.duplicated(adapter.INDEX).any()
    with pytest.raises(adapter.S16b2021Error, match='merge distinct'):
        adapter.derive_sac_gros(clash.set_index(adapter.INDEX), raw, plots)


def test_price_sample_minimum_affects_decisions_and_build_keys(monkeypatch):
    # One invented slot is just large enough for its own price reference.
    purchases = pd.DataFrame({
        's16bq01': [1] * 5, 's16bq02': 1, 's16bq08': 1,
        's16bq09b': 2, 's16bq09a': 2, 's16bq09c': 50,
    })
    country = ll.Country('Senegal')

    def keys():
        br.clear_caches()
        return (country['2021-22']._input_hash('plot_inputs'),
                country._table_cache_hash('plot_inputs', country.waves))

    try:
        original = keys()
        assert all(original)
        assert aud.compute_kg_purchase_medians(purchases)[0] == {1: 25.0}
        with monkeypatch.context() as changed:
            changed.setattr(aud, 'MIN_PER_INPUT_PRICE_OBS', 6)
            revised = keys()
            assert all(revised)
            assert all(a != b for a, b in zip(original, revised))
            assert aud.compute_kg_purchase_medians(purchases)[0] == {}
            assert aud.compute_kg_purchase_medians(purchases, min_obs=5)[0] == {1: 25.0}
        assert keys() == original
    finally:
        br.clear_caches()


def _private(check):
    """Protect stream output in addition to logging and failure details."""
    @private_held_check
    @wraps(check)
    def run(*args, **kwargs):
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            return check(*args, **kwargs)
    return run


def test_held_check_withholds_failures(capsys):
    @_private
    def problem():
        print('invented answers')
        raise ValueError('invented evidence')

    with pytest.raises(pytest.fail.Exception) as caught:
        problem()
    assert not capsys.readouterr().out
    assert not caught.value.pytrace and caught.value.__context__ is None
    assert str(caught.value) == 'problem failed during a held comparison'


@pytest.fixture(scope='module')
@_private
def held_audit():
    return aud.run_senegal_2021_audit(include_cross_country=False)


@pytest.mark.requires_s3
class TestHeldDataGH2485:
    @_private
    def test_senegal_2021_sac_gros_counts_and_classification(self, held_audit):
        c = held_audit['counts']
        assert c['raw_applied_rows'] == 9368
        assert c['raw_sac_gros_all'] == 5487
        assert c['raw_sac_gros_positive'] == 5452
        assert c['raw_sac_gros_missing_qty'] == 35
        # 860 and 825 until 127 mineral likely sacks became 'Sac (50 kg)'.  Two
        # more mineral likely sacks are probably kilograms and keep the card's unit.
        # 733 and 698 until the ruling on the other sacks (seed by 16C and
        # planted area, groundnut at 78 kg) moved 444 lines: 289 and 254.
        # The rulings of 2027-01-01 left 13 more without a decision (16C
        # kilograms that fit neither reading: no planted-area call).
        assert c['served_sac_gros_all'] == 302
        assert c['served_sac_gros_positive'] == 267
        assert c['mineral_sac_gros_positive'] == 1196

        cls = held_audit['classified']
        assert len(cls) == 5452
        overall = cls['classification'].value_counts().to_dict()
        assert overall == {
            'likely_kilograms': 4627,
            'open_ambiguous': 626,
            'likely_sacks': 199,
        }

        by_grp = held_audit['summary_by_group']
        assert by_grp.loc['mineral_fertilizer', 'likely_kilograms'] == 1052
        assert by_grp.loc['mineral_fertilizer', 'likely_sacks'] == 129
        assert by_grp.loc['mineral_fertilizer', 'open_ambiguous'] == 15
        assert by_grp.loc['seed', 'likely_kilograms'] == 3393
        assert by_grp.loc['seed', 'likely_sacks'] == 30
        assert by_grp.loc['seed', 'open_ambiguous'] == 491
        assert by_grp.loc['organic', 'likely_kilograms'] == 37
        assert by_grp.loc['organic', 'likely_sacks'] == 39
        assert by_grp.loc['organic', 'open_ambiguous'] == 80
        assert by_grp.loc['phytosanitary', 'likely_kilograms'] == 145
        assert by_grp.loc['phytosanitary', 'likely_sacks'] == 1
        assert by_grp.loc['phytosanitary', 'open_ambiguous'] == 40

        # Independent vague validation (vague was not an input to the rule)
        by_v = held_audit['summary_by_vague']
        assert by_v.loc[('organic', 1), 'likely_sacks'] == 0
        assert by_v.loc[('phytosanitary', 1), 'likely_sacks'] == 0
        assert by_v.loc[('mineral_fertilizer', 1), 'likely_kilograms'] == 789
        assert by_v.loc[('mineral_fertilizer', 2), 'likely_sacks'] == 104

    @_private
    def test_fifteen_uncorrected_sack_priced_mineral_fertilizer_purchases(self, held_audit):
        c = held_audit['counts']
        assert c['sack_priced_mineral_ge20_total'] == 22
        assert c['sack_priced_mineral_gh2214'] == 6
        assert c['sack_priced_mineral_uncorrected_ge20'] == 16
        assert c['sack_priced_mineral_uncorrected_sac_gros'] == 15
        assert c['sack_priced_mineral_uncorrected_gt20'] == 15

        sp = held_audit['sack_priced_mineral']
        uncorr_sg = sp.loc[~sp['in_gh2214_reviewed'] & sp['on_sac_gros_use']]
        extra = sp.loc[~sp['in_gh2214_reviewed'] & ~sp['on_sac_gros_use']]
        # Pin the same 15+1 release positions as the pre-ruling diagnostic.
        ordered = sorted(uncorr_sg['record_1based']) + extra['record_1based'].tolist()
        digest = sha256(','.join(map(str, ordered)).encode()).hexdigest()
        assert digest == 'a9c7460658c041d29cd111e24a3dabf5a4f9cbde1fe9c0dccf2a3b2cc56899a4'

    @_private
    def test_cross_ehcvm_code_2_asymmetry_table(self):
        tbl = aud.audit_ehcvm_unit_code_2().set_index(['country', 'wave'])
        assert len(tbl) == 9
        shifted = tbl.index[tbl['has_numbering_shift']].tolist()
        assert shifted == [('Senegal', '2021-22')]

        sen21 = tbl.loc[('Senegal', '2021-22')]
        assert (sen21['s16bq03b_code1'], sen21['s16bq03b_code2']) == ('Kg', 'Sac Gros')
        assert (sen21['s16bq09b_code1'], sen21['s16bq09b_code2']) == ('Gramme', 'Kilogramme')
        assert (sen21['both_code2_pos'], sen21['q_used_eq_q_bought'], sen21['q_used_x50_eq_q_bought']) == (2434, 2065, 80)

        for key, row in tbl.iterrows():
            if key == ('Senegal', '2021-22'):
                continue
            assert row['s16bq03b_code1'] == 'Gramme'
            assert row['s16bq03b_code2'] == 'Kilogramme'
            assert row['s16bq09b_code1'] == 'Gramme'
            assert row['s16bq09b_code2'] == 'Kilogramme'
            assert row['eq_share'] >= 0.89

    @_private
    def test_seed_kg_and_nitrogen_kg_sensitivity_and_served_unchanged(self, held_audit):
        imp = held_audit['impact'].set_index(['scenario', 'metric'])

        # Historical use units after #2214 and before #2485
        assert imp.loc[('before_2485_units', 'seed_kg'), 'n_hh_positive'] == 511
        assert imp.loc[('before_2485_units', 'seed_kg'), 'total_kg'] == pytest.approx(29202.51, abs=0.02)
        assert imp.loc[('before_2485_units', 'nitrogen_kg'), 'n_hh'] == 52
        assert imp.loc[('before_2485_units', 'nitrogen_kg'), 'n_hh_positive'] == 49
        assert imp.loc[('before_2485_units', 'nitrogen_kg'), 'total_kg'] == pytest.approx(1033.21, abs=0.02)

        # Reclassifying likely_kilograms -> Kg (amb unchanged vs NA)
        # Served now, after the ruling on seed sacks (2026-12-31).
        # 2,274 households and 322,069.90 kg before the rulings of 2027-01-01.
        assert imp.loc[('current', 'seed_kg'), 'n_hh_positive'] == 2302
        assert imp.loc[('current', 'seed_kg'), 'total_kg'] == pytest.approx(331869.97, abs=0.02)
        for scen in ('likely_kg_amb_unchanged', 'likely_kg_amb_na'):
            assert imp.loc[(scen, 'seed_kg'), 'n_hh_positive'] == 2212
            assert imp.loc[(scen, 'seed_kg'), 'total_kg'] == pytest.approx(300673.39, abs=0.02)
        for scen in ('likely_kg_amb_unchanged', 'likely_kg_amb_na'):
            assert imp.loc[(scen, 'nitrogen_kg'), 'n_hh'] == 767
            assert imp.loc[(scen, 'nitrogen_kg'), 'n_hh_positive'] == 759
            assert imp.loc[(scen, 'nitrogen_kg'), 'total_kg'] == pytest.approx(55094.84, abs=0.02)
        # Served now: the 129 mineral likely sacks at a stated 50 kg (second
        # ruling of 2026-12-31).  The other scenarios start from the use card.
        # 63,464.84 kg (853 households, 452 lines without a factor) with the
        # 129 sacks; 61,464.84 (853, 454) once the guard kept two of them
        # unstated; then medium and small sacks at 50 and 25 kg (88,040.34,
        # 57 lines); then the guard on two medium sacks (2027-01-01).
        assert imp.loc[('current', 'nitrogen_kg'), 'n_hh'] == 1129
        assert imp.loc[('current', 'nitrogen_kg'), 'n_hh_positive'] == 1122
        assert imp.loc[('current', 'nitrogen_kg'), 'total_kg'] == pytest.approx(87140.34, abs=0.02)
        assert imp.loc[('current', 'nitrogen_kg'), 'omitted_no_unit_factor'] == 59

        assert imp.loc[('likely_kg_amb_unchanged', 'seed_kg'), 'omitted_no_unit_factor'] == 790
        assert imp.loc[('likely_kg_amb_na', 'seed_kg'), 'omitted_no_unit_factor'] == 299
        assert imp.loc[('likely_kg_amb_na', 'seed_kg'), 'omitted_missing_quantity'] == 507
        assert imp.loc[('likely_kg_amb_unchanged', 'nitrogen_kg'), 'omitted_no_unit_factor'] == 577
        assert imp.loc[('likely_kg_amb_na', 'nitrogen_kg'), 'omitted_no_unit_factor'] == 564
        assert imp.loc[('likely_kg_amb_na', 'nitrogen_kg'), 'omitted_missing_quantity'] == 14

        # Including 15 (and 16) uncorrected sack-priced mineral-fertilizer purchases
        assert imp.loc[('likely_kg_plus_15_sack_priced', 'nitrogen_kg'), 'n_hh'] == 775
        assert imp.loc[('likely_kg_plus_15_sack_priced', 'nitrogen_kg'), 'total_kg'] == pytest.approx(55986.84, abs=0.02)
        assert imp.loc[('likely_kg_plus_16_sack_priced', 'nitrogen_kg'), 'n_hh'] == 776
        assert imp.loc[('likely_kg_plus_16_sack_priced', 'nitrogen_kg'), 'total_kg'] == pytest.approx(55995.34, abs=0.02)

        # Including all likely_sacks at 50 kg
        assert imp.loc[('likely_kg_plus_all_likely_sacks_50kg', 'seed_kg'), 'total_kg'] == pytest.approx(305273.39, abs=0.02)
        assert imp.loc[('likely_kg_plus_all_likely_sacks_50kg', 'nitrogen_kg'), 'total_kg'] == pytest.approx(63464.84, abs=0.02)

        # Running the sensitivity scenarios leaves the served return unchanged.
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            pi21 = ll.Country('Senegal').plot_inputs(waves=['2021-22'])
        units = pd.Series(pi21.index.get_level_values('u'), dtype='string')
        assert int(units.eq('Sac Gros').sum()) == 302
        # Three rules share the label: 127 large sacks, 391 medium, 63 seed.
        assert int(units.eq(adapter.SACK_50KG_UNIT).sum()) == 581
        assert int(pi21.u_native.eq('Sac Gros').sum()) == 5487

    @_private
    def test_registered_rows_match_the_release_and_replay_on_served_keys(self, held_audit):
        country = ll.Country('Senegal')
        frame = country.plot_inputs(waves=['2021-22'])
        pooled = ll.Feature('plot_inputs')(['Senegal'], waves=['2021-22'])
        assert len(frame) == len(pooled) == 9368
        assert frame.index.is_unique and pooled.index.is_unique
        assert frame.reset_index(drop=True).equals(pooled.reset_index(drop=True))
        assert frame.u_native.eq('Sac Gros').sum() == 5487
        assert frame.Value_purchased.notna().sum() == 4266
        assert frame.Value_purchased.sum() == 173717070
        assert frame.Purchase_sack_price_unresolved.notna().all()
        assert str(frame.Purchase_sack_price_unresolved.dtype) == 'boolean'

        path = countries_root() / 'Senegal/2021-22/Data/s16b_me_sen2021.dta'
        raw = lt.get_dataframe(path, convert_categoricals=False, missing_codes=False)
        keys = ['grappe', 'menage', 's16bq01']
        original = raw[raw['s16bq02'].eq(1)].set_index(keys)
        native = pd.MultiIndex.from_frame(frame[keys])
        assert original.index.is_unique and native.is_unique and set(native) == set(original.index)
        labels = original.reindex(native)['s16bq03b'].map(adapter.USED_UNITS)
        assert frame.u_native.reset_index(drop=True).equals(
            labels.astype('string').reset_index(drop=True))

        uses = held_audit['classified']
        purchases = held_audit['sack_priced_mineral']
        units = frame.index.get_level_values('u')
        # The rulings on the other sacks (2026-12-31, 2027-01-01) decide 512
        # seed lines by Section 16C, planted area or the groundnut mean: 434
        # of these classes (409 ambiguous) and 78 on the card's medium and
        # small sacks; their own tests cover them.  The rest are as the first
        # two rulings left them.
        later = frame.Derivation.str.contains(
            'seed-read-as-kilogram-by-|seed-sack-|groundnut-seed-sack-', na=False).to_numpy()
        open_lines = native.isin(pd.MultiIndex.from_frame(
            uses.loc[uses.classification.ne('likely_kilograms'), keys]))
        ambiguous = native.isin(pd.MultiIndex.from_frame(
            uses.loc[uses.classification.eq('open_ambiguous'), keys]))
        assert (later.sum(), (later & open_lines).sum(), (later & ambiguous).sum()) == (512, 434, 409)
        assert set(units[open_lines & ~later]) == {'Sac Gros', adapter.SACK_50KG_UNIT}
        assert set(units[ambiguous & ~later]) == {'Sac Gros'}
        for key, group in (
            (adapter._USE_KEY, uses.loc[uses.classification.eq('likely_kilograms')]),
            (adapter._PRICE_KEY, purchases.loc[~purchases.in_gh2214_reviewed]),
        ):
            selected = frame.Derivation.str.contains(key, regex=False, na=False)
            assert np.array_equal(selected, native.isin(pd.MultiIndex.from_frame(group[keys])))
            if key == adapter._USE_KEY:
                assert set(units[selected.to_numpy()]) == {'Kg'}
                assert frame.loc[selected, 'Derivation'].str.contains(
                    '::plot_inputs::use-from-plot-sacks', regex=False).sum() == 2
            else:
                assert selected.equals(frame.Purchase_sack_price_unresolved)
                assert frame.loc[selected, 'Unit_purchased'].eq('Kg').all()
            replay = country.derivation_inputs(key)
            actual = frame.loc[selected].droplevel('v').reorder_levels(replay.index.names)
            assert replay.index.is_unique and set(replay.index) == set(actual.index)
            linked = pd.MultiIndex.from_frame(replay[keys])
            assert linked.equals(pd.MultiIndex.from_frame(actual.reindex(replay.index)[keys]))
            for name in replay.columns:
                if name.startswith('s16b') and name not in keys:
                    pd.testing.assert_series_equal(
                        replay[name].reset_index(drop=True),
                        original.reindex(linked)[name].reset_index(drop=True),
                        check_dtype=False, check_exact=True)

    @_private
    def test_public_replay_uses_full_wave_prices_and_selected_parcels(self):
        """Reproduce both selections with public calls and no direct file read."""
        country = ll.Country('Senegal')
        frame = country.plot_inputs(waves=['2021-22']).reset_index(drop=True)
        uses = country.derivation_inputs(adapter._USE_KEY, wave='2021-22')
        flags = country.derivation_inputs(adapter._PRICE_KEY, wave='2021-22')
        household = ['grappe', 'menage']
        keys = household + ['s16bq01']

        def identities(rows):
            index = pd.MultiIndex.from_frame(rows[keys])
            assert index.is_unique
            return index

        def reviewed(key):
            mask = frame.Derivation.str.contains('::plot_inputs::' + key, regex=False, na=False)
            return frame.index[mask] + 1  # positions in this slice, not in the file

        # The two calls have different grains. The applied table supplies
        # comparison purchases even for inputs outside either selection.
        fields = [col for col in uses if col.startswith('s16b')]
        applied = frame[household + fields].astype('float64')
        parcels = [col for col in uses if col.startswith('s16a')]
        evidence = (uses[household + parcels].drop_duplicates(household)
                    .explode(parcels, ignore_index=True).astype('float64'))
        scores = aud.classify_sac_gros_lines(
            applied, evidence, reviewed_use_records=reviewed('use-from-plot-sacks'))
        # Unselected households can lack parcel evidence in this replay.
        matched = scores.loc[identities(scores).isin(identities(uses))]
        assert len(matched) == len(uses) == 4627
        assert matched.classification.eq('likely_kilograms').all()

        screened = aud.find_sack_priced_mineral_purchases(
            applied.assign(vague=frame.vague),
            reviewed_purchase_records=reviewed('purchase-in-50kg-sacks'))
        unresolved = screened.loc[~screened.in_gh2214_reviewed]
        assert len(unresolved) == len(flags) == 16
        assert set(identities(unresolved)) == set(identities(flags))

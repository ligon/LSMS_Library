"""Tests for GH #2485: Senegal 2021-22 plot_inputs "Sac Gros" audit.

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data): exercise
     every Tier 1 / Tier 2 / direct-conflict / Tier 3 classification branch,
     sack-priced mineral-fertilizer screening, cross-EHCVM unit-code shift
     detection, counterfactual seed_kg/nitrogen_kg computation without input
     mutation, and the zero-build-closure invariant (the audit module must not
     enter any country/wave build closure or move any cache hash).
  2. ``@pytest.mark.requires_s3`` held-data verification tests: pin the 5,452
     positive ``s16bq03b == 2`` count (5,487 total raw / 5,485 served), the
     2,065 / 2,434 exact purchase match, the 1,196 mineral-fertilizer
     breakdown, the 15 uncorrected sack-priced kg purchases on ``Sac Gros``
     (16 at ``ratio >= 20``, 15 strictly ``> 20``), the 9-release cross-EHCVM
     code-2 table, and exact ``seed_kg`` / ``nitrogen_kg`` sensitivity deltas.
"""
from __future__ import annotations

import ast
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import (
    _build_registry as br,
    _senegal_2021_sac_gros_audit as aud,
    ehcvm,
    local_tools as lt,
    s16b_corrections,
)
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

    def test_audit_module_is_outside_all_build_closures(self):
        target_mod = 'lsms_library._senegal_2021_sac_gros_audit'
        for fn in (lt.get_dataframe, s16b_corrections.correct_s16b, ehcvm.served_unit_labels):
            names = {p.split('=', 1)[0] for p in br._closure_parts(fn, set())}
            assert not any(n.startswith(target_mod) for n in names), f'{target_mod} leaked into {fn}'

        for rel in (
            'Senegal/2021-22/_/plot_inputs.py',
            'Senegal/2018-19/_/plot_inputs.py',
            'Senegal/_/s16b_2021.py',
        ):
            src = (countries_root() / rel).read_text(encoding='utf-8')
            tree = ast.parse(src)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all('_senegal_2021_sac_gros_audit' not in a.name for a in node.names)
                elif isinstance(node, ast.ImportFrom):
                    assert '_senegal_2021_sac_gros_audit' not in (node.module or '')
            fp = br.framework_imports_fingerprint((str(countries_root() / rel),))
            if rel.endswith('s16b_2021.py'):
                assert fp == ''
            else:
                assert fp  # wave drivers have non-empty framework import fingerprints


@pytest.fixture(scope='module')
def held_audit():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return aud.run_senegal_2021_audit()


@pytest.mark.requires_s3
class TestHeldDataGH2485:
    def test_senegal_2021_sac_gros_counts_and_classification(self, held_audit):
        c = held_audit['counts']
        assert c['raw_applied_rows'] == 9368
        assert c['raw_sac_gros_all'] == 5487
        assert c['raw_sac_gros_positive'] == 5452
        assert c['raw_sac_gros_missing_qty'] == 35
        assert c['served_sac_gros_all'] == 5485
        assert c['served_sac_gros_positive'] == 5450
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

    def test_fifteen_uncorrected_sack_priced_mineral_fertilizer_purchases(self, held_audit):
        c = held_audit['counts']
        assert c['sack_priced_mineral_ge20_total'] == 22
        assert c['sack_priced_mineral_gh2214'] == 6
        assert c['sack_priced_mineral_uncorrected_ge20'] == 16
        assert c['sack_priced_mineral_uncorrected_sac_gros'] == 15
        assert c['sack_priced_mineral_uncorrected_gt20'] == 15

        sp = held_audit['sack_priced_mineral']
        uncorr_sg = sp.loc[~sp['in_gh2214_reviewed'] & sp['on_sac_gros_use']]
        assert sorted(uncorr_sg['record_1based'].tolist()) == [
            30, 36, 162, 169, 12011, 29744, 39341, 42789,
            43229, 43231, 50603, 68933, 68936, 68954, 69012,
        ]
        # The 16th >= 20x line is record 48725 (s16bq03b == 3, Sac moyen).
        extra = sp.loc[~sp['in_gh2214_reviewed'] & ~sp['on_sac_gros_use']]
        assert extra['record_1based'].tolist() == [48725]

    def test_cross_ehcvm_code_2_asymmetry_table(self, held_audit):
        tbl = held_audit['ehcvm_code2'].set_index(['country', 'wave'])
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

    def test_seed_kg_and_nitrogen_kg_sensitivity_and_served_unchanged(self, held_audit):
        imp = held_audit['impact'].set_index(['scenario', 'metric'])

        # Current served Senegal 2021-22
        assert imp.loc[('current', 'seed_kg'), 'n_hh_positive'] == 511
        assert imp.loc[('current', 'seed_kg'), 'total_kg'] == pytest.approx(29202.51, abs=0.02)
        assert imp.loc[('current', 'nitrogen_kg'), 'n_hh'] == 52
        assert imp.loc[('current', 'nitrogen_kg'), 'n_hh_positive'] == 49
        assert imp.loc[('current', 'nitrogen_kg'), 'total_kg'] == pytest.approx(1033.21, abs=0.02)

        # Reclassifying likely_kilograms -> Kg (amb unchanged vs NA)
        for scen in ('likely_kg_amb_unchanged', 'likely_kg_amb_na'):
            assert imp.loc[(scen, 'seed_kg'), 'n_hh_positive'] == 2212
            assert imp.loc[(scen, 'seed_kg'), 'total_kg'] == pytest.approx(300673.39, abs=0.02)
            assert imp.loc[(scen, 'nitrogen_kg'), 'n_hh'] == 767
            assert imp.loc[(scen, 'nitrogen_kg'), 'n_hh_positive'] == 759
            assert imp.loc[(scen, 'nitrogen_kg'), 'total_kg'] == pytest.approx(55094.84, abs=0.02)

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

        # Confirm served Country('Senegal').plot_inputs(waves=['2021-22']) was NOT mutated
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            pi21 = ll.Country('Senegal').plot_inputs(waves=['2021-22'])
        assert int(pd.Series(pi21.index.get_level_values('u'), dtype='string').eq('Sac Gros').sum()) == 5485

"""Tests for GH #1482: EHCVM ``Tonne``-coded ``plot_inputs`` re-measurement
and Mali-ML6-style household-report evidence-rule simulation
(``Burkina_Faso`` + ``CotedIvoire``, ``Benin``, ``Senegal``, ``Togo``).

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data):
     - Exercise every ML6 ``s16b`` household-report and ``s16a`` parcel branch
       (reunited via purchase/gift/parcel, mixed-unit conflict blocking,
       CFA-price-gated vs un-gated ``Tonne`` anchor confirmation, ``p99(Kg)``
       dose withholding, one case per missing-evidence state, units that may
       not be compared, and non-mutating ``nitrogen_kg`` counterfactuals).
     - Site Q outcome counts on ``Tonne`` rows, from production
       ``quantity_audit.audit_quantities``.
     - No ``_BUILD_TRANSFORMS`` closure or wave script reaches the module.
     - All synthetic IDs use prefixed non-numeric strings (``'syn_ea_*'``,
       ``'syn_hh_*'``).
  2. ``@pytest.mark.requires_s3`` held-data verification tests (one audit pass,
     held by a module-scoped fixture):
     - Pin exact Item 1 (``Burkina_Faso`` ``2018-19``, ``2021-22`` Panel & raw
       ``Cross_Section``, both ``s16b`` and ``s16a``) and Item 2
       (``CotedIvoire``, ``Benin``, ``Senegal``, ``Togo`` ``2018-19``/``2018``
       and ``2021-22``) counts, GH #1445 reconciliation, CFA unit-values, Site Q
       outcomes, and counterfactual ``nitrogen_kg`` totals.
"""
from __future__ import annotations

import ast
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import (
    _build_registry,
    _ehcvm_tonne_plot_inputs_audit as aud,
    ehcvm,
    local_tools,
    s16b_corrections,
)
from lsms_library.paths import countries_root


def _synthetic_s16b_and_s16a():
    """Synthetic EHCVM s16b + s16a covering every ML6 household-report branch.

    Uses 100 synthetic Kg households (doses 10..1000 kg/ha -> p99 = 990.1 kg/ha;
    median kg purchase price = 300 CFA/kg) plus 8 synthetic Tonne households
    testing every classification verdict and guard.
    """
    b_code_rows = []
    b_lbl_rows = []
    a_code_rows = []
    a_lbl_rows = []

    # 100 synthetic Kg baseline households on 1.0 ha (doses 10..1000 kg/ha)
    for k in range(1, 101):
        ea = 'syn_ea_kg'
        hh = f'syn_hh_kg_{k:03d}'
        q = 10.0 * k
        b_code_rows.append(dict(
            grappe=ea, menage=hh, s16bq01=3, s16bq02=1,
            s16bq03a=q, s16bq03b=2, s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan,
            s16bq08=1, s16bq09a=q, s16bq09b=2, s16bq09c=300.0 * q,
        ))
        b_lbl_rows.append(dict(
            grappe=ea, menage=hh, s16bq01='Engrais inorganiques - Urée', s16bq02='Oui',
            s16bq03a=q, s16bq03b='Kilogramme', s16bq05='Non', s16bq07a=np.nan, s16bq07b=pd.NA,
            s16bq08='Oui', s16bq09a=q, s16bq09b='Kilogramme', s16bq09c=300.0 * q,
        ))
        a_code_rows.append(dict(
            grappe=ea, menage=hh, s16aq02=1, s16aq03=1,
            s16aq09a=1.0, s16aq09b=1, s16aq47=1.0,
            s16aq29a1=q, s16aq29a2=1, s16aq29c1=np.nan, s16aq29c2=np.nan,
        ))
        a_lbl_rows.append(dict(
            grappe=ea, menage=hh, s16aq02=1, s16aq03=1,
            s16aq09a=1.0, s16aq09b='Hectare', s16aq47=1.0,
            s16aq29a1=q, s16aq29a2='Kilogramme', s16aq29c1=np.nan, s16aq29c2=pd.NA,
        ))

    # 8 synthetic Tonne households covering every verdict
    cases = [
        # 1. Reunited -> Kg via exact purchase match (25 t used, 25 Kg bought @ 300 CFA/kg)
        ('syn_hh_t01', 3, 25.0, 2, np.nan, pd.NA, 1, 25.0, 2, 'Kilogramme', 7500.0, 1.0, np.nan, pd.NA),
        # 2. Reunited -> Sac via exact s16a parcel sum (4 t used, unpurchased, s16a = 4 Sac)
        ('syn_hh_t02', 5, 4.0, 2, np.nan, pd.NA, 2, np.nan, np.nan, pd.NA, np.nan, 2.0, 4.0, 'Sac'),
        # 3. Reunited -> Kg via exact gift match (50 t used, 50 Kg gifted)
        ('syn_hh_t03', 3, 50.0, 1, 50.0, 'Kilogramme', 2, np.nan, np.nan, pd.NA, np.nan, 1.0, np.nan, pd.NA),
        # 4. Tonne-priced Tonne: 2.0 t bought as 2.0 Tonne @ 300,000 CFA/t (1000x kg med) on 1.0 ha (dose=2000 > p99=990.1)
        #    Protected by price-gated AND strict Tonne anchor!
        ('syn_hh_t04', 5, 2.0, 2, np.nan, pd.NA, 1, 2.0, 3, 'Tonne', 600000.0, 1.0, np.nan, pd.NA),
        # 5. Sack-priced Tonne: 3.0 t bought as 3.0 Tonne @ 15,000 CFA/unit (50x kg med) on 1.0 ha (dose=3000 > p99)
        #    Withheld under price-gated ML6; shielded under strict un-gated ML6!
        ('syn_hh_t05', 3, 3.0, 2, np.nan, pd.NA, 1, 3.0, 3, 'Tonne', 45000.0, 1.0, np.nan, pd.NA),
        # 6. Unanchored high dose -> withheld (5.0 t on 1.0 ha = 5000 > 990.1)
        ('syn_hh_t06', 5, 5.0, 2, np.nan, pd.NA, 2, np.nan, np.nan, pd.NA, np.nan, 1.0, np.nan, pd.NA),
        # 7. Unanchored plausible dose -> kept (0.5 t on 2.0 ha = 250 <= 990.1)
        ('syn_hh_t07', 3, 0.5, 2, np.nan, pd.NA, 2, np.nan, np.nan, pd.NA, np.nan, 2.0, np.nan, pd.NA),
        # 8. Missing area -> indeterminate, even with large q=10 t
        ('syn_hh_t08', 5, 10.0, 2, np.nan, pd.NA, 2, np.nan, np.nan, pd.NA, np.nan, np.nan, np.nan, pd.NA),
        # 9. Conflicting own-report anchors (purchase=Kg, s16a=Sac, both == 2.0) -> blocked from reunion -> dose=2000 > p99 -> withheld!
        ('syn_hh_t09', 5, 2.0, 2, np.nan, pd.NA, 1, 2.0, 2, 'Kilogramme', 30000.0, 1.0, 2.0, 'Sac'),
    ]

    for hh, code, q, g_fl, qg, ug, p_fl, qp, up_code, up_lbl, vp, area_ha, pq, pu in cases:
        ea = 'syn_ea_t'
        inp_lbl = 'Engrais inorganiques - Urée' if code == 3 else 'Engrais inorganiques - NPK/Formule unique'
        b_code_rows.append(dict(
            grappe=ea, menage=hh, s16bq01=code, s16bq02=1,
            s16bq03a=q, s16bq03b=3, s16bq05=g_fl, s16bq07a=qg,
            s16bq07b=(2 if (pd.notna(ug) and ug == 'Kilogramme') else np.nan),
            s16bq08=p_fl, s16bq09a=qp, s16bq09b=up_code, s16bq09c=vp,
        ))
        b_lbl_rows.append(dict(
            grappe=ea, menage=hh, s16bq01=inp_lbl, s16bq02='Oui',
            s16bq03a=q, s16bq03b='Tonne', s16bq05=('Oui' if g_fl == 1 else 'Non'), s16bq07a=qg, s16bq07b=ug,
            s16bq08=('Oui' if p_fl == 1 else 'Non'), s16bq09a=qp, s16bq09b=up_lbl, s16bq09c=vp,
        ))
        if pd.notna(area_ha):
            a_code_rows.append(dict(
                grappe=ea, menage=hh, s16aq02=1, s16aq03=1,
                s16aq09a=area_ha, s16aq09b=1, s16aq47=area_ha,
                s16aq29a1=np.nan, s16aq29a2=np.nan,
                s16aq29c1=pq if code == 5 else np.nan,
                s16aq29c2=(3 if (pd.notna(pu) and pu == 'Sac') else np.nan),
            ))
            a_lbl_rows.append(dict(
                grappe=ea, menage=hh, s16aq02=1, s16aq03=1,
                s16aq09a=area_ha, s16aq09b='Hectare', s16aq47=area_ha,
                s16aq29a1=np.nan, s16aq29a2=pd.NA,
                s16aq29c1=pq if code == 5 else np.nan, s16aq29c2=pu if code == 5 else pd.NA,
            ))

    return (
        pd.DataFrame(b_code_rows),
        pd.DataFrame(b_lbl_rows),
        pd.DataFrame(a_code_rows),
        pd.DataFrame(a_lbl_rows),
    )


class TestOfflineML6AndSiteQ:

    def test_s16b_ml6_price_gated_vs_strict_all_branches(self):
        bc, bl, ac, al = _synthetic_s16b_and_s16a()
        cls_pg, sum_pg = aud.classify_s16b_tonne_rows(bc, bl, ac, al, scope='inorganic', price_gate_tonne_anchor=True)
        cls_st, sum_st = aud.classify_s16b_tonne_rows(bc, bl, ac, al, scope='inorganic', price_gate_tonne_anchor=False)

        assert len(cls_pg) == 9
        assert sum_pg['kg_dose_n'] == 100
        assert sum_pg['kg_dose_p99'] == pytest.approx(pd.Series(np.arange(10.0, 1001.0, 10.0)).quantile(0.99))
        assert sum_pg['med_cfa_per_kg'] == pytest.approx(300.0)

        v_pg = cls_pg.set_index('menage')['verdict'].to_dict()
        u_pg = cls_pg.set_index('menage')['target_unit'].to_dict()
        r_pg = cls_pg.set_index('menage')['reason'].to_dict()
        pb_pg = cls_pg.set_index('menage')['price_band'].to_dict()

        assert v_pg['syn_hh_t01'] == 'reunited' and u_pg['syn_hh_t01'] == 'Kg'
        assert v_pg['syn_hh_t02'] == 'reunited' and u_pg['syn_hh_t02'] == 'Sac'
        assert v_pg['syn_hh_t03'] == 'reunited' and u_pg['syn_hh_t03'] == 'Kg'
        assert v_pg['syn_hh_t04'] == 'confirmed_tonne' and pb_pg['syn_hh_t04'] == 'tonne_priced'
        # Price-gated catches sack-priced up=Tonne (syn_hh_t05) via dose > p99!
        assert v_pg['syn_hh_t05'] == 'withheld' and pb_pg['syn_hh_t05'] == 'sack_priced'
        assert v_pg['syn_hh_t06'] == 'withheld' and r_pg['syn_hh_t06'] == 'dose_exceeds_p99_kg'
        assert v_pg['syn_hh_t07'] == 'kept' and r_pg['syn_hh_t07'] == 'dose_within_p99_kg'
        assert v_pg['syn_hh_t08'] == 'indeterminate' and r_pg['syn_hh_t08'] == 'no_area'
        # Conflicting purchase (Kg) vs s16a (Sac) blocks reunion and falls through to dose withholding
        assert v_pg['syn_hh_t09'] == 'withheld' and pd.isna(u_pg['syn_hh_t09'])

        # Strict un-gated ML6 shields syn_hh_t05 despite its 50x sack price
        v_st = cls_st.set_index('menage')['verdict'].to_dict()
        assert v_st['syn_hh_t05'] == 'confirmed_tonne'
        assert (sum_pg['n_withheld'], sum_st['n_withheld']) == (3, 2)
        assert (sum_pg['n_kept'], sum_pg['n_indeterminate']) == (1, 1)

    def test_parcel_area_gps_gate_and_gh327_clamp(self):
        # Exercises the three plot_features_for_wave rules in _parcel_area_array:
        #   (i) s16aq02.notna() & s16aq03.notna() filter drops placeholder rows
        #   (ii) s16aq47 is gated on s16aq45 == 1 (s16aq45 == 2 falls back to s16aq09a/b)
        #   (iii) GH #327 clamp (0 < area <= 1000 ha) turns m^2 s16aq47 > 1000 (and <= 0) to NaN
        s16a_codes = pd.DataFrame([
            # Row 0: s16aq45 == 2 -> ignores spurious s16aq47=500.0, uses farmer 1.5 ha
            dict(grappe='syn_ea_ar', menage='syn_hh_ar1', s16aq02=1, s16aq03=1,
                 s16aq45=2, s16aq47=500.0, s16aq09a=1.5, s16aq09b=1),
            # Row 1: s16aq45 == 2 -> ignores s16aq47=999.0, converts 25,000 m^2 -> 2.5 ha
            dict(grappe='syn_ea_ar', menage='syn_hh_ar1', s16aq02=1, s16aq03=2,
                 s16aq45=2, s16aq47=999.0, s16aq09a=25000.0, s16aq09b=2),
            # Row 2: s16aq45 == 1 with m^2 s16aq47=15000.0 (> 1000 ha) -> clamped to NaN (no fallback to est)
            dict(grappe='syn_ea_ar', menage='syn_hh_ar2', s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=15000.0, s16aq09a=1.5, s16aq09b=1),
            # Row 3: s16aq45 == 1 with s16aq47=0.0 (non-positive) -> clamped to NaN
            dict(grappe='syn_ea_ar', menage='syn_hh_ar3', s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=0.0, s16aq09a=2.0, s16aq09b=1),
            # Row 4: placeholder row missing s16aq03 -> NaN even if area fields are populated
            dict(grappe='syn_ea_ar', menage='syn_hh_ar4', s16aq02=0, s16aq03=np.nan,
                 s16aq45=1, s16aq47=3.0, s16aq09a=3.0, s16aq09b=1),
            # Row 5: valid GPS measurement within (0, 1000] ha -> 4.25 ha
            dict(grappe='syn_ea_ar', menage='syn_hh_ar5', s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=4.25, s16aq09a=4.0, s16aq09b=1),
        ])
        p_area = aud.compute_parcel_area_ha(s16a_codes)
        assert p_area.iloc[0] == pytest.approx(1.5)
        assert p_area.iloc[1] == pytest.approx(2.5)
        assert np.isnan(p_area.iloc[2])
        assert np.isnan(p_area.iloc[3])
        assert np.isnan(p_area.iloc[4])
        assert p_area.iloc[5] == pytest.approx(4.25)

        hh_area = aud.compute_farm_area_ha(s16a_codes)
        assert hh_area.loc[('syn_ea_ar', 'syn_hh_ar1')] == pytest.approx(4.0)
        assert np.isnan(hh_area.loc[('syn_ea_ar', 'syn_hh_ar2')])
        assert np.isnan(hh_area.loc[('syn_ea_ar', 'syn_hh_ar3')])
        assert np.isnan(hh_area.loc[('syn_ea_ar', 'syn_hh_ar4')])
        assert hh_area.loc[('syn_ea_ar', 'syn_hh_ar5')] == pytest.approx(4.25)

        # Verify ML6 dose impact: s16aq45 == 2 prevents spurious s16aq47=500 ha from masking a 5 t outlier,
        # while s16aq45 == 1 with s16aq47=20000 m^2 clamps area to NaN (indeterminate)
        bc, bl, ac, al = _synthetic_s16b_and_s16a()
        ac['s16aq45'] = 1
        bc_extra = pd.DataFrame([
            dict(grappe='syn_ea_ar', menage='syn_hh_g2', s16bq01=5, s16bq02=1,
                 s16bq03a=5.0, s16bq03b=3, s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan,
                 s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
            dict(grappe='syn_ea_ar', menage='syn_hh_m2', s16bq01=5, s16bq02=1,
                 s16bq03a=5.0, s16bq03b=3, s16bq05=2, s16bq07a=np.nan, s16bq07b=np.nan,
                 s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan),
        ])
        bl_extra = pd.DataFrame([
            dict(grappe='syn_ea_ar', menage='syn_hh_g2', s16bq01='Engrais inorganiques - NPK/Formule unique',
                 s16bq02='Oui', s16bq03a=5.0, s16bq03b='Tonne', s16bq05='Non', s16bq07a=np.nan, s16bq07b=pd.NA,
                 s16bq08='Non', s16bq09a=np.nan, s16bq09b=pd.NA, s16bq09c=np.nan),
            dict(grappe='syn_ea_ar', menage='syn_hh_m2', s16bq01='Engrais inorganiques - NPK/Formule unique',
                 s16bq02='Oui', s16bq03a=5.0, s16bq03b='Tonne', s16bq05='Non', s16bq07a=np.nan, s16bq07b=pd.NA,
                 s16bq08='Non', s16bq09a=np.nan, s16bq09b=pd.NA, s16bq09c=np.nan),
        ])
        ac_extra = pd.DataFrame([
            dict(grappe='syn_ea_ar', menage='syn_hh_g2', s16aq02=1, s16aq03=1,
                 s16aq45=2, s16aq47=500.0, s16aq09a=1.0, s16aq09b=1,
                 s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan),
            dict(grappe='syn_ea_ar', menage='syn_hh_m2', s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=20000.0, s16aq09a=2.0, s16aq09b=1,
                 s16aq29a1=np.nan, s16aq29a2=np.nan, s16aq29c1=np.nan, s16aq29c2=np.nan),
        ])
        al_extra = pd.DataFrame([
            dict(grappe='syn_ea_ar', menage='syn_hh_g2', s16aq02=1, s16aq03=1,
                 s16aq45='Non', s16aq47=500.0, s16aq09a=1.0, s16aq09b='Hectare',
                 s16aq29a1=np.nan, s16aq29a2=pd.NA, s16aq29c1=np.nan, s16aq29c2=pd.NA),
            dict(grappe='syn_ea_ar', menage='syn_hh_m2', s16aq02=1, s16aq03=1,
                 s16aq45='Oui', s16aq47=20000.0, s16aq09a=2.0, s16aq09b='Hectare',
                 s16aq29a1=np.nan, s16aq29a2=pd.NA, s16aq29c1=np.nan, s16aq29c2=pd.NA),
        ])
        cls_ar, _ = aud.classify_s16b_tonne_rows(
            pd.concat([bc, bc_extra], ignore_index=True),
            pd.concat([bl, bl_extra], ignore_index=True),
            pd.concat([ac, ac_extra], ignore_index=True),
            pd.concat([al, al_extra], ignore_index=True),
            scope='inorganic',
            price_gate_tonne_anchor=True,
        )
        by_hh = cls_ar.set_index('menage')
        assert by_hh.loc['syn_hh_g2', 'farm_area_ha'] == pytest.approx(1.0)
        assert by_hh.loc['syn_hh_g2', 'verdict'] == 'withheld'
        assert np.isnan(by_hh.loc['syn_hh_m2', 'farm_area_ha'])
        assert by_hh.loc['syn_hh_m2', 'verdict'] == 'indeterminate'
        assert by_hh.loc['syn_hh_m2', 'reason'] == 'no_area'

    def test_s16a_parcel_ml6_reunite_confirm_withhold_kept(self):
        # 100 Kg baseline parcels (10..1000 kg/ha -> p99 = 990.1) + 4 Tonne parcels
        bc_rows, bl_rows, ac_rows, al_rows = [], [], [], []
        for k in range(1, 101):
            hh = f'syn_hh_pk_{k:03d}'
            q = 10.0 * k
            bc_rows.append(dict(grappe='syn_ea_p', menage=hh, s16bq01=3, s16bq02=1, s16bq03a=q, s16bq03b=2, s16bq08=1, s16bq09a=q, s16bq09b=2, s16bq09c=300.0 * q))
            bl_rows.append(dict(grappe='syn_ea_p', menage=hh, s16bq01='Urée', s16bq02='Oui', s16bq03a=q, s16bq03b='Kilogramme', s16bq08='Oui', s16bq09a=q, s16bq09b='Kilogramme', s16bq09c=300.0 * q))
            ac_rows.append(dict(grappe='syn_ea_p', menage=hh, s16aq02=1, s16aq03=1, s16aq09a=1.0, s16aq09b=1, s16aq47=1.0, s16aq29a1=q, s16aq29a2=1))
            al_rows.append(dict(grappe='syn_ea_p', menage=hh, s16aq02=1, s16aq03=1, s16aq09a=1.0, s16aq09b='Hectare', s16aq47=1.0, s16aq29a1=q, s16aq29a2='Kilogramme'))

        # Parcel case 1: 150 t on plot 1_1 + 300 kg on plot 1_2 == 450 kg in s16b -> reunited to Kg!
        bc_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt1', s16bq01=3, s16bq02=1, s16bq03a=450.0, s16bq03b=2, s16bq08=1, s16bq09a=450.0, s16bq09b=2, s16bq09c=135000.0))
        bl_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt1', s16bq01='Urée', s16bq02='Oui', s16bq03a=450.0, s16bq03b='Kilogramme', s16bq08='Oui', s16bq09a=450.0, s16bq09b='Kilogramme', s16bq09c=135000.0))
        ac_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt1', s16aq02=1, s16aq03=1, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=150.0, s16aq29a2=2))
        al_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt1', s16aq02=1, s16aq03=1, s16aq09a=2.0, s16aq09b='Hectare', s16aq47=2.0, s16aq29a1=150.0, s16aq29a2='Tonne'))
        ac_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt1', s16aq02=1, s16aq03=2, s16aq09a=2.0, s16aq09b=1, s16aq47=2.0, s16aq29a1=300.0, s16aq29a2=1))
        al_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt1', s16aq02=1, s16aq03=2, s16aq09a=2.0, s16aq09b='Hectare', s16aq47=2.0, s16aq29a1=300.0, s16aq29a2='Kilogramme'))

        # Parcel case 2: 50 t on 0.5 ha (100,000 kg/ha > p99), s16b says 175 kg (doesn't sum) -> withheld!
        bc_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt2', s16bq01=3, s16bq02=1, s16bq03a=175.0, s16bq03b=2, s16bq08=2, s16bq09a=np.nan, s16bq09b=np.nan, s16bq09c=np.nan))
        bl_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt2', s16bq01='Urée', s16bq02='Oui', s16bq03a=175.0, s16bq03b='Kilogramme', s16bq08='Non', s16bq09a=np.nan, s16bq09b=pd.NA, s16bq09c=np.nan))
        ac_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt2', s16aq02=1, s16aq03=1, s16aq09a=0.5, s16aq09b=1, s16aq47=0.5, s16aq29a1=50.0, s16aq29a2=2))
        al_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt2', s16aq02=1, s16aq03=1, s16aq09a=0.5, s16aq09b='Hectare', s16aq47=0.5, s16aq29a1=50.0, s16aq29a2='Tonne'))

        # Parcel case 3: 2 t on 1.0 ha (dose=2000 > p99), confirmed by s16b 2.0 Tonne @ 300,000 CFA/t -> confirmed_tonne!
        bc_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt3', s16bq01=3, s16bq02=1, s16bq03a=2.0, s16bq03b=3, s16bq08=1, s16bq09a=2.0, s16bq09b=3, s16bq09c=600000.0))
        bl_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt3', s16bq01='Urée', s16bq02='Oui', s16bq03a=2.0, s16bq03b='Tonne', s16bq08='Oui', s16bq09a=2.0, s16bq09b='Tonne', s16bq09c=600000.0))
        ac_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt3', s16aq02=1, s16aq03=1, s16aq09a=1.0, s16aq09b=1, s16aq47=1.0, s16aq29a1=2.0, s16aq29a2=2))
        al_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt3', s16aq02=1, s16aq03=1, s16aq09a=1.0, s16aq09b='Hectare', s16aq47=1.0, s16aq29a1=2.0, s16aq29a2='Tonne'))

        # Parcel case 4: 1.0 t on 5.0 ha (dose=200 <= p99), no s16b exact match -> kept!
        ac_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt4', s16aq02=1, s16aq03=1, s16aq09a=5.0, s16aq09b=1, s16aq47=5.0, s16aq29a1=1.0, s16aq29a2=2))
        al_rows.append(dict(grappe='syn_ea_pt', menage='syn_hh_pt4', s16aq02=1, s16aq03=1, s16aq09a=5.0, s16aq09b='Hectare', s16aq47=5.0, s16aq29a1=1.0, s16aq29a2='Tonne'))

        cls, summ = aud.classify_s16a_parcel_tonne_rows(
            pd.DataFrame(ac_rows), pd.DataFrame(al_rows),
            pd.DataFrame(bc_rows), pd.DataFrame(bl_rows),
        )
        verdicts = cls.set_index('menage')['verdict'].to_dict()
        assert verdicts == {
            'syn_hh_pt1': 'reunited',
            'syn_hh_pt2': 'withheld',
            'syn_hh_pt3': 'confirmed_tonne',
            'syn_hh_pt4': 'kept',
        }
        assert summ['n_reunited'] == 1 and summ['n_withheld'] == 1
        assert summ['n_confirmed_tonne'] == 1 and summ['n_kept'] == 1

    @staticmethod
    def _tonne_case(**over):
        """100 Kg baseline households plus ONE Tonne household, edited by *over*."""
        bc, bl, ac, al = _synthetic_s16b_and_s16a()
        keep_b = (bc['grappe'] == 'syn_ea_kg') | (bc['menage'] == 'syn_hh_t04')
        keep_a = (ac['grappe'] == 'syn_ea_kg') | (ac['menage'] == 'syn_hh_t04')
        bc, bl, ac, al = bc[keep_b].copy(), bl[keep_b].copy(), ac[keep_a].copy(), al[keep_a].copy()
        for col, (code, label) in over.items():
            c, l = (ac, al) if col.startswith('s16a') else (bc, bl)
            hit = c['menage'] == 'syn_hh_t04'
            c[col], l[col] = c[col].astype(object), l[col].astype(object)
            c.loc[hit, col] = code
            l.loc[hit, col] = label
        return bc, bl, ac, al

    @pytest.mark.parametrize(('over', 'verdict', 'reason'), [
        ({}, 'confirmed_tonne', 'tonne_anchor_price_confirmed'),
        ({'s16bq09c': (np.nan, np.nan)}, 'indeterminate', 'tonne_anchor_no_price'),
        # purchase does not match the amount used: its price says nothing here
        ({'s16bq09a': (7.0, 7.0), 's16bq05': (1, 'Oui'), 's16bq07a': (2.0, 2.0),
          's16bq07b': (3, 'Tonne')}, 'indeterminate', 'tonne_anchor_unpriced_report'),
        ({'s16bq09a': (7.0, 7.0)}, 'withheld', 'dose_exceeds_p99_kg'),
        ({'s16bq09a': (7.0, 7.0), 's16aq47': (np.nan, np.nan), 's16aq09a': (np.nan, np.nan)},
         'indeterminate', 'no_area'),
        # a catch-all unit names nothing the row could be reunited to
        ({'s16bq09b': (9, 'Autre (à préciser)')}, 'withheld', 'dose_exceeds_p99_kg'),
        ({'s16bq09b': (4, 'Sac (50 kg)')}, 'reunited', 'exact_own_report_unit'),
    ])
    def test_each_evidence_state(self, over, verdict, reason):
        cls, _ = aud.classify_s16b_tonne_rows(*self._tonne_case(**over))
        assert cls[['verdict', 'reason']].to_numpy().tolist() == [[verdict, reason]]

    def test_no_kg_reference_is_indeterminate_not_within(self):
        bc, bl, ac, al = self._tonne_case()
        only = bc['menage'] == 'syn_hh_t04'
        cls, s = aud.classify_s16b_tonne_rows(bc[only], bl[only], ac, al)
        assert np.isnan(s['med_cfa_per_kg']) and np.isnan(s['kg_dose_p99'])
        assert cls['reason'].tolist() == ['tonne_anchor_no_reference']
        bc.loc[only, 's16bq09a'] = 7.0
        cls, _ = aud.classify_s16b_tonne_rows(bc[only], bl[only], ac, al)
        assert cls[['verdict', 'reason']].to_numpy().tolist() == [['indeterminate', 'no_kg_dose_reference']]

    @pytest.mark.parametrize(('units', 'expected'), [
        (['Sac', 'Sac'], 'Sac'),
        (['Sac (50 kg)', 'Sac(50kg)'], 'Sac (50 kg)'),
        (['Sac', pd.NA], ''),              # one unit unrecorded
        (['Sac', 'Sac (50 kg)'], ''),      # two capacities
        (['Sac', 'Sachet'], ''),
        (['Autre', 'Autre'], ''),
    ])
    def test_parcel_sums_need_one_recorded_unit(self, units, expected):
        codes = pd.DataFrame({'grappe': 'syn_ea', 'menage': 'syn_hh', 's16aq29c1': [1.0, 3.0], 's16aq24a': [1.0, 3.0]})
        labels = pd.DataFrame({'s16aq29c2': units, 's16aq24b': units})
        got = aud.aggregate_s16a_inputs(codes, labels)
        assert got.index.get_level_values('code').tolist() == [5]  # manure names neither organic code
        assert got['p_unit'].tolist() == [expected]

    @pytest.mark.parametrize(('b_unit', 'other_unit', 'repeat', 'price', 'expected'), [
        ('Sac', 'Sac', False, np.nan, ('reunited', 'exact_s16b_sum_match')),
        ('Sac', 'Sac (50 kg)', False, np.nan, ('kept', 'dose_within_p99_kg')),
        ('Sac', 'Sachet', False, np.nan, ('kept', 'dose_within_p99_kg')),
        ('Sac', pd.NA, False, np.nan, ('kept', 'dose_within_p99_kg')),
        ('Sac', 'Sac', True, np.nan, ('kept', 'dose_within_p99_kg')),   # two s16b lines
        ('Tonne', 'Tonne', False, np.nan, ('indeterminate', 'tonne_match_no_price_or_reference')),
        ('Tonne', 'Tonne', False, 300_000.0, ('confirmed_tonne', 's16b_tonne_exact_match_priced')),
    ])
    def test_parcel_rows_need_comparable_units(self, b_unit, other_unit, repeat, price, expected):
        # 0.1 t on 1 ha beside 3 of `other_unit`; the household reports 3.1 of `b_unit`
        bc, bl, ac, al = _synthetic_s16b_and_s16a()
        kg_b, kg_a = bc['grappe'] == 'syn_ea_kg', ac['grappe'] == 'syn_ea_kg'
        row = dict(grappe='syn_ea_p', menage='syn_hh_p', s16bq01=5, s16bq02=1, s16bq03a=3.1,
                   s16bq08=1, s16bq09a=3.1, s16bq09c=3.1 * price)
        n = 2 if repeat else 1
        bc = pd.concat([bc[kg_b], pd.DataFrame([row] * n)], ignore_index=True)
        bl = pd.concat([bl[kg_b], pd.DataFrame([dict(row, s16bq03b=b_unit, s16bq09b=b_unit)] * n)], ignore_index=True)
        par = [dict(grappe='syn_ea_p', menage='syn_hh_p', s16aq02=1, s16aq03=k, s16aq09a=1.0, s16aq09b=1,
                    s16aq47=1.0, s16aq29c1=q) for k, q in ((1, 0.1), (2, 3.0))]
        ac = pd.concat([ac[kg_a], pd.DataFrame(par)], ignore_index=True)
        al = pd.concat([al[kg_a], pd.DataFrame([dict(p, s16aq29c2=u) for p, u in zip(par, ('Tonne', other_unit))])],
                       ignore_index=True)
        cls, _ = aud.classify_s16a_parcel_tonne_rows(ac, al, bc, bl)
        first = cls[cls['plot_id'] == '1_1'].iloc[0]
        assert (first['verdict'], first['reason']) == expected

    def test_unit_labels_are_matched_whole(self):
        assert aud.normalize_unit_label('3. Tonne') == 'Tonne'
        assert aud.normalize_unit_label('Demi-tonneau') == 'Demi-tonneau'
        codes = pd.DataFrame({'s16bq02': 1, 's16bq01': 3, 's16bq03a': [1.0, 1.0, 2.0, 0.0]})
        labels = pd.DataFrame({'s16bq03b': ['Sac (150 kg)', 'Sac(50kg)', 'Sac', 'Kg']})
        got = aud._raw_s16b_inorganic_nitrogen_kg(codes, labels)
        assert got['raw_nitrogen_kg_total'] == pytest.approx(50.0 * 0.46)
        assert got['raw_n_lines_without_mass'] == 2
        none = aud._raw_s16b_inorganic_nitrogen_kg(codes.iloc[[2]], labels.iloc[[2]])
        assert np.isnan(none['raw_nitrogen_kg_total']) and np.isnan(none['raw_tonne_share_pct'])

    @pytest.mark.parametrize(('q', 'outcome', 'flagged'), [
        ([1.0] * 35 + [20.0, 30.0, 40.0, 60.0, 900.0], 'not_flagged', 0),
        ([1.0] * 4 + [150.0], 'not_flagged', 0),
        ([1.0] * 40, 'not_flagged', 0),
        ([1.0] * 39 + [1500.0], 'flagged', 1),
        ([], 'no_tonne_rows', 0),
    ])
    def test_site_q_outcome_on_tonne_rows(self, q, outcome, flagged):
        df = pd.DataFrame({
            't': '2018-19', 'i': [f'syn_hh_sq_{k:02d}' for k in range(len(q) + 1)], 'input': 'NPK',
            'crop': '(not crop-specific)', 'u': ['Tonne'] * len(q) + ['Kg'], 'Quantity': q + [5.0],
        }).set_index(['t', 'i', 'input', 'crop', 'u'])
        got = aud.summarize_site_q_on_tonne(df, country='Synthetic', wave='2018-19')
        assert (got['outcome'], got['site_q_tonne_flagged'], got['tonne_n_pos']) == (outcome, flagged, len(q))

    def test_counterfactual_nitrogen_kg_non_mutating_and_accurate(self):
        bc, bl, ac, al = _synthetic_s16b_and_s16a()
        cls_pg, _ = aud.classify_s16b_tonne_rows(bc, bl, ac, al, scope='inorganic', price_gate_tonne_anchor=True)
        cls_st, _ = aud.classify_s16b_tonne_rows(bc, bl, ac, al, scope='inorganic', price_gate_tonne_anchor=False)

        # Build synthetic served plot_inputs matching the 9 Tonne rows + 1 Kg row
        served_rows = [
            ('2018-19', 'syn_ea_kg__syn_hh_kg_001', 'Farm-level', 'Urea', '(not crop-specific)', 'Kg', 100.0),
            ('2018-19', 'syn_ea_t__syn_hh_t01', 'Farm-level', 'Urea', '(not crop-specific)', 'Tonne', 25.0),
            ('2018-19', 'syn_ea_t__syn_hh_t02', 'Farm-level', 'NPK', '(not crop-specific)', 'Tonne', 4.0),
            ('2018-19', 'syn_ea_t__syn_hh_t03', 'Farm-level', 'Urea', '(not crop-specific)', 'Tonne', 50.0),
            ('2018-19', 'syn_ea_t__syn_hh_t04', 'Farm-level', 'NPK', '(not crop-specific)', 'Tonne', 2.0),
            ('2018-19', 'syn_ea_t__syn_hh_t05', 'Farm-level', 'Urea', '(not crop-specific)', 'Tonne', 3.0),
            ('2018-19', 'syn_ea_t__syn_hh_t06', 'Farm-level', 'NPK', '(not crop-specific)', 'Tonne', 5.0),
            ('2018-19', 'syn_ea_t__syn_hh_t07', 'Farm-level', 'Urea', '(not crop-specific)', 'Tonne', 0.5),
            ('2018-19', 'syn_ea_t__syn_hh_t08', 'Farm-level', 'NPK', '(not crop-specific)', 'Tonne', 10.0),
            ('2018-19', 'syn_ea_t__syn_hh_t09', 'Farm-level', 'NPK', '(not crop-specific)', 'Tonne', 2.0),
        ]
        served = pd.DataFrame(
            served_rows, columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity']
        ).set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])
        served_before = served.copy(deep=True)

        resolver = lambda g, m: f'{g}__{m}'
        imp = aud.summarize_nitrogen_impact(served, cls_pg, cls_st, id_resolver=resolver, grain='household')
        pd.testing.assert_frame_equal(served, served_before)

        by_m = imp.set_index('mode')['nitrogen_kg_total'].to_dict()
        # Current: 100*0.46 + (25+50+3+0.5)*1000*0.46 + (4+2+5+10+2)*1000*0.17 = 46 + 36110 + 3910 = 40066
        assert by_m['current'] == pytest.approx(40066.0)
        # Reunite_only: t01(25t->25kg Urea), t02(4t->4 Sac NPK, no mass, so not counted), t03(50t->50kg Urea)
        # Remaining: 100*0.46 + 75*0.46 + (3+0.5)*1000*0.46 + (2+5+10+2)*1000*0.17 = 80.5 + 1610 + 3230 = 4920.5
        assert by_m['reunite_only'] == pytest.approx(4920.5)
        # ml6_price_gated: also withholds t05(3t Urea=1380), t06(5t NPK=850), t09(2t NPK=340) -> -2570 -> 2350.5
        assert by_m['ml6_price_gated'] == pytest.approx(2350.5)
        # ml6_strict: shields t05 (+1380) -> 3730.5
        assert by_m['ml6_strict'] == pytest.approx(3730.5)
        # ml6_unprotected_dose: also withholds t04(2t NPK=340) -> 2010.5
        assert by_m['ml6_unprotected_dose'] == pytest.approx(2010.5)

    def test_no_build_closure_or_wave_script_reaches_the_module(self):
        target_mod = 'lsms_library._ehcvm_tonne_plot_inputs_audit'

        # Verify every _BUILD_TRANSFORMS closure has parts and excludes the audit module
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, f'empty closure parts for {name}'
            names = {p.split('=', 1)[0] for p in parts}
            assert not any(n.startswith(target_mod) for n in names), f'{target_mod} leaked into {name}'

        for fn in (local_tools.get_dataframe, s16b_corrections.correct_s16b, ehcvm.served_unit_labels):
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0
            names = {p.split('=', 1)[0] for p in parts}
            assert not any(n.startswith(target_mod) for n in names), f'{target_mod} leaked into {fn}'

        # AST check across all 10 wave scripts + core modules
        pkg_root = Path(ll.__file__).resolve().parent
        check_paths = [
            pkg_root / 'country.py',
            pkg_root / 'transformations.py',
            pkg_root / 'quantity_audit.py',
            pkg_root / 's16b_corrections.py',
            countries_root() / 'Burkina_Faso/2018-19/_/plot_inputs.py',
            countries_root() / 'Burkina_Faso/2021-22/_/plot_inputs.py',
            countries_root() / 'CotedIvoire/2018-19/_/plot_inputs.py',
            countries_root() / 'CotedIvoire/2021-22/_/plot_inputs.py',
            countries_root() / 'Benin/2018-19/_/plot_inputs.py',
            countries_root() / 'Benin/2021-22/_/plot_inputs.py',
            countries_root() / 'Senegal/2018-19/_/plot_inputs.py',
            countries_root() / 'Senegal/2021-22/_/plot_inputs.py',
            countries_root() / 'Togo/2018/_/plot_inputs.py',
            countries_root() / 'Togo/2021-22/_/plot_inputs.py',
        ]
        for p in check_paths:
            tree = ast.parse(p.read_text(encoding='utf-8'))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all('_ehcvm_tonne_plot_inputs_audit' not in a.name for a in node.names), str(p)
                elif isinstance(node, ast.ImportFrom):
                    assert '_ehcvm_tonne_plot_inputs_audit' not in (node.module or ''), str(p)


@pytest.fixture(scope='module')
def held_audit():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return aud.run_full_audit()


@pytest.mark.requires_s3
class TestHeldDataGH1482:

    def test_burkina_faso_item1_remeasurement_site_q_and_ml6(self, held_audit):
        rec = held_audit['reconciliation'].set_index(['country', 'wave'])
        sq = held_audit['site_q'].set_index(['country', 'wave'])
        s16b = held_audit['ml6_s16b_summary'].set_index(['country', 'wave'])
        s16a = held_audit['ml6_s16a_summary'].set_index(['country', 'wave'])
        imp = held_audit['nitrogen_impact'].set_index(['country', 'wave', 'grain', 'mode'])

        # 2018-19 raw pre-#2214 (#1482's counts: 70 total / 21 inorganic / largest 1,250 t)
        bf18 = rec.loc[('Burkina_Faso', '2018-19')]
        assert int(bf18['raw_tonne_all_pos']) == 70
        assert int(bf18['raw_tonne_inorg_pos']) == 21
        assert float(bf18['raw_tonne_share_pct']) == pytest.approx(54.96, abs=0.05)
        assert int(bf18['gh2214_tonne_use_total']) == 10
        assert int(bf18['gh2214_tonne_use_inorg']) == 5

        pre = held_audit['cell_details'][('Burkina_Faso', '2018-19')]['pre_gh2214']
        assert pre['raw_site_q']['site_q_tonne_flagged'] == 0
        assert pre['raw_site_q']['outcome'] == 'not_flagged'
        assert pre['raw_site_q']['tonne_max'] == pytest.approx(1250.0)
        assert pre['raw_site_q']['tonne_p90'] == pytest.approx(26.5, abs=0.05)
        assert pre['inorg_summary']['n_reunited'] == 5
        assert pre['inorg_summary']['n_confirmed_tonne'] == 12
        assert pre['inorg_summary']['n_withheld'] == 2
        assert pre['inorg_summary']['n_kept'] == 2

        # 2018-19 current served Farm-level & Parcel + Site Q outcome
        assert int(bf18['served_hh_tonne_all_pos']) == 60
        assert int(bf18['served_hh_tonne_inorg_pos']) == 16
        assert int(bf18['served_parcel_tonne_pos']) == 22
        assert int(sq.loc[('Burkina_Faso', '2018-19'), 'site_q_tonne_flagged']) == 0
        assert sq.loc[('Burkina_Faso', '2018-19'), 'outcome'] == 'not_flagged'
        assert int(sq.loc[('Burkina_Faso', '2021-22'), 'site_q_tonne_flagged']) == 0
        assert sq.loc[('Burkina_Faso', '2021-22'), 'outcome'] == 'not_flagged'

        # 2018-19 Farm-level ML6 simulation
        s18 = s16b.loc[('Burkina_Faso', '2018-19')]
        assert int(s18['post2214_s16b_all_tonne_pos']) == 60
        assert int(s18['inorg_reunited']) == 2
        assert int(s18['inorg_confirmed_tonne_pg']) == 12
        assert int(s18['inorg_withheld_pg']) == 0
        assert int(s18['inorg_kept_pg']) == 2
        assert int(s18['inorg_indeterminate_pg']) == 0
        assert float(s18['inorg_kg_dose_p99']) == pytest.approx(333.03, abs=0.1)
        assert imp.loc[('Burkina_Faso', '2018-19', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(282059.20, abs=0.05)
        assert imp.loc[('Burkina_Faso', '2018-19', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(267813.46, abs=0.05)
        assert imp.loc[('Burkina_Faso', '2018-19', 'household', 'ml6_unprotected_dose'), 'nitrogen_kg_total'] == pytest.approx(266725.46, abs=0.05)

        # 2018-19 Parcel s16a ML6 simulation (a hypothetical rule, not a correction)
        p18 = s16a.loc[('Burkina_Faso', '2018-19')]
        assert (int(p18['n_tonne_pos']), int(p18['n_reunited']), int(p18['n_withheld']), int(p18['n_kept'])) == (22, 8, 11, 3)
        assert imp.loc[('Burkina_Faso', '2018-19', 'parcel', 'current'), 'nitrogen_kg_total'] == pytest.approx(246470.08, abs=0.05)
        assert imp.loc[('Burkina_Faso', '2018-19', 'parcel', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(96612.83, abs=0.05)

        # 2021-22 Panel (Farm-level + Parcel) & raw Cross_Section
        bf21 = rec.loc[('Burkina_Faso', '2021-22')]
        assert (int(bf21['raw_tonne_all_pos']), int(bf21['raw_tonne_inorg_pos']), int(bf21['gh2214_tonne_use_inorg'])) == (5, 2, 1)
        assert (int(bf21['served_hh_tonne_all_pos']), int(bf21['served_hh_tonne_inorg_pos']), int(bf21['served_parcel_tonne_pos'])) == (4, 1, 1)
        assert imp.loc[('Burkina_Faso', '2021-22', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(216442.97, abs=0.05)
        assert imp.loc[('Burkina_Faso', '2021-22', 'parcel', 'current'), 'nitrogen_kg_total'] == pytest.approx(117132.53, abs=0.05)
        assert imp.loc[('Burkina_Faso', '2021-22', 'parcel', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(48201.53, abs=0.05)

        bf21_cs = rec.loc[('Burkina_Faso', '2021-22_CS')]
        assert bool(bf21_cs['is_served']) is False
        assert (int(bf21_cs['raw_tonne_all_pos']), int(bf21_cs['raw_tonne_inorg_pos']), int(bf21_cs['s16a_raw_tonne_inorg_pos'])) == (7, 4, 7)

    def test_nonisa_item2_gh1445_reconciliation_and_2021_remeasurement(self, held_audit):
        rec = held_audit['reconciliation'].set_index(['country', 'wave'])

        # Exact #1445 pre-#2214 native baseline reconciliation
        assert int(rec.loc[('CotedIvoire', '2018-19'), 'raw_tonne_inorg_pos']) == 176
        assert float(rec.loc[('CotedIvoire', '2018-19'), 'raw_tonne_share_pct']) == pytest.approx(75.05, abs=0.05)
        assert int(rec.loc[('Benin', '2018-19'), 'raw_tonne_inorg_pos']) == 58
        assert float(rec.loc[('Benin', '2018-19'), 'raw_tonne_share_pct']) == pytest.approx(48.26, abs=0.05)
        assert int(rec.loc[('Senegal', '2018-19'), 'raw_tonne_inorg_pos']) == 13
        assert float(rec.loc[('Senegal', '2018-19'), 'raw_tonne_share_pct']) == pytest.approx(5.19, abs=0.05)
        assert int(rec.loc[('Togo', '2018'), 'raw_tonne_inorg_pos']) == 4
        assert float(rec.loc[('Togo', '2018'), 'raw_tonne_share_pct']) == pytest.approx(10.63, abs=0.05)

        # Current served development counts (post-GH #2214 / #2343 / #2426) for 2018-19/2018 & 2021-22
        expected_served = {
            ('CotedIvoire', '2018-19'): (210, 165, 23.19, 120),
            ('CotedIvoire', '2021-22'): (266, 133, 17.89, 87),
            ('Benin', '2018-19'): (112, 52, 9.37, 44),
            ('Benin', '2021-22'): (157, 109, 19.70, 108),
            # 5.18 until GH #2485 stated 50 kg for 632 sacks (nitrogen 82,746 -> 122,740 kg).
            ('Senegal', '2018-19'): (58, 13, 3.49, 10),
            ('Senegal', '2021-22'): (0, 0, 0.00, 8),
            ('Togo', '2018'): (15, 3, 0.09, 14),
            ('Togo', '2021-22'): (21, 0, 0.00, 1),
        }
        for key, (hh_all, hh_inorg, n_share, s16a_raw) in expected_served.items():
            row = rec.loc[key]
            assert int(row['served_hh_tonne_all_pos']) == hh_all, key
            assert int(row['served_hh_tonne_inorg_pos']) == hh_inorg, key
            assert float(row['served_hh_tonne_share_pct']) == pytest.approx(n_share, abs=0.05), key
            assert int(row['s16a_raw_tonne_inorg_pos']) == s16a_raw, key

    def test_nonisa_ml6_triage_cfa_unit_values_and_counterfactual_nitrogen(self, held_audit):
        s16b = held_audit['ml6_s16b_summary'].set_index(['country', 'wave'])
        sq = held_audit['site_q'].set_index(['country', 'wave'])
        imp = held_audit['nitrogen_impact'].set_index(['country', 'wave', 'grain', 'mode'])

        # Site Q flags 0 Tonne rows everywhere except 1 (1,500 t tuber seed) in CotedIvoire 2021-22
        for key, row in sq.iterrows():
            expected_flag = 1 if key == ('CotedIvoire', '2021-22') else 0
            assert int(row['site_q_tonne_flagged']) == expected_flag, key

        # CotedIvoire 2018-19 & 2021-22: median matched-unit price 300k / 320k CFA per Tonne
        civ18 = s16b.loc[('CotedIvoire', '2018-19')]
        assert float(civ18['inorg_up_tonne_median_cfa']) == pytest.approx(300000.0)
        assert (int(civ18['inorg_reunited']), int(civ18['inorg_confirmed_tonne_pg']), int(civ18['inorg_withheld_pg']), int(civ18['inorg_kept_pg']), int(civ18['inorg_indeterminate_pg'])) == (3, 117, 2, 35, 8)
        assert imp.loc[('CotedIvoire', '2018-19', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(350796.02, abs=0.05)
        assert imp.loc[('CotedIvoire', '2018-19', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(333636.87, abs=0.05)
        assert imp.loc[('CotedIvoire', '2018-19', 'household', 'ml6_strict'), 'nitrogen_kg_total'] == pytest.approx(337036.87, abs=0.05)

        civ21 = s16b.loc[('CotedIvoire', '2021-22')]
        assert int(civ21['post2214_s16b_all_tonne_pos']) == 268  # +2 non-inorganic rows dropped on damaged-HH duplicate keys
        assert float(civ21['inorg_up_tonne_median_cfa']) == pytest.approx(320000.0)
        assert (int(civ21['inorg_reunited']), int(civ21['inorg_confirmed_tonne_pg']), int(civ21['inorg_withheld_pg']), int(civ21['inorg_kept_pg']), int(civ21['inorg_indeterminate_pg'])) == (3, 63, 1, 52, 14)
        assert imp.loc[('CotedIvoire', '2021-22', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(479644.96, abs=0.05)
        assert imp.loc[('CotedIvoire', '2021-22', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(466054.96, abs=0.05)

        # Benin 2018-19 & 2021-22
        ben18 = s16b.loc[('Benin', '2018-19')]
        assert float(ben18['inorg_up_tonne_median_cfa']) == pytest.approx(240000.0)
        assert (int(ben18['inorg_reunited']), int(ben18['inorg_confirmed_tonne_pg']), int(ben18['inorg_withheld_pg']), int(ben18['inorg_kept_pg']), int(ben18['inorg_indeterminate_pg'])) == (4, 6, 0, 29, 13)
        assert imp.loc[('Benin', '2018-19', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(355166.98, abs=0.05)
        assert imp.loc[('Benin', '2018-19', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(347447.34, abs=0.05)

        ben21 = s16b.loc[('Benin', '2021-22')]
        assert int(ben21['post2214_s16b_all_tonne_pos']) == 158  # +1 non-inorganic row vs 157 served
        assert float(ben21['inorg_up_tonne_median_cfa']) == pytest.approx(250000.0)
        assert (int(ben21['inorg_reunited']), int(ben21['inorg_confirmed_tonne_pg']), int(ben21['inorg_withheld_pg']), int(ben21['inorg_kept_pg']), int(ben21['inorg_indeterminate_pg'])) == (3, 5, 2, 75, 24)
        assert imp.loc[('Benin', '2021-22', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(353338.68, abs=0.05)
        assert imp.loc[('Benin', '2021-22', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(344013.68, abs=0.05)

        # Senegal 2018-19 & 2021-22
        # 82,746.39 until GH #2485 (second ruling, 2026-12-31) stated 50 kg for
        # the 632 `Sac` lines of mineral fertiliser: + 39,994.10 kg.
        assert imp.loc[('Senegal', '2018-19', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(121590.49, abs=0.05)
        assert imp.loc[('Senegal', '2018-19', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(121590.49, abs=0.05)
        # GH #2485 (2026-12-31) reads 4,625 'Sac Gros' uses as Kg.  Before it only
        # the 47 DAP lines on use-unit code 1 and two #2214 kilogram corrections
        # converted: 1,033.21 kg, still pinned as ``before_2485_units`` in
        # tests/test_gh2485_senegal_2021_sac_gros.py.
        # Then 55,094.84; the 129 mineral likely sacks at a stated 50 kg add 8,370.
        # The guard takes 2,000 back; medium and small sacks add 26,575.50;
        # the guard on two medium sacks (ruling of 2027-01-01) takes 900.
        assert imp.loc[('Senegal', '2021-22', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(87140.34, abs=0.05)

        # Togo 2018 & 2021-22
        tgo18 = s16b.loc[('Togo', '2018')]
        assert (int(tgo18['inorg_reunited']), int(tgo18['inorg_confirmed_tonne_pg']), int(tgo18['inorg_withheld_pg']), int(tgo18['inorg_kept_pg']), int(tgo18['inorg_indeterminate_pg'])) == (0, 0, 2, 1, 0)
        assert imp.loc[('Togo', '2018', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(144252.74, abs=0.05)
        assert imp.loc[('Togo', '2018', 'household', 'ml6_price_gated'), 'nitrogen_kg_total'] == pytest.approx(144163.34, abs=0.05)
        assert imp.loc[('Togo', '2021-22', 'household', 'current'), 'nitrogen_kg_total'] == pytest.approx(143030.65, abs=0.05)

    def test_served_plot_inputs_unmutated_after_audit(self, held_audit):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            bf_pi = ll.Country('Burkina_Faso').plot_inputs()
        u_vals = pd.Series(bf_pi.index.get_level_values('u'), index=bf_pi.index, dtype='string')
        q_vals = pd.to_numeric(bf_pi['Quantity'], errors='coerce')
        assert int((u_vals.eq('Tonne') & (q_vals > 0)).sum()) == 87  # 82 in 2018-19 + 5 in 2021-22

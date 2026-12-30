"""GH #2282: Niger 2018-19 & 2021-22 ``plot_features`` ``s16aq47`` GPS scale audit.

1. Fast offline synthetic unit tests (run with ``-m "not requires_s3"``):
   - Bimodal ``ha`` vs ``10,000x`` ``m^2`` classification and separation of
     ``gps_in_m2``, ``farmer_unit_miscode``, ``farmer_est_dissonant``, and
     ``grey_zone`` rows.
   - Interaction with GH #327's ``> 1,000 ha`` clamp and unflagged/zero rows.
   - Pure-DataFrame ``simulate_niger_area_yield_policies`` comparison showing
     why dividing ``gps_in_m2`` restores realistic yields while a naive
     ratio-only rule corrupts ``farmer_unit_miscode`` / ``farmer_est_dissonant``
     rows.
   - Zero build-closure coupling and ``0/33`` Niger table cache-hash movement.

2. Held-data tests (``@pytest.mark.requires_s3``):
   - Pin exact ``2018-19`` and ``2021-22`` counts, ``log10(s16aq47 / farmer_ha)``
     distribution, empty ``[2.5, 3.0)`` gap, Agadez / vague / farmer-unit
     clustering, ``yield_kg`` policy comparison, and native served invariance.
"""
from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library._build_registry import (
    _BUILD_TRANSFORMS,
    build_transforms_fingerprint,
    framework_imports_fingerprint,
)
from lsms_library._niger_s16a_gps_audit import (
    audit_niger_s16a_gps_waves,
    audit_s16a_gps_scale_frame,
    simulate_niger_area_yield_policies,
)
from lsms_library.paths import countries_root


def _synthetic_s16a_frame() -> pd.DataFrame:
    """Synthetic EHCVM ``s16a`` covering every scale-audit mechanism."""
    return pd.DataFrame(
        [
            # 0: normal hectares (ratio ~ 1.0)
            dict(vague=1, grappe=10, menage=1, s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=1.20, s16aq09a=1.0, s16aq09b=1, region="dosso"),
            # 1: normal hectares with farmer estimate in m^2 (ratio = 1.0)
            dict(vague=1, grappe=10, menage=2, s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=0.25, s16aq09a=2500.0, s16aq09b=2, region="agadez"),
            # 2: gps_in_m2 surviving #327 (<= 1,000 ha), exact 10,000x copy
            dict(vague=1, grappe=15, menage=4, s16aq02=1, s16aq03=5,
                 s16aq45=1, s16aq47=264.11, s16aq09a=264.11, s16aq09b=2, region="agadez"),
            # 3: gps_in_m2 clamped by #327 (> 1,000 ha)
            dict(vague=2, grappe=304, menage=9, s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=12307.0, s16aq09a=1.5, s16aq09b=1, region="tillaberi"),
            # 4: gps_in_m2 smaller garden (16.4026 vs 40 m^2 -> ratio 4,100.65)
            dict(vague=1, grappe=51, menage=12, s16aq02=1, s16aq03=3,
                 s16aq45=1, s16aq47=16.4026, s16aq09a=40.0, s16aq09b=2, region="agadez"),
            # 5: farmer_unit_miscode (s16aq47=0.3056 ha, farmer entered 0.50 with code 2 m^2)
            dict(vague=2, grappe=412, menage=8, s16aq02=3, s16aq03=1,
                 s16aq45=1, s16aq47=0.3056, s16aq09a=0.50, s16aq09b=2, region="zinder"),
            # 6: farmer_est_dissonant (2021-22 shape: 5.3783 ha vs 50 m^2 -> ratio 1,075.66)
            dict(vague=1, grappe=151, menage=13, s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=5.3783, s16aq09a=50.0, s16aq09b=2, region="dosso"),
            # 7: grey_zone [100, 1000) (5.03 ha vs 500 m^2 -> ratio 100.66)
            dict(vague=2, grappe=370, menage=9, s16aq02=2, s16aq03=1,
                 s16aq45=1, s16aq47=5.0332, s16aq09a=500.0, s16aq09b=2, region="zinder"),
            # 8: flagged zero GPS reading
            dict(vague=1, grappe=10, menage=3, s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=0.0, s16aq09a=1.0, s16aq09b=1, region="dosso"),
            # 9: flagged positive GPS with missing farmer estimate
            dict(vague=2, grappe=10, menage=4, s16aq02=1, s16aq03=1,
                 s16aq45=1, s16aq47=1.70, s16aq09a=np.nan, s16aq09b=np.nan, region="tahoua"),
            # 10: unflagged parcel carrying stray non-null GPS reading
            dict(vague=2, grappe=10, menage=5, s16aq02=1, s16aq03=1,
                 s16aq45=2, s16aq47=2.50, s16aq09a=2.0, s16aq09b=1, region="dosso"),
        ]
    )


def _synthetic_plot_and_crop_frames(audit_rows: pd.DataFrame):
    """Build synthetic ``plot_features`` and ``crop_production`` matching *_synthetic_s16a_frame*."""
    idx = pd.MultiIndex.from_arrays(
        [audit_rows["t"], audit_rows["i"], audit_rows["plot_id"]],
        names=["t", "i", "plot_id"],
    )
    gps = audit_rows["gps_raw"].to_numpy()
    flag = audit_rows["flagged_measured"].to_numpy()
    est = audit_rows["farmer_ha"].to_numpy()

    use_gps = flag & (~np.isnan(gps))
    raw_area = np.where(use_gps, gps, est)
    area = np.where((raw_area > 0.0) & (raw_area <= 1000.0), raw_area, np.nan)
    meas_raw = np.where(flag, gps, np.nan)
    meas = np.where((meas_raw > 0.0) & (meas_raw <= 1000.0), meas_raw, np.nan)

    pf = pd.DataFrame({"Area": area, "MeasuredArea": meas}, index=idx)
    pf.attrs["country"] = "Niger"

    # Attach realistic kg harvests to rows 0, 2, 3, 5, 6
    crop_specs = [
        (0, "Mil", 300.0),       # 1.20 ha -> 250 kg/ha
        (2, "Maïs", 26.5),       # 0.026411 ha -> 1,003.4 kg/ha (raw: 0.10 kg/ha)
        (3, "Mil", 150.0),       # 1.2307 ha -> 121.9 kg/ha (raw: clamped NA!)
        (5, "Arachide", 24.6),   # 0.3056 ha -> 80.5 kg/ha (naive /1e4: 804,974 kg/ha!)
        (6, "Mil", 1512.0),      # 5.3783 ha -> 281.1 kg/ha (naive /1e4: 2,811,297 kg/ha!)
    ]
    cp_rows = []
    for row_i, crop, qty_kg in crop_specs:
        r = audit_rows.iloc[row_i]
        cp_rows.append(
            dict(
                t=r["t"], i=r["i"], plot_id=r["plot_id"],
                crop=crop, u="Kg", condition="grains", production_obs="obs0",
                Quantity=qty_kg, Quantity_kg=qty_kg,
            )
        )
    cp = pd.DataFrame(cp_rows).set_index(
        ["t", "i", "plot_id", "crop", "u", "condition", "production_obs"]
    )
    cp.attrs["country"] = "Niger"
    return pf, cp


# ---------------------------------------------------------------------------
# 1. Offline synthetic unit tests (-m "not requires_s3")
# ---------------------------------------------------------------------------

def test_synthetic_bimodal_scale_classification_and_clamp_interaction():
    src = _synthetic_s16a_frame()
    before = src.copy(deep=True)
    res = audit_s16a_gps_scale_frame(src, wave="2018-19", region_col="region")
    pd.testing.assert_frame_equal(src, before)  # pure: zero mutation

    s = res["summary"]
    assert s["n_rows"] == 11
    assert s["n_flagged_measured"] == 10
    assert s["n_unflagged_with_gps"] == 1
    assert s["n_flagged_with_reading"] == 10
    assert s["n_flagged_zero_or_neg"] == 1
    assert s["n_flagged_positive"] == 9
    assert s["n_flagged_gt_100ha"] == 2
    assert s["n_flagged_clamped_gt_1000ha"] == 1
    assert s["n_flagged_served_measured_area"] == 8
    assert s["n_positive_with_farmer_ha"] == 8
    assert s["n_positive_without_farmer_ha"] == 1

    # High-ratio band [10^3, 10^5] has 5 rows, cleanly separated by mechanism
    assert s["n_in_m2_ratio_band"] == 5
    assert s["n_gt_1000x_all"] == 5
    assert s["n_gt_1000x_survives_clamp"] == 4
    assert s["n_gt_1000x_clamped"] == 1
    assert s["n_gps_in_m2"] == 3
    assert s["n_gps_in_m2_survives_clamp"] == 2
    assert s["n_gps_in_m2_clamped"] == 1
    assert s["n_gps_in_m2_gt_100ha"] == 2
    assert s["n_exact_10000x_copy"] == 1
    assert s["n_farmer_unit_miscode"] == 1
    assert s["n_farmer_est_dissonant"] == 1
    assert s["n_grey_zone"] == 1
    assert s["log10_ratio_bins"]["[2.5,3)"] == 0

    classes = list(res["rows"]["scale_class"])
    assert classes == [
        "hectares_consistent",
        "hectares_consistent",
        "gps_in_m2",
        "gps_in_m2",
        "gps_in_m2",
        "farmer_unit_miscode",
        "farmer_est_dissonant",
        "grey_zone",
        "zero_or_neg_gps",
        "no_positive_farmer_est",
        "unflagged",
    ]
    assert int(res["by_region"].loc["agadez", "n_gps_in_m2"]) == 2
    assert int(res["by_vague"].loc[1, "n_gps_in_m2"]) == 2


def test_synthetic_policy_simulation_separates_verified_m2_from_naive_ratio():
    src = _synthetic_s16a_frame()
    audit = audit_s16a_gps_scale_frame(src, wave="2018-19", region_col="region")
    pf, cp = _synthetic_plot_and_crop_frames(audit["rows"])
    pf_orig = pf.copy(deep=True)

    sim = simulate_niger_area_yield_policies(pf, cp, audit["rows"])
    pd.testing.assert_frame_equal(pf, pf_orig)  # pure: zero mutation
    pol = sim["policies"]

    # Native leaves 264.11 ha served (yield_min ~ 0.10) and drops clamped row 3 (4 yields)
    assert pol.loc["native", "yield_rows"] == 4
    assert pol.loc["native", "yield_min"] == pytest.approx(26.5 / 264.11, rel=1e-4)
    assert pol.loc["native", "measured_max"] == pytest.approx(264.11)

    # Recommended Option (a): divide_verified_m2 fixes all 3 gps_in_m2 rows,
    # recovers clamped row 3 (5 yields), and preserves rows 5 & 6 untouched!
    assert pol.loc["divide_verified_m2", "changed_area_rows"] == 3
    assert pol.loc["divide_verified_m2", "changed_measured_rows"] == 3
    assert pol.loc["divide_verified_m2", "yield_rows"] == 5
    assert pol.loc["divide_verified_m2", "yield_min"] == pytest.approx(24.6 / 0.3056, rel=1e-4)
    assert pol.loc["divide_verified_m2", "yield_max"] == pytest.approx(26.5 / 0.026411, rel=1e-4)
    assert pol.loc["divide_verified_m2", "measured_max"] == pytest.approx(5.3783)

    # Naive ratio-only wrongly divides rows 5 & 6, exploding yield_max to 2.81M kg/ha!
    assert pol.loc["divide_ratio_only", "changed_area_rows"] == 5
    assert pol.loc["divide_ratio_only", "yield_max"] > 2_800_000.0

    # Option (b1) falls back to farmer estimate on Area (5 yields) & nulls 2 served MeasuredArea
    assert pol.loc["withhold_m2_fallback_est", "changed_area_rows"] == 3
    assert pol.loc["withhold_m2_fallback_est", "changed_measured_rows"] == 2
    assert pol.loc["withhold_m2_fallback_est", "yield_rows"] == 5

    # Option (b2) nulls both Area & MeasuredArea on the 2 served gps_in_m2 rows (3 yields)
    assert pol.loc["withhold_m2_to_na", "changed_area_rows"] == 2
    assert pol.loc["withhold_m2_to_na", "changed_measured_rows"] == 2
    assert pol.loc["withhold_m2_to_na", "yield_rows"] == 3

    # Parcel detail covers the 4 high-ratio/grey rows with Harvest_kg
    assert len(sim["parcel_yields"]) == 4


def test_zero_niger_build_closure_coupling_and_cache_hash_invariance():
    niger_dir = countries_root() / "Niger"
    # Audit module must live at package top level, never under countries/Niger/_/
    assert not (niger_dir / "_" / "_niger_s16a_gps_audit.py").exists()
    assert not any(niger_dir.rglob("*s16a_gps_audit*"))

    # Nothing in _niger_s16a_gps_audit registers a @build_transform
    registered_mods = {
        getattr(fn, "__module__", "") for fn, _ in _BUILD_TRANSFORMS.values()
    }
    assert "lsms_library._niger_s16a_gps_audit" not in registered_mods
    assert isinstance(build_transforms_fingerprint(), str)

    # No Niger build script or country helper imports _niger_s16a_gps_audit
    for py_file in sorted(niger_dir.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                assert "_niger_s16a_gps_audit" not in (node.module or ""), py_file
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    assert "_niger_s16a_gps_audit" not in alias.name, py_file

    # Fingerprint calls on Niger's plot_features scripts remain well-formed and pure
    scripts = (
        str(niger_dir / "_" / "plot_features.py"),
        str(niger_dir / "2018-19" / "_" / "plot_features.py"),
        str(niger_dir / "2021-22" / "_" / "plot_features.py"),
    )
    fp = framework_imports_fingerprint(scripts)
    assert isinstance(fp, str) and len(fp) == 64

    # All Niger tables produce valid 64-hex cache hashes with zero errors
    niger = Country("Niger", preload_panel_ids=False)
    for tbl in niger.data_scheme:
        h = niger._table_cache_hash(tbl, niger.waves)
        assert isinstance(h, str) and len(h) == 64, (tbl, h)


# ---------------------------------------------------------------------------
# 2. Held-data tests (@pytest.mark.requires_s3)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_held_niger_s16a_gps_scale_counts_and_bimodal_separation():
    res = audit_niger_s16a_gps_waves(("2018-19", "2021-22"))

    s18 = res["2018-19"]["summary"]
    assert s18["n_rows"] == 6685
    assert s18["n_flagged_measured"] == 6026
    assert s18["n_flagged_with_reading"] == 6017
    assert s18["n_flagged_null_reading"] == 9
    assert s18["n_flagged_zero_or_neg"] == 5
    assert s18["n_flagged_positive"] == 6012
    assert s18["n_flagged_served_measured_area"] == 6004
    assert s18["n_unflagged_with_gps"] == 0
    assert s18["n_flagged_gt_100ha"] == 22
    assert s18["n_flagged_clamped_gt_1000ha"] == 8
    assert s18["n_positive_with_farmer_ha"] == 6002
    assert s18["n_positive_without_farmer_ha"] == 10
    assert s18["n_gt_1000x_all"] == 34
    assert s18["n_gt_1000x_survives_clamp"] == 26
    assert s18["n_gt_1000x_clamped"] == 8
    assert s18["n_in_m2_ratio_band"] == 34
    assert s18["n_gt_1e5_ratio"] == 0
    assert s18["n_grey_zone"] == 5
    assert s18["log10_ratio_bins"]["[2.5,3)"] == 0
    assert s18["log10_ratio_bins"]["[3.5,4.5)"] == 32
    # Clean mechanism split of the 34 high-ratio rows
    assert s18["n_gps_in_m2"] == 23
    assert s18["n_gps_in_m2_clamped"] == 8
    assert s18["n_gps_in_m2_survives_clamp"] == 15
    assert s18["n_gps_in_m2_gt_100ha"] == 22
    assert s18["n_exact_10000x_copy"] == 9
    assert s18["n_farmer_unit_miscode"] == 11
    assert s18["n_farmer_est_dissonant"] == 0
    assert s18["gps_in_m2_median_ratio"] == pytest.approx(10_000.0, rel=1e-6)
    assert s18["gps_in_m2_min_gps"] == pytest.approx(16.4026, rel=1e-6)
    assert s18["gps_in_m2_max_gps"] == pytest.approx(15_979.9, rel=1e-6)
    assert s18["main_mode_median_ratio"] == pytest.approx(0.950825, rel=1e-4)
    # Geographic & fieldwork clustering
    assert int(res["2018-19"]["by_region"].loc["agadez", "n_gps_in_m2"]) == 19
    assert int(res["2018-19"]["by_vague"].loc[1, "n_gps_in_m2"]) == 21
    assert int(res["2018-19"]["by_vague"].loc[2, "n_gps_in_m2"]) == 2
    assert int(res["2018-19"]["by_farmer_unit"].loc[2, "n_gps_in_m2"]) == 21
    assert int(res["2018-19"]["by_farmer_unit"].loc[1, "n_gps_in_m2"]) == 2

    s21 = res["2021-22"]["summary"]
    assert s21["n_rows"] == 5729
    assert s21["n_flagged_measured"] == 4594
    assert s21["n_flagged_with_reading"] == 4590
    assert s21["n_flagged_null_reading"] == 4
    assert s21["n_flagged_zero_or_neg"] == 0
    assert s21["n_flagged_served_measured_area"] == 4590
    assert s21["n_unflagged_with_gps"] == 0
    assert s21["n_flagged_gt_100ha"] == 0
    assert s21["n_flagged_clamped_gt_1000ha"] == 0
    assert s21["n_gt_1000x_all"] == 1
    assert s21["n_gt_1000x_survives_clamp"] == 1
    assert s21["n_in_m2_ratio_band"] == 1
    assert s21["n_grey_zone"] == 5
    assert s21["n_gps_in_m2"] == 0
    assert s21["n_farmer_unit_miscode"] == 0
    assert s21["n_farmer_est_dissonant"] == 1
    assert s21["main_mode_median_ratio"] == pytest.approx(0.926333, rel=1e-4)


@pytest.mark.requires_s3
def test_held_niger_policy_simulation_and_served_invariance():
    res = audit_niger_s16a_gps_waves(("2018-19", "2021-22"))
    niger = Country("Niger", preload_panel_ids=False)

    # 2018-19
    pf18 = niger["2018-19"].plot_features()
    cp18 = niger["2018-19"].crop_production()
    # Served native values unchanged prior to maintainer ruling
    assert int(pf18["MeasuredArea"].notna().sum()) == 6004
    assert float(pf18["MeasuredArea"].max()) == pytest.approx(776.29, rel=1e-6)
    assert float(pf18["Area"].sum()) == pytest.approx(20455.56, abs=0.05)

    sim18 = simulate_niger_area_yield_policies(pf18, cp18, res["2018-19"]["rows"])
    pol18 = sim18["policies"]
    assert pol18.loc["native", "yield_rows"] == 2059
    assert pol18.loc["native", "yield_min"] == pytest.approx(0.028662, rel=1e-3)
    assert pol18.loc["divide_verified_m2", "changed_area_rows"] == 23
    assert pol18.loc["divide_verified_m2", "changed_measured_rows"] == 23
    assert pol18.loc["divide_verified_m2", "area_sum"] == pytest.approx(13588.27, abs=0.05)
    assert pol18.loc["divide_verified_m2", "measured_max"] == pytest.approx(60.0, rel=1e-6)
    assert pol18.loc["divide_verified_m2", "yield_rows"] == 2061
    assert pol18.loc["divide_verified_m2", "yield_min"] == pytest.approx(0.1131, rel=1e-2)
    assert pol18.loc["withhold_m2_fallback_est", "changed_area_rows"] == 23
    assert pol18.loc["withhold_m2_fallback_est", "changed_measured_rows"] == 15
    assert pol18.loc["withhold_m2_to_na", "yield_rows"] == 2057

    # 2021-22: 0 verified m^2 rows -> Option (a) moves 0 rows; naive ratio-only explodes yield_max
    pf21 = niger["2021-22"].plot_features()
    cp21 = niger["2021-22"].crop_production()
    assert int(pf21["MeasuredArea"].notna().sum()) == 4590
    assert float(pf21["MeasuredArea"].max()) == pytest.approx(37.7265, rel=1e-5)

    sim21 = simulate_niger_area_yield_policies(pf21, cp21, res["2021-22"]["rows"])
    pol21 = sim21["policies"]
    assert pol21.loc["divide_verified_m2", "changed_area_rows"] == 0
    assert pol21.loc["divide_verified_m2", "changed_measured_rows"] == 0
    assert pol21.loc["divide_ratio_only", "changed_area_rows"] == 1
    assert pol21.loc["divide_ratio_only", "yield_max"] > 2_800_000.0

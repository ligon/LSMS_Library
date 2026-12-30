"""Regression & diagnostic suite for GH #2272 (Tanzania anthropometry MUAC scale
and 2019-20 / 2020-21 tail cells).

Includes:
  * Fast offline synthetic unit tests (run under ``-m "not requires_s3"``)
    verifying whole-wave 10x mm scaling with a single sub-30 cm exception
    (``20.0``), height-copied-into-MUAC (``94.9 == Height``), ``99.0`` sentinel,
    triple-column omitted decimal (``149.0 / 751.0 / 163.0``), single-column
    omitted decimal (``138.0``), and Site Q ``p90`` ratio arithmetic proving
    ``QUANTITY_OUTLIER_K = 100`` does not fire on 10x anthropometry scale slips.
  * ``@pytest.mark.requires_s3`` integration tests pinning the exact held
    ``Country('Tanzania').anthropometry()`` per-wave counts, longitudinal
    R2 -> R3 ``UPI`` growth consistency under ``/ 10``, the exact 11
    ``2019-20``/``2020-21`` tail classifications, and Site Q ``p90`` ratios.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library._tanzania_muac_audit import (
    audit_longitudinal_muac_growth,
    audit_tanzania_anthropometry_frame,
    audit_tanzania_anthropometry_waves,
    classify_muac_tail_rows,
    site_q_column_ratios,
)
from lsms_library.quantity_audit import QUANTITY_OUTLIER_K


# ---------------------------------------------------------------------------
# Fast offline synthetic unit tests (no S3 / no L1 blobs required)
# ---------------------------------------------------------------------------


def _synthetic_anthropometry_frame() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Build a synthetic multi-wave frame exercising every GH #2272 mechanism."""
    rng_muac_r2 = np.linspace(125.0, 175.0, 40)  # 40 integer mm readings
    rng_muac_cm = np.round(np.linspace(12.5, 17.5, 40), 1)

    rows: list[dict] = []
    roster_rows: list[dict] = []

    # Wave 2010-11: whole-wave mm (40 values in 125..175) + 1 exception at 20.0
    for idx, val in enumerate(rng_muac_r2, start=1):
        pid = str(1000 + idx)
        rows.append(
            {
                "t": "2010-11",
                "i": f"hh-r2-{idx}",
                "pid": pid,
                "Weight": 11.0 + (idx % 6),
                "Height": 82.0 + (idx % 12),
                "MUAC": float(round(val)),
            }
        )
        roster_rows.append(
            {"t": "2010-11", "i": f"hh-r2-{idx}", "pid": pid, "Sex": "F", "Age": 2.0}
        )
    # Single sub-30 exception (20.0 -> 2.0 cm if blindly divided by 10!)
    rows.append(
        {
            "t": "2010-11",
            "i": "hh-r2-exc",
            "pid": "13713",
            "Weight": 12.0,
            "Height": 90.0,
            "MUAC": 20.0,
        }
    )
    roster_rows.append(
        {"t": "2010-11", "i": "hh-r2-exc", "pid": "13713", "Sex": "F", "Age": 2.0}
    )

    # Wave 2012-13: matching cm readings for same pids (+0.8 cm child growth)
    for idx, val in enumerate(rng_muac_r2, start=1):
        pid = str(1000 + idx)
        rows.append(
            {
                "t": "2012-13",
                "i": f"hh-r3-{idx}",
                "pid": pid,
                "Weight": 14.5 + (idx % 6),
                "Height": 95.0 + (idx % 12),
                "MUAC": round(float(round(val)) / 10.0 + 0.8, 1),
            }
        )
        roster_rows.append(
            {"t": "2012-13", "i": f"hh-r3-{idx}", "pid": pid, "Sex": "F", "Age": 4.0}
        )
    rows.append(
        {
            "t": "2012-13",
            "i": "hh-r3-exc",
            "pid": "13713",
            "Weight": 12.7,
            "Height": 93.3,
            "MUAC": 15.2,
        }
    )
    roster_rows.append(
        {"t": "2012-13", "i": "hh-r3-exc", "pid": "13713", "Sex": "F", "Age": 4.0}
    )

    # Wave 2019-20: 40 normal cm readings + height_copy (94.9 == Height) + ambiguous (31.6)
    for idx, val in enumerate(rng_muac_cm, start=1):
        rows.append(
            {
                "t": "2019-20",
                "i": f"hh-19-{idx}",
                "pid": str(idx),
                "Weight": 12.5,
                "Height": 88.0,
                "MUAC": float(val),
            }
        )
        roster_rows.append(
            {"t": "2019-20", "i": f"hh-19-{idx}", "pid": str(idx), "Sex": "M", "Age": 3.0}
        )
    rows.append(
        {
            "t": "2019-20",
            "i": "0618-001-001",
            "pid": "23",
            "Weight": 14.9,
            "Height": 94.9,
            "MUAC": 94.9,
        }
    )
    roster_rows.append(
        {"t": "2019-20", "i": "0618-001-001", "pid": "23", "Sex": "M", "Age": 3.0}
    )
    rows.append(
        {
            "t": "2019-20",
            "i": "0643-001-004",
            "pid": "4",
            "Weight": 11.7,
            "Height": 84.2,
            "MUAC": 31.6,
        }
    )
    roster_rows.append(
        {"t": "2019-20", "i": "0643-001-004", "pid": "4", "Sex": "F", "Age": 2.0}
    )

    # Wave 2020-21: 40 normal cm readings + sentinel 99.0 + triple omitted decimal
    # (149/751/163) + single-column omitted decimal (138.0) + impossible low (0.5)
    for idx, val in enumerate(rng_muac_cm, start=1):
        rows.append(
            {
                "t": "2020-21",
                "i": f"hh-20-{idx}",
                "pid": str(idx),
                "Weight": 13.0,
                "Height": 90.0,
                "MUAC": float(val),
            }
        )
        roster_rows.append(
            {"t": "2020-21", "i": f"hh-20-{idx}", "pid": str(idx), "Sex": "F", "Age": 3.0}
        )
    special_20 = [
        ("3229-001", "3", "M", 5.0, 17.9, 106.7, 99.0),
        ("3168-001-03", "4", "M", 4.0, 149.0, 751.0, 163.0),
        ("4251-001-04", "3", "F", 2.0, 9.6, 80.4, 138.0),
        ("5982-001", "3", "F", 2.0, 0.5, 0.5, 0.5),
    ]
    for hh, pid, sex, age, w, h, m in special_20:
        rows.append({"t": "2020-21", "i": hh, "pid": pid, "Weight": w, "Height": h, "MUAC": m})
        roster_rows.append({"t": "2020-21", "i": hh, "pid": pid, "Sex": sex, "Age": age})

    anthro = pd.DataFrame(rows).set_index(["t", "i", "pid"])
    roster = pd.DataFrame(roster_rows).set_index(["t", "i", "pid"])
    return anthro, roster


def test_synthetic_mm_wave_and_single_cm_exception():
    anthro, roster = _synthetic_anthropometry_frame()
    before = anthro.copy(deep=True)

    report = audit_tanzania_anthropometry_frame(anthro, roster=roster)
    # Audit helper must never mutate its input frame.
    pd.testing.assert_frame_equal(anthro, before)

    ws = report["wave_summary"].set_index("t")
    assert ws.loc["2010-11", "wave_scale"] == "millimetres"
    assert int(ws.loc["2010-11", "muac_gt30"]) == 40
    assert int(ws.loc["2010-11", "muac_le30"]) == 1
    assert ws.loc["2012-13", "wave_scale"] == "centimetres"

    anoms = report["muac_anomalies"]
    r2_exc = anoms.loc[anoms["t"] == "2010-11"]
    assert len(r2_exc) == 1
    assert r2_exc.iloc[0]["pid"] == "13713"
    assert r2_exc.iloc[0]["classification"] == "mm_wave_low_exception"
    assert np.isclose(r2_exc.iloc[0]["divided_by_10"], 2.0)

    growth = audit_longitudinal_muac_growth(
        anthro,
        from_wave="2010-11",
        to_wave="2012-13",
        from_scale_divisor=10.0,
    )
    assert growth["n_matched_total"] == 41
    assert growth["n_matched_main"] == 40
    assert growth["n_matched_exceptions"] == 1
    assert np.isclose(growth["median_delta_rescaled_cm"], 0.8, atol=1e-6)
    assert growth["pct_positive_rescaled"] == 1.0
    assert growth["pct_positive_raw"] == 0.0
    assert growth["exceptions"].iloc[0]["pid"] == "13713"


def test_synthetic_tail_classifications():
    anthro, roster = _synthetic_anthropometry_frame()
    report = audit_tanzania_anthropometry_frame(anthro, roster=roster)
    anoms = report["muac_anomalies"].set_index(["t", "i", "pid"])

    assert anoms.loc[("2019-20", "0618-001-001", "23"), "classification"] == "height_copy"
    assert (
        anoms.loc[("2019-20", "0643-001-004", "4"), "classification"]
        == "impossible_high_ambiguous"
    )
    assert anoms.loc[("2020-21", "3229-001", "3"), "classification"] == "sentinel_code"
    assert (
        anoms.loc[("2020-21", "3168-001-03", "4"), "classification"]
        == "multi_column_omitted_decimal"
    )
    assert (
        anoms.loc[("2020-21", "4251-001-04", "3"), "classification"]
        == "single_column_omitted_decimal"
    )
    assert anoms.loc[("2020-21", "5982-001", "3"), "classification"] == "impossible_low"

    # Companion Weight/Height anomaly frame catches triple-omitted-decimal and 0.5 placeholder.
    wh = report["weight_height_anomalies"].set_index(["t", "i", "pid"])
    assert bool(wh.loc[("2020-21", "3168-001-03", "4"), "height_high"]) is True
    assert bool(wh.loc[("2020-21", "5982-001", "3"), "weight_low"]) is True


def test_synthetic_site_q_k100_does_not_catch_10x_anthropometry_slips():
    anthro, _ = _synthetic_anthropometry_frame()
    ratios = site_q_column_ratios(anthro)
    muac_r = ratios.loc[ratios["column"] == "MUAC"].set_index("t")

    # Whole-wave mm shift inflates p90 itself -> max/p90 ~ 1.0x, 0 fired.
    assert muac_r.loc["2010-11", "max_over_ref"] < 1.5
    assert int(muac_r.loc["2010-11", "n_high_fired"]) == 0

    # Even 94.9 cm copy (2019-20) and 163.0 cm 10x slip (2020-21) sit far below K=100.
    assert muac_r.loc["2019-20", "max_over_ref"] < 10.0
    assert muac_r.loc["2020-21", "max_over_ref"] < 15.0
    assert QUANTITY_OUTLIER_K == 100.0
    assert int(ratios["n_high_fired"].sum()) == 0


def test_synthetic_child_age_triggers_multi_column_omitted_decimal():
    """A 1-year-old with Weight=85, Height=181, MUAC=137 is multi-column, not single."""
    df = pd.DataFrame(
        [
            {"t": "2020-21", "i": f"hh-{k}", "pid": "1", "Weight": 12.0, "Height": 85.0, "MUAC": 15.0, "Age": 2.0}
            for k in range(35)
        ]
        + [
            {"t": "2020-21", "i": "7045-001-02", "pid": "7", "Weight": 85.0, "Height": 181.0, "MUAC": 137.0, "Age": 1.0},
        ]
    )
    anoms = classify_muac_tail_rows(df)
    assert len(anoms) == 1
    assert anoms.iloc[0]["classification"] == "multi_column_omitted_decimal"


# ---------------------------------------------------------------------------
# Held-wave integration tests (Tanzania L1 / S3 data)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
def test_held_tanzania_anthropometry_wave_counts_and_mm_scale():
    report = audit_tanzania_anthropometry_waves()
    ws = report["wave_summary"].set_index("t")

    expected_muac_n = {
        "2008-09": 0,
        "2010-11": 2776,
        "2012-13": 3399,
        "2014-15": 3093,
        "2019-20": 1005,
        "2020-21": 3262,
    }
    for wave, n_expected in expected_muac_n.items():
        assert int(ws.loc[wave, "muac_n"]) == n_expected, wave

    assert ws.loc["2008-09", "wave_scale"] == "absent"
    assert ws.loc["2010-11", "wave_scale"] == "millimetres"
    assert int(ws.loc["2010-11", "muac_gt30"]) == 2775
    assert int(ws.loc["2010-11", "muac_le30"]) == 1
    assert np.isclose(ws.loc["2010-11", "muac_min"], 20.0)
    assert np.isclose(ws.loc["2010-11", "muac_p50"], 148.0)
    assert np.isclose(ws.loc["2010-11", "muac_max"], 195.0)
    assert np.isclose(ws.loc["2010-11", "muac_integer_share"], 1.0)

    for wave in ("2012-13", "2014-15", "2019-20", "2020-21"):
        assert ws.loc[wave, "wave_scale"] == "centimetres", wave
    assert int(ws.loc["2012-13", "muac_gt30"]) == 0
    assert int(ws.loc["2014-15", "muac_gt30"]) == 0
    assert int(ws.loc["2019-20", "muac_gt30"]) == 4
    assert int(ws.loc["2020-21", "muac_gt30"]) == 7


@pytest.mark.requires_s3
def test_held_tanzania_longitudinal_r2_r3_muac_growth():
    report = audit_tanzania_anthropometry_waves()
    r2_r3 = report["longitudinal_r2_r3"]
    r3_r4 = report["longitudinal_r3_r4_control"]

    assert r2_r3["n_matched_total"] == 1443
    assert r2_r3["n_matched_main"] == 1442
    assert r2_r3["n_matched_exceptions"] == 1
    # Raw ratio ~9.44x (child arm growth reduces 10.0x slightly over 2 years)
    assert 9.0 < r2_r3["median_raw_ratio"] < 9.8
    # Under /10, child arms grow by ~+0.80 cm over 2 years (~75% positive)
    assert 0.5 < r2_r3["median_delta_rescaled_cm"] < 1.2
    assert r2_r3["pct_positive_rescaled"] > 0.70
    assert r2_r3["pct_positive_raw"] == 0.0
    assert r2_r3["corr_rescaled"] > 0.35

    # Single sub-30 exception in R2 is UPI 13713 (20.0 in R2, 15.2 cm in R3)
    exc = r2_r3["exceptions"]
    assert len(exc) == 1
    assert exc.iloc[0]["pid"] == "13713"
    assert np.isclose(exc.iloc[0]["muac_from"], 20.0)
    assert np.isclose(exc.iloc[0]["muac_to"], 15.2, atol=1e-4)

    # Control R3 -> R4 (both cm): ratio near 1.0 and positive median growth
    assert r3_r4["n_matched_total"] == 235
    assert 0.90 < r3_r4["median_raw_ratio"] < 1.05
    assert r3_r4["median_delta_rescaled_cm"] > 0.0


@pytest.mark.requires_s3
def test_held_tanzania_11_tail_classifications_and_site_q_ratios():
    report = audit_tanzania_anthropometry_waves()
    anoms = report["muac_anomalies"]

    # Pin the exact 11 MUAC > 30 classifications in 2019-20 (4) and 2020-21 (7).
    modern_hi = anoms.loc[
        anoms["t"].isin(["2019-20", "2020-21"]) & (anoms["MUAC"] > 30.0)
    ].set_index(["t", "i", "pid"])
    assert len(modern_hi) == 11

    expected_classes = {
        ("2019-20", "0663-003", "4"): "impossible_high_ambiguous",
        ("2019-20", "0643-001-004", "4"): "impossible_high_ambiguous",
        ("2019-20", "0440-002", "3"): "impossible_high_ambiguous",
        ("2019-20", "17020010010384", "23"): "height_copy",
        ("2020-21", "1551-001", "7"): "impossible_high_ambiguous",
        ("2020-21", "4251-001", "8"): "impossible_high_ambiguous",
        ("2020-21", "3229-001", "3"): "sentinel_code",
        ("2020-21", "7045-001-02", "7"): "multi_column_omitted_decimal",
        ("2020-21", "4251-001-04", "3"): "single_column_omitted_decimal",
        ("2020-21", "3168-001-03", "4"): "multi_column_omitted_decimal",
        ("2020-21", "4270-001", "10"): "multi_column_omitted_decimal",
    }
    for key, cls in expected_classes.items():
        assert modern_hi.loc[key, "classification"] == cls, key

    # Pin the single R2 sub-30 exception row.
    r2_exc = anoms.loc[anoms["t"] == "2010-11"]
    assert len(r2_exc) == 1
    assert r2_exc.iloc[0]["pid"] == "13713"
    assert r2_exc.iloc[0]["classification"] == "mm_wave_low_exception"

    # Pin Site Q (K=100 x p90+): 0 upper-tail firings across all 6 waves and all 3 columns.
    ratios = report["site_q_ratios"]
    assert int(ratios["n_high_fired"].sum()) == 0
    muac_r = ratios.loc[ratios["column"] == "MUAC"].set_index("t")
    assert np.isclose(muac_r.loc["2010-11", "max_over_ref"], 195.0 / 165.0, atol=1e-4)
    assert np.isclose(muac_r.loc["2019-20", "max_over_ref"], 94.9 / 16.8, atol=1e-4)
    assert np.isclose(muac_r.loc["2020-21", "max_over_ref"], 165.0 / 16.6, atol=1e-4)

    weight_r = ratios.loc[ratios["column"] == "Weight"].set_index("t")
    assert 76.0 < weight_r.loc["2020-21", "max_over_ref"] < 78.0

    height_r = ratios.loc[ratios["column"] == "Height"].set_index("t")
    assert 59.0 < height_r.loc["2020-21", "max_over_ref"] < 60.0
    assert int(height_r.loc["2020-21", "n_low_fired"]) == 3

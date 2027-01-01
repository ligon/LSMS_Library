"""GH #2256: Cross-country ``plot_labor`` gate-zero census & mean/median impact tests.

Two tiers:

* **Offline synthetic tests**: verify the static convention catalog over all 15
  ``Feature('plot_labor').countries``, strict separation of explicit all-"No"
  gates from partially-missing / wholly-unanswered / "Yes"-blank / recorded-0 /
  wage-only / overruled parcels on synthetic EHCVM ``s16a`` frames, Policy 1 vs
  Policy 2 vs Status Quo mean/median arithmetic, and that the audit module is
  excluded from country build-input import closures (zero cache-hash movement).
* **Held-data tests** (``@pytest.mark.requires_s3``): run directly against the
  node-local L1 cache to pin the complete 36-row ECVMA + EHCVM census across
  Niger, Mali, Burkina Faso, Senegal, Benin, Côte d'Ivoire, and Togo, and
  reconcile every wired wave against ``Country(c)[w].grab_data('plot_labor')``.
"""
from __future__ import annotations

import ast
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library._plot_labor_gate_zero_audit import (
    EMITS_GATE_ZERO_KEYED,
    EMITS_UNKEYED_ZEROS,
    OMITS_ALL_NO_PARCELS,
    VALID_CONVENTIONS,
    classify_ehcvm_s16a_gates,
    held_ecvma_ehcvm_census,
    policy_impact_summary,
    static_convention_table,
)
from lsms_library.derivations import summary_for_frame
from lsms_library.labor_days import GATE_ZERO
from lsms_library.paths import countries_root
from tests._section2a_checks import private_section2a_check

NAN = np.nan
requires_s3 = pytest.mark.requires_s3


def _synthetic_s16a(rows: list[dict], *, include_day_cols: bool = True) -> pd.DataFrame:
    cols = [
        "grappe", "menage", "s16aq02", "s16aq03",
        "s16aq32", "s16aq34", "s16aq36",
        "s16aq38", "s16aq40", "s16aq42",
    ]
    if include_day_cols:
        for q in ("33", "35", "37"):
            cols += [f"s16aq{q}b_1", f"s16aq{q}b_2"]
        for q in ("39", "41", "43"):
            cols += [f"s16aq{q}a_1", f"s16aq{q}b_1", f"s16aq{q}c_1"]
    base = {c: NAN for c in cols}
    return pd.DataFrame([dict(base, **r) for r in rows], columns=cols, dtype="float64")


# ---------------------------------------------------------------------------
# Offline static convention & build-isolation tests
# ---------------------------------------------------------------------------

def test_static_convention_table_covers_every_plot_labor_country():
    conv = static_convention_table()
    expected = set(ll.Feature("plot_labor").countries)
    assert set(conv["country"]) == expected
    assert set(conv["convention"]) <= VALID_CONVENTIONS

    # Countries stamped with ::plot_labor::gate-zero in lsms_library/derivations.yml
    gz_countries = set(conv.loc[conv["convention"] == EMITS_GATE_ZERO_KEYED, "country"])
    assert gz_countries == {"Ethiopia", "Niger", "Nigeria", "Tanzania", "Uganda"}

    # Niger explicitly exhibits the mixed intra-country convention (ECVMA vs EHCVM)
    niger = conv[conv["country"] == "Niger"]
    assert set(niger.loc[niger["instrument"] == "ECVMA", "convention"]) == {
        EMITS_GATE_ZERO_KEYED, EMITS_UNKEYED_ZEROS,
    }
    assert set(niger.loc[niger["instrument"] == "EHCVM", "convention"]) == {
        OMITS_ALL_NO_PARCELS,
    }


def test_audit_module_not_imported_by_builders_so_zero_cache_hashes_move():
    """No country helper, wave script, or framework build module imports the audit module."""
    repo_pkg = Path(ll.__file__).resolve().parent
    offenders: list[str] = []
    for py_path in sorted(repo_pkg.rglob("*.py")):
        if py_path.name == "_plot_labor_gate_zero_audit.py":
            continue
        tree = ast.parse(py_path.read_text(), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if "_plot_labor_gate_zero_audit" in alias.name:
                        offenders.append(str(py_path.relative_to(repo_pkg)))
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if "_plot_labor_gate_zero_audit" in mod:
                    offenders.append(str(py_path.relative_to(repo_pkg)))
    assert offenders == [], f"Audit module imported into build closure: {offenders}"


# ---------------------------------------------------------------------------
# Offline synthetic EHCVM gate-separation tests
# ---------------------------------------------------------------------------

def test_classify_ehcvm_s16a_separates_explicit_all_no_from_partial_and_all_na():
    df = _synthetic_s16a([
        # 0: non-parcel row (missing s16aq02/s16aq03) -> must be excluded
        dict(grappe=1, menage=1, s16aq32=2, s16aq34=2, s16aq36=2, s16aq38=2, s16aq40=2, s16aq42=2),
        # 1: recorded positive (both family & hired)
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=1,
             s16aq32=1, s16aq34=2, s16aq36=2, s16aq33b_1=10, s16aq33b_2=5,
             s16aq38=1, s16aq40=2, s16aq42=2, s16aq39a_1=2, s16aq39b_1=4, s16aq39c_1=4000),
        # 2: explicit all-No (all 3 gates == 2, cells blank) -> eligible for gate-zero
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=2,
             s16aq32=2, s16aq34=2, s16aq36=2,
             s16aq38=2, s16aq40=2, s16aq42=2),
        # 3: partial No + NA (two gates == 2, one NA) -> MUST NOT become gate-zero
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=3,
             s16aq32=2, s16aq34=2, s16aq36=NAN,
             s16aq38=2, s16aq40=NAN, s16aq42=2),
        # 4: wholly unanswered gates (all 3 NA) -> MUST NOT become gate-zero
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=4),
        # 5: non-1/2 gate code (e.g. 9 = missing) alongside two No's -> partial_no_na_blank
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=5,
             s16aq32=2, s16aq34=2, s16aq36=9,
             s16aq38=9, s16aq40=9, s16aq42=9),
        # 6: gate Yes with blank cells -> yes_blank (never 0)
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=6,
             s16aq32=1, s16aq34=2, s16aq36=2,
             s16aq38=2, s16aq40=1, s16aq42=2),
        # 7: recorded 0-day row where gate == 1 (Oui) -> recorded_zero_gate_yes
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=7,
             s16aq32=1, s16aq34=2, s16aq36=2, s16aq33b_1=0,
             s16aq38=1, s16aq40=2, s16aq42=2, s16aq39a_1=2, s16aq39b_1=0),
        # 8: hired wage-only row (PersonDays NA, Wage recorded); family gate overruled
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=8,
             s16aq32=2, s16aq34=2, s16aq36=2, s16aq33b_1=7,
             s16aq38=1, s16aq40=2, s16aq42=2, s16aq39c_1=2500),
        # 9: hired gate overruled (gate == 2 beside positive a*b in same phase)
        dict(grappe=1, menage=1, s16aq02=1, s16aq03=9,
             s16aq32=2, s16aq34=2, s16aq36=2,
             s16aq38=2, s16aq40=2, s16aq42=2, s16aq39a_1=3, s16aq39b_1=2),
    ])

    fam = classify_ehcvm_s16a_gates(df, source="family")
    assert list(fam.index) == list(range(1, 10))
    assert fam["category"].to_dict() == {
        1: "recorded_positive",
        2: "explicit_all_no_blank",
        3: "partial_no_na_blank",
        4: "all_na_blank",
        5: "partial_no_na_blank",
        6: "yes_blank",
        7: "recorded_zero_gate_yes",
        8: "recorded_positive",
        9: "explicit_all_no_blank",
    }
    assert fam.loc[1, "PersonDays"] == 15.0
    assert fam.loc[7, "PersonDays"] == 0.0
    assert bool(fam.loc[8, "gate_overruled"]) is True
    assert int(fam["gate_overruled"].sum()) == 1

    hir = classify_ehcvm_s16a_gates(df, source="hired")
    assert list(hir.index) == list(range(1, 10))
    assert hir["category"].to_dict() == {
        1: "recorded_positive",
        2: "explicit_all_no_blank",
        3: "partial_no_na_blank",
        4: "all_na_blank",
        5: "all_na_blank",
        6: "yes_blank",
        7: "recorded_zero_gate_yes",
        8: "wage_only",
        9: "recorded_positive",
    }
    assert hir.loc[1, "PersonDays"] == 8.0
    assert hir.loc[7, "PersonDays"] == 0.0
    assert pd.isna(hir.loc[8, "PersonDays"]) and bool(hir.loc[8, "has_wage"]) is True
    assert bool(hir.loc[9, "gate_overruled"]) is True
    assert int(hir["gate_overruled"].sum()) == 1


def test_classify_ehcvm_s16a_flags_only_release_like_cotedivoire_2021():
    df = _synthetic_s16a(
        [
            dict(grappe=1, menage=1, s16aq02=1, s16aq03=1, s16aq32=2, s16aq34=2, s16aq36=2),
            dict(grappe=1, menage=1, s16aq02=1, s16aq03=2, s16aq32=1, s16aq34=2, s16aq36=2),
            dict(grappe=1, menage=1, s16aq02=1, s16aq03=3, s16aq32=2, s16aq34=NAN, s16aq36=2),
        ],
        include_day_cols=False,
    )
    fam = classify_ehcvm_s16a_gates(df, source="family")
    assert not fam["days_columns_present"].any()
    assert fam["PersonDays"].isna().all()
    assert fam["category"].tolist() == [
        "explicit_all_no_blank",
        "yes_blank",
        "partial_no_na_blank",
    ]


# ---------------------------------------------------------------------------
# Offline synthetic Policy 1 vs Policy 2 mean & median math tests
# ---------------------------------------------------------------------------

def test_policy_impact_summary_mean_and_median_math():
    # Case A: minority hired -> adding gate-zeros drives Policy 1 median to 0.0
    # 3 recorded rows [10, 20, 60] (sum=90, P2 mean=30, P2 med=20), 5 gate-zeros
    # -> P1 has [0, 0, 0, 0, 0, 10, 20, 60]: mean=90/8=11.25, median=0.0
    a = policy_impact_summary([10.0, 20.0, 60.0], n_gate_zero=5, status_quo_includes_gate_zero=False)
    assert a["total_person_days"] == pytest.approx(90.0)
    assert a["policy2_rows"] == 3 and a["policy2_mean"] == pytest.approx(30.0) and a["policy2_median"] == pytest.approx(20.0)
    assert a["policy1_rows"] == 8 and a["policy1_mean"] == pytest.approx(11.25) and a["policy1_median"] == pytest.approx(0.0)
    assert a["status_quo_rows"] == 3 and a["status_quo_mean"] == pytest.approx(30.0) and a["status_quo_median"] == pytest.approx(20.0)

    # Case B: majority worked (e.g. Mali hired / family) -> Policy 1 median stays > 0
    # 4 recorded rows [10, 20, 30, 100] (sum=160, P2 mean=40, P2 med=25), 2 gate-zeros
    # -> P1 has [0, 0, 10, 20, 30, 100]: mean=160/6=26.6667, median=(10+20)/2=15.0
    b = policy_impact_summary([10.0, 20.0, 30.0, 100.0], n_gate_zero=2, status_quo_includes_gate_zero=True)
    assert b["policy1_rows"] == 6 and b["policy1_mean"] == pytest.approx(160.0 / 6.0) and b["policy1_median"] == pytest.approx(15.0)
    assert b["policy2_rows"] == 4 and b["policy2_mean"] == pytest.approx(40.0) and b["policy2_median"] == pytest.approx(25.0)
    assert b["status_quo_rows"] == 6 and b["status_quo_mean"] == pytest.approx(160.0 / 6.0) and b["status_quo_median"] == pytest.approx(15.0)

    # Case C: empty recorded with 0 gate-zeros -> NaN means/medians
    c = policy_impact_summary([], n_gate_zero=0, status_quo_includes_gate_zero=False)
    assert c["policy1_rows"] == 0 and math.isnan(c["policy1_mean"]) and math.isnan(c["policy2_median"])


# ---------------------------------------------------------------------------
# Held-data ECVMA + EHCVM census tests (node-local L1 cache)
# ---------------------------------------------------------------------------

#: Complete pinned held-data ECVMA + EHCVM census table (GH #2256).
#: Keys: (country, wave, source) -> (wired, recorded_days, served_gz, explicit_all_no,
#:       partial_no_na, all_na, yes_blank, p2_mean, p2_med, p1_mean, p1_med)
_PINNED_CENSUS: dict[tuple[str, str, str], tuple] = {
    # --- Niger ECVMA (2011-12, 2014-15) ---
    ("Niger", "2011-12", "family"): (True, 6521, 0, 0, 0, 144, 0, 53.2656, 35.0, 53.2656, 35.0),
    ("Niger", "2011-12", "hired"):  (True, 1702, 4859, 4428, 431, 104, 0, 13.9971, 6.0, 3.6310, 0.0),
    ("Niger", "2011-12", "other"):  (True, 984, 5577, 5137, 440, 104, 0, 9.5163, 5.0, 1.4272, 0.0),
    # Before #2249 the all-line SUM gave family mean/median 71.8918/48,
    # hired and other means 16.5048 and 13.1201 (4.8147 and 1.9347
    # including gate zeros). The new pre-harvest mean keeps every count.
    ("Niger", "2014-15", "family"): (True, 5315, 0, 0, 0, 308, 0, 67.6762, 46.0, 67.6762, 46.0),
    ("Niger", "2014-15", "hired"):  (True, 1549, 3761, 2815, 946, 313, 0, 15.4483, 8.0, 4.5065, 0.0),
    ("Niger", "2014-15", "other"):  (True, 783, 4527, 3521, 1006, 312, 1, 12.4142, 7.0, 1.8306, 0.0),
    # --- Original #2256 EHCVM rows (Niger, Mali, Burkina Faso 2018-19) ---
    ("Niger", "2018-19", "family"): (True, 6518, 0, 166, 0, 1, 0, 64.8203, 46.0, 63.2105, 45.0),
    ("Niger", "2018-19", "hired"):  (True, 2939, 0, 3745, 0, 1, 0, 43.3590, 18.0, 19.0652, 0.0),
    ("Niger", "2021-22", "family"): (True, 5662, 0, 65, 0, 0, 2, 66.9219, 50.0, 66.1624, 49.0),
    ("Niger", "2021-22", "hired"):  (True, 2344, 0, 3383, 0, 2, 0, 33.7321, 18.0, 13.8062, 0.0),
    ("Mali", "2018-19", "family"):  (True, 7003, 0, 306, 0, 0, 14, 89.3012, 56.0, 85.5625, 52.0),
    ("Mali", "2018-19", "hired"):   (True, 4567, 0, 2756, 0, 0, 0, 80.9632, 31.0, 50.4928, 10.0),
    ("Mali", "2021-22", "family"):  (True, 6343, 0, 288, 0, 0, 7, 89.6341, 55.0, 85.7411, 51.0),
    ("Mali", "2021-22", "hired"):   (True, 3495, 0, 3143, 0, 0, 0, 62.7562, 28.0, 33.0420, 3.0),
    ("Burkina_Faso", "2018-19", "family"): (True, 12368, 0, 64, 0, 7, 2, 121.3533, 76.0, 120.7286, 76.0),
    ("Burkina_Faso", "2018-19", "hired"):  (True, 4619, 0, 7803, 1, 17, 1, 50.8593, 18.0, 18.9115, 0.0),
    # --- Extended EHCVM waves (wired and unwired) ---
    ("Burkina_Faso", "2021-22 (Panel)", "family"):         (False, 7205, 0, 140, 0, 1, 4, 93.2384, 57.0, 91.4613, 55.0),
    ("Burkina_Faso", "2021-22 (Panel)", "hired"):          (False, 2292, 0, 5055, 0, 3, 0, 30.4197, 15.0, 9.4899, 0.0),
    ("Burkina_Faso", "2021-22 (Cross_Section)", "family"): (False, 14236, 0, 256, 0, 1, 3, 90.8100, 52.0, 89.2058, 51.0),
    ("Burkina_Faso", "2021-22 (Cross_Section)", "hired"):  (False, 4543, 0, 9948, 1, 3, 1, 31.1147, 15.0, 9.7546, 0.0),
    ("Senegal", "2018-19", "family"):     (True, 7420, 0, 284, 0, 55, 8, 151.9911, 94.0, 146.3881, 90.0),
    ("Senegal", "2018-19", "hired"):      (True, 3025, 0, 4659, 1, 55, 25, 75.9461, 29.0, 29.8981, 0.0),
    ("Senegal", "2021-22", "family"):     (True, 5875, 0, 235, 0, 0, 2, 180.5066, 119.0, 173.5640, 112.5),
    ("Senegal", "2021-22", "hired"):      (True, 2085, 0, 4014, 0, 1, 11, 74.9664, 28.0, 25.6280, 0.0),
    ("Benin", "2018-19", "family"):       (True, 7156, 0, 430, 0, 0, 2, 110.8076, 53.0, 104.5266, 49.0),
    ("Benin", "2018-19", "hired"):        (True, 3582, 0, 4006, 0, 0, 0, 46.1281, 18.0, 21.7753, 0.0),
    ("Benin", "2021-22", "family"):       (True, 6811, 0, 726, 0, 1, 16, 128.2132, 66.0, 115.8631, 57.0),
    ("Benin", "2021-22", "hired"):        (True, 3443, 0, 4071, 2, 37, 1, 208.3816, 18.0, 95.4828, 0.0),
    ("CotedIvoire", "2018-19", "family"): (True, 12861, 0, 1547, 0, 2, 7, 73.9281, 46.0, 65.9904, 38.0),
    ("CotedIvoire", "2018-19", "hired"):  (True, 9403, 0, 5012, 0, 2, 0, 78.2530, 28.0, 51.0450, 10.0),
    ("CotedIvoire", "2021-22", "family"): (False, 0, 0, 2384, 0, 0, 12836, NAN, NAN, NAN, NAN),
    ("CotedIvoire", "2021-22", "hired"):  (False, 0, 0, 5876, 1, 6, 9337, NAN, NAN, NAN, NAN),
    ("Togo", "2018", "family"):           (True, 9332, 0, 219, 0, 5, 1, 50.2244, 34.0, 49.0728, 33.0),
    ("Togo", "2018", "hired"):            (True, 5720, 0, 3830, 1, 6, 0, 221.8729, 49.0, 132.8914, 9.0),
    ("Togo", "2021-22", "family"):        (True, 8852, 0, 328, 0, 0, 2, 48.3501, 33.0, 46.6225, 32.0),
    ("Togo", "2021-22", "hired"):         (True, 6287, 0, 2894, 0, 0, 1, 175.1502, 40.0, 119.9400, 15.0),
}


@requires_s3
@private_section2a_check
def test_held_ecvma_ehcvm_census_pins_full_table_and_conservation():
    df = held_ecvma_ehcvm_census()
    assert len(df) == len(_PINNED_CENSUS)

    for row in df.to_dict(orient="records"):
        key = (row["country"], row["wave"], row["source"])
        assert key in _PINNED_CENSUS, f"Unexpected census row: {key}"
        (
            wired, rec, gz, all_no, partial, all_na, yes_blank,
            p2_mean, p2_med, p1_mean, p1_med,
        ) = _PINNED_CENSUS[key]

        assert row["wired_plot_labor"] is wired, key
        assert row["recorded_days_rows"] == rec, key
        assert row["served_gate_zero_rows"] == gz, key
        assert row["explicit_all_no_blank_parcels"] == all_no, key
        assert row["partial_no_na_blank_parcels"] == partial, key
        assert row["all_na_blank_parcels"] == all_na, key
        assert row["yes_blank_parcels"] == yes_blank, key

        # Exact parcel-accounting conservation
        if row["instrument"] == "EHCVM":
            assert (
                row["recorded_days_rows"]
                + row["wage_only_rows"]
                + row["explicit_all_no_blank_parcels"]
                + row["partial_no_na_blank_parcels"]
                + row["all_na_blank_parcels"]
                + row["yes_blank_parcels"]
                == row["valid_parcels"]
            ), key
            assert row["gate_overruled_rows"] == 0, key
            assert row["recorded_zero_gate_yes_rows"] == 0, key
        else:
            assert (
                row["recorded_days_rows"]
                + row["served_gate_zero_rows"]
                + row["all_na_blank_parcels"]
                + row["yes_blank_parcels"]
                == row["valid_parcels"]
            ), key
            assert (
                row["explicit_all_no_blank_parcels"] + row["partial_no_na_blank_parcels"]
                == row["served_gate_zero_rows"]
            ), key

        if math.isnan(p2_mean):
            assert math.isnan(row["policy2_mean"]) and math.isnan(row["policy1_mean"]), key
        else:
            assert row["policy2_mean"] == pytest.approx(p2_mean, abs=1e-4), key
            assert row["policy2_median"] == pytest.approx(p2_med, abs=1e-4), key
            assert row["policy1_mean"] == pytest.approx(p1_mean, abs=1e-4), key
            assert row["policy1_median"] == pytest.approx(p1_med, abs=1e-4), key


@requires_s3
@pytest.mark.parametrize(
    "country,wave",
    [
        ("Niger", "2011-12"),
        ("Niger", "2014-15"),
        ("Niger", "2018-19"),
        ("Niger", "2021-22"),
        ("Mali", "2018-19"),
        ("Mali", "2021-22"),
        ("Burkina_Faso", "2018-19"),
        ("Senegal", "2018-19"),
        ("Senegal", "2021-22"),
        ("Benin", "2018-19"),
        ("Benin", "2021-22"),
        ("CotedIvoire", "2018-19"),
        ("Togo", "2018"),
        ("Togo", "2021-22"),
    ],
)
@private_section2a_check
def test_served_plot_labor_matches_census_status_quo(country, wave):
    """Verify every wired wave's served plot_labor frame matches the census status quo."""
    served = ll.Country(country)[wave].grab_data("plot_labor")
    for source in sorted(served.index.get_level_values("source").unique()):
        key = (country, wave, source)
        _, rec, gz, _, _, _, _, p2_mean, p2_med, p1_mean, p1_med = _PINNED_CENSUS[key]
        sub = served.xs(source, level="source")
        pd_s = pd.to_numeric(sub["PersonDays"], errors="coerce")
        deriv = sub["Derivation"].astype("string")
        if key == ("Senegal", "2021-22", "family"):
            # GH #2774: one plot has a 9,999 beside 60 recorded days.  The census
            # counts the 60; the table serves no total there.
            unknown = deriv.eq("Senegal::plot_labor::family-days-9999-missing").fillna(False)
            assert int(unknown.sum()) == 1 and pd_s[unknown].isna().all()
            pd_s = pd_s.mask(unknown, 60.0)
        if (country, wave) == ("Niger", "2014-15"):
            # Count a gate-zero key even beside the #2249 mean.
            served_gz = summary_for_frame(sub, country, "plot_labor")[GATE_ZERO]["rows"]
        else:
            served_gz = int(deriv.eq(GATE_ZERO).fillna(False).sum())
        assert served_gz == gz, key
        assert int(pd_s.notna().sum()) == rec + gz, key
        exp_mean = p1_mean if gz > 0 else p2_mean
        exp_med = p1_med if gz > 0 else p2_med
        assert float(pd_s.mean()) == pytest.approx(exp_mean, abs=1e-4), key
        assert float(pd_s.median()) == pytest.approx(exp_med, abs=1e-4), key

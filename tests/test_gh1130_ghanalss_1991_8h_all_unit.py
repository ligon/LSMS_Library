"""Tests for GH #1130: GhanaLSS 1991-92 (GLSS3) Section 8H ``u='All'`` audit.

Two layers:
- Offline synthetic tests (zero microdata, synthetic 9xxx cluster/household IDs)
  covering ``wide_to_long`` price-only visit-padding exclusion vs active
  ``Quantity > 0`` ``8h-farmgate`` valuation, separate ``u == 'All'``
  derivation-key stamping, raw ``S8H`` reconciliation, GSS ``EXP7``/``POV_GH``
  formula benchmarking, plus static checks that no build closure reaches the audit.
- ``@pytest.mark.requires_s3`` held-data tests pinning the empirical ``GhanaLSS``
  ``1991-92`` counts, ``EXP7``/``SUBAGG26``/``POV_GH`` alignment ratios across
  ``u == 'All'`` households, and ``food_prices_from_acquired`` on the 1991-92 slice
  alone, whose kilogram factors are not the pooled ones the API would use.
"""
from __future__ import annotations

import ast
import re

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _ghanalss_1991_8h_all_unit_audit as audit
from lsms_library.paths import countries_root

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Synthetic builders (strictly synthetic 9xxx IDs)
# ---------------------------------------------------------------------------

def _synthetic_food_acquired() -> pd.DataFrame:
    """Build a synthetic GLSS3-shaped ``food_acquired`` frame with visit padding.

    Includes:
    - Purchased rows (``u='Value'``, ``Quantity == Expenditure``, ``Price=NaN``);
    - Produced countable rows (``Kg``, ``Bowl``): active visits (``Q > 0``) AND
      ``wide_to_long`` price-only replicated visit slots (``Q=NaN``, ``P > 0``)
      plus one active Q-only row (``P=NaN``);
    - Produced ``u='All'`` rows (``Egg``, ``Chicken``): active visits with
      ``Q > 1`` and ``Q == 1`` plus replicated price-only visit slots.
    """
    rows = [
        # Purchased (u='Value')
        ("900101", "1991-92", "9001", "Maize", "Value", "purchased", 2, 500.0, 500.0, np.nan),
        ("900101", "1991-92", "9001", "Maize", "Value", "purchased", 3, 400.0, 400.0, np.nan),
        ("900102", "1991-92", "9001", "Rice", "Value", "purchased", 2, 600.0, 600.0, np.nan),
        # Produced countable: Kg (metric -> kg_per_unit=1.0)
        ("900101", "1991-92", "9001", "Cassava", "Kg", "produced", 2, 2.0, np.nan, 150.0),
        ("900101", "1991-92", "9001", "Cassava", "Kg", "produced", 3, 3.0, np.nan, 150.0),
        # Padded price-only slot on Kg (must NEVER be valued or stamped)
        ("900101", "1991-92", "9001", "Cassava", "Kg", "produced", 4, np.nan, np.nan, 150.0),
        # Produced countable: Bowl (non-metric) + one Q-only (missing Price)
        ("900101", "1991-92", "9001", "Cassava", "Bowl", "produced", 2, 1.0, np.nan, 300.0),
        ("900101", "1991-92", "9001", "Cassava", "Bowl", "produced", 3, np.nan, np.nan, 300.0),
        ("900102", "1991-92", "9001", "Cassava", "Bowl", "produced", 2, 2.0, np.nan, np.nan),
        # Produced u='All': Egg (Q > 1 -> Q*P != 1*P) + padded visit slot
        ("900101", "1991-92", "9001", "Egg", "All", "produced", 2, 4.0, np.nan, 40.0),
        ("900101", "1991-92", "9001", "Egg", "All", "produced", 3, 2.0, np.nan, 40.0),
        ("900101", "1991-92", "9001", "Egg", "All", "produced", 4, np.nan, np.nan, 40.0),
        # Produced u='All': Chicken (Q == 1) + padded visit slot
        ("900102", "1991-92", "9001", "Chicken", "All", "produced", 2, 1.0, np.nan, 900.0),
        ("900102", "1991-92", "9001", "Chicken", "All", "produced", 3, np.nan, np.nan, 900.0),
    ]
    df = pd.DataFrame(
        rows,
        columns=["i", "t", "v", "j", "u", "s", "visit", "Quantity", "Expenditure", "Price"],
    )
    return df.set_index(["i", "t", "v", "j", "u", "s", "visit"])


def _synthetic_gss_tables():
    """Build synthetic S8H / EXP7 / SUBAGG26 / AGG10 / POV_GH / S0B tables.

    Three rural households (12 bounded days = 6 visits x 2 days):
    - (9001, 1): countable_only (s8hq13=8 Bowl, q_bounded=5, p=200, months=6)
    - (9001, 2): mixed (s8hq13=8 Bowl q_bounded=2 p=250 months=12 + s8hq13=25 All q_bounded=6 across 2 visits p=40 months=6)
    - (9001, 3): all_only (s8hq13=25 All q_bounded=8 across 2 visits p=50 months=6)
    Plus one urban household (9002, 1) with 11 visits (27 bounded days), all_only
    with q_bounded=9 across 3 visits, p=40, months=4.
    """
    def _s8h_row(clust, nh, code, s1, s2, u, p, visits):
        d = {"clust": clust, "nh": nh, "homagrcd": code, "s8hq1": s1, "s8hq2": s2, "s8hq13": u, "s8hq14": p}
        for k in range(3, 13):
            d[f"s8hq{k}"] = float(visits.get(k, 0.0))
        return d

    s8h_rows = [
        _s8h_row(9001, 1, 10, 1, 6, 8, 200.0, {3: 1, 4: 2, 5: 3}),           # q_bounded=5 (2 visits)
        _s8h_row(9001, 2, 10, 1, 12, 8, 250.0, {4: 1, 5: 1}),                # q_bounded=2 (2 visits)
        _s8h_row(9001, 2, 70, 1, 6, 25, 40.0, {3: 2, 4: 2, 5: 4}),           # All: q_bounded=6 != 2 visits
        _s8h_row(9001, 3, 70, 1, 6, 25, 50.0, {4: 3, 5: 5}),                 # All-only: q_bounded=8 != 2 visits
        _s8h_row(9002, 1, 70, 1, 4, 25, 40.0, {4: 2, 5: 3, 10: 4}),          # Urban All-only: q_bounded=9 != 3 visits
        # Sentinel & screener-no edge rows
        _s8h_row(9001, 1, 45, 2, 3, 25, 20.0, {4: 1}),                       # screener=2 with qty & price
        _s8h_row(9001, 1, 40, 1, 2, np.nan, 1e99, {}),                       # missing unit + >1e90 sentinel
    ]
    s8h = pd.DataFrame(s8h_rows)

    def _hp(q_b, p, days, months):
        return q_b * p * (365.0 / days) * (months / 12.0)

    exp7 = pd.DataFrame([
        {"clust": 9001, "nh": 1, "homagrcd": 10, "months": 6.0, "hp": _hp(5, 200.0, 12.0, 6.0)},
        {"clust": 9001, "nh": 2, "homagrcd": 10, "months": 12.0, "hp": _hp(2, 250.0, 12.0, 12.0)},
        {"clust": 9001, "nh": 2, "homagrcd": 70, "months": 6.0, "hp": _hp(6, 40.0, 12.0, 6.0)},
        {"clust": 9001, "nh": 3, "homagrcd": 70, "months": 6.0, "hp": _hp(8, 50.0, 12.0, 6.0)},
        {"clust": 9002, "nh": 1, "homagrcd": 70, "months": 4.0, "hp": _hp(9, 40.0, 27.0, 4.0)},
        {"clust": 9001, "nh": 1, "homagrcd": 45, "months": 3.0, "hp": _hp(1, 20.0, 12.0, 3.0)},
        {"clust": 9001, "nh": 1, "homagrcd": 40, "months": 2.0, "hp": 0.0},
    ])
    sub26 = exp7.groupby(["clust", "nh"], as_index=False)["hp"].sum().rename(columns={"hp": "homepro"})
    loc_map = {(9001, 1): 2, (9001, 2): 2, (9001, 3): 2, (9002, 1): 1}
    agg10 = sub26.copy().rename(columns={"homepro": "impfood"})
    agg10["loc2"] = [loc_map[(c, n)] for c, n in zip(agg10["clust"], agg10["nh"])]
    agg10["impfoodc"] = np.where(
        agg10["loc2"] == 1,
        agg10["impfood"] * audit.GSS_RECALL_CORRECTION_URBAN,
        agg10["impfood"] * audit.GSS_RECALL_CORRECTION_RURAL,
    )
    pov = agg10[["clust", "nh", "loc2", "impfoodc"]].copy()
    pov["expfoodc"] = 50_000.0
    s0b = pd.DataFrame([
        {"clust": 9001, "nh": 1, "vd9": np.nan, "vd10": np.nan, "vd11": np.nan},
        {"clust": 9001, "nh": 2, "vd9": np.nan, "vd10": np.nan, "vd11": np.nan},
        {"clust": 9001, "nh": 3, "vd9": np.nan, "vd10": np.nan, "vd11": np.nan},
        {"clust": 9002, "nh": 1, "vd9": 15.0, "vd10": 18.0, "vd11": 21.0},
    ])
    return s8h, exp7, sub26, agg10[["clust", "nh", "impfood", "impfoodc"]], pov, s0b


# ---------------------------------------------------------------------------
# Offline synthetic tests
# ---------------------------------------------------------------------------

def test_anatomy_separates_active_rows_from_price_only_visit_padding():
    fa = _synthetic_food_acquired()
    res = audit.audit_produced_row_anatomy(fa)

    assert res["total_food_acquired_rows"] == 14
    assert res["purchased_rows"] == 3
    assert res["purchased_expenditure_sum"] == pytest.approx(1500.0)
    assert res["produced_total_rows"] == 11
    assert res["produced_active_qty_rows"] == 7
    assert res["produced_both_qp_rows"] == 6
    assert res["produced_price_only_rows"] == 4
    assert res["produced_qty_only_rows"] == 1
    assert res["produced_expenditure_nonnull_rows"] == 0

    assert res["all_total_rows"] == 5
    assert res["all_active_qty_rows"] == 3
    assert res["all_both_qp_rows"] == 3
    assert res["all_price_only_rows"] == 2
    assert res["countable_total_rows"] == 6
    assert res["countable_active_qty_rows"] == 4
    assert res["countable_both_qp_rows"] == 3
    assert res["countable_price_only_rows"] == 2

    # Q*P sums: Kg (2*150 + 3*150 = 750) + Bowl (1*300 = 300) = 1050;
    # All: Egg (4*40 + 2*40 = 240) + Chicken (1*900 = 900) = 1140.
    assert res["produced_qp_sum_countable"] == pytest.approx(1050.0)
    assert res["produced_qp_sum_all"] == pytest.approx(1140.0)
    assert res["produced_qp_sum_total"] == pytest.approx(2190.0)


def test_option_simulation_excludes_padding_and_stamps_separate_all_key():
    fa = _synthetic_food_acquired()
    sim = audit.simulate_8h_valuation_options(fa, run_sanity=True)

    # none: nothing valued, food_prices(kgvalue) empty & not sane
    c = sim["none"]
    assert c["valued_produced_rows"] == 0
    assert c["stamped_countable_rows"] == 0
    assert c["stamped_all_rows"] == 0
    assert c["stamped_purchased_rows"] == 0
    assert c["stamped_price_only_rows"] == 0
    assert c["food_prices_kgvalue_rows"] == 0
    assert c["food_prices_kgvalue_sane"] is False

    # countable_qp: countable active Q&P rows only (3 of 7 active = 42.86%, NOT 3/11)
    a = sim["countable_qp"]
    assert a["valued_produced_rows"] == 3
    assert a["valued_share_of_all_produced"] == pytest.approx(3 / 11)
    assert a["valued_share_of_active_produced"] == pytest.approx(3 / 7)
    assert a["stamped_countable_rows"] == 3
    assert a["stamped_all_rows"] == 0
    assert a["stamped_purchased_rows"] == 0
    assert a["stamped_price_only_rows"] == 0
    assert a["produced_expenditure_sum"] == pytest.approx(1050.0)
    assert a["food_expenditures_total_sum"] == pytest.approx(1500.0 + 1050.0)
    assert a["food_prices_kgvalue_rows"] >= 1
    assert a["food_prices_kgvalue_sane"] is True

    # all_units_qp: all 6 active Q&P rows (3 countable + 3 All = 6/7 active)
    b = sim["all_units_qp"]
    assert b["valued_produced_rows"] == 6
    assert b["valued_share_of_active_produced"] == pytest.approx(6 / 7)
    assert b["stamped_countable_rows"] == 3
    assert b["stamped_all_rows"] == 3
    assert b["stamped_purchased_rows"] == 0
    assert b["stamped_price_only_rows"] == 0
    assert b["produced_expenditure_sum"] == pytest.approx(2190.0)
    assert b["food_expenditures_total_sum"] == pytest.approx(1500.0 + 2190.0)
    assert b["food_prices_kgvalue_sane"] is True

    # all_unit_price_per_visit, the control: Egg gets 40+40=80 instead of 240 (-160)
    b1 = sim["all_unit_price_per_visit"]
    assert b1["valued_produced_rows"] == 6
    assert b1["produced_expenditure_sum"] == pytest.approx(2190.0 - 160.0)
    assert b1["stamped_price_only_rows"] == 0


def test_actions_start_from_unvalued_own_production():
    """Once 1991-92 is wired the table arrives valued; each action must still mean what it says."""
    fa = _synthetic_food_acquired()
    wired = audit.apply_valuation_option(fa, "all_units_qp")
    for action in ("none", "countable_qp", "all_units_qp", "all_unit_price_per_visit"):
        pd.testing.assert_frame_equal(
            audit.apply_valuation_option(wired, action),
            audit.apply_valuation_option(fa, action),
        )


def test_reconcile_raw_s8h_and_gss_benchmark_distinguishes_qp_from_1p():
    s8h, exp7, sub26, agg10, pov, s0b = _synthetic_gss_tables()
    raw = audit.reconcile_raw_s8h_rows(s8h)
    assert raw["total_rows"] == 7
    assert raw["screener_yes"] == 6
    assert raw["screener_no"] == 1
    assert raw["screener_no_with_qty"] == 1
    assert raw["missing_unit_rows"] == 1
    assert raw["missing_unit_with_price"] == 0  # >1e90 sentinel cleared

    bench = audit.benchmark_s8h_against_gss_aggregates(
        s8h, exp7, pov, subagg26_df=sub26, agg10_df=agg10, s0b_df=s0b
    )
    fit = bench["item_fit_actual_schedule"]
    assert fit["all_unit"]["n_comparable"] == 4
    assert fit["all_unit"]["exact_qp_n"] == 4
    assert fit["all_unit"]["discriminating_n"] == 3
    assert fit["all_unit"]["discriminating_exact_qp_n"] == 3
    assert fit["all_unit"]["discriminating_exact_1pv_n"] == 0
    assert fit["all_unit"]["discriminating_exact_1once_n"] == 0

    groups = bench["household_groups"]
    assert groups["all_only"]["n_households"] == 2
    assert groups["all_only"]["qp_to_homepro_median"] == pytest.approx(1.0)
    assert groups["all_only"]["no_all_to_homepro_median"] == pytest.approx(0.0)
    assert groups["all_only"]["one_p_per_visit_to_homepro_median"] < 0.5
    assert groups["mixed"]["qp_to_homepro_median"] == pytest.approx(1.0)
    assert bench["chain"]["urban_recall_factor_median"] == pytest.approx(audit.GSS_RECALL_CORRECTION_URBAN)
    assert bench["chain"]["rural_recall_factor_median"] == pytest.approx(audit.GSS_RECALL_CORRECTION_RURAL)


# ---------------------------------------------------------------------------
# Static reachability (AST and _BUILD_TRANSFORMS closures)
# ---------------------------------------------------------------------------

def test_diagnostic_module_is_unimported_by_library_and_country_code():
    repo_pkg = countries_root().parent
    targets = [
        repo_pkg / "__init__.py",
        repo_pkg / "country.py",
        repo_pkg / "transformations.py",
        countries_root() / "GhanaLSS" / "_" / "ghanalss.py",
        countries_root() / "GhanaLSS" / "1991-92" / "_" / "food_acquired.py",
    ]
    mod_name = "_ghanalss_1991_8h_all_unit_audit"
    for path in targets:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert mod_name not in alias.name, f"{path} imports {mod_name}"
            elif isinstance(node, ast.ImportFrom):
                if node.module:
                    assert mod_name not in node.module, f"{path} imports from {mod_name}"
                for alias in node.names:
                    assert mod_name not in alias.name, f"{path} imports {mod_name}"


def test_zero_build_transforms_closure_coupling_and_deterministic_cache_hashes():
    mod_name = "_ghanalss_1991_8h_all_unit_audit"
    seen = 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f"{name} returned empty closure parts"
        for part in parts:
            assert mod_name not in str(part), f"_BUILD_TRANSFORMS[{name}] coupled to {mod_name}"
        seen += 1
    assert seen > 0

    gh = ll.Country("GhanaLSS")
    h_country_1 = gh._table_cache_hash("food_acquired", ["1991-92"])
    h_country_2 = gh._table_cache_hash("food_acquired", ["1991-92"])
    assert h_country_1 == h_country_2
    assert _HEX64.match(h_country_1), h_country_1

    h_wave_1 = gh["1991-92"]._input_hash("food_acquired")
    h_wave_2 = gh["1991-92"]._input_hash("food_acquired")
    assert h_wave_1 == h_wave_2
    assert _HEX64.match(h_wave_1), h_wave_1


# ---------------------------------------------------------------------------
# Held-data L1 tests (@pytest.mark.requires_s3) -- GhanaLSS 1991-92 only
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_held_ghanalss_1991_8h_all_unit_anatomy_and_gss_benchmark():
    res = audit.load_ghanalss_1991_8h_all_unit_audit(include_simulation=True)

    # Raw S8H reconciliation
    raw = res["raw_s8h"]
    assert raw["total_rows"] == 32_052
    assert raw["unique_households"] == 3_070
    assert raw["screener_yes"] == 31_772
    assert raw["screener_no"] == 280
    assert raw["screener_no_with_qty"] == 280
    assert raw["missing_unit_rows"] == 3_076
    assert raw["all_unit_item_rows"] == 9_518

    # Built 1991-92 food_acquired anatomy (separating active vs price-only padding)
    anat = res["anatomy"]
    assert anat["total_food_acquired_rows"] == 682_547
    assert anat["purchased_rows"] == 394_835
    assert anat["purchased_expenditure_sum"] == pytest.approx(76_609_939.0)
    assert anat["produced_total_rows"] == 287_712
    assert anat["produced_active_qty_rows"] == 80_419
    assert anat["produced_both_qp_rows"] == 80_277
    assert anat["produced_price_only_rows"] == 207_293
    assert anat["produced_qty_only_rows"] == 142

    assert anat["all_total_rows"] == 94_039
    assert anat["all_active_qty_rows"] == 22_597
    assert anat["all_both_qp_rows"] == 22_548
    assert anat["all_price_only_rows"] == 71_442
    assert anat["countable_total_rows"] == 193_673
    assert anat["countable_active_qty_rows"] == 57_822
    assert anat["countable_both_qp_rows"] == 57_729
    assert anat["all_qty_distribution"]["median"] == pytest.approx(2.0)
    assert anat["all_qty_distribution"]["share_integer"] > 0.98

    # GSS EXP7 / SUBAGG26 / AGG10 / POV_GH benchmark
    bench = res["gss_benchmark"]
    fit_act = bench["item_fit_actual_schedule"]
    assert fit_act["all_unit"]["n_comparable"] == 4_699
    assert fit_act["all_unit"]["exact_qp_n"] == 4_691
    assert fit_act["all_unit"]["exact_qp_share"] > 0.998
    assert fit_act["all_unit"]["discriminating_n"] == 3_114
    assert fit_act["all_unit"]["discriminating_exact_qp_n"] > 3_100
    assert fit_act["all_unit"]["discriminating_exact_1pv_n"] == 0
    assert fit_act["countable"]["exact_qp_share"] > 0.995

    groups = bench["household_groups"]
    assert groups["countable_only"]["n_households"] == 739
    assert groups["mixed"]["n_households"] == 2_085
    assert groups["all_only"]["n_households"] == 74
    for grp in ("countable_only", "mixed", "all_only"):
        assert groups[grp]["qp_to_homepro_median"] == pytest.approx(1.0, abs=1e-6)
    assert groups["all_only"]["no_all_to_homepro_median"] == pytest.approx(0.0)
    assert groups["all_only"]["one_p_per_visit_to_homepro_median"] < 0.4
    assert bench["chain"]["homepro_to_exp7_sum_max_abs_diff"] < 1e-4
    assert bench["chain"]["pov_to_agg10_impfoodc_max_abs_diff"] < 1e-4
    assert bench["chain"]["screener_no_with_exp7_hp_gt_0"] == 279

    # What each action would value, on this wave alone
    sim = res["simulation"]
    assert sim["none"]["food_prices_kgvalue_rows"] == 0
    assert sim["none"]["food_prices_kgvalue_sane"] is False

    opt_a = sim["countable_qp"]
    assert opt_a["valued_produced_rows"] == 57_729
    assert opt_a["valued_share_of_active_produced"] == pytest.approx(57_729 / 80_419)
    assert opt_a["stamped_price_only_rows"] == 0
    assert opt_a["produced_expenditure_sum"] == pytest.approx(23_649_916.0)
    assert opt_a["food_prices_kgvalue_rows"] == 13_192  # GH #2793: solids by the gallon carry no kg
    assert opt_a["food_prices_kgvalue_sane"] is True

    opt_b = sim["all_units_qp"]
    assert opt_b["valued_produced_rows"] == 80_277
    assert opt_b["valued_share_of_active_produced"] == pytest.approx(80_277 / 80_419)
    assert opt_b["stamped_countable_rows"] == 57_729
    assert opt_b["stamped_all_rows"] == 22_548
    assert opt_b["stamped_price_only_rows"] == 0
    assert opt_b["produced_expenditure_sum"] == pytest.approx(27_927_032.0)
    assert opt_b["food_prices_kgvalue_rows"] == 18_408  # GH #2793, as above
    assert opt_b["food_prices_kgvalue_sane"] is True

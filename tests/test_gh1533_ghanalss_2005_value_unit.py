"""GH #1533: GhanaLSS 2005-06 low-tail ``u='Value'`` food_acquired audit tests.

Two tiers:
1. Offline synthetic unit tests (no microdata):
   - H1 parity verification (clean ``Quantity == Expenditure`` vs wiring bug);
   - Multi-visit trajectory classification (single-visit, 1,000x thousands-dropped,
     100x hundreds-dropped, 10,000x redenomination, repeated-small <= 2, and
     harmonized two-code sum);
   - Whole-household & same-visit scale context discrimination;
   - GSS ``e10`` / ``exp10`` / ``e9`` / ``agg7`` aggregate oracle reconciliation
     (verbatim unscaled vs hypothetical 1,000x rescaling);
   - Structural ``0`` cache-hash coupling proof via AST scan,
     ``_BUILD_TRANSFORMS`` non-registration, and deterministic 64-hex hash
     computation (no hardcoded hash digests).
2. Held-data L1 tests (``@pytest.mark.requires_s3``):
   - Pin exact GhanaLSS 2005-06 ``food_acquired`` counts, ``Quantity == Expenditure``
     parity, raw ``sec9b.dta`` trace, multi-visit trajectory statistics, GSS
     ``exp10`` / ``e10`` / ``e9`` / ``agg7`` verbatim reconciliation, and
     ``1998-99`` / ``2012-13`` cross-wave comparisons.
   - Aggregate counts and distributions only; zero household IDs emitted or pinned.
"""
from __future__ import annotations

import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry as R
from lsms_library import _ghanalss_2005_value_unit_audit as audit
from lsms_library.country import Wave
from lsms_library.paths import countries_root
from lsms_library.quantity_audit import audit_near_zero


# ---------------------------------------------------------------------------
# Helpers for synthetic offline frames
# ---------------------------------------------------------------------------

def _synthetic_food_acquired(
    *,
    inject_h1_mismatch: bool = False,
    include_produced: bool = True,
) -> pd.DataFrame:
    """Build a synthetic 2005-06 food_acquired frame with >= 35 rows per item cell."""
    rows = []
    # 35 ordinary Rice purchases in old GHC (p10 = 2,000)
    for k in range(35):
        amt = 2000.0 + 100.0 * (k % 10)
        rows.append(("2005-06", f"H{k:03d}", "Rice (local)", "Value", "purchased", 2, amt, amt, np.nan))
    # 35 ordinary Beef purchases in old GHC (p10 = 3,000)
    for k in range(35):
        amt = 3000.0 + 200.0 * (k % 10)
        rows.append(("2005-06", f"H{k:03d}", "Beef", "Value", "purchased", 3, amt, amt, np.nan))

    # 3 low-tail Value rows sitting >100x below cell p10
    if inject_h1_mismatch:
        # H1 bug: Quantity holds physical count (3), Expenditure holds GHC (3,000)
        rows.append(("2005-06", "H001", "Rice (local)", "Value", "purchased", 4, 3.0, 3000.0, np.nan))
    else:
        rows.append(("2005-06", "H001", "Rice (local)", "Value", "purchased", 4, 3.0, 3.0, np.nan))
    rows.append(("2005-06", "H002", "Beef", "Value", "purchased", 2, 20.0, 20.0, np.nan))
    rows.append(("2005-06", "H003", "Beef", "Value", "purchased", 11, 3.0, 3.0, np.nan))

    if include_produced:
        rows.append(("2005-06", "H001", "Rice (local)", "Kilogram", "produced", 2, 2.0, 4000.0, 2000.0))

    df = pd.DataFrame(
        rows,
        columns=["t", "i", "j", "u", "s", "visit", "Quantity", "Expenditure", "Price"],
    ).set_index(["t", "i", "j", "u", "s", "visit"])
    return df


def _synthetic_raw_sec9b() -> pd.DataFrame:
    """Build synthetic raw sec9b rows matching H001..H005 across visits 2..11."""
    vcols = list(audit.VISIT_COLUMNS)
    base = {c: 0.0 for c in vcols}

    records = []
    # H001 Rice (freqcd=4): ordinary 3,000 on visits 2,3,5,6; 3.0 on visit 4 (s9bq3) -> 1,000x
    r1 = dict(base, clust=9001, nh=1, i="H001", freqcd=4, j="Rice (local)")
    r1.update({"s9bq1": 3000.0, "s9bq2": 3000.0, "s9bq3": 3.0, "s9bq4": 3000.0, "s9bq5": 3000.0})
    records.append(r1)

    # H002 Beef (freqcd=20): single-visit-only 20.0 on visit 2 (s9bq1), but other items in GHC
    r2 = dict(base, clust=9001, nh=2, i="H002", freqcd=20, j="Beef")
    r2.update({"s9bq1": 20.0})
    records.append(r2)
    r2b = dict(base, clust=9001, nh=2, i="H002", freqcd=4, j="Rice (local)")
    r2b.update({"s9bq1": 4000.0, "s9bq2": 4000.0, "s9bq3": 4000.0})
    records.append(r2b)

    # H003 Beef (freqcd=20): repeated tiny values (3.0 on visits 10 and 11)
    r3 = dict(base, clust=9002, nh=3, i="H003", freqcd=20, j="Beef")
    r3.update({"s9bq9": 3.0, "s9bq10": 3.0})
    records.append(r3)
    r3b = dict(base, clust=9002, nh=3, i="H003", freqcd=4, j="Rice (local)")
    r3b.update({"s9bq1": 2500.0, "s9bq2": 2500.0, "s9bq10": 2500.0})
    records.append(r3b)

    # H004 Tobacco (freqcd=164): 3.0 on visit 5 (reconciles in e9, not e10)
    r4 = dict(base, clust=9003, nh=4, i="H004", freqcd=164, j="Tobacco")
    r4.update({"s9bq4": 3.0})
    records.append(r4)
    r4b = dict(base, clust=9003, nh=4, i="H004", freqcd=4, j="Rice (local)")
    r4b.update({"s9bq1": 5000.0, "s9bq4": 5000.0})
    records.append(r4b)

    # H005 Milk (powder): two freqcd codes (45, 46) each 2.0 on visit 2 -> harmonized sum 4.0
    r5a = dict(base, clust=9004, nh=5, i="H005", freqcd=45, j="Milk (powder)")
    r5a.update({"s9bq1": 2.0, "s9bq2": 200.0})  # 100x hundreds-dropped
    r5b = dict(base, clust=9004, nh=5, i="H005", freqcd=46, j="Milk (powder)")
    r5b.update({"s9bq1": 2.0, "s9bq2": 20000.0})  # 10,000x
    records.extend([r5a, r5b])

    return pd.DataFrame(records)


# ---------------------------------------------------------------------------
# Part A — Offline synthetic unit tests
# ---------------------------------------------------------------------------

class TestGH1533ValueUnitAuditSynthetic:
    def test_h1_parity_clean_vs_mismatch(self):
        clean = _synthetic_food_acquired(inject_h1_mismatch=False)
        before = clean.copy(deep=True)
        res_clean = audit.verify_value_unit_parity(clean)
        pd.testing.assert_frame_equal(clean, before)
        assert res_clean["n_value_rows"] == 73
        assert res_clean["all_purchased"] is True
        assert res_clean["n_quantity_expenditure_disagree"] == 0
        assert res_clean["max_abs_diff"] == 0.0
        assert res_clean["n_price_nonnull"] == 0
        assert res_clean["h1_wiring_bug_detected"] is False

        broken = _synthetic_food_acquired(inject_h1_mismatch=True)
        res_broken = audit.verify_value_unit_parity(broken)
        assert res_broken["n_quantity_expenditure_disagree"] == 1
        assert res_broken["max_abs_diff"] == pytest.approx(2997.0)
        assert res_broken["h1_wiring_bug_detected"] is True

    def test_extract_and_classify_multi_visit_trajectories(self):
        fa = _synthetic_food_acquired(inject_h1_mismatch=False)
        raw = _synthetic_raw_sec9b()

        flagged, reports = audit.extract_near_zero_value_rows(fa)
        assert len(reports) == 1
        assert len(flagged) == 3

        # Add H005 harmonized 4.0 row to exercise multi-freqcd trace
        extra = pd.DataFrame(
            [{"t": "2005-06", "i": "H005", "j": "Milk (powder)", "u": "Value",
              "s": "purchased", "visit": 2, "Quantity": 4.0, "Expenditure": 4.0, "Price": np.nan}]
        )
        flagged_plus = pd.concat([flagged, extra], ignore_index=True)

        traced = audit.classify_multi_visit_trajectories(flagged_plus, raw)
        # 3 one-to-one rows + 2 raw rows for H005 harmonized sum = 5 traced rows
        assert len(traced) == 5
        assert int(traced["exact_raw_match"].sum()) == 3

        by_key = traced.set_index(["i", "freqcd", "visit"])
        assert by_key.loc[("H001", 4, 4), "trajectory_class"] == "thousands_dropped_500_2000"
        assert by_key.loc[("H001", 4, 4), "other_over_flagged"] == pytest.approx(1000.0)
        assert by_key.loc[("H002", 20, 2), "trajectory_class"] == "single_visit_only"
        assert by_key.loc[("H003", 20, 11), "trajectory_class"] == "repeated_small_le_2"
        assert by_key.loc[("H005", 45, 2), "trajectory_class"] == "hundreds_dropped_50_200"
        assert by_key.loc[("H005", 46, 2), "trajectory_class"] == "ten_thousands_5000_20000"

    def test_household_scale_context_distinguishes_isolated_vs_whole_hh_redenomination(self):
        raw = _synthetic_raw_sec9b()
        flagged = pd.DataFrame([
            {"i": "H001", "j": "Rice (local)", "visit": 4, "Quantity": 3.0},
            {"i": "H002", "j": "Beef", "visit": 2, "Quantity": 20.0},
            {"i": "H003", "j": "Beef", "visit": 11, "Quantity": 3.0},
        ])
        traced = audit.classify_multi_visit_trajectories(flagged, raw)
        ctx = audit.summarize_household_scale_context(traced, raw)
        assert ctx["n_flagged_households"] == 3
        assert ctx["n_cells_whole_hh_small"] == 0
        assert ctx["hh_all_median_min"] >= 2500.0

        # Synthetic whole-household GHS redenomination control: all items <= 10
        redenom_raw = raw.copy()
        for col in audit.VISIT_COLUMNS:
            redenom_raw.loc[redenom_raw["i"] == "H002", col] = (
                redenom_raw.loc[redenom_raw["i"] == "H002", col] / 10000.0
            )
            # keep the flagged cell positive at 2.0
        redenom_raw.loc[(redenom_raw["i"] == "H002") & (redenom_raw["freqcd"] == 20), "s9bq1"] = 2.0
        traced_r = audit.classify_multi_visit_trajectories(
            pd.DataFrame([{"i": "H002", "j": "Beef", "visit": 2, "Quantity": 2.0}]),
            redenom_raw,
        )
        ctx_r = audit.summarize_household_scale_context(traced_r, redenom_raw)
        assert ctx_r["n_cells_whole_hh_small"] == 1

    def test_gss_aggregate_reconciliation_verbatim_and_rescaled_detection(self):
        raw = _synthetic_raw_sec9b()
        vcols = list(audit.VISIT_COLUMNS)
        raw_sums = raw[["clust", "nh", "freqcd"]].copy()
        raw_sums["sum_all10"] = raw[vcols].sum(axis=1)
        raw_sums["sum_v3_11"] = raw[vcols[1:]].sum(axis=1)

        # Build verbatim GSS e10/exp10 for non-tobacco (freqcd != 164) and e9 for tobacco
        food_rows = raw_sums.loc[raw_sums["freqcd"] != 164].copy()
        tob_rows = raw_sums.loc[raw_sums["freqcd"] == 164].copy()

        exp10 = food_rows[["clust", "nh", "freqcd"]].copy()
        exp10["foodexp"] = food_rows["sum_v3_11"] * audit.GSS_EXP10_DEATON_FACTOR

        e10 = food_rows[["clust", "nh", "freqcd"]].copy()
        e10["foodexp"] = food_rows["sum_all10"] * audit.GSS_E10_ANNUAL_FACTOR
        e10["foodexpd"] = food_rows["sum_v3_11"] * audit.GSS_EXP10_DEATON_FACTOR

        e9 = tob_rows[["clust", "nh", "freqcd"]].copy()
        e9["dayexp"] = tob_rows["sum_all10"] * audit.GSS_E9_ANNUAL_FACTOR
        e9["dayexpd"] = tob_rows["sum_v3_11"] * audit.GSS_EXP10_DEATON_FACTOR

        agg7 = pd.DataFrame({
            "clust": [9001, 9002, 9003],
            "nh": [1, 3, 4],
            "expfood": [1_000_000.0, 2_000_000.0, 1_500_000.0],
            "expfoodc": [944_428.86, 1_888_857.72, 1_416_643.29],
        })

        flagged_keys = pd.DataFrame([
            {"clust": 9001, "nh": 1, "freqcd": 4},
            {"clust": 9001, "nh": 2, "freqcd": 20},  # visit-2-only tiny sum = 20 -> exp10 = 0
            {"clust": 9002, "nh": 3, "freqcd": 20},  # visits 10+11 tiny sum = 6 -> exp10 = 87.6
            {"clust": 9003, "nh": 4, "freqcd": 164},  # tobacco -> e9
        ])

        rec = audit.reconcile_with_gss_aggregates(
            raw, flagged_keys, exp10, e10, e9=e9, agg7=agg7
        )
        assert rec["n_flagged_item_records"] == 4
        assert rec["n_flagged_matched_e10"] == 3
        assert rec["n_flagged_e10_verbatim"] == 3
        assert rec["n_flagged_matched_e9"] == 1
        assert rec["n_flagged_e9_verbatim"] == 1
        assert rec["n_flagged_total_reconciled"] == 4
        assert rec["n_flagged_total_verbatim"] == 4
        assert rec["n_flagged_rescaled_by_gss"] == 0
        assert rec["n_small_sum_exp10_zero_v2_only"] == 1
        assert rec["n_small_sum_exp10_deaton_verbatim"] == 1
        assert rec["agg7"]["uniform_scalar_factor"] is True

        # Hypothetical 1,000x GSS rescaling is detected loudly
        e10_scaled = e10.copy()
        e10_scaled.loc[(e10_scaled["clust"] == 9002) & (e10_scaled["freqcd"] == 20), "foodexp"] *= 1000.0
        rec_scaled = audit.reconcile_with_gss_aggregates(
            raw, flagged_keys, exp10, e10_scaled, e9=e9, agg7=agg7
        )
        assert rec_scaled["n_flagged_rescaled_by_gss"] == 1

    def test_hypothesis_discrimination_verdicts(self):
        fa = _synthetic_food_acquired(inject_h1_mismatch=False)
        raw = _synthetic_raw_sec9b()
        parity = audit.verify_value_unit_parity(fa)
        flagged, _ = audit.extract_near_zero_value_rows(fa)
        traced = audit.classify_multi_visit_trajectories(flagged, raw)
        ctx = audit.summarize_household_scale_context(traced, raw)
        dummy_oracle = {"n_flagged_rescaled_by_gss": 0}
        verdict = audit.discriminate_hypotheses(parity, traced, ctx, dummy_oracle)
        assert verdict["h1_library_wiring"] == "refuted"
        assert verdict["h2_post2007_ghs_redenomination"] == "refuted"
        assert verdict["h2_raw_thousands_truncation"] == "primary_confirmed_multi_visit"
        assert verdict["h3_count_or_code_bleed"] == "unresolvable_subset_without_paper_forms"
        assert verdict["policy_tier"] == "tier_c_preserve_raw_source"

        # If H1 bug is injected, policy switches to tier_b_library_fix
        parity_bad = audit.verify_value_unit_parity(_synthetic_food_acquired(inject_h1_mismatch=True))
        verdict_bad = audit.discriminate_hypotheses(parity_bad, traced, ctx, dummy_oracle)
        assert verdict_bad["h1_library_wiring"] == "confirmed_library_wiring_bug"
        assert verdict_bad["policy_tier"] == "tier_b_library_fix"


# ---------------------------------------------------------------------------
# Part B — Structural zero cache-hash coupling proof (no hardcoded digests!)
# ---------------------------------------------------------------------------

class TestGH1533ZeroCacheHashCoupling:
    def test_audit_module_not_imported_by_library_or_ghanalss_builders(self):
        pkg_root = Path(ll.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        mod_name = "_ghanalss_2005_value_unit_audit"

        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.resolve() == audit_path:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(mod_name in alias.name for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    if (node.module and mod_name in node.module) or any(
                        mod_name in alias.name for alias in node.names
                    ):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected builder/library import of audit module: {importers}"

    def test_audit_module_not_registered_in_build_transforms(self):
        for qname, (fn, _tables) in R._BUILD_TRANSFORMS.items():
            assert "_ghanalss_2005_value_unit_audit" not in qname
            assert getattr(fn, "__module__", "") != audit.__name__

    def test_ghanalss_food_acquired_hashes_are_deterministic_64_hex(self):
        c = ll.Country("GhanaLSS")
        w05 = Wave("2005-06", "2005-06", c)
        h_country_1 = c._table_cache_hash("food_acquired", ["2005-06"])
        h_country_2 = c._table_cache_hash("food_acquired", ["2005-06"])
        h_wave_1 = w05._input_hash("food_acquired")
        h_wave_2 = w05._input_hash("food_acquired")

        for h in (h_country_1, h_wave_1):
            assert isinstance(h, str) and len(h) == 64
            assert all(ch in "0123456789abcdef" for ch in h)
        assert h_country_1 == h_country_2
        assert h_wave_1 == h_wave_2


# ---------------------------------------------------------------------------
# Part C — Held-data L1 verification tests (requires_s3)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
class TestGH1533GhanaLSSHeldDataL1:
    def test_2005_06_full_audit_and_gss_oracle_reconciliation(self):
        c = ll.Country("GhanaLSS")
        fa05 = Wave("2005-06", "2005-06", c).food_acquired()
        res = audit.run_ghanalss_2005_value_unit_audit(fa05)

        # H1 refuted: 100% of u='Value' rows are purchased with Quantity == Expenditure
        parity = res["parity"]
        assert parity["n_total_rows"] == 1_136_888
        assert parity["n_value_rows"] == 966_597
        assert parity["s_counts"] == {"purchased": 966_597}
        assert parity["n_quantity_expenditure_disagree"] == 0
        assert parity["max_abs_diff"] == 0.0
        assert parity["h1_wiring_bug_detected"] is False

        # Exact GH #1493 / #1533 low-tail reproduction
        assert res["n_flagged_served_rows"] == 413
        assert res["flagged_value_min"] == 1.0
        assert res["flagged_value_median"] == 3.0
        assert res["flagged_value_max"] == 60.0
        assert len(res["reports"]) == 1
        offenders = res["reports"][0]["offenders"]
        assert len(offenders) == 413
        assert all(o["u"] == "Value" and o["rung"] == "t,u,j" for o in offenders)
        assert float(np.median([o["reference"] for o in offenders])) == 2000.0

        # Exact raw sec9b.dta trace: 414 raw cells -> 413 served rows
        # (412 exact 1:1 + 1 Milk (powder) visit-2 sum of freqcd 45=2 + 46=2 -> 4)
        assert res["n_traced_raw_cells"] == 414
        assert res["n_exact_raw_matches"] == 412
        assert res["visit_counts_raw"][2] == 109
        assert res["visit_counts_raw"][11] == 85

        # Whole-household scale refutes post-2007 GHS redenomination
        ctx = res["hh_context"]
        assert ctx["n_flagged_households"] == 335
        assert ctx["n_cells_whole_hh_small"] == 0
        assert ctx["hh_all_median_min"] >= 1000.0

        # Multi-visit trajectory confirms ~1,000x trailing-zero truncation
        verdict = res["verdict"]
        assert verdict["n_multi_visit_cells"] == 165
        assert verdict["multi_visit_median_ratio"] == pytest.approx(1000.0)
        assert verdict["trajectory_counts"]["thousands_dropped_500_2000"] == 99
        assert verdict["trajectory_counts"]["repeated_small_le_2"] == 25
        assert verdict["trajectory_counts"]["single_visit_only"] == 249
        assert verdict["h1_library_wiring"] == "refuted"
        assert verdict["h2_post2007_ghs_redenomination"] == "refuted"
        assert verdict["h2_raw_thousands_truncation"] == "primary_confirmed_multi_visit"
        assert verdict["h3_count_or_code_bleed"] == "unresolvable_subset_without_paper_forms"
        assert verdict["policy_tier"] == "tier_c_preserve_raw_source"

        # GSS official oracle: 394/394 (384 e10 + 10 tobacco e9) reconciled verbatim, 0 rescaled
        oracle = res["gss_oracle"]
        assert oracle["n_global_matched_e10"] == 233_814
        assert oracle["n_global_e10_formula_match"] == 233_814
        assert oracle["n_flagged_item_records"] == 394
        assert oracle["n_flagged_matched_e10"] == 384
        assert oracle["n_flagged_e10_verbatim"] == 384
        assert oracle["n_flagged_matched_e9"] == 10
        assert oracle["n_flagged_e9_verbatim"] == 10
        assert oracle["n_flagged_total_reconciled"] == 394
        assert oracle["n_flagged_total_verbatim"] == 394
        assert oracle["n_flagged_rescaled_by_gss"] == 0
        assert oracle["n_small_sum_matched_e10"] == 248
        assert oracle["n_small_sum_e10_verbatim"] == 248
        assert oracle["n_small_sum_exp10_zero_v2_only"] == 83
        assert oracle["n_small_sum_exp10_deaton_verbatim"] == 165
        assert oracle["agg7"]["n_households"] == 8687
        assert oracle["agg7"]["uniform_scalar_factor"] is True

    def test_cross_wave_1998_99_and_2012_13_value_unit_comparison(self):
        c = ll.Country("GhanaLSS")

        # 1998-99 (GLSS4, old GHC): same Value parity, smaller low-tail count (66)
        fa98 = Wave("1998-99", "1998-99", c).food_acquired()
        p98 = audit.verify_value_unit_parity(fa98)
        assert p98["n_value_rows"] == 561_732
        assert p98["n_quantity_expenditure_disagree"] == 0
        assert p98["all_purchased"] is True
        reps98 = audit_near_zero(fa98, "Quantity", country="GhanaLSS", table="food_acquired")
        assert len(reps98) == 1
        off98 = reps98[0]["offenders"]
        assert len(off98) == 66
        assert all(o["u"] == "Value" for o in off98)
        assert float(np.median([o["value"] for o in off98])) == 1.0

        # 2012-13 (GLSS6, post-redenomination GHS): same Value parity, only 1 near-zero row (0.01 GHS)
        fa12 = Wave("2012-13", "2012-13", c).food_acquired()
        p12 = audit.verify_value_unit_parity(fa12)
        assert p12["n_value_rows"] == 1_511_750
        assert p12["n_quantity_expenditure_disagree"] == 0
        assert p12["all_purchased"] is True
        reps12 = audit_near_zero(fa12, "Quantity", country="GhanaLSS", table="food_acquired")
        assert len(reps12) == 1
        off12 = reps12[0]["offenders"]
        assert len(off12) == 1
        assert off12[0]["u"] == "Value"
        assert off12[0]["value"] == pytest.approx(0.01, rel=1e-4)

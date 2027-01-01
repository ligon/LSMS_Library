"""Tests for GH #1073: GhanaLSS Egg units diagnostic & no_kg_factor policy comparison.

Three tiers:
  1. Synthetic & config-only offline unit tests (always run):
     - Synthetic multi-wave ``food_acquired`` frame with both broken produced
       ``Kg`` baseline (1 egg = 1 kg) and broken purchased ``Milliliter``/``Gram``
       baseline (1 egg = 1 g), plus non-``Egg`` items sharing ``All``/``Bowl``/``Kg``.
     - Verifies ``build_egg_unit_census``, ``audit_all_unit_pricing``,
       ``apply_no_kg_declaration`` against direct ``food_kg_factors``
       (source, factor, four ``attrs`` records), the derived rows against
       ``food_quantities_from_acquired`` / ``food_prices_from_acquired``,
       exact zero non-``Egg`` ``u``-pooled spillover, and input non-mutation.
     - Verifies config-only ``inspect_ghanalss_egg_native_labels`` and
       unmodified ``GhanaLSS/_/no_kg_factor.yml``.
  2. Build-closure check (always run):
     - AST scan of ``lsms_library/`` for imports of the audit module.
     - Full ``_build_registry._BUILD_TRANSFORMS`` / ``_closure_parts`` unpack
       confirming zero build-closure registration or reference.
     - Deterministic 64-hex ``Country._table_cache_hash`` and per-wave
       ``Wave._input_hash`` checks (zero hardcoded hash strings).
  3. Held-data assertions (``@pytest.mark.requires_s3``):
     - Module-scoped fixture loads ``Country('GhanaLSS').food_acquired()`` ONCE
       and pins the complete per-unit ``Egg`` census, ``Kg`` & ``Milliliter``/
       ``Gram`` baseline anomalies, ``u='All'`` audit, exact policy deltas across
       ``baseline`` / ``option_i`` / ``option_ii`` / ``option_ii_b`` /
       ``option_iii``, ``Crate`` / ``Bowl`` / ``American Tin`` (Olonka) / metric
       ``Kg`` distinctions, ``nutrition`` deltas, and zero non-``Egg`` spillover.
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path
import re
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry
from lsms_library import _ghanalss_egg_units_nokg_audit as audit
from lsms_library.transformations import (
    food_kg_factors,
    food_prices_from_acquired,
    food_quantities_from_acquired,
)


# ---------------------------------------------------------------------------
# Tier 1: Synthetic & config-only offline unit tests
# ---------------------------------------------------------------------------

def _synthetic_egg_frame() -> pd.DataFrame:
    """Two-wave synthetic frame mirroring GhanaLSS's dual broken Egg baselines.

    - Wave ``2005-06`` (produced): ``Egg`` ``Kg`` rows priced at 1,000 (= 1 egg),
      giving ``Egg`` ``All``, ``Nut``, ``Finger``, ``Stick``, ``Barrel`` ~1.0 kg,
      ``Bunch`` 2.0 kg, and ``Tuber`` 0.5 kg on ``item_unit_nonpurchase``.
    - Wave ``2016-17`` (purchased): ``Egg`` ``Milliliter`` (0.60) and ``Gram``
      (0.50) dominate purchased metric rows, putting the purchased baseline at
      500/kg so ``Single``, ``Crate``, ``Heap``, ``Satchet`` get tiny ``item_unit``
      factors; ``Bowl`` and ``American Tin`` fall to cross-item ``unit`` from
      ``Pepper``/``Cassava``.
    """
    rows: list[tuple[object, ...]] = []

    def add(t: str, i: str, j: str, u: str, s: str, visit: int, qty: float, exp: float, prc: float = np.nan) -> None:
        rows.append((t, i, j, u, s, visit, qty, exp, prc))

    # --- 2005-06 produced Egg (broken 1,000/kg baseline) ---
    for h in range(1, 13):
        hid = f"h{h:02d}"
        add("2005-06", hid, "Egg", "Kg", "produced", 2, 2.0, 2000.0, 1000.0)
        add("2005-06", hid, "Egg", "Single", "produced", 2, 3.0, 3000.0, 1000.0)
        add("2005-06", hid, "Egg", "All", "produced", 2, 4.0, 4000.0, 1000.0)
        add("2005-06", hid, "Egg", "Nut", "produced", 2, 2.0, 2000.0, 1000.0)
        add("2005-06", hid, "Egg", "Finger", "produced", 2, 2.0, 2000.0, 1000.0)
        add("2005-06", hid, "Egg", "Stick", "produced", 2, 1.0, 1000.0, 1000.0)
        add("2005-06", hid, "Egg", "Barrel", "produced", 2, 1.0, 1000.0, 1000.0)
        add("2005-06", hid, "Egg", "Bunch", "produced", 2, 1.0, 2000.0, 2000.0)
        add("2005-06", hid, "Egg", "Tuber", "produced", 2, 2.0, 1000.0, 500.0)
        # Non-Egg produced items sharing All and Kg
        add("2005-06", hid, "Cassava", "Kg", "produced", 2, 2.0, 4000.0, 2000.0)
        add("2005-06", hid, "Cassava", "All", "produced", 2, 3.0, 3000.0, 1000.0)

    # --- 2016-17 purchased Egg (broken 500/kg Milliliter+Gram baseline) ---
    for h in range(1, 13):
        hid = f"p{h:02d}"
        add("2016-17", hid, "Egg", "Milliliter", "purchased", 2, 4.0, 2.4, np.nan)
        add("2016-17", hid, "Egg", "Gram", "purchased", 2, 2.0, 1.0, np.nan)
        add("2016-17", hid, "Egg", "Single", "purchased", 2, 5.0, 3.0, np.nan)
        add("2016-17", hid, "Egg", "Crate", "purchased", 2, 1.0, 15.0, np.nan)
        add("2016-17", hid, "Egg", "Heap", "purchased", 2, 2.0, 5.0, np.nan)
        add("2016-17", hid, "Egg", "Satchet", "purchased", 2, 2.0, 1.4, np.nan)
        add("2016-17", hid, "Egg", "Other Unit", "purchased", 2, 2.0, 1.2, np.nan)
        # Non-Egg purchased items anchoring cross-item Bowl and American Tin
        add("2016-17", hid, "Pepper", "Kg", "purchased", 2, 1.0, 10.0, np.nan)
        add("2016-17", hid, "Pepper", "Bowl", "purchased", 2, 1.0, 5.0, np.nan)
        add("2016-17", hid, "Pepper", "American Tin", "purchased", 2, 1.0, 4.0, np.nan)
        add("2016-17", hid, "Pepper", "Single", "purchased", 2, 1.0, 1.0, np.nan)

    # Sparse Egg container rows (below item floor -> cross-item `unit` rung)
    add("2016-17", "p01", "Egg", "Bowl", "purchased", 3, 2.0, 4.0, np.nan)
    add("2016-17", "p02", "Egg", "American Tin", "purchased", 3, 2.0, 1.0, np.nan)
    # One purchased Kg row & Value row on Egg
    add("2016-17", "p01", "Egg", "Kg", "purchased", 4, 1.0, 15.5, np.nan)
    add("2005-06", "h01", "Egg", "Value", "purchased", 2, 3000.0, 3000.0, np.nan)

    df = pd.DataFrame(
        rows,
        columns=["t", "i", "j", "u", "s", "visit", "Quantity", "Expenditure", "Price"],
    )
    return df.set_index(["t", "i", "j", "u", "s", "visit"])


class TestSyntheticGH1073Audit:
    def test_postmask_matches_direct_food_kg_factors_and_zero_spillover(self):
        fa = _synthetic_egg_frame()
        before = fa.copy(deep=True)

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kgf_unmasked = food_kg_factors(fa, no_kg=None)

        specs = audit.policy_no_kg_specs()
        for opt_name, no_kg_spec in specs.items():
            kgf_post = audit.apply_no_kg_declaration(fa, kgf_unmasked, no_kg_spec)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                kgf_direct = food_kg_factors(fa, no_kg=no_kg_spec or None)

            assert np.array_equal(
                kgf_post["KgFactorSource"].astype(str).to_numpy(),
                kgf_direct["KgFactorSource"].astype(str).to_numpy(),
            ), opt_name
            assert np.array_equal(
                kgf_post["kg_per_unit"].to_numpy(dtype=float),
                kgf_direct["kg_per_unit"].to_numpy(dtype=float),
                equal_nan=True,
            ), opt_name
            assert kgf_post.attrs["kg_factor_sources"] == kgf_direct.attrs["kg_factor_sources"], opt_name
            assert kgf_post.attrs["kg_factor_declared_none"] == kgf_direct.attrs["kg_factor_declared_none"], opt_name
            assert kgf_post.attrs["kg_factor_catch_all"] == kgf_direct.attrs["kg_factor_catch_all"], opt_name
            assert kgf_post.attrs["kg_factor_wave_spread"] == kgf_direct.attrs["kg_factor_wave_spread"], opt_name

            # The post-mask carries no record it did not recompute
            assert set(kgf_post.attrs) == {
                "kg_factor_sources", "kg_factor_declared_none",
                "kg_factor_catch_all", "kg_factor_wave_spread",
            }

            # Derived rows equal the core transforms' (attrs are not compared)
            fq_fast = audit._derive_food_quantities_kgs_from_kgf(fa, kgf_post)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                fq_real = food_quantities_from_acquired(fa, units="kgs", no_kg=no_kg_spec or None)
            pd.testing.assert_frame_equal(fq_fast, fq_real)

            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                fp_kv_fast = audit._derive_food_prices_kg_from_kgf(fa, kgf_post, "kgvalue")
                fp_kv_real = food_prices_from_acquired(fa, units="kgvalue", no_kg=no_kg_spec or None)
            pd.testing.assert_frame_equal(fp_kv_fast, fp_kv_real)

            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                fp_kp_fast = audit._derive_food_prices_kg_from_kgf(fa, kgf_post, "kgprice")
                fp_kp_real = food_prices_from_acquired(fa, units="kgprice", no_kg=no_kg_spec or None)
            pd.testing.assert_frame_equal(fp_kp_fast, fp_kp_real)

        pd.testing.assert_frame_equal(fa, before, check_exact=True)

    def test_census_all_audit_and_policy_comparison_on_synthetic(self):
        fa = _synthetic_egg_frame()
        before = fa.copy(deep=True)

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kgf_unmasked = food_kg_factors(fa, no_kg=None)
        specs = audit.policy_no_kg_specs()
        kgf_base = audit.apply_no_kg_declaration(fa, kgf_unmasked, specs["baseline"])

        census = audit.build_egg_unit_census(fa, kgf_unmasked, kgf_base)
        assert census.summary["kg_rows_total"] == 13
        assert census.summary["kg_rows_produced"] == 12
        assert census.summary["kg_rows_purchased"] == 1
        assert census.summary["purchased_2016_ml_gram_rows"] == 24
        assert census.summary["purchased_2016_implied_baseline_ghs_per_kg"] == pytest.approx(500.0)

        # Produced 2005-06 Kg prices at exact 1.0x Single
        kg05 = census.kg_row_breakdown.loc[
            (census.kg_row_breakdown["t"] == "2005-06") & (census.kg_row_breakdown["s"] == "produced")
        ].iloc[0]
        assert float(kg05["uv_over_single"]) == pytest.approx(1.0)
        assert float(kg05["share_within_2x_single"]) == pytest.approx(1.0)

        # All-unit audit: Egg All prices at 1.0x Single; 2016-17 has no All
        all_res = audit.audit_all_unit_pricing(fa, kgf_base)
        assert all_res.summary["has_all_in_2016_17"] is False
        assert all_res.summary["egg_all_rows"] == 12
        egg_all_row = all_res.top_items_comparison.loc[all_res.top_items_comparison["j"] == "Egg"].iloc[0]
        assert float(egg_all_row["ratio_2005_all_over_single"]) == pytest.approx(1.0)

        # Policy simulation
        pol = audit.simulate_no_kg_policies(
            fa, kgf_unmasked, include_nutrition=True, verify_direct_options=("baseline", "option_i"),
        )
        assert pol.summary["all_options_zero_non_egg_spillover"] is True
        assert pol.summary["option_iii_identical_to_baseline"] is True

        pt = pol.policy_summary.set_index("option")
        # Option (i) preserves ONLY metric rows (Kg + Milliliter + Gram)
        assert pt.loc["option_i", "egg_kg"] == pytest.approx(census.summary["metric_total_kg"])
        # Strict monotone reduction: baseline == option_iii > option_ii > option_ii_b > option_i
        assert pt.loc["baseline", "egg_kg"] == pytest.approx(pt.loc["option_iii", "egg_kg"])
        assert pt.loc["baseline", "egg_kg"] > pt.loc["option_ii", "egg_kg"]
        assert pt.loc["option_ii", "egg_kg"] > pt.loc["option_ii_b", "egg_kg"]
        assert pt.loc["option_ii_b", "egg_kg"] > pt.loc["option_i", "egg_kg"]

        # Residual table separates metric Kg from Bowl / American Tin / Heap / Satchet / Tuber
        res = pol.residual_units_opt_ii_vs_opt_i
        non_metric = set(res.loc[~res["is_metric"], "u"])
        assert {"Bowl", "American Tin", "Heap", "Satchet", "Tuber"} <= non_metric
        assert "Crate" not in set(res["u"])  # already declared in baseline!
        assert "Kg" in set(res.loc[res["is_metric"], "u"])

        # Nutrition drops 'all' up front, so option_i still reduces egg_kg vs current
        nt = pol.nutrition_summary.set_index("option")
        assert nt.loc["option_i", "egg_kg"] < nt.loc["baseline", "egg_kg"]
        assert nt.loc["option_i", "egg_kg"] == pytest.approx(census.summary["metric_total_kg"])

        pd.testing.assert_frame_equal(fa, before, check_exact=True)

    def test_no_expenditure_total_across_the_redenomination(self):
        """One unit in old and new cedis: totals by wave only, never one sum."""
        fa = _synthetic_egg_frame()  # Single and Kg occur in 2005-06 and in 2016-17
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kgf = food_kg_factors(fa, no_kg=None)
        census = audit.build_egg_unit_census(fa, kgf, kgf)
        assert census.by_unit.set_index("u").loc["Single", "waves"] == "2005-06,2016-17"
        assert not any("exp" in c for c in census.by_unit.columns)
        by_wave = census.by_wave_source_unit.set_index(["t", "s", "u"])["exp_sum"]
        assert by_wave[("2005-06", "produced", "Single")] == pytest.approx(36_000)
        assert by_wave[("2016-17", "purchased", "Single")] == pytest.approx(36)

    def test_missing_price_and_misaligned_factors_are_refused_not_zero(self):
        fa = _synthetic_egg_frame()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kgf = food_kg_factors(fa, no_kg=None)
        no_price = fa.drop(columns="Price")
        with pytest.raises(ValueError, match="Price"):
            audit._derive_food_prices_kg_from_kgf(no_price, kgf, "kgprice")
        pol = audit.simulate_no_kg_policies(no_price, kgf, include_nutrition=False)
        assert pol.policy_summary[["fp_kgprice_rows", "fp_unitprice_rows"]].isna().all(axis=None)
        with pytest.raises(ValueError, match="index"):
            audit.apply_no_kg_declaration(fa, kgf.iloc[::-1], None)

    def test_other_items_declarations_survive_in_every_option(self):
        specs = audit.policy_no_kg_specs([("Egg", "Single"), ("Pepper", "Bowl")])
        for name in ("baseline", "option_iii", "option_ii", "option_ii_b", "option_i"):
            assert ("Pepper", "Bowl") in specs[name], name

    def test_nutrition_quantities_match_the_shipped_helper(self):
        """``baseline`` is what ``nutrition.py`` does now; ``unmasked`` is not (GH #1072)."""
        path = Path(audit.__file__).parent / "countries" / "GhanaLSS" / "_" / "nutrition.py"
        spec = importlib.util.spec_from_file_location("gh1073_ghanalss_nutrition", path)
        nutrition = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(nutrition)
        assert audit.NON_PHYSICAL_UNITS_NUTRITION == frozenset(nutrition.NON_PHYSICAL_UNITS)

        fa = _synthetic_egg_frame()
        specs = audit.policy_no_kg_specs()
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            shipped = nutrition._quantities_from_acquired(fa, no_kg=specs["baseline"])
            pol = audit.simulate_no_kg_policies(fa, food_kg_factors(fa, no_kg=None))
        egg = shipped[shipped.index.get_level_values("j") == "Egg"]
        nt = pol.nutrition_summary.set_index("label")
        assert nt.loc["nutrition_current", "egg_kg"] == pytest.approx(egg.sum())
        assert nt.loc["nutrition_current", "egg_cells"] == len(egg)
        assert nt.loc["nutrition_before_gh1072_no_declaration", "egg_kg"] != pytest.approx(egg.sum())

    def test_config_native_labels_and_unmodified_no_kg_yml(self):
        native = audit.inspect_ghanalss_egg_native_labels()
        egg_waves = sorted(native.loc[native["Preferred Label"] == "Egg", "t"].unique())
        assert egg_waves == [
            "1987-88", "1988-89", "1991-92", "1998-99", "2005-06", "2012-13", "2016-17",
        ]
        other_waves = sorted(native.loc[native["Preferred Label"] == "Other Eggs", "t"].unique())
        assert other_waves == ["1991-92", "1998-99"]

        cfg = audit.read_ghanalss_no_kg_yml()
        entry = cfg["egg_entry"]
        assert entry is not None
        assert tuple(entry["units"]) == audit.BASELINE_EGG_UNITS


# ---------------------------------------------------------------------------
# Tier 2: Build-closure check (offline)
# ---------------------------------------------------------------------------

class TestBuildClosureIsolationGH1073:
    def test_audit_module_not_imported_by_library_or_builders(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_ghanalss_egg_units_nokg_audit"
        importers: list[str] = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    if any(target in alias.name for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Build/library modules must not import {target}: {importers}"

    def test_build_transforms_closure_and_deterministic_64hex_hashes(self):
        import lsms_library as ll

        target = "_ghanalss_egg_units_nokg_audit"
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            assert target not in name
            assert target not in (getattr(fn, "__module__", "") or ""), name
            assert not any(target in str(p) for p in parts), name

        gh = ll.Country("GhanaLSS")
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        country_h1 = gh._table_cache_hash("food_acquired", gh.waves)
        country_h2 = gh._table_cache_hash("food_acquired", gh.waves)
        assert hex64.match(country_h1), country_h1
        assert country_h1 == country_h2

        for wave in gh.waves:
            w_h1 = gh[wave]._input_hash("food_acquired")
            w_h2 = gh[wave]._input_hash("food_acquired")
            assert hex64.match(w_h1), (wave, w_h1)
            assert w_h1 == w_h2


# ---------------------------------------------------------------------------
# Tier 3: Held-data assertions (module-scoped single load of GhanaLSS fa)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def ghanalss_audit_report() -> audit.GhanaEggAuditReport:
    return audit.run_ghanalss_egg_audit(
        include_nutrition=True,
        verify_direct_options=("baseline", "option_i"),
    )


@pytest.mark.requires_s3
# nightly: egg census and counterfactual policy options from _ghanalss_egg_units_nokg_audit, which
# TestBuildClosureIsolationGH1073 proves is off the build path. Per pull request the synthetic
# tier above runs the same audit code, test_gh1509_data_pins pins GhanaLSS kilograms and rung
# counts, and test_gh1042_missing_unit_spellings the egg no_kg declaration. The module fixture
# takes 550-875 s on a cluster node, so it has a limit of its own.
@pytest.mark.nightly
@pytest.mark.timeout(1800)
class TestGhanaLSSHeldGH1073:
    def test_egg_census_and_dual_broken_metric_baselines(
        self, ghanalss_audit_report: audit.GhanaEggAuditReport,
    ):
        census = ghanalss_audit_report.egg_census
        s = census.summary

        assert s["total_egg_rows"] == 82_745
        assert s["distinct_waves"] == [
            "1987-88", "1988-89", "1991-92", "1998-99", "2005-06", "2012-13", "2016-17",
        ]
        assert s["distinct_units"] == 40
        assert s["other_eggs_rows"] == 284
        assert s["other_eggs_units"] == ["Value"]

        # Metric Egg rows: 344 rows totaling 537.28 kg (Kg 288 / 518.70 kg)
        assert s["metric_units"] == ["Gram", "Kg", "Liter", "Milliliter", "Pound"]
        assert s["metric_total_rows"] == 344
        assert s["metric_total_kg"] == pytest.approx(537.2811, abs=1e-2)
        assert s["kg_rows_total"] == 288
        assert s["kg_rows_produced"] == 286
        assert s["kg_rows_purchased"] == 2
        assert s["kg_total_kg"] == pytest.approx(518.70, abs=1e-2)
        assert s["kg_produced_kg"] == pytest.approx(517.70, abs=1e-2)
        assert s["kg_purchased_kg"] == pytest.approx(1.00, abs=1e-6)

        # Produced Kg rows price at exact 1.00x Single in 2005-06 & 2012-13
        kg_bd = census.kg_row_breakdown.set_index(["t", "s"])
        assert int(kg_bd.loc[("1991-92", "produced"), "rows"]) == 60
        assert int(kg_bd.loc[("1991-92", "produced"), "qty_pos_rows"]) == 5
        assert float(kg_bd.loc[("1991-92", "produced"), "qty_sum_kg"]) == pytest.approx(7.0)
        assert int(kg_bd.loc[("1998-99", "produced"), "rows"]) == 2
        assert float(kg_bd.loc[("1998-99", "produced"), "median_uv"]) == pytest.approx(250.0)
        assert int(kg_bd.loc[("2005-06", "produced"), "rows"]) == 13
        assert float(kg_bd.loc[("2005-06", "produced"), "uv_over_single"]) == pytest.approx(1.0)
        assert int(kg_bd.loc[("2012-13", "produced"), "rows"]) == 211
        assert float(kg_bd.loc[("2012-13", "produced"), "uv_over_single"]) == pytest.approx(1.0, abs=1e-4)
        assert float(kg_bd.loc[("2012-13", "produced"), "uv_over_crate"]) == pytest.approx(0.4 / 3.25, abs=1e-3)
        assert int(kg_bd.loc[("2012-13", "produced"), "priced_within_2x_single"]) == 144

        # 2016-17 purchased metric baseline: 38/44 rows are Milliliter+Gram -> 500 GHS/kg
        assert float(kg_bd.loc[("2016-17", "purchased"), "median_uv"]) == pytest.approx(15.5)
        assert float(kg_bd.loc[("2016-17", "purchased"), "uv_over_crate"]) == pytest.approx(15.5 / 15.0, abs=1e-3)
        assert s["purchased_2016_metric_rows"] == 44
        assert s["purchased_2016_ml_gram_rows"] == 38
        assert s["purchased_2016_implied_baseline_ghs_per_kg"] == pytest.approx(500.0, abs=1.0)

        # Pin the 6 units named in GH #1073 on item_unit_nonpurchase
        by_u = census.by_unit.set_index("u")
        expected_1073 = {
            "All": (12_928, 1.0, 23_584.02),
            "Nut": (146, 1.0, 493.00),
            "Finger": (141, 1.0, 479.00),
            "Bunch": (13, 2.0, 154.00),
            "Stick": (41, 1.0, 141.00),
            "Barrel": (14, 1.0, 41.00),
        }
        for unit, (n_rows, factor, kg_sum) in expected_1073.items():
            assert int(by_u.loc[unit, "rows"]) == n_rows, unit
            assert by_u.loc[unit, "baseline_source"] == "item_unit_nonpurchase", unit
            assert float(by_u.loc[unit, "baseline_kg_factor"]) == pytest.approx(factor, abs=1e-6), unit
            assert float(by_u.loc[unit, "baseline_served_kg"]) == pytest.approx(kg_sum, abs=1e-2), unit

        # Additional item-rung units not named in #1073
        assert int(by_u.loc["Tuber", "rows"]) == 6
        assert by_u.loc["Tuber", "baseline_source"] == "item_unit_nonpurchase"
        assert float(by_u.loc["Tuber", "baseline_served_kg"]) == pytest.approx(6.50, abs=1e-2)
        assert int(by_u.loc["Heap", "rows"]) == 153
        assert by_u.loc["Heap", "baseline_source"] == "item_unit"
        assert float(by_u.loc["Heap", "baseline_kg_factor"]) == pytest.approx(0.0050, abs=1e-4)
        assert int(by_u.loc["Satchet", "rows"]) == 11
        assert by_u.loc["Satchet", "baseline_source"] == "item_unit"
        assert float(by_u.loc["Satchet", "baseline_kg_factor"]) == pytest.approx(0.0014, abs=1e-4)

    def test_all_priced_like_one_egg(
        self, ghanalss_audit_report: audit.GhanaEggAuditReport,
    ):
        a = ghanalss_audit_report.all_unit_audit
        s = a.summary

        assert s["total_all_rows"] == 149_260  # #2793 restores 18 (was 149_242)
        assert s["waves_with_all"] == ["1991-92", "1998-99", "2005-06", "2012-13"]
        assert s["sources_with_all"] == ["produced"]
        assert s["has_all_in_2016_17"] is False
        assert s["egg_all_rows"] == 12_928
        assert s["egg_all_baseline_kg"] == pytest.approx(23_584.02, abs=1e-2)
        assert s["total_all_baseline_kg"] == pytest.approx(226_639.72, abs=0.5)
        assert s["nutrition_non_physical_units"] == ["all", "none", "value"]
        assert s["nutrition_dropped_rows"] == 3_819_219

        comp = a.top_items_comparison.set_index("j")
        assert float(comp.loc["Egg", "ratio_2005_all_over_single"]) == pytest.approx(1.0, abs=1e-4)
        assert float(comp.loc["Egg", "ratio_2012_all_over_single"]) == pytest.approx(1.0, abs=1e-4)
        # Contrast with bulk crops where All is multiples of Single in 2012-13
        assert float(comp.loc["Cocoyam", "ratio_2012_all_over_single"]) == pytest.approx(20.0, abs=0.5)
        assert float(comp.loc["Pepper", "ratio_2012_all_over_single"]) == pytest.approx(5.0, abs=0.5)

    def test_policy_comparison_options_crate_containers_nutrition_and_zero_spillover(
        self, ghanalss_audit_report: audit.GhanaEggAuditReport,
    ):
        pol = ghanalss_audit_report.policy_comparison

        # The declaration is applied after estimation, so no non-Egg row moves
        assert pol.summary["all_options_zero_non_egg_spillover"] is True
        for opt_name, sp in pol.spillover.items():
            assert sp["non_egg_rows"] == 5_365_000, opt_name
            assert sp["changed_source_rows"] == 0, opt_name
            assert sp["changed_factor_rows"] == 0, opt_name
            assert sp["kg_unit_identical"] is True, opt_name
            assert sp["kg_unit_nonpurchase_identical"] is True, opt_name

        pt = pol.policy_summary.set_index("option")
        # Exact non-Egg kg invariant across every option
        # GH #2793: the 47 non-Egg rows of a solid by the gallon are declared too
        # (1.62 kg at the 0.040 kg a gallon that `unmasked` still shows).
        for opt_name in audit.POLICY_ORDER:
            want = 10_183_227.97 if opt_name == "unmasked" else 10_183_226.35
            assert float(pt.loc[opt_name, "non_egg_kg"]) == pytest.approx(want, abs=0.05)

        # #2793 moved the 10 Egg rows in Gallon by -12.60 kg: its restored rows are
        # new evidence for that unit's pooled factor.  No Egg row count moved.
        # The ruling of 2026-12-31 then took the liquids off ``Gallon`` and its
        # solids are declared no-kg, so those 10 Egg rows carry no kilograms
        # (28.40 kg before) in every option but ``unmasked``.
        # Baseline == Option (iii)
        assert pol.summary["option_iii_identical_to_baseline"] is True
        assert int(pt.loc["baseline", "declared_refused"]) == 16_690  # +57 solids by the gallon
        assert float(pt.loc["baseline", "egg_kg"]) == pytest.approx(25_540.78, abs=0.05)
        assert int(pt.loc["baseline", "fp_kgvalue_egg_rows"]) == 1_746
        assert int(pt.loc["baseline", "fp_kgprice_egg_rows"]) == 2_494

        # Option (ii): add All, Nut, Finger, Stick, Barrel, Bunch (+13,283 refused, -24,892.02 kg)
        assert int(pt.loc["option_ii", "declared_refused"]) == 29_973
        assert int(pt.loc["option_ii", "delta_refused_vs_baseline"]) == 13_283
        assert float(pt.loc["option_ii", "egg_kg"]) == pytest.approx(648.76, abs=0.05)
        assert float(pt.loc["option_ii", "delta_egg_kg_vs_baseline"]) == pytest.approx(-24_892.02, abs=0.05)
        assert int(pt.loc["option_ii", "fp_kgvalue_egg_rows"]) == 289
        assert int(pt.loc["option_ii", "fp_kgprice_egg_rows"]) == 143

        # Option (ii-b): add remaining item-rung units Tuber, Heap, Satchet (+170 rows, -7.77 kg)
        assert int(pt.loc["option_ii_b", "declared_refused"]) == 30_143
        assert float(pt.loc["option_ii_b", "egg_kg"]) == pytest.approx(640.99, abs=0.05)
        assert int(pt.loc["option_ii_b", "fp_kgvalue_egg_rows"]) == 180
        assert int(pt.loc["option_ii_b", "fp_kgprice_egg_rows"]) == 135

        # Option (i): blanket all non-metric Egg units (+13,566 refused vs baseline:
        # 30,188 active inferred rows + 11 (2016-17, Egg, Other Unit) rows shifting from catch_all,
        # leaving ONLY 537.28 kg metric)
        assert int(pt.loc["option_i", "declared_refused"]) == 30_246
        assert int(pt.loc["option_i", "delta_refused_vs_baseline"]) == 13_556
        assert float(pt.loc["option_i", "egg_kg"]) == pytest.approx(537.28, abs=0.05)
        assert float(pt.loc["option_i", "delta_egg_kg_vs_baseline"]) == pytest.approx(-25_003.50, abs=0.05)
        assert int(pt.loc["option_i", "fp_kgvalue_egg_rows"]) == 144
        assert int(pt.loc["option_i", "fp_kgprice_egg_rows"]) == 108

        # unitvalue and unitprice are invariant to no_kg
        assert int(pt.loc["baseline", "fp_unitvalue_egg_rows"]) == 9_858
        assert int(pt.loc["baseline", "fp_unitprice_egg_rows"]) == 4_551

        # Option (i) vs Option (ii) residual breakdown: 20 non-metric units, 272 rows, 113.16 kg
        assert pol.summary["option_i_vs_option_ii_residual_units"] == 19
        assert pol.summary["option_i_vs_option_ii_residual_rows"] == 262
        assert pol.summary["option_i_vs_option_ii_residual_kg"] == pytest.approx(111.48, abs=0.05)

        res = pol.residual_units_opt_ii_vs_opt_i.set_index("u")
        # Crate & Dozen are already refused in baseline -> absent from residual table
        assert "Crate" not in res.index
        assert "Dozen" not in res.index
        # Bowl & American Tin (Olonka) stay in Option (ii) but are dropped in Option (i)
        assert int(res.loc["Bowl", "rows"]) == 15
        assert float(res.loc["Bowl", "option_ii_kg"]) == pytest.approx(35.47, abs=0.05)
        assert float(res.loc["Bowl", "option_i_kg"]) == 0.0
        assert int(res.loc["American Tin", "rows"]) == 13
        assert float(res.loc["American Tin", "option_ii_kg"]) == pytest.approx(19.05, abs=0.05)
        assert float(res.loc["American Tin", "option_i_kg"]) == 0.0
        # Metric Kg stays 518.70 kg under EVERY option
        assert bool(res.loc["Kg", "is_metric"]) is True
        assert float(res.loc["Kg", "option_i_kg"]) == pytest.approx(518.70, abs=0.05)
        assert float(res.loc["Kg", "option_ii_kg"]) == pytest.approx(518.70, abs=0.05)

        # nutrition's quantities: `unmasked` is before GH #1072, `baseline` is current
        nt = pol.nutrition_summary.set_index("option")
        assert int(nt.loc["unmasked", "egg_cells"]) == 7_530
        assert float(nt.loc["unmasked", "egg_kg"]) == pytest.approx(2_118.18, abs=0.05)
        assert int(nt.loc["baseline", "egg_cells"]) == 391
        assert float(nt.loc["baseline", "egg_kg"]) == pytest.approx(1_956.76, abs=0.05)
        assert int(nt.loc["option_ii", "egg_cells"]) == 290
        assert float(nt.loc["option_ii", "egg_kg"]) == pytest.approx(648.76, abs=0.05)
        assert int(nt.loc["option_i", "egg_cells"]) == 148
        assert float(nt.loc["option_i", "egg_kg"]) == pytest.approx(537.28, abs=0.05)

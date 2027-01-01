"""Tests for GH #1699 GhanaLSS community_prices -> food_quantities audit.

Covers:
1. Offline synthetic unit tests for ``obs`` reduction (``cluster_median_first``
   vs ``pooled_obs``), multi-unit ambiguity handling, GH #826 container screen,
   hierarchical geographic fallback (``v`` -> ``Region``/``strata`` -> ``t``),
   ``Derivation`` key stamping, and preserving ``food_acquired`` / ``food_prices``
   untouched (GH #1132 invariant).
2. Static checks that no library module or build closure reaches the audit.
3. ``@pytest.mark.requires_s3`` counts from ``Country('GhanaLSS')``.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, _build_registry
from lsms_library import _ghanalss_community_price_imputation_audit as audit
from lsms_library import transformations as tr


# ---------------------------------------------------------------------------
# Offline synthetic unit tests
# ---------------------------------------------------------------------------


def _synthetic_cluster_geo() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "t": ["1991-92", "1991-92", "1991-92", "1991-92"],
            "v": ["syn_v_01", "syn_v_02", "syn_v_03", "syn_v_04"],
            "Region": ["Ashanti", "Ashanti", "Ashanti", "Northern"],
            "strata": ["Ashanti", "Ashanti", "Ashanti", "Northern"],
        }
    )


class TestObsReductionAndLadder:
    def test_cluster_median_first_vs_pooled_obs_identical_at_v_diverges_at_region(self):
        # Cluster syn_v_01 has 9 high vendor quotes (price=100); clusters syn_v_02 and syn_v_03
        # in the same Region each have 1 low quote (price=10, 20).
        # At v=syn_v_01 both reducers give 100.
        # At Region=Ashanti:
        #   cluster_median_first takes median([100, 10, 20]) = 20.0 (3 clusters).
        #   pooled_obs takes median([100]*9 + [10, 20]) = 100.0 (11 quotes).
        rows = [
            {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Kg", "obs": k, "Price": 100.0, "NumberOfUnits": 1.0}
            for k in range(1, 10)
        ] + [
            {"t": "1991-92", "v": "syn_v_02", "j": "Maize", "u": "Kg", "obs": 1, "Price": 10.0, "NumberOfUnits": 1.0},
            {"t": "1991-92", "v": "syn_v_03", "j": "Maize", "u": "Kg", "obs": 1, "Price": 20.0, "NumberOfUnits": 1.0},
        ]
        cp = pd.DataFrame(rows)
        geo = _synthetic_cluster_geo()

        lad_cmf = audit.build_community_price_ladder(
            cp, geo, geo_col="Region", obs_reducer="cluster_median_first", unit_mode="metric_kg"
        )
        lad_pool = audit.build_community_price_ladder(
            cp, geo, geo_col="Region", obs_reducer="pooled_obs", unit_mode="metric_kg"
        )

        # Identical at cluster v rung
        v_cmf = lad_cmf["v_table"].set_index("v")["price"]
        v_pool = lad_pool["v_table"].set_index("v")["price"]
        assert v_cmf.loc["syn_v_01"] == pytest.approx(100.0)
        assert v_pool.loc["syn_v_01"] == pytest.approx(100.0)

        # Diverges at Region and wave rungs
        g_cmf = lad_cmf["geo_table"].set_index("Region")["price"]
        g_pool = lad_pool["geo_table"].set_index("Region")["price"]
        assert g_cmf.loc["Ashanti"] == pytest.approx(20.0)
        assert g_pool.loc["Ashanti"] == pytest.approx(100.0)
        assert lad_cmf["wave_table"]["price"].iloc[0] == pytest.approx(20.0)
        assert lad_pool["wave_table"]["price"].iloc[0] == pytest.approx(100.0)

    def test_hierarchical_fallback_and_threshold_10_kills_3_vendor_v_rung(self):
        # Cluster syn_v_01 has 3 vendor quotes (standard GLSS form); syn_v_02 has none (falls to Region);
        # syn_v_04 is in Northern with no Northern quotes (falls to wave); item Yam is unpriced.
        cp = pd.DataFrame(
            [
                {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Kg", "obs": 1, "Price": 80.0, "NumberOfUnits": 1.0},
                {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Kg", "obs": 2, "Price": 100.0, "NumberOfUnits": 1.0},
                {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Kg", "obs": 3, "Price": 120.0, "NumberOfUnits": 1.0},
                {"t": "1991-92", "v": "syn_v_03", "j": "Maize", "u": "Kg", "obs": 1, "Price": 200.0, "NumberOfUnits": 1.0},
            ]
        )
        geo = _synthetic_cluster_geo()
        fa = pd.DataFrame(
            [
                {"t": "1991-92", "v": "syn_v_01", "i": "syn_hh_01", "j": "Maize", "u": "Value", "s": "purchased", "visit": 1, "Quantity": 500.0, "Expenditure": 500.0},
                {"t": "1991-92", "v": "syn_v_02", "i": "syn_hh_02", "j": "Maize", "u": "Value", "s": "purchased", "visit": 1, "Quantity": 300.0, "Expenditure": 300.0},
                {"t": "1991-92", "v": "syn_v_04", "i": "syn_hh_03", "j": "Maize", "u": "Value", "s": "purchased", "visit": 1, "Quantity": 450.0, "Expenditure": 450.0},
                {"t": "1991-92", "v": "syn_v_01", "i": "syn_hh_04", "j": "Yam", "u": "Value", "s": "purchased", "visit": 1, "Quantity": 200.0, "Expenditure": 200.0},
            ]
        )

        out, summary = audit.impute_value_quantities(
            fa, cp, geo, geo_col="Region", obs_reducer="cluster_median_first",
            unit_mode="metric_kg", min_v_obs=1, min_geo_n=1, min_wave_n=1,
        )
        assert list(out["imputation_rung"]) == ["v", "Region", "wave", "unmatched"]
        assert list(out["u"]) == ["kg", "kg", "kg", "Value"]
        # v=syn_v_01 price=100 -> 500/100 = 5.0; Region=Ashanti median([100, 200])=150 -> 300/150 = 2.0
        # wave median([100, 200])=150 -> 450/150 = 3.0; Yam stays 200.0 in Value
        assert out["Quantity"].iloc[0] == pytest.approx(5.0)
        assert out["Quantity"].iloc[1] == pytest.approx(2.0)
        assert out["Quantity"].iloc[2] == pytest.approx(3.0)
        assert out["Quantity"].iloc[3] == pytest.approx(200.0)
        assert summary["rung_counts"] == {"v": 1, "Region": 1, "wave": 1, "unmatched": 1}

        # With median_price_valuation's default threshold=10, a 3-vendor cluster never hits v
        out10, sum10 = audit.impute_value_quantities(
            fa, cp, geo, geo_col="Region", obs_reducer="pooled_obs",
            unit_mode="metric_kg", min_v_obs=10, min_geo_n=10, min_wave_n=1,
        )
        assert sum10["rung_counts"].get("v", 0) == 0
        assert sum10["rung_counts"].get("Region", 0) == 0
        assert sum10["rung_counts"]["wave"] == 3
        assert out10["imputation_rung"].iloc[0] == "wave"


class TestRowsAndKeys:
    def test_repeated_row_labels_do_not_mix_rows(self):
        cp = pd.DataFrame([
            {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Kg", "obs": 1, "Price": 100.0, "NumberOfUnits": 1.0},
        ])
        rows = [
            {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Value", "Quantity": 500.0, "Expenditure": 500.0},
            {"t": "1991-92", "v": "syn_v_01", "j": "Yam", "u": "Kg", "Quantity": 7.0, "Expenditure": 70.0},
        ]
        out, _ = audit.impute_value_quantities(
            pd.DataFrame(rows, index=[0, 0]), cp, _synthetic_cluster_geo()
        )
        assert out["Quantity"].tolist() == [5.0, 7.0]
        assert out["imputation_rung"].isna().tolist() == [False, True]

    def test_a_cluster_in_two_regions_is_refused(self):
        geo = _synthetic_cluster_geo()
        other = geo.iloc[[0]].assign(Region="Volta")
        cp = pd.DataFrame([
            {"t": "1991-92", "v": "syn_v_01", "j": "Maize", "u": "Kg", "obs": 1, "Price": 100.0, "NumberOfUnits": 1.0},
        ])
        with pytest.raises(ValueError, match="more than one Region"):
            audit.build_community_price_ladder(cp, pd.concat([geo, other]))

    def test_factors_in_another_order_are_refused(self):
        fa = pd.DataFrame({
            "t": "2016-17", "v": "syn_v_71", "j": ["Maize", "Rice"], "u": "Kg", "s": "purchased",
            "Quantity": [1.0, 2.0], "Expenditure": [4.0, 9.0],
        })
        factors = pd.DataFrame({"kg_per_unit": [1.0, 1.0]}, index=[1, 0])
        cp = pd.DataFrame([
            {"t": "2016-17", "v": "syn_v_71", "j": "Maize", "u": "Kg", "obs": 1, "Price": 4.0, "NumberOfUnits": 1.0},
        ])
        geo = pd.DataFrame({"t": ["2016-17"], "v": ["syn_v_71"], "Region": ["Volta"]})
        with pytest.raises(ValueError, match="same order"):
            audit.validate_holdout_quantified_waves(fa, cp, geo, kg_factors_df=factors)


class TestMultiUnitAndGH826Screen:
    def test_multi_unit_classification_and_metric_collapse(self):
        # Maize has Gram + Kg (both metric -> collapses to 'kg', status='metric_kg').
        # Oil (palm) has single non-metric Beer Bottle (status='single_nonkg').
        # Cooked Rice and Stew has Plate + Service (status='ambiguous_multi_unit').
        cp = pd.DataFrame(
            [
                {"t": "2016-17", "v": "syn_v_71", "j": "Maize", "u": "Gram", "obs": 1, "Price": 2.0, "NumberOfUnits": 500.0},
                {"t": "2016-17", "v": "syn_v_71", "j": "Maize", "u": "Kg", "obs": 2, "Price": 4.0, "NumberOfUnits": 1.0},
                {"t": "2016-17", "v": "syn_v_71", "j": "Oil (palm)", "u": "Beer Bottle", "obs": 1, "Price": 8.0, "NumberOfUnits": 1.0},
                {"t": "2016-17", "v": "syn_v_71", "j": "Cooked Rice and Stew", "u": "Plate", "obs": 1, "Price": 8.0, "NumberOfUnits": 1.0},
                {"t": "2016-17", "v": "syn_v_71", "j": "Cooked Rice and Stew", "u": "Service", "obs": 1, "Price": 6.0, "NumberOfUnits": 1.0},
            ]
        )
        geo = pd.DataFrame({"t": ["2016-17"], "v": ["syn_v_71"], "Region": ["Greater Accra"]})

        lad_kg_nat = audit.build_community_price_ladder(
            cp, geo, geo_col="Region", unit_mode="kg_else_single_native"
        )
        cls = lad_kg_nat["item_unit_classification"].set_index("j")
        assert cls.loc["Maize", "status"] == "metric_kg"
        assert cls.loc["Maize", "resolved_unit"] == "kg"
        assert cls.loc["Oil (palm)", "status"] == "single_nonkg"
        assert cls.loc["Oil (palm)", "resolved_unit"] == "Beer Bottle"
        assert cls.loc["Cooked Rice and Stew", "status"] == "ambiguous_multi_unit"
        assert pd.isna(cls.loc["Cooked Rice and Stew", "resolved_unit"])

        # Ambiguous item is excluded from ladder tables; Maize per-kg price is 4.0
        vt = lad_kg_nat["v_table"].set_index("j")
        assert set(vt.index) == {"Maize", "Oil (palm)"}
        assert vt.loc["Maize", "price"] == pytest.approx(4.0)
        assert vt.loc["Oil (palm)", "price"] == pytest.approx(8.0)

    def test_gh826_screen_drops_glss7_container_gram_weight_and_excluded_clusters(self):
        cp = pd.DataFrame(
            [
                # GH #826 canonical bug: Bowl with Price=4.0, NumberOfUnits=4000 (grams)
                {"t": "2016-17", "v": "syn_v_72", "j": "Millet", "u": "Bowl", "obs": 1, "Price": 4.0, "NumberOfUnits": 4000.0},
                # Valid Bowl with NumberOfUnits=1
                {"t": "2016-17", "v": "syn_v_72", "j": "Millet", "u": "Bowl", "obs": 2, "Price": 4.0, "NumberOfUnits": 1.0},
                # Metric Gram row with NumberOfUnits=500 -> kept even though NU != 1
                {"t": "2016-17", "v": "syn_v_72", "j": "Millet", "u": "Gram", "obs": 1, "Price": 2.0, "NumberOfUnits": 500.0},
                # Caller-excluded synthetic cluster
                {"t": "2016-17", "v": "syn_v_73", "j": "Millet", "u": "Kg", "obs": 1, "Price": 5.0, "NumberOfUnits": 1.0},
            ]
        )
        screened, diag = audit.normalize_community_prices(
            cp, unit_mode="native", apply_gh826_screen=True, exclude_clusters=["syn_v_73"]
        )
        assert diag["dropped_gh826_screen"] == 1
        assert diag["dropped_excluded_clusters"] == 1
        assert len(screened) == 2
        bowl_row = screened.loc[screened["u"] == "Bowl"].iloc[0]
        assert bowl_row["unit_price"] == pytest.approx(4.0)


class TestDerivationAndGH1132Preservation:
    def test_derivation_stamping_and_food_acquired_food_prices_untouched(self):
        # GLSS1-like wave: 100% u='Value', with produced row already carrying 12b-fortnight
        fa = pd.DataFrame(
            {
                "Quantity": [100.0, 200.0, 50.0, 2.0],
                "Expenditure": [100.0, 200.0, 50.0, 40.0],
                "Price": [np.nan, np.nan, np.nan, 20.0],
                "Derivation": pd.array(
                    [pd.NA, "GhanaLSS::food_acquired::12b-fortnight", pd.NA, pd.NA],
                    dtype="string",
                ),
            },
            index=pd.MultiIndex.from_tuples(
                [
                    ("syn_hh_01", "1987-88", "syn_v_11", "Maize", "Value", "purchased", 1),
                    ("syn_hh_02", "1987-88", "syn_v_11", "Maize", "Value", "produced", 1),
                    ("syn_hh_03", "1987-88", "syn_v_11", "Rice", "Value", "purchased", 1),
                    ("syn_hh_04", "1998-99", "syn_v_41", "Maize", "Kg", "produced", 1),
                ],
                names=["i", "t", "v", "j", "u", "s", "visit"],
            ),
        )
        fa_snapshot = fa.copy(deep=True)
        cp = pd.DataFrame(
            [
                {"t": "1987-88", "v": "syn_v_11", "j": "Maize", "u": "Kg", "obs": 1, "Price": 50.0, "NumberOfUnits": 0.5},
            ]
        )
        geo = pd.DataFrame(
            {"t": ["1987-88", "1998-99"], "v": ["syn_v_11", "syn_v_41"], "Region": ["Ashanti", "Ashanti"]}
        )

        out, _ = audit.impute_value_quantities(fa, cp, geo, unit_mode="metric_kg")

        # Input food_acquired is completely untouched (#1132 invariant)
        pd.testing.assert_frame_equal(fa, fa_snapshot)

        # food_prices derived from untouched food_acquired remains empty for 1987-88 (#1132)
        fp = tr.food_prices_from_acquired(fa, units="kgvalue")
        assert "1987-88" not in set(fp.index.get_level_values("t"))

        # Check imputed rows, combined Derivation key, and untouched rows
        assert out.loc[0, "Quantity"] == pytest.approx(1.0)  # 100 / (50 / 0.5)
        assert out.loc[0, "u"] == "kg"
        assert out.loc[0, "Derivation"] == audit.DERIVATION_KEY

        assert out.loc[1, "Quantity"] == pytest.approx(2.0)  # 200 / 100
        assert out.loc[1, "Derivation"] == (
            "GhanaLSS::food_acquired::12b-fortnight+" + audit.DERIVATION_KEY
        )

        # Unmatched Value row and non-Value row untouched
        assert out.loc[2, "u"] == "Value"
        assert out.loc[2, "Quantity"] == pytest.approx(50.0)
        assert pd.isna(out.loc[2, "Derivation"])

        assert out.loc[3, "u"] == "Kg"
        assert out.loc[3, "Quantity"] == pytest.approx(2.0)
        assert pd.isna(out.loc[3, "Derivation"])


# ---------------------------------------------------------------------------
# Static reachability
# ---------------------------------------------------------------------------


class TestStaticReach:
    def test_audit_module_unimported_and_outside_all_build_transform_closures(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_ghanalss_community_price_imputation_audit"
        importers = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.name == f"{target}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if target in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if target in mod or any(alias.name == target for alias in node.names):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == [], f"Unexpected production import(s) of {target}: {importers}"

        # Unpack every registered build transform and walk its real closure parts
        assert len(_build_registry._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            assert target not in name
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0
            assert all(target not in str(p) for p in parts), (
                f"Audit module leaked into closure of {name}"
            )

    def test_ghanalss_table_cache_hashes_are_deterministic_64_hex(self):
        gh = Country("GhanaLSS", preload_panel_ids=False)
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for table in ("sample", "food_acquired", "community_prices"):
            h1 = gh._table_cache_hash(table, gh.waves)
            h2 = gh._table_cache_hash(table, gh.waves)
            assert hex64.match(h1), f"{table} hash not 64-hex: {h1!r}"
            assert h1 == h2
        for wave_name in ("1987-88", "1991-92", "2012-13", "2016-17"):
            w = gh[wave_name]
            for table in ("sample", "food_acquired", "community_prices"):
                wh1 = w._input_hash(table)
                wh2 = w._input_hash(table)
                assert hex64.match(wh1), f"{wave_name}/{table} hash not 64-hex: {wh1!r}"
                assert wh1 == wh2


# ---------------------------------------------------------------------------
# Held data
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_ghanalss_audit():
    c = Country("GhanaLSS", preload_panel_ids=False)
    res = audit.run_ghanalss_audit(c)
    return c, res


@pytest.mark.requires_s3
# nightly: held numbers of a prototype imputation no table uses, from an audit module outside
# every build closure (TestStaticReach); its rules are tested per pull request by the synthetic
# classes above. test_gh1132_food_prices_empty_in_glss12 is weaker than
# test_currency_denominated_units.py::test_ghanalss_food_prices_are_not_a_made_up_constant, which
# stays per pull request and pins the exact wave list (a candidate for retirement; not retired).
@pytest.mark.nightly
class TestGH1699HeldGhanaLSSAudit:
    def test_seven_wave_value_counts_and_community_price_overlap(self, held_ghanalss_audit):
        _, res = held_ghanalss_audit
        census = res["census"]

        expected_value_rows = {
            "1987-88": 71605,
            "1988-89": 72649,
            "1991-92": 394835,
            "1998-99": 561732,
            "2005-06": 966597,
            "2012-13": 1511750,
            "2016-17": 90791,
        }
        expected_overlap_j = {
            "1987-88": 16,
            "1988-89": 16,
            "1991-92": 61,
            "1998-99": 62,
            "2005-06": 0,
            "2012-13": 81,
            "2016-17": 16,
        }
        expected_multi_unit = {
            "1987-88": 0,
            "1988-89": 0,
            "1991-92": 0,
            "1998-99": 0,
            "2005-06": 0,
            "2012-13": 0,
            "2016-17": 16,
        }
        for wave, vrows in expected_value_rows.items():
            row = census.loc[wave]
            assert int(row["value_rows"]) == vrows
            assert int(row["overlap_n_j"]) == expected_overlap_j[wave]
            assert int(row["multi_unit_matched_n_j"]) == expected_multi_unit[wave]

        # 2005-06 has zero community_prices (asked-not-distributed)
        assert int(census.loc["2005-06", "cp_rows"]) == 0
        # 2016-17 u=='Value' is dominated by ambiguous multi-unit prepared meals (73.1% exp)
        assert census.loc["2016-17", "value_exp_ambig_nonkg_pct"] == pytest.approx(73.1202, abs=0.05)

    def test_glss123_and_later_ladder_match_rates_and_strata_vs_region(self, held_ghanalss_audit):
        c, res = held_ghanalss_audit
        census = res["census"]

        # Three 1987-88 Value rows have no positive Expenditure, so no price can reach them.
        gap = census["value_rows"] - census["value_eligible_rows"]
        assert gap[gap > 0].to_dict() == {"1987-88": 3}

        # Rows a metric price reaches at v / Region / wave for GLSS1-3
        assert int(census.loc["1987-88", "rung_v_rows"]) == 24704
        assert int(census.loc["1987-88", "rung_region_rows"]) == 4420
        assert int(census.loc["1987-88", "rung_wave_rows"]) == 152

        assert int(census.loc["1988-89", "rung_v_rows"]) == 17498
        assert int(census.loc["1988-89", "rung_region_rows"]) == 12496
        assert int(census.loc["1988-89", "rung_wave_rows"]) == 0

        assert int(census.loc["1991-92", "rung_v_rows"]) == 178852
        assert int(census.loc["1991-92", "rung_region_rows"]) == 101611
        assert int(census.loc["1991-92", "rung_wave_rows"]) == 386

        # Metric-kg expenditure shares matched across waves
        assert census.loc["1987-88", "value_exp_metric_kg_pct"] == pytest.approx(45.89, abs=0.05)
        assert census.loc["1988-89", "value_exp_metric_kg_pct"] == pytest.approx(41.95, abs=0.05)
        assert census.loc["1991-92", "value_exp_metric_kg_pct"] == pytest.approx(75.16, abs=0.05)
        assert census.loc["1998-99", "value_exp_metric_kg_pct"] == pytest.approx(73.81, abs=0.05)
        assert census.loc["2012-13", "value_exp_metric_kg_pct"] == pytest.approx(85.75, abs=0.05)

        # The strata rung is reached in a wave if and only if sample() has strata there.
        strata = c.sample()["strata"]
        for wave in ("1987-88", "1988-89", "1991-92", "1998-99", "2012-13"):
            has_strata = bool(strata.xs(wave, level="t").notna().any())
            assert (census.loc[wave, "strata_rung_strata_exp_pct"] > 0) == has_strata, wave

        # threshold=10 (median_price_valuation default) collapses v-rung below 1% in every wave
        for wave in ("1987-88", "1988-89", "1991-92", "1998-99", "2012-13", "2016-17"):
            assert census.loc[wave, "thresh10_rung_v_exp_pct"] < 1.0

    def test_glss4_to_7_holdout_accuracy_and_gh826_screen_effect(self, held_ghanalss_audit):
        _, res = held_ghanalss_audit
        hs = res["holdout_screened"]
        hu = res["holdout_unscreened"]

        def _pick(df: pd.DataFrame, t: str, s: str, mode: str, sl: str = "all") -> pd.Series:
            sub = df[(df["t"] == t) & (df["s"] == s) & (df["mode"] == mode) & (df["slice"] == sl)]
            assert len(sub) == 1
            return sub.iloc[0]

        # 1998-99, 2005-06, 2012-13 have ZERO quantified purchased rows
        for w in ("1998-99", "2005-06", "2012-13"):
            assert int(_pick(hs, w, "purchased", "native_exact_ju")["quantified_rows_in"]) == 0

        # 2016-17 purchased exact native (j, u): zero median bias, MdALE=0.3567, monotonic by rung
        p16 = _pick(hs, "2016-17", "purchased", "native_exact_ju", "all")
        assert int(p16["n_rows"]) == 360745
        assert int(p16["n_items"]) == 120
        assert p16["median_log_error"] == pytest.approx(0.0, abs=1e-4)
        assert p16["mdale"] == pytest.approx(0.3567, abs=0.002)
        assert p16["within_2x_pct"] == pytest.approx(74.82, abs=0.1)

        rv = _pick(hs, "2016-17", "purchased", "native_exact_ju", "rung=v")
        rr = _pick(hs, "2016-17", "purchased", "native_exact_ju", "rung=Region")
        rw = _pick(hs, "2016-17", "purchased", "native_exact_ju", "rung=wave")
        assert rv["mdale"] < rr["mdale"] < rw["mdale"]

        # 2016-17 purchased own-metric-u per-kg benchmark: zero bias, MdALE=0.3567
        om = _pick(hs, "2016-17", "purchased", "metric_kg_vs_quantity_kg", "own_metric_u")
        assert int(om["n_rows"]) == 33002
        assert om["median_log_error"] == pytest.approx(0.0, abs=1e-4)
        assert om["mdale"] == pytest.approx(0.3567, abs=0.002)

        # Produced waves exact native (j, u) show expected negative bias (~-0.21 to -0.29)
        pr98 = _pick(hs, "1998-99", "produced", "native_exact_ju")
        pr12 = _pick(hs, "2012-13", "produced", "native_exact_ju")
        pr16 = _pick(hs, "2016-17", "produced", "native_exact_ju")
        assert int(pr98["n_rows"]) == 2721
        assert pr98["median_log_error"] == pytest.approx(-0.2083, abs=0.002)
        assert int(pr12["n_rows"]) == 20615
        assert pr12["median_log_error"] == pytest.approx(-0.2231, abs=0.002)
        assert int(pr16["n_rows"]) == 25609
        assert pr16["median_log_error"] == pytest.approx(-0.2877, abs=0.002)

        # Removing the GH #826 screen explodes 2016-17 p90 (container gram-weight rows)
        p16_un = _pick(hu, "2016-17", "purchased", "native_exact_ju", "all")
        pr16_un = _pick(hu, "2016-17", "produced", "native_exact_ju", "all")
        assert p16_un["p90"] > p16["p90"] + 0.8
        assert pr16_un["p90"] > 8.0

    def test_gh1132_food_prices_empty_in_glss12(self, held_ghanalss_audit):
        c, _ = held_ghanalss_audit
        fp = c.food_prices()
        present_waves = set(fp.index.get_level_values("t").unique())
        # Closed as correctly-empty.  1991-92 is pending (#1130), so nothing is said of it.
        assert present_waves.isdisjoint({"1987-88", "1988-89"})

"""Tests for GH #1454 & GH #1451 non-ISA EHCVM sized-unit and metric-size audit.

Two tiers:
  1. Offline synthetic & static isolation tests (always run, no L1/S3 reads):
     - Code-prefix disambiguation (``'100. Kg'``, ``'101. Litre'``, ``'1. Kg'``,
       ``'2) Litre'`` vs ``'50 Kg'``, ``'1.5 Kg'``, ``'138. Sac (50 Kg)'``,
       ``'1001. 12,5 cl (démi walatt)'``).
     - Sized-metric factor routing (``'Litre (Quart)'`` = ``0.25`` vs ``1.0``
       bare vs ``None`` under ``volume_as_mass=False``; qualitative ``'Kg (Moyen)'``)
       and in-memory ``simulate_food_kg_counterfactual`` positional alignment.
     - Bare-to-sized ``u_kg`` lookup audit (exact bare hits, sized container
       non-inheritance, and metric-alias sized miss detection).
     - Senegal size-synonym normalization (``'Très petite'`` -> ``'Très petit'``)
       and cross-wave pooling simulation.
     - Build-closure isolation: AST scan of ``lsms_library/``, full
       ``_build_registry._BUILD_TRANSFORMS`` closure check, and deterministic
       64-hex hashes on one tree (no base-versus-head comparison).
  2. Held-data L1 tests (``@pytest.mark.requires_s3``):
     - Module-scoped fixtures load ``Country(c).food_acquired()`` ONCE per
       country (``Benin``, ``Senegal``, ``Togo``) and pin exact GH #1451 and
       GH #1454(a)-(d) empirical counts, ratios, and counterfactuals.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry
from lsms_library import _ehcvm_sized_units_nonisa_audit as audit
from lsms_library import transformations as T


# ---------------------------------------------------------------------------
# Tier 1: Offline synthetic unit tests
# ---------------------------------------------------------------------------


class TestCodePrefixDisambiguationSynthetic:
    @pytest.mark.parametrize(
        "label, current_parse",
        [
            ("100. Kg", 100.0),
            ("100. kg", 100.0),
            ("101. Litre", 101.0),
            ("101. litre", 101.0),
            ("1. Kg", 1.0),
            ("2. Litre", 2.0),
            ("50. g", 0.05),
        ],
    )
    def test_code_prefix_before_bare_metric_is_disambiguated_to_none(
        self, label: str, current_parse: float,
    ):
        assert T._parse_explicit_metric(label) == pytest.approx(current_parse)
        assert audit.parse_explicit_metric_disambiguated(label) is None
        assert audit.prefix_stripping_changes_parse(label) is True

    def test_paren_code_prefix_is_not_sensitive(self):
        assert T._parse_explicit_metric("2) Litre") is None
        assert audit.parse_explicit_metric_disambiguated("2) Litre") is None
        assert audit.prefix_stripping_changes_parse("2) Litre") is False

    @pytest.mark.parametrize(
        "label, expected",
        [
            ("50 Kg", 50.0),
            ("Sac (50 Kg)", 50.0),
            ("1.5 Kg", 1.5),
            ("0.5 L", 0.5),
            ("Bouteille de 1,5 L", 1.5),
            ("138. Sac (50 Kg)", 50.0),
            ("999. Paquet (1 Kg)", 1.0),
            ("1001. 12,5 cl (démi walatt)", 0.125),
            ("1/4 kg", 0.25),
        ],
    )
    def test_real_metric_quantities_and_prefixed_containers_are_preserved(
        self, label: str, expected: float,
    ):
        assert audit.parse_explicit_metric_disambiguated(label) == pytest.approx(expected)
        assert audit.prefix_stripping_changes_parse(label) is False

    def test_volume_as_mass_false_declines_fluid_quantities(self):
        assert audit.parse_explicit_metric_disambiguated("0.5 L", volume_as_mass=False) is None
        assert audit.parse_explicit_metric_disambiguated(
            "1001. 12,5 cl (démi walatt)", volume_as_mass=False,
        ) is None
        assert audit.parse_explicit_metric_disambiguated("50 Kg", volume_as_mass=False) == pytest.approx(50.0)


class TestSizedMetricRoutingSynthetic:
    def test_litre_quart_routes_025_vs_bare_1_and_respects_volume_as_mass(self):
        assert audit.resolve_sized_metric_factor("Litre (Quart)", volume_as_mass=True, route_fractional_sizes=True) == (
            pytest.approx(0.25), "fractional_metric",
        )
        assert audit.resolve_sized_metric_factor("Litre (Quart)", volume_as_mass=True, route_fractional_sizes=False) == (
            pytest.approx(1.0), "qualitative_bare_fallback",
        )
        assert audit.resolve_sized_metric_factor("Litre (Quart)", volume_as_mass=False, route_fractional_sizes=True) == (
            None, "fluid_declined",
        )
        assert audit.resolve_sized_metric_factor("Litre (Demi)", volume_as_mass=True, route_fractional_sizes=True) == (
            pytest.approx(0.5), "fractional_metric",
        )
        assert audit.resolve_sized_metric_factor("Litre", volume_as_mass=True) == (
            pytest.approx(1.0), "exact_metric",
        )

    def test_kg_moyen_qualitative_size_keeps_bare_or_unseeded(self):
        assert audit.resolve_sized_metric_factor("Kg (Moyen)", bare_fallback_for_qualitative=True) == (
            pytest.approx(1.0), "qualitative_bare_fallback",
        )
        assert audit.resolve_sized_metric_factor("Kg (Moyen)", bare_fallback_for_qualitative=False) == (
            None, "unseeded",
        )
        assert audit.resolve_sized_metric_factor("Tas (Petit)") == (None, "unseeded")

    def test_counterfactual_simulation_aligns_positionally_and_preserves_input(self):
        idx = pd.MultiIndex.from_tuples(
            [
                ("2018-19", "1", "h1", "Jus", "Litre", "purchased"),
                ("2018-19", "1", "h2", "Jus", "Litre", "purchased"),
                ("2018-19", "1", "h3", "Jus", "Litre", "purchased"),
                ("2018-19", "1", "h4", "Jus", "Litre", "inkind"),
            ],
            names=["t", "v", "i", "j", "u", "s"],
        )
        fa = pd.DataFrame(
            {"Quantity": [2.0, 4.0, 1.0, 2.0], "Expenditure": [400.0, 800.0, 200.0, np.nan]},
            index=idx,
        )
        before = fa.copy(deep=True)
        tmask = np.array([True, False, False, True])
        new_u = np.array(["Litre (Quart)", "Litre", "Litre", "Litre (Quart)"], dtype=object)

        cf = audit.simulate_food_kg_counterfactual(
            fa,
            target_mask=tmask,
            new_u_values=new_u,
            extra_unit_kg={"litre (quart)": 0.25},
            volume_as_mass=True,
        )
        pd.testing.assert_frame_equal(fa, before, check_exact=True)
        s = cf.summary
        assert s["target_rows"] == 2
        assert s["rows_moved_target"] == 2
        assert s["rows_moved_other"] == 0
        # Target quantities 2.0 + 2.0 = 4.0: 4.0 kg at 1.0 -> 1.0 kg at 0.25 (delta -3.0)
        assert s["target_kg_before"] == pytest.approx(4.0)
        assert s["target_kg_after"] == pytest.approx(1.0)
        assert s["target_kg_delta"] == pytest.approx(-3.0)
        assert s["total_kg_before"] == pytest.approx(9.0)
        assert s["total_kg_after"] == pytest.approx(6.0)


class TestBareToSizedUkgSynthetic:
    def test_exact_bare_hits_and_sized_misses_are_separated(self):
        u_vals = [
            "Quintal", "Quintal", "Quintal (Grand)",
            "Quilograma", "Quilograma (Moyen)",
            "Tas (Petit)", "Kg", None,
            "Panier (30)", "Panier (5 Kg)", "Panier", "Sac (Grand)",
        ]
        ukg = {"quintal": 100.0, "quilograma": 1.0, "panier": 8.0, "sac (grand)": 90.0}
        out = audit.audit_bare_to_sized_ukg(u_vals, ukg)

        bare = out[out["match_kind"] == "exact_bare_hit"].set_index("u")
        miss = out[out["match_kind"] == "sized_miss"].set_index("u")
        # a count or a stated weight in parentheses is not a size of the base
        assert set(bare.index) == {"Quintal", "Quilograma", "Panier"}
        assert out.loc[out["match_kind"] == "exact_sized_hit", "u"].tolist() == ["Sac (Grand)"]
        assert int(bare.loc["Quintal", "rows"]) == 2
        assert float(bare.loc["Quintal", "declared_kg"]) == pytest.approx(100.0)
        assert set(miss.index) == {"Quintal (Grand)", "Quilograma (Moyen)"}
        assert miss.loc["Quilograma (Moyen)", "size_suffix"] == "Moyen"

        # Verify transformations._seeded_kg_factors itself matches bare but does not auto-inherit to sized
        idx = pd.MultiIndex.from_tuples(
            [("2018-19", "h1", "Riz", u) for u in ["Quintal", "Quintal (Grand)", "Quilograma", "Quilograma (Moyen)"]],
            names=["t", "i", "j", "u"],
        )
        df = pd.DataFrame({"Quantity": [1.0, 1.0, 1.0, 1.0]}, index=idx)
        seeded = T._seeded_kg_factors(df, unit_kg=ukg)
        assert seeded["quintal"] == pytest.approx(100.0)
        assert seeded["quilograma"] == pytest.approx(1.0)
        assert "quintal (grand)" not in seeded
        assert "quilograma (moyen)" not in seeded


class TestSenegalSizeSynonymSynthetic:
    def test_normalization_maps_only_feminine_code7_spelling(self):
        assert audit.normalize_senegal_size_synonym("Très petite") == "Très petit"
        assert audit.normalize_senegal_size_synonym("Sachet (Très petite)") == "Sachet (Très petit)"
        assert audit.normalize_senegal_size_synonym("Sachet (Très petit)") == "Sachet (Très petit)"
        assert audit.normalize_senegal_size_synonym("Tas (Petit)") == "Tas (Petit)"
        assert audit.normalize_senegal_size_synonym("Kg") == "Kg"
        assert audit.normalize_senegal_size_synonym(None) is None

    def test_counterfactual_merges_split_sachet_spellings(self):
        rows = []
        # 6 kg baseline rows for Riz @ 500 XOF/kg
        for k in range(6):
            rows.append(("2018-19", "1", f"k{k}", "Riz", "Kg", "purchased", 1.0, 500.0))
        # 6 Sachet (Très petit) rows in 2018-19 @ 50 XOF -> implies 0.1 kg
        for k in range(6):
            rows.append(("2018-19", "1", f"p{k}", "Riz", "Sachet (Très petit)", "purchased", 1.0, 50.0))
        # 1 unpriced Sachet (Très petite) row in 2021-22 -> unfactored before merge, 0.1 kg after merge!
        rows.append(("2021-22", "1", "u0", "Riz", "Sachet (Très petite)", "inkind", 3.0, np.nan))

        df = pd.DataFrame(rows, columns=["t", "v", "i", "j", "u", "s", "Quantity", "Expenditure"]).set_index(
            ["t", "v", "i", "j", "u", "s"],
        )
        u_arr = df.index.get_level_values("u").astype(str)
        new_u = np.asarray([audit.normalize_senegal_size_synonym(u) for u in u_arr], dtype=object)
        tmask = u_arr == "Sachet (Très petite)"

        cf = audit.simulate_food_kg_counterfactual(df, target_mask=tmask, new_u_values=new_u)
        s = cf.summary
        assert s["distinct_u_before"] == 3
        assert s["distinct_u_after"] == 2
        assert s["target_factored_before"] == 0
        assert s["target_factored_after"] == 1
        assert np.isnan(s["target_kg_before"])  # no factor: unknown, not zero
        assert s["target_kg_after"] == pytest.approx(0.3, abs=1e-6)
        assert s["rows_moved_other"] == 0


class TestBuildClosureIsolation:
    """No coupling to the build, via AST scan, _BUILD_TRANSFORMS closure, and 64-hex determinism."""

    def test_audit_module_not_imported_by_library_or_builders(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_ehcvm_sized_units_nonisa_audit"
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
        assert importers == [], f"Library/builder modules must not import {target}: {importers}"

    def test_zero_build_transforms_closure_coupling_and_deterministic_64hex_hashes(self):
        target = "_ehcvm_sized_units_nonisa_audit"
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            assert target not in name
            assert target not in getattr(fn, "__module__", ""), name
            assert not any(target in part for part in parts), (name, parts)

        hex64 = re.compile(r"^[0-9a-f]{64}$")
        for country_name, waves in (
            ("Benin", ("2018-19", "2021-22")),
            ("Senegal", ("2018-19", "2021-22")),
            ("Togo", ("2018", "2021-22")),
        ):
            c = ll.Country(country_name)
            h1 = c._table_cache_hash("food_acquired", c.waves)
            h2 = c._table_cache_hash("food_acquired", c.waves)
            assert hex64.match(h1), (country_name, h1)
            assert h1 == h2
            for w in waves:
                wh1 = c[w]._input_hash("food_acquired")
                wh2 = c[w]._input_hash("food_acquired")
                assert hex64.match(wh1), (country_name, w, wh1)
                assert wh1 == wh2


# ---------------------------------------------------------------------------
# Tier 2: Held-data L1 tests (module-scoped fixtures load each country ONCE)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def nonisa_food_acquired() -> dict[str, pd.DataFrame]:
    """Load Country(c).food_acquired() ONCE per audited country for all held tests."""
    out: dict[str, pd.DataFrame] = {}
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        for c in ("Benin", "Senegal", "Togo"):
            out[c] = ll.Country(c).food_acquired()
    return out


@pytest.mark.requires_s3
# nightly: counts and a counterfactual from _ehcvm_sized_units_nonisa_audit, off the build path
# (TestBuildClosureIsolation). The routing is tested per pull request in
# TestSizedMetricRoutingSynthetic; the two held tests that read served labels
# (test_bare_to_sized_ukg..., test_code_prefixed_metric_labels...) stay.
@pytest.mark.nightly
class TestHeldNonIsaGH1451:
    def test_metric_with_size_counts_and_unit_values(
        self, nonisa_food_acquired: dict[str, pd.DataFrame],
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            res = audit.audit_nonisa_metric_with_size(
                food_acquired_by_country=nonisa_food_acquired,
            )

        scans = res["wave_scans"]
        # Exact consumption-side metric+size counts across all 6 waves
        assert scans[("Benin", "2018-19")].summary["consumption_metric_with_size_pos"] == 8
        assert scans[("Benin", "2021-22")].summary["consumption_metric_with_size_pos"] == 0
        assert scans[("Senegal", "2018-19")].summary["consumption_metric_with_size_pos"] == 1
        assert scans[("Senegal", "2021-22")].summary["consumption_metric_with_size_pos"] == 0
        assert scans[("Togo", "2018")].summary["consumption_metric_with_size_pos"] == 0
        assert scans[("Togo", "2021-22")].summary["consumption_metric_with_size_pos"] == 0

        # Last-purchase-side metric+size counts
        assert scans[("Benin", "2018-19")].summary["last_purchase_metric_with_size"] == 7
        assert scans[("Senegal", "2018-19")].summary["last_purchase_metric_with_size"] == 5
        assert scans[("Togo", "2021-22")].summary["last_purchase_metric_with_size"] == 34

        # Benin 2018-19 Litre / Quart
        ben = res["benin_litre_quart"]
        assert ben["source_rows"] == 8
        assert ben["served_rows"] == 8
        assert ben["served_purchased_rows"] == 7
        assert ben["served_inkind_rows"] == 1
        assert ben["served_valued_purchased_rows"] == 6
        assert ben["served_quantity_sum"] == pytest.approx(12.0)
        assert ben["served_expenditure_sum"] == pytest.approx(2800.0)
        assert ben["product_codes_2018"] == [133]
        assert not any("conso" in k for k in ben)  # Benin note: labels differ at 133
        assert ben["quart_lp_n"] == 7
        assert ben["quart_lp_uv_median"] == pytest.approx(200.0)
        assert ben["bare_lp_uv_median"] == pytest.approx(200.0)
        assert ben["ratio_quart_over_bare_median"] == pytest.approx(1.0)
        assert ben["benin_2021_jus_bare_litre_uv_median"] == pytest.approx(200.0)
        # Benin NSU weighs a Litre / Quart for other products only
        assert ben["nsu_nat_litre_quart_rows"] == 6
        assert not {133, 160} & set(ben["nsu_nat_litre_quart_products"])
        assert ben["nsu_nat_jus_litre_taille_codes"] == [0, 1]
        # Counterfactuals: 0.25 L -> 3.0 kg (-9.0 kg, no other row moves); with no
        # declared factor the ladder still infers one from prices
        assert ben["counterfactual_q25"]["target_kg_before"] == pytest.approx(12.0)
        assert ben["counterfactual_q25"]["target_kg_after"] == pytest.approx(3.0)
        assert ben["counterfactual_q25"]["target_kg_delta"] == pytest.approx(-9.0)
        assert ben["counterfactual_q25"]["rows_moved_other"] == 0
        assert ben["counterfactual_no_declared_factor"]["target_kg_after"] == pytest.approx(10.56, abs=0.02)
        assert ben["counterfactual_no_declared_factor"]["rows_moved_other"] == 0

        # Senegal 2018-19 Kg / Moyen
        sen = res["senegal_kg_moyen"]
        assert sen["source_rows"] == 1
        assert sen["served_rows"] == 1
        assert sen["quantity"] == pytest.approx(3.0)
        assert sen["expenditure"] == pytest.approx(4500.0)
        assert sen["kg_moyen_uv"] == pytest.approx(1500.0)
        assert sen["bare_kg_uv_median"] == pytest.approx(2500.0)
        assert sen["ratio_kg_moyen_over_bare_median"] == pytest.approx(0.60)
        assert sen["morceau_moyen_uv_median"] == pytest.approx(1500.0)
        assert sen["nsu_nat_kg_sized_rows"] == 0


@pytest.mark.requires_s3
class TestHeldNonIsaGH1454:
    # nightly: a counterfactual no table serves; TestSenegalSizeSynonymSynthetic covers the rule
    # per pull request.
    @pytest.mark.nightly
    def test_senegal_size_synonym_counts_and_pooling_counterfactual(
        self, nonisa_food_acquired: dict[str, pd.DataFrame],
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            res = audit.audit_senegal_size_synonyms(
                food_acquired=nonisa_food_acquired["Senegal"],
            )
        s = res.summary
        assert s["within_wave_size_disagreements"] == {"2018-19": 0, "2021-22": 0}
        assert s["raw_code7"]["2018-19"]["served_size_label"] == "Très petit"
        assert s["raw_code7"]["2021-22"]["served_size_label"] == "Très petite"
        assert s["served_2018_tres_petit_rows"] == 4_145
        assert s["served_2018_tres_petit_survey_kg"] == 4_097
        assert s["served_2021_tres_petite_rows"] == 149
        assert s["served_2021_tres_petite_survey_kg"] == 147
        assert s["served_2018_bases"] == ["Boule", "Boîte de tomate", "Sachet", "Tas", "Unité"]
        assert s["served_2021_bases"] == ["Sachet"]
        assert s["shared_split_bases"] == ["Sachet"]
        assert s["distinct_u_before"] == 144
        assert s["distinct_u_after"] == 143
        assert s["counterfactual_rows_moved"] == 2
        assert s["counterfactual_rows_moved_other"] == 0

    # nightly: a counterfactual no table serves; TestCodePrefixDisambiguationSynthetic covers the
    # rule per pull request.
    @pytest.mark.nightly
    def test_togo_code_98_counts_nsu_label_and_counterfactual(
        self, nonisa_food_acquired: dict[str, pd.DataFrame],
    ):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            res = audit.audit_togo_code_98(
                food_acquired=nonisa_food_acquired["Togo"],
            )
        s = res.summary
        assert s["source_2018_s07bq03c_98_rows"] == 208
        assert s["source_2018_s07bq07c_98_rows"] == 89
        assert s["source_2018_both_98_rows"] == 86
        assert s["source_2018_unit_98_rows"] == 0
        assert s["source_2018_size_label_98"] is None
        assert s["source_2021_s07bq03c_98_rows"] == 0
        assert s["source_2021_s07bq07c_98_rows"] == 0
        # Held Togo 2021-22 NSU Stata codebook names codes 98 and 99
        assert s["nsu_2021_taille_label_98"] == "Autre taille 1"
        assert s["nsu_2021_taille_label_99"] == "Autre taille 2"
        assert s["nsu_2021_taille_98_data_rows"] == 0
        assert s["nsu_2021_unite_label_114"] == "Caisse"
        # Served rows & counterfactuals
        assert s["served_98_rows"] == 210
        assert s["served_98_waves"] == ["2018"]
        assert s["served_98_distinct_units"] == 8
        assert s["served_98_distinct_items"] == 26
        assert s["served_98_factored_rows"] == 200
        assert s["served_98_unfactored_rows"] == 10
        assert s["served_98_kg_current"] == pytest.approx(145.453, abs=0.05)
        assert s["served_98_kg_folded_bare"] == pytest.approx(59.884, abs=0.05)
        assert s["served_98_kg_fold_delta"] == pytest.approx(-85.569, abs=0.05)
        assert s["rename_distinct_u_after"] == s["rename_distinct_u_before"]
        assert (s["rename_rows_moved_target"], s["rename_rows_moved_other"]) == (0, 0)

    def test_bare_to_sized_ukg_audit_across_nonisa_ehcvm(
        self, nonisa_food_acquired: dict[str, pd.DataFrame],
    ):
        df = audit.audit_nonisa_bare_to_sized_ukg(
            food_acquired_by_country=nonisa_food_acquired,
        ).set_index("country")
        assert list(df.index) == ["Benin", "CotedIvoire", "Guinea-Bissau", "Senegal", "Togo"]
        assert df.loc["Guinea-Bissau", "u_kg_keys"] == ("grama", "quilograma", "quintal")
        for c in ("Benin", "CotedIvoire", "Senegal", "Togo"):
            assert df.loc[c, "u_kg_keys"] == ("quintal",)
        for c in ("Benin", "Senegal", "Togo"):
            assert bool(df.loc[c, "served_checked"]) is True
            assert int(df.loc[c, "served_bare_hits"]) == 0
            assert int(df.loc[c, "served_sized_misses"]) == 0
        for c in ("CotedIvoire", "Guinea-Bissau"):
            assert bool(df.loc[c, "served_checked"]) is False
            assert df.loc[c, ["served_rows", "served_bare_hits", "served_sized_misses"]].isna().all()

    def test_code_prefixed_metric_labels_org_raw_l2_and_served(
        self, nonisa_food_acquired: dict[str, pd.DataFrame],
    ):
        res = audit.audit_code_prefixed_metric_labels(
            food_acquired_by_country=nonisa_food_acquired,
            include_all_org_tables=True,
        )
        s = res.summary
        assert s["org_table_prefix_sensitive_count"] == 4
        assert s["org_table_all_preferred_unprefixed"] is True
        assert s["org_tables_scanned"] + len(s["org_countries_without_u_table"]) == 38
        assert s["org_table_countries"] == ["Niger", "Senegal"]
        # Raw Stata Senegal 2021-22: 2 in s07bq03b + 2 in s07bq07b
        assert s["raw_stata_prefix_sensitive_count"] == 4
        # Served Country API path has 0 code-prefixed labels
        assert s["served_prefix_sensitive_labels"] == 0
        assert s["served_prefix_sensitive_rows"] == 0
        # The parquets this session built: raw labels on Senegal 2021-22 metric rows
        assert s["l2_parquets_read"] == ["Benin", "Senegal", "Togo"]
        assert s["l2_parquet_prefix_sensitive_labels"] == 2
        assert s["l2_parquet_prefix_sensitive_rows"] == 51_151
        l2 = res.l2_parquet_hits.set_index("u")
        assert int(l2.loc["100. kg", "rows"]) == 44_338
        assert int(l2.loc["101. litre", "rows"]) == 6_813

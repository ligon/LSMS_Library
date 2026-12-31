"""Tests for GH #845: empirical ``food_acquired.Price`` provenance audit
(``Panama``, ``GhanaLSS``, ``Guatemala``, ``Serbia``) and read-time ``>90%``
``unitprice``-vs-``unitvalue`` diagnostic & cache-closure probe.

Two tiers:
  1. Offline synthetic & static/dynamic build-closure tests (always run):
     - Warn-once ``PriceUnitValueRedundancyWarning`` threshold, boundary,
       currency-unit exclusion, non-mutation, and reset behavior (using
       non-numeric ``syn_hh_*`` / ``syn_ea_*`` identifiers only).
     - Synthetic decompositions for Panama 2008 multi-row mean-vs-ratio,
       Guatemala 2000 harmonized pair median-vs-ratio, and Serbia 2007 7-day
       diary median-vs-ratio residuals.
     - Zero-hash-movement proof: AST import isolation scan of ``lsms_library/``,
       ``_BUILD_TRANSFORMS`` closure check, ``_EXCLUDED_CALLABLES`` &
       ``framework_imports_fingerprint`` placement proof (static + dynamic
       ``_norm`` mutation probe), and deterministic 64-hex cache hashes with
       zero hardcoded hash strings.
  2. Held-data L1 tests (``@pytest.mark.requires_s3``):
     - Load each country's ``food_acquired()`` once via module-scoped fixtures
       and pin exact provenance, coverage, agreement, and residual mechanisms
       for ``Panama``, ``GhanaLSS``, ``Guatemala``, and ``Serbia``.
"""
from __future__ import annotations

import ast
from pathlib import Path
import re
from unittest import mock
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import (
    _build_registry as br,
    _nonisa_price_provenance_audit as audit,
    country as country_mod,
    transformations as tr,
)


# ---------------------------------------------------------------------------
# Tier 1: Synthetic offline tests (synthetic IDs strictly 'syn_hh_*'/'syn_ea_*')
# ---------------------------------------------------------------------------


def _make_synth_food_acquired(
    n_agree: int,
    n_disagree: int,
    *,
    n_currency: int = 0,
    reverse_derived_expenditure: bool = False,
) -> pd.DataFrame:
    rows = []
    idx_tuples = []
    counter = 0
    for _ in range(n_agree):
        counter += 1
        hh = f"syn_hh_{counter:03d}"
        ea = f"syn_ea_{(counter % 5) + 1:02d}"
        q = 2.0 + (counter % 3)
        p = 10.0 + (counter % 4)
        e = q * p if reverse_derived_expenditure else round(q * p, 6)
        idx_tuples.append(("2000", ea, hh, "Rice", "kg", "purchased"))
        rows.append({"Quantity": q, "Expenditure": e, "Price": p})
    for _ in range(n_disagree):
        counter += 1
        hh = f"syn_hh_{counter:03d}"
        ea = f"syn_ea_{(counter % 5) + 1:02d}"
        q = 2.0
        e = 20.0
        p = 15.0  # 50% away from unitvalue=10.0
        idx_tuples.append(("2000", ea, hh, "Rice", "kg", "purchased"))
        rows.append({"Quantity": q, "Expenditure": e, "Price": p})
    for _ in range(n_currency):
        counter += 1
        hh = f"syn_hh_{counter:03d}"
        ea = f"syn_ea_{(counter % 5) + 1:02d}"
        val = 25.0
        idx_tuples.append(("2000", ea, hh, "Meal", "Value", "purchased"))
        rows.append({"Quantity": val, "Expenditure": val, "Price": 1.0})
    idx = pd.MultiIndex.from_tuples(idx_tuples, names=["t", "v", "i", "j", "u", "s"])
    return pd.DataFrame(rows, index=idx)


class TestPriceRedundancyDiagnosticSynthetic:
    def setup_method(self):
        audit.reset_price_redundancy_warnings()

    def teardown_method(self):
        audit.reset_price_redundancy_warnings()

    def test_warns_once_above_90_percent_and_does_not_mutate(self):
        df = _make_synth_food_acquired(n_agree=19, n_disagree=1)  # 95% > 90%
        before = df.copy(deep=True)

        with pytest.warns(audit.PriceUnitValueRedundancyWarning, match=r"95\.00%"):
            r1 = audit.check_price_unitvalue_redundancy(df, country="SynCountry", units="unitprice")
        pd.testing.assert_frame_equal(df, before, check_exact=True)
        assert r1.n_comparable == 20
        assert r1.n_agree == 19
        assert r1.agreement_rate == pytest.approx(0.95)
        assert r1.exceeds_threshold is True
        assert r1.warned is True
        assert r1.already_warned is False

        # Second call for the same (country, units) key is silent (warn-once).
        with warnings.catch_warnings(record=True) as rec:
            warnings.simplefilter("always")
            r2 = audit.check_price_unitvalue_redundancy(df, country="SynCountry", units="unitprice")
        assert len(rec) == 0
        assert r2.exceeds_threshold is True
        assert r2.warned is False
        assert r2.already_warned is True

        # Reset restores warning.
        audit.reset_price_redundancy_warnings()
        with pytest.warns(audit.PriceUnitValueRedundancyWarning):
            r3 = audit.check_price_unitvalue_redundancy(df, country="SynCountry", units="unitprice")
        assert r3.warned is True

    def test_exact_90_percent_and_below_are_silent(self):
        df_90 = _make_synth_food_acquired(n_agree=18, n_disagree=2)  # exactly 90.0%
        with warnings.catch_warnings(record=True) as rec:
            warnings.simplefilter("always")
            r90 = audit.check_price_unitvalue_redundancy(df_90, country="SynBound")
        assert len(rec) == 0
        assert r90.agreement_rate == pytest.approx(0.90)
        assert r90.exceeds_threshold is False
        assert r90.warned is False

        df_88 = _make_synth_food_acquired(n_agree=88, n_disagree=12)  # 88% (Serbia-like)
        with warnings.catch_warnings(record=True) as rec2:
            warnings.simplefilter("always")
            r88 = audit.check_price_unitvalue_redundancy(df_88, country="SynSerbiaLike")
        assert len(rec2) == 0
        assert r88.exceeds_threshold is False

    def test_currency_denominated_rows_excluded_by_default(self):
        # 10 real rows (50% agree) + 100 u='Value' rows (100% tautological 1.0):
        # excluding u='Value' must NOT trigger a false-positive >90% warning.
        df = _make_synth_food_acquired(n_agree=10, n_disagree=10, n_currency=100)
        with warnings.catch_warnings(record=True) as rec:
            warnings.simplefilter("always")
            r = audit.check_price_unitvalue_redundancy(df, country="SynCurrency", exclude_currency_units=True)
        assert len(rec) == 0
        assert r.excluded_currency_rows == 100
        assert r.n_comparable == 20
        assert r.agreement_rate == pytest.approx(0.50)

        # Including currency rows flips it above 90% and warns.
        with pytest.warns(audit.PriceUnitValueRedundancyWarning):
            r_inc = audit.check_price_unitvalue_redundancy(df, country="SynCurrencyInc", exclude_currency_units=False)
        assert r_inc.n_comparable == 120
        assert r_inc.agreement_rate == pytest.approx(110 / 120)

    def test_min_comparable_and_reverse_derivation_and_invalid_args(self):
        small = _make_synth_food_acquired(n_agree=5, n_disagree=0)
        with warnings.catch_warnings(record=True) as rec:
            warnings.simplefilter("always")
            r_small = audit.check_price_unitvalue_redundancy(small, country="SynSmall", min_comparable=20)
        assert len(rec) == 0
        assert r_small.exceeds_threshold is False

        rev = _make_synth_food_acquired(n_agree=25, n_disagree=0, reverse_derived_expenditure=True)
        with pytest.warns(audit.PriceUnitValueRedundancyWarning, match="Quantity \\* Price"):
            r_rev = audit.check_price_unitvalue_redundancy(rev, country="SynGhanaLike")
        assert r_rev.agreement_rate == pytest.approx(1.0)

        with pytest.raises(ValueError, match="threshold"):
            audit.check_price_unitvalue_redundancy(small, threshold=1.0)
        with pytest.raises(ValueError, match="min_comparable"):
            audit.check_price_unitvalue_redundancy(small, min_comparable=0)


class TestResidualDecompositionsSynthetic:
    def test_panama_2008_multi_row_mean_vs_ratio(self):
        raw = pd.DataFrame([
            # Singleton -> exact
            {"i": "syn_hh_01", "j": "Rice", "u": "pound", "Quantity": 2.0, "Expenditure": 4.0},
            # Multi-row same price -> exact
            {"i": "syn_hh_02", "j": "Otros", "u": "pound", "Quantity": 1.0, "Expenditure": 2.0},
            {"i": "syn_hh_02", "j": "Otros", "u": "pound", "Quantity": 3.0, "Expenditure": 6.0},
            # Multi-row differing price & qty -> mean(2.0, 4.0)=3.0 != (2+12)/(1+3)=3.5
            {"i": "syn_hh_03", "j": "Otros", "u": "pound", "Quantity": 1.0, "Expenditure": 2.0},
            {"i": "syn_hh_03", "j": "Otros", "u": "pound", "Quantity": 3.0, "Expenditure": 12.0},
        ])
        res = audit.decompose_panama_2008_multi_row(raw)
        assert res["raw_pre_groupby_exact_rate"] == pytest.approx(1.0)
        assert res["n_multi_row_groups"] == 2
        assert res["n_differing_groups"] == 1
        assert res["all_differing_are_multi_row"] is True
        assert res["differing_by_item"] == {"Otros": 1}

    def test_guatemala_2000_harmonized_pair_median_vs_ratio(self):
        raw = pd.DataFrame([
            {"i": "syn_hh_01", "j": "Rice", "Quantity": 2.0, "Expenditure": 6.0},
            # Merged pair ('Bananas'): (q=1, e=2 -> p=2) and (q=3, e=12 -> p=4)
            # median(p)=3.0 vs sum(e)/sum(q)=14/4=3.5
            {"i": "syn_hh_01", "j": "Bananas", "Quantity": 1.0, "Expenditure": 2.0},
            {"i": "syn_hh_01", "j": "Bananas", "Quantity": 3.0, "Expenditure": 12.0},
        ])
        res = audit.decompose_guatemala_2000_pairs(raw)
        assert res["n_singletons"] == 1
        assert res["singleton_diff_count"] == 0
        assert res["n_multi_row_groups"] == 1
        assert res["multi_row_diff_count"] == 1
        assert res["all_differing_are_multi_row"] is True
        assert res["differing_by_item"] == {"Bananas": 1}

    def test_serbia_2007_diary_decomposition(self):
        daily = pd.DataFrame([
            # Single-day -> exact
            {"i": "syn_hh_01", "j": "Bread", "u": "kg", "s": "purchased", "kol": 1.0, "din": 50.0},
            # Multi-day constant daily price -> exact
            {"i": "syn_hh_02", "j": "Bread", "u": "kg", "s": "purchased", "kol": 1.0, "din": 50.0},
            {"i": "syn_hh_02", "j": "Bread", "u": "kg", "s": "purchased", "kol": 2.0, "din": 100.0},
            # Multi-day varying daily prices -> median(50, 100)=75 != 250/3=83.33
            {"i": "syn_hh_03", "j": "Milk", "u": "litar", "s": "purchased", "kol": 1.0, "din": 50.0},
            {"i": "syn_hh_03", "j": "Milk", "u": "litar", "s": "purchased", "kol": 2.0, "din": 200.0},
            # Multi-day with zero-kol positive-din day -> median(50)=50 != 150/1=150
            {"i": "syn_hh_04", "j": "Milk", "u": "litar", "s": "purchased", "kol": 1.0, "din": 50.0},
            {"i": "syn_hh_04", "j": "Milk", "u": "litar", "s": "purchased", "kol": 0.0, "din": 100.0},
        ])
        res = audit.decompose_serbia_2007_diary(daily)
        assert res["single_day_groups"] == 1
        assert res["single_day_diffs"] == 0
        assert res["constant_price_multi_day_groups"] == 1
        assert res["constant_price_multi_day_diffs"] == 0
        assert res["varying_price_multi_day_groups"] == 1
        assert res["varying_price_multi_day_diffs"] == 1
        assert res["zero_kol_pos_din_multi_day_groups"] == 1
        assert res["zero_kol_pos_din_multi_day_diffs"] == 1
        assert res["n_differing_total"] == 2


class TestBuildClosureIsolationAndCacheProbe:
    """Prove zero cache-hash movement statically and dynamically (GH #845 item a)."""

    def test_audit_module_not_imported_by_library_or_builders(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_nonisa_price_provenance_audit"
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

    def test_build_transforms_zero_closure_coupling(self):
        for name, (fn, _tables) in br._BUILD_TRANSFORMS.items():
            parts = br._closure_parts(fn, set())
            assert len(parts) > 0, f"Expected non-empty closure for {name}"
            syms = {p.split("=", 1)[0] for p in parts}
            assert not any("_nonisa_price_provenance_audit" in s for s in syms), name
            assert "lsms_library.transformations.food_prices_from_acquired" not in syms, name

    def test_static_and_dynamic_placement_cache_cost_proof(self):
        probe = audit.probe_cache_closure_placement()
        assert probe["n_configured_countries"] >= 38
        placements = probe["placements"]

        # 1. Shared transformations helpers ARE in GhanaLSS/Ethiopia/Uganda nutrition.py closures.
        for shared_qn in (
            "lsms_library.transformations.food_quantities_from_acquired",
            "lsms_library.transformations._normalize_columns",
            "lsms_library.transformations._check_derived_food_units",
            "lsms_library.transformations.food_kg_factors",
        ):
            assert placements[shared_qn]["framework_import_countries"] == [
                "Ethiopia",
                "GhanaLSS",
                "Uganda",
            ]
            assert placements[shared_qn]["build_transform_callers"] == []

        # 2. Country._finalize_result is in _EXCLUDED_CALLABLES and reaches 0 countries / 0 build transforms.
        fin = placements["lsms_library.country.Country._finalize_result"]
        assert fin["in_excluded_callables"] is True
        assert fin["framework_import_countries"] == []
        assert fin["build_transform_callers"] == []

        # 3. food_prices_from_acquired & _drop_unpriceable reach 0 countries today (not imported by scripts).
        for fp_qn in (
            "lsms_library.transformations.food_prices_from_acquired",
            "lsms_library.transformations._drop_unpriceable",
        ):
            assert placements[fp_qn]["framework_import_countries"] == []
            assert placements[fp_qn]["build_transform_callers"] == []

        # 4. Dynamic _norm mutation probe on the 4 target countries + GhanaLSS nutrition.py check:
        #    mutating _finalize_result or food_prices_from_acquired moves 0 hashes,
        #    whereas mutating _normalize_columns moves GhanaLSS's food_acquired hash.
        hex64 = re.compile(r"^[0-9a-f]{64}$")
        targets = ("Panama", "GhanaLSS", "Guatemala", "Serbia")
        countries = {c: ll.Country(c) for c in targets}

        def _snap():
            br.build_transforms_fingerprint.cache_clear()
            br.framework_imports_fingerprint.cache_clear()
            out = {}
            for c, co in countries.items():
                h = co._table_cache_hash("food_acquired", co.waves)
                assert hex64.match(h), (c, h)
                out[(c, "country")] = h
                w0 = co.waves[0]
                wh = co[w0]._input_hash("food_acquired")
                assert hex64.match(wh), (c, w0, wh)
                out[(c, str(w0))] = wh
            return out

        base = _snap()
        assert base == _snap()  # deterministic

        orig_norm = br._norm

        def _mutate_and_diff(fn):
            qn = f"{fn.__module__}.{fn.__qualname__}"

            def fake_norm(obj):
                s = orig_norm(obj)
                return s + "#__PROBE__" if f"{obj.__module__}.{obj.__qualname__}" == qn else s

            with mock.patch.object(br, "_norm", side_effect=fake_norm):
                after = _snap()
            return sorted(k for k in base if after[k] != base[k])

        assert _mutate_and_diff(country_mod.Country._finalize_result) == []
        assert _mutate_and_diff(tr.food_prices_from_acquired) == []
        moved_shared = _mutate_and_diff(tr._normalize_columns)
        assert ("GhanaLSS", "country") in moved_shared
        assert ("Panama", "country") not in moved_shared
        assert ("Guatemala", "country") not in moved_shared
        assert ("Serbia", "country") not in moved_shared


# ---------------------------------------------------------------------------
# Tier 2: Held-data L1 tests (@pytest.mark.requires_s3)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def panama_fa() -> pd.DataFrame:
    return audit.load_country_food_acquired("Panama")


@pytest.fixture(scope="module")
def ghanalss_fa() -> pd.DataFrame:
    return audit.load_country_food_acquired("GhanaLSS")


@pytest.fixture(scope="module")
def guatemala_fa() -> pd.DataFrame:
    return audit.load_country_food_acquired("Guatemala")


@pytest.fixture(scope="module")
def serbia_fa() -> pd.DataFrame:
    return audit.load_country_food_acquired("Serbia")


@pytest.mark.requires_s3
class TestHeldPriceProvenanceGH845:
    def test_panama_provenance_and_2008_multi_row_reconciliation(self, panama_fa: pd.DataFrame):
        audit.reset_price_redundancy_warnings()
        tbl = audit.summarize_price_agreement_by_wave_source(panama_fa, country="Panama")

        # Non-purchased sources carry 0 Price rows in all 3 waves.
        non_pur = tbl[tbl["s"] != "purchased"]
        assert int(non_pur["n_price_pos"].sum()) == 0

        pur = tbl[tbl["s"] == "purchased"].set_index("t")
        assert int(pur.loc["1997", "n_comparable"]) == 123_015
        assert int(pur.loc["1997", "n_diff_1e4"]) == 0
        assert float(pur.loc["1997", "agree_1e4"]) == pytest.approx(1.0)

        assert int(pur.loc["2003", "n_comparable"]) == 171_536
        assert int(pur.loc["2003", "n_diff_1e4"]) == 0
        assert float(pur.loc["2003", "agree_1e4"]) == pytest.approx(1.0)

        assert int(pur.loc["2008", "n_comparable"]) == 196_295
        assert int(pur.loc["2008", "n_diff_1e4"]) == 8
        assert float(pur.loc["2008", "agree_1e4"]) == pytest.approx(196_287 / 196_295)

        # Raw 2008 pre-groupby reconciliation: all 8 diffs live in 12 j='Otros' multi-row groups.
        dec = audit.decompose_panama_2008_multi_row(audit.load_panama_2008_raw_purchased())
        assert dec["raw_pre_groupby_exact_rate"] == pytest.approx(1.0)
        assert dec["n_multi_row_groups"] == 12
        assert dec["n_differing_groups"] == 8
        assert dec["all_differing_are_multi_row"] is True
        assert dec["differing_by_item"] == {"Otros": 8}

        # Public derivation comparison in memory & >90% diagnostic fires.
        cmp = audit.compare_unitprice_vs_unitvalue(panama_fa, country="Panama")
        assert cmp["n_overlap"] == 483_661
        assert cmp["n_diff"] == 8
        with pytest.warns(audit.PriceUnitValueRedundancyWarning):
            diag = audit.check_price_unitvalue_redundancy(panama_fa, country="Panama")
        assert diag.exceeds_threshold is True
        assert diag.agreement_rate > 0.9999

    def test_ghanalss_elicited_produced_price_and_8h_farmgate_provenance(self, ghanalss_fa: pd.DataFrame):
        audit.reset_price_redundancy_warnings()
        tbl = audit.summarize_price_agreement_by_wave_source(ghanalss_fa, country="GhanaLSS")

        # 0 purchased rows carry Price across all 7 waves; 100% of non-null Price rows are s='produced'.
        pur = tbl[tbl["s"] == "purchased"]
        assert int(pur["n_price_pos"].sum()) == 0
        prod = tbl[tbl["s"] == "produced"].set_index("t")
        assert int(prod.loc["1987-88", "n_price_pos"]) == 0
        assert int(prod.loc["1988-89", "n_price_pos"]) == 0
        # 1991-92 has elicited farmgate Price but Expenditure is deliberately unvalued (0 comparable).
        assert int(prod.loc["1991-92", "n_price_pos"]) == 287_570
        assert int(prod.loc["1991-92", "n_comparable"]) == 0

        # GLSS4..GLSS7: 100% of comparable rows are 8h-farmgate and agree to machine precision.
        expected_comp = {
            "1998-99": 98_370,
            "2005-06": 170_291,
            "2012-13": 197_924,
            "2016-17": 138_755,
        }
        for w, n_exp in expected_comp.items():
            assert int(prod.loc[w, "n_comparable"]) == n_exp
            assert int(prod.loc[w, "n_diff_1e4"]) == 0
            assert prod.loc[w, "derivations"] == {"GhanaLSS::food_acquired::8h-farmgate": n_exp}

        # 2016-17 also has 890 price-only produced rows with missing Quantity (unvalued by 8h-farmgate).
        assert int(prod.loc["2016-17", "n_price_pos"]) - int(prod.loc["2016-17", "n_comparable"]) == 890

        # In-memory unitprice vs unitvalue comparison: 160,399 overlap, only 2 visit-median diffs in 2016-17.
        cmp = audit.compare_unitprice_vs_unitvalue(ghanalss_fa, country="GhanaLSS")
        assert cmp["n_unitprice"] == 190_575
        assert cmp["n_unitvalue"] == 568_130
        assert cmp["n_overlap"] == 160_399
        assert cmp["n_diff"] == 2
        with pytest.warns(audit.PriceUnitValueRedundancyWarning):
            diag = audit.check_price_unitvalue_redundancy(ghanalss_fa, country="GhanaLSS")
        assert diag.exceeds_threshold is True
        assert diag.agreement_rate == pytest.approx(1.0)

    def test_guatemala_2000_residual_explained_by_three_merged_item_pairs(self, guatemala_fa: pd.DataFrame):
        audit.reset_price_redundancy_warnings()
        tbl = audit.summarize_price_agreement_by_wave_source(guatemala_fa, country="Guatemala")
        assert int(tbl[tbl["s"] != "purchased"]["n_price_pos"].sum()) == 0
        pur = tbl[tbl["s"] == "purchased"].iloc[0]
        assert int(pur["n_comparable"]) == 191_790
        assert int(pur["n_diff_1e4"]) == 4_445
        assert float(pur["agree_1e4"]) == pytest.approx(187_345 / 191_790)

        dec = audit.decompose_guatemala_2000_pairs(audit.load_guatemala_2000_raw_purchased())
        assert dec["raw_purchased_rows"] == 197_505
        assert dec["n_singletons"] == 186_075
        assert dec["singleton_diff_count"] == 0
        assert dec["singleton_max_rel"] < 1e-6  # float32 precision only
        assert dec["n_multi_row_groups"] == 5_715
        assert dec["multi_row_diff_count"] == 4_445
        assert dec["all_differing_are_multi_row"] is True
        assert dec["differing_by_item"] == {"Bananas": 2_261, "Beef": 2_062, "Pork": 122}

        with pytest.warns(audit.PriceUnitValueRedundancyWarning):
            diag = audit.check_price_unitvalue_redundancy(guatemala_fa, country="Guatemala")
        assert diag.exceeds_threshold is True
        assert diag.agreement_rate == pytest.approx(187_345 / 191_790)

    def test_serbia_2007_residual_explained_by_seven_day_diary_median(self, serbia_fa: pd.DataFrame):
        audit.reset_price_redundancy_warnings()
        tbl = audit.summarize_price_agreement_by_wave_source(serbia_fa, country="Serbia").set_index("s")
        assert int(tbl.loc["purchased", "n_comparable"]) == 165_179
        assert int(tbl.loc["produced", "n_comparable"]) == 21_497
        assert int(tbl.loc["inkind", "n_comparable"]) == 9_603
        assert float(tbl.loc["inkind", "agree_1e4"]) > 0.95
        assert float(tbl.loc["produced", "agree_1e4"]) > 0.91
        assert float(tbl.loc["purchased", "agree_1e4"]) < 0.88

        dec = audit.decompose_serbia_2007_diary(audit.load_serbia_2007_raw_daily())
        assert dec["n_comparable_groups"] == 196_279
        assert dec["single_day_groups"] == 92_629
        assert dec["single_day_diffs"] == 0
        assert dec["constant_price_multi_day_groups"] == 71_294
        assert dec["constant_price_multi_day_diffs"] == 0
        assert dec["varying_price_multi_day_groups"] == 32_352
        assert dec["varying_price_multi_day_diffs"] == 22_542
        assert dec["zero_kol_pos_din_multi_day_groups"] == 4
        assert dec["zero_kol_pos_din_multi_day_diffs"] == 4
        assert dec["n_differing_total"] == 22_546

        # Pooled Serbia sits at 88.52% (below >90% at rtol=1e-4) -> silent pooled,
        # but warns at rtol=1e-2 (90.19%) and on inkind/produced slices (>90%).
        with warnings.catch_warnings(record=True) as rec:
            warnings.simplefilter("always")
            diag_pooled = audit.check_price_unitvalue_redundancy(serbia_fa, country="Serbia", rtol=1e-4)
        assert len(rec) == 0
        assert diag_pooled.exceeds_threshold is False
        assert diag_pooled.agreement_rate == pytest.approx(0.885155, abs=1e-4)

        with pytest.warns(audit.PriceUnitValueRedundancyWarning):
            diag_1e2 = audit.check_price_unitvalue_redundancy(serbia_fa, country="Serbia_1e2", rtol=1e-2)
        assert diag_1e2.exceeds_threshold is True
        assert diag_1e2.agreement_rate > 0.90

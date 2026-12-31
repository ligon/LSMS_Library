"""GH #1118: Pre-ruling contract & empirical audit of GhanaLSS plot_inputs missing u.

Covers:
* Offline synthetic unit tests for the 3-way missing-unit classification
  (``not_asked_cost_only``, ``unmapped_or_blank_unit_code``,
  ``mixed_unit_duplicate_collapse``), ``Country`` vs ``Feature`` ``u``-column
  alignment, downstream consumer invariance (``seed_kg``, ``nitrogen_kg``,
  Site Q ``quantity_audit``, ``crop_expenditures``), and AST /
  ``_BUILD_TRANSFORMS`` isolation.
* ``@pytest.mark.requires_s3`` held-data tests on ``GhanaLSS`` (``1987-88``,
  ``1988-89``) pinning exact total rows (11,282), exact Category 1/2/3 counts
  (8,755 / 0 / 8), exact ``Wave`` / ``Country`` / ``Feature`` ``u`` alignment,
  and downstream invariance across Options A, B, and C (zero household IDs).
"""
from __future__ import annotations

import ast
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import (
    Country,
    Feature,
    _build_registry,
    _ghanalss_plot_inputs_unit_audit as audit,
    country as country_mod,
    crop_expenditures,
    feature as feature_mod,
    local_tools,
    quantity_audit,
    transformations,
)
from lsms_library.country import Wave

REPO_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = REPO_ROOT / "lsms_library"
HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Offline synthetic unit tests
# ---------------------------------------------------------------------------


def _synthetic_precollapse_frame() -> pd.DataFrame:
    """Build a synthetic pre-collapse frame exercising all 3 missing-u mechanisms."""
    rows = [
        # Category 1: never-asked crop spend-only block (Seed, duplicate -> summed Cost)
        dict(
            t="1988-89", i="hh_syn_1", plot_id=audit.FARM_LEVEL,
            input="Seed", j="Maize", Quantity=np.nan, u=pd.NA, Cost=500.0, raw_u_code=pd.NA,
        ),
        dict(
            t="1988-89", i="hh_syn_1", plot_id=audit.FARM_LEVEL,
            input="Seed", j="Maize", Quantity=np.nan, u=pd.NA, Cost=300.0, raw_u_code=pd.NA,
        ),
        # Category 1: never-asked crop marketing block (Containers)
        dict(
            t="1988-89", i="hh_syn_1", plot_id=audit.FARM_LEVEL,
            input="Containers", j="Cocoa", Quantity=np.nan, u=pd.NA, Cost=400.0, raw_u_code=pd.NA,
        ),
        # Category 1: never-asked Q43-44 household expense
        dict(
            t="1988-89", i="hh_syn_1", plot_id=audit.FARM_LEVEL,
            input="Equipment rental", j=audit.NOT_CROP_SPECIFIC,
            Quantity=np.nan, u=pd.NA, Cost=1200.0, raw_u_code=pd.NA,
        ),
        # Category 2a: quantity+unit block with BLANK raw unit code
        dict(
            t="1988-89", i="hh_syn_2", plot_id=audit.FARM_LEVEL,
            input="Fertilizer", j="Maize", Quantity=10.0, u=pd.NA, Cost=900.0, raw_u_code=pd.NA,
        ),
        # Category 2b: quantity+unit block with UNMAPPED NUMERIC raw unit code (masked to pd.NA)
        dict(
            t="1988-89", i="hh_syn_3", plot_id=audit.FARM_LEVEL,
            input="Manure", j="Cassava", Quantity=4.0, u=pd.NA, Cost=0.0, raw_u_code="99",
        ),
        # Category 3: mixed-unit duplicate collapse (Pesticide or Herbicide, Litre vs Gallon)
        dict(
            t="1988-89", i="hh_syn_4", plot_id=audit.FARM_LEVEL,
            input="Pesticide or Herbicide", j="Cocoa", Quantity=2.0, u="Litre", Cost=1000.0, raw_u_code="14",
        ),
        dict(
            t="1988-89", i="hh_syn_4", plot_id=audit.FARM_LEVEL,
            input="Pesticide or Herbicide", j="Cocoa", Quantity=1.0, u="Gallon", Cost=500.0, raw_u_code="15",
        ),
        # Present unit: same-unit duplicate collapse (Fertilizer, Kilogram + Kilogram -> summed)
        dict(
            t="1988-89", i="hh_syn_5", plot_id=audit.FARM_LEVEL,
            input="Fertilizer", j="Cocoa", Quantity=20.0, u="Kilogram", Cost=2000.0, raw_u_code="2",
        ),
        dict(
            t="1988-89", i="hh_syn_5", plot_id=audit.FARM_LEVEL,
            input="Fertilizer", j="Cocoa", Quantity=5.0, u="Kilogram", Cost=500.0, raw_u_code="2",
        ),
        # Present unit: single valid Kilogram Fertilizer row
        dict(
            t="1987-88", i="hh_syn_6", plot_id=audit.FARM_LEVEL,
            input="Fertilizer", j="Maize", Quantity=50.0, u="Kilogram", Cost=4000.0, raw_u_code="2",
        ),
    ]
    df = pd.DataFrame(rows)
    df["u"] = df["u"].astype("string")
    df["raw_u_code"] = df["raw_u_code"].astype("string")
    return df


def test_synthetic_three_way_missing_unit_classification():
    pre = audit.classify_precollapse_units(_synthetic_precollapse_frame())
    assert pre["raw_unit_status"].value_counts().to_dict() == {
        audit.CATEGORY_PRESENT: 5,
        audit.CATEGORY_NOT_ASKED: 4,
        "blank_unit_code": 1,
        "unmapped_numeric_code": 1,
    }

    collapsed, cats = audit.collapse_precollapse_like_script(pre)
    assert len(collapsed) == 8
    assert collapsed.index.is_unique

    # Category counts after collapse:
    # 3 not_asked_cost_only (Seed dup collapsed, Containers, Equipment rental)
    # 2 unmapped_or_blank_unit_code (blank Fertilizer, unmapped numeric 99 Manure)
    # 1 mixed_unit_duplicate_collapse (Pesticide Litre vs Gallon)
    # 2 present_unit (same-unit Fertilizer dup + single Fertilizer)
    assert {c: int((cats == c).sum()) for c in audit.ALL_CATEGORIES} == {
        audit.CATEGORY_NOT_ASKED: 3,
        audit.CATEGORY_UNMAPPED_OR_BLANK: 2,
        audit.CATEGORY_MIXED_DUPLICATE: 1,
        audit.CATEGORY_PRESENT: 2,
        audit.CATEGORY_INDETERMINATE: 0,
    }

    # Mixed-unit duplicate drops Quantity & u to NA while summing Cost
    mixed_row = collapsed.loc[("1988-89", "hh_syn_4", audit.FARM_LEVEL, "Pesticide or Herbicide", "Cocoa")]
    assert pd.isna(mixed_row["Quantity"])
    assert pd.isna(mixed_row["u"])
    assert mixed_row["Cost"] == 1500.0
    assert cats.loc[("1988-89", "hh_syn_4", audit.FARM_LEVEL, "Pesticide or Herbicide", "Cocoa")] == (
        audit.CATEGORY_MIXED_DUPLICATE
    )

    # Same-unit duplicate sums Quantity and Cost and keeps unit
    same_row = collapsed.loc[("1988-89", "hh_syn_5", audit.FARM_LEVEL, "Fertilizer", "Cocoa")]
    assert same_row["Quantity"] == 25.0
    assert same_row["u"] == "Kilogram"
    assert same_row["Cost"] == 2500.0
    assert cats.loc[("1988-89", "hh_syn_5", audit.FARM_LEVEL, "Fertilizer", "Cocoa")] == (
        audit.CATEGORY_PRESENT
    )

    # Pre-collapse lineage matches direct mixed_keys classification
    cats_from_pre = audit.classify_served_missing_units(collapsed, precollapse_df=pre)
    pd.testing.assert_series_equal(cats_from_pre, cats)

    # Summary table contains aggregate columns only (no household IDs)
    summary = audit.summarize_missing_unit_categories(collapsed, cats)
    assert "i" not in summary.columns
    assert int(summary["rows"].sum()) == len(collapsed)


def test_missing_unit_without_lineage_is_indeterminate_and_option_a_refuses():
    collapsed, cats = audit.collapse_precollapse_like_script(_synthetic_precollapse_frame())
    bare = audit.classify_served_missing_units(collapsed)
    # the served frame alone cannot separate the blank code from the mixed collapse
    assert int((bare == audit.CATEGORY_INDETERMINATE).sum()) == 3
    assert not (bare == audit.CATEGORY_UNMAPPED_OR_BLANK).any()
    for categories in (None, bare):
        with pytest.raises(ValueError):
            audit.apply_policy_option(collapsed, "A", categories=categories, mixed_as_unknown=False)
    out = audit.apply_policy_option(collapsed, "A", categories=cats, mixed_as_unknown=False)
    assert int((out["u"] == transformations.U_UNKNOWN).sum()) == 2


def test_raw_codes_that_fail_to_decode_are_not_called_blank():
    pre = _synthetic_precollapse_frame().iloc[[4, 4, 4, 4]].reset_index(drop=True)
    pre["raw_u_code"] = pd.array([pd.NA, "nan", "99", "Botle"], dtype="string")
    got = audit.classify_precollapse_units(pre)["raw_unit_status"].tolist()
    assert got == ["blank_unit_code", "blank_unit_code", "unmapped_numeric_code", "undecoded_text_code"]
    got = audit.classify_precollapse_units(pre.drop(columns="raw_u_code"))["raw_unit_status"]
    assert set(got) == {audit.CATEGORY_INDETERMINATE}


def test_all_missing_cost_is_not_zero_and_a_partly_labelled_group_keeps_its_unit():
    pre = _synthetic_precollapse_frame().iloc[[8, 9]].reset_index(drop=True)
    pre["Cost"] = np.nan
    pre.loc[1, "u"] = pd.NA
    collapsed, cats = audit.collapse_precollapse_like_script(pre)
    assert collapsed[["Quantity", "u"]].to_numpy().tolist() == [[25.0, "Kilogram"]]  # as the script does
    summary = audit.summarize_missing_unit_categories(collapsed, cats)
    assert summary["cost_sum"].isna().all() and summary["cost_notna"].tolist() == [0]


def test_layer_comparison_by_key_sees_a_transposed_cost():
    collapsed, _ = audit.collapse_precollapse_like_script(_synthetic_precollapse_frame())
    served = collapsed.copy()
    served["u"] = served["u"].replace({"Kilogram": "Kg"}).fillna(transformations.U_UNKNOWN)
    clean = audit.compare_layer_by_key(collapsed, served)
    assert clean == {"matched": 8, "only_reconstructed": 0, "only_served": 0,
                     "u_mismatch": 0, "quantity_mismatch": 0, "cost_mismatch": 0}
    swapped = served.copy()
    swapped["Cost"] = served["Cost"].to_numpy()[::-1]
    assert audit.compare_layer_by_key(collapsed, swapped)["cost_mismatch"] > 0
    assert audit.compare_layer_by_key(collapsed, served.iloc[1:])["only_reconstructed"] == 1


def test_synthetic_country_vs_feature_u_column_alignment_and_kilogram_remap():
    pre = _synthetic_precollapse_frame()
    wave_df, cats = audit.collapse_precollapse_like_script(pre)

    # Verify map_index only renames u when u is an INDEX level, not when u is a COLUMN
    col_after_map = local_tools.map_index(wave_df.copy())
    assert int(col_after_map["u"].isna().sum()) == 6
    idx_frame = wave_df.set_index("u", append=True)
    idx_after_map = local_tools.map_index(idx_frame)
    idx_u = pd.Series(idx_after_map.index.get_level_values("u"), dtype="string")
    assert int(idx_u.isna().sum()) == 0
    assert int(idx_u.eq(transformations.U_UNKNOWN).sum()) == 6

    # Country._apply_categorical_mappings remaps Kilogram -> Kg on column u, keeping <NA>
    gha = Country("GhanaLSS")
    country_df = gha._apply_categorical_mappings(wave_df.copy(), protect_u_sentinels=False)
    country_df.attrs["country"] = "GhanaLSS"
    country_df.attrs["unit_kg"] = {"GhanaLSS": gha._unit_kg_factors()}
    assert int(country_df["u"].isna().sum()) == 6
    assert int((country_df["u"] == "Kg").sum()) == 2
    assert int((country_df["u"] == "Kilogram").sum()) == 0

    # Feature promotes column u into index and fills all 6 nulls with U_UNKNOWN
    canon_levels = list(country_mod._canonical_index_levels()["plot_inputs"])
    sentinels = feature_mod._missing_level_sentinels("plot_inputs")
    rep: dict = {}
    feature_df = feature_mod._align_to_canonical_levels(
        country_df, canon_levels, sentinels, "GhanaLSS", "plot_inputs", report=rep
    )
    feature_df.attrs["canonical_alignment"] = rep
    assert "u" in feature_df.index.names
    assert "u" not in feature_df.columns
    assert rep["promoted"]["GhanaLSS"]["u"] == 6
    feat_u = pd.Series(feature_df.index.get_level_values("u"), dtype="string")
    assert int(feat_u.eq(transformations.U_UNKNOWN).sum()) == 6

    cmp = audit.compare_layer_u_distributions(
        {"1987-88": wave_df.xs("1987-88", level="t", drop_level=False),
         "1988-89": wave_df.xs("1988-89", level="t", drop_level=False)},
        country_df,
        feature_df,
    )
    assert cmp["country_u_location"] == "column"
    assert cmp["feature_u_location"] == "index"
    assert cmp["wave_null_u"] == 6
    assert cmp["country_null_u"] == 6
    assert cmp["country_unknown_u"] == 0
    assert cmp["feature_null_u"] == 0
    assert cmp["feature_unknown_u"] == 6
    assert cmp["kilogram_to_kg_remapped"] == 2


def test_synthetic_downstream_invariance_between_na_and_unknown_on_nan_quantity_rows():
    """On Quantity=NaN rows, seed_kg / nitrogen_kg / quantity_audit are invariant to u=<NA> vs 'Unknown'."""
    rows = [
        # Cost-only Seed rows (Quantity = NaN, u = <NA>)
        dict(t="1987-88", i="hh_1", plot_id=audit.FARM_LEVEL, input="Seed", j="Maize", Quantity=np.nan, u=pd.NA, Cost=500.0),
        dict(t="1988-89", i="hh_2", plot_id=audit.FARM_LEVEL, input="Seed", j="Cocoa", Quantity=np.nan, u=pd.NA, Cost=700.0),
        # Cost-only household expense row (Q43-44)
        dict(t="1988-89", i="hh_2", plot_id=audit.FARM_LEVEL, input="Animal rental", j=audit.NOT_CROP_SPECIFIC, Quantity=np.nan, u=pd.NA, Cost=300.0),
        # Mixed-unit collapsed Pesticide row (Quantity = NaN, u = <NA>)
        dict(t="1988-89", i="hh_3", plot_id=audit.FARM_LEVEL, input="Pesticide or Herbicide", j="Cocoa", Quantity=np.nan, u=pd.NA, Cost=1500.0),
        # Valid Fertilizer Kg row (Quantity = 50, u = Kg)
        dict(t="1987-88", i="hh_1", plot_id=audit.FARM_LEVEL, input="Fertilizer", j="Maize", Quantity=50.0, u="Kg", Cost=4000.0),
        # Valid Manure row (organic, refused N share)
        dict(t="1988-89", i="hh_2", plot_id=audit.FARM_LEVEL, input="Manure", j="Cassava", Quantity=10.0, u="Basket", Cost=0.0),
    ]
    df = pd.DataFrame(rows)
    df["u"] = df["u"].astype("string")
    df = df.set_index(list(audit.KEY_COLS)).sort_index()
    df.attrs["country"] = "GhanaLSS"
    df.attrs["unit_kg"] = {"GhanaLSS": {"quintal": 100.0}}

    mixed_keys = {("1988-89", "hh_3", audit.FARM_LEVEL, "Pesticide or Herbicide", "Cocoa")}
    cats = audit.classify_served_missing_units(df, mixed_keys=mixed_keys)
    policy = audit.compare_policy_options(df, categories=cats, country="GhanaLSS")

    assert policy["baseline"]["country_null_u"] == 4
    assert policy["option_A_mixed_unknown"]["country_null_u"] == 3
    assert policy["option_A_mixed_unknown"]["country_unknown_u"] == 1
    assert policy["option_A_mixed_unknown"]["expense_rows_keep_null_unit"] is True
    assert policy["option_A_mixed_na"]["country_null_u"] == 4
    assert policy["option_A_mixed_na"]["expense_rows_keep_null_unit"] is True
    assert policy["option_B_all_unknown"]["country_null_u"] == 0
    assert policy["option_B_all_unknown"]["country_unknown_u"] == 4
    assert policy["option_B_all_unknown"]["feature_promoted_null_u"] == 0
    assert policy["option_B_all_unknown"]["expense_rows_keep_null_unit"] is False

    for opt_name, rec in policy.items():
        assert rec["feature_frame_equal_to_baseline"] is True, opt_name
        assert rec["seed_kg_equal_to_baseline"] is True, opt_name
        assert rec["nitrogen_kg_equal_to_baseline"] is True, opt_name
        assert rec["nitrogen_explicit_equal_to_baseline"] is True, opt_name
        assert rec["feature_consumers_equal_to_country"] is True, opt_name
        assert rec["quantity_audit_report_count"] == 0, opt_name
        assert rec["consumers"]["crop_expenditures_supported"] is False
        assert rec["consumers"]["seed_kg_rows"] == 0
        assert rec["consumers"]["seed_partial_plots"]["lines_omitted"]["missing_quantity"] == 2
        assert rec["consumers"]["seed_partial_plots"]["lines_omitted"]["missing_unit"] == 0
        assert rec["consumers"]["nitrogen_kg_explicit_fert_sum"] == pytest.approx(10.0)


def test_zero_build_transforms_closure_coupling_and_no_runtime_imports():
    """No build closure and no library module reaches the diagnostic module."""
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f"empty closure parts for {name}"
        joined = "\n".join(parts)
        assert "_ghanalss_plot_inputs_unit_audit" not in joined, (
            f"audit module leaked into _BUILD_TRANSFORMS closure for {name}"
        )

    # AST scan across lsms_library/ to prove no framework or country file imports this module
    audit_path = Path(audit.__file__).resolve()
    importers: list[str] = []
    for py_path in sorted(PACKAGE_ROOT.rglob("*.py")):
        if py_path.resolve() == audit_path:
            continue
        source = py_path.read_text(encoding="utf-8")
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if "_ghanalss_plot_inputs_unit_audit" in alias.name:
                        importers.append(py_path.relative_to(REPO_ROOT).as_posix())
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                if "_ghanalss_plot_inputs_unit_audit" in mod or any(
                    alias.name == "_ghanalss_plot_inputs_unit_audit" for alias in node.names
                ):
                    importers.append(py_path.relative_to(REPO_ROOT).as_posix())
    assert importers == [], f"unexpected runtime import(s): {importers}"


def test_cache_hashes_are_deterministic_64_hex_without_hardcoded_digests():
    """Verify GhanaLSS wave and country cache hashes are deterministic 64-char hex."""
    gha = Country("GhanaLSS")
    c_hash_1 = gha._table_cache_hash("plot_inputs", gha.waves)
    c_hash_2 = gha._table_cache_hash("plot_inputs", gha.waves)
    assert c_hash_1 == c_hash_2
    assert isinstance(c_hash_1, str) and HEX64_RE.match(c_hash_1)

    for wname in audit.WAVES:
        w = Wave(wname, wname, gha)
        w_hash_1 = w._input_hash("plot_inputs")
        w_hash_2 = w._input_hash("plot_inputs")
        assert w_hash_1 == w_hash_2
        assert isinstance(w_hash_1, str) and HEX64_RE.match(w_hash_1)


def test_no_forbidden_tokens_or_hardcoded_hashes_in_audit_and_test_files():
    """Guard against hardcoded 64-hex hashes, host paths, or runtime skips."""
    this_file = Path(__file__).resolve()
    audit_file = Path(audit.__file__).resolve()
    ledger_file = REPO_ROOT / ".coder" / "ledger" / "1118-ghanalss-plot-inputs-cost-only-unit.md"

    hex_literal_re = re.compile(r"\b[0-9a-f]{64}\b")
    forbidden_tokens = ("/" + "local" + "/", "/" + "global" + "/", "SUCODER" + "_")
    for path in (this_file, audit_file, ledger_file):
        text = path.read_text(encoding="utf-8")
        for token in forbidden_tokens:
            assert token not in text, f"forbidden host token in {path.name}"
        if path == this_file:
            assert not hex_literal_re.search(text), "hardcoded 64-char hex digest in test file"
            tree = ast.parse(text)
            for node in ast.walk(tree):
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                    assert node.func.attr not in ("skip", "importorskip"), (
                        f"undeclared runtime pytest.{node.func.attr} in test file"
                    )


# ---------------------------------------------------------------------------
# Held-data tests on GhanaLSS 1987-88 & 1988-89 (loaded ONCE per module)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def ghanalss_audit_bundle():
    """Load Country and Feature plot_inputs ONCE for the entire module."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        gha = Country("GhanaLSS")
        country_df = gha.plot_inputs()
        feature_df = Feature("plot_inputs")(["GhanaLSS"])
        wave_frames = {w: gha[w].grab_data("plot_inputs") for w in audit.WAVES}
    report = audit.run_ghanalss_audit(
        country_df=country_df,
        feature_df=feature_df,
        wave_frames=wave_frames,
    )
    return {
        "country_df": country_df,
        "feature_df": feature_df,
        "wave_frames": wave_frames,
        "report": report,
    }


@pytest.mark.requires_s3
def test_held_ghanalss_plot_inputs_total_rows_and_three_category_counts(ghanalss_audit_bundle):
    rep = ghanalss_audit_bundle["report"]
    c_df = ghanalss_audit_bundle["country_df"]
    f_df = ghanalss_audit_bundle["feature_df"]
    w_frames = ghanalss_audit_bundle["wave_frames"]

    assert len(c_df) == 11282
    assert len(f_df) == 11282
    assert len(w_frames["1987-88"]) == 5196
    assert len(w_frames["1988-89"]) == 6086

    # Exact 3-category missing-unit counts across Country and Feature
    expected_cats = {
        audit.CATEGORY_NOT_ASKED: 8755,
        audit.CATEGORY_UNMAPPED_OR_BLANK: 0,
        audit.CATEGORY_MIXED_DUPLICATE: 8,
        audit.CATEGORY_PRESENT: 2519,
        audit.CATEGORY_INDETERMINATE: 0,
    }
    assert rep["country_category_counts"] == expected_cats
    assert rep["feature_category_counts"] == expected_cats

    # Per-wave exact breakdown from raw traces
    tr87 = rep["raw_traces"]["1987-88"]
    tr88 = rep["raw_traces"]["1988-89"]
    assert tr87["precollapse_rows"] == 5196
    assert tr87["collapsed_rows"] == 5196
    assert tr87["duplicate_groups"] == 0
    assert tr87["mixed_unit_groups"] == 0
    assert tr87["category_counts"] == {
        audit.CATEGORY_NOT_ASKED: 3997,
        audit.CATEGORY_UNMAPPED_OR_BLANK: 0,
        audit.CATEGORY_MIXED_DUPLICATE: 0,
        audit.CATEGORY_PRESENT: 1199,
        audit.CATEGORY_INDETERMINATE: 0,
    }

    assert tr88["precollapse_rows"] == 6103
    assert tr88["collapsed_rows"] == 6086
    assert tr88["duplicate_groups"] == 16
    assert tr88["extra_duplicate_lines"] == 17
    assert tr88["mixed_unit_groups"] == 8
    assert tr88["category_counts"] == {
        audit.CATEGORY_NOT_ASKED: 4758,
        audit.CATEGORY_UNMAPPED_OR_BLANK: 0,
        audit.CATEGORY_MIXED_DUPLICATE: 8,
        audit.CATEGORY_PRESENT: 1320,
        audit.CATEGORY_INDETERMINATE: 0,
    }

    # Every layer matches the raw reconstruction key by key, not only in total
    for layer in ("country", "feature"):
        assert rep["layer_by_key"][layer] == {
            "matched": 11282, "only_reconstructed": 0, "only_served": 0,
            "u_mismatch": 0, "quantity_mismatch": 0, "cost_mismatch": 0,
        }, layer
    assert tr87["partly_labelled_groups"] == tr88["partly_labelled_groups"] == 0

    # Unit codes in the quantity+unit blocks: rows with a valid crop, then ALL
    # raw rows before any formatting
    for tr in (tr87, tr88):
        bs = tr["block_summary"]
        qty_blocks = bs[bs["block_kind"] == "quantity_unit"]
        assert int(qty_blocks["blank_u_rows"].sum()) == 0
        assert int(qty_blocks["unmapped_numeric_u_rows"].sum()) == 0
        for col in ("raw_fractional_u_rows", "raw_nonnumeric_u_rows",
                    "raw_blank_u_rows", "raw_code_not_in_table_rows"):
            assert int(qty_blocks[col].sum()) == 0, col

    # Verify exact per-input counts for Category 1 never-asked blocks
    cat_tbl = rep["category_table"]
    cat1_by_input = (
        cat_tbl[cat_tbl["category"] == audit.CATEGORY_NOT_ASKED]
        .groupby("input")["rows"]
        .sum()
        .to_dict()
    )
    assert cat1_by_input == {
        "Seed": 4371,
        "Containers": 2393,
        "Transport": 872,
        "Storage": 360,
        "Equipment rental": 462,
        "Animal rental": 167,
        "Other production expense": 96,
        "Fuel and electricity": 21,
        "Maintenance and repair": 7,
        "Irrigation": 6,
    }

    # Verify all 8 Category 3 rows are 1988-89 Pesticide or Herbicide
    cat3 = cat_tbl[cat_tbl["category"] == audit.CATEGORY_MIXED_DUPLICATE]
    assert len(cat3) == 1
    assert cat3.iloc[0]["t"] == "1988-89"
    assert cat3.iloc[0]["input"] == "Pesticide or Herbicide"
    assert int(cat3.iloc[0]["rows"]) == 8


@pytest.mark.requires_s3
def test_held_ghanalss_wave_country_feature_u_alignment(ghanalss_audit_bundle):
    lc = ghanalss_audit_bundle["report"]["layer_comparison"]

    assert lc["wave_u_location"] == {"1987-88": "column", "1988-89": "column"}
    assert lc["country_u_location"] == "column"
    assert lc["feature_u_location"] == "index"

    # Wave & Country retain all 8,763 <NA> (Country._finalize_result only runs map_index on index 'u')
    assert lc["wave_null_u"] == 8763
    assert lc["country_null_u"] == 8763
    assert lc["country_unknown_u"] == 0

    # Feature promotes column u to index and fills all 8,763 nulls with 'Unknown'
    assert lc["feature_null_u"] == 0
    assert lc["feature_unknown_u"] == 8763
    assert lc["feature_canonical_alignment"]["promoted"]["GhanaLSS"]["u"] == 8763

    # Country._apply_categorical_mappings remaps Kilogram (152 + 164 = 316) -> Kg
    assert lc["kilogram_to_kg_remapped"] == 316
    u_tbl = lc["u_table"].set_index("u")
    assert int(u_tbl.loc["Kilogram", "wave_total"]) == 316
    assert int(u_tbl.loc["Kilogram", "country"]) == 0
    assert int(u_tbl.loc["Kg", "country"]) == 316
    assert int(u_tbl.loc["Kg", "feature"]) == 316
    assert int(u_tbl.loc["All", "country"]) == 16
    assert int(u_tbl.loc["All", "feature"]) == 16


@pytest.mark.requires_s3
def test_held_ghanalss_downstream_invariance_across_policy_options(ghanalss_audit_bundle):
    policy = ghanalss_audit_bundle["report"]["policy_comparison"]

    assert policy["baseline"]["country_null_u"] == 8763
    assert policy["baseline"]["feature_promoted_null_u"] == 8763
    assert policy["baseline"]["expense_rows_keep_null_unit"] is True

    assert policy["option_A_mixed_unknown"]["country_null_u"] == 8755
    assert policy["option_A_mixed_unknown"]["country_unknown_u"] == 8
    assert policy["option_A_mixed_unknown"]["feature_promoted_null_u"] == 8755
    assert policy["option_A_mixed_unknown"]["expense_rows_keep_null_unit"] is True

    assert policy["option_A_mixed_na"]["country_null_u"] == 8763
    assert policy["option_A_mixed_na"]["country_unknown_u"] == 0
    assert policy["option_A_mixed_na"]["feature_promoted_null_u"] == 8763
    assert policy["option_A_mixed_na"]["expense_rows_keep_null_unit"] is True

    assert policy["option_B_all_unknown"]["country_null_u"] == 0
    assert policy["option_B_all_unknown"]["country_unknown_u"] == 8763
    assert policy["option_B_all_unknown"]["feature_promoted_null_u"] == 0
    assert policy["option_B_all_unknown"]["expense_rows_keep_null_unit"] is False

    for opt_name, rec in policy.items():
        assert rec["feature_frame_equal_to_baseline"] is True, opt_name
        assert rec["seed_kg_equal_to_baseline"] is True, opt_name
        assert rec["nitrogen_kg_equal_to_baseline"] is True, opt_name
        assert rec["nitrogen_explicit_equal_to_baseline"] is True, opt_name
        assert rec["feature_consumers_equal_to_country"] is True, opt_name
        assert rec["quantity_audit_report_count"] == 0, opt_name
        assert rec["consumers"]["crop_expenditures_supported"] is False
        assert rec["consumers"]["seed_kg_rows"] == 0
        # seed_kg and default nitrogen_kg serve nothing here: no evidence either way
        # GH #2793 (ruling 2026-12-31): ``Gallon`` is a declared volume, read by
        # the crop ladder too.  12 fertilizer lines bought by the gallon (40
        # gallons, 8 households) gain a mass: 103 -> 110 plots, 885.9 ->
        # 922.27 kg N at the illustrative 0.20 share.
        assert rec["compared_rows"] == {
            "seed_kg": 0, "nitrogen_kg": 0, "nitrogen_kg_explicit_fert": 110,
        }, opt_name
        assert rec["consumers"]["seed_partial_plots"]["lines"] == 4371
        assert rec["consumers"]["seed_partial_plots"]["plots_none"] == 2403
        assert rec["consumers"]["seed_partial_plots"]["lines_omitted"]["missing_quantity"] == 4371
        assert rec["consumers"]["seed_partial_plots"]["lines_omitted"]["missing_unit"] == 0
        assert rec["consumers"]["nitrogen_kg_rows"] == 0
        assert rec["consumers"]["nitrogen_kg_explicit_fert_rows"] == 110
        assert rec["consumers"]["nitrogen_kg_explicit_fert_sum"] == pytest.approx(922.26872)

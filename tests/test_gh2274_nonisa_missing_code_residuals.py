"""Diagnostic and regression tests for GH #2274 non-ISA missing-code residuals.

Covers:
  * Fast offline synthetic unit tests (zero S3 / L1 blobs, zero real household
    IDs) verifying:
      - Item 1 (Guyana ``DRBLS.dta``): wide-block single-cell ``999`` /
        ``9,999`` vs multi-row detail sums (``500 + 499``) vs multi-block
        ``31/31a/31b`` sums, out-of-sample ``COVERN`` drops, and peer statistics.
      - Item 2 (Panama 2008 ``05alimentos.dta``): ``Quantity == 999`` provenance
        (single raw purchased cell vs ``u='Value'`` ``s11a6c`` vs multi-product
        sum), ``>= 99999`` blanking, and ``s11a11c`` + ``s11a11d`` double-
        ``'other'`` duplication vs deduplication across 4-flag combinations.
      - Item 3 (South Africa 1993 ``M2_NFS4.dta``): negative-code (``-4``,
        ``-3``, ``-1``) + zero raw-vs-served reconciliation, duplicate
        ``(hhid, dura_c)`` and ``STRATA2`` orphan detection, and companion-file
        negative sentinel tabulation.
  * Offline zero-hash-coupling proof: AST scan verifying no other module under
    ``lsms_library/`` imports ``_nonisa_missing_residuals_audit``,
    ``_BUILD_TRANSFORMS`` closure check verifying zero coupling, and
    deterministic 64-hex cache-hash format checks without hardcoded hashes.
  * ``@pytest.mark.requires_s3`` held-data integration tests pinning the exact
    empirical counts for Guyana 1992, Panama 2008, and South Africa 1993
    without real household identifiers.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library
from lsms_library import Country, _build_registry
from lsms_library import _nonisa_missing_residuals_audit as audit

_HEX64 = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Fast offline synthetic unit tests (no S3 / no L1 blobs / no real HH IDs)
# ---------------------------------------------------------------------------


def _synthetic_guyana_frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Synthetic wide DRBLS + COVERN frames exercising single-cell vs sum hits."""
    covern = pd.DataFrame(
        [
            {"NEWID": 10000101, "ED": 100, "SN": 1, "HH": 1},
            {"NEWID": 10000102, "ED": 100, "SN": 1, "HH": 2},
            {"NEWID": 10000103, "ED": 100, "SN": 1, "HH": 3},
            {"NEWID": 10000104, "ED": 100, "SN": 1, "HH": 4},
            {"NEWID": 10000105, "ED": 100, "SN": 1, "HH": 5},
        ]
    )
    items = {
        "12": "SEWING MACHINE",
        "25": "TAPE REC/PLAYER",
        "31": "OTHER AUDIO-VISUAL",
        "31a": "OTHER AUDIO-VISUAL",
        "31b": "OTHER AUDIO-VISUAL",
    }
    cols = ["newid"]
    for suf in items:
        cols.extend([f"item{suf}", f"vali{suf}", f"yri{suf}"])

    def _row(newid: int, **vals: float) -> dict[str, float]:
        rec = {c: np.nan for c in cols}
        rec["newid"] = newid
        rec.update(vals)
        return rec

    rows = [
        # HH 1: single raw cell vali12 == 999 (single_cell)
        _row(10000101, item12=1, vali12=999, yri12=70, item25=1, vali25=5000, yri25=90),
        # HH 2: two detail rows summing to 999 (500 + 499 -> multi_row_sum)
        _row(10000102, item12=1, vali12=500, yri12=80),
        _row(10000102, item12=1, vali12=499, yri12=85),
        # HH 3: single raw cell vali25 == 9999 + normal sewing machine 1000
        _row(10000103, item12=1, vali12=1000, yri12=70, item25=1, vali25=9999, yri25=92),
        # HH 4: blocks 31 + 31a + 31b summing to 9999 (5000 + 3000 + 1999 -> multi_block_sum)
        _row(
            10000104,
            item12=1, vali12=2000, yri12=70,
            item25=1, vali25=12000, yri25=92,
            item31=1, vali31=5000, yri31=91,
            item31a=1, vali31a=3000, yri31a=91,
            item31b=1, vali31b=1999, yri31b=92,
        ),
        # HH 5: ordinary peer
        _row(10000105, item12=1, vali12=800, yri12=72, item25=1, vali25=10000, yri25=92),
        # Out-of-sample row (absent from COVERN) carrying vali12 == 99999
        _row(99999901, item12=1, vali12=99999, yri12=90),
    ]
    return pd.DataFrame(rows, columns=cols), covern


def test_synthetic_guyana_wide_block_single_cell_vs_sums():
    drb, cov = _synthetic_guyana_frames()
    drb_before = drb.copy(deep=True)
    cov_before = cov.copy(deep=True)
    items_sub = {
        "12": "SEWING MACHINE",
        "25": "TAPE REC/PLAYER",
        "31": "OTHER AUDIO-VISUAL",
        "31a": "OTHER AUDIO-VISUAL",
        "31b": "OTHER AUDIO-VISUAL",
    }

    res = audit.trace_guyana_drbls_frame(drb, cov, items=items_sub)
    pd.testing.assert_frame_equal(drb, drb_before)
    pd.testing.assert_frame_equal(cov, cov_before)

    assert res["raw_rows"] == 7
    assert res["in_sample_rows"] == 6
    assert res["dropped_rows"] == 1
    assert res["blocks_checked"] == 5

    # Raw target counts distinguish in-sample vs out-of-sample.
    assert res["raw_target_counts"][999] == {"total_raw": 1, "in_sample": 1, "out_of_sample": 0}
    assert res["raw_target_counts"][9999] == {"total_raw": 1, "in_sample": 1, "out_of_sample": 0}
    assert res["raw_target_counts"][99999] == {"total_raw": 1, "in_sample": 0, "out_of_sample": 1}
    assert res["raw_target_counts"][999999] == {"total_raw": 0, "in_sample": 0, "out_of_sample": 0}

    # Aggregated 999: 1 single cell (HH 1) + 1 multi-row sum (HH 2: 500 + 499).
    dec_999 = res["agg_decomposition"][999]
    assert dec_999["total"] == 2
    assert dec_999["single_cell"] == 1
    assert dec_999["multi_cell_sum"] == 1
    assert dec_999["multi_block_sum"] == 0

    # Aggregated 9999: 1 single cell (HH 3) + 1 multi-block sum (HH 4: 31 + 31a + 31b).
    dec_9999 = res["agg_decomposition"][9999]
    assert dec_9999["total"] == 2
    assert dec_9999["single_cell"] == 1
    assert dec_9999["multi_cell_sum"] == 1
    assert dec_9999["multi_block_sum"] == 1

    prov = res["agg_provenance"]
    assert set(prov.loc[prov["target"] == 999, "provenance"]) == {"single_cell", "multi_row_sum"}
    assert set(prov.loc[prov["target"] == 9999, "provenance"]) == {"single_cell", "multi_block_sum"}
    assert "i" not in prov.columns and "newid" not in prov.columns
    assert "i" not in res["raw_hits"].columns and "newid" not in res["raw_hits"].columns

    # Peer statistics for block 12 & block 25.
    assert res["peer_summaries"]["12"]["n_pos"] == 6
    assert res["peer_summaries"]["25"]["n_pos"] == 4
    assert res["peer_summaries"]["25"]["same_year_peers"]["year"] == pytest.approx(92.0)
    assert res["peer_summaries"]["25"]["same_year_peers"]["n_pos"] == 3


def test_synthetic_guyana_validation_errors():
    drb, cov = _synthetic_guyana_frames()
    with pytest.raises(ValueError, match="newid"):
        audit.trace_guyana_drbls_frame(drb.drop(columns=["newid"]), cov)
    with pytest.raises(ValueError, match="covern missing"):
        audit.trace_guyana_drbls_frame(drb, cov.drop(columns=["SN"]))


def _synthetic_panama_frame() -> tuple[pd.DataFrame, pd.Series, dict[str, str]]:
    """Synthetic 05alimentos-shaped frame exercising 999 provenance and c&d overlap."""
    rows = [
        # Row 0: single raw s11a6a == 999 gram purchase of Pastas De Tomate
        {"hogar": 990101, "producto": 66, "s11a6a": 999.0, "s11a6b": 13, "s11a6c": 3.13,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        # Row 1-2: peers for Pastas De Tomate in grams
        {"hogar": 990102, "producto": 66, "s11a6a": 400.0, "s11a6b": 13, "s11a6c": 1.60,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        {"hogar": 990103, "producto": 66, "s11a6a": 1200.0, "s11a6b": 13, "s11a6c": 4.20,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        # Row 3: value-only u='Value' row with s11a6c == 999 (Quantity = Expenditure = 999)
        {"hogar": 990104, "producto": 70, "s11a6a": np.nan, "s11a6b": np.nan, "s11a6c": 999.0,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        # Row 4-5: two Otros productos (81, 82) for same household summing to 999 (500 + 499)
        {"hogar": 990105, "producto": 81, "s11a6a": 500.0, "s11a6b": 13, "s11a6c": 1.00,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        {"hogar": 990105, "producto": 82, "s11a6a": 499.0, "s11a6b": 13, "s11a6c": 1.00,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        # Row 6: >= 99999 sentinel on s11a6c (blanked out)
        {"hogar": 990106, "producto": 66, "s11a6a": 250.0, "s11a6b": 13, "s11a6c": 99999.99,
         "s11a10a": np.nan, "s11a10b": np.nan, "s11a11a": np.nan, "s11a11b": np.nan, "s11a11c": np.nan, "s11a11d": np.nan},
        # Row 7: non-purchased with BOTH s11a11c==1 and s11a11d==1 (doubled in 'other'!)
        {"hogar": 990107, "producto": 58, "s11a6a": np.nan, "s11a6b": np.nan, "s11a6c": np.nan,
         "s11a10a": 10.0, "s11a10b": 39, "s11a11a": 2, "s11a11b": 2, "s11a11c": 1, "s11a11d": 1},
        # Row 8: non-purchased with b==1, c==1, d==1 (both cross-source AND doubled in 'other'!)
        {"hogar": 990108, "producto": 49, "s11a6a": np.nan, "s11a6b": np.nan, "s11a6c": np.nan,
         "s11a10a": 5.0, "s11a10b": 20, "s11a11a": 2, "s11a11b": 1, "s11a11c": 1, "s11a11d": 1},
        # Row 9: non-purchased with a==1 and b==1 (cross-source multi-flag, NOT double-'other')
        {"hogar": 990109, "producto": 58, "s11a6a": np.nan, "s11a6b": np.nan, "s11a6c": np.nan,
         "s11a10a": 4.0, "s11a10b": 39, "s11a11a": 1, "s11a11b": 1, "s11a11c": 2, "s11a11d": 2},
        # Row 10: c==1 & d==1 with s11a10a == 0 (excluded from obtained)
        {"hogar": 990110, "producto": 58, "s11a6a": np.nan, "s11a6b": np.nan, "s11a6c": np.nan,
         "s11a10a": 0.0, "s11a10b": np.nan, "s11a11a": 1, "s11a11b": 2, "s11a11c": 1, "s11a11d": 1},
    ]
    prod_text_map = {
        66: "pastas de tomate",
        70: "cervezas",
        81: "otros",
        82: "otros",
        58: "aguacates",
        49: "name",
    }
    item_map = {
        "pastas de tomate": "Pastas De Tomate",
        "cervezas": "Cervezas",
        "otros": "Otros",
        "aguacates": "Aguacates",
        "name": "Ñame",
    }
    df = pd.DataFrame(rows)
    labels = df["producto"].map(prod_text_map)
    return df, labels, item_map


def test_synthetic_panama_999_provenance_and_double_other_dedup():
    raw, labels, item_map = _synthetic_panama_frame()
    before = raw.copy(deep=True)
    res = audit.trace_panama_2008_food_frame(raw, prod_labels=labels, item_map=item_map)
    pd.testing.assert_frame_equal(raw, before)

    assert res["raw_rows"] == 11
    assert res["sentinel_ge_99999_counts"] == {"s11a6a": 0, "s11a6c": 1, "s11a10a": 0}
    assert res["raw_target_field_counts"] == {"s11a6a": 1, "s11a6c": 1, "s11a10a": 0}
    assert res["value_only_rows"] == 1

    # All 3 synthetic 999 mechanisms are cleanly classified.
    t999 = res["target_rows"].set_index("j")
    assert len(t999) == 3
    assert t999.loc["Pastas De Tomate", "provenance"] == "raw_purchased_single_cell"
    assert t999.loc["Pastas De Tomate", "u"] == "gram"
    assert t999.loc["Pastas De Tomate", "peer_count"] == 3  # includes row 6 (250g, blanked exp)
    assert t999.loc["Cervezas", "provenance"] == "value_only_s11a6c"
    assert t999.loc["Cervezas", "u"] == "Value"
    assert bool(t999.loc["Cervezas", "is_value_only"]) is True
    assert t999.loc["Otros", "provenance"] == "multi_row_sum"
    assert t999.loc["Otros", "contributing_productos"] == (81, 82)
    assert "hogar" not in t999.columns and "i" not in t999.columns

    # Exact s11a11c & s11a11d double-'other' overlap and overcount.
    assert res["both_cd_all_rows"] == 3
    assert res["both_cd_obtained_rows"] == 2
    assert res["both_cd_harmonized_rows"] == 2
    assert res["duplicated_other_intermediate_rows"] == 2
    assert res["double_other_quantity_overcount"] == pytest.approx(15.0)
    dup = res["double_other_rows"].set_index("j")
    assert dup.loc["Aguacates", "served_other_quantity_loop"] == pytest.approx(20.0)
    assert dup.loc["Aguacates", "deduplicated_other_quantity"] == pytest.approx(10.0)
    assert dup.loc["Ñame", "served_other_quantity_loop"] == pytest.approx(10.0)
    assert bool(dup.loc["Ñame", "also_inkind"]) is True
    assert res["multi_contributing_groups_total"] == 3
    assert res["multi_contributing_double_other_groups"] == 2
    assert res["multi_contributing_product_collapse_groups"] == 1
    assert res["cross_source_multiflag_obtained_rows"] == 2  # rows 8 (b+other) and 9 (a+b)


def test_synthetic_panama_validation_errors():
    raw, labels, item_map = _synthetic_panama_frame()
    with pytest.raises(ValueError, match="missing required columns"):
        audit.trace_panama_2008_food_frame(raw.drop(columns=["s11a11d"]))
    with pytest.raises(ValueError, match="prod_labels length"):
        audit.trace_panama_2008_food_frame(raw, prod_labels=labels.iloc[:-1], item_map=item_map)


def test_synthetic_south_africa_negative_and_zero_reconciliation():
    raw_m2 = pd.DataFrame(
        [
            {"hhid": 990001, "dura_c": 2, "dura_n": -4},
            {"hhid": 990002, "dura_c": 5, "dura_n": -3},
            {"hhid": 990003, "dura_c": 2, "dura_n": 0},
            {"hhid": 990004, "dura_c": 3, "dura_n": 1},
            {"hhid": 990005, "dura_c": 3, "dura_n": 2},
            # Duplicate (hhid, dura_c) pair + orphan hhid not in strata
            {"hhid": 990005, "dura_c": 3, "dura_n": 1},
            {"hhid": 990099, "dura_c": 4, "dura_n": -1},
        ]
    )
    strata = pd.DataFrame({"hhid": [990001, 990002, 990003, 990004, 990005]})
    decoded_m2 = raw_m2.copy()
    decoded_m2.loc[decoded_m2["dura_n"].isin([-4, -3]), "dura_n"] = np.nan
    served = pd.DataFrame({"Quantity": [0.0, 1.0, 2.0, 1.0, -1.0]})

    before = raw_m2.copy(deep=True)
    rec = audit.reconcile_south_africa_dura_n_frame(
        raw_m2, strata=strata, decoded_m2=decoded_m2, served_assets=served
    )
    pd.testing.assert_frame_equal(raw_m2, before)

    assert rec["raw_rows"] == 7
    assert rec["raw_dura_n_le0_total"] == 4
    assert rec["raw_dura_n_lt0_total"] == 3
    assert rec["raw_dura_n_eq0_total"] == 1
    assert rec["raw_le0_by_value"] == {-4: 1, -3: 1, -2: 0, -1: 1, 0: 1}
    assert rec["duplicate_hhid_dura_c_rows"] == 2
    assert rec["in_strata_rows"] == 6
    assert rec["missing_from_strata_rows"] == 1
    assert rec["decoded_na_count"] == 2
    assert rec["served_summary"]["rows_dropped_vs_raw"] == 2
    assert rec["served_summary"]["zero_count"] == 1
    assert "hhid" not in rec["raw_le0_by_item"].columns

    comp = audit.summarize_negative_sentinels_by_column(
        {
            "M8_HROST.dta": pd.DataFrame({"age": [-4, -4, -3, -1, 25]}),
            "M2_NFS4.dta": raw_m2,
        },
        specs=[("M8_HROST.dta", ("age",)), ("M2_NFS4.dta", ("dura_n",))],
    ).set_index(["file", "column"])
    assert int(comp.loc[("M8_HROST.dta", "age"), "n_minus_4"]) == 2
    assert int(comp.loc[("M8_HROST.dta", "age"), "n_minus_3"]) == 1
    assert int(comp.loc[("M8_HROST.dta", "age"), "n_minus_1"]) == 1
    assert int(comp.loc[("M2_NFS4.dta", "dura_n"), "n_negative_total"]) == 3


def test_synthetic_south_africa_validation_errors():
    with pytest.raises(ValueError, match="raw_m2 missing"):
        audit.reconcile_south_africa_dura_n_frame(pd.DataFrame({"hhid": [990001]}))
    with pytest.raises(ValueError, match="strata missing"):
        audit.reconcile_south_africa_dura_n_frame(
            pd.DataFrame({"hhid": [990001], "dura_c": [2], "dura_n": [1]}),
            strata=pd.DataFrame({"other": [990001]}),
        )


# ---------------------------------------------------------------------------
# Zero-hash-coupling, unimported-module AST, and deterministic 64-hex proofs
# ---------------------------------------------------------------------------


def test_audit_module_is_unimported_across_lsms_library_ast():
    """No module under lsms_library/ may import _nonisa_missing_residuals_audit."""
    pkg_dir = Path(lsms_library.__file__).resolve().parent
    importers: list[str] = []
    for py_path in sorted(pkg_dir.rglob("*.py")):
        if py_path.name == "_nonisa_missing_residuals_audit.py":
            continue
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    if "_nonisa_missing_residuals_audit" in alias.name:
                        importers.append(str(py_path.relative_to(pkg_dir)))
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                names = [a.name for a in node.names]
                if "_nonisa_missing_residuals_audit" in mod or "_nonisa_missing_residuals_audit" in names:
                    importers.append(str(py_path.relative_to(pkg_dir)))
    assert importers == [], f"Unexpected imports of diagnostic module: {importers}"


def test_zero_build_transforms_closure_coupling_and_deterministic_64hex_hashes():
    """Verify zero _BUILD_TRANSFORMS closure coupling and deterministic 64-hex hashes."""
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name
        for part in parts:
            assert "_nonisa_missing_residuals_audit" not in str(part), (
                f"Diagnostic module leaked into _BUILD_TRANSFORMS closure of {name}"
            )

    def _snapshot_hashes() -> dict[str, str]:
        guy = Country("Guyana")
        pan = Country("Panama")
        zaf = Country("South Africa")
        return {
            "guyana_table": guy._table_cache_hash("assets", ["1992"]),
            "guyana_wave": guy["1992"]._input_hash("assets"),
            "panama_2008_wave": pan["2008"]._input_hash("food_acquired"),
            "zaf_table": zaf._table_cache_hash("assets", ["1993"]),
            "zaf_wave": zaf["1993"]._input_hash("assets"),
        }

    before = _snapshot_hashes()
    # Exercise synthetic audit helpers and confirm zero cache-hash drift.
    drb, cov = _synthetic_guyana_frames()
    audit.trace_guyana_drbls_frame(
        drb,
        cov,
        items={"12": "SEWING MACHINE", "25": "TAPE REC/PLAYER", "31": "OTHER AUDIO-VISUAL",
               "31a": "OTHER AUDIO-VISUAL", "31b": "OTHER AUDIO-VISUAL"},
    )
    raw_p, labels_p, imap_p = _synthetic_panama_frame()
    audit.trace_panama_2008_food_frame(raw_p, prod_labels=labels_p, item_map=imap_p)
    after = _snapshot_hashes()

    assert before == after
    for key, digest in after.items():
        assert _HEX64.match(digest), f"{key} did not return a 64-char hex digest: {digest!r}"


# ---------------------------------------------------------------------------
# Held-data empirical pins (@pytest.mark.requires_s3; zero real HH IDs)
# ---------------------------------------------------------------------------


@pytest.mark.requires_s3
def test_held_guyana_1992_drbls_999_and_9999_cell_vs_sum_pins():
    res = audit.audit_guyana_1992_drbls_from_source()

    assert res["raw_rows"] == 1818
    assert res["in_sample_rows"] == 1730
    assert res["dropped_rows"] == 88
    assert res["blocks_checked"] == 46
    assert res["owned_detail_rows"] == 12125
    assert res["native_aggregated_rows"] == 11227
    assert res["native_value_na_count"] == 0
    assert res["raw_negative_value_count"] == 0
    assert res["raw_negative_quantity_count"] == 0

    # Exact raw valiNN counts across all 46 blocks (pre- and post-COVERN join).
    assert res["raw_target_counts"] == {
        999: {"total_raw": 1, "in_sample": 1, "out_of_sample": 0},
        9999: {"total_raw": 1, "in_sample": 1, "out_of_sample": 0},
        99999: {"total_raw": 0, "in_sample": 0, "out_of_sample": 0},
        999999: {"total_raw": 0, "in_sample": 0, "out_of_sample": 0},
    }

    hits = res["raw_hits"].set_index("target")
    assert hits.loc[999, "block"] == "12"
    assert hits.loc[999, "item_name"] == "SEWING MACHINE"
    assert hits.loc[999, "item_qty"] == pytest.approx(1.0)
    assert hits.loc[999, "year_acquired"] == pytest.approx(70.0)
    assert int(hits.loc[999, "hh_drbls_rows"]) == 1

    assert hits.loc[9999, "block"] == "25"
    assert hits.loc[9999, "item_name"] == "TAPE REC/PLAYER"
    assert hits.loc[9999, "item_qty"] == pytest.approx(1.0)
    assert hits.loc[9999, "year_acquired"] == pytest.approx(92.0)
    assert int(hits.loc[9999, "hh_drbls_rows"]) == 1

    # Native aggregated decomposition: 0 multi-cell or multi-block sums at 999 / 9,999.
    assert res["agg_decomposition"][999] == {
        "total": 1,
        "single_cell": 1,
        "single_nonnull_multi_row": 0,
        "multi_cell_sum": 0,
        "multi_block_sum": 0,
    }
    assert res["agg_decomposition"][9999] == {
        "total": 1,
        "single_cell": 1,
        "single_nonnull_multi_row": 0,
        "multi_cell_sum": 0,
        "multi_block_sum": 0,
    }
    assert res["agg_decomposition"][1000]["total"] == 361
    assert res["agg_decomposition"][1000]["multi_cell_sum"] == 6
    assert res["agg_decomposition"][10000]["total"] == 134
    assert res["agg_decomposition"][10000]["multi_cell_sum"] == 5

    # Peer distributions confirm both values sit well inside genuine GYD prices.
    p12 = res["peer_summaries"]["12"]
    assert p12["n_pos"] == 296
    assert p12["n_ge_target"] == 103
    assert p12["share_ge_target"] == pytest.approx(103 / 296)
    assert p12["p50"] == pytest.approx(550.0)

    p25 = res["peer_summaries"]["25"]
    assert p25["n_pos"] == 611
    assert p25["n_ge_target"] == 142
    assert p25["share_ge_target"] == pytest.approx(142 / 611)
    assert p25["p50"] == pytest.approx(5000.0)
    assert p25["same_year_peers"]["year"] == pytest.approx(92.0)
    assert p25["same_year_peers"]["n_pos"] == 105
    assert p25["same_year_peers"]["n_ge_target"] == 37

    # Curated Guyana/_/missing_codes.yml currently decodes both cells -> 0 served.
    assert res["curated_decoded_cells"] == [
        {"column": "vali12", "count": 1, "decoded_values": [999.0]},
        {"column": "vali25", "count": 1, "decoded_values": [9999.0]},
    ]
    assert res["served_summary"]["n_rows"] == 11227
    assert res["served_summary"]["value_na_count"] == 2
    assert res["served_summary"]["checkpoint_counts"][999] == 0
    assert res["served_summary"]["checkpoint_counts"][9999] == 0
    assert res["served_summary"]["checkpoint_counts"][1000] == 361
    assert res["served_summary"]["checkpoint_counts"][10000] == 134


@pytest.mark.requires_s3
def test_held_panama_2008_alimentos_999_and_double_other_pins():
    res = audit.audit_panama_2008_alimentos_from_source()

    assert res["raw_rows"] == 584735
    assert res["simulated_served_rows"] == 220334
    assert res["value_only_rows"] == 6662
    assert res["sentinel_ge_99999_counts"] == {"s11a6a": 0, "s11a6c": 54, "s11a10a": 0}
    assert res["raw_target_field_counts"] == {"s11a6a": 1, "s11a6c": 0, "s11a10a": 0}

    assert res["served_check"] == {
        "n_rows": 220334,
        "row_count_matches_simulation": True,
        "target_quantity_count": 1,
    }

    # Exact provenance of the single served Quantity == 999 row.
    assert res["target_served_count"] == 1
    row = res["target_rows"].iloc[0]
    assert row["j"] == "Pastas De Tomate"
    assert row["u"] == "gram"
    assert row["s"] == "purchased"
    assert row["quantity"] == pytest.approx(999.0)
    assert row["expenditure"] == pytest.approx(3.13)
    assert row["implied_price"] == pytest.approx(3.13 / 999.0)
    assert row["provenance"] == "raw_purchased_single_cell"
    assert int(row["n_contributing"]) == 1
    assert bool(row["is_value_only"]) is False
    assert row["contributing_productos"] == (66,)
    assert int(row["peer_count"]) == 4185
    assert int(row["peer_n_ge_target"]) == 462
    assert row["peer_qty_p50"] == pytest.approx(397.0)
    assert row["peer_price_p50"] == pytest.approx(0.00378, abs=1e-4)

    # Exact 4-flag combination counts on obtained (s11a10a > 0).
    assert res["obtained_rows_total"] == 23232
    assert res["obtained_rows_harmonized"] == 23232
    combos = res["flag_combinations"].set_index(["f_a", "f_b", "f_c", "f_d"])["raw_rows"].to_dict()
    assert combos == {
        (0, 0, 0, 0): 64,
        (0, 0, 0, 1): 1944,
        (0, 0, 1, 0): 71,
        (0, 0, 1, 1): 1,
        (0, 1, 0, 0): 9994,
        (0, 1, 0, 1): 8,
        (0, 1, 1, 0): 6,
        (0, 1, 1, 1): 4,
        (1, 0, 0, 0): 10876,
        (1, 0, 0, 1): 13,
        (1, 0, 1, 0): 2,
        (1, 1, 0, 0): 249,
    }

    # Exact s11a11c & s11a11d double-'other' defect pins.
    assert res["both_cd_all_rows"] == 7
    assert res["both_cd_obtained_rows"] == 5
    assert res["both_cd_harmonized_rows"] == 5
    assert res["duplicated_other_intermediate_rows"] == 5
    assert res["double_other_quantity_overcount"] == pytest.approx(56.0)
    dup = res["double_other_rows"].set_index("j")
    assert sorted(dup.index.tolist()) == [
        "Aguacates",
        "Guineos (Bananos)",
        "Mangos",
        "Raspados Y Duros",
        "Ñame",
    ]
    assert dup.loc["Aguacates", "raw_quantity"] == pytest.approx(1.0)
    assert dup.loc["Raspados Y Duros", "raw_quantity"] == pytest.approx(10.0)
    assert dup.loc["Mangos", "raw_quantity"] == pytest.approx(10.0)
    assert dup.loc["Ñame", "raw_quantity"] == pytest.approx(5.0)
    assert dup.loc["Guineos (Bananos)", "raw_quantity"] == pytest.approx(30.0)
    assert dup["served_other_quantity_loop"].sum() == pytest.approx(112.0)

    # All 32 multi-contributing served groups = 27 Otros collapses + 5 double-'other' bugs.
    assert res["multi_contributing_groups_total"] == 32
    assert res["multi_contributing_product_collapse_groups"] == 27
    assert res["multi_contributing_double_other_groups"] == 5
    assert res["cross_source_multiflag_obtained_rows"] == 282


@pytest.mark.requires_s3
def test_held_south_africa_1993_m2_nfs4_dura_n_reconciliation_pins():
    res = audit.audit_south_africa_1993_assets_from_source()

    assert res["raw_rows"] == 35187
    assert res["raw_dura_n_na"] == 0
    assert res["raw_dura_n_le0_total"] == 10
    assert res["raw_dura_n_lt0_total"] == 9
    assert res["raw_dura_n_eq0_total"] == 1
    assert res["raw_le0_by_value"] == {-4: 8, -3: 1, -2: 0, -1: 0, 0: 1}
    assert res["duplicate_hhid_dura_c_rows"] == 0
    assert res["in_strata_rows"] == 35187
    assert res["missing_from_strata_rows"] == 0
    assert res["decoded_na_count"] == 9
    assert res["questionnaire_pdf_held"] is False

    by_item = res["raw_le0_by_item"].set_index(["dura_n", "dura_c"])["count"].to_dict()
    assert by_item == {
        (-4, 2): 3,
        (-4, 4): 1,
        (-4, 5): 1,
        (-4, 7): 2,
        (-4, 10): 1,
        (-3, 5): 1,
        (0, 2): 1,
    }

    assert res["served_summary"] == {
        "n_rows": 35178,
        "na_count": 0,
        "negative_count": 0,
        "zero_count": 1,
        "positive_count": 35177,
        "rows_dropped_vs_raw": 9,
    }

    # Companion release-wide negative sentinels match 1993/_/data_info.yml conventions.
    comp = res["companion_negative_sentinels"].set_index(["file", "column"])
    assert int(comp.loc[("M8_HROST.dta", "age"), "n_minus_4"]) == 481
    assert int(comp.loc[("M8_HROST.dta", "age"), "n_minus_3"]) == 11
    assert int(comp.loc[("M8_HROST.dta", "age"), "n_minus_1"]) == 5
    assert int(comp.loc[("M8_HROST.dta", "educ_c"), "n_minus_4"]) == 206
    assert int(comp.loc[("M8_HROST.dta", "educ_c"), "n_minus_3"]) == 7
    assert int(comp.loc[("M8_HROST.dta", "educ_c"), "n_minus_1"]) == 19
    assert int(comp.loc[("S4_HSV1.dta", "rooms_to"), "n_minus_3"]) == 1
    assert int(comp.loc[("S4_HSV1.dta", "roof1_c"), "n_minus_1"]) == 25
    assert int(comp.loc[("S4_HSV1.dta", "wall1_c"), "n_minus_1"]) == 20
    assert int(comp.loc[("S4_HSV1.dta", "floor1_c"), "n_minus_1"]) == 32
    assert int(comp.loc[("S4_HSV1.dta", "ownship_"), "n_minus_1"]) == 15
    assert int(comp.loc[("S3_HSV2.dta", "wsource_"), "n_minus_1"]) == 6
    assert int(comp.loc[("S3_HSV2.dta", "toilet_c"), "n_minus_1"]) == 8
    assert int(comp.loc[("M2_NFS4.dta", "dura_n"), "n_minus_4"]) == 8
    assert int(comp.loc[("M2_NFS4.dta", "dura_n"), "n_minus_3"]) == 1
    assert int(comp.loc[("M2_NFS4.dta", "dura_n"), "n_minus_1"]) == 0


@pytest.mark.requires_s3
def test_synthetic_household_ids_disjoint_from_held_samples():
    """Guard that synthetic test IDs do not collide with any real sample() household ID."""
    syn_ids = {
        *(f"100-1-{k}" for k in range(1, 6)),
        "999-999-1",
        *(str(k) for k in range(990001, 990006)),
        "990099",
        *(str(k) for k in range(990101, 990111)),
    }
    for country_name in ("Guyana", "Panama", "South Africa"):
        real_ids = set(
            lsms_library.Country(country_name).sample().index.get_level_values("i").astype(str)
        )
        assert syn_ids.isdisjoint(real_ids), f"Collision in {country_name}: {syn_ids & real_ids}"

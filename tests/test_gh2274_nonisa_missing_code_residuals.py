"""Tests of the GH #2274 source traces (Guyana 1992, Panama 2008, South Africa 1993).

The offline tests run each trace on small invented frames, including cases a comparison
of counts would pass.  The ``requires_s3`` tests pin the counts on the held files.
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
# Offline tests on invented frames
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
        # No newid at all: dropped from assets, still scanned
        _row(np.nan, item12=1, vali12=999999, yri12=90),
        # HH 1 again: a second sewing machine with no value recorded
        _row(10000101, item12=1),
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

    assert res["raw_rows"] == 9
    assert res["in_sample_rows"] == 7
    assert res["dropped_rows"] == 2
    assert res["blocks_checked"] == 5

    # Raw target counts distinguish in-sample vs out-of-sample.
    assert res["raw_target_counts"][999] == {"total_raw": 1, "in_sample": 1, "out_of_sample": 0}
    assert res["raw_target_counts"][9999] == {"total_raw": 1, "in_sample": 1, "out_of_sample": 0}
    assert res["raw_target_counts"][99999] == {"total_raw": 1, "in_sample": 0, "out_of_sample": 1}
    assert res["raw_target_counts"][999999] == {"total_raw": 1, "in_sample": 0, "out_of_sample": 1}

    # Aggregated 999: one value beside a row with none (HH 1) + 1 multi-row sum (HH 2: 500 + 499).
    dec_999 = res["agg_decomposition"][999]
    assert dec_999["total"] == 2
    assert dec_999["single_cell"] == 0
    assert dec_999["single_nonnull_multi_row"] == 1
    assert dec_999["multi_cell_sum"] == 1
    assert dec_999["multi_block_sum"] == 0

    # Aggregated 9999: 1 single cell (HH 3) + 1 multi-block sum (HH 4: 31 + 31a + 31b).
    dec_9999 = res["agg_decomposition"][9999]
    assert dec_9999["total"] == 2
    assert dec_9999["single_cell"] == 1
    assert dec_9999["multi_cell_sum"] == 1
    assert dec_9999["multi_block_sum"] == 1

    prov = res["agg_provenance"]
    assert set(prov.loc[prov["target"] == 999, "provenance"]) == {"one_value_among_rows", "multi_row_sum"}
    assert set(prov.loc[prov["target"] == 9999, "provenance"]) == {"single_cell", "multi_block_sum"}

    # Peers are the block's other positive values: the hit itself is not among them.
    assert res["peer_summaries"][("12", 999)]["n_pos"] == 5
    assert res["peer_summaries"][("12", 999)]["n_gt_target"] == 2
    p25 = res["peer_summaries"][("25", 9999)]
    assert p25["n_pos"] == 3
    assert p25["same_year_peers"]["years"] == [92.0]
    assert p25["same_year_peers"]["n_pos"] == 2


def test_guyana_peers_pair_each_target_with_its_own_year():
    drb, cov = _synthetic_guyana_frames()
    drb.loc[drb["vali12"] == 1000, ["vali12", "yri12"]] = [9999, 85]
    peers = audit.trace_guyana_drbls_frame(drb, cov, items={"12": "SEWING MACHINE"})["peer_summaries"]
    assert {k: v["same_year_peers"]["years"] for k, v in peers.items()} == {
        ("12", 999): [70.0], ("12", 9999): [85.0],
    }
    assert peers[("12", 9999)]["same_year_peers"]["n_pos"] == 1


def test_guyana_served_values_are_compared_with_the_raw_sums():
    drb, cov = _synthetic_guyana_frames()
    served = pd.DataFrame({
        "i": [f"100-1-{k}" for k in range(1, 6)], "t": "1992", "j": "SEWING MACHINE",
        "Value": [999.0, 999.0, 1000.0, 2000.0, 800.0],
    }).set_index(["i", "t", "j"])

    def differs(table):
        res = audit.trace_guyana_drbls_frame(
            drb, cov, items={"12": "SEWING MACHINE"}, served_assets=table
        )
        found = res["served_summary"]["value_vs_native"]
        assert (found["common_keys"], found["served_only"], found["expected_only"]) == (5, 0, 0)
        return found["differs"]

    assert differs(served) == 0
    assert differs(served.assign(Value=[np.nan, 999.0, 1000.0, 2000.0, 800.0])) == 1
    assert differs(served.assign(Value=[999.0, 1000.0, 999.0, 2000.0, 800.0])) == 2


def test_match_by_key_sees_what_counts_do_not():
    a = pd.DataFrame({"i": ["1", "2", "3"], "u": ["g", None, "g"], "Quantity": [999.0, 5.0, np.nan]})
    same = {"common_keys": 3, "served_only": 0, "expected_only": 0, "differs": 0}
    assert audit.match_by_key(a, a.iloc[::-1], "Quantity", ("i", "u")) == same
    swapped = a.assign(Quantity=[5.0, 999.0, np.nan])  # same rows, same number of 999s
    assert audit.match_by_key(a, swapped, "Quantity", ("i", "u")) == {**same, "differs": 2}
    assert audit.match_by_key(a, a.fillna({"Quantity": 0}), "Quantity", ("i", "u"))["differs"] == 1
    assert audit.match_by_key(a, a.assign(i=["1", "2", "4"]), "Quantity", ("i", "u")) == {
        "common_keys": 2, "served_only": 1, "expected_only": 1, "differs": 0,
    }
    with pytest.raises(pd.errors.MergeError):
        audit.match_by_key(pd.concat([a, a]), a, "Quantity", ("i", "u"))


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

    # Rows with both s11a11c and s11a11d enter 'other' twice.
    assert res["both_cd_all_rows"] == 3
    assert res["both_cd_obtained_rows"] == 2
    assert res["both_cd_harmonized_rows"] == 2
    dup = res["double_other_rows"].set_index("j")
    assert dup.loc["Aguacates", "loop_other_quantity"] == pytest.approx(20.0)
    assert dup.loc["Aguacates", "single_other_quantity"] == pytest.approx(10.0)
    assert dup.loc["Ñame", "loop_other_quantity"] == pytest.approx(10.0)
    assert bool(dup.loc["Ñame", "also_inkind"]) is True
    assert res["multi_contributing_groups_total"] == 3
    assert res["multi_contributing_double_other_groups"] == 2
    assert res["multi_contributing_product_collapse_groups"] == 1
    assert res["cross_source_multiflag_obtained_rows"] == 2  # rows 8 (b+other) and 9 (a+b)


def test_panama_served_quantities_are_compared_key_by_key():
    """The two emission rules give the same rows, so only a keyed comparison tells them apart."""
    raw, labels, item_map = _synthetic_panama_frame()
    raw.loc[8, "s11a10b"] = np.nan  # a missing unit, which the library serves as Unknown
    obtained = raw["s11a10a"] > 0
    rows = raw.loc[obtained & raw["s11a11c"].eq(1)]
    served = pd.DataFrame({
        "t": "2008", "i": rows["hogar"].astype(str), "j": ["Aguacates", "Ñame"],
        "u": ["unit", "Unknown"], "s": "other",
    })
    index = ["t", "i", "j", "u", "s"]

    def check(quantity):
        food = served.assign(Quantity=quantity).set_index(index)
        res = audit.trace_panama_2008_food_frame(
            raw, prod_labels=labels, item_map=item_map, served_food=food
        )
        found = res["served_check"]
        assert found["loop"]["common_keys"] == found["single"]["common_keys"] == 2
        return found["loop"]["differs"], found["single"]["differs"], res["double_other_rows"]

    loop, single, rows = check([20.0, 10.0])
    assert (loop, single) == (0, 2)
    assert rows["served_other_quantity"].tolist() == [20.0, 10.0]
    assert check([10.0, 5.0])[:2] == (2, 0)
    assert check([10.0, 20.0])[:2] == (2, 1)


def test_panama_flags_on_two_source_rows_are_not_one_row_twice():
    raw, _, item_map = _synthetic_panama_frame()
    pair = raw.iloc[[7, 7]].copy()  # one household, one item: c on one row, d on the other
    pair["s11a11c"], pair["s11a11d"] = [1, 2], [2, 1]
    res = audit.trace_panama_2008_food_frame(
        pair, prod_labels=pd.Series(["aguacates"] * 2), item_map=item_map
    )
    assert res["multi_contributing_groups_total"] == 1
    assert res["multi_contributing_double_other_groups"] == 0
    assert res["multi_contributing_product_collapse_groups"] == 1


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
    unique = raw_m2.drop(index=5)
    served = pd.DataFrame({
        "i": ["990003", "990004", "990005", "990099"], "t": "1993",
        "j": ["2", "3", "3", "4"], "Quantity": [0.0, 1.0, 2.0, -1.0],
    }).set_index(["i", "t", "j"])

    before = raw_m2.copy(deep=True)
    rec = audit.reconcile_south_africa_dura_n_frame(
        raw_m2, strata=strata, decoded_m2=decoded_m2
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
    assert rec["decoded_by_value"] == {-4: 1, -3: 1}
    assert rec["otherwise_changed_by_decode"] == 0
    # Two blanks in all, but of other cells: the wrong rows were decoded.
    wrong = raw_m2.assign(dura_n=raw_m2["dura_n"].where(~raw_m2["dura_n"].isin([-4, 2])))
    moved = audit.reconcile_south_africa_dura_n_frame(raw_m2, decoded_m2=wrong)
    assert moved["decoded_by_value"] == {-4: 1, 2: 1}
    with pytest.raises(ValueError, match="differ in hhid"):
        audit.reconcile_south_africa_dura_n_frame(raw_m2, decoded_m2=decoded_m2.iloc[::-1])
    with pytest.raises(ValueError, match="non-integral"):
        audit.reconcile_south_africa_dura_n_frame(raw_m2.assign(dura_n=raw_m2["dura_n"] - 0.5))

    def against(table):
        found = audit.reconcile_south_africa_dura_n_frame(unique, served_assets=table)
        return found["served_summary"]["quantity_vs_raw"]

    same = {"common_keys": 4, "served_only": 0, "expected_only": 2, "differs": 0}
    assert against(served) == same
    assert against(served.assign(Quantity=[1.0, 0.0, 2.0, -1.0])) == {**same, "differs": 2}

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
# The module is not a build input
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
# Held files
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

    # Many other values of the same item are larger.  That does not say what 999 meant.
    p12 = res["peer_summaries"][("12", 999)]
    assert p12["n_pos"] == 295
    assert p12["n_gt_target"] == 102
    assert p12["p50"] == pytest.approx(550.0)

    p25 = res["peer_summaries"][("25", 9999)]
    assert p25["n_pos"] == 610
    assert p25["n_gt_target"] == 141
    assert p25["p50"] == pytest.approx(5000.0)
    assert p25["same_year_peers"]["years"] == [92.0]
    assert p25["same_year_peers"]["n_pos"] == 104
    assert p25["same_year_peers"]["n_gt_target"] == 36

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
    # Every other served value is the sum of its raw cells.
    assert res["served_summary"]["value_vs_native"] == {
        "common_keys": 11227, "served_only": 0, "expected_only": 0, "differs": 2,
    }


@pytest.mark.requires_s3
def test_held_panama_2008_alimentos_999_and_double_other_pins():
    res = audit.audit_panama_2008_alimentos_from_source()

    assert res["raw_rows"] == 584735
    assert res["simulated_served_rows"] == 220334
    assert res["value_only_rows"] == 6662
    assert res["sentinel_ge_99999_counts"] == {"s11a6a": 0, "s11a6c": 54, "s11a10a": 0}
    assert res["raw_target_field_counts"] == {"s11a6a": 1, "s11a6c": 0, "s11a10a": 0}

    # The served quantities are the per-flag loop's on every key, and differ from one
    # emission per source row on exactly the five doubled rows.
    keys = {"common_keys": 220334, "served_only": 0, "expected_only": 0}
    assert res["served_check"] == {
        "n_rows": 220334,
        "target_quantity_count": 1,
        "loop": {**keys, "differs": 0},
        "single": {**keys, "differs": 5},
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
    assert (dup["single_other_quantity"] == dup["raw_quantity"]).all()
    assert (dup["served_other_quantity"] == 2 * dup["raw_quantity"]).all()

    # 32 served rows sum several emitted rows: 27 several source rows, 5 one row twice.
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
    assert res["decoded_by_value"] == {-4: 8, -3: 1}
    assert res["otherwise_changed_by_decode"] == 0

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
        "quantity_vs_raw": {
            "common_keys": 35178, "served_only": 0, "expected_only": 9, "differs": 0,
        },
    }

    # The same negative codes in other files of the release.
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

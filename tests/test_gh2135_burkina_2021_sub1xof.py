"""GH #2135: Burkina Faso 2021-22 Cross-Section sub-1-XOF last purchases audit.

Two tiers:
1. Synthetic / static tests (offline, no microdata):
   - Sub-1-XOF screening boundaries, grid flags, and input immutability.
   - Ratios to the peer median under five readings, within-cell ``log(bill)`` on
     ``log(count)`` slopes, and off-25-FCFA scaling across count bins.
   - ``ehcvm_conso`` (``modep == 1``, 365/7 annualization) reconciliation across
     all status arms, duplicate-key refusal on both sides, and NaN sums.
   - Build-closure isolation: AST scan confirming no builder imports
     ``_burkina_2021_sub1xof_audit``, non-registration in ``_BUILD_TRANSFORMS``,
     and deterministic 64-hex SHA-256 cache-hash checks (no hardcoded hashes).
2. Held-data L1 verification (``@pytest.mark.requires_s3``):
   - Pins the exact 3-file table (2018-19: 0 / 97,966; 2021-22 Panel: 0 / 50,270;
     2021-22 Cross-Section: 260 / 108,453 across 244 households, 146 clusters,
     17 products, 162 vague 1 / 98 vague 2; 258 positive remainder, 253 valued
     by #876, 5 unpriced positive remainder, 218 strictly < 1 XOF among positive
     remainder, 2,594.80 XOF served #876 sum).
   - Pins the 17-product counts, the ratios, the Panel and Cross-Section scaling
     tables, and the ``ehcvm_conso`` comparison (161 of 253 match, 92 differ).

None of these identifies the field that is wrong or how it came to be.
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import _burkina_2021_sub1xof_audit as audit
from lsms_library.food_audit import screen_last_purchases

LABELS = {
    111: "Boule",
    139: "Sachet",
    147: "Unité",
}
SIZES = {
    0: "Taille unique",
    1: "Petit",
    2: "Moyen",
}


def _make_7b_row(
    cluster: int,
    hh: int,
    product: int,
    *,
    vague: int = 1,
    cons: tuple[int, int] = (139, 1),
    last: tuple[int, int] = (139, 1),
    qty: float = 20.0,
    produced: float = 0.0,
    gift: float = 0.0,
    recency: int = 2,
    count: float = 20.0,
    bill: float = 500.0,
) -> dict:
    return {
        "vague": vague,
        "grappe": cluster,
        "menage": hh,
        "s07bq01": product,
        "s07bq03a": qty,
        "s07bq03b": cons[0],
        "s07bq03c": cons[1],
        "s07bq04": produced,
        "s07bq05": gift,
        "s07bq06": recency,
        "s07bq07a": count,
        "s07bq07b": last[0],
        "s07bq07c": last[1],
        "s07bq08": bill,
    }


def _labels_for(frame: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "s07bq03b": frame["s07bq03b"].map(LABELS),
            "s07bq03c": frame["s07bq03c"].map(SIZES),
            "s07bq07b": frame["s07bq07b"].map(LABELS),
            "s07bq07c": frame["s07bq07c"].map(SIZES),
        },
        index=frame.index,
    )


def _synthetic_screened() -> pd.DataFrame:
    """Synthetic Section 7B frame covering normal peers + flagged sub-1-XOF rows."""
    rows = []
    # Normal peers for product 161 (water sachet, 25 XOF/sachet) across varied counts
    for idx, q in enumerate((1, 2, 4, 8, 10, 20, 40, 2, 4, 10), start=1):
        rows.append(_make_7b_row(901, idx, 161, qty=float(q), count=float(q), bill=25.0 * q))
    # Normal peers for product 26 (beignet, 20 XOF/piece) across varied counts
    for idx, q in enumerate((5, 10, 15, 20, 25, 30), start=1):
        rows.append(_make_7b_row(902, idx, 26, cons=(147, 1), last=(147, 1), qty=float(q), count=float(q), bill=20.0 * q))

    # Flagged synthetic cases (distinct synthetic cluster/hh IDs 950..959):
    # A. Unit-price-in-bill (40 sachets, bill=25 -> uv=0.625, bill==peer 25)
    rows.append(_make_7b_row(950, 1, 161, qty=30.0, count=40.0, bill=25.0))
    # B. Lower-fence-in-bill (40 sachets, bill=10 -> uv=0.25, off 25-grid, on 5-grid)
    rows.append(_make_7b_row(950, 2, 161, qty=40.0, count=40.0, bill=10.0))
    # C. Boundary uv == 1.0 (10 beignets, bill=10 -> uv=1.0, strictly_below_cutoff=False)
    rows.append(_make_7b_row(950, 3, 26, cons=(147, 1), last=(147, 1), qty=10.0, count=10.0, bill=10.0))
    # D. Positive remainder, unit/size mismatch -> valued_876=False
    rows.append(_make_7b_row(950, 4, 161, cons=(139, 1), last=(139, 2), qty=12.0, count=20.0, bill=10.0))
    # E. Zero purchased remainder (all own-produced) -> valued_876=False
    rows.append(_make_7b_row(950, 5, 26, cons=(147, 1), last=(147, 1), qty=10.0, produced=10.0, count=20.0, bill=5.0))
    # F. Control strictly above 1.0 (uv=1.25) -> NOT flagged
    rows.append(_make_7b_row(950, 6, 161, qty=4.0, count=4.0, bill=5.0))

    raw = pd.DataFrame(rows)
    return screen_last_purchases(raw, _labels_for(raw)).rows


# ---------------------------------------------------------------------------
# Tier 1: Synthetic & static offline unit tests
# ---------------------------------------------------------------------------


class TestSub1XofHypothesesSynthetic:
    def test_screens_sub1xof_and_computes_hypothesis_ratios_without_mutation(self):
        screened = _synthetic_screened()
        before = screened.copy(deep=True)

        flagged = audit.screen_sub1xof_hypotheses(screened)
        pd.testing.assert_frame_equal(screened, before, check_exact=True)

        # 5 flagged rows (A..E); control F (uv=1.25) is excluded.
        assert len(flagged) == 5
        assert flagged["menage"].tolist() == [1, 2, 3, 4, 5]
        assert flagged["strictly_below_cutoff"].tolist() == [True, True, False, True, True]
        assert flagged["off_25_grid"].tolist() == [False, True, True, True, True]
        assert flagged["on_5_grid"].all()
        assert flagged["valued_876"].tolist() == [True, True, True, False, False]

        # Row A (40 sachets, bill=25, peer=25): bill_as_uv == 1.0, raw == 0.025, 1000x == 25.0
        a = flagged.iloc[0]
        assert a["ratio_raw_uv_to_peer"] == pytest.approx(0.625 / 25.0)
        assert a["ratio_bill_as_uv_to_peer"] == pytest.approx(1.0)
        assert a["ratio_1000x_uv_to_peer"] == pytest.approx(25.0)
        assert a["ratio_swapped_to_peer"] == pytest.approx((40.0 / 25.0) / 25.0)
        assert a["exp_876"] == pytest.approx(30.0 * 0.625)
        assert a["exp_if_bill_is_uv"] == pytest.approx(30.0 * 25.0)
        assert a["exp_if_peer_uv"] == pytest.approx(30.0 * 25.0)

        # Row B (40 sachets, bill=10, peer=25): 100x == 1.0, 1000x == 10.0, bill_as_uv == 0.4
        b = flagged.iloc[1]
        assert b["ratio_bill_as_uv_to_peer"] == pytest.approx(0.4)
        assert b["ratio_100x_uv_to_peer"] == pytest.approx(1.0)
        assert b["ratio_1000x_uv_to_peer"] == pytest.approx(10.0)

        # Unvalued rows (D, E) carry NaN exp_876.
        assert np.isnan(flagged.iloc[3]["exp_876"])
        assert np.isnan(flagged.iloc[4]["exp_876"])

        summary = audit.summarize_hypotheses(flagged).set_index("hypothesis")
        # Row D has last=(139, 2) with 0 peer reports above 1 XOF, so 4 rows are evaluated.
        assert summary.loc["raw_uv", "evaluated"] == 4
        assert summary.loc["raw_uv", "within_2x"] == 0
        assert summary.loc["bill_as_unit_price", "exact_1"] == 1
        assert summary.loc["bill_as_unit_price", "within_2x"] == 2
        assert summary.loc["scale_1000x", "within_2x"] == 0

    def test_slope_separates_one_constant_rescaling_from_bills_unrelated_to_the_count(self):
        # Product 10: the bill is 10 whatever the count.  A per-unit amount in the bill
        # gives this, and so do ten one-unit purchases whose counts are wrong, so the slope
        # does not say which field is wrong.
        # Product 20: every bill divided by the same constant -> slope as before (+1).
        counts = np.array([10.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0, 60.0, 80.0, 100.0])
        rows = []
        # Normal rows for both products (slope = +1.0)
        for i, q in enumerate(counts, start=1):
            rows.append({"s07bq01": 10, "s07bq07b": 139, "s07bq07c": 1, "s07bq07a": q, "s07bq08": 25.0 * q})
            rows.append({"s07bq01": 20, "s07bq07b": 139, "s07bq07c": 1, "s07bq07a": q, "s07bq08": 500.0 * q})
        # Product 10 flagged: bill 10 at every count -> slope == 0
        for q in counts:
            rows.append({"s07bq01": 10, "s07bq07b": 139, "s07bq07c": 1, "s07bq07a": q, "s07bq08": 10.0})
        # Product 20 flagged: 500 * q / 1000 = 0.5 * q -> slope == +1
        for q in counts:
            rows.append({"s07bq01": 20, "s07bq07b": 139, "s07bq07c": 1, "s07bq07a": q, "s07bq08": 0.5 * q})

        el = audit.bill_quantity_elasticity(pd.DataFrame(rows), min_flagged=10).set_index("s07bq01")
        assert el.loc[10, "slope_flagged"] == pytest.approx(0.0, abs=1e-12)
        assert el.loc[10, "slope_normal"] == pytest.approx(1.0, abs=1e-12)
        assert el.loc[20, "slope_flagged"] == pytest.approx(1.0, abs=1e-12)
        assert el.loc[20, "slope_normal"] == pytest.approx(1.0, abs=1e-12)

    def test_compare_non25_bill_scaling_separates_panel_and_cross_section_signatures(self):
        # Reference 25-grid rows: 25 XOF/unit
        ref = [
            {"s07bq01": 146, "s07bq07b": 111, "s07bq07c": 1, "s07bq07a": float(q), "s07bq08": 25.0 * q}
            for q in (1, 2, 4, 10, 20)
        ]
        # Panel-like off-25-grid rows: bill 45 * q -> uv/c = 1.8, bill/c = 1.8*q
        # Use counts not divisible by 5 so 45 * q stays off the 25-FCFA grid.
        panel_n25 = [
            {"s07bq01": 146, "s07bq07b": 111, "s07bq07c": 1, "s07bq07a": float(q), "s07bq08": 45.0 * q}
            for q in (1, 2, 7, 13, 27)
        ]
        # Cross-section-like off-25-grid rows: bill 15 at every q -> bill/c = 0.6
        cs_n25 = [
            {"s07bq01": 146, "s07bq07b": 111, "s07bq07c": 1, "s07bq07a": float(q), "s07bq08": 15.0}
            for q in (1, 2, 7, 13, 27)
        ]
        p_tab = audit.compare_non25_bill_scaling(pd.DataFrame(ref + panel_n25)).set_index("q_bin")
        cs_tab = audit.compare_non25_bill_scaling(pd.DataFrame(ref + cs_n25)).set_index("q_bin")

        # At q in [20, 50) (q=27): Panel keeps uv/c=1.8 and bill/c=48.6, 0 rows <= 1 XOF.
        assert p_tab.loc["[20,50)", "median_uv_over_cell"] == pytest.approx(1.8)
        assert p_tab.loc["[20,50)", "median_bill_over_cell"] == pytest.approx(1.8 * 27.0)
        assert p_tab.loc["[20,50)", "n_uv_le_cutoff"] == 0

        # At q in [20, 50) (q=27): CS holds bill/c=0.6 flat and uv/c collapses to 0.6/27 (<= 1 XOF!).
        assert cs_tab.loc["[20,50)", "median_bill_over_cell"] == pytest.approx(0.6)
        assert cs_tab.loc["[20,50)", "median_uv_over_cell"] == pytest.approx((15.0 / 27.0) / 25.0)
        assert cs_tab.loc["[20,50)", "n_uv_le_cutoff"] == 1

    def test_reconcile_with_conso_classifies_all_arms_and_guards_duplicates(self):
        flagged = audit.screen_sub1xof_hypotheses(_synthetic_screened())
        ann = audit.ANNUALIZATION_FACTOR
        conso = pd.DataFrame([
            # Row A (950, 1, 161): conso keeps raw #876 (30 * 0.625 * 365/7)
            {"grappe": 950, "menage": 1, "vague": 1, "codpr": 161, "modep": 1, "depan": 30.0 * 0.625 * ann},
            # Non-purchase modep=3 (Don) on same key must be filtered out before merge
            {"grappe": 950, "menage": 1, "vague": 1, "codpr": 161, "modep": 3, "depan": 99999.0},
            # Row B (950, 2, 161): conso revalues at 25 XOF/sachet (40 * 25 * 365/7)
            {"grappe": 950, "menage": 2, "vague": 1, "codpr": 161, "modep": 1, "depan": 40.0 * 25.0 * ann},
            # Row C (950, 3, 26): absent from conso -> missing_conso
            # Row D (950, 4, 161): unvalued by #876 but priced in conso -> unvalued_876_has_conso
            {"grappe": 950, "menage": 4, "vague": 1, "codpr": 161, "modep": 1, "depan": 12.0 * 25.0 * ann},
            # Row E (950, 5, 26): zero remainder, absent from conso -> zero_remainder_no_achat
        ])

        before_f, before_c = flagged.copy(deep=True), conso.copy(deep=True)
        rec = audit.reconcile_with_conso(flagged, conso)
        pd.testing.assert_frame_equal(flagged, before_f, check_exact=True)
        pd.testing.assert_frame_equal(conso, before_c, check_exact=True)

        assert rec["conso_status"].tolist() == [
            "matches_876_raw",
            "differs_from_876",
            "missing_conso",
            "unvalued_876_has_conso",
            "zero_remainder_no_achat",
        ]
        assert rec["conso_matches_876"].tolist() == [True, False, False, False, False]
        assert rec["conso_differs_876"].tolist() == [False, True, False, False, False]
        assert rec.loc[1, "conso_implied_uv"] == pytest.approx(25.0)
        assert rec.loc[1, "ratio_conso_to_876"] == pytest.approx(100.0)

        by_prod = audit.summarize_by_product(rec).set_index("s07bq01")
        assert int(by_prod.loc[161, "n"]) == 3
        assert int(by_prod.loc[161, "valued_876"]) == 2
        assert int(by_prod.loc[161, "conso_matches_876"]) == 1
        assert int(by_prod.loc[161, "conso_differs_876"]) == 1

        # Duplicate modep==1 keys in conso must raise.
        dup_conso = pd.concat([conso.iloc[[0]], conso.iloc[[0]]], ignore_index=True)
        with pytest.raises(ValueError, match="in conso_achat"):
            audit.reconcile_with_conso(flagged, dup_conso)

        # So must a flagged line that appears twice, or has no key: it would be counted twice.
        dup_flagged = pd.concat([flagged, flagged.iloc[[0]]], ignore_index=True)
        with pytest.raises(ValueError, match="duplicate .* in flagged"):
            audit.reconcile_with_conso(dup_flagged, conso)
        with pytest.raises(ValueError, match="missing .* in flagged"):
            audit.reconcile_with_conso(flagged.assign(vague=np.nan), conso)

        # A sum over no recorded value is missing, not 0.
        status = audit.summarize_conso_status(rec).set_index("conso_status")
        assert np.isnan(status.loc["missing_conso", "exp_conso_weekly_sum"])
        assert np.isnan(status.loc["unvalued_876_has_conso", "exp_876_sum"])
        assert status.loc["unvalued_876_has_conso", "exp_conso_weekly_sum"] == pytest.approx(300.0)
        assert np.isnan(by_prod.loc[26, "exp_conso_weekly_sum"])

        # A lower value differs too: the status has no direction.
        lower = conso.assign(depan=conso["depan"].where(conso.index != 0, conso["depan"] / 2))
        assert audit.reconcile_with_conso(flagged, lower).loc[0, "conso_status"] == "differs_from_876"

    def test_empty_and_invalid_argument_guards(self):
        screened = _synthetic_screened()
        # Threshold below minimum unit value yields an empty frame with full schema.
        empty_f = audit.screen_sub1xof_hypotheses(screened, max_unit_value=0.01)
        assert empty_f.empty
        assert {"ratio_raw_uv_to_peer", "ratio_bill_as_uv_to_peer", "ratio_1000x_uv_to_peer"} <= set(empty_f.columns)
        hyp = audit.summarize_hypotheses(empty_f)
        assert (hyp["evaluated"] == 0).all()

        empty_conso = pd.DataFrame(columns=["grappe", "menage", "vague", "codpr", "modep", "depan"])
        empty_rec = audit.reconcile_with_conso(empty_f, empty_conso)
        assert empty_rec.empty and audit.summarize_by_product(empty_rec).empty

        for bad in (0, -1.0, np.nan, np.inf, True):
            with pytest.raises(ValueError):
                audit.screen_sub1xof_hypotheses(screened, max_unit_value=bad)
        with pytest.raises(KeyError):
            audit.screen_sub1xof_hypotheses(screened.drop(columns=["s07bq08"]))


class TestBuildClosureIsolation:
    """Prove 0 cache-hash coupling without hardcoding 64-char hex hash strings."""

    def test_no_library_or_country_module_imports_audit_module(self):
        pkg_root = Path(audit.__file__).resolve().parent
        target = "_burkina_2021_sub1xof_audit"
        importers = []
        for py in sorted(pkg_root.rglob("*.py")):
            if py.resolve() == Path(audit.__file__).resolve():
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
        assert importers == [], f"Unexpected build-path import(s) of {target}: {importers}"

    def test_not_registered_in_build_transforms(self):
        from lsms_library import _build_registry as R

        offenders = [
            qn
            for qn, (fn, _tables) in R._BUILD_TRANSFORMS.items()
            if "_burkina_2021_sub1xof_audit" in qn
            or "_burkina_2021_sub1xof_audit" in getattr(fn, "__module__", "")
        ]
        assert offenders == [], offenders

    def test_burkina_cache_hashes_are_deterministic_sha256_digests(self):
        import lsms_library as ll

        co = ll.Country("Burkina_Faso", preload_panel_ids=False)
        hex64 = re.compile(r"^[0-9a-f]{64}$")

        h_country_1 = co._table_cache_hash("food_acquired", co.waves)
        h_country_2 = co._table_cache_hash("food_acquired", co.waves)
        assert hex64.match(h_country_1), h_country_1
        assert h_country_1 == h_country_2

        for wave in ("2018-19", "2021-22"):
            hw_1 = co[wave]._input_hash("food_acquired")
            hw_2 = co[wave]._input_hash("food_acquired")
            assert hex64.match(hw_1), (wave, hw_1)
            assert hw_1 == hw_2


# ---------------------------------------------------------------------------
# Tier 2: Held-data L1 verification on Burkina Faso 2018-19 & 2021-22
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def burkina_audit():
    return audit.audit_burkina_three_files()


@pytest.mark.requires_s3
class TestGH2135HeldBurkinaFaso:
    def test_exact_three_file_reproduction_table(self, burkina_audit):
        tbl = burkina_audit["three_file_table"].set_index(["t", "component"])

        # 2018-19 control
        r18 = tbl.loc[("2018-19", "All")]
        assert int(r18["paid_lines"]) == 97_966
        assert int(r18["low_unit_value"]) == 0
        assert int(r18["paid_off_25_grid"]) == 76

        # 2021-22 Panel control
        rp = tbl.loc[("2021-22", "Panel")]
        assert int(rp["paid_lines"]) == 50_270
        assert int(rp["low_unit_value"]) == 0
        assert int(rp["paid_off_25_grid"]) == 2_873
        assert int(rp["paid_off_5_grid"]) == 2  # the two #2054 9,999 bills

        # 2021-22 Cross-Section target
        rcs = tbl.loc[("2021-22", "Cross_Section")]
        assert int(rcs["paid_lines"]) == 108_453
        assert int(rcs["low_unit_value"]) == 260
        assert int(rcs["households"]) == 244
        assert int(rcs["clusters"]) == 146
        assert int(rcs["products"]) == 17
        assert int(rcs["vague_1"]) == 162
        assert int(rcs["vague_2"]) == 98
        assert int(rcs["with_remainder"]) == 258
        assert int(rcs["valued_876"]) == 253
        assert int(rcs["unpriced_with_remainder"]) == 5
        assert int(rcs["zero_remainder"]) == 2
        assert int(rcs["strictly_below_one_all"]) == 220
        assert int(rcs["strictly_below_one_pos_rem"]) == 218
        assert float(rcs["exp_876_sum"]) == pytest.approx(2_594.8017, abs=1e-3)
        assert int(rcs["paid_off_25_grid"]) == 11_899
        assert int(rcs["paid_off_5_grid"]) == 0

    def test_exact_17_product_breakdown(self, burkina_audit):
        by_prod = burkina_audit["by_product"]
        assert len(by_prod) == 17
        assert int(by_prod["n"].sum()) == 260
        assert int(by_prod["with_remainder"].sum()) == 258
        assert int(by_prod["valued_876"].sum()) == 253
        assert int(by_prod["off_25_grid"].sum()) == 238
        assert float(by_prod["exp_876_sum"].sum()) == pytest.approx(2_594.8017, abs=1e-3)

        expected_counts = {
            26: 63,
            157: 49,
            138: 33,
            146: 32,
            161: 30,
            156: 17,
            141: 10,
            144: 7,
            100: 6,
            95: 3,
            96: 3,
            25: 2,
            46: 1,
            74: 1,
            76: 1,
            80: 1,
            153: 1,
        }
        got_counts = dict(zip(by_prod["s07bq01"].astype(int), by_prod["n"].astype(int)))
        assert got_counts == expected_counts

    def test_ratios_slopes_and_panel_vs_cs_scaling(self, burkina_audit):
        hyp = burkina_audit["hypotheses"].set_index("hypothesis")
        # Bills times 1,000: median 17.5 times the peer median, none within 25%.
        assert hyp.loc["scale_1000x", "evaluated"] == 260
        assert hyp.loc["scale_1000x", "median_ratio"] == pytest.approx(17.5)
        assert int(hyp.loc["scale_1000x", "within_25pct"]) == 0
        assert int(hyp.loc["scale_1000x", "within_2x"]) == 3

        # Bill and count exchanged: median 0.095 times the peer median, 6 within 2x.
        assert hyp.loc["field_swap", "median_ratio"] < 0.15
        assert int(hyp.loc["field_swap", "within_2x"]) == 6

        # The bill read as a unit price: 112 of 260 within 2x, 53 within 25%, median 0.40.  The bill
        # times 100 lands on more (138 and 71), so the ratios do not single out one reading.
        assert hyp.loc["bill_as_unit_price", "median_ratio"] == pytest.approx(0.40)
        assert int(hyp.loc["bill_as_unit_price", "within_25pct"]) == 53
        assert int(hyp.loc["bill_as_unit_price", "within_2x"]) == 112
        assert int(hyp.loc["scale_100x", "within_25pct"]) == 71
        assert int(hyp.loc["scale_100x", "within_2x"]) == 138
        assert hyp.loc["scale_100x", "median_ratio"] == pytest.approx(1.75)

        # Slopes in the seven cells with ten or more flagged rows: +0.41 to +0.95 on the other
        # paid rows, -0.29 to +0.24 on the flagged ones.
        el = burkina_audit["elasticity"]
        assert len(el) == 7
        assert (el["slope_normal"] > 0.40).all()
        assert (el["slope_flagged"] < 0.30).all()
        # The 5 largest size-1 cells of products 26, 146, 156, 157 and 161 have negative slopes.
        neg_cells = el.loc[el["s07bq01"].isin([26, 146, 156, 157, 161]) & (el["s07bq07c"] == 1)]
        assert len(neg_cells) == 5
        assert (neg_cells["slope_flagged"] < 0.0).all()

        # Off-25-FCFA-grid bills in the two files:
        p_s = burkina_audit["panel_non25_scaling"].set_index("q_bin")
        cs_s = burkina_audit["cs_non25_scaling"].set_index("q_bin")
        # In Panel, bill/cell_uv grows linearly with q (~1.9 -> ~40.4) while uv/cell_uv stays ~1.7-1.9.
        assert p_s.loc["[20,50)", "median_uv_over_cell"] > 1.5
        assert p_s.loc["[20,50)", "median_bill_over_cell"] > 30.0
        assert int(p_s["n_uv_le_cutoff"].sum()) == 0
        # In Cross-Section, bill/cell_uv stays flat (~0.5-1.05) for q >= 5 while uv/cell_uv collapses.
        for qbin in ("[5,10)", "[10,20)", "[20,50)", ">=50"):
            assert 0.4 <= cs_s.loc[qbin, "median_bill_over_cell"] <= 1.15
        assert cs_s.loc["[20,50)", "median_uv_over_cell"] < 0.05
        assert int(cs_s["n_uv_le_cutoff"].sum()) == 238

    def test_ehcvm_conso_comparison(self, burkina_audit):
        csum = burkina_audit["conso_summary"].set_index("conso_status")
        assert int(csum.loc["matches_876_raw", "rows"]) == 161
        assert int(csum.loc["differs_from_876", "rows"]) == 92
        assert int(csum.loc["unvalued_876_has_conso", "rows"]) == 5
        assert int(csum.loc["zero_remainder_no_achat", "rows"]) == 2
        assert "missing_conso" not in csum.index

        # Weekly spending sums on the 253 valued rows:
        assert float(csum.loc["matches_876_raw", "exp_876_sum"]) == pytest.approx(1_781.17, abs=0.05)
        assert float(csum.loc["matches_876_raw", "exp_conso_weekly_sum"]) == pytest.approx(1_781.17, abs=0.05)
        assert float(csum.loc["differs_from_876", "exp_876_sum"]) == pytest.approx(813.63, abs=0.05)
        assert float(csum.loc["differs_from_876", "exp_conso_weekly_sum"]) == pytest.approx(29_161.19, abs=0.5)

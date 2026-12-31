"""GH #2071: GhanaSPS 2017-18 Section 4O buyer-channel crop-sales audit tests.

Two tiers:
1. Offline synthetic unit tests (no microdata; ``-m "not requires_s3"``):
   - Extreme channel quantity (``>1,000x`` LOO median) vs ordinary round
     ``10,000`` within a normal distribution (neither recoded nor falsely
     flagged).
   - Extreme unit price (``>1,000x`` LOO median, e.g. Old Cedi 10,000:1 or
     total-revenue-in-unit-price-slot) while preserving native values.
   - Two-unit multi-channel sales on the same harvest observation: distinct
     channels preserved, combined replay omits ``Quantity_sold`` (no unit
     inference from harvest ``u``) while summing ``Value_sold``.
   - Incomplete ``(quantity, unit, price)`` triples, unlinked sales, and
     explicit thin-reference / no-comparable-unit alerts.
   - Source-precision (``float32`` vs ``float64``) replay parity and input
     non-mutation.
   - Zero build-closure coupling: ``_ghanasps_sales_audit`` absent from
     ``ghanasps`` / build-transform closures, and ``quantity_audit`` silence
     when ``Unit_sold`` is absent.
   - Equal cache keys for the nine original GhanaSPS tables with and
     without importing the private audit, on the same revision (#2800).
2. Held-data verification tests (``@pytest.mark.requires_s3``):
   - Exact ``6,428`` rows, ``3,490`` positive ``Value_sold`` totalling
     ``GHS 157,334,818.67``, ``27.20%`` top-1 / ``70.03%`` top-4 / ``82.09%``
     top-10 concentration.
   - Exact Wave / Country / Feature parity and ``0.0`` max-diff source-precision
     replay of Section 4O's nine buyer channels.
   - Exact detection of the 4 extreme channel reports (3 quantity ``>1,000x``,
     1 unit price ``>1,000x``, all ``n_ref >= 30``, all 4 exceeding same-unit
     harvest quantity, only 1 carrying ``10,000``), plus thin-reference alerts
     catching Ranks #6 and #7.
   - Exact structural counts.
"""
from __future__ import annotations

import ast
import json
from pathlib import Path
import subprocess
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry, _ghanasps_sales_audit as audit, quantity_audit
from lsms_library.paths import countries_root


def _make_wide_row(
    i: str,
    plot_id: str,
    crop: str,
    channel_specs: dict[str, tuple[object, object, object]],
    *,
    f32_channels: set[str] | None = None,
) -> dict[str, object]:
    """Build one synthetic Section 4O wide row across the 9 buyer channels."""
    row: dict[str, object] = {"FPrimary": i, "plotid": plot_id, "cropname": crop}
    f32_channels = f32_channels or set()
    for ch in audit.SALE_CHANNELS:
        q, u, p = channel_specs.get(ch, (np.nan, pd.NA, np.nan))
        if ch in f32_channels:
            row[f"{ch}soldquantity"] = np.float32(q) if pd.notna(q) else np.float32(np.nan)
            row[f"{ch}soldprice"] = np.float32(p) if pd.notna(p) else np.float32(np.nan)
        else:
            row[f"{ch}soldquantity"] = float(q) if pd.notna(q) else np.nan
            row[f"{ch}soldprice"] = float(p) if pd.notna(p) else np.nan
        row[f"{ch}soldunit"] = u
    return row


def _to_wide_df(rows: list[dict[str, object]], f32_channels: set[str] | None = None) -> pd.DataFrame:
    df = pd.DataFrame(rows)
    for ch in (f32_channels or set()):
        df[f"{ch}soldquantity"] = df[f"{ch}soldquantity"].astype(np.float32)
        df[f"{ch}soldprice"] = df[f"{ch}soldprice"].astype(np.float32)
    return df


# ---------------------------------------------------------------------------
# Offline synthetic tests (data-free)
# ---------------------------------------------------------------------------

class TestGH2071SyntheticChannelAudit:
    def test_extreme_quantity_vs_ordinary_10000_no_blanket_recode(self):
        """Extreme quantity (>1,000x median) fires; an ordinary round 10,000
        inside a 10,000-scale distribution is NEVER recoded or falsely flagged."""
        sales_rows = []
        harvest_rows = []
        # 35 normal Cocoa / Maxi bag / orgs sales: qty ~ 5, price ~ 475
        for k in range(35):
            hh = f"H_C_{k:02d}"
            q = 4.0 + (k % 3)  # 4, 5, 6 -> median 5
            sales_rows.append(_make_wide_row(hh, "1", "Cocoa", {"orgs": (q, "Maxi bag", 475.0)}))
            harvest_rows.append({"i": hh, "plot_id": "1", "j": "Cocoa", "u": "Maxi bag", "Quantity": q + 1.0})

        # 1 extreme quantity outlier: qty=7,125 (1,425x median 5), price=3,325 (7x median)
        sales_rows.append(
            _make_wide_row("H_C_EXT", "1", "Cocoa", {"orgs": (7125.0, "Maxi bag", 3325.0)}, f32_channels={"orgs"})
        )
        harvest_rows.append({"i": "H_C_EXT", "plot_id": "1", "j": "Cocoa", "u": "Maxi bag", "Quantity": 15.0})

        # 35 ordinary small-fruit sales where 10,000 fruits is completely normal
        # (median = 10,000 fruits at 0.25 GHS/fruit -> 2,500 GHS total)
        for k in range(35):
            hh = f"H_F_{k:02d}"
            q = 9000.0 + (k % 3) * 1000.0  # 9000, 10000, 11000 -> median 10000
            sales_rows.append(_make_wide_row(hh, "1", "Orange/Tangerine", {"traders": (q, "Fruit", 0.25)}))
            harvest_rows.append({"i": hh, "plot_id": "1", "j": "Orange/Tangerine", "u": "Fruit", "Quantity": 12000.0})

        sales_df = _to_wide_df(sales_rows, f32_channels={"orgs"})
        harvest_df = pd.DataFrame(harvest_rows)
        before_sales = sales_df.copy(deep=True)
        before_harv = harvest_df.copy(deep=True)

        extracted = audit.extract_ghanasps_4o_channel_sales(sales_df, harvest_df)
        screened = audit.screen_ghanasps_channel_sales(extracted, min_ref=30)

        # Input frames untouched
        pd.testing.assert_frame_equal(sales_df, before_sales)
        pd.testing.assert_frame_equal(harvest_df, before_harv)

        by_hh = screened.set_index("i")
        ext = by_hh.loc["H_C_EXT"]
        assert bool(ext["alert_qty_gt_1000x"]) is True
        assert bool(ext["alert_price_gt_1000x"]) is False
        assert bool(ext["sold_exceeds_harvest_same_unit"]) is True
        assert ext["ch_ref_n"] == 35
        assert ext["ch_qty_median"] == pytest.approx(5.0)
        assert ext["ch_qty_ratio"] == pytest.approx(1425.0)
        assert "extreme_quantity_1000x" in str(ext["alert_codes"])
        # Source-precision float32 product preserved verbatim alongside float64
        assert ext["quantity_sold"] == pytest.approx(7125.0)
        assert ext["unit_price"] == pytest.approx(3325.0)
        assert ext["channel_value_source_prec"] == pytest.approx(23_690_624.0)
        assert ext["channel_value"] == pytest.approx(23_690_625.0)

        # Ordinary round 10,000 fruit sales are NOT recoded and NOT flagged
        ordinary_10k = screened.loc[
            screened["j"].eq("Orange/Tangerine") & screened["quantity_sold"].eq(10000.0)
        ]
        assert len(ordinary_10k) >= 10
        assert (ordinary_10k["quantity_sold"] == 10000.0).all()
        assert not ordinary_10k["alert_qty_gt_100x"].any()
        assert not ordinary_10k["alert_qty_gt_1000x"].any()
        assert not ordinary_10k["has_alert"].any()

    def test_extreme_unit_price_old_cedi_or_total_revenue_in_price_slot(self):
        """Extreme unit price (>1,000x median, e.g. 10,000 per yam tuber) fires
        while preserving reported quantity, unit price, and value unchanged."""
        sales_rows = []
        harvest_rows = []
        for k in range(32):
            hh = f"H_Y_{k:02d}"
            p = 3.0 + (k % 2) * 0.5  # 3.0, 3.5 -> median 3.0/3.25
            sales_rows.append(_make_wide_row(hh, "1", "Yam", {"traders": (400.0, "Tuber", p)}))
            harvest_rows.append({"i": hh, "plot_id": "1", "j": "Yam", "u": "Tuber", "Quantity": 600.0})

        # 10,000 GHS/tuber (Old Cedi 10,000:1 slip or total revenue in price slot)
        sales_rows.append(_make_wide_row("H_Y_EXT", "1", "Yam", {"traders": (2000.0, "Tuber", 10000.0)}))
        harvest_rows.append({"i": "H_Y_EXT", "plot_id": "1", "j": "Yam", "u": "Tuber", "Quantity": 400.0})

        extracted = audit.extract_ghanasps_4o_channel_sales(_to_wide_df(sales_rows), pd.DataFrame(harvest_rows))
        screened = audit.screen_ghanasps_channel_sales(extracted, min_ref=30).set_index("i")

        ext = screened.loc["H_Y_EXT"]
        assert bool(ext["alert_price_gt_1000x"]) is True
        assert bool(ext["alert_qty_gt_1000x"]) is False
        assert bool(ext["sold_exceeds_harvest_same_unit"]) is True
        assert ext["ch_ref_n"] == 32
        assert ext["ch_price_ratio"] > 3000.0
        assert ext["unit_price"] == pytest.approx(10000.0)
        assert ext["channel_value"] == pytest.approx(20_000_000.0)
        assert "extreme_price_1000x" in str(ext["alert_codes"])

    def test_two_unit_multi_channel_preserves_channels_and_omits_single_unit_without_inference(self):
        """A harvest observation sold across two channels in different units keeps
        both channels separate and sets combined Quantity_sold to NaN without
        ever inferring a sold unit from harvest u."""
        sales_rows = [
            _make_wide_row(
                "HH_TWO", "1", "Maize",
                {"samecomm": (1.0, "Maxi bag", 180.0), "traders": (4.0, "Mini bag", 45.0)},
            ),
            # Same-unit multi-channel sale SHOULD sum Quantity_sold
            _make_wide_row(
                "HH_SAME", "1", "Maize",
                {"samecomm": (2.0, "Maxi bag", 180.0), "traders": (3.0, "Maxi bag", 170.0)},
            ),
        ]
        harvest_df = pd.DataFrame([
            {"i": "HH_TWO", "plot_id": "1", "j": "Maize", "u": "Maxi bag", "Quantity": 6.0},
            {"i": "HH_SAME", "plot_id": "1", "j": "Maize", "u": "Maxi bag", "Quantity": 6.0},
        ])
        extracted = audit.extract_ghanasps_4o_channel_sales(_to_wide_df(sales_rows), harvest_df)
        screened = audit.screen_ghanasps_channel_sales(extracted, min_ref=30)
        replayed = audit.replay_served_crop_sales(extracted).set_index("i")

        two_rows = screened.loc[screened["i"].eq("HH_TWO")]
        assert len(two_rows) == 2
        assert set(two_rows["channel"]) == {"samecomm", "traders"}
        assert set(two_rows["sale_unit"]) == {"Maxi bag", "Mini bag"}
        assert two_rows["is_multi_channel"].all()
        assert two_rows["is_two_unit_sale"].all()
        assert (two_rows["record_n_sale_units"] == 2).all()
        assert two_rows["alert_codes"].str.contains("two_unit_multi_channel").all()

        # Combined replay: Value_sold sums both channels, Quantity_sold is NaN
        assert replayed.loc["HH_TWO", "Value_sold"] == pytest.approx(360.0)
        assert pd.isna(replayed.loc["HH_TWO", "Quantity_sold"])
        assert replayed.loc["HH_TWO", "n_sale_units"] == 2

        # Same-unit multi-channel replay sums both Quantity_sold and Value_sold
        assert replayed.loc["HH_SAME", "Value_sold"] == pytest.approx(870.0)
        assert replayed.loc["HH_SAME", "Quantity_sold"] == pytest.approx(5.0)
        assert replayed.loc["HH_SAME", "n_sale_units"] == 1

    def test_incomplete_pairs_unlinked_sales_and_thin_or_uncomparable_reference_alerts(self):
        """Incomplete triples, unlinked sales, uncomparable units ('Other'), and
        thin references (< min_ref) all emit explicit structured alerts without
        inferring sale_unit from harvest_unit."""
        sales_rows = [
            # 1) Missing price (quantity + unit present, price NaN)
            _make_wide_row("HH_NOPRICE", "1", "Maize", {"traders": (5.0, "Maxi bag", np.nan)}),
            # 2) Missing quantity (price + unit present, qty NaN)
            _make_wide_row("HH_NOQTY", "1", "Maize", {"traders": (np.nan, "Maxi bag", 200.0)}),
            # 3) Missing sale unit (qty + price present, unit NA) — MUST NOT borrow harvest_unit!
            _make_wide_row("HH_NOUNIT", "1", "Maize", {"traders": (5.0, pd.NA, 200.0)}),
            # 4) Unit only (unit present, qty & price NaN)
            _make_wide_row("HH_UNITONLY", "1", "Maize", {"traders": (np.nan, "Maxi bag", np.nan)}),
            # 5) Uncomparable unit ('Other') with positive qty & price
            _make_wide_row("HH_OTHER", "1", "Mango", {"orgs": (1.0, "Other", 10000.0)}),
            # 6) Thin reference cell (n_ref < 30) with comparable named unit
            _make_wide_row("HH_THIN", "1", "Palm Nuts", {"other": (1000.0, "Single", 4000.0)}),
            # 7) Unlinked sale (no matching harvest row)
            _make_wide_row("HH_UNLINKED", "2", "Orange/Tangerine", {"traders": (10000.0, "Fruit", 600.0)}),
        ]
        harvest_df = pd.DataFrame([
            {"i": "HH_NOPRICE", "plot_id": "1", "j": "Maize", "u": "Maxi bag", "Quantity": 10.0},
            {"i": "HH_NOQTY", "plot_id": "1", "j": "Maize", "u": "Maxi bag", "Quantity": 10.0},
            {"i": "HH_NOUNIT", "plot_id": "1", "j": "Maize", "u": "Maxi bag", "Quantity": 10.0},
            {"i": "HH_UNITONLY", "plot_id": "1", "j": "Maize", "u": "Maxi bag", "Quantity": 10.0},
            {"i": "HH_OTHER", "plot_id": "1", "j": "Mango", "u": "Other", "Quantity": 1.0},
            {"i": "HH_THIN", "plot_id": "1", "j": "Palm Nuts", "u": "Single", "Quantity": 1000.0},
        ])

        extracted = audit.extract_ghanasps_4o_channel_sales(_to_wide_df(sales_rows), harvest_df)
        screened = audit.screen_ghanasps_channel_sales(extracted, min_ref=30).set_index("i")
        replayed = audit.replay_served_crop_sales(extracted).set_index("i")

        # 1) Missing price -> Value_sold NaN in replay, Quantity_sold kept (same unit), alert emitted
        assert screened.loc["HH_NOPRICE", "pair_status"] == "missing_price"
        assert bool(screened.loc["HH_NOPRICE", "alert_incomplete_pair"]) is True
        assert "incomplete_pair:missing_price" in str(screened.loc["HH_NOPRICE", "alert_codes"])
        assert pd.isna(replayed.loc["HH_NOPRICE", "Value_sold"])
        assert replayed.loc["HH_NOPRICE", "Quantity_sold"] == pytest.approx(5.0)

        # 2) Missing quantity
        assert screened.loc["HH_NOQTY", "pair_status"] == "missing_quantity"
        assert "incomplete_pair:missing_quantity" in str(screened.loc["HH_NOQTY", "alert_codes"])

        # 3) Missing sale unit: MUST stay NA (never inferred from harvest_unit='Maxi bag')
        assert pd.isna(screened.loc["HH_NOUNIT", "sale_unit"])
        assert screened.loc["HH_NOUNIT", "harvest_unit"] == "Maxi bag"
        assert bool(screened.loc["HH_NOUNIT", "same_unit_as_harvest"]) is False
        assert screened.loc["HH_NOUNIT", "pair_status"] == "missing_unit"
        assert pd.isna(replayed.loc["HH_NOUNIT", "Quantity_sold"])
        assert replayed.loc["HH_NOUNIT", "Value_sold"] == pytest.approx(1000.0)

        # 4) Unit only
        assert screened.loc["HH_UNITONLY", "pair_status"] == "unit_only"
        assert bool(screened.loc["HH_UNITONLY", "alert_incomplete_pair"]) is True

        # 5) Uncomparable unit ('Other')
        assert bool(screened.loc["HH_OTHER", "alert_no_comparable_unit"]) is True
        assert "no_comparable_unit" in str(screened.loc["HH_OTHER", "alert_codes"])
        assert pd.isna(replayed.loc["HH_OTHER", "Quantity_sold"])
        assert replayed.loc["HH_OTHER", "Value_sold"] == pytest.approx(10000.0)

        # 6) Thin reference (n_ref == 0 < 30)
        assert bool(screened.loc["HH_THIN", "alert_thin_channel_ref"]) is True
        assert bool(screened.loc["HH_THIN", "alert_thin_pooled_ref"]) is True
        assert int(screened.loc["HH_THIN", "ch_ref_n"]) == 0
        assert "thin_channel_reference" in str(screened.loc["HH_THIN", "alert_codes"])
        assert "thin_pooled_reference" in str(screened.loc["HH_THIN", "alert_codes"])

        # 7) Unlinked sale
        assert bool(screened.loc["HH_UNLINKED", "unlinked_sale"]) is True
        assert bool(screened.loc["HH_UNLINKED", "matched_delivered_harvest"]) is False
        assert "unlinked_sale" in str(screened.loc["HH_UNLINKED", "alert_codes"])

    def test_empty_and_validation_guards(self):
        empty_sales = pd.DataFrame(columns=["FPrimary", "plotid", "cropname", "traderssoldquantity", "traderssoldunit", "traderssoldprice"])
        ext = audit.extract_ghanasps_4o_channel_sales(empty_sales)
        assert ext.empty
        scr = audit.screen_ghanasps_channel_sales(ext)
        assert scr.empty
        assert scr.attrs["summary"]["rows_screened"] == 0

        with pytest.raises(ValueError, match="missing required key columns"):
            audit.extract_ghanasps_4o_channel_sales(pd.DataFrame({"FPrimary": ["1"]}))
        with pytest.raises(ValueError, match="min_ref"):
            audit.screen_ghanasps_channel_sales(ext, min_ref=0)

    def test_quantity_audit_is_silent_without_unit_sold(self):
        """Confirms why Site Q's Quantity_sold / Sale_price screens are silent on
        GhanaSPS crop_production: they require an explicit Unit_sold column."""
        rows = [
            ("2017-18", f"H{k:02d}", "1", "Cocoa", "Maxi bag", "annual", 10.0, 5.0, 2375.0)
            for k in range(35)
        ]
        rows.append(("2017-18", "H_EXT", "1", "Cocoa", "Maxi bag", "annual", 11.0, 6435.0, 42_792_752.0))
        df = pd.DataFrame(
            rows,
            columns=["t", "i", "plot_id", "j", "u", "season", "Quantity", "Quantity_sold", "Value_sold"],
        ).set_index(["t", "i", "plot_id", "j", "u", "season"])
        assert quantity_audit.audit_quantities(df, column="Quantity_sold", country="GhanaSPS", table="crop_production") == []
        assert quantity_audit.audit_quantities(df, column="Sale_price", country="GhanaSPS", table="crop_production") == []

    def test_zero_build_closure_coupling(self):
        """_ghanasps_sales_audit must NOT appear in ghanasps.py, GhanaSPS wave
        scripts, or any @build_transform closure (so 0 cache hashes move)."""
        gsps_root = countries_root() / "GhanaSPS"
        py_files = [
            gsps_root / "_" / "ghanasps.py",
            *sorted(gsps_root.glob("*/_/crop_production.py")),
            *sorted(gsps_root.glob("*/_/mapping.py")),
        ]
        for path in py_files:
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all("_ghanasps_sales_audit" not in a.name for a in node.names), path
                elif isinstance(node, ast.ImportFrom):
                    assert "_ghanasps_sales_audit" not in (node.module or ""), path
                    assert all("_ghanasps_sales_audit" not in a.name for a in node.names), path

        for qname, (fn, _) in _build_registry._BUILD_TRANSFORMS.items():
            assert "_ghanasps_sales_audit" not in qname
            parts = _build_registry._closure_parts(fn, set())
            assert all("_ghanasps_sales_audit" not in p for p in parts), qname

        # framework_imports_fingerprint on GhanaSPS/_/ghanasps.py cannot pull this module
        assert _build_registry.framework_imports_fingerprint((str(gsps_root / "_" / "ghanasps.py"),)) is not None


def test_sales_audit_leaves_ghanasps_build_keys_unchanged(fresh_process_fingerprints):
    """Compare this worker, which imports the audit, to a clean control (#2800)."""
    tables = (
        "crop_production", "food_acquired", "household_roster", "housing",
        "individual_education", "livestock", "plot_features", "plot_labor", "sample",
    )
    assert audit.__name__ in sys.modules
    c = ll.Country("GhanaSPS", preload_panel_ids=False)
    keys = {table: c._table_cache_hash(table, c.waves) for table in tables}
    keys["transforms"] = _build_registry.build_transforms_fingerprint()
    assert all(isinstance(key, str) and len(key) == 64 for key in keys.values())

    # A historical digest also changes for unrelated framework and scheme
    # edits. Compute the control from this checkout, with no audit import.
    control = """
import json
from pathlib import Path
import sys
import lsms_library as ll
from lsms_library import _build_registry
from lsms_library.paths import countries_root

module, package, countries, *tables = sys.argv[1:]
assert Path(ll.__file__).resolve() == Path(package)
assert countries_root().resolve() == Path(countries)
assert module not in sys.modules
c = ll.Country("GhanaSPS", preload_panel_ids=False)
keys = {table: c._table_cache_hash(table, c.waves) for table in tables}
keys["transforms"] = _build_registry.build_transforms_fingerprint()
assert module not in sys.modules
print(json.dumps(keys))
"""
    result = subprocess.run(
        [sys.executable, "-c", control, audit.__name__, str(Path(ll.__file__).resolve()),
         str(countries_root().resolve()), *tables],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert keys == json.loads(result.stdout)


# ---------------------------------------------------------------------------
# Held-data verification tests (GhanaSPS 2017-18)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
class TestGH2071HeldGhanaSPS2017CropSales:
    @pytest.fixture(scope="class")
    def held_artifacts(self):
        c = ll.Country("GhanaSPS")
        wave_obj = ll.country.Wave("2017-18", "2017-18", c)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            w17 = wave_obj.grab_data("crop_production")
            cp_all = c.crop_production()
            fp_all = ll.Feature("crop_production")(["GhanaSPS"])

        cp17 = cp_all.loc[cp_all.index.get_level_values("t").astype(str) == "2017-18"].copy()
        fp17 = fp_all.loc[fp_all.index.get_level_values("t").astype(str) == "2017-18"].copy()
        extracted = audit.extract_ghanasps_4o_channel_sales()
        screened_all = audit.screen_ghanasps_channel_sales(extracted, matched_only=False)
        screened_matched = audit.screen_ghanasps_channel_sales(extracted, matched_only=True)
        replayed = audit.replay_served_crop_sales(extracted)
        return {
            "w17": w17,
            "cp17": cp17,
            "fp17": fp17,
            "extracted": extracted,
            "screened_all": screened_all,
            "screened_matched": screened_matched,
            "replayed": replayed,
        }

    def test_baseline_counts_concentration_and_wave_country_feature_parity(self, held_artifacts):
        w17 = held_artifacts["w17"]
        cp17 = held_artifacts["cp17"]
        fp17 = held_artifacts["fp17"]
        replayed = held_artifacts["replayed"]

        assert len(w17) == 6428
        assert len(cp17) == 6428
        assert len(fp17) == 6428

        pos_vs = cp17["Value_sold"].dropna()
        pos_vs = pos_vs[pos_vs > 0]
        assert len(pos_vs) == 3490
        total_vs = float(pos_vs.sum())
        assert total_vs == pytest.approx(157_334_818.674932, rel=1e-9)

        top = pos_vs.sort_values(ascending=False)
        assert float(top.iloc[0]) / total_vs * 100.0 == pytest.approx(27.1985, abs=0.01)
        assert float(top.iloc[:4].sum()) / total_vs * 100.0 == pytest.approx(70.0252, abs=0.01)
        assert float(top.iloc[:10].sum()) / total_vs * 100.0 == pytest.approx(82.0855, abs=0.01)

        # Exact parity across Wave, Country, and Feature
        w_flat = w17.reset_index().assign(u_norm=lambda d: d["u"].replace({"Kilogram": "Kg"}))
        c_flat = cp17.reset_index().assign(u_norm=lambda d: d["u"].astype(str))
        f_flat = fp17.reset_index().assign(u_norm=lambda d: d["u"].astype(str))
        key = ["i", "plot_id", "j", "u_norm", "season"]
        m_wc = w_flat.merge(c_flat, on=key, suffixes=("_w", "_c"), how="inner")
        m_cf = c_flat.merge(f_flat, on=key, suffixes=("_c", "_f"), how="inner")
        assert len(m_wc) == 6428 and len(m_cf) == 6428
        for col in ("Quantity", "Quantity_sold", "Value_sold"):
            assert (m_wc[f"{col}_w"].isna() == m_wc[f"{col}_c"].isna()).all()
            assert (m_cf[f"{col}_c"].isna() == m_cf[f"{col}_f"].isna()).all()
            assert float((m_wc[f"{col}_w"] - m_wc[f"{col}_c"]).abs().max()) == 0.0
            assert float((m_cf[f"{col}_c"] - m_cf[f"{col}_f"]).abs().max()) == 0.0

        # Exact source-precision replay of Section 4O's nine channels against served Wave
        chk = w_flat.merge(replayed, on=["i", "plot_id", "j"], how="left", suffixes=("_served", "_replay"))
        assert (chk["Value_sold_served"].isna() == chk["Value_sold_replay"].isna()).all()
        assert (chk["Quantity_sold_served"].isna() == chk["Quantity_sold_replay"].isna()).all()
        assert float((chk["Value_sold_served"] - chk["Value_sold_replay"]).abs().max()) == 0.0
        assert float((chk["Quantity_sold_served"] - chk["Quantity_sold_replay"]).abs().max()) == 0.0
        assert int(chk["Quantity_sold_served"].notna().sum()) == 3012

        # Site Q is silent on Quantity_sold and Sale_price (no Unit_sold column)
        assert "Unit_sold" not in cp17.columns
        assert quantity_audit.audit_quantities(cp17, column="Quantity_sold", country="GhanaSPS", table="crop_production") == []
        assert quantity_audit.audit_quantities(cp17, column="Sale_price", country="GhanaSPS", table="crop_production") == []

    def test_exact_channel_census_and_four_extreme_reports(self, held_artifacts):
        ext = held_artifacts["extracted"]
        scr_all = held_artifacts["screened_all"]
        scr_m = held_artifacts["screened_matched"]

        es = ext.attrs["summary"]
        assert es["source_rows"] == 10573
        assert es["channel_entries"] == 4992
        assert es["complete_positive_entries"] == 4915
        assert es["incomplete_pair_entries"] == 77
        assert es["pair_status_counts"] == {
            "complete_positive": 4915,
            "missing_quantity": 40,
            "unit_only": 25,
            "missing_price": 12,
        }
        assert es["records_with_quantity"] == 4738
        assert es["matched_records_with_quantity"] == 3501
        assert es["unlinked_records_with_quantity"] == 1237
        assert es["two_unit_records"] == 15
        assert es["two_unit_matched_records"] == 7
        assert es["missing_price_records"] == 12
        assert es["missing_price_matched_records"] == 11

        # Both all-04o and matched-only screening detect the exact same 4 extreme channel reports:
        # 3 quantity > 1,000x median (Cocoa / Maxi bag / orgs) + 1 unit price > 1,000x median (Yam / Tuber / traders)
        for scr in (scr_all, scr_m):
            s = scr.attrs["summary"]
            assert s["extreme_channel_qty_1000x_count"] == 3
            assert s["extreme_channel_price_1000x_count"] == 1
            assert s["extreme_channel_total"] == 4

            extremes = scr.loc[scr["has_extreme_channel_alert"]].sort_values(
                "channel_value_source_prec", ascending=False
            )
            assert len(extremes) == 4
            assert extremes["matched_delivered_harvest"].all()
            assert extremes["sold_exceeds_harvest_same_unit"].all()
            assert (extremes["ch_ref_n"] >= 30).all()
            assert extremes["j"].tolist() == ["Cocoa", "Cocoa", "Cocoa", "Yam"]
            assert extremes["sale_unit"].tolist() == ["Maxi bag", "Maxi bag", "Maxi bag", "Tuber"]
            assert extremes["channel"].tolist() == ["orgs", "orgs", "orgs", "traders"]

            # Only 1 of the 4 carries the 10,000 float32 pattern
            has_10k = extremes["quantity_sold"].eq(10000.0) | extremes["unit_price"].eq(10000.0)
            assert int(has_10k.sum()) == 1

            # Combined value of the 4 extreme reports equals exact top-4 total (70.03%)
            assert float(extremes["channel_value_source_prec"].sum()) == pytest.approx(110_174_000.0)

        # Thin-reference and uncomparable-unit alerts are emitted loudly (not silent)
        sa = scr_all.attrs["summary"]
        assert sa["no_comparable_unit_rows"] == 102
        assert sa["thin_channel_ref_rows"] == 1576
        assert sa["thin_pooled_ref_rows"] == 872
        assert sa["pooled_extreme_qty_1000x_count"] == 5
        assert sa["pooled_extreme_price_1000x_count"] == 1

        # Ranks #6 (4M Palm Nuts / Single / other) and #7 (2.45M Plantain / Maxi bag / traders)
        # sit in thin reference cells and are surfaced via explicit thin-reference alerts
        thin_top = scr_m.loc[scr_m["alert_thin_channel_ref"] & scr_m["channel_value_source_prec"].ge(2_000_000.0)]
        assert len(thin_top) == 2
        assert set(zip(thin_top["j"], thin_top["sale_unit"], thin_top["channel"])) == {
            ("Palm Nuts", "Single", "other"),
            ("Plantain", "Maxi bag", "traders"),
        }

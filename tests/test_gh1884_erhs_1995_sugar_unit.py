"""EthiopiaRHS 1995 g-coded Sugar purchase audit (GH #1884).

Offline tests exercise synthetic raw q36 and served food_acquired frames
without touching S3 or real household identifiers.  ``TestHeldData`` verifies
the actual ``EthiopiaRHS/{1994a,1995,1997}`` L1 sources, served tables, Site Q
warnings, and zero cache-hash movement.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _erhs_1995_sugar_unit_audit as audit
from lsms_library import local_tools, quantity_audit as qa, transformations as T
from lsms_library.paths import countries_root


def _synthetic_raw_food() -> pd.DataFrame:
    """Genuinely synthetic q36-shaped food frame (no real household IDs)."""
    rows = [
        # Synthetic kg-coded Sugar peers (item 75, unit 1) at 6.00 ETB/kg
        {"q1c": 701, "q36_1b": 75, "q36_2a": 0.25, "q36_2b": 1, "q36_2c": 1.50,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        {"q1c": 701, "q36_1b": 75, "q36_2a": 0.50, "q36_2b": 1, "q36_2c": 3.00,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        {"q1c": 702, "q36_1b": 75, "q36_2a": 1.00, "q36_2b": 1, "q36_2c": 6.00,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        {"q1c": 702, "q36_1b": 75, "q36_2a": 0.25, "q36_2b": 1, "q36_2c": 1.50,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        # Synthetic g-coded Sugar purchase (unit 92): 0.25 @ 1.50 -> 6.0/unit = 6000/kg
        {"q1c": 701, "q36_1b": 75, "q36_2a": 0.25, "q36_2b": 92, "q36_2c": 1.50,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        # Synthetic genuine gram-coded Spice purchase (item 83, unit 92): 250g @ 2.50 -> 10/kg
        {"q1c": 702, "q36_1b": 83, "q36_2a": 1.00, "q36_2b": 1, "q36_2c": 10.00,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        {"q1c": 702, "q36_1b": 83, "q36_2a": 250.0, "q36_2b": 92, "q36_2c": 2.50,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": np.nan, "q36_4b": np.nan},
        # Own-produced row with unit 92 (no bill) and a missing-unit purchased row
        {"q1c": 703, "q36_1b": 75, "q36_2a": np.nan, "q36_2b": np.nan, "q36_2c": np.nan,
         "q36_3a": 100.0, "q36_3b": 92, "q36_4a": np.nan, "q36_4b": np.nan},
        {"q1c": 703, "q36_1b": 1, "q36_2a": 2.0, "q36_2b": np.nan, "q36_2c": 4.0,
         "q36_3a": np.nan, "q36_3b": np.nan, "q36_4a": 1.0, "q36_4b": 1},
    ]
    return pd.DataFrame(rows)


def _synthetic_served_food_acquired() -> pd.DataFrame:
    """Synthetic canonical food_acquired frame reproducing the 6,000 ETB/kg outlier."""
    records = []
    # 35 ordinary kg Sugar purchases at 5..7 ETB/kg so (t, u, j) clears min_cell=30
    for k in range(35):
        qty = 0.25 if k % 3 == 0 else (0.5 if k % 3 == 1 else 1.0)
        price = 5.0 + (k % 3)  # 5, 6, 7 ETB/kg
        records.append(("1995", f"syn_{k}", "Sugar", "Kg", "purchased", qty, qty * price))
    # Single g-coded Sugar purchase: 0.25 g for 1.50 ETB -> 6,000 ETB/kg, 0.00025 kg
    records.append(("1995", "syn_999", "Sugar", "g", "purchased", 0.25, 1.50))
    df = pd.DataFrame(
        records,
        columns=["t", "i", "j", "u", "s", "Quantity", "Expenditure"],
    ).set_index(["t", "i", "j", "u", "s"])
    df.attrs["country"] = "EthiopiaRHS"
    return df


def test_harmonize_unit_maps_code_92_to_g():
    umap = audit.load_harmonize_unit_map()
    assert umap[1] == "kg"
    assert umap[2] == "100 kg"
    assert umap[19] == "litre"
    assert umap[30] == "Value"
    assert umap[92] == "g"


def test_summarize_unit_codes_synthetic_and_non_mutating():
    raw = _synthetic_raw_food()
    before = raw.copy(deep=True)
    dist = audit.summarize_unit_codes(
        raw,
        source_labels={1: "Kilogrammes"},
        harmonized_labels={1: "kg", 92: "g"},
    )
    pd.testing.assert_frame_equal(raw, before)

    by_code = dist.set_index("unit_code")
    assert by_code.loc[1, "n_total"] == 6
    assert by_code.loc[1, "n_purchased"] == 5
    assert by_code.loc[1, "n_inkind"] == 1
    assert by_code.loc[1, "source_label"] == "Kilogrammes"
    assert by_code.loc[1, "harmonized_label"] == "kg"

    assert by_code.loc[92, "n_total"] == 3
    assert by_code.loc[92, "n_purchased"] == 2
    assert by_code.loc[92, "n_produced"] == 1
    assert by_code.loc[92, "source_label"] == ""
    assert by_code.loc[92, "harmonized_label"] == "g"

    na_rows = dist[dist["unit_code"].isna()]
    assert len(na_rows) == 1
    assert int(na_rows["n_purchased"].iloc[0]) == 1


def test_audit_gram_coded_purchases_separates_kg_slip_from_genuine_grams():
    raw = _synthetic_raw_food()
    before = raw.copy(deep=True)
    res = audit.audit_gram_coded_purchases(raw)
    pd.testing.assert_frame_equal(raw, before)

    assert len(res) == 3
    assert "q2" not in res.columns
    assert set(res["resolution"]) == {"retain_warning_unresolved"}

    sugar_purch = res[(res["item_code"] == 75) & (res["role"] == "purchased")].iloc[0]
    assert sugar_purch["price_per_unit"] == pytest.approx(6.0)
    assert sugar_purch["implied_price_per_kg_if_gram"] == pytest.approx(6000.0)
    assert sugar_purch["item_kg_purchase_count"] == 4
    assert sugar_purch["item_kg_median_price"] == pytest.approx(6.0)
    assert sugar_purch["exact_qty_exp_kg_matches"] == 2
    assert sugar_purch["ratio_unit_price_to_kg_median"] == pytest.approx(1.0)
    assert sugar_purch["ratio_gram_price_to_kg_median"] == pytest.approx(1000.0)
    assert bool(sugar_purch["plausible_kg_in_gram_code"]) is True

    spice_purch = res[(res["item_code"] == 83) & (res["role"] == "purchased")].iloc[0]
    assert spice_purch["implied_price_per_kg_if_gram"] == pytest.approx(10.0)
    assert spice_purch["ratio_gram_price_to_kg_median"] == pytest.approx(1.0)
    assert bool(spice_purch["plausible_kg_in_gram_code"]) is False

    sugar_prod = res[(res["item_code"] == 75) & (res["role"] == "produced")].iloc[0]
    assert pd.isna(sugar_prod["price_per_unit"])
    assert bool(sugar_prod["plausible_kg_in_gram_code"]) is False


def test_audit_gram_coded_purchases_validation_errors():
    raw = _synthetic_raw_food()
    with pytest.raises(ValueError, match="missing required columns"):
        audit.audit_gram_coded_purchases(raw.drop(columns=["q36_2b"]))
    with pytest.raises(ValueError, match="kg_ratio_band"):
        audit.audit_gram_coded_purchases(raw, kg_ratio_band=(2.0, 1.0))
    with pytest.raises(ValueError, match="extreme_price_ratio"):
        audit.audit_gram_coded_purchases(raw, extreme_price_ratio=0.0)


def test_audit_served_gram_price_outliers_retains_values_and_site_q_warnings():
    fa = _synthetic_served_food_acquired()
    before = fa.copy(deep=True)
    summary = audit.audit_served_gram_price_outliers(fa, wave="1995")
    pd.testing.assert_frame_equal(fa, before)

    assert summary["gram_rows_in_food_acquired"] == 1
    assert summary["gram_kg_factor_sources"] == ["metric"]
    assert summary["gram_kg_per_unit_values"] == [pytest.approx(0.001)]
    assert summary["gram_max_price_per_kg"] == pytest.approx(6000.0)
    assert summary["gram_unit_prices"] == [pytest.approx(6.0)]
    assert summary["sugar_min_quantity_kg"] == pytest.approx(0.00025)
    assert summary["site_q_price_high_count"] == 1
    assert summary["site_q_price_high_offenders"][0]["j"] == "Sugar"
    assert summary["site_q_price_high_offenders"][0]["u"] == "g"
    assert summary["site_q_price_high_offenders"][0]["value"] == pytest.approx(6000.0)
    assert "i" not in summary["site_q_price_high_offenders"][0]
    assert summary["site_q_quantity_low_count"] == 1
    assert summary["site_q_quantity_low_offenders"][0]["value"] == pytest.approx(0.00025)
    assert isinstance(summary["stated_vs_inferred_warning_fired"], bool)


def test_wave_1995_food_acquired_hook_preserves_code_92_as_g(monkeypatch):
    """Exercise 1995's actual data_info.yml + mapping.py + ethiopiarhs.py on synthetic rows."""
    erhs = ll.Country("EthiopiaRHS", preload_panel_ids=False)
    wave = erhs["1995"]
    source = wave.file_path / "Data" / "food3.dta"

    # Include the five GH #1883 RENUMBERED households with their exact reviewed items
    # (so 1995/_/mapping.py's integrity guard passes) plus one synthetic village-701 Sugar row.
    import importlib.util

    spec = importlib.util.spec_from_file_location("m95_gh1884", wave.file_path / "_" / "mapping.py")
    m95 = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m95)

    recs = []
    for old_key, (new_key, old_items, new_items) in m95.RENUMBERED.items():
        q1c_old, q2_old = (int(x) for x in old_key.split("_"))
        for code in old_items:
            recs.append((q1c_old, q2_old, code, 1.0, 1.0, 2.0, np.nan, np.nan, np.nan, np.nan))
        q1c_new, q2_new = (int(x) for x in new_key.split("_"))
        for code in new_items:
            recs.append((q1c_new, q2_new, code, 1.0, 1.0, 2.0, np.nan, np.nan, np.nan, np.nan))
    # Synthetic non-renumbered household with unit code 92 on Sugar (75)
    recs.append((701, 900, 75, 0.25, 92.0, 1.50, np.nan, np.nan, np.nan, np.nan))

    raw = pd.DataFrame(
        recs,
        columns=[
            "q1c", "q2", "q36_1b", "q36_2a", "q36_2b", "q36_2c",
            "q36_3a", "q36_3b", "q36_4a", "q36_4b",
        ],
    )

    def fake_read(path, *, convert_categoricals, **kwargs):
        assert str(path).endswith("EthiopiaRHS/1995/Data/food3.dta")
        assert not convert_categoricals
        return raw.copy()

    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    monkeypatch.setattr(local_tools, "get_dataframe", fake_read)
    out = wave.grab_data("food_acquired")
    syn = out.xs("701_900", level="i")
    assert len(syn) == 1
    row = syn.reset_index().iloc[0]
    assert row["j"] == "Sugar"
    assert row["u"] == "g"
    assert row["s"] == "purchased"
    assert row["Quantity"] == pytest.approx(0.25)
    assert row["Expenditure"] == pytest.approx(1.50)


@pytest.mark.requires_s3
class TestHeldData:
    def test_food3_source_has_single_unlabelled_code_92_sugar_purchase(self):
        res = audit.audit_1995_food3_from_source()
        assert res["raw_rows"] == 11811
        assert res["source_labelled_unit_codes_max"] == 31
        assert res["code_92_labelled_in_food3"] is False
        assert res["harmonize_unit_code_92"] == "g"

        gram = res["gram_rows"]
        assert len(gram) == 1
        row = gram.iloc[0]
        assert row["role"] == "purchased"
        assert int(row["village"]) == 19
        assert int(row["item_code"]) == 75
        assert int(row["unit_code"]) == 92
        assert row["quantity"] == pytest.approx(0.25)
        assert row["expenditure"] == pytest.approx(1.50)
        assert row["price_per_unit"] == pytest.approx(6.0)
        assert row["implied_price_per_kg_if_gram"] == pytest.approx(6000.0)
        assert int(row["item_kg_purchase_count"]) == 195
        assert row["item_kg_median_price"] == pytest.approx(6.0)
        assert row["item_kg_p90_price"] == pytest.approx(8.0)
        assert int(row["exact_qty_exp_kg_matches"]) == 17
        assert bool(row["plausible_kg_in_gram_code"]) is True
        assert row["resolution"] == "retain_warning_unresolved"

    def test_food1_and_food4_have_zero_code_92_rows(self):
        erhs_root = countries_root() / "EthiopiaRHS"
        for wave, fn in (("1994a", "food1.dta"), ("1997", "food4.dta")):
            df = local_tools.get_dataframe(
                str(erhs_root / wave / "Data" / fn), convert_categoricals=False
            )
            has_92 = (df["q36_2b"] == 92) | (df["q36_3b"] == 92) | (df["q36_4b"] == 92)
            assert int(has_92.sum()) == 0, f"unexpected code 92 rows in {wave}/{fn}"

    def test_served_1995_food_prices_retains_6000_etb_kg_and_site_q_warning(self):
        erhs = ll.Country("EthiopiaRHS", preload_panel_ids=False)
        fa95 = erhs._apply_categorical_mappings(erhs["1995"].grab_data("food_acquired"))
        summary = audit.audit_served_gram_price_outliers(fa95, wave="1995")

        assert summary["gram_rows_in_food_acquired"] == 1
        assert summary["gram_kg_factor_sources"] == ["metric"]
        assert summary["gram_kg_per_unit_values"] == [pytest.approx(0.001)]
        assert summary["gram_max_price_per_kg"] == pytest.approx(6000.0)
        assert summary["gram_unit_prices"] == [pytest.approx(6.0)]
        assert summary["sugar_kgvalue_count"] == 256
        assert summary["sugar_kgvalue_median"] == pytest.approx(6.0)
        assert summary["sugar_kgvalue_max"] == pytest.approx(6000.0)
        assert summary["sugar_min_quantity_kg"] == pytest.approx(0.00025)
        assert summary["site_q_price_high_count"] == 1
        assert summary["site_q_price_high_offenders"][0]["j"] == "Sugar"
        assert summary["site_q_price_high_offenders"][0]["u"] == "g"
        assert summary["site_q_price_high_offenders"][0]["value"] == pytest.approx(6000.0)
        assert summary["site_q_price_high_offenders"][0]["ratio"] == pytest.approx(250.0)
        assert summary["site_q_quantity_low_count"] == 1
        assert summary["site_q_quantity_low_offenders"][0]["value"] == pytest.approx(0.00025)
        assert summary["stated_vs_inferred_warning_fired"] is True

        # Confirm Site Q's runtime QuantityImplausibleWarning still fires on food_prices.
        fa95.attrs["country"] = "EthiopiaRHS"
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fp95 = T.food_prices_from_acquired(fa95, units="kgvalue")
        with pytest.warns(qa.QuantityImplausibleWarning, match="EthiopiaRHS/food_prices 1995"):
            qa.check_quantities(fp95, country="EthiopiaRHS", table="food_prices")

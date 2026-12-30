"""GH #2118 tests: Tanzania 2014-15 Refresh (WB 2862) Section 3B chemical
label/season conflicts and Sections 4A/4B seed quantity-unit pairs & price
eligibility.

Offline tests verify pure-DataFrame audit logic, zero build-closure coupling
(0 Tanzania cache-hash movement), and ``tanzania_nps_inputs`` separation of 3B
herbicide/pesticide and 4A/4B seed purchase units.

Held-data tests (``@pytest.mark.requires_s3``) pin the exact WB 2862 Refresh
and WB 3455 Extended counts and verify served ``Tanzania`` ``2014-15``
``plot_inputs`` behavior.
"""
from __future__ import annotations

import pandas as pd
import pytest

from lsms_library._build_registry import _closure_parts, framework_imports_fingerprint
from lsms_library._tanzania_refresh_inputs_audit import (
    audit_refresh_3b_chemicals,
    audit_refresh_4ab_seed_units,
    audit_tanzania_refresh_inputs_held,
    verify_served_2014_15_plot_inputs,
)
from lsms_library.countries.Tanzania._ import tanzania_nps_crops as crops
from lsms_library.countries.Tanzania._ import tanzania_nps_inputs as inputs
from lsms_library.countries.Tanzania._ import tanzania_nps_plots as plots
from lsms_library.paths import countries_root


# ---------------------------------------------------------------------------
# Offline synthetic tests (-m "not requires_s3")
# ---------------------------------------------------------------------------


def _make_synthetic_3b() -> pd.DataFrame:
    """Synthetic Section 3B frame mirroring the 14-plot overlap & blank Q61."""
    rows = []
    # 14 plots answering YES to both herbicide (Q60) and pesticide (Q65a)
    for k in range(1, 15):
        rows.append({
            "y4_hhid": f"H{k:03d}",
            "plotnum": 1,
            "ag3b_60": 1,
            "ag3b_61": float("nan"),  # 100% blank in WB 2862 & WB 3455
            "ag3b_62_1": 2.0,
            "ag3b_62_2": 2 if k <= 9 else 3,  # 9 litre, 5 millilitre
            "ag3b_63": 20_000.0,
            "ag3b_65a": 1,
            "ag3b_65b_1": 500.0,
            "ag3b_65b_2": 3 if k <= 9 else 2,  # 9 millilitre, 5 litre
            "ag3b_65c": 25_000.0,
        })
    # 2 herbicide-only plots
    for k in range(15, 17):
        rows.append({
            "y4_hhid": f"H{k:03d}",
            "plotnum": 1,
            "ag3b_60": 1,
            "ag3b_61": float("nan"),
            "ag3b_62_1": 1.0,
            "ag3b_62_2": 1,  # kg
            "ag3b_63": 15_000.0,
            "ag3b_65a": 2,
            "ag3b_65b_1": float("nan"),
            "ag3b_65b_2": float("nan"),
            "ag3b_65c": float("nan"),
        })
    # 2 pesticide-only plots (one with reported zero payment, one OTHER unit)
    rows.append({
        "y4_hhid": "H017",
        "plotnum": 1,
        "ag3b_60": 2,
        "ag3b_61": float("nan"),
        "ag3b_62_1": float("nan"),
        "ag3b_62_2": float("nan"),
        "ag3b_63": float("nan"),
        "ag3b_65a": 1,
        "ag3b_65b_1": 1.0,
        "ag3b_65b_2": 4,  # OTHER (SPECIFY) -> Unknown
        "ag3b_65c": 0.0,  # reported zero, distinct from unasked NA
    })
    rows.append({
        "y4_hhid": "H018",
        "plotnum": 1,
        "ag3b_60": 2,
        "ag3b_61": float("nan"),
        "ag3b_62_1": float("nan"),
        "ag3b_62_2": float("nan"),
        "ag3b_63": float("nan"),
        "ag3b_65a": 1,
        "ag3b_65b_1": 3.0,
        "ag3b_65b_2": 2,
        "ag3b_65c": 18_000.0,
    })
    # 1 neither (both No) and 1 unasked (both NA)
    rows.append({
        "y4_hhid": "H019",
        "plotnum": 1,
        "ag3b_60": 2,
        "ag3b_61": float("nan"),
        "ag3b_62_1": float("nan"),
        "ag3b_62_2": float("nan"),
        "ag3b_63": float("nan"),
        "ag3b_65a": 2,
        "ag3b_65b_1": float("nan"),
        "ag3b_65b_2": float("nan"),
        "ag3b_65c": float("nan"),
    })
    rows.append({
        "y4_hhid": "H020",
        "plotnum": 1,
        "ag3b_60": float("nan"),
        "ag3b_61": float("nan"),
        "ag3b_62_1": float("nan"),
        "ag3b_62_2": float("nan"),
        "ag3b_63": float("nan"),
        "ag3b_65a": float("nan"),
        "ag3b_65b_1": float("nan"),
        "ag3b_65b_2": float("nan"),
        "ag3b_65c": float("nan"),
    })
    return pd.DataFrame(rows)


def test_3b_overlap_14_plots_and_blank_q61_preserved_distinct():
    raw = _make_synthetic_3b()
    snapshot = raw.copy(deep=True)
    res = audit_refresh_3b_chemicals(raw)
    pd.testing.assert_frame_equal(raw, snapshot)  # never mutates caller input

    s = res["summary"]
    assert s["season"] == "short rains"
    assert s["q61_present"] is True
    assert s["q61_nonnull"] == 0
    assert s["herbicide_yes"] == 16
    assert s["pesticide_yes"] == 16
    assert s["both_yes"] == 14
    assert s["herbicide_only"] == 2
    assert s["pesticide_only"] == 2
    assert s["neither_yes"] == 1
    assert s["unasked_both"] == 1
    assert s["herbicide_off_gate"] == 0
    assert s["pesticide_off_gate"] == 0
    assert s["both_herbicide_value_sum"] == 14 * 20_000.0
    assert s["both_pesticide_value_sum"] == 14 * 25_000.0
    # Reported zero payment stays distinct from missing/unasked payment
    assert s["pesticide_value_zero"] == 1
    assert s["pesticide_value_positive"] == 15
    assert s["pesticide_value_missing"] == 0
    assert s["pesticide_unit_counts"]["Unknown"] == 1
    assert res["rows"]["season"].eq("short rains").all()


def test_3b_works_when_q61_absent_and_flags_off_gate_answers():
    raw = pd.DataFrame([
        {
            "y4_hhid": "H1", "plotnum": 1,
            "ag3a_60": 2, "ag3a_62_1": 5.0, "ag3a_62_2": 2, "ag3a_63": 1000.0,
            "ag3a_65a": 1, "ag3a_65b_1": 1.0, "ag3a_65b_2": 3, "ag3a_65c": 5000.0,
        },
    ])
    res = audit_refresh_3b_chemicals(raw, prefix="ag3a_", season="long rains")
    s = res["summary"]
    assert s["q61_present"] is False
    assert s["q61_nonnull"] == 0
    assert s["herbicide_off_gate"] == 1
    assert s["pesticide_off_gate"] == 0
    assert bool(res["rows"]["herbicide_off_gate"].iloc[0]) is True


def test_4ab_seed_three_pairs_unit_disagreement_missing_unit_and_price_eligibility():
    raw = pd.DataFrame([
        # 0: Purchase unit differs from total unit (20l bucket vs kg) — eligible in Kg!
        {
            "y4_hhid": "H1", "plotnum": 1, "zaocode": 11,
            "ag4a_10_1": 1.0, "ag4a_10_2": 2,   # total: 1 20l Bucket
            "ag4a_10a_1": 2.0, "ag4a_10a_2": 3, # saved: 2 Small Cups (also differs from total!)
            "ag4a_10c_1": 5.0, "ag4a_10c_2": 1, # purchased: 5 Kg
            "ag4a_12": 10_000.0,
        },
        # 1: Missing purchase unit WITH positive purchase qty AND positive payment -> INELIGIBLE
        {
            "y4_hhid": "H2", "plotnum": 1, "zaocode": 11,
            "ag4a_10_1": 4.0, "ag4a_10_2": 1,   # total: 4 Kg (MUST NOT be borrowed!)
            "ag4a_10a_1": 0.0, "ag4a_10a_2": float("nan"),
            "ag4a_10c_1": 4.0, "ag4a_10c_2": float("nan"),
            "ag4a_12": 8_000.0,
        },
        # 2: Missing purchase unit WITH positive purchase qty and NA payment (WB 2862 pattern)
        {
            "y4_hhid": "H3", "plotnum": 1, "zaocode": 11,
            "ag4a_10_1": 4.0, "ag4a_10_2": 1,
            "ag4a_10a_1": 0.0, "ag4a_10a_2": 4,
            "ag4a_10c_1": 18_000.0, "ag4a_10c_2": float("nan"),
            "ag4a_12": float("nan"),
        },
        # 3: OTHER (SPECIFY) purchase unit (code 5 -> Unknown) with positive payment -> INELIGIBLE
        {
            "y4_hhid": "H4", "plotnum": 1, "zaocode": 31,
            "ag4a_10_1": 2.0, "ag4a_10_2": 3,
            "ag4a_10a_1": 0.0, "ag4a_10a_2": float("nan"),
            "ag4a_10c_1": 2.0, "ag4a_10c_2": 5, # OTHER -> Unknown (differs from Small Cup AND unidentifiable)
            "ag4a_12": 6_000.0,
        },
        # 4: Reported zero purchase with positive payment (WB 2862 tobacco pattern) -> INELIGIBLE
        {
            "y4_hhid": "H5", "plotnum": 1, "zaocode": 53,
            "ag4a_10_1": 5.0, "ag4a_10_2": 5,
            "ag4a_10a_1": 0.0, "ag4a_10a_2": float("nan"),
            "ag4a_10c_1": 0.0, "ag4a_10c_2": float("nan"),
            "ag4a_12": 14_000.0,
        },
        # 5: Positive purchase with reported zero payment (free seed) -> INELIGIBLE for positive price
        {
            "y4_hhid": "H6", "plotnum": 1, "zaocode": 11,
            "ag4a_10_1": 3.0, "ag4a_10_2": 1,
            "ag4a_10a_1": 0.0, "ag4a_10a_2": float("nan"),
            "ag4a_10c_1": 3.0, "ag4a_10c_2": 1,
            "ag4a_12": 0.0,
        },
        # 6: Unasked purchase & saved fields (NA) distinct from reported zero
        {
            "y4_hhid": "H7", "plotnum": 1, "zaocode": 11,
            "ag4a_10_1": 2.0, "ag4a_10_2": 1,
            "ag4a_10a_1": float("nan"), "ag4a_10a_2": float("nan"),
            "ag4a_10c_1": float("nan"), "ag4a_10c_2": float("nan"),
            "ag4a_12": float("nan"),
        },
        # 7: Uncoded slot carrying a saved-seed answer
        {
            "y4_hhid": "H8", "plotnum": 1, "zaocode": float("nan"),
            "ag4a_10_1": float("nan"), "ag4a_10_2": float("nan"),
            "ag4a_10a_1": 1.0, "ag4a_10a_2": 5,
            "ag4a_10c_1": 0.0, "ag4a_10c_2": float("nan"),
            "ag4a_12": float("nan"),
        },
    ])
    snapshot = raw.copy(deep=True)
    res = audit_refresh_4ab_seed_units(raw)
    pd.testing.assert_frame_equal(raw, snapshot)

    rows = res["rows"]
    s = res["summary"]

    # All three quantity-unit pairs preserved verbatim
    assert rows["total_unit"].iloc[0] == "20l Bucket"
    assert rows["saved_unit"].iloc[0] == "Small Cup"
    assert rows["purchased_unit"].iloc[0] == "Kg"
    assert rows["purchase_unit_price"].iloc[0] == pytest.approx(2_000.0)
    assert rows["purchase_price_unit"].iloc[0] == "Kg"
    assert rows["price_ineligible_reason"].iloc[0] == "eligible"

    # Row 1: missing purchase unit with positive payment & qty -> flagged ineligible, NOT borrowing total_unit!
    assert bool(rows["purchase_unit_missing"].iloc[1]) is True
    assert bool(rows["purchase_unit_disagrees_total"].iloc[1]) is False
    assert bool(rows["price_eligible"].iloc[1]) is False
    assert bool(rows["price_attempt_lacks_purchase_unit"].iloc[1]) is True
    assert rows["price_ineligible_reason"].iloc[1] == "missing_purchase_unit"
    assert pd.isna(rows["purchase_unit_price"].iloc[1])
    assert pd.isna(rows["purchase_price_unit"].iloc[1])

    # Row 2: missing purchase unit + missing payment
    assert rows["price_ineligible_reason"].iloc[2] == "missing_purchase_unit_and_payment"
    assert bool(rows["price_attempt_lacks_purchase_unit"].iloc[2]) is True

    # Row 3: OTHER purchase unit (code 5) counted separately from missing unit and flagged ineligible
    assert bool(rows["purchase_unit_other"].iloc[3]) is True
    assert bool(rows["purchase_unit_missing"].iloc[3]) is False
    assert bool(rows["purchase_unit_disagrees_total"].iloc[3]) is True
    assert bool(rows["price_eligible"].iloc[3]) is False
    assert bool(rows["price_attempt_lacks_purchase_unit"].iloc[3]) is True
    assert rows["price_ineligible_reason"].iloc[3] == "other_unspecified_purchase_unit"

    # Row 4: payment > 0 with reported zero purchased qty
    assert rows["price_ineligible_reason"].iloc[4] == "missing_purchase_qty"
    assert bool(rows["purchased_zero"].iloc[4]) is True
    assert bool(rows["purchased_unasked"].iloc[4]) is False
    assert bool(rows["price_attempt_lacks_purchase_unit"].iloc[4]) is True

    # Row 5: free purchase (payment == 0)
    assert rows["price_ineligible_reason"].iloc[5] == "zero_payment"
    assert bool(rows["price_eligible"].iloc[5]) is False

    # Row 6: unasked purchase vs reported zero
    assert bool(rows["purchased_unasked"].iloc[6]) is True
    assert bool(rows["purchased_zero"].iloc[6]) is False
    assert rows["price_ineligible_reason"].iloc[6] == "no_purchase"

    # Summary counts keep missing units, OTHER units, disagreements, zeros, and unasked separate
    assert s["coded_crop_rows"] == 7
    assert s["uncoded_rows"] == 1
    assert s["uncoded_rows_with_seed_answer"] == 1
    assert s["purchased_qty_positive"] == 5
    assert s["purchased_qty_zero"] == 2
    assert s["purchased_qty_zero_coded"] == 1
    assert s["purchased_qty_unasked_coded"] == 1
    assert s["purchase_unit_disagrees_total"] == 2  # rows 0 and 3
    assert s["purchase_unit_missing_on_positive"] == 2  # rows 1 and 2
    assert s["purchase_unit_other_on_positive"] == 1  # row 3
    assert s["saved_unit_disagrees_total"] == 1  # row 0
    assert s["payment_positive_without_positive_purchase"] == 1  # row 4
    assert s["price_eligible"] == 1
    assert s["price_attempt_lacks_purchase_unit"] == 4  # rows 1, 2, 3, 4


def test_tanzania_nps_inputs_keeps_r4_3b_chemicals_and_seed_purchase_units_distinct(monkeypatch):
    """Verify the production R4 builder keeps 3B herbicide/pesticide & 4A seed units separate."""
    r4 = plots.SOURCES[3]
    monkeypatch.setattr(inputs, "REVIEWED", {})

    # 3B: plot answers YES to both Q60 (herbicide) and Q65a (pesticide) with Q61 blank
    raw_3b = pd.DataFrame([
        {
            "y4_hhid": "HH1", "plotnum": 1,
            "ag3b_41": 2, "ag3b_42": float("nan"), "ag3b_43": float("nan"),
            "ag3b_44": float("nan"), "ag3b_45": float("nan"),
            "ag3b_47": 2, "ag3b_48": float("nan"), "ag3b_49": float("nan"),
            "ag3b_50": float("nan"), "ag3b_51": float("nan"),
            "ag3b_54": 2, "ag3b_55": float("nan"), "ag3b_56": float("nan"),
            "ag3b_57": float("nan"), "ag3b_58": float("nan"),
            "ag3b_60": 1, "ag3b_61": float("nan"), "ag3b_62_1": 2.0, "ag3b_62_2": 2, "ag3b_63": 20_000.0,
            "ag3b_65a": 1, "ag3b_65b_1": 500.0, "ag3b_65b_2": 3, "ag3b_65c": 35_000.0,
        },
    ])
    frame_3b, _, _ = inputs._section(
        r4, "3B", r4.sec3b, raw_3b, {"HH1"}, set(),
        {1: "DAP"}, {11: "Maize (grain)"}, {"kg": "Kg", "litre": "Litre", "millilitre": "Millilitre"},
    )
    assert frame_3b["input"].tolist() == ["Herbicide", "Pesticide"]
    assert frame_3b["season"].eq("short rains").all()
    assert frame_3b["u"].tolist() == ["litre", "millilitre"]
    assert frame_3b["Value_purchased"].tolist() == [20_000.0, 35_000.0]

    # 4A: unit disagreement + missing purchase unit stay separate and never borrow u
    raw_4a = pd.DataFrame([
        {
            "y4_hhid": "HH1", "plotnum": 1, "zaocode": 11,
            "ag4a_08": 1, "ag4a_10_1": 1.0, "ag4a_10_2": 2,
            "ag4a_10c_1": 5.0, "ag4a_10c_2": 1, "ag4a_12": 10_000.0, "ag4a_13a": 2,
        },
        {
            "y4_hhid": "HH1", "plotnum": 2, "zaocode": 11,
            "ag4a_08": 2, "ag4a_10_1": 4.0, "ag4a_10_2": 1,
            "ag4a_10c_1": 18_000.0, "ag4a_10c_2": float("nan"), "ag4a_12": float("nan"), "ag4a_13a": 2,
        },
    ])
    frame_4a, _, _ = inputs._section(
        r4, "4A", crops.members(r4)["4A"], raw_4a, {"HH1"}, set(),
        {1: "DAP"}, {11: "Maize (grain)"}, {"kg": "Kg", "20 liter bucket": "20l Bucket"},
    )
    assert frame_4a["u"].tolist() == ["20 liter bucket", "kg"]
    assert frame_4a["Unit_purchased"].iloc[0] == "Kg"
    assert pd.isna(frame_4a["Unit_purchased"].iloc[1])
    assert frame_4a["Quantity_purchased"].tolist() == [5.0, 18_000.0]

    # Also verify verify_served_2014_15_plot_inputs works on synthetic served frame
    served_syn = pd.concat([frame_3b, frame_4a], ignore_index=True)
    checked = verify_served_2014_15_plot_inputs(served_syn)
    assert checked["chemicals_3b"]["refresh"]["both_overlap_plots"] == 1
    assert checked["seed_4ab"]["refresh_4a_long"]["unit_disagrees_u"] == 1
    assert checked["seed_4ab"]["refresh_4a_long"]["unit_purchased_missing_on_positive"] == 1


def test_zero_build_closure_coupling_for_tanzania_plot_inputs():
    """Top-level audit module must not enter Tanzania plot_inputs build closures."""
    wave_script = str(countries_root() / "Tanzania/2008-15/_/plot_inputs.py")
    country_script = str(countries_root() / "Tanzania/_/plot_inputs.py")

    fp_wave = framework_imports_fingerprint((wave_script,))
    fp_country = framework_imports_fingerprint((country_script,))
    assert fp_wave and fp_country

    parts = _closure_parts(inputs.build_round_plot_inputs, set())
    assert parts
    assert all("_tanzania_refresh_inputs_audit" not in part for part in parts)


# ---------------------------------------------------------------------------
# Held-data tests (@pytest.mark.requires_s3)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def held_audit():
    return audit_tanzania_refresh_inputs_held(include_extended=True, include_served=True)


@pytest.mark.requires_s3
class TestGH2118HeldData:
    def test_refresh_3b_chemical_counts_and_overlap(self, held_audit):
        s3b = held_audit["raw"]["refresh_3b"]["summary"]
        assert s3b["season"] == "short rains"
        assert s3b["total_rows"] == 5_551
        assert s3b["q61_present"] is True
        assert s3b["q61_nonnull"] == 0
        assert s3b["herbicide_answered"] == 1_608
        assert s3b["herbicide_yes"] == 20
        assert s3b["pesticide_answered"] == 1_608
        assert s3b["pesticide_yes"] == 92
        assert s3b["both_yes"] == 14
        assert s3b["herbicide_only"] == 6
        assert s3b["pesticide_only"] == 78
        assert s3b["herbicide_off_gate"] == 0
        assert s3b["pesticide_off_gate"] == 0
        assert s3b["herbicide_value_sum"] == 472_000.0
        assert s3b["pesticide_value_sum"] == 1_922_299.0
        assert s3b["both_herbicide_value_sum"] == 293_000.0
        assert s3b["both_pesticide_value_sum"] == 372_000.0

        # Extended 3B companion has the same blank Q61 and 0 herbicide / 19 pesticide
        e3b = held_audit["raw"]["extended_3b"]["summary"]
        assert e3b["q61_present"] is True
        assert e3b["q61_nonnull"] == 0
        assert e3b["herbicide_yes"] == 0
        assert e3b["pesticide_yes"] == 19
        assert e3b["both_yes"] == 0
        assert e3b["pesticide_value_sum"] == 915_500.0

    def test_refresh_4ab_seed_unit_disagreements_missing_unit_and_price_eligibility(self, held_audit):
        s4a = held_audit["raw"]["refresh_4a"]["summary"]
        assert s4a["total_rows"] == 7_126
        assert s4a["coded_crop_rows"] == 5_585
        assert s4a["uncoded_rows_with_seed_answer"] == 1
        assert s4a["purchased_qty_positive"] == 1_905
        assert s4a["purchase_unit_disagrees_total"] == 20
        assert s4a["purchase_unit_missing_on_positive"] == 1
        assert s4a["purchase_unit_other_on_positive"] == 123
        assert s4a["purchase_unit_identifiable_on_positive"] == 1_781
        assert s4a["saved_unit_disagrees_total"] == 16
        assert s4a["payment_positive_without_positive_purchase"] == 1
        assert s4a["price_eligible"] == 1_726
        assert s4a["price_attempt_lacks_purchase_unit"] == 125  # 123 OTHER + 1 missing unit + 1 pay>0 w/ qty==0

        s4b = held_audit["raw"]["refresh_4b"]["summary"]
        assert s4b["total_rows"] == 4_135
        assert s4b["coded_crop_rows"] == 1_287
        assert s4b["uncoded_rows_with_seed_answer"] == 0
        assert s4b["purchased_qty_positive"] == 479
        assert s4b["purchase_unit_disagrees_total"] == 5
        assert s4b["purchase_unit_missing_on_positive"] == 0
        assert s4b["purchase_unit_other_on_positive"] == 32
        assert s4b["saved_unit_disagrees_total"] == 5
        assert s4b["payment_positive_without_positive_purchase"] == 0
        assert s4b["price_eligible"] == 444
        assert s4b["price_attempt_lacks_purchase_unit"] == 32

        # Extended 4A/4B companion counts
        e4a = held_audit["raw"]["extended_4a"]["summary"]
        assert e4a["coded_crop_rows"] == 1_562
        assert e4a["purchased_qty_positive"] == 479
        assert e4a["purchase_unit_disagrees_total"] == 3
        assert e4a["purchase_unit_missing_on_positive"] == 0
        assert e4a["saved_unit_disagrees_total"] == 11
        assert e4a["price_eligible"] == 453

        e4b = held_audit["raw"]["extended_4b"]["summary"]
        assert e4b["coded_crop_rows"] == 326
        assert e4b["purchased_qty_positive"] == 126
        assert e4b["purchase_unit_disagrees_total"] == 0
        assert e4b["purchase_unit_missing_on_positive"] == 0
        assert e4b["saved_unit_disagrees_total"] == 2
        assert e4b["price_eligible"] == 119

    def test_served_2014_15_plot_inputs_reconciles_with_raw_audit(self, held_audit):
        served = held_audit["served"]

        # Part 1: served Refresh 3B keeps Herbicide and Pesticide separate under short rains
        r4_3b = served["chemicals_3b"]["refresh"]
        assert r4_3b["herbicide_rows"] == 20
        assert r4_3b["herbicide_value_sum"] == 472_000.0
        assert r4_3b["pesticide_rows"] == 92
        assert r4_3b["pesticide_value_sum"] == 1_922_299.0
        assert r4_3b["both_overlap_plots"] == 14
        assert r4_3b["both_herbicide_value_sum"] == 293_000.0
        assert r4_3b["both_pesticide_value_sum"] == 372_000.0

        # Part 2: served Refresh & Extended 4A/4B preserve Unit_purchased separately from u
        r4_4a = served["seed_4ab"]["refresh_4a_long"]
        assert r4_4a["seed_rows"] == 5_585
        assert r4_4a["purchased_qty_positive"] == 1_905
        assert r4_4a["unit_disagrees_u"] == 20
        assert r4_4a["unit_purchased_missing_on_positive"] == 1
        assert r4_4a["unit_purchased_unknown_on_positive"] == 123
        assert r4_4a["payment_positive_without_positive_purchase"] == 1
        assert r4_4a["price_eligible"] == 1_726

        r4_4b = served["seed_4ab"]["refresh_4b_short"]
        assert r4_4b["seed_rows"] == 1_287
        assert r4_4b["purchased_qty_positive"] == 479
        assert r4_4b["unit_disagrees_u"] == 5
        assert r4_4b["unit_purchased_missing_on_positive"] == 0
        assert r4_4b["unit_purchased_unknown_on_positive"] == 32
        assert r4_4b["price_eligible"] == 444

        ext_4a = served["seed_4ab"]["extended_4a_long"]
        assert ext_4a["unit_disagrees_u"] == 3
        assert ext_4a["unit_purchased_missing_on_positive"] == 0
        assert ext_4a["price_eligible"] == 453

        ext_4b = served["seed_4ab"]["extended_4b_short"]
        assert ext_4b["unit_disagrees_u"] == 0
        assert ext_4b["unit_purchased_missing_on_positive"] == 0
        assert ext_4b["price_eligible"] == 119

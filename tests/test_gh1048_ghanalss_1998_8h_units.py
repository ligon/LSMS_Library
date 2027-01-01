"""Tests for GH #1048: GhanaLSS 1998-99 (GLSS4) Section 8H conflicting unit-code lists.

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data):
     - Code-list crosswalk divergence detection (p. 8.15 vs p. 8.17 vs Data
       User's Guide vs wave/country org mappings).
     - Pure-Python Stata 5 (format 105) binary header/value-label parser.
     - Unit-value ratio discrimination (``Crate`` ~30x vs ``Single/Whole`` ~1x,
       ``Bunch`` vs ``Fingers``, ``Mini Bag`` vs ``Maxi Bag``, ``Gallon`` vs
       ``Beer Bottle``) without input mutation or household identifiers.
     - In-memory scenario proxies (cross-wave kg-factor pooling,
       ``no_kg_factor.yml`` interaction, Trap 9 index-uniqueness check, and
       ``Expenditure`` accounting).
     - The module is in no import and no ``_BUILD_TRANSFORMS`` closure.
  2. ``@pytest.mark.requires_s3`` held-data verification tests:
     - Pins ``1998-99/Data/SEC8H.DTA`` Stata 105 header (0 embedded value
       labels), raw page-by-unit counts on codes ``10``, ``11``, ``17``,
       ``4``, ``5``, ``15``, ``16``, ``21``, ``24``, ``25``, ``0``, exact
       per-(code, item) unit-value medians/ratios, and the scenario proxies'
       kg/price/nutrition figures, which are not served values.
"""
from __future__ import annotations

import ast
import re
import struct
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _build_registry, _ghanalss_1998_8h_units_audit as audit
from lsms_library.paths import countries_root

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


def _build_synthetic_stata_105(
    varnames: list[str],
    varlabels: list[str],
    lbllist: list[str] | None = None,
    nobs: int = 2,
    tail: bytes = b"",
) -> bytes:
    """Construct a valid minimal Stata 5 (format 105) binary buffer for offline tests."""
    nvar = len(varnames)
    lbllist = lbllist or [""] * nvar
    parts = [
        bytes([105, 2, 1, 0]),            # format 105, little-endian, filetype=1, unused=0
        struct.pack("<HI", nvar, nobs),
        b"\x00" * 32,                     # data_label
        b"\x00" * 18,                     # timestamp
        bytes([100] * nvar),              # typlist: double (8 bytes each)
    ]
    for v in varnames:
        parts.append(v.encode("latin1")[:8].ljust(9, b"\x00"))
    parts.append(b"\x00" * (2 * (nvar + 1)))  # srtlist
    for _ in range(nvar):
        parts.append(b"%10.0g".ljust(12, b"\x00"))
    for lbl in lbllist:
        parts.append(lbl.encode("latin1")[:8].ljust(9, b"\x00"))
    for vl in varlabels:
        parts.append(vl.encode("latin1")[:31].ljust(32, b"\x00"))
    parts.append(b"\x00\x00\x00")         # expansion-field terminator
    parts.append(b"\x00" * (nobs * nvar * 8))
    parts.append(tail)
    return b"".join(parts)


def _synthetic_sec8h_frame() -> pd.DataFrame:
    """Synthetic GLSS4 Section 8H frame exercising Crate vs Single/Whole and Bunch vs Fingers."""
    rows = [
        # Synthetic Eggs (70, p.8.16): All (25) at 200; synthetic code 10 priced like Crate (6,000 = 30x);
        # synthetic code 11 priced like Single/Whole (200 = 1x).
        {"homagrcd": 70, "s8hq1": 1, "s8hq3": 5.0, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 25, "s8hq10": 200.0},
        {"homagrcd": 70, "s8hq1": 1, "s8hq3": 1.0, "s8hq4": 1.0, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 10, "s8hq10": 6000.0},
        {"homagrcd": 70, "s8hq1": 1, "s8hq3": 4.0, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 11, "s8hq10": 200.0},
        # Synthetic Plantain (15, p.8.12): Fingers (24) at 200 vs Bunch (17) at 4,000 (20x)
        {"homagrcd": 15, "s8hq1": 1, "s8hq3": 10.0, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 24, "s8hq10": 200.0},
        {"homagrcd": 15, "s8hq1": 1, "s8hq3": 2.0, "s8hq4": 1.0, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 17, "s8hq10": 4000.0},
        # Synthetic Palm Oil (21, p.8.13): Beer Bottle (16) at 1,200 vs Gallon (15) at 6,000 (5x)
        {"homagrcd": 21, "s8hq1": 1, "s8hq3": 2.0, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 16, "s8hq10": 1200.0},
        {"homagrcd": 21, "s8hq1": 1, "s8hq3": 1.0, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 15, "s8hq10": 6000.0},
        # Zero-visit record on code 17 Chicken (p.8.16) + missing unit code row
        {"homagrcd": 60, "s8hq1": 1, "s8hq3": np.nan, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": 17, "s8hq10": 3000.0},
        {"homagrcd": 15, "s8hq1": 1, "s8hq3": 1.0, "s8hq4": np.nan, "s8hq5": np.nan,
         "s8hq6": np.nan, "s8hq7": np.nan, "s8hq8": np.nan, "s8hq9": np.nan, "s8hq10": np.nan},
    ]
    return pd.DataFrame(rows)


def _synthetic_multiwave_food_acquired() -> pd.DataFrame:
    """Synthetic two-wave food_acquired exercising cross-wave kg-factor pooling and no_kg."""
    rows = []
    # Wave 2016-17: purchased Kg baselines + purchased Bunch & Box + non-purchase Stick/Single + Egg
    for k in range(12):
        # Plantain: Kg = 10/kg, Bunch = 40/bunch (4.0 kg/bunch), Box = 10/box (1.0 kg/box via unit)
        rows.append(("2016-17", f"syn_h{k}", "Plantain", "Kg", "purchased", 2, 2.0, 20.0, 10.0))
        rows.append(("2016-17", f"syn_h{k}", "Plantain", "Bunch", "purchased", 2, 1.0, 40.0, 40.0))
        # Tomato: Kg = 20/kg, Box = 20/box (1.0 kg/box -> establishes unit-rung Box=1.0)
        rows.append(("2016-17", f"syn_h{k}", "Tomato (fresh)", "Kg", "purchased", 2, 2.0, 40.0, 20.0))
        rows.append(("2016-17", f"syn_h{k}", "Tomato (fresh)", "Box", "purchased", 2, 1.0, 20.0, 20.0))
        # Maize (cob): produced Kg = 10/kg baseline + produced Stick (2.0 -> 0.20 kg) and Single (1.0 -> 0.10 kg)
        rows.append(("2016-17", f"syn_h{k}", "Maize (cob)", "Kg", "produced", 2, 2.0, 20.0, 10.0))
        rows.append(("2016-17", f"syn_h{k}", "Maize (cob)", "Stick", "produced", 2, 1.0, 2.0, 2.0))
        rows.append(("2016-17", f"syn_h{k}", "Maize (cob)", "Single", "produced", 2, 1.0, 1.0, 1.0))
        # Egg: Kg baseline + Crate (declared no_kg, leaves Single pure non-purchase)
        rows.append(("2016-17", f"syn_h{k}", "Egg", "Kg", "purchased", 2, 1.0, 10.0, 10.0))
        rows.append(("2016-17", f"syn_h{k}", "Egg", "Crate", "purchased", 2, 2.0, 10.0, 5.0))

    # Wave 1998-99: Value-only purchases + produced Plantain Bunch + produced Maize Stick
    for k in range(12):
        rows.append(("1998-99", f"syn_98_{k}", "Plantain", "Value", "purchased", 2, 500.0, 500.0, np.nan))
        rows.append(("1998-99", f"syn_98_{k}", "Plantain", "Bunch", "produced", 2, 2.0, 8000.0, 4000.0))
        # Maize (cob) produced Kg baseline in 1998-99 so produced Stick priced at 5.0 (0.50 kg vs 0.10 kg)
        # pulls the pooled non-purchase Single factor upward when remapped Stick -> Single!
        rows.append(("1998-99", f"syn_98_{k}", "Maize (cob)", "Kg", "produced", 2, 2.0, 20.0, 10.0))
        rows.append(("1998-99", f"syn_98_{k}", "Maize (cob)", "Stick", "produced", 2, 1.0, 5.0, 5.0))

    df = pd.DataFrame(
        rows,
        columns=["t", "i", "j", "u", "s", "visit", "Quantity", "Expenditure", "Price"],
    ).set_index(["t", "i", "j", "u", "s", "visit"])
    df.attrs["country"] = "GhanaLSS"
    return df


# ---------------------------------------------------------------------------
# Offline synthetic unit tests
# ---------------------------------------------------------------------------

def test_code_list_crosswalk_detects_all_conflicts_misprints_and_omissions():
    cw = audit.build_code_list_crosswalk(dta_labels_1998={}).set_index("code")
    assert list(cw.index) == list(range(0, 26))

    # Exactly codes 10, 11, 17 have semantic conflicts between p. 8.15 and p. 8.17.
    conflicts = sorted(cw.index[cw["p815_vs_p817_conflict"]].tolist())
    assert conflicts == [10, 11, 17]
    assert (cw.loc[10, "p815_label"], cw.loc[10, "p817_label"]) == ("Tree", "Crate")
    assert (cw.loc[11, "p815_label"], cw.loc[11, "p817_label"]) == ("Stick", "Single/Whole")
    assert (cw.loc[17, "p815_label"], cw.loc[17, "p817_label"]) == ("Bunch", "Box")

    # Exactly codes 4, 5, 15, 16 are affected by p. 8.15 misprints.
    misprints = sorted(cw.index[cw["p815_misprint"]].tolist())
    assert misprints == [4, 5, 15, 16]

    # Codes 0 and 25 are absent from BOTH printed Section 8H lists.
    omitted_both = sorted(cw.index[cw["divergence_kind"] == "omitted_on_both_8h_lists"].tolist())
    assert omitted_both == [0, 25]

    # Codes 18..24 are omitted on p. 8.17 only.
    omitted_17 = sorted(cw.index[cw["divergence_kind"] == "omitted_on_p817"].tolist())
    assert omitted_17 == list(range(18, 25))

    # The 1998-99 org table matches the GLSS4 Data User Guide on codes 0..25, and
    # GLSS3's printed list, which starts at 1, on 1..25.
    norm = audit._norm_unit_text
    for code, label in cw["glss4_1998_org_label"].items():
        assert norm(label) == norm(audit.GLSS4_DUG_8H_UNITS[code]), code
        if code:
            assert norm(label) == norm(audit.GLSS3_8H_UNITS[code]), code
    assert cw.loc[0, "served_canonical_u"] == "Unknown"
    assert cw.loc[2, "served_canonical_u"] == "Kg"
    assert cw.loc[10, "served_canonical_u"] == "Tree"
    assert cw.loc[11, "served_canonical_u"] == "Stick"
    assert cw.loc[17, "served_canonical_u"] == "Bunch"
    assert cw.loc[21, "served_canonical_u"] == "Box"
    assert cw.loc[25, "served_canonical_u"] == "All"


def test_parse_stata_105_header_offline():
    buf = _build_synthetic_stata_105(
        varnames=["homagrcd", "s8hq9", "s8hq10"],
        varlabels=["Own produce item code", "Unit of measure", "Value of one unit"],
        nobs=3,
        tail=b"",
    )
    info = audit.parse_stata_105_header(buf)
    assert info["ds_format"] == 105
    assert info["nvar"] == 3
    assert info["nobs"] == 3
    assert info["varlist"] == ["homagrcd", "s8hq9", "s8hq10"]
    assert info["nonempty_lbllist"] == []
    assert info["varlabels"]["s8hq9"] == "Unit of measure"
    assert info["value_label_tail_bytes"] == 0

    # Value labels after the data are counted; a cut-off file is refused.
    labelled = _build_synthetic_stata_105(["s8hq9"], ["Unit of measure"], tail=b"x" * 7)
    assert audit.parse_stata_105_header(labelled)["value_label_tail_bytes"] == 7
    with pytest.raises(ValueError, match="before its last observation"):
        audit.parse_stata_105_header(buf[:-1])


@pytest.mark.parametrize(
    "price, regime",
    [
        (90.0, "sub_unit_scale"),
        (200.0, "single_item_scale"),
        (1000.0, "indeterminate"),  # 5x: neither one item nor a crate
        (6000.0, "crate_or_bunch_scale"),
        (20000.0, "bulk_container_scale"),
    ],
)
def test_price_bands_leave_a_gap_undecided(price, regime):
    assert audit.discriminate_unit_value_candidate(price, {"All": 200.0})["price_regime"] == regime


def test_item_codes_on_neither_page_set_are_not_assigned_to_one():
    raw = _synthetic_sec8h_frame()
    raw.loc[raw["homagrcd"] == 60, "homagrcd"] = 55  # printed on no Section 8H page
    row = audit.summarize_sec8h_by_page_and_unit(raw).set_index("unit_code").loc[17]
    assert (row["raw_total"], row["raw_p811_815"], row["raw_p816_817"]) == (2, 1, 0)

    items = audit.load_ghanalss_unit_maps()["glss4_items"]
    assert {c for c in items if audit._page_group(c) == "not_printed"} == set()


def test_unit_value_discrimination_crate_vs_single_and_bunch_vs_fingers():
    # Direct discrimination helper: 30x egg median -> crate_or_bunch_scale; 1x -> single_item_scale
    d_crate = audit.discriminate_unit_value_candidate(6000.0, {"All": 200.0})
    assert d_crate["ratio_to_count_peer"] == pytest.approx(30.0)
    assert d_crate["price_regime"] == "crate_or_bunch_scale"

    d_single = audit.discriminate_unit_value_candidate(200.0, {"All": 200.0})
    assert d_single["ratio_to_count_peer"] == pytest.approx(1.0)
    assert d_single["price_regime"] == "single_item_scale"

    raw = _synthetic_sec8h_frame()
    before = raw.copy(deep=True)
    page_sum = audit.summarize_sec8h_by_page_and_unit(raw)
    uv = audit.audit_conflicting_codes_unit_values(
        raw,
        codes=(10, 11, 15, 16, 17),
        item_labels={15: "Plantain", 21: "Palm Oil", 60: "Chicken", 70: "Eggs"},
    )
    pd.testing.assert_frame_equal(raw, before)

    # No household identifier columns emitted
    for col in ("i", "nh", "clust"):
        assert col not in page_sum.columns
        assert col not in uv.columns

    # Code 17 Chicken zero-visit record is visible in raw_records=1, positive_visits=0
    c17_chk = uv[(uv["unit_code"] == 17) & (uv["item_code"] == 60)].iloc[0]
    assert c17_chk["page_group"] == "p8.16-8.17"
    assert c17_chk["raw_records"] == 1
    assert c17_chk["positive_visits"] == 0

    # Code 17 Plantain is 20x Fingers
    c17_pl = uv[(uv["unit_code"] == 17) & (uv["item_code"] == 15)].iloc[0]
    assert c17_pl["positive_visits"] == 2
    assert c17_pl["ratio_to_fingers"] == pytest.approx(20.0)
    assert c17_pl["price_regime"] == "crate_or_bunch_scale"

    # Code 15 Palm Oil is 5x Beer Bottle (code 16)
    c15_po = uv[(uv["unit_code"] == 15) & (uv["item_code"] == 21)].iloc[0]
    assert c15_po["ratio_to_beer_bottle"] == pytest.approx(5.0)

    # Code 10 Eggs (30x All) vs Code 11 Eggs (1x All)
    c10_eg = uv[(uv["unit_code"] == 10) & (uv["item_code"] == 70)].iloc[0]
    c11_eg = uv[(uv["unit_code"] == 11) & (uv["item_code"] == 70)].iloc[0]
    assert c10_eg["ratio_to_count_peer"] == pytest.approx(30.0)
    assert c10_eg["price_regime"] == "crate_or_bunch_scale"
    assert c11_eg["ratio_to_count_peer"] == pytest.approx(1.0)
    assert c11_eg["price_regime"] == "single_item_scale"


def test_counterfactual_simulation_synthetic_cross_wave_pooling_and_invariance():
    fa = _synthetic_multiwave_food_acquired()
    before = fa.copy(deep=True)
    no_kg = (("Egg", "Single"), ("Egg", "Crate"))

    sim = audit.simulate_counterfactual_scenarios(
        fa,
        no_kg=no_kg,
        include_nutrition=False,
        skip_value_rows_for_kg=True,
    )
    pd.testing.assert_frame_equal(fa, before)

    s = sim["summary"].set_index("scenario")
    # Expenditure is invariant across every scenario and Trap 9 sees 0 duplicate index rows.
    assert (s["exp_wave_delta"] == 0.0).all()
    assert (s["duplicate_index_rows"] == 0).all()
    # Egg Single (12 rows) is refused by no_kg in every scenario.
    assert (s["declared_none_refused"] == 12).all()

    # p817_page_scoped moves 0 rows, so it repeats the baseline by construction.
    assert s.loc["p817_page_scoped", "rows_moved"] == 0
    assert s.loc["p817_page_scoped", "delta_total_kg"] == pytest.approx(0.0)

    # code_17_only_box turns 12 Plantain Bunch rows (24 units * 4.0 kg = 96 kg)
    # into Box (24 units * 2.0 kg unit-rung factor = 48 kg): -48.0 kg in 1998-99!
    assert s.loc["code_17_only_box", "rows_moved"] == 12
    assert s.loc["code_17_only_box", "delta_total_kg"] == pytest.approx(-48.0)

    # code_11_only_single remaps 12 Maize (cob) Stick rows (1998-99, priced 5/unit = 0.5 kg)
    # into Single, pooling with 2016-17's 12 produced Single rows (0.1 kg) on the
    # item_unit_nonpurchase rung -> spills over into 2016-17's Maize (cob) Single kg total!
    wkg = sim["wave_kg"].set_index(["scenario", "wave"])
    assert wkg.loc[("code_11_only_single", "2016-17"), "delta_kg"] > 0.0


def test_scenario_accounts_are_measured_on_the_scenario_frame(monkeypatch):
    """A collision, or a row lost by the remap, shows in the scenario's own accounts."""
    fa = _synthetic_multiwave_food_acquired()
    collide = (
        ("baseline", {}, None),
        ("stick_to_kg", {"Stick": "Kg"}, None),  # each 1998-99 household has both
    )
    s = audit.simulate_counterfactual_scenarios(fa, scenarios=collide)["summary"]
    s = s.set_index("scenario")
    assert s.loc["baseline", "duplicate_index_rows"] == 0
    assert s.loc["stick_to_kg", "duplicate_index_rows"] == 24

    # Duplicates already in the input are reported for the baseline too.
    twice = pd.concat([fa, fa.iloc[[1]]])  # a physical (non-Value) row
    s = audit.simulate_counterfactual_scenarios(twice, scenarios=collide[:1])["summary"]
    assert s.loc[0, "duplicate_index_rows"] == 2

    real = audit.apply_1998_unit_remap

    def lossy(frame, remap, **kw):
        if not remap:
            return real(frame, remap, **kw)
        out, meta = real(frame, remap, **kw)
        lost = (out.index.get_level_values("t") == "1998-99").argmax()
        amount = float(out["Expenditure"].iloc[lost])
        meta["rows_wave_after"] -= 1
        meta["exp_wave_after"] -= amount
        return out.drop(out.index[lost]), meta

    monkeypatch.setattr(audit, "apply_1998_unit_remap", lossy)
    s = audit.simulate_counterfactual_scenarios(fa, scenarios=collide)["summary"]
    s = s.set_index("scenario")
    assert s.loc["stick_to_kg", "exp_wave_delta"] < 0
    assert (
        s.loc["stick_to_kg", "rows_wave_after"] == s.loc["baseline", "rows_wave_after"] - 1
    )


def test_scenarios_must_start_from_a_baseline():
    fa = _synthetic_multiwave_food_acquired()
    with pytest.raises(ValueError, match="baseline"):
        audit.simulate_counterfactual_scenarios(fa, scenarios=(("x", {"Stick": "Single"}, None),))


def test_p816_817_country_items_exact_crosswalk_and_page_scoped_remap():
    from lsms_library.local_tools import df_from_orgfile
    from lsms_library.paths import countries_root

    gh_root = countries_root() / "GhanaLSS"
    w98 = df_from_orgfile(gh_root / "1998-99" / "_" / "categorical_mapping.org", name="harmonize_food")
    cty = df_from_orgfile(gh_root / "_" / "categorical_mapping.org", name="harmonize_food")
    c8h = pd.to_numeric(w98["Code_8h"], errors="coerce")
    wave_p816 = w98.loc[c8h >= 60, "Preferred Label"].astype(str).str.strip()
    w98_to_cty = dict(
        zip(
            cty["1998-99"].astype(str).str.strip(),
            cty["Preferred Label"].astype(str).str.strip(),
        )
    )
    expected_items = frozenset(w98_to_cty.get(lbl, lbl) for lbl in wave_p816 if lbl)
    assert audit.P816_817_COUNTRY_ITEMS == expected_items
    assert {"Mutton", "Other Poultry"} <= audit.P816_817_COUNTRY_ITEMS
    assert "Other Domestic Poultry" not in audit.P816_817_COUNTRY_ITEMS

    # Positive synthetic test: page-scoped remap moves 1998-99 produced Mutton/Other Poultry
    # rows on Stick/Bunch while leaving 1998-99 crop rows (Plantain, Maize (cob)) and
    # purchased rows untouched.
    syn_rows = [
        ("1998-99", "syn_p1", "Mutton", "Stick", "produced", 2, 1.0, 500.0, 500.0),
        ("1998-99", "syn_p1", "Other Poultry", "Bunch", "produced", 2, 1.0, 1000.0, 1000.0),
        ("1998-99", "syn_p1", "Plantain", "Bunch", "produced", 2, 2.0, 8000.0, 4000.0),
        ("1998-99", "syn_p1", "Maize (cob)", "Stick", "produced", 2, 1.0, 100.0, 100.0),
        ("1998-99", "syn_p1", "Mutton", "Stick", "purchased", 2, 1.0, 500.0, 500.0),
        ("2016-17", "syn_p2", "Mutton", "Stick", "produced", 2, 1.0, 50.0, 50.0),
    ]
    syn_fa = pd.DataFrame(
        syn_rows,
        columns=["t", "i", "j", "u", "s", "visit", "Quantity", "Expenditure", "Price"],
    ).set_index(["t", "i", "j", "u", "s", "visit"])
    remapped, stats = audit.apply_1998_unit_remap(
        syn_fa,
        {"Tree": "Crate", "Stick": "Single", "Bunch": "Box"},
        only_items=audit.P816_817_COUNTRY_ITEMS,
    )
    assert stats["rows_moved"] == 2
    assert stats["duplicate_index_rows"] == 0
    assert stats["exp_wave_before"] == pytest.approx(stats["exp_wave_after"])
    idx_after = remapped.index.to_frame(index=False)
    assert idx_after.loc[(idx_after["t"] == "1998-99") & (idx_after["j"] == "Mutton") & (idx_after["s"] == "produced"), "u"].tolist() == ["Single"]
    assert idx_after.loc[(idx_after["t"] == "1998-99") & (idx_after["j"] == "Other Poultry"), "u"].tolist() == ["Box"]
    assert idx_after.loc[(idx_after["t"] == "1998-99") & (idx_after["j"] == "Plantain"), "u"].tolist() == ["Bunch"]
    assert idx_after.loc[(idx_after["t"] == "1998-99") & (idx_after["j"] == "Maize (cob)"), "u"].tolist() == ["Stick"]
    assert idx_after.loc[(idx_after["t"] == "1998-99") & (idx_after["j"] == "Mutton") & (idx_after["s"] == "purchased"), "u"].tolist() == ["Stick"]
    assert idx_after.loc[idx_after["t"] == "2016-17", "u"].tolist() == ["Stick"]


def test_audit_module_has_zero_build_closure_and_hash_coupling():
    target_mod = "lsms_library._ghanalss_1998_8h_units_audit"
    target_stem = "_ghanalss_1998_8h_units_audit"

    # 1. Verify _BUILD_TRANSFORMS closure unpacking across every registered build transform.
    assert len(_build_registry._BUILD_TRANSFORMS) > 0
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, f"empty closure for {name}"
        assert not any(target_mod in str(p) or target_stem in str(p) for p in parts), (
            f"{target_mod} leaked into _BUILD_TRANSFORMS[{name!r}]"
        )

    # 2. AST walk over lsms_library/*.py (excluding this audit module) and GhanaLSS/**/*.py.
    pkg_root = Path(ll.__file__).resolve().parent
    checked = [
        p for p in pkg_root.glob("*.py")
        if p.name != f"{target_stem}.py"
    ] + list((countries_root() / "GhanaLSS").rglob("*.py"))
    assert len(checked) > 10
    for py_file in checked:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                assert all(target_stem not in a.name for a in node.names), str(py_file)
            elif isinstance(node, ast.ImportFrom):
                assert target_stem not in (node.module or ""), str(py_file)
                assert all(target_stem not in a.name for a in node.names), str(py_file)

    # 3. The hashes repeat within this tree.  This is not a before/after comparison;
    #    checks 1 and 2 are what keep the module out of a build.
    fa_script = str(countries_root() / "GhanaLSS" / "1998-99" / "_" / "food_acquired.py")
    fp = _build_registry.framework_imports_fingerprint((fa_script,))
    assert fp and target_stem not in fp

    gh = ll.Country("GhanaLSS", preload_panel_ids=False)
    h_country_1 = gh._table_cache_hash("food_acquired", gh.waves)
    h_country_2 = gh._table_cache_hash("food_acquired", gh.waves)
    h_wave_1 = gh["1998-99"]._input_hash("food_acquired")
    h_wave_2 = gh["1998-99"]._input_hash("food_acquired")
    assert h_country_1 is not None and _HEX64_RE.match(h_country_1)
    assert h_country_1 == h_country_2
    assert h_wave_1 is not None and _HEX64_RE.match(h_wave_1)
    assert h_wave_1 == h_wave_2


# ---------------------------------------------------------------------------
# Held-data verification tests
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def held_gh1048_audit():
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return audit.run_ghanalss_1998_8h_audit(
            run_counterfactual=True,
            include_nutrition=True,
        )


@pytest.mark.requires_s3
# nightly: raw header facts and scenario proxies 'which are not served values' from an audit
# module with no build closure (test_audit_module_has_zero_build_closure_and_hash_coupling).
# Served 1998-99 units are pinned per pull request by test_ghanalss_1998_food_codes and
# test_ghanalss_8h_farmgate.
@pytest.mark.nightly
class TestHeldDataGH1048:
    def test_1998_sec8h_dta_has_zero_embedded_value_labels(self, held_gh1048_audit):
        hdr = held_gh1048_audit["dta_header_8h"]
        assert hdr["ds_format"] == 105
        assert hdr["nvar"] == 13
        assert hdr["nobs"] == 44603
        assert hdr["nonempty_lbllist"] == []
        assert hdr["value_label_tail_bytes"] == 0
        assert hdr["varlabels"]["s8hq9"] == "Unit of measure"
        assert held_gh1048_audit["dta_1998_embedded_labels"] == {}

        # G4PRICE.DTA also carries zero embedded value labels.
        phdr = held_gh1048_audit["dta_header_price"]
        assert phdr["ds_format"] == 105
        assert phdr["nobs"] == 63445
        assert phdr["value_label_tail_bytes"] == 0

        # Contrast GLSS5 (2005-06) which carries alphabetical embedded value labels 0..37.
        g5 = held_gh1048_audit["dta_2005_embedded_labels"]
        assert g5[0] == "none"
        assert g5[1] == "all"
        assert g5[14] == "kilogram"
        assert g5[37] == "singles"

    def test_raw_page_by_unit_counts(self, held_gh1048_audit):
        ps = held_gh1048_audit["page_unit_summary"]
        by_code = ps.dropna(subset=["unit_code"]).set_index("unit_code")

        # Every item code in the file is printed on one of the two page sets.
        assert (ps["raw_total"] == ps["raw_p811_815"] + ps["raw_p816_817"]).all()

        # Code 10 (Tree vs Crate): 1 raw crop record, no positive visit; 0 on p.8.16-8.17.
        assert int(by_code.loc[10, "raw_total"]) == 1
        assert int(by_code.loc[10, "raw_p811_815"]) == 1
        assert int(by_code.loc[10, "raw_p816_817"]) == 0
        assert int(by_code.loc[10, "positive_visits_total"]) == 0

        # Code 11 (Stick vs Single/Whole): 178 raw / 233 positive visits, all on crops.
        assert int(by_code.loc[11, "raw_total"]) == 178
        assert int(by_code.loc[11, "raw_p811_815"]) == 178
        assert int(by_code.loc[11, "raw_p816_817"]) == 0
        assert int(by_code.loc[11, "consumer_recs_total"]) == 82
        assert int(by_code.loc[11, "positive_visits_total"]) == 233
        assert int(by_code.loc[11, "positive_visits_p816_817"]) == 0

        # Code 17 (Bunch vs Box): 2,805 raw (2,803 crop + 2 zero-visit Chicken); 6,839 positive visits, all crops.
        assert int(by_code.loc[17, "raw_total"]) == 2805
        assert int(by_code.loc[17, "raw_p811_815"]) == 2803
        assert int(by_code.loc[17, "raw_p816_817"]) == 2
        assert int(by_code.loc[17, "consumer_recs_total"]) == 1916
        assert int(by_code.loc[17, "positive_visits_total"]) == 6839
        assert int(by_code.loc[17, "positive_visits_p816_817"]) == 0

        # Codes absent from p.8.17 are heavily used on p.8.16-8.17 (All=25, Fingers=24, Box=21).
        assert int(by_code.loc[25, "raw_p816_817"]) == 2053
        assert int(by_code.loc[25, "positive_visits_p816_817"]) == 2752
        assert int(by_code.loc[24, "raw_p816_817"]) == 128
        assert int(by_code.loc[24, "positive_visits_p816_817"]) == 134
        assert int(by_code.loc[21, "raw_p816_817"]) == 2
        assert int(by_code.loc[21, "positive_visits_p816_817"]) == 5

        # Misprint-omitted codes 4 and 15 are actively used on p.8.11-8.15.
        assert int(by_code.loc[4, "positive_visits_p811_815"]) == 502
        assert int(by_code.loc[15, "positive_visits_p811_815"]) == 153
        assert int(by_code.loc[15, "positive_visits_p816_817"]) == 238

    def test_raw_unit_value_medians_and_ratios(self, held_gh1048_audit):
        uv = held_gh1048_audit["unit_value_audit"].set_index(["unit_code", "item_code"])

        # Code 10: lone raw Sweet potato record with no positive visit
        assert int(uv.loc[(10, 16), "raw_records"]) == 1
        assert int(uv.loc[(10, 16), "positive_visits"]) == 0

        # Code 11: Maize cob (141 visits @ 100 cedis, 1.0x All) & Other fruits (92 visits @ 200)
        assert int(uv.loc[(11, 2), "positive_visits"]) == 141
        assert uv.loc[(11, 2), "median_price"] == pytest.approx(100.0)
        assert uv.loc[(11, 2), "ratio_to_count_peer"] == pytest.approx(1.0)
        assert int(uv.loc[(11, 37), "positive_visits"]) == 92
        assert uv.loc[(11, 37), "median_price"] == pytest.approx(200.0)

        # Code 17: Plantain (5,298 @ 4,000 = 17.78x Fingers), Palm nuts (909 @ 1,500),
        # Bananas (493 @ 2,000 = 40.0x Fingers), Leafy veg (80 @ 150).
        assert int(uv.loc[(17, 15), "positive_visits"]) == 5298
        assert uv.loc[(17, 15), "median_price"] == pytest.approx(4000.0)
        assert uv.loc[(17, 15), "ratio_to_fingers"] == pytest.approx(4000.0 / 225.0)
        assert int(uv.loc[(17, 25), "positive_visits"]) == 909
        assert uv.loc[(17, 25), "median_price"] == pytest.approx(1500.0)
        assert int(uv.loc[(17, 30), "positive_visits"]) == 493
        assert uv.loc[(17, 30), "median_price"] == pytest.approx(2000.0)
        assert uv.loc[(17, 30), "ratio_to_fingers"] == pytest.approx(40.0)
        assert int(uv.loc[(17, 47), "positive_visits"]) == 80
        assert uv.loc[(17, 47), "median_price"] == pytest.approx(150.0)

        # Misprint check: Palm Oil Gallon (15) = 6,000 vs Beer Bottle (16) = 1,200 (5.0x)
        assert int(uv.loc[(15, 21), "positive_visits"]) == 116
        assert uv.loc[(15, 21), "median_price"] == pytest.approx(6000.0)
        assert uv.loc[(15, 21), "ratio_to_beer_bottle"] == pytest.approx(5.0)
        assert int(uv.loc[(16, 21), "positive_visits"]) == 1481
        assert uv.loc[(16, 21), "median_price"] == pytest.approx(1200.0)

        # Misprint check: Cassava (other forms) Mini Bag (4) = 6,000 vs Maxi Bag (5) = 31,000 (5.17x)
        assert int(uv.loc[(4, 12), "positive_visits"]) == 275
        assert uv.loc[(4, 12), "median_price"] == pytest.approx(6000.0)
        assert int(uv.loc[(5, 12), "positive_visits"]) == 8
        assert uv.loc[(5, 12), "median_price"] == pytest.approx(31000.0)
        assert uv.loc[(5, 12), "ratio_to_minibag"] == pytest.approx(31000.0 / 6000.0)

        # Code 21 on p.8.16 Fish & Shellfish: Box priced at 30,000 cedis (5 positive visits)
        assert int(uv.loc[(21, 69), "positive_visits"]) == 5
        assert uv.loc[(21, 69), "median_price"] == pytest.approx(30000.0)

    def test_scenario_proxies(self, held_gh1048_audit):
        """Pins this module's proxies.  Only ``rows_moved``, the row and Expenditure
        accounts and the ``unitvalue``/``unitprice`` counts are of served rows."""
        cf = held_gh1048_audit["counterfactual"]
        s = cf["summary"].set_index("scenario")
        w = cf["wave_kg"].set_index(["scenario", "wave"])

        # Invariants across all 5 scenarios: 0 Trap 9 dups, 0 Expenditure drift, 16,633 Egg no_kg
        assert (s["duplicate_index_rows"] == 0).all()
        assert (s["exp_wave_delta"] == 0.0).all()
        assert (s["rows_wave_after"] == 660172).all()
        assert (s["declared_none_refused"] == 16633 + 57).all()  # GH #2793: solids by the gallon

        # Baseline pinned totals (levels moved by #2793; no scenario delta does).
        # The stated gallon of a liquid (ruling 2026-12-31) moved them again, from
        # 10,201,459.02 / 345,224.00 / 9,974,979.04; again no delta moved.  The solids by
        # the gallon then lost their 3.30 kg and 10 kgvalue / 12 kgprice rows (no-kg).
        assert s.loc["baseline", "total_kg"] == pytest.approx(10208767.12, abs=0.05)
        assert w.loc[("baseline", "1998-99"), "total_kg"] == pytest.approx(347751.04, abs=0.05)
        assert int(s.loc["baseline", "fp_kgvalue_rows"]) == 550043
        assert int(s.loc["baseline", "fp_kgprice_rows"]) == 187346
        assert int(s.loc["baseline", "fp_unitvalue_rows"]) == 568437
        assert int(s.loc["baseline", "fp_unitprice_rows"]) == 190883
        assert s.loc["baseline", "nut_total_kg"] == pytest.approx(9982290.45, abs=0.05)

        # Page-scoped p.8.17: no served row to move, so the deltas are 0 by construction
        assert int(s.loc["p817_page_scoped", "rows_moved"]) == 0
        assert s.loc["p817_page_scoped", "delta_total_kg"] == pytest.approx(0.0)
        assert s.loc["p817_page_scoped", "nut_delta_kcal"] == pytest.approx(0.0)

        # Code 11 only (Stick -> Single): 233 rows, -79.97 kg in 1998-99
        assert int(s.loc["code_11_only_single", "rows_moved"]) == 233
        assert s.loc["code_11_only_single", "delta_total_kg"] == pytest.approx(-79.97, abs=0.05)
        assert s.loc["code_11_only_single", "nut_delta_kcal"] == pytest.approx(-126312.2, abs=1.0)

        # Code 17 only (Bunch -> Box): 6,839 rows, -28,735.33 kg in 1998-99, -47.02M kcal
        assert int(s.loc["code_17_only_box", "rows_moved"]) == 6839
        assert s.loc["code_17_only_box", "delta_total_kg"] == pytest.approx(-28735.33, abs=0.05)
        assert s.loc["code_17_only_box", "nut_delta_kcal"] == pytest.approx(-47015950.8, abs=5.0)

        # Full p.8.17 across Section 8H: 7,072 rows, -28,815.29 kg, -47.14M kcal
        assert int(s.loc["p817_all_8h", "rows_moved"]) == 7072
        assert s.loc["p817_all_8h", "delta_total_kg"] == pytest.approx(-28815.29, abs=0.05)
        assert s.loc["p817_all_8h", "nut_delta_kg"] == pytest.approx(-28815.29, abs=0.05)
        assert s.loc["p817_all_8h", "nut_nk_delta_kg"] == pytest.approx(-28815.29, abs=0.05)
        assert s.loc["p817_all_8h", "nut_delta_kcal"] == pytest.approx(-47142263.0, abs=5.0)

        # No other wave with positive kilograms changes.  1987-88 and 1988-89 are not in
        # the proxy at all: they record food by value only.
        assert {t for _s, t in w.index} == {"1991-92", "1998-99", "2005-06", "2012-13", "2016-17"}
        for scen in ("code_11_only_single", "code_17_only_box", "p817_all_8h"):
            for other_wave in ("1991-92", "2005-06", "2012-13", "2016-17"):
                assert w.loc[(scen, other_wave), "delta_kg"] == pytest.approx(0.0, abs=1e-6)
            assert int(s.loc[scen, "fp_kgvalue_rows"]) == 550043
            assert int(s.loc[scen, "fp_kgprice_rows"]) == 187346
            assert int(s.loc[scen, "fp_unitvalue_rows"]) == 568437
            assert int(s.loc[scen, "fp_unitprice_rows"]) == 190883

        # Top item-level delta in p817_all_8h is Plantain (-27,388.22 kg)
        base_tj = cf["item_wave_kg"]["baseline"]
        p817_tj = cf["item_wave_kg"]["p817_all_8h"]
        diff_tj = p817_tj.sub(base_tj, fill_value=0.0)
        assert diff_tj.loc[("1998-99", "Plantain")] == pytest.approx(-27388.22, abs=0.05)
        assert diff_tj.loc[("1998-99", "Palm Nut")] == pytest.approx(-1428.26, abs=0.05)
        assert diff_tj.loc[("1998-99", "Banana")] == pytest.approx(289.83, abs=0.05)
        assert diff_tj.loc[("1998-99", "Maize (cob)")] == pytest.approx(-66.50, abs=0.05)
        assert diff_tj.loc[("1998-99", "Other Fruits")] == pytest.approx(-13.47, abs=0.05)

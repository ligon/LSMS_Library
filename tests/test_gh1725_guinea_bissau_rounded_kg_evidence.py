"""GH #1725 counterfactual tests for Guinea-Bissau 2021-22 rounded-key rows.

Covers:
1. Offline synthetic unit tests for ``exclude_derivation_keys`` under Option A
   (serving clean wave-1 donor factors to wave-2) and Option B (withholding
   inferred rungs on flagged rows while keeping direct ``metric`` / ``survey_kg``),
   including composite multi-token ``Derivation`` strings (``+``, ``|``, ``;``, ``,``).
2. Static import and build-closure isolation, plus same-revision cache key
   repeatability across processes under the #1966 fixture.
3. ``@pytest.mark.requires_s3`` held-data tests on ``Country('Guinea-Bissau')``
   pinning ``2018-19`` single-wave parity at the stated tolerances, ``2021-22`` ``Derivation`` key
   presence, and exact Option A vs Option B ``2021-22`` coverage counts.
"""

from __future__ import annotations

import ast
import re
import subprocess
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, _build_registry
from lsms_library import transformations as T
from lsms_library._guinea_bissau_rounded_kg_evidence_audit import (
    ROUNDED_DERIVATION_KEY,
    ZERO_WITHHELD_DERIVATION_KEY,
    audit_guinea_bissau_rounded_kg_evidence,
    compare_serving_options,
    decompose_wave_impact,
    derivation_key_mask,
    derive_food_quantities_and_prices,
    food_kg_factors_excluding_derivation_keys,
    parse_derivation_tokens,
)

_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_AUDIT_MOD = "_guinea_bissau_rounded_kg_evidence_audit"
_SEVEN_DAY_KEY = "Guinea-Bissau::food_acquired::7day-purchase-at-last-purchase-unit-value"


def _synthetic_two_wave_food() -> pd.DataFrame:
    """Two-wave synthetic food_acquired frame mimicking Guinea-Bissau GH #1725.

    Wave 1 (``2018-19``):
    - ``ItemA``: 10 kg purchases at 100 XOF/kg, 10 ``Heap`` purchases at 25 XOF/Heap
      -> true clean ``(ItemA, Heap)`` factor = 0.25 kg.
    - ``ItemB``: 8 ``Heap`` purchases at 25 XOF/Heap, NO kg purchases in wave 1
      -> falls to ``unit`` rung = 0.25 kg in wave 1 alone.

    Wave 2 (``2021-22``), flagged with ``ROUNDED_DERIVATION_KEY`` (composite strings):
    - ``ItemA``: 10 kg purchases at 100 XOF/kg, 10 rounded ``Heap`` purchases
      distorted to 100 XOF/Heap -> wave-2 ``(ItemA, Heap)`` = 1.0 kg (shifts
      pooled ``(ItemA, Heap)`` median away from 0.25 kg!).
    - ``ItemB``: 10 kg purchases at 100 XOF/kg and 10 rounded ``Heap`` purchases
      at 100 XOF/Heap -> creates a wave-2-only ``(ItemB, Heap)`` ``item_unit``
      factor = 1.0 kg that pulls wave-1 ``ItemB`` rows off ``unit`` (0.25 kg)
      onto ``item_unit`` (1.0 kg)!
    - ``ItemC``: wave-2-only unit ``NewPouch`` (8 purchases) -> converts in
      baseline via wave-2 evidence, drops to ``none`` under Option A & Option B.
    - ``ItemA`` also has direct metric ``Kg`` rows in wave 2 -> survives Option B.
    """
    rows = []

    # Wave 1: clean 2018-19 purchases
    for k in range(10):
        hh = f"w1_hh_{k:02d}"
        rows.append((hh, "2018-19", "v1", "ItemA", "Kg", "purchased", 2.0, 200.0, _SEVEN_DAY_KEY))
        rows.append((hh, "2018-19", "v1", "ItemA", "Heap", "purchased", 4.0, 100.0, _SEVEN_DAY_KEY))
    for k in range(8):
        hh = f"w1_hh_{k:02d}"
        rows.append((hh, "2018-19", "v1", "ItemB", "Heap", "purchased", 4.0, 100.0, _SEVEN_DAY_KEY))
    # Wave 1 produced row (no Expenditure)
    rows.append(("w1_hh_00", "2018-19", "v1", "ItemA", "Heap", "produced", 2.0, np.nan, pd.NA))

    # Wave 2: rounded 2021-22 rows using mixed composite Derivation separators
    seps = ("+", "|", ";", ",")
    for k in range(10):
        hh = f"w2_hh_{k:02d}"
        sep = seps[k % len(seps)]
        d_purch = f"{_SEVEN_DAY_KEY} {sep} {ROUNDED_DERIVATION_KEY}"
        rows.append((hh, "2021-22", "v1", "ItemA", "Kg", "purchased", 2.0, 200.0, d_purch))
        rows.append((hh, "2021-22", "v1", "ItemA", "Heap", "purchased", 2.0, 200.0, d_purch))
        rows.append((hh, "2021-22", "v1", "ItemB", "Kg", "purchased", 2.0, 200.0, d_purch))
        rows.append((hh, "2021-22", "v1", "ItemB", "Heap", "purchased", 2.0, 200.0, d_purch))
    for k in range(8):
        hh = f"w2_hh_{k:02d}"
        rows.append((hh, "2021-22", "v1", "ItemC", "Kg", "purchased", 2.0, 200.0, ROUNDED_DERIVATION_KEY))
        rows.append((hh, "2021-22", "v1", "ItemC", "NewPouch", "purchased", 2.0, 100.0, ROUNDED_DERIVATION_KEY))
    # Wave 2 zero-withheld row (NA quantity & expenditure)
    rows.append((
        "w2_hh_09", "2021-22", "v1", "ItemA", "Heap", "purchased",
        np.nan, np.nan, f"{_SEVEN_DAY_KEY}+{ZERO_WITHHELD_DERIVATION_KEY}",
    ))

    df = pd.DataFrame(
        rows,
        columns=["i", "t", "v", "j", "u", "s", "Quantity", "Expenditure", "Derivation"],
    ).set_index(["i", "t", "v", "j", "u", "s"])
    df["Derivation"] = df["Derivation"].astype("string")
    return df


class TestDerivationTokenParsing:
    def test_composite_separators_and_no_substring_match(self):
        assert parse_derivation_tokens(None) == ()
        assert parse_derivation_tokens(pd.NA) == ()
        assert parse_derivation_tokens("  ") == ()
        assert parse_derivation_tokens(
            f"{_SEVEN_DAY_KEY}+{ROUNDED_DERIVATION_KEY}"
        ) == (_SEVEN_DAY_KEY, ROUNDED_DERIVATION_KEY)
        assert parse_derivation_tokens(
            f" {_SEVEN_DAY_KEY} | {ROUNDED_DERIVATION_KEY} ; other::t::k , third::t::x "
        ) == (_SEVEN_DAY_KEY, ROUNDED_DERIVATION_KEY, "other::t::k", "third::t::x")

        df = pd.DataFrame({
            "Derivation": pd.Series(
                [
                    pd.NA,
                    _SEVEN_DAY_KEY,
                    f"{_SEVEN_DAY_KEY}+{ROUNDED_DERIVATION_KEY}",
                    f"{ROUNDED_DERIVATION_KEY}|{_SEVEN_DAY_KEY}",
                    f"{_SEVEN_DAY_KEY}; {ROUNDED_DERIVATION_KEY}",
                    f"{_SEVEN_DAY_KEY}, {ROUNDED_DERIVATION_KEY}",
                    f"{ROUNDED_DERIVATION_KEY}-suffix",
                ],
                dtype="string",
            )
        })
        mask = derivation_key_mask(df, {ROUNDED_DERIVATION_KEY})
        assert mask.tolist() == [False, False, True, True, True, True, False]

    @pytest.mark.parametrize("punctuation", ["|", ",", ";"])
    def test_punctuation_inside_one_registry_key_is_not_a_union(self, punctuation):
        key = ROUNDED_DERIVATION_KEY + punctuation + "suffix"
        assert parse_derivation_tokens(key) == (key,)
        assert parse_derivation_tokens(key + "+" + _SEVEN_DAY_KEY) == (key, _SEVEN_DAY_KEY)


class TestSyntheticCounterfactuals:
    def test_historical_controls_alone_omit_the_exact_rounded_token(self, monkeypatch):
        df = _synthetic_two_wave_food()
        key = ROUNDED_DERIVATION_KEY
        other = _SEVEN_DAY_KEY
        marker = ZERO_WITHHELD_DERIVATION_KEY
        codes = [key, f"{key} +{other}", key + "-suffix", marker, pd.NA,
                 f"{other}+{key}+{marker}"]
        df.iloc[:len(codes), df.columns.get_loc("Derivation")] = codes
        df["Derivation"] = df["Derivation"].astype("category")
        original = df.copy(deep=True)
        fit = T.food_kg_factors
        seen = []

        def record(evidence, **kwargs):
            seen.append(evidence.copy(deep=True))
            return fit(evidence, **kwargs)

        monkeypatch.setattr(T, "food_kg_factors", record)
        for policy in ("baseline", "option_a", "option_b"):
            food_kg_factors_excluding_derivation_keys(
                df, policy=policy, exclude_derivation_keys=key
            )
            pd.testing.assert_frame_equal(df, original)
        # Low-level controls can withhold inferred conversions without
        # excluding their prices, or mask another key independently.
        for keys in ((), (other,)):
            food_kg_factors_excluding_derivation_keys(
                df, policy="option_b", exclude_derivation_keys=keys,
                withhold_derivation_keys=key,
            )
            pd.testing.assert_frame_equal(df, original)
        historical, borrow, withhold, serving_only, separate = seen
        pd.testing.assert_frame_equal(serving_only, historical)
        pd.testing.assert_series_equal(separate["Derivation"], historical["Derivation"])
        assert pd.isna(separate["Expenditure"].iloc[1])
        assert separate["Expenditure"].iloc[0] == original["Expenditure"].iloc[0]
        assert historical["Derivation"].iloc[:6].fillna("-").tolist() == [
            "-", other, key + "-suffix", marker, "-", f"{other}+{marker}",
        ]
        pd.testing.assert_frame_equal(historical.drop(columns="Derivation"),
                                      original.drop(columns="Derivation"))
        for frame in (borrow, withhold):
            pd.testing.assert_series_equal(frame["Derivation"], original["Derivation"])

    def test_exclude_derivation_keys_restores_exact_wave1_factors_under_both_options(self):
        df = _synthetic_two_wave_food()
        w1 = df.xs("2018-19", level="t", drop_level=False)

        kgf_w1_only = T.food_kg_factors(w1)
        kgf_base_w1 = food_kg_factors_excluding_derivation_keys(
            df, policy="baseline", serve_waves=["2018-19"]
        )
        kgf_optA_w1 = food_kg_factors_excluding_derivation_keys(
            df,
            exclude_derivation_keys={ROUNDED_DERIVATION_KEY},
            policy="option_a",
            serve_waves=["2018-19"],
        )
        kgf_optB_w1 = food_kg_factors_excluding_derivation_keys(
            df,
            exclude_derivation_keys={ROUNDED_DERIVATION_KEY},
            policy="option_b",
            serve_waves=["2018-19"],
        )

        # Baseline is polluted by wave-2 rounded rows: ItemB/Heap moved from unit (0.25) to item_unit (1.0)
        b_mask = w1.index.get_level_values("j") == "ItemB"
        assert (kgf_base_w1.loc[b_mask, "KgFactorSource"] == "item_unit").all()
        assert np.allclose(kgf_base_w1.loc[b_mask, "kg_per_unit"], 1.0)

        # Both Option A and Option B restore exact wave-1 single-wave factors on every column
        for kgf_clean in (kgf_optA_w1, kgf_optB_w1):
            pd.testing.assert_frame_equal(kgf_clean, kgf_w1_only)
            assert (kgf_clean.loc[b_mask, "KgFactorSource"] == "unit").all()
            assert np.allclose(kgf_clean.loc[b_mask, "kg_per_unit"], 0.25)

        # Derived food_quantities and food_prices match canonical transforms exactly
        fq_canon = T.food_quantities_from_acquired(w1, units="kgs")
        fp_canon = T.food_prices_from_acquired(w1, units="kgvalue")
        fq_optA, fp_optA = derive_food_quantities_and_prices(
            df, kgf_optA_w1, serve_waves=["2018-19"]
        )
        pd.testing.assert_frame_equal(fq_optA, fq_canon)
        pd.testing.assert_frame_equal(fp_optA, fp_canon)

    def test_option_a_vs_option_b_serving_on_wave2(self):
        df = _synthetic_two_wave_food()

        kgf_optA_w2 = food_kg_factors_excluding_derivation_keys(
            df,
            exclude_derivation_keys={ROUNDED_DERIVATION_KEY},
            policy="option_a",
            serve_waves=["2021-22"],
        )
        kgf_optB_w2 = food_kg_factors_excluding_derivation_keys(
            df,
            exclude_derivation_keys={ROUNDED_DERIVATION_KEY},
            policy="option_b",
            serve_waves=["2021-22"],
        )

        w2 = df.xs("2021-22", level="t", drop_level=False)
        u2 = w2.index.get_level_values("u")
        j2 = w2.index.get_level_values("j")
        rounded2 = derivation_key_mask(w2, {ROUNDED_DERIVATION_KEY})

        # Option A: wave-2 ItemA/Heap gets clean wave-1 item_unit (0.25); ItemB/Heap gets wave-1 unit (0.25);
        # wave-2-only NewPouch drops to none; metric Kg stays metric (1.0).
        a_heap = (j2 == "ItemA") & (u2 == "Heap") & rounded2
        b_heap = (j2 == "ItemB") & (u2 == "Heap") & rounded2
        c_pouch = (j2 == "ItemC") & (u2 == "NewPouch")
        kg_rows = u2 == "Kg"

        assert (kgf_optA_w2.loc[a_heap, "KgFactorSource"] == "item_unit").all()
        assert np.allclose(kgf_optA_w2.loc[a_heap, "kg_per_unit"], 0.25)
        assert (kgf_optA_w2.loc[b_heap, "KgFactorSource"] == "unit").all()
        assert np.allclose(kgf_optA_w2.loc[b_heap, "kg_per_unit"], 0.25)
        assert (kgf_optA_w2.loc[c_pouch, "KgFactorSource"] == "none").all()
        assert kgf_optA_w2.loc[c_pouch, "kg_per_unit"].isna().all()
        assert (kgf_optA_w2.loc[kg_rows, "KgFactorSource"] == "metric").all()

        # Option B: all inferred rungs on rounded-key wave-2 rows become none; metric Kg survives.
        assert (kgf_optB_w2.loc[a_heap, "KgFactorSource"] == "none").all()
        assert (kgf_optB_w2.loc[b_heap, "KgFactorSource"] == "none").all()
        assert (kgf_optB_w2.loc[c_pouch, "KgFactorSource"] == "none").all()
        assert kgf_optB_w2.loc[a_heap | b_heap | c_pouch, "kg_per_unit"].isna().all()
        assert (kgf_optB_w2.loc[kg_rows, "KgFactorSource"] == "metric").all()
        assert np.allclose(kgf_optB_w2.loc[kg_rows, "kg_per_unit"], 1.0)
        assert sum(kgf_optB_w2.attrs["kg_factor_sources"].values()) == len(w2)

        # One row with its own zero-withheld key still has an item factor.
        for result in (kgf_optA_w2, kgf_optB_w2):
            item = result["KgFactorSource"].isin(["item_unit", "item_unit_tight"])
            spread = result.attrs["kg_factor_wave_spread"]
            assert spread["rows_served_by_item_rung"] == int(item.sum())
            assert spread["rows_single_wave"] == int(item.sum())

        # End-to-end helpers agree with manual expectations
        decomp = decompose_wave_impact(df, target_wave="2018-19")
        assert decomp["summary"]["exact_single_wave_parity_all_columns"] is True
        assert decomp["summary"]["rung_changed_rows"] == 8  # ItemB/Heap rows

        cmp = compare_serving_options(df, target_wave="2021-22", donor_wave="2018-19")
        pc = cmp["policy_comparison"]
        assert int(pc.loc["baseline", "pos_converted_rows"]) == 56
        assert int(pc.loc["option_a", "pos_converted_rows"]) == 48
        assert int(pc.loc["option_a", "pos_none_rows"]) == 8
        assert int(pc.loc["option_b", "pos_converted_rows"]) == 28  # Kg rows only
        assert int(pc.loc["option_b", "pos_none_rows"]) == 28

    @pytest.mark.parametrize("policy", ["option_a", "option_b"])
    def test_final_pool_counts_after_restoring_and_withholding(self, policy):
        df = _synthetic_two_wave_food().reset_index()
        # Older sized reports provide the pool for both unsized item and unit rows.
        df.loc[(df.t == "2018-19") & (df.u == "Heap"), "u"] = "Heap (Pequeno)"
        df["Quantity_kg"] = np.nan
        flagged = (df.t == "2021-22") & (df.u == "Heap") & (df.j == "ItemA")
        df.loc[df.index[flagged][0], "Quantity_kg"] = 4.0
        df = df.set_index(["i", "t", "v", "j", "u", "s"])
        out = food_kg_factors_excluding_derivation_keys(
            df, policy=policy, serve_waves=iter(["2021-22"]),
            exclude_derivation_keys=[ROUNDED_DERIVATION_KEY, ZERO_WITHHELD_DERIVATION_KEY],
        )
        fit = out.attrs["kg_factor_before_serving_policy"]
        assert fit["kg_factor_size_pool"]["rows_served"] == 21
        assert "kg_factor_evidence" in fit and "kg_factor_evidence" not in out.attrs
        assert out.attrs["kg_factor_sources"]["survey_kg"] == 1
        a = policy == "option_a"
        assert out.attrs["kg_factor_size_pool"] == {
            "rows_served": 20 if a else 0,
            "served_by_item_rung": 10 if a else 0,
            "served_by_unit_rung": 10 if a else 0,
            "labels": ["Heap"] if a else [],
        }
        assert out.attrs["kg_factor_wave_spread"]["rows_served_by_item_rung"] == (10 if a else 0)
        assert not out.loc[out["KgFactorSource"].isin(["survey_kg", "none"]), "kg_size_pooled"].any()

    def test_survey_kg_preserved_on_flagged_row_without_voting_in_evidence(self, monkeypatch):
        """A flagged row carrying direct Quantity_kg keeps survey_kg on itself
        under both Option A and Option B while not anchoring other rows."""
        df = _synthetic_two_wave_food().copy()
        df["Quantity_kg"] = np.nan
        # Give one wave-2 NewPouch row a direct survey_kg = 4.0 kg (Quantity = 2.0 -> 2.0 kg/unit)
        idx_mask = (
            (df.index.get_level_values("t") == "2021-22")
            & (df.index.get_level_values("u") == "NewPouch")
        )
        first_pos = int(np.flatnonzero(idx_mask)[0])
        df.iloc[first_pos, df.columns.get_loc("Quantity_kg")] = 4.0
        df.iloc[0, df.columns.get_loc("Quantity_kg")] = 2.0
        fit = T.food_kg_factors

        def check_evidence(evidence, **kwargs):
            # A blank price on its own also removes this vote. Check that
            # the total itself is hidden only on the excluded report.
            assert pd.isna(evidence.Quantity_kg.iloc[first_pos])
            assert pd.isna(evidence.Expenditure.iloc[first_pos])
            assert evidence.Quantity_kg.iloc[0] == 2
            assert evidence.Expenditure.iloc[0] == 200
            return fit(evidence, **kwargs)

        monkeypatch.setattr(T, "food_kg_factors", check_evidence)

        for pol in ("option_a", "option_b"):
            kgf = food_kg_factors_excluding_derivation_keys(
                df,
                exclude_derivation_keys={ROUNDED_DERIVATION_KEY},
                policy=pol,
                serve_waves=["2021-22"],
            )
            w2 = df.xs("2021-22", level="t", drop_level=False)
            pouch_pos = np.flatnonzero(w2.index.get_level_values("u") == "NewPouch")
            assert kgf["KgFactorSource"].iloc[pouch_pos[0]] == "survey_kg"
            assert kgf["kg_per_unit"].iloc[pouch_pos[0]] == pytest.approx(2.0)
            # Other NewPouch rows remain none (the flagged row did not vote)
            assert (kgf["KgFactorSource"].iloc[pouch_pos[1:]] == "none").all()


class TestServingInputs:
    @pytest.mark.parametrize("both_keys", [False, True])
    @pytest.mark.parametrize("declarations, expected", [
        ((), [56, 48, 28]),
        ((("ItemA", "Heap"),), [46, 38, 28]),
    ])
    def test_one_shot_inputs_reach_every_fit(self, both_keys, declarations, expected):
        df = _synthetic_two_wave_food()
        keys = (ROUNDED_DERIVATION_KEY,)
        if both_keys:
            keys += (ZERO_WITHHELD_DERIVATION_KEY,)
        ref = compare_serving_options(df, exclude_derivation_keys=keys, no_kg=declarations)
        got = compare_serving_options(
            df, exclude_derivation_keys=iter(keys), no_kg=iter(declarations)
        )
        pc = got["policy_comparison"]
        assert pc.pos_converted_rows.tolist() == expected
        assert pc.rounded_key_rows.tolist() == [56] * 3
        assert pc.withheld_key_rows.tolist() == [1] * 3
        pd.testing.assert_frame_equal(pc, ref["policy_comparison"])
        all_keys = got["option_b_withhold_all_wave_sources"]
        assert all_keys == ref["option_b_withhold_all_wave_sources"]
        assert all_keys["none"] == 29
        assert all_keys["metric"] == 28
        assert pc.loc["option_b", "all_none_rows"] == (29 if both_keys or declarations else 28)

    def test_country_defaults_apply_with_a_frame_and_declarations_survive_both_waves(self):
        df = _synthetic_two_wave_food()

        class Rules:
            name = "Guinea-Bissau"

            def food_acquired(self):
                from lsms_library.country import DegradedCacheWarning

                warnings.warn(DegradedCacheWarning(
                    "invented warning text", country=self.name, table="food_acquired"
                ))
                return df

            def _unit_kg_factors(self):
                return {"newpouch": 1.75}

            def _no_kg_factor_cells(self):
                return iter([("ItemA", "Heap")])

        res = audit_guinea_bissau_rounded_kg_evidence(Rules(), fa=df)
        older = res["wave_2018_19"]["summary"]
        for arm in ("baseline", "excluded"):
            assert older[f"kg_factor_sources_{arm}"]["none"] == 11
        assert older["exact_single_wave_parity_all_columns"]
        pc = res["wave_2021_22"]["policy_comparison"]
        assert pc.pos_converted_rows.tolist() == [46, 46, 36]
        assert pc.pos_metric_rows.tolist() == [36] * 3
        explicit = audit_guinea_bissau_rounded_kg_evidence(Rules(), unit_kg={}, no_kg=())
        assert explicit["load_warning_counts"] == {"DegradedCacheWarning": 1}
        assert explicit["wave_2021_22"]["policy_comparison"].pos_converted_rows.tolist() == [
            56, 48, 28
        ]

    @pytest.mark.parametrize("kwargs", [
        {"donor_wave": "absent"},
        {"donor_wave": "2021-22"},
        {"target_wave": "2018-19", "donor_wave": "2021-22"},
        {"exclude_derivation_keys": ()},
        {"exclude_derivation_keys": (_SEVEN_DAY_KEY,)},
        {"exclude_derivation_keys": (ROUNDED_DERIVATION_KEY, _SEVEN_DAY_KEY)},
    ])
    def test_donor_is_the_only_eligible_wave(self, kwargs):
        with pytest.raises(ValueError):
            compare_serving_options(_synthetic_two_wave_food(), **kwargs)

    @pytest.mark.parametrize("fault", [
        "extra wave", "absent donor", "missing labels", "other country",
        "no priced donor", "unflagged", "overlapping keys", "donor flagged",
        "zero rounded", "missing rounded", "withheld quantity", "withheld spend",
        "withheld mass",
    ])
    def test_invalid_evidence_is_refused(self, fault):
        df = _synthetic_two_wave_food()
        flat = df.reset_index()
        old = flat.t == "2018-19"
        pos = flat.index[~old & flat.Quantity.notna()][0]
        held = flat.index[~old & flat.Quantity.isna()][0]
        if fault == "extra wave":
            flat = pd.concat([flat, flat[old].assign(t="2015-16")])
        elif fault == "absent donor":
            flat = flat[~old]
        elif fault == "missing labels":
            flat = flat.drop(columns="Derivation")
        elif fault == "other country":
            flat["country"] = "Fiction"
        elif fault == "no priced donor":
            flat.loc[old, "Expenditure"] = np.nan
        elif fault == "unflagged":
            flat.loc[pos, "Derivation"] = pd.NA
        elif fault == "overlapping keys":
            flat.loc[pos, "Derivation"] += "+" + ZERO_WITHHELD_DERIVATION_KEY
        elif fault == "donor flagged":
            flat.loc[old, "Derivation"] = ROUNDED_DERIVATION_KEY
        elif fault in {"zero rounded", "missing rounded"}:
            flat.loc[pos, "Quantity"] = 0 if fault == "zero rounded" else np.nan
        else:
            field = {"withheld quantity": "Quantity", "withheld spend": "Expenditure",
                     "withheld mass": "Quantity_kg"}[fault]
            flat.loc[held, field] = 1.0
        broken = flat.set_index(list(df.index.names))
        for fn in (compare_serving_options, decompose_wave_impact):
            with pytest.raises(ValueError):
                fn(broken)

    def test_country_boundaries_and_positional_alignment(self):
        df = _synthetic_two_wave_food()
        factors = T.food_kg_factors(df)
        for bad in (factors.iloc[::-1], factors.iloc[:-1], factors.rename_axis(index={"u": "x"})):
            with pytest.raises(ValueError, match="index"):
                derive_food_quantities_and_prices(df, bad)
        multi = pd.concat([df, df], keys=["X", "Y"], names=["country"])
        for pooled in (multi, multi.reset_index("country")):
            for fn in (compare_serving_options, decompose_wave_impact,
                       food_kg_factors_excluding_derivation_keys):
                with pytest.raises(ValueError, match="countries"):
                    fn(pooled)
            with pytest.raises(ValueError, match="countries"):
                derive_food_quantities_and_prices(pooled, T.food_kg_factors(pooled))

        single = df.assign(country="Guinea-Bissau").set_index("country", append=True)
        assert compare_serving_options(single)["policy_comparison"].pos_converted_rows.tolist() == [
            56, 48, 28
        ]
        with pytest.raises(ValueError, match="country"):
            compare_serving_options(single.assign(country="Fiction"))
        df.attrs["country"] = "Fiction"
        with pytest.raises(ValueError, match="Guinea-Bissau"):
            compare_serving_options(df)

    def test_presence_in_older_vocabulary_does_not_prove_a_donor(self):
        df = _synthetic_two_wave_food()
        flat = df.reset_index()
        flat.loc[flat.s == "produced", "u"] = " newPOUCH "
        res = compare_serving_options(flat.set_index(list(df.index.names)))
        assert res["priced_evidence_by_wave"] == {
            "baseline": {"2018-19": 28, "2021-22": 56},
            "option_a": {"2018-19": 28, "2021-22": 0},
            "option_b": {"2018-19": 28, "2021-22": 0},
        }
        lost = res["option_a_dropped_units"].loc["NewPouch"]
        assert lost["in_donor_wave"]
        assert lost["newly_unconverted_positive_rows"] == 8

    def test_baseline_gap_is_not_a_newly_lost_item(self):
        flat = _synthetic_two_wave_food().reset_index()
        # No metric reports or permitted inferences for ItemC in either fit.
        flat = flat[~((flat.j == "ItemC") & (flat.u == "Kg"))]
        df = flat.set_index(["i", "t", "v", "j", "u", "s"])
        res = compare_serving_options(df, no_kg=iter([("ItemC", "NewPouch")]))
        assert res["option_a_lost_items"].empty
        gap = res["option_a_dropped_units"].loc["NewPouch"]
        assert gap.positive_rows == 8 and gap.newly_unconverted_positive_rows == 0


def _assert_impact_reconciles(result):
    """Check both axes against the independently grouped output totals."""
    summary = result["summary"]
    for table in (result["by_item_unit"], result["rung_transitions"]):
        for metric, prefix, total in (("kg", "fq", "total_kg"), ("price_sum", "fp", "price_sum")):
            for side in ("baseline", "excluded"):
                assert table[f"{metric}_{side}"].sum() == pytest.approx(
                    summary[f"{prefix}_{side}_{total}"], rel=1e-12
                )
            delta = table[f"delta_{metric}"]
            reconciles = np.allclose(
                delta, table[f"{metric}_excluded"] - table[f"{metric}_baseline"],
                rtol=1e-12, atol=1e-8,
            )
            assert reconciles
            parts = [table[f"delta_{metric}_{kind}"] for kind in ("matched", "lost", "gained")]
            reconciles = np.allclose(delta, sum(parts), rtol=1e-12, atol=1e-8)
            assert reconciles
            assert delta.sum() == pytest.approx(
                summary[f"{prefix}_delta_{metric}_excl_minus_base"], rel=1e-12, abs=1e-8
            )
        assert table.priced_rows.sum() == summary["fp_baseline_rows"]


class TestImpactAttribution:
    def test_infinite_reported_total_cannot_produce_a_finite_change(self):
        df = _synthetic_two_wave_food()
        df["Quantity_kg"] = np.nan
        df.iloc[0, df.columns.get_loc("Quantity_kg")] = np.inf
        with pytest.raises(ValueError, match="infinite mass"):
            decompose_wave_impact(df)

    def test_mixed_cell_sources_and_ambiguous_visit_prices(self):
        df = _synthetic_two_wave_food()
        flat = df.reset_index()
        pos = flat.index[flat.u == "NewPouch"][0]
        flat.loc[pos, "Quantity_kg"] = 4.0
        food = flat.set_index(list(df.index.names))
        impact = decompose_wave_impact(food, target_wave="2021-22")
        cell = impact["by_item_unit"].loc[("ItemC", "NewPouch")]
        assert cell.source_baseline == cell.source_excluded == "mixed"
        assert pd.isna(cell.factor_baseline) and pd.isna(cell.factor_excluded)
        assert cell.kg_excluded == 4
        assert cell.delta_kg_lost == -7
        _assert_impact_reconciles(impact)
        transitions = compare_serving_options(food)["target_only_cell_transitions"]
        assert transitions.loc["mixed", "mixed"] == 1

        # A repeat visit lacks the first visit's own weight. Their common
        # price median has no single source transition to which it belongs.
        repeat = flat.loc[[pos]].assign(visit=2, Quantity_kg=np.nan)
        food = pd.concat([flat.assign(visit=1), repeat]).set_index([*df.index.names, "visit"])
        with pytest.raises(ValueError, match="grouped price"):
            decompose_wave_impact(food, target_wave="2021-22")

    @pytest.mark.parametrize("nonpurchase", [False, True])
    def test_lost_support_and_priced_exclusion_counts(self, nonpurchase):
        df = _synthetic_two_wave_food()
        if nonpurchase:
            flat = df.reset_index()
            flat.loc[flat.j == "ItemC", "s"] = "produced"
            df = flat.set_index(list(df.index.names))
        res = decompose_wave_impact(df, target_wave="2021-22")
        lost = res["by_item_unit"].loc[("ItemC", "NewPouch")]
        source = "item_unit_nonpurchase" if nonpurchase else "item_unit"
        assert (lost.source_baseline, lost.source_excluded) == (source, "none")
        assert lost.delta_kg == lost.delta_kg_lost == -8
        assert lost.delta_price_sum == lost.delta_price_sum_lost == -800
        assert lost.delta_kg_matched == lost.delta_price_sum_matched == 0
        assert res["rung_transitions"].loc[(source, "none", True), "delta_kg"] == -8
        assert ("ItemC", "NewPouch") in res["top_price_cells"].index
        evidence = res["summary"]["kg_factor_derivation_exclusion"]
        assert evidence["priced_purchase_rows_excluded"] == (40 if nonpurchase else 56)
        assert evidence["priced_nonpurchase_rows_excluded"] == (16 if nonpurchase else 0)
        _assert_impact_reconciles(res)

    def test_removing_a_purchase_unblocks_nonpurchase_support(self):
        df = _synthetic_two_wave_food()
        # A purchase with no kg reference blocks the older self-valued fallback.
        rows = [
            (f"x{n}", "2018-19", "v1", "ItemD", unit, "produced", 2.0, spend, pd.NA)
            for n in range(6) for unit, spend in [("Kg", 200.0), ("Box", 100.0)]
        ]
        rows.append(("new", "2021-22", "v1", "ItemD", "Box", "purchased",
                     2.0, 100.0, ROUNDED_DERIVATION_KEY))
        extra = pd.DataFrame(rows, columns=[*df.index.names, *df.columns])
        res = decompose_wave_impact(pd.concat([df, extra.set_index(list(df.index.names))]))
        gain = res["by_item_unit"].loc[("ItemD", "Box")]
        assert (gain.source_baseline, gain.source_excluded) == ("none", "item_unit_nonpurchase")
        assert gain.delta_kg == gain.delta_kg_gained == 6
        assert gain.delta_price_sum == gain.delta_price_sum_gained == 600
        _assert_impact_reconciles(res)

    def test_mass_comes_from_totals_and_prices_are_visit_medians(self):
        df = _synthetic_two_wave_food()
        # Two reports of the same native unit, each with only a direct mass.
        extra = pd.DataFrame([
            ("x", "2018-19", "v1", "ItemD", "Box", "produced", np.nan, e, pd.NA, kg, visit)
            for visit, kg, e in [(1, 3.0, 90.0), (2, 4.0, 200.0)]
        ], columns=[*df.index.names, *df.columns, "Quantity_kg", "visit"])
        food = pd.concat([df.reset_index().assign(visit=1), extra]).set_index(
            [*df.index.names, "visit"]
        )
        res = decompose_wave_impact(food)
        direct = res["by_item_unit"].loc[("ItemD", "Box")]
        assert direct.kg_baseline == direct.kg_excluded == 7
        assert direct.price_sum_baseline == direct.price_sum_excluded == 40
        assert direct.priced_rows == 1
        _assert_impact_reconciles(res)


class TestScreenedServing:
    def test_same_iterator_supplied_to_both_masks(self):
        df = _synthetic_two_wave_food()
        keys = iter([ROUNDED_DERIVATION_KEY])
        out = food_kg_factors_excluding_derivation_keys(
            df, policy="option_b", exclude_derivation_keys=keys, withhold_derivation_keys=keys,
            serve_waves=iter(["2021-22"]),
        )
        assert out.attrs["kg_factor_sources"]["none"] == 28
        assert out.attrs["kg_factor_derivation_exclusion"]["served_rows_withheld_inferred"] == 20

    def test_ambiguous_metric_provenance_is_refused(self):
        key = next(k for k in T._METRIC_PURCHASE_KEYS if k.endswith("::w3-metric-unit"))
        df = _synthetic_two_wave_food().assign(
            Quantity_kg=2.0, Derivation=key + "|" + _SEVEN_DAY_KEY
        )
        with pytest.raises(ValueError, match="canonical"):
            food_kg_factors_excluding_derivation_keys(df, exclude_derivation_keys=(key,))
        with pytest.raises(ValueError, match="Derivation"):
            food_kg_factors_excluding_derivation_keys(
                df.drop(columns="Derivation"), exclude_derivation_keys=(key,)
            )

    @pytest.mark.parametrize("policy", ["option_a", "option_b"])
    @pytest.mark.parametrize("volume_as_mass", [False, True])
    def test_registered_litre_copy_and_genuine_weight(self, policy, volume_as_mass):
        # Use the framework's registered #2444 marker with entirely invented rows.
        key = next(k for k in T._METRIC_PURCHASE_KEYS if k.endswith("::w3-metric-unit"))
        other = "Fiction::food_acquired::extra"
        df = pd.DataFrame({
            "t": "2021-22", "i": ["a", "b", "c"], "j": "Item", "u": "Litre",
            "s": "purchased", "Quantity": 2.0, "Expenditure": [200.0, 200.0, 400.0],
            "Quantity_kg": [2.0, 2.0, 4.0],
            "Derivation": [key + "+" + other, other + "+" + key, other],
        }).set_index(["t", "i", "j", "u", "s"])
        original = df.copy()
        out = food_kg_factors_excluding_derivation_keys(
            df, policy=policy, exclude_derivation_keys=(key,), volume_as_mass=volume_as_mass
        )
        assert out.KgFactorSource.tolist() == ["metric" if volume_as_mass else "none"] * 2 + [
            "survey_kg"
        ]
        assert out.kg_survey.isna().tolist() == [True, True, False]
        assert out.kg_per_unit.iloc[-1] == 2.0
        fq, fp = derive_food_quantities_and_prices(df, out)
        assert fq.xs("kg", level="u").Quantity.sum() == (8 if volume_as_mass else 4)
        assert len(fp) == (3 if volume_as_mass else 1)
        if not volume_as_mass:
            assert out.kg_per_unit.iloc[:2].isna().all()
            assert fq.xs("Litre", level="u").Quantity.sum() == 4
        pd.testing.assert_frame_equal(df, original)

    @pytest.mark.parametrize("exclude", [(), (ROUNDED_DERIVATION_KEY,)])
    def test_option_b_keeps_direct_total_without_inferred_quotient(self, exclude):
        df = _synthetic_two_wave_food()
        flat = df.reset_index()
        rows = flat.index[(flat.t == "2021-22") & (flat.u == "Heap") & (flat.j == "ItemA")][:2]
        flat.loc[rows, "Quantity"] = [np.nan, 0.0]
        flat.loc[rows, "Quantity_kg"] = 4.0
        df = flat.set_index(list(df.index.names))
        out = food_kg_factors_excluding_derivation_keys(
            df, policy="option_b", exclude_derivation_keys=exclude,
            withhold_derivation_keys=iter([ROUNDED_DERIVATION_KEY])
        )
        assert out.KgFactorSource.iloc[rows].eq("survey_kg").all()
        assert out.kg_per_unit.iloc[rows].isna().all()
        assert T._apply_kg_conversion(df, out.kg_per_unit).Quantity_kg.iloc[rows].sum() == 8
        counts = out.attrs["kg_factor_derivation_exclusion"]
        assert counts["served_rows_withheld_inferred"] == (20 if exclude else 28)
        assert counts["rows_flagged_in_evidence"] == (56 if exclude else 0)
        if not exclude:
            before = out.attrs["kg_factor_before_serving_policy"]["kg_factor_wave_spread"]
            assert before["rows_over_threshold"] == 20
            assert out.attrs["kg_factor_wave_spread"]["rows_over_threshold"] == 12


class TestZeroHashCoupling:
    def test_no_runtime_module_imports_audit_module_ast(self):
        pkg_root = Path(__file__).resolve().parents[1] / "lsms_library"
        offenders = []
        for py in pkg_root.rglob("*.py"):
            if py.name == f"{_AUDIT_MOD}.py":
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if _AUDIT_MOD in alias.name:
                            offenders.append(str(py))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    names = [a.name for a in node.names]
                    if _AUDIT_MOD in mod or _AUDIT_MOD in names:
                        offenders.append(str(py))
        assert offenders == []

    def test_build_transforms_closure_and_hashes_unmodified(self, fresh_process_fingerprints):
        for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
            parts = _build_registry._closure_parts(fn, set())
            assert len(parts) > 0, name
            assert not any(_AUDIT_MOD in p for p in parts), name

        fp1 = _build_registry.build_transforms_fingerprint()
        fp2 = _build_registry.build_transforms_fingerprint()
        assert _HEX64.match(fp1) and fp1 == fp2

        gnb = Country("Guinea-Bissau", preload_panel_ids=False)
        h1 = gnb._table_cache_hash("food_acquired", gnb.waves)
        h2 = gnb._table_cache_hash("food_acquired", gnb.waves)
        assert _HEX64.match(h1) and h1 == h2
        wave_keys = {}
        for wave in gnb.waves:
            wh1 = gnb[wave]._input_hash("food_acquired")
            wh2 = gnb[wave]._input_hash("food_acquired")
            assert _HEX64.match(wh1) and wh1 == wh2
            wave_keys[wave] = wh1

        # Same-revision check of default, country and wave keys in a clean child.
        code = (
            "import sys\n"
            "import lsms_library as ll\n"
            "from lsms_library import Country\n"
            "from lsms_library._build_registry import build_transforms_fingerprint\n"
            f"assert 'lsms_library.{_AUDIT_MOD}' not in sys.modules\n"
            "fp = build_transforms_fingerprint()\n"
            f"assert fp == {fp1!r}\n"
            "c = Country('Guinea-Bissau', preload_panel_ids=False)\n"
            "h = c._table_cache_hash('food_acquired', c.waves)\n"
            f"assert h == {h1!r}\n"
            "wave_keys = {w: c[w]._input_hash('food_acquired') for w in c.waves}\n"
            f"assert wave_keys == {wave_keys!r}\n"
            f"assert 'lsms_library.{_AUDIT_MOD}' not in sys.modules\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr


class _HeldAudit:
    """Only aggregates leave the loader. Keep them out of pytest fixture reprs."""

    def __init__(self):
        c = Country("Guinea-Bissau", preload_panel_ids=False)
        with warnings.catch_warnings(record=True) as caught:
            fa = c.food_acquired()
        self.load_warnings = {w.category.__name__ for w in caught}
        self.counts = {}
        self.priced = {}
        for wave in c.waves:
            food = fa.xs(wave, level="t", drop_level=False)
            rounded = derivation_key_mask(food, ROUNDED_DERIVATION_KEY)
            withheld = derivation_key_mask(food, ZERO_WITHHELD_DERIVATION_KEY)
            self.counts[wave] = (
                len(food), int(rounded.sum()), int(withheld.sum()), bool((rounded ^ withheld).all())
            )
            self.priced[wave] = int(T._priced_rows(food).sum())
        self.result = audit_guinea_bissau_rounded_kg_evidence(c, fa=fa)
        self.newer_impact = decompose_wave_impact(
            fa, target_wave="2021-22", unit_kg=c._unit_kg_factors(), no_kg=c._no_kg_factor_cells()
        )


@pytest.mark.requires_s3
class TestGuineaBissauHeldData:
    @pytest.fixture(scope="class")
    def gnb_audit(self):
        return _HeldAudit()

    def test_derivation_key_presence_on_2021_22_and_absence_on_2018_19(
        self, gnb_audit, record_property
    ):
        assert "DegradedCacheWarning" not in gnb_audit.load_warnings
        assert gnb_audit.counts == {
            "2018-19": (126925, 0, 0, False),
            "2021-22": (133329, 129384, 3945, True),
        }
        votes = gnb_audit.result["wave_2021_22"]["priced_evidence_by_wave"]
        assert gnb_audit.priced == {"2018-19": 77155, "2021-22": 80647}
        for wave, count in gnb_audit.priced.items():
            record_property(f"priced_reports.{wave}", count)
        assert votes["baseline"] == gnb_audit.priced
        assert votes["option_a"] == votes["option_b"] == {
            "2018-19": gnb_audit.priced["2018-19"], "2021-22": 0,
        }
        summary = gnb_audit.result["wave_2018_19"]["summary"]
        exclusions = summary["kg_factor_derivation_exclusion"]
        assert exclusions["priced_purchase_rows_excluded"] == 80647
        assert exclusions["priced_nonpurchase_rows_excluded"] == 0
        assert summary["kg_factor_evidence_baseline"]["priced_rows_read"] == 77155 + 80647
        assert summary["kg_factor_evidence_excluded"]["priced_rows_read"] == 77155

    def test_2018_19_single_wave_parity_and_decomposition(self, gnb_audit, record_property):
        w18 = gnb_audit.result["wave_2018_19"]
        s = w18["summary"]
        _assert_impact_reconciles(w18)

        # Numeric parity uses rtol=1e-12 and atol=1e-15. Source labels match exactly.
        assert s["exact_single_wave_parity_kg_per_unit"] is True
        assert s["exact_single_wave_parity_source"] is True
        assert s["exact_single_wave_parity_all_columns"] is True

        # Check the GH #1725 / Guinea-Bissau CONTENTS.org figures.
        assert s["fq_baseline_rows"] == 126925
        assert s["fq_excluded_rows"] == 126925
        assert s["fq_changed_rows"] == 39916
        assert s["fq_baseline_total_kg"] == pytest.approx(236031.0452150702, rel=1e-9)
        assert s["fq_excluded_total_kg"] == pytest.approx(226906.8794197702, rel=1e-9)

        assert s["fp_baseline_rows"] == 77155
        assert s["fp_excluded_rows"] == 77155
        assert s["fp_changed_rows"] == 22573
        assert s["fp_baseline_price_sum"] == pytest.approx(58141087.553888194, rel=1e-9)
        assert s["fp_excluded_price_sum"] == pytest.approx(64909901.59393148, rel=1e-9)

        # Rung partition and transitions
        assert s["rung_changed_rows"] == 2638
        assert s["kg_factor_sources_baseline"] == {
            "survey_kg": 0,
            "metric": 12974,
            "item_unit": 46975,
            "item_unit_tight": 3469,
            "item_unit_nonpurchase": 0,
            "unit": 63503,
            "unit_nonpurchase": 0,
            "none": 4,
        }
        assert s["kg_factor_sources_excluded"] == {
            "survey_kg": 0,
            "metric": 12974,
            "item_unit": 45574,
            "item_unit_tight": 2232,
            "item_unit_nonpurchase": 0,
            "unit": 66141,
            "unit_nonpurchase": 0,
            "none": 4,
        }

        rt = w18["rung_transitions"]
        assert int(rt.loc[("item_unit", "unit", True), "rows"]) == 1401
        assert int(rt.loc[("item_unit_tight", "unit", True), "rows"]) == 1237
        assert int(rt.loc[("item_unit", "item_unit", True), "rows"]) == 7618
        assert int(rt.loc[("unit", "unit", True), "rows"]) == 29660

        # Compare the historical estimates at the issue's reporting precision.
        item = rt.loc[("item_unit", "item_unit", True)]
        unit_kg = rt.xs("unit", level="source_baseline").delta_kg.sum()
        top_ten = w18["top_price_cells"].delta_price_sum.sum()
        share = 100 * top_ten / s["fp_delta_price_sum_excl_minus_base"]
        assert item.n_waves_baseline_2_rows == 7618
        assert item.median_baseline_item_wave_spread == pytest.approx(2.0)
        assert round(unit_kg) == -6348
        assert round(share) == 86
        record_property("older.changed_two_wave_item_rows", int(item.n_waves_baseline_2_rows))
        record_property("older.median_item_spread", float(item.median_baseline_item_wave_spread))
        record_property("older.unit_delta_kg", float(unit_kg))
        record_property("older.top_ten_price_share_pct", float(share))

        # Neither fit warns when serving the older wave alone.
        assert s["stated_vs_inferred_warnings_baseline"] == 0
        assert s["stated_vs_inferred_warnings_excluded"] == 0

        # Spotlight verifications: Sillure fumé, Monte sizes, Litro, Saco (25 Kg), Inteiro
        spot = w18["spotlight"]
        assert spot["sillure_fume"]["cells"] == 4
        assert spot["sillure_fume"]["rows"] == 1390
        assert spot["sillure_fume"]["priced_rows"] == 1164
        assert spot["sillure_fume"]["share_of_total_price_delta_pct"] == pytest.approx(
            61.282522, rel=1e-4
        )
        assert spot["monte_sizes_changed"]["cells"] == 99
        assert spot["monte_sizes_changed"]["rows"] == 20279
        assert spot["litro"]["rows"] == 5397
        assert spot["litro"]["changed_rows"] == 5397
        assert spot["litro"]["in_known_metric"] is False
        assert spot["saco_25_kg_rows_by_wave"] == {"2021-22": 2}
        assert spot["inteiro_rows_by_wave"] == {"2021-22": 28}

    def test_2021_22_lost_support_is_in_the_decomposition(self, gnb_audit, record_property):
        impact = gnb_audit.newer_impact
        _assert_impact_reconciles(impact)
        pc = gnb_audit.result["wave_2021_22"]["policy_comparison"]
        table = impact["rung_transitions"]
        assert round(table.delta_kg_lost.sum()) == -56659
        assert round(table.delta_price_sum_lost.sum()) == -7922058
        for metric, name in (("kg", "fq_total_kg"), ("price_sum", "fp_price_sum")):
            for part in ("matched", "lost", "gained"):
                field = f"delta_{metric}_{part}"
                record_property(f"newer.{field}", float(table[field].sum()))
            assert table[f"delta_{metric}_gained"].sum() == 0
            assert table[f"delta_{metric}"].sum() == pytest.approx(
                pc.loc["option_a", name] - pc.loc["baseline", name], rel=1e-12
            )

    def test_2021_22_option_a_vs_option_b_coverage_counts(self, gnb_audit):
        w21 = gnb_audit.result["wave_2021_22"]
        pc = w21["policy_comparison"]
        for prefix, denominator in (("pos", "positive_qty_rows"), ("all", "total_rows")):
            columns = [f"{prefix}_{layer}_rows" for layer in T.FOOD_KG_FACTOR_LAYERS]
            assert pc[columns].sum(axis=1).equals(pc[denominator])
        all_b = w21["option_b_withhold_all_wave_sources"]
        assert all_b["metric"] == pc.loc["option_b", "all_metric_rows"]
        assert all_b["none"] + all_b["metric"] == 133329
        assert pc.pos_metric_rows.tolist() == [11856] * 3

        # Baseline
        assert int(pc.loc["baseline", "total_rows"]) == 133329
        assert int(pc.loc["baseline", "rounded_key_rows"]) == 129384
        assert int(pc.loc["baseline", "withheld_key_rows"]) == 3945
        assert int(pc.loc["baseline", "pos_converted_rows"]) == 129384
        assert int(pc.loc["baseline", "fq_rows"]) == 129382
        assert int(pc.loc["baseline", "fq_kg_rows"]) == 129382
        assert int(pc.loc["baseline", "fq_native_carry_rows"]) == 0
        assert pc.loc["baseline", "fq_total_kg"] == pytest.approx(248609.5981507497, rel=1e-9)
        assert int(pc.loc["baseline", "fp_rows"]) == 80647
        assert int(pc.loc["baseline", "distinct_items_converted"]) == 176
        assert int(pc.loc["baseline", "distinct_items_total"]) == 176

        # Option A (2018-19-only evidence, serving clean donor factors to 2021-22)
        assert int(pc.loc["option_a", "pos_metric_rows"]) == 11856
        assert int(pc.loc["option_a", "pos_item_unit_rows"]) == 20243
        assert int(pc.loc["option_a", "pos_item_unit_tight_rows"]) == 2193
        assert int(pc.loc["option_a", "pos_unit_rows"]) == 65468
        assert int(pc.loc["option_a", "pos_none_rows"]) == 29624
        assert int(pc.loc["option_a", "pos_converted_rows"]) == 99760
        assert int(pc.loc["option_a", "all_none_rows"]) == 29850
        assert int(pc.loc["option_a", "fq_rows"]) == 129384
        assert int(pc.loc["option_a", "fq_kg_rows"]) == 99760
        assert int(pc.loc["option_a", "fq_native_carry_rows"]) == 29624
        assert pc.loc["option_a", "fq_total_kg"] == pytest.approx(179147.8610467861, rel=1e-8)
        assert int(pc.loc["option_a", "fp_rows"]) == 62744
        assert int(pc.loc["option_a", "distinct_items_converted"]) == 169
        dropped = w21["option_a_dropped_units"]
        assert len(dropped) == 26
        assert len(set(T._normalise_join_key(dropped.index))) == 26
        assert dropped.newly_unconverted_positive_rows.sum() == 29624
        assert int((dropped.newly_unconverted_positive_rows > 0).sum()) == 26
        assert int(dropped.in_donor_wave.sum()) == 0
        assert len(w21["option_a_lost_items"]) == 7

        # Option B (2018-19-only evidence AND withholding inferred factors on rounded-key rows)
        assert int(pc.loc["option_b", "pos_metric_rows"]) == 11856
        assert int(pc.loc["option_b", "pos_item_unit_rows"]) == 0
        assert int(pc.loc["option_b", "pos_item_unit_tight_rows"]) == 0
        assert int(pc.loc["option_b", "pos_unit_rows"]) == 0
        assert int(pc.loc["option_b", "pos_none_rows"]) == 117528
        assert int(pc.loc["option_b", "pos_converted_rows"]) == 11856
        assert int(pc.loc["option_b", "fq_rows"]) == 129384
        assert int(pc.loc["option_b", "fq_kg_rows"]) == 11856
        assert int(pc.loc["option_b", "fq_native_carry_rows"]) == 117528
        assert pc.loc["option_b", "fq_total_kg"] == pytest.approx(79508.0, rel=1e-9)
        assert int(pc.loc["option_b", "fp_rows"]) == 7155
        assert int(pc.loc["option_b", "distinct_items_converted"]) == 100

        # Check the labels and their positive-report coverage separately.
        mu = w21["metric_units"]
        assert set(mu.index) == {"Kg", "Saco (25 Kg)"}
        assert int(mu.loc["Kg", "positive_rows"]) == 11854
        assert int(mu.loc["Saco (25 Kg)", "positive_rows"]) == 2
        # Warning counts refer to the 2021-22 serving slice of each fit.
        assert int(pc.loc["baseline", "stated_vs_inferred_warnings"]) == 1
        assert int(pc.loc["option_a", "stated_vs_inferred_warnings"]) == 0
        assert int(pc.loc["option_b", "stated_vs_inferred_warnings"]) == 0

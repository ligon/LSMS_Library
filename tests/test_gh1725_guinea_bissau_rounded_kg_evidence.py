"""GH #1725 pre-ruling counterfactual tests for Guinea-Bissau 2021-22 rounded-key rows.

Covers:
1. Offline synthetic unit tests for ``exclude_derivation_keys`` under Option A
   (serving clean wave-1 donor factors to wave-2) and Option B (withholding
   inferred rungs on flagged rows while keeping direct ``metric`` / ``survey_kg``),
   including composite multi-token ``Derivation`` strings (``+``, ``|``, ``;``, ``,``).
2. AST, ``_BUILD_TRANSFORMS`` closure, and deterministic 64-hex zero-hash-coupling
   proofs verifying ``_guinea_bissau_rounded_kg_evidence_audit`` moves zero cache
   hashes.
3. ``@pytest.mark.requires_s3`` held-data tests on ``Country('Guinea-Bissau')``
   pinning exact ``2018-19`` single-wave parity, ``2021-22`` ``Derivation`` key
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


class TestSyntheticCounterfactuals:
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

    def test_survey_kg_preserved_on_flagged_row_without_voting_in_evidence(self):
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
        for wave in gnb.waves:
            wh1 = gnb[wave]._input_hash("food_acquired")
            wh2 = gnb[wave]._input_hash("food_acquired")
            assert _HEX64.match(wh1) and wh1 == wh2

        # Clean subprocess confirms runtime import never loads the audit module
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
            f"assert 'lsms_library.{_AUDIT_MOD}' not in sys.modules\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr


@pytest.mark.requires_s3
class TestGuineaBissauHeldData:
    @pytest.fixture(scope="class")
    def gnb_audit(self):
        c = Country("Guinea-Bissau", preload_panel_ids=False)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fa = c.food_acquired()
        res = audit_guinea_bissau_rounded_kg_evidence(
            c, fa=fa, unit_kg=c._unit_kg_factors(), no_kg=c._no_kg_factor_cells()
        )
        return fa, res

    def test_derivation_key_presence_on_2021_22_and_absence_on_2018_19(self, gnb_audit):
        fa, _ = gnb_audit
        fa18 = fa.xs("2018-19", level="t", drop_level=False)
        fa21 = fa.xs("2021-22", level="t", drop_level=False)
        assert len(fa18) == 126925
        assert len(fa21) == 133329

        assert int(derivation_key_mask(fa18, {ROUNDED_DERIVATION_KEY}).sum()) == 0
        assert int(derivation_key_mask(fa18, {ZERO_WITHHELD_DERIVATION_KEY}).sum()) == 0

        r21 = derivation_key_mask(fa21, {ROUNDED_DERIVATION_KEY})
        z21 = derivation_key_mask(fa21, {ZERO_WITHHELD_DERIVATION_KEY})
        assert int(r21.sum()) == 129384
        assert int(z21.sum()) == 3945
        assert bool((r21 ^ z21).all())

    def test_2018_19_exact_single_wave_parity_and_decomposition(self, gnb_audit):
        _, res = gnb_audit
        w18 = res["wave_2018_19"]
        s = w18["summary"]

        # Exact single-wave parity across all 13 columns of food_kg_factors
        assert s["exact_single_wave_parity_kg_per_unit"] is True
        assert s["exact_single_wave_parity_source"] is True
        assert s["exact_single_wave_parity_all_columns"] is True

        # Exact reconciliation against GH #1725 / Guinea-Bissau CONTENTS.org figures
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

        # Saco (25 Kg) exists only in 2021-22, so serve_waves=['2018-19'] emits 0
        # StatedVsInferredKgWarning in both baseline and excluded; the warning fires
        # on 2021-22 / all-waves baseline and disappears once rounded evidence is excluded.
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

    def test_2021_22_option_a_vs_option_b_coverage_counts(self, gnb_audit):
        _, res = gnb_audit
        w21 = res["wave_2021_22"]
        pc = w21["policy_comparison"]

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
        assert len(w21["option_a_dropped_units"]) == 26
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

        # Direct metric units in 2021-22 are Kg (13,735 rows) and Saco (25 Kg) (2 rows) — 0 Grama
        mu = w21["metric_units"]
        assert set(mu.index) == {"Kg", "Saco (25 Kg)"}
        assert int(mu.loc["Kg", "positive_rows"]) == 11854
        assert int(mu.loc["Saco (25 Kg)", "positive_rows"]) == 2
        # StatedVsInferredKgWarning on Saco (25 Kg) fires in 2021-22 baseline and clears under Option A/B
        assert int(pc.loc["baseline", "stated_vs_inferred_warnings"]) == 1
        assert int(pc.loc["option_a", "stated_vs_inferred_warnings"]) == 0
        assert int(pc.loc["option_b", "stated_vs_inferred_warnings"]) == 0

"""GH #1061: EthiopiaRHS 1994a Round-1 unit codes & 1994b/1995 high unit codes audit.

Two tiers:
1. Offline synthetic unit tests (``-m "not requires_s3"``):
   - SPSS ``RECODE`` crosswalk parsing (``Codeunit1unit1234.SPS`` / ``Codeunit1.SPS``).
   - Wave-specific unit-code collision classification (labelled collisions,
     unlabelled SPS collisions, ``40``/``41`` Menelik/Minilik shift, double-punch
     vs additive collapse, and code ``28`` vs ``86`` ``Gembo`` separation).
   - Row-by-row raw-vs-processed comparison (untouched, fully SPS-recoded,
     partially recoded, divergent, nothing to compare, unmatched rows).
   - Cross-wave code comparison and ``food_kg_factors`` /
     ``food_quantities_from_acquired(units='kgs')`` sensitivity.
   - No build path imports or registers the module.
2. Held-data L1 verification tests (``@pytest.mark.requires_s3``):
   - Pin all ``238`` raw/deduped (``236`` collapsed) ``1994a`` colliding rows
     (``82: 149, 40: 54, 76: 24, 86: 7, 85: 2, 80: 1, 81: 1``) plus the ``54``
     unlabelled SPS-colliding rows.
   - Pin the comparison of ``1994b``/``1995`` codes with ``1997`` (code counts,
     village profiles, item-specific ``ETB/unit`` price ratios, secondary unit
     columns, ``q36_2b`` variable label).  Pins of a comparison on selected codes,
     not a proof of the scheme.
   - Pin the sensitivity of ``food_kg_factors`` and ``food_quantities(units='kgs')``
     (``Big mada`` ``0.3333 -> 10.7143``, ``Gembo`` ``0.2662 -> 0.4324``).
"""
from __future__ import annotations

import ast
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _erhs_1994_unit_scheme_audit as audit


HEX64_RE = re.compile(r"^[0-9a-f]{64}$")


# ---------------------------------------------------------------------------
# Part A — Offline synthetic unit tests (no microdata)
# ---------------------------------------------------------------------------

class TestGH1061SpsRecodeParserSynthetic:
    def test_parses_codeunit1unit1234_and_codeunit1_syntax(self):
        sps_into = """
        COMPUTE unit1234 = q16_5d .
        EXECUTE .

        RECODE
          q16_5d (31=95) (32=51) (40=72) (41=100)
          (73=80) (82=79) (85=91) INTO unit1234 .
        EXECUTE .
        """
        parsed = audit.parse_sps_recode(sps_into)
        assert parsed["source_var"] == "q16_5d"
        assert parsed["target_var"] == "unit1234"
        assert parsed["n_pairs"] == 7
        assert parsed["mapping"] == {
            31: 95, 32: 51, 40: 72, 41: 100, 73: 80, 82: 79, 85: 91,
        }

        sps_inplace = """
        RECODE
          q16_5d  (1=2)  (2=4)  (8=24)  (9=31) .
        EXECUTE .
        """
        parsed2 = audit.parse_sps_recode(sps_inplace)
        assert parsed2["source_var"] == "q16_5d"
        assert parsed2["target_var"] == "q16_5d"
        assert parsed2["mapping"] == {1: 2, 2: 4, 8: 24, 9: 31}

    def test_rejects_missing_recode_empty_pairs_or_conflict(self):
        with pytest.raises(ValueError, match="No SPSS RECODE"):
            audit.parse_sps_recode("COMPUTE x = 1 .")
        with pytest.raises(ValueError, match="no \\(old=new\\) pairs"):
            audit.parse_sps_recode("RECODE q16_5d INTO unit1234 .")
        with pytest.raises(ValueError, match="Conflicting RECODE"):
            audit.parse_sps_recode("RECODE q16_5d (40=72) (40=100) INTO unit1234 .")

    @pytest.mark.parametrize("text", [
        # Two statements: pooling them, or reading the first only, would give a wrong map.
        "RECODE q16_5d (40=72) INTO unit1234 . RECODE q36_2b (40=100) INTO unit1234 .",
        "RECODE q16_5d (40=72) (ELSE=COPY) INTO unit1234 .",
        "RECODE q16_5d (40 THRU 45=72) (41=100) INTO unit1234 .",
        "RECODE q16_5d (SYSMIS=0) (40=72) INTO unit1234 .",
        "RECODE q16_5d q36_2b (40=72) .",
        "RECODE q16_5d (40=72.5) (41=100) INTO unit1234 .",
    ])
    def test_refuses_what_it_does_not_read(self, text):
        with pytest.raises(ValueError, match="single one|not understood"):
            audit.parse_sps_recode(text)


class TestGH1061UnitCodeCollisionSynthetic:
    def test_classifies_collisions_dedup_collapse_and_menelik_shift(self):
        raw = pd.DataFrame([
            # Code 82 (labelled WEKET -> Efigne collision): 2 repeat lines for same HH (collapse!)
            # plus 1 byte-identical double-punch (dedup!)
            (3, 1, 184, 2.0, 82, 0.20, np.nan, np.nan, np.nan, np.nan),
            (3, 1, 184, 2.0, 82, 0.20, np.nan, np.nan, np.nan, np.nan),  # exact double-punch
            (3, 1, 184, 3.0, 82, 0.30, np.nan, np.nan, np.nan, np.nan),  # distinct qty -> collapses
            # Code 40 (labelled MENELIK -> Big mada collision)
            (1, 2, 102, 1.0, 40, 1.25, np.nan, np.nan, np.nan, np.nan),
            # Code 73 (unlabelled in food1, SPS 73->80 Gebete/Buchu, harm_unit has Baldi)
            (14, 3, 188, 1.0, 73, 0.10, np.nan, np.nan, np.nan, np.nan),
            # Code 37 (unlabelled in food1, SPS 37->108, unlisted in harm_unit)
            (14, 4, 188, 1.0, 37, 0.50, np.nan, np.nan, np.nan, np.nan),
            # Code 31 (OTHER, unlisted)
            (8, 5, 186, 1.0, 31, 1.00, np.nan, np.nan, np.nan, np.nan),
            # Code 28 (shared Gembo) and Code 86 (labelled TCHIBIT -> Gembo collision)
            (5, 6, 161, 1.0, 28, 2.00, 2.0, 86, np.nan, np.nan),
        ], columns=[
            "q1c", "q5", "q36_1b", "q36_2a", "q36_2b", "q36_2c",
            "q36_3a", "q36_3b", "q36_4a", "q36_4b",
        ])
        raw_m, ded, coll = audit.melt_raw_erhs_food(
            raw, item_col="q36_1b", hh_col="q5",
            food_map={184: "Salt", 102: "Wheat", 188: "Tea", 186: "Spices", 161: "Tella"},
        )
        res = audit.audit_1994a_unit_codes(
            raw_m, ded, coll,
            food1_labels={28: "GEMBO", 31: "OTHER", 40: "MENELIK", 82: "WEKET", 86: "TCHIBIT"},
            food4_labels={
                28: "Gembo", 40: "Big mada", 72: "Sifir", 73: "Baldi",
                79: "Woket", 80: "Gebete/Buchu", 82: "Efigne", 86: "Gembo", 100: "Minilik",
            },
            sps_map={31: 95, 37: 108, 40: 72, 41: 100, 73: 80, 82: 79, 86: 110},
            harmonize_unit_map={
                28: "Gembo", 40: "Big mada", 73: "Baldi", 79: "Woket",
                80: "Gebete/Buchu", 82: "Efigne", 86: "Gembo", 100: "Minilik",
            },
        )
        lc = res["labelled_collisions"]
        assert lc["codes"] == [40, 82, 86]
        assert lc["raw_rows"] == 5       # 3 raw code-82 + 1 code-40 + 1 code-86
        assert lc["deduped_rows"] == 4   # 1 double-punch dropped on code-82
        assert lc["collapsed_rows"] == 3 # 2 distinct code-82 lines collapse to 1
        assert lc["by_code_deduped"] == {40: 1, 82: 2, 86: 1}
        assert lc["by_code_collapsed"] == {40: 1, 82: 1, 86: 1}

        ul = res["unlabelled_sps_collisions"]
        assert ul["codes"] == [73]
        assert ul["deduped_rows"] == 1
        assert res["by_status"]["unlabelled_sps_unlisted"]["codes"] == [37]
        assert res["by_status"]["r1_other_unlisted"]["codes"] == [31]
        assert res["by_status"]["core_1_30_shared"]["codes"] == [28]
        assert res["sps_40_41_discrepancy"]["has_menelik_shift"] is True

    def test_collision_status_follows_the_active_mapping(self):
        def status(code, served, food4="Efigne"):
            return audit._classify_1994a_code(code, "WEKET", food4, 79, served)

        assert status(82, "Efigne") == "labelled_collision"
        # A corrected mapping no longer collides, though 82 is on the known list.
        assert status(82, "Woket") == "labelled_remapped"
        assert status(82, "Efigne", food4=None) == "labelled_no_1997_label"

    def test_raw_rebuild_keeps_code_28_gembo_distinct_from_code_86_tchibit(self):
        raw = pd.DataFrame([
            (5, 1, 161, 1.0, 28, 2.0, np.nan, np.nan, np.nan, np.nan),
            (17, 2, 216, np.nan, np.nan, np.nan, 3.0, 86, np.nan, np.nan),
        ], columns=[
            "q1c", "q5", "q36_1b", "q36_2a", "q36_2b", "q36_2c",
            "q36_3a", "q36_3b", "q36_4a", "q36_4b",
        ])
        base_map = {28: "Gembo", 86: "Gembo"}
        cf_map = {28: "Gembo", 86: "Tchibit"}
        fmap = {161: "Tella", 216: "Kale (Gomen)"}

        w_base = audit.build_1994a_wave_from_raw(raw, unit_map=base_map, food_map=fmap)
        w_cf = audit.build_1994a_wave_from_raw(raw, unit_map=cf_map, food_map=fmap)
        assert sorted(w_base.index.get_level_values("u").tolist()) == ["Gembo", "Gembo"]
        assert sorted(w_cf.index.get_level_values("u").tolist()) == ["Gembo", "Tchibit"]


class TestGH1061RawVsProcessedRecodeSynthetic:
    def test_detects_untouched_sps_recoded_partial_and_divergent(self):
        sps = {32: 51, 34: 52, 39: 43, 82: 79}
        raw = pd.DataFrame([
            # Repeated key (q1c=6, hh=1, item=100) tests occurrence-stable alignment
            (6, 1, 100, 34, 1, np.nan),
            (6, 1, 100, 32, np.nan, 82),
            (5, 2, 101, 39, 1, np.nan),
        ], columns=["q1c", "hh", "item", "q36_2b", "q36_3b", "q36_4b"])

        # 1) Untouched Round-1 file
        res_u = audit.compare_raw_vs_processed_units(
            raw, raw.copy(), key_cols=("q1c", "hh", "item"), sps_map=sps
        )
        assert res_u["verdict"] == "untouched"
        assert res_u["n_matched_rows"] == 3
        assert res_u["n_sps_eligible_raw"] == 4
        assert res_u["n_sps_recoded"] == 0
        assert res_u["sps_recode_rate"] == pytest.approx(0.0)

        # 2) Fully SPS-recoded file
        recoded = raw.copy()
        for col in ("q36_2b", "q36_3b", "q36_4b"):
            recoded[col] = recoded[col].map(lambda x: sps.get(int(x), x) if pd.notna(x) else np.nan)
        res_r = audit.compare_raw_vs_processed_units(
            raw, recoded, key_cols=("q1c", "hh", "item"), sps_map=sps
        )
        assert res_r["verdict"] == "sps_recoded"
        assert res_r["n_sps_recoded"] == 4
        assert res_r["n_identical"] == 2  # the two code-1 entries
        assert res_r["n_other_diff"] == 0
        assert res_r["sps_recode_rate"] == pytest.approx(1.0)

        # 3) Partially recoded file
        partial = recoded.copy()
        partial.loc[0, "q36_2b"] = 34
        res_p = audit.compare_raw_vs_processed_units(
            raw, partial, key_cols=("q1c", "hh", "item"), sps_map=sps
        )
        assert res_p["verdict"] == "partially_recoded"
        assert res_p["n_sps_recoded"] == 3
        assert res_p["n_sps_eligible_unchanged"] == 1

        # 4) Divergent file
        div = raw.copy()
        div.loc[0, "q36_2b"] = 99
        res_d = audit.compare_raw_vs_processed_units(
            raw, div, key_cols=("q1c", "hh", "item"), sps_map=sps
        )
        assert res_d["verdict"] == "divergent"
        assert res_d["n_other_diff"] == 1
        assert res_u["complete"] and res_d["complete"]

    def test_no_comparable_pair_is_indeterminate_and_gaps_are_counted(self):
        keys = ("q1c", "hh", "item")
        cols = ["q1c", "hh", "item", "q36_2b", "q36_3b", "q36_4b"]
        raw = pd.DataFrame([(6, 1, 100, 34, np.nan, np.nan), (5, 2, 101, 1, np.nan, np.nan)], columns=cols)

        # Disjoint keys, then only a code the script leaves alone: neither shows "untouched".
        other = raw.assign(hh=[8, 9])
        res = audit.compare_raw_vs_processed_units(raw, other, key_cols=keys, sps_map={34: 52})
        assert res["verdict"] == "indeterminate" and not res["complete"]
        assert (res["n_matched_rows"], res["n_raw_only_rows"], res["n_processed_only_rows"]) == (0, 2, 2)
        res = audit.compare_raw_vs_processed_units(raw.iloc[[1]], raw.iloc[[1]], key_cols=keys, sps_map={34: 52})
        assert res["verdict"] == "indeterminate" and res["complete"]

        # A unit or a key lost on one side leaves the verdict on the rest, marked incomplete.
        lost = raw.copy()
        lost.loc[1, "q36_2b"] = np.nan
        res = audit.compare_raw_vs_processed_units(raw, lost, key_cols=keys, sps_map={34: 52})
        assert res["verdict"] == "untouched" and res["n_unit_raw_only"] == 1 and not res["complete"]
        res = audit.compare_raw_vs_processed_units(
            raw, raw.assign(hh=[1, np.nan]), key_cols=keys, sps_map={34: 52}
        )
        assert res["n_rows_without_key"] == 1 and res["n_raw_only_rows"] == 1 and not res["complete"]

        with pytest.raises(ValueError, match="non-integer"):
            audit.compare_raw_vs_processed_units(raw.assign(q36_2b=34.5), raw, key_cols=keys, sps_map={34: 52})

    def test_missing_columns_raise(self):
        df = pd.DataFrame({"q1c": [1], "hh": [1]})
        with pytest.raises(ValueError, match="missing columns"):
            audit.compare_raw_vs_processed_units(df, df, key_cols=("q1c", "hh"))


class TestGH1061UnifiedSchemeAndCounterfactualSynthetic:
    def test_price_and_fingerprint_audit_separates_r1_from_unified_waves(self):
        # Construct synthetic 4-wave data:
        # - 1994a uses R1 codes: 34 (PA6 Wheat @ 4 ETB), 40 (PA1 Wheat @ 1.5 ETB), 82 (PA3 Salt @ 0.1 ETB)
        # - 1994b/1995/1997 use unified codes: 52 (PA6 Wheat @ 4 ETB), 40 (PA16 Maize @ 50 ETB), 79 (PA3 Salt @ 0.1 ETB), 100 (PA1 Wheat @ 1.5 ETB)
        def _df(rows):
            return pd.DataFrame(rows, columns=["q1c", "hh", "item", "unit_code", "s", "qty", "exp", "unit_price"])

        w94a = _df([
            (6, 1, "Wheat", 1, "purchased", 1.0, 2.0, 2.0),
            (6, 2, "Wheat", 34, "purchased", 1.0, 4.0, 4.0),
            (1, 3, "Wheat", 40, "purchased", 1.0, 1.5, 1.5),
            (3, 4, "Salt", 82, "purchased", 1.0, 0.1, 0.1),
        ])
        w_uni = _df([
            (6, 1, "Wheat", 1, "purchased", 1.0, 2.0, 2.0),
            (6, 2, "Wheat", 52, "purchased", 1.0, 4.0, 4.0),
            (16, 3, "Maize", 40, "purchased", 1.0, 50.0, 50.0),
            (3, 4, "Salt", 79, "purchased", 1.0, 0.1, 0.1),
            (1, 5, "Wheat", 100, "purchased", 1.0, 1.5, 1.5),
        ])
        res = audit.audit_1994b_1995_unified_scheme(
            {"1994a": w94a, "1994b": w_uni, "1995": w_uni, "1997": w_uni},
            sps_map={34: 52, 40: 72, 41: 100, 82: 79},
        )
        assert res["code_distribution"]["1994a"]["n_r1_exclusive_32_39"] == 1
        assert res["code_distribution"]["1994a"]["n_unified_exclusive_high"] == 0
        assert res["code_distribution"]["1994b"]["n_r1_exclusive_32_39"] == 0
        assert res["code_distribution"]["1994b"]["n_unified_exclusive_high"] == 2
        assert res["price_compatibility_vs_1997"]["1994b"]["median_ratio"] == pytest.approx(1.0)
        assert res["price_compatibility_vs_1997"]["1994a"]["n_cells"] == 0
        assert res["price_compatibility_vs_1997"]["1994a_sps_recoded_with_40_to_100"]["n_cells"] == 3
        assert res["price_compatibility_vs_1997"]["1994a_sps_recoded_with_40_to_100"]["median_ratio"] == pytest.approx(1.0)
        assert res["code_40_comparison"]["1994a"]["median_price"] == pytest.approx(1.5)
        assert res["code_40_comparison"]["1994b"]["median_price"] == pytest.approx(50.0)

    def test_1994a_label_moves_big_mada_factor_in_later_waves(self):
        # Synthetic EthiopiaRHS frame shaped like the Big mada case:
        # 1994a Menelik (3 grain items @ 1.0 ETB for 1 unit => 0.5 kg/unit) is
        # labelled 'Big mada' alongside 1994b/1997 Big mada sacks
        # (Maize @ 20.0 ETB => 10.0 kg/unit, 3 priced rows per wave so each wave
        # relies on the cross-wave unit pool).
        # Metric kg baseline + shared-(t, i) households so the unit-level
        # fallback rung in conversion_to_kgs (grouped on [t, i]) fires cleanly,
        # as it does on the held data.
        rows = []
        # 1994a: 15 households buying both Wheat in kg (@ 2 ETB/kg) and
        # Menelik labelled 'Big mada' (@ 1.0 ETB => 0.5 kg/unit)
        for k in range(15):
            hh = f"1_m{k}"
            rows.append((hh, "1994a", "1", "Wheat", "kg", "purchased", 2.0, 4.0))
            rows.append((hh, "1994a", "1", "Wheat", "Big mada", "purchased", 1.0, 1.0))
        # 1994b & 1997: 3 households per wave buying Wheat in kg (@ 2 ETB/kg)
        # and Big mada Maize sacks (@ 20.0 ETB => 10.0 kg/unit), plus
        # 3 produced Maize rows per wave (below per-wave item_unit floor of 5,
        # so both waves rely on the cross-wave unit pool!)
        for wave in ("1994b", "1997"):
            for k in range(3):
                hh = f"16_b{k}"
                rows.append((hh, wave, "16", "Wheat", "kg", "purchased", 2.0, 4.0))
                rows.append((hh, wave, "16", "Maize", "Big mada", "purchased", 1.0, 20.0))
                rows.append((f"16_bo{k}", wave, "16", "Maize", "Big mada", "produced", 1.0, np.nan))

        fa_base = pd.DataFrame(
            rows, columns=["i", "t", "v", "j", "u", "s", "Quantity", "Expenditure"]
        ).set_index(["i", "t", "v", "j", "u", "s"])
        fa_base.attrs["country"] = "EthiopiaRHS"

        # Counterfactual: relabel only 1994a Big mada -> Minilik
        cf_rows = [
            (i, t, v, j, "Minilik" if (t == "1994a" and u == "Big mada") else u, s, q, e)
            for (i, t, v, j, u, s, q, e) in rows
        ]
        fa_cf = pd.DataFrame(
            cf_rows, columns=["i", "t", "v", "j", "u", "s", "Quantity", "Expenditure"]
        ).set_index(["i", "t", "v", "j", "u", "s"])
        fa_cf.attrs["country"] = "EthiopiaRHS"

        base_ev = audit.evaluate_food_downstream(fa_base)
        cf_ev = audit.evaluate_food_downstream(fa_cf)

        # In baseline, 1994a's Menelik rows drag Big mada's cross-wave factor down to 0.5 kg/unit!
        assert base_ev["unit_factors"]["Big mada"]["by_wave"]["1994b"]["median_kg_per_unit"] == pytest.approx(0.5)
        # With 1994a relabelled Minilik, Big mada gets the 10.0 kg/unit this frame was built with.
        assert cf_ev["unit_factors"]["Big mada"]["by_wave"]["1994b"]["median_kg_per_unit"] == pytest.approx(10.0)
        assert cf_ev["unit_factors"]["Minilik"]["by_wave"]["1994a"]["median_kg_per_unit"] == pytest.approx(0.5)
        assert cf_ev["fq_by_wave"]["1994b"]["kg_sum"] == pytest.approx(
            base_ev["fq_by_wave"]["1994b"]["kg_sum"] + 6.0 * (10.0 - 0.5)
        )


class TestGH1061ZeroHashCouplingAndBuildClosure:
    def test_audit_module_not_imported_by_any_runtime_module(self):
        pkg_root = Path(ll.__file__).resolve().parent
        audit_path = Path(audit.__file__).resolve()
        importers = []
        for py in pkg_root.rglob("*.py"):
            if py.resolve() == audit_path:
                continue
            tree = ast.parse(py.read_text(encoding="utf-8"), filename=str(py))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if "_erhs_1994_unit_scheme_audit" in alias.name:
                            importers.append(str(py.relative_to(pkg_root)))
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    if "_erhs_1994_unit_scheme_audit" in mod or any(
                        a.name == "_erhs_1994_unit_scheme_audit" for a in node.names
                    ):
                        importers.append(str(py.relative_to(pkg_root)))
        assert importers == []

    def test_build_transforms_and_ethiopiarhs_cache_hashes_deterministic_and_uncoupled(self):
        from lsms_library._build_registry import (
            _BUILD_TRANSFORMS,
            _closure_parts,
            build_transforms_fingerprint,
            framework_imports_fingerprint,
            registered_entry_points,
        )

        # Audit module never registers a @build_transform and is unreachable from build closures
        assert len(_BUILD_TRANSFORMS) > 0
        assert not any("_erhs_1994_unit_scheme_audit" in q for q in _BUILD_TRANSFORMS)
        assert not any("_erhs_1994_unit_scheme_audit" in q for q in registered_entry_points())
        for qn, (fn, _tables) in _BUILD_TRANSFORMS.items():
            parts = _closure_parts(fn, set())
            assert len(parts) > 0
            assert not any(
                "_erhs_1994_unit_scheme_audit" in p for p in parts
            ), f"Build closure reaches _erhs_1994_unit_scheme_audit: {qn}"

        # Deterministic 64-hex digests (never hardcoded!)
        erhs = ll.Country("EthiopiaRHS", preload_panel_ids=False)
        waves = list(audit.FOOD_WAVES)
        c_hash_1 = erhs._table_cache_hash("food_acquired", waves)
        w_hashes_1 = {w: erhs[w]._input_hash("food_acquired") for w in waves}
        fp_tr_1 = build_transforms_fingerprint("food_acquired")
        erhs_mod_path = str(
            Path(ll.__file__).resolve().parent / "countries" / "EthiopiaRHS" / "_" / "ethiopiarhs.py"
        )
        fp_fw_1 = framework_imports_fingerprint((erhs_mod_path,))

        for digest in (c_hash_1, fp_tr_1, fp_fw_1, *w_hashes_1.values()):
            assert HEX64_RE.fullmatch(digest), f"Expected 64-hex digest, got {digest!r}"

        # Re-evaluating after importing audit module gives identical digests
        assert erhs._table_cache_hash("food_acquired", waves) == c_hash_1
        assert {w: erhs[w]._input_hash("food_acquired") for w in waves} == w_hashes_1
        assert build_transforms_fingerprint("food_acquired") == fp_tr_1
        assert framework_imports_fingerprint((erhs_mod_path,)) == fp_fw_1


# ---------------------------------------------------------------------------
# Part B — Held-data L1 verification on EthiopiaRHS 1989 / 1994a-1997
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.filterwarnings("ignore")
class TestGH1061HeldEthiopiaRHSUnitScheme:
    @pytest.fixture(scope="class")
    def result(self):
        return audit.audit_erhs_1994_unit_scheme()

    def test_sps_crosswalk_and_1994a_238_colliding_rows(self, result):
        sps = result["sps_codeunit1unit1234"]
        assert sps["source_var"] == "q16_5d"
        assert sps["target_var"] == "unit1234"
        assert sps["n_pairs"] == 29
        for src, dst in (
            (31, 95), (32, 51), (33, 53), (34, 52), (35, 70), (36, 40),
            (39, 43), (40, 72), (41, 100), (73, 80), (75, 67), (76, 111),
            (78, 69), (80, 104), (81, 68), (82, 79), (85, 91), (86, 110),
        ):
            assert sps["mapping"][src] == dst

        a94 = result["audit_1994a"]
        lc = a94["labelled_collisions"]
        assert lc["codes"] == [40, 76, 80, 81, 82, 85, 86]
        assert lc["raw_rows"] == 238
        assert lc["deduped_rows"] == 238
        assert lc["collapsed_rows"] == 236
        assert lc["by_code_deduped"] == {
            40: 54, 76: 24, 80: 1, 81: 1, 82: 149, 85: 2, 86: 7,
        }
        assert lc["by_code_collapsed"] == {
            40: 54, 76: 24, 80: 1, 81: 1, 82: 147, 85: 2, 86: 7,
        }
        assert lc["expenditure_sum"] == pytest.approx(546.10, abs=0.01)

        # Unlabelled SPS-recoded collisions in 1994a (54 additional rows)
        ul = a94["unlabelled_sps_collisions"]
        assert ul["codes"] == [41, 67, 69, 72, 73, 74, 75]
        assert ul["deduped_rows"] == 54
        assert ul["by_code_deduped"] == {
            41: 1, 67: 3, 69: 3, 72: 2, 73: 33, 74: 7, 75: 5,
        }
        assert a94["sps_40_41_discrepancy"]["has_menelik_shift"] is True

    def test_1994b_and_1995_codes_compared_with_1997(self, result):
        u = result["audit_1994b_1995"]

        # 1) Code-set & frequency fingerprint
        dist = u["code_distribution"]
        assert dist["1994a"]["n_r1_exclusive_32_39"] == 966
        assert dist["1994a"]["n_unified_exclusive_high"] == 0
        assert dist["1994b"]["n_r1_exclusive_32_39"] == 5
        assert dist["1994b"]["n_unified_exclusive_high"] == 1_310
        assert dist["1995"]["n_r1_exclusive_32_39"] == 1
        assert dist["1995"]["n_unified_exclusive_high"] == 1_312
        assert dist["1997"]["n_r1_exclusive_32_39"] == 2
        assert dist["1997"]["n_unified_exclusive_high"] == 1_409

        # 2) Item-specific unit-price compatibility (ETB/unit) vs 1997 on codes >= 40
        p = u["price_compatibility_vs_1997"]
        assert p["1994b"]["n_cells"] == 72
        assert p["1994b"]["n_rows_wave"] == 1_002
        assert p["1994b"]["median_ratio"] == pytest.approx(1.000, abs=0.01)
        assert p["1994b"]["share_within_2x"] > 0.80

        assert p["1995"]["n_cells"] == 73
        assert p["1995"]["n_rows_wave"] == 1_180
        assert p["1995"]["median_ratio"] == pytest.approx(1.167, abs=0.02)
        assert p["1995"]["share_within_2x"] > 0.85

        # Raw 1994a has few matching cells; recoded with the script and 40 -> 100 it has more.
        assert p["1994a"]["n_cells"] == 12
        assert p["1994a"]["n_rows_wave"] == 63
        assert p["1994a_sps_recoded_with_40_to_100"]["n_cells"] == 57
        assert p["1994a_sps_recoded_with_40_to_100"]["n_rows_wave"] == 663
        assert p["1994a_sps_recoded_with_40_to_100"]["median_ratio"] == pytest.approx(0.800, abs=0.02)

        # 3) Code 40: ~46-48 ETB Big mada in 1994b/1995 vs 1.23 ETB Menelik in 1994a
        c40 = u["code_40_comparison"]
        assert c40["1994a"]["median_price"] == pytest.approx(1.23, abs=0.05)
        assert c40["1994b"]["median_price"] == pytest.approx(46.25, abs=0.1)
        assert c40["1995"]["median_price"] == pytest.approx(47.50, abs=0.1)

        # 4) Village profiles for four chosen pairs
        by_pair = {(d["r1_code"], d["unified_code"]): d for d in u["diagnostic_fingerprints"]}
        for pair in ((34, 52), (73, 80), (82, 79)):
            for w in ("1994b", "1995", "1997"):
                assert by_pair[pair]["waves"][w]["pa_cos_unified_vs_1994a_r1"] > 0.99
        for w in ("1994b", "1995", "1997"):
            assert by_pair[(39, 43)]["waves"][w]["pa_cos_unified_vs_1994a_r1"] > 0.90

        # 5) Fragment of a filter left in the q36_2b variable label
        assert "q36_2b=39" in u["q36_2b_variable_labels"]["1994a"]
        assert "q36_2b=52" in u["q36_2b_variable_labels"]["1994b"]

        # 6) Secondary bulk-purchase unit column (34 in 1994a -> 52/41/40 in 1994b/1995/1997)
        sec = u["secondary_unit_counts_ge_31"]
        assert sec["1994a"]["q36_14b"][34] == 42
        assert 34 not in sec["1994b"]["q36_12b"] and sec["1994b"]["q36_12b"][52] == 14
        assert 34 not in sec["1995"]["q36_12b"] and sec["1995"]["q36_12b"][52] == 26
        assert 34 not in sec["1997"]["q36_12b"] and sec["1997"]["q36_12b"][52] == 43

    def test_kg_factors_and_quantities_under_other_1994a_labels(self, result):
        cf = result["counterfactual"]
        assert cf["baseline_raw_rebuild_parity_exact"] is True

        base = cf["scenarios"]["baseline"]
        lit = cf["scenarios"]["seven_code_literal"]
        can = cf["scenarios"]["seven_code_canonical"]
        full = cf["scenarios"]["full_r1_collisions"]

        # Row counts and expenditure invariant across all scenarios
        for sc in (base, lit, can, full):
            assert sc["fa_rows"] == 54_905
            assert sc["fa_rows_1994a"] == 13_049
            assert sc["fa_expenditure_sum"] == pytest.approx(235_854.11, abs=0.01)

        # Big mada and Gembo as served now
        assert base["unit_factors"]["Big mada"]["rows"] == 80
        assert base["unit_factors"]["Big mada"]["by_wave"]["1994b"]["median_kg_per_unit"] == pytest.approx(
            0.3333, abs=1e-3
        )
        assert base["unit_factors"]["Gembo"]["rows"] == 112
        assert base["unit_factors"]["Gembo"]["median_kg_per_unit"] == pytest.approx(0.2662, abs=1e-3)
        assert base["kgf_sources_by_wave"]["1994a"]["none"] == 340
        assert base["fq_kg_sum_all"] == pytest.approx(216_751.39, abs=0.05)

        # Under either 7-code map (labels only; no weight is checked)
        for sc in (lit, can):
            assert sc["unit_factors"]["Big mada"]["rows"] == 26
            assert sc["unit_factors"]["Big mada"]["by_wave"]["1994b"]["median_kg_per_unit"] == pytest.approx(
                10.7143, abs=1e-3
            )
            assert sc["unit_factors"]["Gembo"]["rows"] == 105
            assert sc["unit_factors"]["Gembo"]["by_wave"]["1994a"]["rows"] == 13  # code 28 preserved!
            assert sc["unit_factors"]["Gembo"]["median_kg_per_unit"] == pytest.approx(0.4324, abs=1e-3)
            assert sc["kgf_sources_by_wave"]["1994a"]["none"] == 344  # +4 (Sale 2, Folle 1, Jebena 1)
            assert sc["fq_by_wave"]["1994a"]["kg_rows"] == 12_594  # down 4 from 12,598

        # Exact total kg sums and canonical item_unit upgrade (+32 rows vs literal)
        assert lit["fq_kg_sum_all"] == pytest.approx(217_147.88, abs=0.05)
        assert can["fq_kg_sum_all"] == pytest.approx(217_230.65, abs=0.05)
        assert full["fq_kg_sum_all"] == pytest.approx(217_205.64, abs=0.05)
        assert can["kgf_sources_all"]["item_unit"] - lit["kgf_sources_all"]["item_unit"] == 32
        assert can["unit_factors"]["Woket"]["rows"] == 294
        assert can["unit_factors"]["Minilik"]["rows"] == 108


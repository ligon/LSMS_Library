"""Tests for GH #1436: Guinea-Bissau (2018-19 & 2021-22) ``crop_production``
Portuguese condition Code 5 (``Completo/inteiro``), duplicate-row & ``harvest_kg`` audit.

Two tiers:
  1. Fast offline synthetic unit tests (always run, no held data):
     - Duplicate-row separation under ``(t, i, plot_id, crop, u, condition)`` vs
       ``(t, i, plot_id, crop)`` and ``(t, i, plot_id, crop, u)``;
     - Candidate ``Completo/inteiro`` mapping (Options A, B, C), canonical
       vocabulary compliance, and ``harvest_kg`` / ``harvest_kg_factors``
       ``survey_median`` (#1968) & ``price_implied`` (#1559) factor-grouping;
     - no ``_BUILD_TRANSFORMS`` closure or Guinea-Bissau script reaches the module.
  2. ``@pytest.mark.requires_s3`` held-data verification tests (module-scoped
     fixtures load each wave ONCE from the private cache):
     - Exact 2018-19 & 2021-22 Portuguese condition code tables & row counts;
     - Held 2018-19 Excel questionnaire workbooks (``vague1.xlsx`` == ``vague2.xlsx``);
     - Code 5 share by crop in each wave (2018-19 ``Completo/inteiro``, 2021-22
       ``Não aplicável``) and 2018-19 sale unit values on groundnut & cashew;
     - Duplicate-row resolution (0 collisions in both waves at head; 23/15/14 pre-#1539);
     - Simulated ``harvest_kg`` totals across Options A, B, C (by wave, not by crop);
     - Strict disjointness of synthetic ``syn_hh_*`` / ``syn_ea_*`` IDs from real ``sample()``.
"""
from __future__ import annotations

import ast
import builtins
import os
import subprocess
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import (
    _build_registry as br,
    _guinea_bissau_crop_condition_audit as aud,
    ehcvm,
    local_tools as lt,
    transformations as tr,
)
from lsms_library.paths import countries_root

SYNTHETIC_HH_IDS = tuple(f"syn_hh_{k:02d}" for k in range(1, 35))
SYNTHETIC_EA_IDS = ("syn_ea_01", "syn_ea_02")


class _SchemeLoader(yaml.SafeLoader):
    """SafeLoader handling the ``!make`` tag used in ``data_info.yml``."""


_SchemeLoader.add_constructor("!make", lambda loader, node: {"__make__": True})


def _canonical_condition_vocabulary() -> set[str]:
    path = Path(__file__).resolve().parents[1] / "lsms_library" / "data_info.yml"
    with open(path, encoding="utf-8") as fh:
        scheme = yaml.load(fh, Loader=_SchemeLoader)["Columns"]["crop_production"]
    return set(scheme["condition"]["spellings"])


def _synthetic_duplicate_frames() -> tuple[pd.DataFrame, pd.DataFrame]:
    """Synthetic ``s16c`` frames testing every duplicate-resolution branch."""
    rows_num = [
        # Group 1 (syn_hh_01, 1_1, Mancarra): same unit, DIFFERENT condition -> resolved by condition
        dict(i="syn_hh_01", plot_id="1_1", s16cq04=10, s16cq12b=7, s16cq12c=4, s16cq12a=10.0),
        dict(i="syn_hh_01", plot_id="1_1", s16cq04=10, s16cq12b=7, s16cq12c=5, s16cq12a=8.0),
        # Group 2 (syn_hh_02, 1_1, Cajueiro): DIFFERENT unit, same condition -> resolved by u
        dict(i="syn_hh_02", plot_id="1_1", s16cq04=55, s16cq12b=7, s16cq12c=5, s16cq12a=5.0),
        dict(i="syn_hh_02", plot_id="1_1", s16cq04=55, s16cq12b=1, s16cq12c=5, s16cq12a=25.0),
        # Group 3 (syn_hh_03, 1_1, Arroz paddy): SAME unit AND SAME condition -> true residual dup
        dict(i="syn_hh_03", plot_id="1_1", s16cq04=3, s16cq12b=7, s16cq12c=4, s16cq12a=4.0),
        dict(i="syn_hh_03", plot_id="1_1", s16cq04=3, s16cq12b=7, s16cq12c=4, s16cq12a=6.0),
        # Group 4 (syn_hh_04, 2_1, Djagatu + Beringela): distinct crop codes, collide ONLY under pre-#1539 map
        dict(i="syn_hh_04", plot_id="2_1", s16cq04=31, s16cq12b=3, s16cq12c=5, s16cq12a=2.0),
        dict(i="syn_hh_04", plot_id="2_1", s16cq04=32, s16cq12b=3, s16cq12c=5, s16cq12a=3.0),
        # Group 5 (syn_hh_05, 1_1, Candja): unique row
        dict(i="syn_hh_05", plot_id="1_1", s16cq04=11, s16cq12b=3, s16cq12c=5, s16cq12a=5.0),
    ]
    crop_labels = {10: "Mancarra", 55: "Cajueiro", 3: "Arroz paddy", 31: "Djagatu", 32: "Beringela", 11: "Candja"}
    unit_labels = {1: "Kg", 3: "Bacia", 7: "Saco grande"}
    df_num = pd.DataFrame(rows_num)
    df_lbl = df_num.copy()
    df_lbl["s16cq04"] = df_num["s16cq04"].map(crop_labels)
    df_lbl["s16cq12b"] = df_num["s16cq12b"].map(unit_labels)
    df_lbl["s16cq12c"] = df_num["s16cq12c"].map(aud.CODE_TABLE_2018)
    return df_num, df_lbl


def _synthetic_survey_median_frame(option: str) -> pd.DataFrame:
    """Synthetic ``crop_production`` frame with ``KgFactor`` donors per condition.

    Donor weights for ``u='Bacia'`` (each condition has >= 5 donors so ``survey_median``
    fires for every known condition):
      - ``unshelled``: 5 donors @ 25.0 kg
      - ``shelled``:   5 donors @ 30.0 kg
      - ``shell_not_applicable``: 5 donors @ 15.0 kg
      - Pooled ``u='Bacia'`` median across all 15 donors = 25.0 kg; make unshelled=22.0,
        shelled=30.0, shell_not_applicable=12.0 so all three and pooled are DISTINCT:
          unshelled (5 @ 22), shelled (5 @ 30), shell_not_applicable (6 @ 12) ->
          sorted 16 values: 6x12, 5x22, 5x30 -> pooled median = 22.0; let's use
          unshelled (5 @ 26), shelled (5 @ 34), shell_not_applicable (5 @ 14),
          plus 1 extra unshelled? Wait: 5x14, 5x26, 5x34 -> pooled median = 26.0 (equals unshelled!).
          To make pooled STRICTLY DISTINCT from all three:
          5 @ 14 (shell_not_applicable), 5 @ 28 (unshelled), 6 @ 34 (shelled):
          16 sorted: 5x14 (idx 0..4), 5x28 (idx 5..9), 6x34 (idx 10..15) -> median = 28 (still unshelled!).
          Use continuous values inside each group:
          - shell_not_applicable (5): [10, 11, 12, 13, 14] -> median 12.0
          - unshelled (5):            [20, 21, 22, 23, 24] -> median 22.0
          - shelled (5):              [30, 31, 32, 33, 34] -> median 32.0
          - Plus 1 unknown_condition donor @ 26.0 (masks out of fine donors per #1968, enters coarse!):
            16 donors -> idx 7 (22) & idx 8 (23) -> pooled median = 22.5 (STRICTLY distinct from 12, 22, 32!).
    Two target Code 5 (``Completo/inteiro``) rows with missing ``KgFactor``:
      - ``syn_hh_30``: Mancarra (code 10, shell-bearing), ``u='Bacia'``, ``Quantity=10``
      - ``syn_hh_31``: Candja (code 11, non-shell), ``u='Bacia'``, ``Quantity=10``
    """
    rows = []
    idx_hh = 1
    for cond_code, crop_code, vals in (
        (5, 11, [10.0, 11.0, 12.0, 13.0, 14.0]),  # non-shell donors -> shell_not_applicable (med 12.0)
        (4, 10, [20.0, 21.0, 22.0, 23.0, 24.0]),  # unshelled donors (med 22.0)
        (2, 10, [30.0, 31.0, 32.0, 33.0, 34.0]),  # shelled donors (med 32.0)
    ):
        for kf in vals:
            rows.append(dict(
                t="2018-19", i=f"syn_hh_{idx_hh:02d}", v=SYNTHETIC_EA_IDS[0],
                plot_id="1_1", crop="Arachide" if crop_code == 10 else "Gombo frais",
                u="Bacia",
                condition=(
                    "shell_not_applicable" if cond_code == 5
                    else ("unshelled" if cond_code == 4 else "shelled")
                ),
                Quantity=1.0, KgFactor=kf,
            ))
            idx_hh += 1
    # One unknown_condition donor @ 26.0 -> enters coarse u='Bacia' pool (pooled med = 22.5)
    rows.append(dict(
        t="2018-19", i=f"syn_hh_{idx_hh:02d}", v=SYNTHETIC_EA_IDS[0],
        plot_id="1_1", crop="Autre crop", u="Bacia", condition="unknown_condition",
        Quantity=1.0, KgFactor=26.0,
    ))

    # Target Code 5 rows (KgFactor=NaN) mapped via map_condition_option
    target_codes = pd.Series([5, 5])
    target_crops = pd.Series([10, 11])
    mapped = aud.map_condition_option(target_codes, target_crops, option=option)
    rows.append(dict(
        t="2018-19", i="syn_hh_30", v=SYNTHETIC_EA_IDS[1],
        plot_id="1_1", crop="Arachide", u="Bacia", condition=mapped.iloc[0],
        Quantity=10.0, KgFactor=np.nan,
    ))
    rows.append(dict(
        t="2018-19", i="syn_hh_31", v=SYNTHETIC_EA_IDS[1],
        plot_id="1_1", crop="Gombo frais", u="Bacia", condition=mapped.iloc[1],
        Quantity=10.0, KgFactor=np.nan,
    ))
    df = pd.DataFrame(rows).set_index(["t", "v", "i", "plot_id", "crop", "u", "condition"])
    df.attrs["country"] = aud.COUNTRY
    return df


def _synthetic_price_implied_frame(option: str) -> pd.DataFrame:
    """Synthetic frame exercising ``harvest_kg(price_implied=True)`` with ``Condition_sold``."""
    rows = []
    idx_hh = 1
    # 5 Kg sales of Arachide in unshelled @ 500 FCFA/kg (median 500)
    for _ in range(5):
        rows.append(dict(
            t="2018-19", i=f"syn_hh_{idx_hh:02d}", v=SYNTHETIC_EA_IDS[0],
            plot_id="1_1", crop="Arachide", u="Kg", condition="unshelled",
            Quantity=10.0, Quantity_sold=10.0, Unit_sold="Kg", Value_sold=5000.0,
            Condition_sold="unshelled",
        ))
        idx_hh += 1
    # 5 Saco grande sales of Arachide in unshelled @ 20,000 FCFA/sack -> implied 40 kg/sack
    for _ in range(5):
        rows.append(dict(
            t="2018-19", i=f"syn_hh_{idx_hh:02d}", v=SYNTHETIC_EA_IDS[0],
            plot_id="1_1", crop="Arachide", u="Saco grande", condition="unshelled",
            Quantity=2.0, Quantity_sold=2.0, Unit_sold="Saco grande", Value_sold=40000.0,
            Condition_sold="unshelled",
        ))
        idx_hh += 1
    # 5 Kg sales of Arachide in shelled @ 1000 FCFA/kg and 5 Saco grande @ 50,000 FCFA -> implied 50 kg/sack
    # Plus 5 Kg sales in shell_not_applicable (if option B) @ 500 FCFA/kg and 5 Saco grande @ 15,000 -> implied 30 kg/sack
    c5_tok = aud.map_condition_option(pd.Series([5]), pd.Series([10]), option=option).iloc[0]
    for _ in range(5):
        rows.append(dict(
            t="2018-19", i=f"syn_hh_{idx_hh:02d}", v=SYNTHETIC_EA_IDS[1],
            plot_id="1_1", crop="Arachide", u="Kg", condition=c5_tok,
            Quantity=10.0, Quantity_sold=10.0, Unit_sold="Kg", Value_sold=5000.0,
            Condition_sold=c5_tok,
        ))
        idx_hh += 1
    for _ in range(5):
        rows.append(dict(
            t="2018-19", i=f"syn_hh_{idx_hh:02d}", v=SYNTHETIC_EA_IDS[1],
            plot_id="1_1", crop="Arachide", u="Saco grande", condition=c5_tok,
            Quantity=2.0, Quantity_sold=2.0, Unit_sold="Saco grande", Value_sold=30000.0,
            Condition_sold=c5_tok,
        ))
        idx_hh += 1

    # Unsold target Code 5 row of Arachide (Quantity=10 Saco grande)
    rows.append(dict(
        t="2018-19", i="syn_hh_32", v=SYNTHETIC_EA_IDS[1],
        plot_id="1_1", crop="Arachide", u="Saco grande", condition=c5_tok,
        Quantity=10.0, Quantity_sold=np.nan, Unit_sold=pd.NA, Value_sold=np.nan,
        Condition_sold=pd.NA,
    ))
    df = pd.DataFrame(rows).set_index(["t", "v", "i", "plot_id", "crop", "u", "condition"])
    df.attrs["country"] = aud.COUNTRY
    return df


# ---------------------------------------------------------------------------
# Tier 1: Fast offline synthetic unit tests (always run, no held data)
# ---------------------------------------------------------------------------


class TestOfflineSynthetic:
    def test_duplicate_row_separation_across_candidate_grains(self):
        df_num, df_lbl = _synthetic_duplicate_frames()
        # Clean post-#1539 crop map (Djagatu != Beringela)
        clean_map = {"Djagatu": "Jaxatu", "Beringela": "Aubergine", "Mancarra": "Arachide"}
        res = aud.audit_duplicate_rows(
            df_num, df_lbl, unit_col="s16cq12b", cond_col="s16cq12c", crop_map=clean_map
        )
        assert res["crop_rows"] == 9
        # 3 base duplicate groups: syn_hh_01 (diff cond), syn_hh_02 (diff u), syn_hh_03 (same u & cond)
        assert res["grains"]["(i, plot_id, crop)"]["dup_groups"] == 3
        assert res["grains"]["(i, plot_id, crop)"]["excess_rows"] == 3
        # Adding u resolves syn_hh_02 only -> 2 groups remain
        assert res["grains"]["(i, plot_id, crop, u)"]["dup_groups"] == 2
        assert res["grains"]["(i, plot_id, crop, u)"]["excess_rows"] == 2
        # Adding condition resolves syn_hh_01 only -> 2 groups remain
        assert res["grains"]["(i, plot_id, crop, condition)"]["dup_groups"] == 2
        # Adding (u, condition) resolves syn_hh_01 & syn_hh_02 -> only syn_hh_03 remains
        assert res["grains"]["(i, plot_id, crop, u, condition)"]["dup_groups"] == 1
        assert res["grains"]["(i, plot_id, crop, u, condition)"]["excess_rows"] == 1
        assert res["resolution"] == {
            "base_dup_groups": 3,
            "resolved_by_u": 1,
            "resolved_by_condition": 1,
            "resolved_by_u_and_condition": 2,
            "remaining_same_u_and_condition_groups": 1,
        }

        # Non-injective pre-#1539 crop map (Djagatu & Beringela -> Aubergine,) creates a 4th collision
        pre_map = {**clean_map, "Djagatu": "Aubergine,", "Beringela": "Aubergine,"}
        res_pre = aud.audit_duplicate_rows(
            df_num, df_lbl, unit_col="s16cq12b", cond_col="s16cq12c", crop_map=pre_map
        )
        assert res_pre["grains"]["(i, plot_id, crop)"]["dup_groups"] == 4
        assert res_pre["grains"]["(i, plot_id, crop, u, condition)"]["dup_groups"] == 2

    def test_condition_option_mapping_and_canonical_vocabulary(self):
        vocab = _canonical_condition_vocabulary()
        codes = pd.Series([1, 2, 3, 4, 5, 5, np.nan, 9])
        crops = pd.Series([4, 4, 10, 10, 10, 11, 10, 10])  # 10=shell-bearing, 11=non-shell

        opt_a = aud.map_condition_option(codes, crops, option="A")
        opt_b = aud.map_condition_option(codes, crops, option="B")
        opt_c = aud.map_condition_option(codes, crops, option="C")

        assert opt_a.tolist() == [
            "unshelled", "shelled", "shelled", "unshelled",
            "unknown_condition", "unknown_condition", "unknown_condition", "other_condition",
        ]
        assert opt_b.tolist() == [
            "unshelled", "shelled", "shelled", "unshelled",
            "shell_not_applicable", "shell_not_applicable", "unknown_condition", "other_condition",
        ]
        assert opt_c.tolist() == [
            "unshelled", "shelled", "shelled", "unshelled",
            "unshelled", "shell_not_applicable", "unknown_condition", "other_condition",
        ]
        # an unrecorded crop is not evidence that the crop has no shell
        assert aud.map_condition_option(
            pd.Series([5]), pd.Series([np.nan]), option="C").tolist() == ["unknown_condition"]
        for bad in ((pd.Series([5.5]), pd.Series([10])), (pd.Series([5]), pd.Series([10.5]))):
            with pytest.raises(ValueError, match="fractional"):
                aud.map_condition_option(*bad, option="C")
        for s in (opt_a, opt_b, opt_c):
            assert set(s.dropna().tolist()) <= vocab

        num = pd.DataFrame({"s16cq04": [10, 10], "s16cq12c": [5, 9]})
        with pytest.raises(ValueError, match="code_9"):
            aud.crop_by_condition_crosstab(num, num, cond_col="s16cq12c")

        # condition_native keeps literal Completo/inteiro and leaves blanks as pd.NA
        native = aud.format_condition_native(pd.Series([" Completo/inteiro ", "", None, "Espiga"]))
        assert native.iloc[0] == "Completo/inteiro"
        assert pd.isna(native.iloc[1]) and pd.isna(native.iloc[2])
        assert native.iloc[3] == "Espiga"

    def test_harvest_block_is_judged_jointly(self):
        num = pd.DataFrame({
            "s16cq04": [1, 1, 1, 1, np.nan], "vague": [1, 1, 2, np.nan, 1],
            "s16cq16a": [np.nan, 2, 3, np.nan, np.nan], "s16cq16b": [np.nan, 1, 1, np.nan, np.nan],
            "s16cq16c": [np.nan, np.nan, 30, np.nan, np.nan], "s16cq16d": [np.nan, 5, 5, np.nan, np.nan],
        })
        got = aud.harvest_block_missingness(num)
        assert got.loc["1"].to_dict() == {"all_blank": 1, "partial": 1, "all_answered": 0}
        assert got.loc["2"].to_dict() == {"all_blank": 0, "partial": 0, "all_answered": 1}
        assert got.loc["<NA>", "all_blank"] == 1

    def test_synthetic_harvest_kg_survey_median_grouping_under_options_a_b_c(self):
        results = {}
        for opt in aud.OPTION_NAMES:
            frame = _synthetic_survey_median_frame(opt)
            before = frame.copy(deep=True)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                hf = tr.harvest_kg_factors(frame)
                hk = tr.harvest_kg(frame)
            pd.testing.assert_frame_equal(frame, before)  # zero mutation
            f_hh = hf.reset_index().set_index("i")["kg_per_unit"].to_dict()
            k_hh = hk.reset_index().set_index("i")["Harvest_kg"].to_dict()
            results[opt] = (f_hh, k_hh)

        # Option A: both Code 5 rows are unknown_condition -> #1968 coarse pooled u median (22.5)
        assert results["A"][0]["syn_hh_30"] == pytest.approx(22.5)
        assert results["A"][0]["syn_hh_31"] == pytest.approx(22.5)
        assert results["A"][1]["syn_hh_30"] == pytest.approx(225.0)
        assert results["A"][1]["syn_hh_31"] == pytest.approx(225.0)

        # Option B: both Code 5 rows take (Bacia, shell_not_applicable) median (12.0)
        assert results["B"][0]["syn_hh_30"] == pytest.approx(12.0)
        assert results["B"][0]["syn_hh_31"] == pytest.approx(12.0)
        assert results["B"][1]["syn_hh_30"] == pytest.approx(120.0)
        assert results["B"][1]["syn_hh_31"] == pytest.approx(120.0)

        # Option C: shell-bearing syn_hh_30 takes (Bacia, unshelled) = 22.0;
        #           non-shell syn_hh_31 takes (Bacia, shell_not_applicable) = 12.0
        assert results["C"][0]["syn_hh_30"] == pytest.approx(22.0)
        assert results["C"][0]["syn_hh_31"] == pytest.approx(12.0)
        assert results["C"][1]["syn_hh_30"] == pytest.approx(220.0)
        assert results["C"][1]["syn_hh_31"] == pytest.approx(120.0)

    def test_synthetic_harvest_kg_price_implied_grouping_under_options_a_b_c(self):
        # Option A: target is unknown_condition -> coarse t,j,u median across 10 sack sales
        #   (5 @ 20,000, 5 @ 15,000 -> med 17,500 / 500 = 35.0 kg/sack -> 350 kg)
        # Option B: target is shell_not_applicable -> state-matched t,j,state,u (5 @ 15,000 / 500 = 30.0 -> 300 kg)
        # Option C: target is unshelled -> state-matched t,j,state,u across all 10 unshelled sales
        #   (5 @ 20,000, 5 @ 15,000 -> med 17,500 / 500 = 35.0 -> 350 kg, rung='t,j,state,u')
        got = {}
        for opt in aud.OPTION_NAMES:
            frame = _synthetic_price_implied_frame(opt)
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                hf = tr.harvest_kg_factors(frame, price_implied=True)
            row = hf.reset_index().set_index("i").loc["syn_hh_32"]
            got[opt] = (float(row["kg_per_unit"]), str(row["kg_price_rung"]))

        assert got["A"] == (pytest.approx(35.0), "t,j,u")
        assert got["B"] == (pytest.approx(30.0), "t,j,state,u")
        assert got["C"] == (pytest.approx(35.0), "t,j,state,u")

    def test_no_build_transform_or_country_script_reaches_the_module(self):
        target_mod = "lsms_library._guinea_bissau_crop_condition_audit"

        assert len(br._BUILD_TRANSFORMS) > 0
        for name, (fn, _tables) in br._BUILD_TRANSFORMS.items():
            parts = br._closure_parts(fn, set())
            assert len(parts) > 0, f"Empty closure for build transform {name}"
            leaked = [p for p in parts if p.startswith(target_mod)]
            assert not leaked, f"{target_mod} leaked into _BUILD_TRANSFORMS[{name!r}]: {leaked}"

        for fn in (lt.get_dataframe, ehcvm.crop_condition_codes, ehcvm.crop_condition_labels):
            parts = br._closure_parts(fn, set())
            assert len(parts) > 0
            assert not any(p.startswith(target_mod) for p in parts)

        # AST-verify Guinea-Bissau country & wave scripts do not import the audit module
        for rel in (
            "Guinea-Bissau/2018-19/_/crop_production.py",
            "Guinea-Bissau/2018-19/_/mapping.py",
            "Guinea-Bissau/2021-22/_/mapping.py",
            "Guinea-Bissau/_/guinea-bissau.py",
            "Guinea-Bissau/_/guinea_bissau.py",
        ):
            src = (countries_root() / rel).read_text(encoding="utf-8")
            tree = ast.parse(src)
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    assert all("_guinea_bissau_crop_condition_audit" not in a.name for a in node.names)
                elif isinstance(node, ast.ImportFrom):
                    assert "_guinea_bissau_crop_condition_audit" not in (node.module or "")

    def test_load_country_maps_explicit_utf8_and_c_locale_safety(self, monkeypatch):
        # 1. Intercept builtins.open to prove every .org read passes encoding='utf-8'
        real_open = builtins.open
        org_encodings: list[tuple[str, str | None]] = []

        def _checked_open(file, mode="r", *args, **kwargs):
            p_str = str(file)
            if p_str.endswith(".org") and "b" not in mode:
                enc = kwargs.get("encoding", args[1] if len(args) > 1 else None)
                org_encodings.append((p_str, enc))
            return real_open(file, mode, *args, **kwargs)

        monkeypatch.setattr(builtins, "open", _checked_open)
        crop_map, unit_map = aud.load_country_maps()
        monkeypatch.setattr(builtins, "open", real_open)

        assert len(org_encodings) >= 2
        assert all(
            enc is not None and enc.lower().replace("_", "-") == "utf-8"
            for _, enc in org_encodings
        ), f"Missing explicit UTF-8 encoding on .org reads: {org_encodings}"
        assert crop_map["Feijão"] == "Niébé/Haricots secs"
        assert unit_map["Múndo"] == "Múndo"

        # 2. Subprocess check under strict POSIX C locale (LC_ALL=C LANG=C PYTHONUTF8=0)
        repo_root = str(Path(__file__).resolve().parents[1])
        env = {
            **os.environ,
            "LC_ALL": "C",
            "LANG": "C",
            "PYTHONUTF8": "0",
            "PYTHONPATH": repo_root,
        }
        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import locale; "
                    "from lsms_library import _guinea_bissau_crop_condition_audit as aud; "
                    "cm, um = aud.load_country_maps(); "
                    "assert cm['Feij\\u00e3o'] == 'Ni\\u00e9b\\u00e9/Haricots secs'; "
                    "assert um['M\\u00fando'] == 'M\\u00fando'"
                ),
            ],
            cwd=repo_root,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"C-locale load_country_maps failed:\n{proc.stderr}"

    def test_compare_code5_across_waves_renumbering_crosswalk_synthetic(self):
        # Verify crosswalk is 1-to-1 and preserves shell_bearing parity on every linked pair
        vals = list(aud.S16CQ04_CROSSWALK_2018_TO_2021.values())
        assert len(vals) == len(set(vals))
        for c18, c21 in aud.S16CQ04_CROSSWALK_2018_TO_2021.items():
            assert (c18 in aud.SHELL_BEARING_CROP_CODES_2018) == (
                c21 in aud.SHELL_BEARING_CROP_CODES_2021
            ), f"shell_bearing mismatch on ({c18}, {c21})"

        # Synthetic 2018-19 frame with >=56 renumbered, wave-only (57), and unlabelled (66) codes
        df18_num = pd.DataFrame([
            dict(s16cq04=56, s16cq12c=5),  # Arroz Mpampam (1/4 = 25.0% Code 5)
            dict(s16cq04=56, s16cq12c=4),
            dict(s16cq04=56, s16cq12c=4),
            dict(s16cq04=56, s16cq12c=4),
            dict(s16cq04=58, s16cq12c=5),  # Ananas (2/2 = 100.0% Code 5)
            dict(s16cq04=58, s16cq12c=5),
            dict(s16cq04=64, s16cq12c=5),  # Tifa (3/4 = 75.0% Code 5)
            dict(s16cq04=64, s16cq12c=5),
            dict(s16cq04=64, s16cq12c=5),
            dict(s16cq04=64, s16cq12c=4),
            dict(s16cq04=57, s16cq12c=5),  # Papaeira (2018-19 only; must NOT pair with 21=57 Banana Plantain)
            dict(s16cq04=66, s16cq12c=5),  # Unlabelled 66 (must NOT pair with 21=66 Tifa)
        ])
        lbl18_map = {56: "Arroz Mpampam", 58: "Ananas", 64: "Tifa", 57: "Papaeira"}
        df18_lbl = pd.DataFrame({
            "s16cq04": df18_num["s16cq04"].map(lbl18_map),
            "s16cq12c": df18_num["s16cq12c"].map(aud.CODE_TABLE_2018),
        })

        # Synthetic 2021-22 frame with renumbered counterparts AND wave-only 57, 58, 64, 67, 68
        df21_num = pd.DataFrame([
            dict(s16cq04=69, s16cq16d=4),  # Arroz de Mpampam (0/4 = 0.0% Code 5 -> delta -25.0)
            dict(s16cq04=69, s16cq16d=4),
            dict(s16cq04=69, s16cq16d=4),
            dict(s16cq04=69, s16cq16d=4),
            dict(s16cq04=56, s16cq16d=5),  # Abacaxi/Ananás (1/2 = 50.0% Code 5 -> delta -50.0)
            dict(s16cq04=56, s16cq16d=4),
            dict(s16cq04=66, s16cq16d=5),  # Tifa (1/4 = 25.0% Code 5 -> delta -50.0)
            dict(s16cq04=66, s16cq16d=4),
            dict(s16cq04=66, s16cq16d=4),
            dict(s16cq04=66, s16cq16d=4),
            dict(s16cq04=57, s16cq16d=5),  # Banana Plantain (2021-22 only)
            dict(s16cq04=58, s16cq16d=4),  # Banana doce (2021-22 only; must NOT pair with 18=58 Ananas)
            dict(s16cq04=64, s16cq16d=4),  # Soja (2021-22 only; must NOT pair with 18=64 Tifa)
        ])
        lbl21_map = {
            69: "Arroz de Mpampam",
            56: "Abacaxi/Ananás",
            66: "Tifa",
            57: "Banana Plantain",
            58: "Banana doce",
            64: "Soja",
        }
        df21_lbl = pd.DataFrame({
            "s16cq04": df21_num["s16cq04"].map(lbl21_map),
            "s16cq16d": df21_num["s16cq16d"].map(aud.CODE_TABLE_2021),
        })

        comp = aud.compare_code5_across_waves(df18_num, df18_lbl, df21_num, df21_lbl)
        pairs = set(zip(comp["crop_code_18"].astype(int), comp["crop_code_21"].astype(int)))
        assert pairs == {(56, 69), (58, 56), (64, 66)}
        assert "66" not in set(comp["crop_pt_18"])
        assert set(comp["crop_pt_21"]).isdisjoint({"Banana Plantain", "Banana doce", "Soja"})

        by_18 = comp.set_index("crop_code_18")
        assert by_18.loc[56, "crop_pt_21"] == "Arroz de Mpampam"
        assert bool(by_18.loc[56, "shell_bearing"]) is True
        assert by_18.loc[56, "delta_pct5_21_minus_18"] == pytest.approx(-25.0)
        assert by_18.loc[58, "crop_pt_21"] == "Abacaxi/Ananás"
        assert by_18.loc[58, "delta_pct5_21_minus_18"] == pytest.approx(-50.0)
        assert by_18.loc[64, "crop_pt_21"] == "Tifa"
        assert by_18.loc[64, "delta_pct5_21_minus_18"] == pytest.approx(-50.0)

    def test_inspect_xlsx_passes_relative_paths_for_lsms_countries_root_portability(
        self, monkeypatch, tmp_path
    ):
        seen_paths: list[str | Path] = []

        def _fake_try_get_data_file(fn: str | Path) -> Path | None:
            seen_paths.append(fn)
            # Simulate local_tools._try_get_data_file failing on absolute paths outside _COUNTRIES_DIR
            if Path(fn).is_absolute():
                return None
            return None

        monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(tmp_path))
        monkeypatch.setattr(aud, "_try_get_data_file", _fake_try_get_data_file)
        with pytest.raises(FileNotFoundError):
            aud.inspect_xlsx_s16c_condition_table()
        assert seen_paths == [aud.XLSX_REL_PATHS["vague1"], aud.XLSX_REL_PATHS["vague2"]]
        assert all(not Path(p).is_absolute() for p in seen_paths)


# ---------------------------------------------------------------------------
# Tier 2: Held-data verification tests (Guinea-Bissau 2018-19 & 2021-22)
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def gnb_audit_bundle():
    """Load Guinea-Bissau sample, crop_production, raw s16c waves, and xlsx ONCE."""
    gnb = ll.Country(aud.COUNTRY)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sample_df = gnb.sample()
        cp18_served = gnb.crop_production()
    df18_num, df18_lbl, cats18 = aud.load_s16c_frames("2018-19")
    df21_num, df21_lbl, cats21 = aud.load_s16c_frames("2021-22")
    crop_map, unit_map = aud.load_country_maps()
    xlsx_info = aud.inspect_xlsx_s16c_condition_table()
    return {
        "sample": sample_df,
        "cp18_served": cp18_served,
        "df18_num": df18_num,
        "df18_lbl": df18_lbl,
        "cats18": cats18,
        "df21_num": df21_num,
        "df21_lbl": df21_lbl,
        "cats21": cats21,
        "crop_map": crop_map,
        "unit_map": unit_map,
        "xlsx_info": xlsx_info,
    }


@pytest.mark.requires_s3
class TestHeldGuineaBissau:
    def test_synthetic_ids_are_disjoint_from_real_sample(self, gnb_audit_bundle):
        sample_df = gnb_audit_bundle["sample"]
        real_i = set(sample_df.index.get_level_values("i").astype(str))
        real_v = set(sample_df["v"].dropna().astype(str))
        assert set(SYNTHETIC_HH_IDS).isdisjoint(real_i)
        assert set(SYNTHETIC_EA_IDS).isdisjoint(real_v)

    def test_portuguese_condition_code_tables_and_counts_both_waves(self, gnb_audit_bundle):
        cats18 = gnb_audit_bundle["cats18"]
        cats21 = gnb_audit_bundle["cats21"]

        for col in ("s16cq12c", "s16cq13c", "s16cq14c", "s16cq16c", "s16cq22c", "s16cq26c"):
            got = {int(k): v for k, v in cats18[col].items()}
            assert got == aud.CODE_TABLE_2018, f"2018-19 {col} mismatch: {got}"
        got21 = {int(k): v for k, v in cats21["s16cq16d"].items()}
        assert got21 == aud.CODE_TABLE_2021

        s18 = aud.summarize_condition_codes(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            cond_col="s16cq12c",
            unit_col="s16cq12b",
            qty_col="s16cq12a",
            sold_qty_col="s16cq16a",
        ).set_index("label")
        assert int(s18["rows"].sum()) == 12188
        assert int(s18.loc["Completo/inteiro", "rows"]) == 4504
        assert int(s18.loc["Não descascado", "rows"]) == 4885
        assert int(s18.loc["Grão", "rows"]) == 541
        assert int(s18.loc["Descascado", "rows"]) == 375
        assert int(s18.loc["Espiga", "rows"]) == 287
        assert int(s18.loc["<NA>", "rows"]) == 1596

        s21 = aud.summarize_condition_codes(
            gnb_audit_bundle["df21_num"],
            gnb_audit_bundle["df21_lbl"],
            cond_col="s16cq16d",
            unit_col="s16cq16b",
            qty_col="s16cq16a",
            kg_col="s16cq16c",
        ).set_index("label")
        assert len(gnb_audit_bundle["df21_num"]) == 12743
        assert int(s21["rows"].sum()) == 10968
        assert int(s21.loc["Não aplicável", "rows"]) == 1474
        assert int(s21.loc["Não-descascado", "rows"]) == 3968
        assert int(s21.loc["Grão", "rows"]) == 238
        assert int(s21.loc["Descascado", "rows"]) == 223
        assert int(s21.loc["Espiga/catcho", "rows"]) == 192
        assert int(s21.loc["<NA>", "rows"]) == 4873
        assert int(s21["kg_pos"].sum()) == 6078

    def test_held_2018_xlsx_workbooks_print_completo_inteiro_and_no_validations(self, gnb_audit_bundle):
        info = gnb_audit_bundle["xlsx_info"]
        assert info["vague1_equals_vague2"] is True
        assert info["sheet_present"] is True
        assert info["data_validations_count"] == 0
        assert info["note_amend_capi_s16c_hits"] == []
        assert "UMA CULTURA POR LINHA E POR PARCELA" in info["grain_instruction_B8"]
        for key, text in info["condition_cells"].items():
            assert "completo/inteiro" in text.lower(), f"{key} missing Completo/inteiro: {text!r}"
            assert "não descascado" in text.lower()

    def test_code5_share_by_crop_in_each_wave_and_sale_unit_values(self, gnb_audit_bundle):
        ct18 = aud.crop_by_condition_crosstab(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            cond_col="s16cq12c",
            crop_map=gnb_audit_bundle["crop_map"],
        )
        shell_c5 = int(ct18.loc[ct18["shell_bearing"], "code_5"].sum())
        nonshell_c5 = int(ct18.loc[~ct18["shell_bearing"], "code_5"].sum())
        assert (shell_c5, nonshell_c5) == (2505, 1999)

        # Two cross-sections with different labels at code 5; describes, does not explain
        comp = aud.compare_code5_across_waves(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            gnb_audit_bundle["df21_num"],
            gnb_audit_bundle["df21_lbl"],
        )
        # No false conflation across the 2021-22 >= 56 s16cq04 renumbering:
        # 2018-19 unlabelled 66 != 2021-22 66 (Tifa), and 2018-19 58 (Ananas) != 2021-22 58 (Banana doce)
        assert 66 not in set(comp["crop_code_18"].astype(int))
        assert 58 not in set(comp["crop_code_21"].astype(int))
        assert 64 not in set(comp["crop_code_21"].astype(int))
        assert "Banana doce" not in set(comp["crop_pt_21"])
        assert "Soja" not in set(comp["crop_pt_21"])

        by_18 = comp.set_index("crop_code_18")
        assert by_18.loc[55, "pct5_18"] == pytest.approx(56.8)  # Cashew
        assert by_18.loc[55, "pct5_21"] == pytest.approx(18.3)
        assert by_18.loc[10, "pct5_18"] == pytest.approx(16.8)  # Groundnut
        assert by_18.loc[10, "pct5_21"] == pytest.approx(0.8)
        assert by_18.loc[4, "pct5_18"] == pytest.approx(25.7)   # Maize
        assert by_18.loc[4, "pct5_21"] == pytest.approx(3.1)

        # Renumbered upland rice: 2018-19 code 56 (Arroz Mpampam, 17/383 = 4.4%) <->
        # 2021-22 code 69 (Arroz de Mpampam, 3/245 = 1.2%, delta = -3.2)
        assert int(by_18.loc[56, "crop_code_21"]) == 69
        assert by_18.loc[56, "crop_pt_18"] == "Arroz Mpampam"
        assert by_18.loc[56, "crop_pt_21"] == "Arroz de Mpampam"
        assert bool(by_18.loc[56, "shell_bearing"]) is True
        assert int(by_18.loc[56, "answered_18"]) == 383
        assert int(by_18.loc[56, "code5_18"]) == 17
        assert by_18.loc[56, "pct5_18"] == pytest.approx(4.4)
        assert int(by_18.loc[56, "answered_21"]) == 245
        assert int(by_18.loc[56, "code5_21"]) == 3
        assert by_18.loc[56, "pct5_21"] == pytest.approx(1.2)
        assert by_18.loc[56, "delta_pct5_21_minus_18"] == pytest.approx(-3.2)

        # Renumbered Tifa: 2018-19 code 64 (7/8 = 87.5%) <-> 2021-22 code 66 (2/8 = 25.0%, delta = -62.5)
        assert int(by_18.loc[64, "crop_code_21"]) == 66
        assert by_18.loc[64, "crop_pt_18"] == "Tifa"
        assert by_18.loc[64, "crop_pt_21"] == "Tifa"
        assert (int(by_18.loc[64, "code5_18"]), int(by_18.loc[64, "answered_18"])) == (7, 8)
        assert by_18.loc[64, "pct5_18"] == pytest.approx(87.5)
        assert (int(by_18.loc[64, "code5_21"]), int(by_18.loc[64, "answered_21"])) == (2, 8)
        assert by_18.loc[64, "pct5_21"] == pytest.approx(25.0)
        assert by_18.loc[64, "delta_pct5_21_minus_18"] == pytest.approx(-62.5)

        # 2018-19 median sale unit values by SOLD state
        uv = aud.sale_unit_value_by_condition(
            gnb_audit_bundle["df18_num"], gnb_audit_bundle["df18_lbl"]
        ).set_index(["crop", "u_sold", "condition_sold"])
        assert uv.loc[("Mancarra", "Saco grande", "Completo/inteiro"), "median_fcfa"] == pytest.approx(5000.0)
        assert uv.loc[("Mancarra", "Saco grande", "Não descascado"), "median_fcfa"] == pytest.approx(5000.0)
        assert uv.loc[("Mancarra", "Saco grande", "Descascado"), "median_fcfa"] == pytest.approx(10500.0)
        assert uv.loc[("Cajueiro", "Saco grande", "Completo/inteiro"), "median_fcfa"] == pytest.approx(25000.0)
        assert uv.loc[("Cajueiro", "Saco grande", "Não descascado"), "median_fcfa"] == pytest.approx(25000.0)

    def test_duplicate_row_audit_both_waves_and_pre1539_counterfactual(self, gnb_audit_bundle):
        crop_map = gnb_audit_bundle["crop_map"]
        unit_map = gnb_audit_bundle["unit_map"]

        d18 = aud.audit_duplicate_rows(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            unit_col="s16cq12b",
            cond_col="s16cq12c",
            crop_map=crop_map,
            unit_map=unit_map,
        )
        assert d18["crop_rows"] == 12188
        for grain_stats in d18["grains"].values():
            assert grain_stats["excess_rows"] == 0

        d21 = aud.audit_duplicate_rows(
            gnb_audit_bundle["df21_num"],
            gnb_audit_bundle["df21_lbl"],
            unit_col="s16cq16b",
            cond_col="s16cq16d",
            crop_map=crop_map,
            id_prefix="E2_",
        )
        assert d21["null_crop_rows"] == 1775
        assert d21["crop_rows"] == 10968
        for grain_stats in d21["grains"].values():
            assert grain_stats["excess_rows"] == 0

        # 0 at (i, plot_id, crop) already, so any finer grain is unique whatever the fold

        block = aud.harvest_block_missingness(gnb_audit_bundle["df21_num"])
        assert int(block.to_numpy().sum()) == 10968
        assert block["all_blank"].to_dict() == {"1": 4824, "2": 44}

        # Pre-#1539 Djagatu/Beringela -> Aubergine, counterfactual reproduces the historical 15-row collapse
        pre1539 = {**crop_map, "Djagatu": "Aubergine,", "Beringela": "Aubergine,"}
        d18_pre = aud.audit_duplicate_rows(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            unit_col="s16cq12b",
            cond_col="s16cq12c",
            crop_map=pre1539,
            unit_map=unit_map,
        )
        assert d18_pre["grains"]["(i, plot_id, crop)"]["excess_rows"] == 23
        assert d18_pre["grains"]["(i, plot_id, crop, u)"]["excess_rows"] == 15
        assert d18_pre["grains"]["(i, plot_id, crop, u, condition)"]["excess_rows"] == 14

    def test_harvest_kg_simulations_across_all_channels_and_options(self, gnb_audit_bundle):
        crop_map = gnb_audit_bundle["crop_map"]
        unit_map = gnb_audit_bundle["unit_map"]
        unit_kg = gnb_audit_bundle["cp18_served"].attrs.get("unit_kg", {})

        # Channels 1 & 2: 2018-19 default and price_implied=True
        sim18 = aud.simulate_harvest_kg_2018_options(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            crop_map=crop_map,
            unit_map=unit_map,
            unit_kg=unit_kg,
        )
        for opt in aud.OPTION_NAMES:
            assert sim18["default"]["totals_kg"][opt] == pytest.approx(287558.01, rel=1e-6)
            assert sim18["price_implied_harvest_only"]["totals_kg"][opt] == pytest.approx(
                3721200.8426719895, rel=1e-6
            )
        assert sim18["price_implied_with_sold_condition"]["totals_kg"]["A"] == pytest.approx(
            3722669.16, abs=0.05
        )
        assert sim18["price_implied_with_sold_condition"]["totals_kg"]["B"] == pytest.approx(
            3722329.16, abs=0.05
        )
        assert sim18["price_implied_with_sold_condition"]["totals_kg"]["C"] == pytest.approx(
            3722444.16, abs=0.05
        )
        assert sim18["price_implied_with_sold_condition"]["price_implied_rungs"]["A"]["t,j,state,u"] == 1446
        assert sim18["price_implied_with_sold_condition"]["price_implied_rungs"]["B"]["t,j,state,u"] == 3108
        assert sim18["price_implied_with_sold_condition"]["price_implied_rungs"]["C"]["t,j,state,u"] == 3172

        # Channel 3: 2021-22 Quantity_kg vs KgFactor (survey_median)
        sim21 = aud.simulate_harvest_kg_2021(
            gnb_audit_bundle["df21_num"],
            gnb_audit_bundle["df21_lbl"],
            crop_map=crop_map,
            unit_kg=unit_kg,
        )
        assert sim21["shell_not_applicable__Quantity_kg"]["total_kg"] == pytest.approx(9554630.80, abs=0.05)
        assert sim21["shell_not_applicable__KgFactor"]["total_kg"] == pytest.approx(3210430.30, abs=0.05)
        assert sim21["unknown_condition__KgFactor"]["total_kg"] == pytest.approx(3210644.80, abs=0.05)
        assert sim21["shell_not_applicable__KgFactor"]["reported_refused"]["rows"] == 160

        # Channel 4: 2018-19 survey_median counterfactual using 2021-22 screened KgFactor donors
        sim4 = aud.simulate_survey_median_2018_from_2021_donors(
            gnb_audit_bundle["df18_num"],
            gnb_audit_bundle["df18_lbl"],
            gnb_audit_bundle["df21_num"],
            gnb_audit_bundle["df21_lbl"],
            crop_map=crop_map,
            unit_map=unit_map,
            unit_kg=unit_kg,
        )
        assert sim4["totals_kg"]["A"] == pytest.approx(5541901.01, abs=0.05)
        assert sim4["totals_kg"]["B"] == pytest.approx(5532028.135, abs=0.05)
        assert sim4["totals_kg"]["C"] == pytest.approx(5534958.885, abs=0.05)
        assert sim4["shifted_rows"] == {"B_vs_A": 905, "C_vs_A": 877, "C_vs_B": 134}

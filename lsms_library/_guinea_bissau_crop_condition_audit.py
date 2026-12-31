"""GH #1436 pre-ruling audit: Guinea-Bissau (2018-19 & 2021-22) ``crop_production``
Portuguese condition Code 5 (``Completo/inteiro``), duplicate-row & ``harvest_kg`` impact.

Standalone read-only diagnostic and simulation module, imported by no
country/wave builder or library module.

How ``Completo/inteiro`` folds is @ligon's to rule and is open.  Nothing here
settles it: 2021-22 prints a different label at code 5, which is a different
instrument and not an erratum for 2018-19, and the crop and price comparisons
are associations.  Every kilogram total is a simulation on frames built here;
2018-19 serves no ``condition`` and 2021-22 serves no ``crop_production``.

Ledger: ``.coder/ledger/1436-guinea-bissau-crop-condition-audit.md``.
"""
from __future__ import annotations

import hashlib
import warnings
from pathlib import Path
from typing import Any

import numpy as np
import openpyxl
import pandas as pd

from . import transformations as tr
from .local_tools import (
    _try_get_data_file,
    format_id,
    get_categorical_mapping,
    get_dataframe,
)
from .paths import countries_root

COUNTRY = "Guinea-Bissau"
SENTINEL_CONDITION = "unknown_condition"
OPTION_NAMES: tuple[str, ...] = ("A", "B", "C")

#: 2018-19 ``s16c_me_gnb2018.dta`` Portuguese condition code table
#: (shared by ``s16cq12c``, ``s16cq13c``, ``s16cq14c``, ``s16cq16c``, ``s16cq22c``, ``s16cq26c``).
CODE_TABLE_2018: dict[int, str] = {
    1: "Espiga",
    2: "Grão",
    3: "Descascado",
    4: "Não descascado",
    5: "Completo/inteiro",
}

#: 2021-22 ``s16c_me_gnb2021.dta`` Portuguese condition code table (``s16cq16d``).
#: Code 5 reads ``Não aplicável`` here and ``Completo/inteiro`` in 2018-19.
CODE_TABLE_2021: dict[int, str] = {
    1: "Espiga/catcho",
    2: "Grão",
    3: "Descascado",
    4: "Não-descascado",
    5: "Não aplicável",
}

#: Base fold for codes 1-4 (EHCVM ruling @ligon 2026-11-04, GH #1436 option D).
BASE_CONDITION_FOLD: dict[int, str] = {
    1: "unshelled",
    2: "shelled",
    3: "shelled",
    4: "unshelled",
}

#: Shell-, husk-, pod-, or cob-bearing crop codes in ``s16cq04`` (2018-19): this
#: module's own classification, an assumption that Option C rests on.
#: 1 Milho preto (millet), 2 Milho cavalo (sorghum), 3 Arroz paddy (paddy rice),
#: 4 Milho bacil (maize), 6 Trigo (wheat), 7 Fundo (fonio), 8 Feijão (beans/cowpea),
#: 9 Feijão-congo (pigeon pea), 10 Mancarra (groundnut), 13 Sésamo (sesame),
#: 37 Feijão verde (green bean pod), 45 Ervilhas (peas), 48 Cacau (cocoa),
#: 49 Café (coffee), 55 Cajueiro (cashew nut), 56 Arroz Mpampam (upland rice),
#: 60 Coconete (coconut/palm kernel).
SHELL_BEARING_CROP_CODES_2018: frozenset[int] = frozenset({
    1, 2, 3, 4, 6, 7, 8, 9, 10, 13, 37, 45, 48, 49, 55, 56, 60,
})

#: Shell-, husk-, pod-, or cob-bearing crop codes in ``s16cq04`` (2021-22).
#: Note code 56 became ``Abacaxi/Ananás`` and ``Arroz de Mpampam`` moved to code 69;
#: code 64 is ``Soja`` in 2021-22.
SHELL_BEARING_CROP_CODES_2021: frozenset[int] = frozenset({
    1, 2, 3, 4, 6, 7, 8, 9, 10, 13, 37, 45, 48, 49, 55, 60, 64, 69,
})

#: ``(crop_code_18 -> crop_code_21)`` crosswalk, written by hand from the 2018-19
#: and 2021-22 ``s16cq04`` value-label tables.
#: Codes 1..55 denote the same crop in both waves; codes >= 56 were renumbered in
#: 2021-22 (``56 Arroz Mpampam -> 69 Arroz de Mpampam``, ``58 Ananas -> 56 Abacaxi/Ananás``,
#: ``64 Tifa -> 66 Tifa``, while ``59 Goiabeira/Goiaba``, ``60 Coconete``,
#: ``61 Cana-de-açucar``, ``62 Pinha``, ``63 Jaca``, and ``65 Outro`` kept their codes).
#: Wave-specific or unlabelled codes are intentionally excluded so unrelated crops
#: are never conflated: 2018-19 ``57`` (``Papaeira``) and unlabelled ``66``;
#: 2021-22 ``57`` (``Banana Plantain``), ``58`` (``Banana doce``), ``64`` (``Soja``),
#: ``67`` (``Limoeiro``), and ``68`` (``Couve``).
S16CQ04_CROSSWALK_2018_TO_2021: dict[int, int] = {
    **{code: code for code in range(1, 56)},
    56: 69,  # Arroz Mpampam <-> Arroz de Mpampam
    58: 56,  # Ananas <-> Abacaxi/Ananás
    59: 59,  # Goiabeira <-> Goiaba
    60: 60,  # Coconete <-> Coconete
    61: 61,  # Cana-de-açucar <-> Cana-de-açúcar
    62: 62,  # Pinha <-> Pinha
    63: 63,  # Jaca <-> Jaca
    64: 66,  # Tifa <-> Tifa
    65: 65,  # Outro (especificar) <-> Outro (especifique)
}

#: Mapping from 2021-22 ``s16cq16b`` unit spellings onto 2018-19 ``s16cq12b`` unit spellings
#: for cross-wave unit-condition median comparisons.
UNIT_NORM_2021_TO_2018: dict[str, str] = {
    "Kilograma": "Kg",
    "Saco médio": "Saco Médio",
    "Saco pequeno": "Saco Pequeno",
    "Outro (Especificar)": "Outra",
}

S16C_REL_PATHS: dict[str, str] = {
    "2018-19": "Guinea-Bissau/2018-19/Data/s16c_me_gnb2018.dta",
    "2021-22": "Guinea-Bissau/2021-22/Data/s16c_me_gnb2021.dta",
}

XLSX_REL_PATHS: dict[str, str] = {
    "vague1": "Guinea-Bissau/2018-19/Documentation/gnb_ehcvm1_qnr_household_excel_vague1.xlsx",
    "vague2": "Guinea-Bissau/2018-19/Documentation/gnb_ehcvm1_qnr_household_excel_vague2.xlsx",
}


def _gnb_dir() -> Path:
    return countries_root() / COUNTRY / "_"


def load_country_maps() -> tuple[dict[str, str], dict[str, str]]:
    """Load Guinea-Bissau's ``harmonize_food`` and ``u`` tables."""
    dirs = [str(_gnb_dir())]
    crop_map = get_categorical_mapping(
        tablename="harmonize_food",
        idxvars="Original Label",
        dirs=dirs,
        encoding="utf-8",
        **{"Preferred Label": "Preferred Label"},
    )
    unit_map = get_categorical_mapping(
        tablename="u",
        idxvars="Original Label",
        dirs=dirs,
        encoding="utf-8",
        **{"Preferred Label": "Preferred Label"},
    )
    return dict(crop_map), dict(unit_map)


def load_s16c_frames(wave: str) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, dict[Any, str]]]:
    """Load raw numeric, labelled, and value-label dict views of Guinea-Bissau ``s16c``."""
    if wave not in S16C_REL_PATHS:
        raise ValueError(f"Unsupported wave {wave!r}; expected one of {sorted(S16C_REL_PATHS)}")
    path = str(countries_root() / S16C_REL_PATHS[wave])
    df_num = get_dataframe(path, convert_categoricals=False)
    df_lbl = get_dataframe(path, convert_categoricals=True)
    cats = get_dataframe(path, categories_only=True)
    return df_num, df_lbl, cats


def inspect_xlsx_s16c_condition_table() -> dict[str, Any]:
    """Inspect the held 2018-19 household Excel workbooks (vague 1 & vague 2).

    Verifies whether both workbooks are byte-identical, extracts every printed
    Portuguese ``Código do Estado`` cell in sheet ``S16c_Agri``, extracts skip
    formulas and grain instructions, and counts data validations and the
    ``Note_AmendCAPI`` cells that mention Section 16C.  The workbook is a design
    document: it cannot show what the fielded CAPI application enforced.
    """
    p1 = _try_get_data_file(XLSX_REL_PATHS["vague1"])
    p2 = _try_get_data_file(XLSX_REL_PATHS["vague2"])
    if p1 is None or p2 is None:
        raise FileNotFoundError("Guinea-Bissau 2018-19 household Excel workbooks are not available")
    b1 = p1.read_bytes()
    b2 = p2.read_bytes()
    md5_1 = hashlib.md5(b1).hexdigest()
    md5_2 = hashlib.md5(b2).hexdigest()

    wb = openpyxl.load_workbook(p1, data_only=False)
    ws = wb["S16c_Agri"]

    condition_cells = {
        "16C.12_harvest_M15": ws["M15"].value,
        "16C.13_consumed_P15": ws["P15"].value,
        "16C.14_gifted_S15": ws["S15"].value,
        "16C.16_sold_W15": ws["W15"].value,
        "16C.22_stocked_AE14": ws["AE14"].value,
        "16C.26_planned_sale_AK15": ws["AK15"].value,
    }
    skip_formulas = {
        "16C.07_H5": ws["H5"].value,
        "16C.10_K5": ws["K5"].value,
        "16C.15_V5": ws["V5"].value,
        "16C.23_AH11": ws["AH11"].value,
        "16C.23_AH12": ws["AH12"].value,
    }
    n_validations = len(ws.data_validations.dataValidation) if ws.data_validations else 0
    n_comments = sum(
        1
        for r in range(1, ws.max_row + 1)
        for c in range(1, ws.max_column + 1)
        if ws.cell(r, c).comment is not None
    )

    amend_hits: list[str] = []
    if "Note_AmendCAPI" in wb.sheetnames:
        ws_a = wb["Note_AmendCAPI"]
        for r in range(1, ws_a.max_row + 1):
            for c in range(1, ws_a.max_column + 1):
                val = ws_a.cell(r, c).value
                if isinstance(val, str) and any(
                    tok in val.lower() for tok in ("16c", "estado", "inteiro", "completo", "cultur")
                ):
                    amend_hits.append(val)

    return {
        "vague1_size_bytes": len(b1),
        "vague2_size_bytes": len(b2),
        "vague1_md5": md5_1,
        "vague2_md5": md5_2,
        "vague1_equals_vague2": b1 == b2,
        "sheet_present": "S16c_Agri" in wb.sheetnames,
        "grain_instruction_B8": ws["B8"].value,
        "condition_cells": condition_cells,
        "skip_formulas": skip_formulas,
        "data_validations_count": n_validations,
        "cell_comments_count": n_comments,
        "note_amend_capi_s16c_hits": amend_hits,
    }


def map_condition_option(
    codes: pd.Series,
    crop_codes: pd.Series,
    *,
    option: str,
    shell_bearing_codes: frozenset[int] = SHELL_BEARING_CROP_CODES_2018,
) -> pd.Series:
    """Fold raw numeric EHCVM condition codes under candidate ruling Option A, B, or C.

    - Codes 1 & 4 -> ``unshelled``; codes 2 & 3 -> ``shelled``; missing -> ``unknown_condition``.
    - Code 5 (``Completo/inteiro`` in 2018-19):
      - ``option='A'``: ``unknown_condition`` (preserving literal ``Completo/inteiro`` in
        ``condition_native``, paralleling Mali R39 a for ``Egrener``);
      - ``option='B'``: ``shell_not_applicable`` (French EHCVM positional code-5 fold);
      - ``option='C'``: ``unshelled`` when ``crop_codes`` is in ``shell_bearing_codes``,
        else ``shell_not_applicable``; a missing crop stays ``unknown_condition``.

    A fractional condition or crop code raises.
    """
    if option not in OPTION_NAMES:
        raise ValueError(f"Unknown option {option!r}; expected one of {OPTION_NAMES}")
    code_arr = pd.to_numeric(codes, errors="coerce").to_numpy(dtype="float64")
    crop_arr = pd.to_numeric(crop_codes, errors="coerce").to_numpy(dtype="float64")
    for name, arr in (("condition", code_arr), ("crop", crop_arr)):
        if np.any(arr[~np.isnan(arr)] % 1):
            raise ValueError(f"fractional {name} code")
    out: list[str] = []
    for c, cr in zip(code_arr, crop_arr):
        if np.isnan(c):
            out.append(SENTINEL_CONDITION)
            continue
        ci = int(c)
        if ci in BASE_CONDITION_FOLD:
            out.append(BASE_CONDITION_FOLD[ci])
        elif ci == 5:
            if option == "A":
                out.append(SENTINEL_CONDITION)
            elif option == "B":
                out.append("shell_not_applicable")
            else:  # option == "C"
                if np.isnan(cr):
                    out.append(SENTINEL_CONDITION)
                elif int(cr) in shell_bearing_codes:
                    out.append("unshelled")
                else:
                    out.append("shell_not_applicable")
        else:
            out.append("other_condition")
    return pd.Series(out, index=codes.index, dtype="string")


def format_condition_native(labels: pd.Series) -> pd.Series:
    """Keep literal recorded Portuguese condition strings; blanks stay ``pd.NA``."""
    s = pd.Series(labels, index=labels.index).astype("string").str.strip()
    return s.where(s != "", pd.NA)


def summarize_condition_codes(
    df_num: pd.DataFrame,
    df_lbl: pd.DataFrame,
    *,
    cond_col: str,
    unit_col: str,
    qty_col: str,
    crop_col: str = "s16cq04",
    kg_col: str | None = None,
    sold_qty_col: str | None = None,
    drop_null_crop: bool = True,
) -> pd.DataFrame:
    """Tabulate row counts, positive quantities, units, survey-kg, and vague split by condition."""
    mask = df_num[crop_col].notna() if drop_null_crop else pd.Series(True, index=df_num.index)
    n = df_num.loc[mask]
    l = df_lbl.loc[mask]

    qty = pd.to_numeric(n[qty_col], errors="coerce")
    work = pd.DataFrame({
        "code": pd.to_numeric(n[cond_col], errors="coerce").astype("Int64"),
        "label": l[cond_col].astype("string").fillna("<NA>"),
        "q_pos": qty.gt(0).fillna(False),
        "q_zero": qty.eq(0).fillna(False),
        "u_nonnull": n[unit_col].notna(),
        "vague1": (n["vague"] == 1) if "vague" in n.columns else False,
        "vague2": (n["vague"] == 2) if "vague" in n.columns else False,
    })
    agg_spec: dict[str, tuple[str, str]] = {
        "rows": ("q_pos", "size"),
        "q_pos": ("q_pos", "sum"),
        "q_zero": ("q_zero", "sum"),
        "u_nonnull": ("u_nonnull", "sum"),
        "vague1": ("vague1", "sum"),
        "vague2": ("vague2", "sum"),
    }
    if kg_col is not None and kg_col in n.columns:
        kg = pd.to_numeric(n[kg_col], errors="coerce")
        work["kg_pos"] = kg.gt(0).fillna(False)
        work["kg_zero"] = kg.eq(0).fillna(False)
        agg_spec["kg_pos"] = ("kg_pos", "sum")
        agg_spec["kg_zero"] = ("kg_zero", "sum")
    if sold_qty_col is not None and sold_qty_col in n.columns:
        sq = pd.to_numeric(n[sold_qty_col], errors="coerce")
        work["sold_pos"] = sq.gt(0).fillna(False)
        agg_spec["sold_pos"] = ("sold_pos", "sum")

    out = work.groupby(["code", "label"], dropna=False).agg(**agg_spec).reset_index()
    for col in agg_spec:
        out[col] = out[col].astype("int64")
    return out.sort_values(["code", "label"], na_position="last").reset_index(drop=True)


def harvest_block_missingness(df21_num: pd.DataFrame) -> pd.DataFrame:
    """2021-22 crop rows by ``vague``: is the whole harvest block blank, partly or full?

    The block is ``s16cq16a`` to ``s16cq16d`` (quantity, unit, kilograms, state).
    A row with no ``vague`` is counted under ``<NA>``.
    """
    n = df21_num.loc[df21_num["s16cq04"].notna()]
    answered = n[["s16cq16a", "s16cq16b", "s16cq16c", "s16cq16d"]].notna().sum(axis=1)
    state = answered.map(lambda k: "all_blank" if k == 0 else "all_answered" if k == 4 else "partial")
    vague = pd.to_numeric(n["vague"], errors="coerce").astype("Int64").astype("string").fillna("<NA>")
    out = pd.crosstab(vague.rename("vague"), state.rename("block"))
    return out.reindex(columns=["all_blank", "partial", "all_answered"], fill_value=0)


def crop_by_condition_crosstab(
    df_num: pd.DataFrame,
    df_lbl: pd.DataFrame,
    *,
    cond_col: str,
    crop_map: dict[str, str] | None = None,
    crop_col: str = "s16cq04",
    shell_bearing_codes: frozenset[int] = SHELL_BEARING_CROP_CODES_2018,
) -> pd.DataFrame:
    """``crop x raw condition code`` cross-tabulation with Code 5 share.

    Rows with a crop only.  A condition code outside 1-5 raises.
    """
    mask = df_num[crop_col].notna()
    n = df_num.loc[mask]
    l = df_lbl.loc[mask]
    cmap = crop_map or {}

    crop_codes = pd.to_numeric(n[crop_col], errors="coerce").astype("Int64")
    crop_pt = l[crop_col].astype("string").fillna(crop_codes.astype("string"))
    crop_harm = crop_pt.map(lambda x: cmap.get(x, x) if pd.notna(x) else pd.NA).astype("string")
    cond_code = pd.to_numeric(n[cond_col], errors="coerce").astype("Int64")

    work = pd.DataFrame({
        "crop_code": crop_codes,
        "crop_pt": crop_pt,
        "crop_harm": crop_harm,
        "cond": cond_code.map(lambda x: f"code_{int(x)}" if pd.notna(x) else "blank"),
    })
    ct = pd.crosstab([work["crop_code"], work["crop_pt"], work["crop_harm"]], work["cond"])
    for col in ("code_1", "code_2", "code_3", "code_4", "code_5", "blank"):
        if col not in ct.columns:
            ct[col] = 0
    unexpected = sorted(set(ct.columns) - {"code_1", "code_2", "code_3", "code_4", "code_5", "blank"})
    if unexpected:
        raise ValueError(f"condition codes outside 1-5: {unexpected}")
    ct = ct[["code_1", "code_2", "code_3", "code_4", "code_5", "blank"]].reset_index()
    ct["answered"] = ct[["code_1", "code_2", "code_3", "code_4", "code_5"]].sum(axis=1)
    ct["total"] = ct["answered"] + ct["blank"]
    ct["shell_bearing"] = ct["crop_code"].map(
        lambda c: bool(pd.notna(c) and int(c) in shell_bearing_codes)
    )
    ct["code5_pct_answered"] = np.where(
        ct["answered"] > 0, (100.0 * ct["code_5"] / ct["answered"]).round(1), np.nan
    )
    return ct.sort_values("total", ascending=False).reset_index(drop=True)


def compare_code5_across_waves(
    df18_num: pd.DataFrame,
    df18_lbl: pd.DataFrame,
    df21_num: pd.DataFrame,
    df21_lbl: pd.DataFrame,
    *,
    crosswalk: dict[int, int] | None = None,
) -> pd.DataFrame:
    """Compare 2018-19 Code 5 (``Completo/inteiro``) vs 2021-22 Code 5 (``Não aplicável``) by crop.

    A difference between two cross-sections whose households, response and wording
    all differ; it does not say what a 2018-19 respondent meant by code 5.

    Joins waves through the ``(crop_code_18, crop_code_21)``
    ``s16cq04`` crosswalk (:data:`S16CQ04_CROSSWALK_2018_TO_2021`) rather than raw
    integer equality so the 2021-22 ``>= 56`` renumbering links ``Arroz Mpampam``
    (``56 <-> 69``), ``Ananas`` (``58 <-> 56``), and ``Tifa`` (``64 <-> 66``) while
    refusing to conflate 2018-19 unlabelled ``66`` or 2021-22-only ``58``
    (``Banana doce``) / ``64`` (``Soja``) with unrelated crops.
    """
    xmap = S16CQ04_CROSSWALK_2018_TO_2021 if crosswalk is None else crosswalk
    xwalk_df = pd.DataFrame(
        sorted(xmap.items()),
        columns=["crop_code_18", "crop_code_21"],
    ).astype({"crop_code_18": "Int64", "crop_code_21": "Int64"})

    ct18 = crop_by_condition_crosstab(
        df18_num, df18_lbl, cond_col="s16cq12c", shell_bearing_codes=SHELL_BEARING_CROP_CODES_2018
    )[["crop_code", "crop_pt", "shell_bearing", "answered", "code_4", "code_5", "code5_pct_answered"]].rename(
        columns={
            "crop_code": "crop_code_18",
            "crop_pt": "crop_pt_18",
            "answered": "answered_18",
            "code_4": "code4_18",
            "code_5": "code5_18",
            "code5_pct_answered": "pct5_18",
        }
    )
    ct21 = crop_by_condition_crosstab(
        df21_num, df21_lbl, cond_col="s16cq16d", shell_bearing_codes=SHELL_BEARING_CROP_CODES_2021
    )[["crop_code", "crop_pt", "answered", "code_4", "code_5", "code5_pct_answered"]].rename(
        columns={
            "crop_code": "crop_code_21",
            "crop_pt": "crop_pt_21",
            "answered": "answered_21",
            "code_4": "code4_21",
            "code_5": "code5_21",
            "code5_pct_answered": "pct5_21",
        }
    )
    merged = xwalk_df.merge(ct18, on="crop_code_18", how="inner").merge(
        ct21, on="crop_code_21", how="inner"
    )
    merged["delta_pct5_21_minus_18"] = (merged["pct5_21"] - merged["pct5_18"]).round(1)
    col_order = [
        "crop_code_18",
        "crop_code_21",
        "crop_pt_18",
        "crop_pt_21",
        "shell_bearing",
        "answered_18",
        "code4_18",
        "code5_18",
        "pct5_18",
        "answered_21",
        "code4_21",
        "code5_21",
        "pct5_21",
        "delta_pct5_21_minus_18",
    ]
    return merged[col_order].sort_values("answered_18", ascending=False).reset_index(drop=True)


def sale_unit_value_by_condition(
    df18_num: pd.DataFrame,
    df18_lbl: pd.DataFrame,
    *,
    min_obs: int = 3,
) -> pd.DataFrame:
    """2018-19 CFA sale unit values (``s16cq17 / s16cq16a``) by ``(crop, u_sold, condition_sold)``.

    The state is that of the SOLD crop, not of the harvest, and neither quality
    nor package size is held fixed: a price association.
    """
    q_sold = pd.to_numeric(df18_num["s16cq16a"], errors="coerce")
    val = pd.to_numeric(df18_num["s16cq17"], errors="coerce")
    u_sold = df18_lbl["s16cq16b"].astype("string")
    c_sold = df18_lbl["s16cq16c"].astype("string")
    crop = df18_lbl["s16cq04"].astype("string")

    ok = q_sold.gt(0).fillna(False) & val.gt(0).fillna(False) & u_sold.notna() & c_sold.notna() & crop.notna()
    work = pd.DataFrame({
        "crop": crop[ok],
        "u_sold": u_sold[ok],
        "condition_sold": c_sold[ok],
        "uv": (val[ok] / q_sold[ok]).astype("float64"),
    })
    out = (
        work.groupby(["crop", "u_sold", "condition_sold"])["uv"]
        .agg(
            n="size",
            median_fcfa="median",
            p25_fcfa=lambda s: float(np.percentile(s, 25)),
            p75_fcfa=lambda s: float(np.percentile(s, 75)),
        )
        .reset_index()
    )
    return out[out["n"] >= min_obs].sort_values(["crop", "u_sold", "condition_sold"]).reset_index(drop=True)


def implied_kg_per_unit_by_condition(
    df21_num: pd.DataFrame,
    df21_lbl: pd.DataFrame,
    *,
    min_obs: int = 3,
    max_kg_per_unit: float = tr.KG_FACTOR_MAX,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """2021-22 implied ``kg/unit`` (``s16cq16c / s16cq16a``) by ``(crop, u, cond)`` and ``(u_norm, cond)``."""
    m = df21_num["s16cq04"].notna()
    n = df21_num.loc[m]
    l = df21_lbl.loc[m]

    q = pd.to_numeric(n["s16cq16a"], errors="coerce")
    kg = pd.to_numeric(n["s16cq16c"], errors="coerce")
    u = l["s16cq16b"].astype("string")
    u_norm = u.replace(UNIT_NORM_2021_TO_2018)
    cond_lbl = l["s16cq16d"].astype("string")
    cond_tok = (
        pd.to_numeric(n["s16cq16d"], errors="coerce")
        .map({1: "unshelled", 2: "shelled", 3: "shelled", 4: "unshelled", 5: "shell_not_applicable"})
        .fillna(SENTINEL_CONDITION)
        .astype("string")
    )
    crop = l["s16cq04"].astype("string")

    kpu = pd.Series(np.where(q.gt(0) & kg.gt(0), kg / q, np.nan), index=n.index, dtype="float64")
    ok = kpu.notna() & kpu.gt(0) & kpu.le(max_kg_per_unit) & u.notna() & cond_lbl.notna()

    by_crop = (
        pd.DataFrame({
            "crop": crop[ok],
            "u": u[ok],
            "condition_lbl": cond_lbl[ok],
            "kpu": kpu[ok],
        })
        .groupby(["crop", "u", "condition_lbl"])["kpu"]
        .agg(
            n="size",
            median_kg="median",
            p25_kg=lambda s: float(np.percentile(s, 25)),
            p75_kg=lambda s: float(np.percentile(s, 75)),
        )
        .reset_index()
    )
    by_crop = by_crop[by_crop["n"] >= min_obs].sort_values(["crop", "u", "condition_lbl"]).reset_index(drop=True)

    ok_noncatch = ok & (u_norm.fillna("") != "Outra")
    by_unit_cond = (
        pd.DataFrame({
            "u_norm": u_norm[ok_noncatch],
            "condition": cond_tok[ok_noncatch],
            "kpu": kpu[ok_noncatch],
        })
        .groupby(["u_norm", "condition"])["kpu"]
        .agg(
            n="size",
            median_kg="median",
            p25_kg=lambda s: float(np.percentile(s, 25)),
            p75_kg=lambda s: float(np.percentile(s, 75)),
        )
        .reset_index()
    )
    pooled_u = (
        pd.DataFrame({"u_norm": u_norm[ok_noncatch], "kpu": kpu[ok_noncatch]})
        .groupby("u_norm")["kpu"]
        .agg(n_all="size", median_all_kg="median")
        .reset_index()
    )
    by_unit_cond = by_unit_cond.merge(pooled_u, on="u_norm", how="left").sort_values(
        ["u_norm", "condition"]
    ).reset_index(drop=True)
    return by_crop, by_unit_cond


def _format_hh_id(grappe: pd.Series, menage: pd.Series, *, prefix: str = "") -> pd.Series:
    g = grappe.apply(format_id)
    m = menage.apply(lambda v: format_id(v, zeropadding=2))
    out = []
    for gv, mv in zip(g, m):
        if gv is None or mv is None:
            out.append(pd.NA)
        else:
            out.append(f"{prefix}{gv}0{mv}")
    return pd.Series(out, index=grappe.index, dtype="string")


def _format_plot_id(field: pd.Series, parcel: pd.Series) -> pd.Series:
    f = field.apply(format_id)
    p = parcel.apply(format_id)
    return pd.Series(
        [f"{fv}_{pv}" for fv, pv in zip(f, p)],
        index=field.index,
        dtype="string",
    )


def audit_duplicate_rows(
    df_num: pd.DataFrame,
    df_lbl: pd.DataFrame,
    *,
    unit_col: str,
    cond_col: str,
    crop_map: dict[str, str] | None = None,
    unit_map: dict[str, str] | None = None,
    id_prefix: str = "",
    crop_col: str = "s16cq04",
    field_col: str = "s16cq02",
    parcel_col: str = "s16cq03",
) -> dict[str, Any]:
    """Audit duplicate plot-crop rows across progressively finer candidate index grains.

    For rows with a crop, under the literal state labels: counts colliding groups, rows in
    colliding groups, and excess rows (``duplicated(keep='first')``) at:
      - ``(i, plot_id, crop_code)``
      - ``(i, plot_id, crop)`` (after ``crop_map``)
      - ``(i, plot_id, crop, u)`` (current 2018-19 index)
      - ``(i, plot_id, crop, condition)``
      - ``(i, plot_id, crop, u, condition)`` (PR #1553 EHCVM index)
      - ``(i, plot_id, crop_code, u, condition)``
    plus how many ``(i, plot_id, crop)`` groups resolve cleanly once ``u``,
    ``condition``, or ``(u, condition)`` is added.
    """
    cmap = crop_map or {}
    umap = unit_map or {}
    null_crop_rows = int(df_num[crop_col].isna().sum())
    mask = df_num[crop_col].notna()
    n = df_num.loc[mask]
    l = df_lbl.loc[mask]

    if "i" in n.columns:
        hh = n["i"].astype("string")
    else:
        hh = _format_hh_id(n["grappe"], n["menage"], prefix=id_prefix)
    if "plot_id" in n.columns:
        plot = n["plot_id"].astype("string")
    else:
        plot = _format_plot_id(n[field_col], n[parcel_col])

    crop_code = pd.to_numeric(n[crop_col], errors="coerce").astype("Int64").astype("string")
    crop_raw = l[crop_col].astype("string")
    crop_harm = crop_raw.map(lambda x: cmap.get(x, x) if pd.notna(x) else pd.NA).astype("string")
    u_val = l[unit_col].astype("string").map(lambda x: umap.get(x, x) if pd.notna(x) else pd.NA).fillna("<NA>")
    cond_val = l[cond_col].astype("string").fillna("<NA>")

    work = pd.DataFrame({
        "i": hh.values,
        "plot_id": plot.values,
        "crop_code": crop_code.values,
        "crop": crop_harm.values,
        "u": u_val.values,
        "condition": cond_val.values,
    })

    grains: dict[str, list[str]] = {
        "(i, plot_id, crop_code)": ["i", "plot_id", "crop_code"],
        "(i, plot_id, crop)": ["i", "plot_id", "crop"],
        "(i, plot_id, crop, u)": ["i", "plot_id", "crop", "u"],
        "(i, plot_id, crop, condition)": ["i", "plot_id", "crop", "condition"],
        "(i, plot_id, crop, u, condition)": ["i", "plot_id", "crop", "u", "condition"],
        "(i, plot_id, crop_code, u, condition)": ["i", "plot_id", "crop_code", "u", "condition"],
    }
    stats: dict[str, dict[str, int]] = {}
    for name, cols in grains.items():
        dup_all = work.duplicated(subset=cols, keep=False)
        n_groups = int(work.loc[dup_all].groupby(cols, dropna=False).ngroups) if dup_all.any() else 0
        stats[name] = {
            "dup_groups": n_groups,
            "dup_rows": int(dup_all.sum()),
            "excess_rows": int(work.duplicated(subset=cols, keep="first").sum()),
        }

    # Resolution decomposition of (i, plot_id, crop) duplicate groups
    dm = work.duplicated(subset=["i", "plot_id", "crop"], keep=False)
    resolved_by_u = 0
    resolved_by_cond = 0
    resolved_by_u_and_cond = 0
    remaining_same_u_and_cond = 0
    if dm.any():
        for _, g in work.loc[dm].groupby(["i", "plot_id", "crop"], dropna=False):
            n_g = len(g)
            if g.drop_duplicates(["u"]).shape[0] == n_g:
                resolved_by_u += 1
            if g.drop_duplicates(["condition"]).shape[0] == n_g:
                resolved_by_cond += 1
            if g.drop_duplicates(["u", "condition"]).shape[0] == n_g:
                resolved_by_u_and_cond += 1
            else:
                remaining_same_u_and_cond += 1

    return {
        "total_source_rows": int(len(df_num)),
        "null_crop_rows": null_crop_rows,
        "crop_rows": int(len(work)),
        "grains": stats,
        "resolution": {
            "base_dup_groups": stats["(i, plot_id, crop)"]["dup_groups"],
            "resolved_by_u": resolved_by_u,
            "resolved_by_condition": resolved_by_cond,
            "resolved_by_u_and_condition": resolved_by_u_and_cond,
            "remaining_same_u_and_condition_groups": remaining_same_u_and_cond,
        },
    }


def build_counterfactual_frame_2018(
    df18_num: pd.DataFrame,
    df18_lbl: pd.DataFrame,
    *,
    option: str,
    crop_map: dict[str, str] | None = None,
    unit_map: dict[str, str] | None = None,
    unit_kg: dict[str, Any] | None = None,
    include_sold_condition: bool = True,
    shell_bearing_codes: frozenset[int] = SHELL_BEARING_CROP_CODES_2018,
) -> pd.DataFrame:
    """Build an in-memory 2018-19 ``crop_production`` frame under candidate Option A, B, or C."""
    cmap = crop_map if crop_map is not None else {}
    umap = unit_map if unit_map is not None else {}
    mask = df18_num["s16cq04"].notna()
    n = df18_num.loc[mask]
    l = df18_lbl.loc[mask]

    hh = n["i"].astype("string") if "i" in n.columns else _format_hh_id(n["grappe"], n["menage"])
    plot = n["plot_id"].astype("string") if "plot_id" in n.columns else _format_plot_id(n["s16cq02"], n["s16cq03"])
    crop = l["s16cq04"].astype("string").map(lambda x: cmap.get(x, x) if pd.notna(x) else pd.NA).astype("string")
    u = l["s16cq12b"].astype("string").map(lambda x: umap.get(x, x) if pd.notna(x) else pd.NA).astype("string")
    u_sold = l["s16cq16b"].astype("string").map(lambda x: umap.get(x, x) if pd.notna(x) else pd.NA).astype("string")
    cond = map_condition_option(
        n["s16cq12c"], n["s16cq04"], option=option, shell_bearing_codes=shell_bearing_codes
    )

    cols: dict[str, Any] = {
        "t": "2018-19",
        "i": hh.values,
        "plot_id": plot.values,
        "crop": crop.values,
        "u": u.values,
        "condition": cond.values,
        "Quantity": pd.to_numeric(n["s16cq12a"], errors="coerce").astype("Float64").values,
        "Quantity_sold": pd.to_numeric(n["s16cq16a"], errors="coerce").astype("Float64").values,
        "Unit_sold": u_sold.values,
        "Value_sold": pd.to_numeric(n["s16cq17"], errors="coerce").astype("Float64").values,
        "condition_native": format_condition_native(l["s16cq12c"]).values,
    }
    if include_sold_condition and "s16cq16c" in n.columns:
        cols["Condition_sold"] = map_condition_option(
            n["s16cq16c"], n["s16cq04"], option=option, shell_bearing_codes=shell_bearing_codes
        ).values

    out = pd.DataFrame(cols).set_index(["t", "i", "plot_id", "crop", "u", "condition"])
    out.attrs["country"] = COUNTRY
    if unit_kg is not None:
        out.attrs["unit_kg"] = unit_kg
    return out


def build_counterfactual_frame_2021(
    df21_num: pd.DataFrame,
    df21_lbl: pd.DataFrame,
    *,
    code5_token: str = "shell_not_applicable",
    crop_map: dict[str, str] | None = None,
    unit_kg: dict[str, Any] | None = None,
    kg_mode: str = "Quantity_kg",
    normalize_units_to_2018: bool = True,
) -> pd.DataFrame:
    """Build an in-memory 2021-22 ``crop_production`` frame from ``s16c_me_gnb2021.dta``.

    ``kg_mode='Quantity_kg'`` wires ``s16cq16c`` as the survey total ``Quantity_kg``
    (``survey_kg`` layer); ``kg_mode='KgFactor'`` wires implied ``s16cq16c / s16cq16a``
    as ``KgFactor`` so missing/screened-out rows exercise ``survey_median`` (GH #1968).
    """
    if kg_mode not in ("Quantity_kg", "KgFactor"):
        raise ValueError(f"Unsupported kg_mode {kg_mode!r}")
    cmap = crop_map if crop_map is not None else {}
    mask = df21_num["s16cq04"].notna()
    n = df21_num.loc[mask]
    l = df21_lbl.loc[mask]

    hh = (
        n["i"].astype("string")
        if "i" in n.columns
        else _format_hh_id(n["grappe"], n["menage"], prefix="E2_")
    )
    plot = n["plot_id"].astype("string") if "plot_id" in n.columns else _format_plot_id(n["s16cq02"], n["s16cq03"])
    crop = l["s16cq04"].astype("string").map(lambda x: cmap.get(x, x) if pd.notna(x) else pd.NA).astype("string")
    u = l["s16cq16b"].astype("string")
    if normalize_units_to_2018:
        u = u.replace(UNIT_NORM_2021_TO_2018)

    fold = {**BASE_CONDITION_FOLD, 5: code5_token}
    cond = (
        pd.to_numeric(n["s16cq16d"], errors="coerce")
        .map(fold)
        .fillna(SENTINEL_CONDITION)
        .astype("string")
    )
    q = pd.to_numeric(n["s16cq16a"], errors="coerce").to_numpy(dtype="float64")
    qkg = pd.to_numeric(n["s16cq16c"], errors="coerce").to_numpy(dtype="float64")

    cols: dict[str, Any] = {
        "t": "2021-22",
        "i": hh.values,
        "plot_id": plot.values,
        "crop": crop.values,
        "u": u.values,
        "condition": cond.values,
        "Quantity": pd.Series(q, dtype="Float64").values,
        "condition_native": format_condition_native(l["s16cq16d"]).values,
    }
    if kg_mode == "Quantity_kg":
        cols["Quantity_kg"] = pd.Series(qkg, dtype="Float64").values
    else:
        kf = np.where((q > 0) & (qkg > 0), qkg / q, np.nan)
        cols["KgFactor"] = pd.Series(kf, dtype="Float64").values

    out = pd.DataFrame(cols).set_index(["t", "i", "plot_id", "crop", "u", "condition"])
    out.attrs["country"] = COUNTRY
    if unit_kg is not None:
        out.attrs["unit_kg"] = unit_kg
    return out


def simulate_survey_median_2018_from_2021_donors(
    df18_num: pd.DataFrame,
    df18_lbl: pd.DataFrame,
    df21_num: pd.DataFrame,
    df21_lbl: pd.DataFrame,
    *,
    crop_map: dict[str, str] | None = None,
    unit_map: dict[str, str] | None = None,
    unit_kg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run ``transformations.harvest_kg_factors`` on 2018-19 under Options A, B, C
    with 2021-22 rows added as donors, under one pooled wave label.  The library
    estimates each wave from its own reports, so this is a sensitivity exercise.
    It uses 2021-22's implied ``KgFactor = s16cq16c / s16cq16a`` as the ``survey_median`` donor pool.

    Totals are quantity times factor, summed here; ``harvest_kg`` is not run.
    This exercises ``_survey_median_factors`` (GH #1968: ``unknown_condition`` falls back to
    pooled ``u`` median while ``shell_not_applicable`` and ``unshelled`` read their own
    ``(u, condition)`` cells) directly through ``transformations.harvest_kg_factors`` without
    mutating any input frame.
    """
    d21 = build_counterfactual_frame_2021(
        df21_num, df21_lbl, code5_token="shell_not_applicable",
        crop_map=crop_map, unit_kg=unit_kg, kg_mode="KgFactor",
        normalize_units_to_2018=True,
    ).reset_index()
    d21["t"] = "pooled"
    d21["i"] = [f"syn_donor_{k:05d}" for k in range(len(d21))]

    factors_by_opt: dict[str, pd.DataFrame] = {}
    crop_totals: dict[str, pd.Series] = {}
    totals_kg: dict[str, float] = {}
    sources_by_opt: dict[str, dict[str, int]] = {}

    n18 = int(df18_num["s16cq04"].notna().sum())
    for opt in OPTION_NAMES:
        d18 = build_counterfactual_frame_2018(
            df18_num, df18_lbl, option=opt, crop_map=crop_map, unit_map=unit_map,
            unit_kg=unit_kg, include_sold_condition=False,
        ).reset_index()
        d18["t"] = "pooled"
        d18["KgFactor"] = pd.Series([np.nan] * len(d18), dtype="Float64")
        comb = pd.concat(
            [d18[["t", "i", "plot_id", "crop", "u", "condition", "Quantity", "KgFactor"]],
             d21[["t", "i", "plot_id", "crop", "u", "condition", "Quantity", "KgFactor"]]],
            ignore_index=True,
        ).set_index(["t", "i", "plot_id", "crop", "u", "condition"])
        comb.attrs["country"] = COUNTRY
        if unit_kg is not None:
            comb.attrs["unit_kg"] = unit_kg

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            hf_all = tr.harvest_kg_factors(comb)
        hf18 = hf_all.iloc[:n18].copy()
        qty18 = d18["Quantity"].to_numpy(dtype="float64")
        kg18 = qty18 * hf18["kg_per_unit"].to_numpy(dtype="float64")

        factors_by_opt[opt] = hf18
        totals_kg[opt] = float(np.nansum(kg18))
        crop_totals[opt] = pd.Series(kg18, index=d18["crop"].to_numpy()).groupby(level=0).sum(min_count=1)
        sources_by_opt[opt] = {
            str(k): int(v) for k, v in hf18["KgFactorSource"].value_counts().items()
        }

    crop_df = pd.DataFrame(crop_totals)  # NaN: no row of the crop got a factor
    crop_df["B_minus_A"] = crop_df["B"] - crop_df["A"]
    crop_df["C_minus_A"] = crop_df["C"] - crop_df["A"]
    crop_df["C_minus_B"] = crop_df["C"] - crop_df["B"]

    shifted_counts: dict[str, int] = {}
    for lhs, rhs in (("A", "B"), ("A", "C"), ("B", "C")):
        x = factors_by_opt[lhs]["kg_per_unit"].to_numpy(dtype="float64")
        y = factors_by_opt[rhs]["kg_per_unit"].to_numpy(dtype="float64")
        chg = ~np.isclose(np.nan_to_num(x, nan=-1.0), np.nan_to_num(y, nan=-1.0), rtol=1e-9, atol=1e-9)
        shifted_counts[f"{rhs}_vs_{lhs}"] = int(chg.sum())

    return {
        "totals_kg": totals_kg,
        "sources": sources_by_opt,
        "shifted_rows": shifted_counts,
        "crop_totals": crop_df.sort_values("A", ascending=False),
        "factors": factors_by_opt,
    }


def simulate_harvest_kg_2018_options(
    df18_num: pd.DataFrame,
    df18_lbl: pd.DataFrame,
    *,
    crop_map: dict[str, str] | None = None,
    unit_map: dict[str, str] | None = None,
    unit_kg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run ``transformations.harvest_kg`` on 2018-19 under Options A, B, C.

    Default, ``price_implied=True``, and the latter with the sold state too.  In
    the third mode the option applies to the harvest and the sale state together,
    so a change from the second mode is their joint effect.
    """
    out: dict[str, Any] = {}
    for mode, pi_flag, inc_sold in (
        ("default", False, False),
        ("price_implied_harvest_only", True, False),
        ("price_implied_with_sold_condition", True, True),
    ):
        totals: dict[str, float] = {}
        sources: dict[str, dict[str, Any]] = {}
        rungs: dict[str, dict[str, int]] = {}
        crops: dict[str, pd.Series] = {}
        for opt in OPTION_NAMES:
            frame = build_counterfactual_frame_2018(
                df18_num, df18_lbl, option=opt, crop_map=crop_map, unit_map=unit_map,
                unit_kg=unit_kg, include_sold_condition=inc_sold,
            )
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                hk = tr.harvest_kg(frame, price_implied=pi_flag)
            totals[opt] = float(hk["Harvest_kg"].sum())
            sources[opt] = dict(hk.attrs["kg_factor_sources"])
            if pi_flag:
                rungs[opt] = dict(hk.attrs["kg_price_implied"]["by_rung"])
            crops[opt] = hk.groupby(level="j")["Harvest_kg"].sum(min_count=1)
        crop_df = pd.DataFrame(crops)
        crop_df["B_minus_A"] = crop_df["B"] - crop_df["A"]
        crop_df["C_minus_A"] = crop_df["C"] - crop_df["A"]
        out[mode] = {
            "totals_kg": totals,
            "sources": sources,
            "price_implied_rungs": rungs,
            "crop_totals": crop_df.sort_values("A", ascending=False),
        }
    return out


def simulate_harvest_kg_2021(
    df21_num: pd.DataFrame,
    df21_lbl: pd.DataFrame,
    *,
    crop_map: dict[str, str] | None = None,
    unit_kg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Run ``transformations.harvest_kg`` on 2021-22 under ``Quantity_kg`` and ``KgFactor`` modes.

    The modes differ in more than the 250 kg ceiling: a survey total needs no
    native quantity, while a ratio needs both, meets several validity rules, and
    feeds the medians other rows read.  Units are the 2018-19 spellings in both.
    """
    out: dict[str, Any] = {}
    for label, c5_tok in (
        ("shell_not_applicable", "shell_not_applicable"),
        ("unknown_condition", "unknown_condition"),
    ):
        for kg_mode in ("Quantity_kg", "KgFactor"):
            frame = build_counterfactual_frame_2021(
                df21_num, df21_lbl, code5_token=c5_tok, crop_map=crop_map,
                unit_kg=unit_kg, kg_mode=kg_mode, normalize_units_to_2018=True,
            )
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                hk = tr.harvest_kg(frame)
                hf = tr.harvest_kg_factors(frame)
            out[f"{label}__{kg_mode}"] = {
                "rows": int(len(hk)),
                "total_kg": float(hk["Harvest_kg"].sum()),
                "sources": dict(hk.attrs["kg_factor_sources"]),
                "reported_refused": dict(hf.attrs["kg_factor_refused"]["reported"]),
                "crop_totals": hk.groupby(level="j")["Harvest_kg"].sum().sort_values(ascending=False),
            }
    return out

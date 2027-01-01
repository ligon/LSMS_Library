"""Audit of EthiopiaRHS 1994a crop totals and Horse Beans (GH #1882).

:func:`run_full_audit` reads the held files and reports:

1. the ``.dvc`` sidecars under ``EthiopiaRHS`` and which blobs are in the local cache;
2. household keys shared by ``demo123.dta``, ``area_output_94.tab``, ``land1all.tab``
   and ``food1.dta``;
3. ``area_output_94.tab`` ``*ha94`` against ``land1all.tab`` crop slots 1--4, 5--6 and
   the Belg slots of both-season plots, and where ``*prd94`` is recorded;
4. pulses listed in ``land1all.tab`` crop slots and acquired in ``food1.dta``, and four
   SPSS recode scripts, each read against the variable it names.

The areas can be rebuilt from held files.  The production totals cannot: their source is
``_dataverse_archive/r1p2s4t5.tab``, which is not held.  So the audit does not say which
question or season ``*prd94`` comes from.  :func:`reconcile_raw_harvest_with_aggregate`
and :func:`summarize_raw_harvest_pulses` are for that file.  They have run on synthetic
frames only, and :func:`run_full_audit` does not call them.

No builder imports this module.
"""
from __future__ import annotations

import re
from pathlib import Path
from typing import Mapping, Sequence

import numpy as np
import pandas as pd
import yaml

from lsms_library import local_tools
from lsms_library.paths import countries_root, data_root


#: The 9 served crops in ``area_output_94.tab`` and their Round-1 crop codes.
SERVED_9_CROPS: tuple[tuple[str, int, str], ...] = (
    ("wtef", 1, "White Teff"),
    ("btef", 2, "Black Teff"),
    ("barl", 3, "Barley"),
    ("wht", 4, "Wheat"),
    ("maiz", 5, "Maize"),
    ("sorg", 6, "Sorghum"),
    ("coff", 16, "Coffee"),
    ("chat", 17, "Chat"),
    ("enset", 18, "Enset"),
)

#: Round-1 agricultural crop codes for Horse Beans and other pulses (land1all / Part II).
ROUND1_PULSE_CODES: dict[int, str] = {
    9: "Beans",
    13: "Pulses",
    14: "Lentils",
    24: "Haricot Bean (Boloke)",
    31: "Chick peas",
    32: "Cow peas",
    60: "Guaya",
    64: "Adenguare",
}

#: Round-1 ``food1.dta`` (q36_1b) codes for Horse Beans and other pulses.
ROUND1_FOOD_PULSE_CODES: dict[int, str] = {
    121: "Lentils",
    122: "Horse Beans",
    123: "Cow Peas",
    124: "Chick Peas",
    125: "Shiro/Kollo/Vetch",
    127: "Adengware",
    129: "Haricot Beans",
}

#: Land plot crop slots 1--4 summed into ``area_output_94.tab`` ``*ha94``.
LAND1_SLOTS_1_4: tuple[tuple[str, str], ...] = (
    ("q21_8a", "q21_8bha"),
    ("q21_8c", "q21_8dha"),
    ("q21_8e", "q21_8fha"),
    ("q21_8g", "q21_8hha"),
)

#: Land plot crop slots 5--6 omitted from ``area_output_94.tab`` ``*ha94``.
LAND1_SLOTS_5_6: tuple[tuple[str, str], ...] = (
    ("q21_8i", "q21_8jha"),
    ("q21_8k", "q21_8lha"),
)

#: Both-season Belg overflow crop slots in ``land1all.tab`` (omitted from ``*ha94``).
LAND1_BELG_OVERFLOW_SLOTS: tuple[tuple[str, str], ...] = (
    ("q21_8m", "q21_8nha"),
    ("q21_8o", "q21_8pha"),
    ("q21_8q", "q21_8rha"),
    ("q21_8s", "q21_8tha"),
    ("q21_8u", "q21_8vha"),
)

#: Metric codes of the 1994a 31-code Part II unit card.  That ``r1p2s4t5.tab``'s
#: ``q24_1b`` uses this card is an assumption until its labels can be read.
ROUND1_METRIC_UNIT_KG: dict[int, float] = {
    1: 1.0,    # Kilogrammes
    2: 100.0,  # Quintal
}

#: What each questionnaire section asks about (ERHS_hhquestionnaire_1994a.pdf + Overview.pdf),
#: and, separately, what the released totals say of themselves.
HARVEST_REFERENCE_PERIOD_DOCS: dict[str, dict[str, str]] = {
    "part2_sec4_meher": {
        "questionnaire": "1994a/Documentation/ERHS_hhquestionnaire_1994a.pdf",
        "pdf_pages": "42-43 (printed p. 21)",
        "annual_crops": "Meher harvest 1986 EC (Overview Table 3 puts village harvests in Aug 1993-Jan 1994)",
        "permanent_crops": "Since the beginning of Meskerem 1986 EC (11 Sept 1993 to R1 interview)",
    },
    "part2_sec5_belg": {
        "questionnaire": "1994a/Documentation/ERHS_hhquestionnaire_1994a.pdf",
        "pdf_pages": "44-45 (printed p. 23)",
        "annual_crops": "Belg harvest 1985 EC (1993 short rains)",
        "permanent_crops": "Last 12 months excluding quantities reported in Section 4 (Meher)",
    },
    "part2_sec6_recall": {
        "questionnaire": "1994a/Documentation/ERHS_hhquestionnaire_1994a.pdf",
        "pdf_pages": "46-47 (printed p. 23)",
        "annual_crops": "Preceding Meher 1985 EC (late 1992) and Belg 1984/85 EC (top 2 crops)",
    },
    "area_output_94": {
        "stata_file_label": "Area in hectars for selected meher crops in round 1, 1994",
        "interval": "not stated: the label names meher crops and a round, not a section or dates",
        "fieldwork_table": "Overview and Acknowledgements and Data Description.pdf, Table 3 (p. 11): Mar-Jul 1994",
        "ec_conversion": "Overview Sec. 2 vi (p. 5): 1 Meskerem 1986 EC = 11 September 1993",
    },
}

_ARCHIVE_DVC_NAME = "_dataverse_archive.dvc"
_ARCHIVE_R1_HARVEST = "r1p2s4t5.tab"


def _l1_cache_dir(cache_dir: Path | None = None) -> Path:
    if cache_dir is not None:
        return Path(cache_dir)
    base = data_root() / "dvc-cache"
    if (base / "files" / "md5").is_dir():
        return base / "files" / "md5"
    return base


def _blob_for_md5(md5: str, cache_dir: Path | None = None) -> Path:
    cdir = _l1_cache_dir(cache_dir)
    return cdir / md5[:2] / md5[2:]


_RECODE_RE = re.compile(
    r"\bRECODE\s+(\w+)\s*((?:\(\s*\d+\s*=\s*\d+\s*\)\s*)+)(?:INTO\s+(\w+)\s*)?\.",
    re.IGNORECASE,
)


def parse_sps_recode(text: str, source: str, into: str | None = None) -> dict[int, int]:
    """Read the ``RECODE source (a=b)... [INTO into].`` of an ERHS SPSS script.

    Refuses anything else: another variable or target, no or several ``RECODE``
    statements, a clause that is not an integer pair, or a code sent to two targets.
    """
    if len(re.findall(r"\bRECODE\b", text, flags=re.IGNORECASE)) != 1:
        raise ValueError("expected exactly one RECODE statement")
    match = _RECODE_RE.search(text)
    if match is None:
        raise ValueError("RECODE is not a list of integer pairs for one variable")
    found = (match.group(1).lower(), (match.group(3) or "").lower())
    if found != (source.lower(), (into or "").lower()):
        raise ValueError(f"RECODE is for {found}, not {(source, into)}")
    pairs: dict[int, int] = {}
    for src, dst in re.findall(r"\(\s*(\d+)\s*=\s*(\d+)\s*\)", match.group(2)):
        if pairs.setdefault(int(src), int(dst)) != int(dst):
            raise ValueError(f"code {src} is sent to two targets")
    return pairs


def _whole_codes(values: pd.Series, name: str) -> pd.Series:
    """Numeric codes, refusing a fraction that ``astype(int)`` would truncate."""
    out = pd.to_numeric(values, errors="coerce")
    if (out.dropna() % 1 != 0).any():
        raise ValueError(f"non-integer code in {name}")
    return out


def extract_hh_keys(
    df: pd.DataFrame,
    pa_col: str = "q1c",
    hh_col: str = "hhid",
) -> set[tuple[int, int]]:
    """Return the set of integer ``(pa, hh)`` composite keys from ``df``."""
    sub = df[[pa_col, hh_col]].dropna()
    pa = pd.to_numeric(sub[pa_col], errors="coerce")
    hh = pd.to_numeric(sub[hh_col], errors="coerce")
    ok = pa.notna() & hh.notna()
    return set(zip(pa[ok].astype(int), hh[ok].astype(int)))


def check_ao94_keys(ao_df: pd.DataFrame) -> dict[str, bool | int]:
    """Compare ``area_output_94.tab``'s two village and two household columns row by row."""
    keys = ao_df[["q1c", "paid", "hhid", "q5"]].apply(pd.to_numeric, errors="coerce")
    return {
        "n_rows": len(keys),
        "n_null": int(keys.isna().any(axis=1).sum()),
        "hhid_equals_q5": bool((keys["hhid"] == keys["q5"]).all()),
        "q1c_equals_paid": bool((keys["q1c"] == keys["paid"]).all()),
        "n_duplicate_keys": int(keys.duplicated(["q1c", "hhid"]).sum()),
    }


def household_join_summary(
    left: pd.DataFrame,
    right: pd.DataFrame,
    *,
    left_pa: str = "q1c",
    left_hh: str = "hhid",
    right_pa: str = "q1c",
    right_hh: str = "hhid",
) -> dict[str, float | int]:
    """Bidirectional household-key join diagnostics on composite ``(pa, hh)``."""
    k_left = extract_hh_keys(left, left_pa, left_hh)
    k_right = extract_hh_keys(right, right_pa, right_hh)
    overlap = k_left & k_right
    return {
        "n_left": len(k_left),
        "n_right": len(k_right),
        "n_overlap": len(overlap),
        "n_left_only": len(k_left - k_right),
        "n_right_only": len(k_right - k_left),
        "left_in_right_rate": len(overlap) / len(k_left) if k_left else np.nan,
        "right_in_left_rate": len(overlap) / len(k_right) if k_right else np.nan,
    }


def collect_land_crop_entries(
    land_df: pd.DataFrame,
    slot_pairs: Sequence[tuple[str, str]],
) -> pd.DataFrame:
    """Stack ``(crop_code_col, area_ha_col)`` slot pairs from ``land1all.tab``.

    A slot column the file lacks raises ``KeyError``: a skipped slot would read as one
    with no crop in it.  Codes stay as recorded: one Belg slot holds 0.5, which names no
    crop, and ``astype(int)`` would make it 0.
    """
    absent = [c for pair in slot_pairs for c in pair if c not in land_df.columns]
    if absent:
        raise KeyError(f"land frame lacks crop-slot columns {absent}")
    parts: list[pd.DataFrame] = []
    meta_cols = [c for c in ("q1c", "q5", "q21_1", "q21_2") if c in land_df.columns]
    for slot_idx, (crop_col, area_col) in enumerate(slot_pairs, 1):
        sub = land_df[meta_cols + [crop_col, area_col]].dropna(subset=[crop_col]).copy()
        sub = sub.rename(columns={crop_col: "crop_code", area_col: "area_ha"})
        sub["crop_code"] = pd.to_numeric(sub["crop_code"], errors="coerce")
        sub["area_ha"] = pd.to_numeric(sub["area_ha"], errors="coerce")
        sub["slot"] = slot_idx
        parts.append(sub[sub["crop_code"].notna()])
    if not parts:
        return pd.DataFrame(columns=meta_cols + ["crop_code", "area_ha", "slot"])
    return pd.concat(parts, ignore_index=True)


def reconcile_land_areas_with_aggregate(
    land_df: pd.DataFrame,
    ao_df: pd.DataFrame,
    *,
    atol: float = 1e-4,
) -> pd.DataFrame:
    """Reconcile ``land1all.tab`` crop hectares against ``area_output_94.tab``.

    Tests slots 1--4 (``q21_8a..h``), slots 5--6 (``q21_8i..l``), Belg-only
    plot-use rows (``q21_2 == 2``), and both-season Belg overflow slots
    (``q21_8m..u``).  Also counts households with ``*prd94`` among those listing the
    crop on a Meher plot (``q21_2 in {1, 3}``) and those listing it on Belg-only plots
    (``q21_2 == 2``).  That contrast is an association: it does not identify the
    question or season behind ``*prd94``.

    A household whose every slot area is missing gets no area sum, not zero.
    """
    lc_14 = collect_land_crop_entries(land_df, LAND1_SLOTS_1_4)
    lc_56 = collect_land_crop_entries(land_df, LAND1_SLOTS_5_6)
    lc_main = pd.concat([lc_14, lc_56], ignore_index=True)
    lc_belg = collect_land_crop_entries(land_df, LAND1_BELG_OVERFLOW_SLOTS)

    ao = ao_df.copy()
    ao["_pa"] = pd.to_numeric(ao["q1c"], errors="coerce").astype("Int64")
    ao["_hh"] = pd.to_numeric(ao["hhid"], errors="coerce").astype("Int64")
    ao_idx = ao.dropna(subset=["_pa", "_hh"]).set_index(["_pa", "_hh"])

    rows: list[dict[str, object]] = []
    for stub, code, name in SERVED_9_CROPS:
        ha_col = f"{stub}ha94"
        prd_col = f"{stub}prd94"
        yld_col = f"{stub}yld94"

        ao_ha = pd.to_numeric(ao_idx[ha_col], errors="coerce").dropna()
        ao_prd = pd.to_numeric(ao_idx[prd_col], errors="coerce").dropna()
        served_mask = ao_idx[ha_col].notna() | ao_idx[prd_col].notna()

        # Slots 1-4 exact sum per HH
        g14 = (
            lc_14[lc_14["crop_code"] == code]
            .groupby(["q1c", "q5"])["area_ha"]
            .sum(min_count=1)
            .dropna()
        )
        g14.index = pd.MultiIndex.from_tuples(
            [(int(a), int(b)) for a, b in g14.index], names=["_pa", "_hh"]
        )
        both_14 = ao_ha.index.intersection(g14.index)
        if len(both_14):
            diffs = (ao_ha.loc[both_14] - g14.loc[both_14]).abs()
            exact_14 = int(np.isclose(ao_ha.loc[both_14], g14.loc[both_14], atol=atol).sum())
            max_diff_14 = float(diffs.max())
        else:
            exact_14 = 0
            max_diff_14 = np.nan

        g56_hhs = set(
            zip(
                lc_56.loc[lc_56["crop_code"] == code, "q1c"].astype(int),
                lc_56.loc[lc_56["crop_code"] == code, "q5"].astype(int),
            )
        )

        # Meher (q21_2 in {1, 3}) vs Belg-only (q21_2 == 2) households in main slots
        c_main = lc_main[lc_main["crop_code"] == code]
        hh_meher = set(
            zip(
                c_main.loc[c_main["q21_2"].isin([1, 3]), "q1c"].astype(int),
                c_main.loc[c_main["q21_2"].isin([1, 3]), "q5"].astype(int),
            )
        )
        hh_belg_all = set(
            zip(
                c_main.loc[c_main["q21_2"] == 2, "q1c"].astype(int),
                c_main.loc[c_main["q21_2"] == 2, "q5"].astype(int),
            )
        )
        hh_belg_only = hh_belg_all - hh_meher
        belg_only_in_ha = sum(1 for k in hh_belg_only if k in ao_ha.index)
        belg_only_prd_nn = sum(1 for k in hh_belg_only if k in ao_prd.index)
        belg_only_prd_pos = sum(
            1 for k in hh_belg_only if k in ao_prd.index and float(ao_prd.loc[k]) > 0
        )
        meher_prd_nn = sum(1 for k in hh_meher if k in ao_prd.index)
        meher_prd_pos = sum(
            1 for k in hh_meher if k in ao_prd.index and float(ao_prd.loc[k]) > 0
        )

        # Belg overflow slots (q21_8m..u)
        c_bov = lc_belg[lc_belg["crop_code"] == code]
        bov_hhs = set(zip(c_bov["q1c"].astype(int), c_bov["q5"].astype(int)))
        main_hhs = set(zip(c_main["q1c"].astype(int), c_main["q5"].astype(int)))
        bov_only_hhs = bov_hhs - main_hhs
        bov_only_in_ha = sum(1 for k in bov_only_hhs if k in ao_ha.index)

        prd_only_idx = ao_prd.index.difference(ao_ha.index)
        prd_only_in_bov = sum(1 for k in prd_only_idx if k in bov_hhs)

        if yld_col in ao_idx.columns:
            yld = pd.to_numeric(ao_idx[yld_col], errors="coerce")
            ratio = pd.to_numeric(ao_idx[prd_col], errors="coerce") / pd.to_numeric(
                ao_idx[ha_col], errors="coerce"
            )
            ok_y = yld.notna() & ratio.notna() & np.isfinite(ratio)
            max_yld_err = float((yld[ok_y] - ratio[ok_y]).abs().max()) if ok_y.any() else np.nan
        else:
            max_yld_err = np.nan

        rows.append({
            "stub": stub,
            "crop_code": code,
            "crop_label": name,
            "served_rows": int(served_mask.sum()),
            "ao_ha_nn": int(len(ao_ha)),
            "ao_ha_pos": int((ao_ha > 0).sum()),
            "ao_ha_zero": int((ao_ha == 0).sum()),
            "ao_prd_nn": int(len(ao_prd)),
            "ao_prd_pos": int((ao_prd > 0).sum()),
            "ao_prd_zero": int((ao_prd == 0).sum()),
            "ao_prd_only": int(len(prd_only_idx)),
            "ao_ha_only": int(len(ao_ha.index.difference(ao_prd.index))),
            "sum_kg": float(ao_prd.sum()),
            "sum_ha": float(ao_ha.sum()),
            "land_slots1_4_hhs": int(len(g14)),
            "exact_ha_match_slots1_4": exact_14,
            "max_ha_abs_diff_slots1_4": max_diff_14,
            "only_in_ao_vs_slots1_4": int(len(ao_ha.index.difference(g14.index))),
            "only_in_slots1_4_vs_ao": int(len(g14.index.difference(ao_ha.index))),
            "land_slots5_6_hhs": int(len(g56_hhs)),
            "meher_hhs": int(len(hh_meher)),
            "meher_prd_nn": int(meher_prd_nn),
            "meher_prd_pos": int(meher_prd_pos),
            "belg_only_hhs": int(len(hh_belg_only)),
            "belg_only_in_ao_ha": int(belg_only_in_ha),
            "belg_only_prd_nn": int(belg_only_prd_nn),
            "belg_only_prd_pos": int(belg_only_prd_pos),
            "belg_overflow_only_hhs": int(len(bov_only_hhs)),
            "belg_overflow_only_in_ao_ha": int(bov_only_in_ha),
            "prd_only_in_belg_overflow": int(prd_only_in_bov),
            "max_yld_abs_err": max_yld_err,
        })
    return pd.DataFrame(rows)


def summarize_land_pulses(land_df: pd.DataFrame) -> pd.DataFrame:
    """Count code 9 (printed ``BEANS``) and other pulses listed in ``land1all.tab`` crop slots."""
    lc_main = collect_land_crop_entries(land_df, LAND1_SLOTS_1_4 + LAND1_SLOTS_5_6)
    lc_belg = collect_land_crop_entries(land_df, LAND1_BELG_OVERFLOW_SLOTS)

    rows: list[dict[str, object]] = []
    for code, label in ROUND1_PULSE_CODES.items():
        gm = lc_main[lc_main["crop_code"] == code]
        gb = lc_belg[lc_belg["crop_code"] == code]
        hh_m = set(zip(gm["q1c"].astype(int), gm["q5"].astype(int)))
        hh_b = set(zip(gb["q1c"].astype(int), gb["q5"].astype(int)))
        n_q2_1 = int((gm["q21_2"] == 1).sum()) if "q21_2" in gm.columns else 0
        n_q2_2 = int((gm["q21_2"] == 2).sum()) if "q21_2" in gm.columns else 0
        n_q2_3 = int((gm["q21_2"] == 3).sum()) if "q21_2" in gm.columns else 0
        rows.append({
            "crop_code": code,
            "crop_label": label,
            "main_plot_rows": int(len(gm)),
            "main_hhs": int(len(hh_m)),
            "main_sum_ha": float(gm["area_ha"].sum()),
            "meher_only_rows": n_q2_1,
            "belg_only_rows": n_q2_2,
            "both_season_rows": n_q2_3,
            "belg_overflow_rows": int(len(gb)),
            "belg_overflow_hhs": int(len(hh_b)),
            "belg_overflow_sum_ha": float(gb["area_ha"].sum()),
            "union_hhs": int(len(hh_m | hh_b)),
            "n_villages": int(gm["q1c"].nunique()) if len(gm) else 0,
        })
    return pd.DataFrame(rows)


def summarize_food_pulses_vs_land(
    food_df: pd.DataFrame,
    land_df: pd.DataFrame,
) -> tuple[pd.DataFrame, dict[str, float | int]]:
    """Summarize ``food1.dta`` pulse acquisitions and cross-check Horse Beans vs ``land1all.tab``."""
    lc_main = collect_land_crop_entries(land_df, LAND1_SLOTS_1_4 + LAND1_SLOTS_5_6)
    hh_land_9 = set(
        zip(
            lc_main.loc[lc_main["crop_code"] == 9, "q1c"].astype(int),
            lc_main.loc[lc_main["crop_code"] == 9, "q5"].astype(int),
        )
    )
    hh_land_13 = set(
        zip(
            lc_main.loc[lc_main["crop_code"] == 13, "q1c"].astype(int),
            lc_main.loc[lc_main["crop_code"] == 13, "q5"].astype(int),
        )
    )

    rows: list[dict[str, object]] = []
    hb_own_hhs: set[tuple[int, int]] = set()
    for fcode, fname in ROUND1_FOOD_PULSE_CODES.items():
        sub = food_df[food_df["q36_1b"] == fcode]
        q_prod = pd.to_numeric(sub["q36_3a"], errors="coerce")
        q_purch = pd.to_numeric(sub["q36_2a"], errors="coerce")
        e_purch = pd.to_numeric(sub["q36_2c"], errors="coerce")
        own = sub[q_prod.fillna(0) > 0]
        purch = sub[(q_purch.fillna(0) > 0) | (e_purch.fillna(0) > 0)]
        own_hhs = extract_hh_keys(own, "q1c", "q5")
        if fcode == 122:
            hb_own_hhs = own_hhs
        rows.append({
            "food_code": fcode,
            "food_label": fname,
            "total_rows": int(len(sub)),
            "own_prod_rows": int(len(own)),
            "own_prod_hhs": int(len(own_hhs)),
            "purch_rows": int(len(purch)),
        })

    cross = {
        "food_hb_own_prod_hhs": len(hb_own_hhs),
        "land_beans9_hhs": len(hh_land_9),
        "land_pulses13_hhs": len(hh_land_13),
        "overlap_hb_with_beans9": len(hb_own_hhs & hh_land_9),
        "overlap_hb_with_pulses13": len(hb_own_hhs & hh_land_13),
        "overlap_hb_with_beans9_or_pulses13": len(hb_own_hhs & (hh_land_9 | hh_land_13)),
        "share_hb_own_prod_planting_beans9": (
            len(hb_own_hhs & hh_land_9) / len(hb_own_hhs) if hb_own_hhs else np.nan
        ),
        "share_hb_own_prod_planting_9_or_13": (
            len(hb_own_hhs & (hh_land_9 | hh_land_13)) / len(hb_own_hhs)
            if hb_own_hhs
            else np.nan
        ),
    }
    return pd.DataFrame(rows), cross


def reconcile_raw_harvest_with_aggregate(
    raw_harvest: pd.DataFrame,
    ao_df: pd.DataFrame,
    *,
    unit_to_kg: Mapping[int, float] | None = None,
    pa_col: str = "q1c",
    hh_col: str = "q5",
    crop_col: str = "q24_1",
    qty_col: str = "q24_1a",
    unit_col: str = "q24_1b",
    rtol: float = 1e-3,
    atol: float = 1e-2,
) -> pd.DataFrame:
    """Reconcile a raw Round-1 harvest table (``r1p2s4t5.tab`` schema) against ``area_output_94.tab``.

    Converts raw quantities using ``unit_to_kg`` (defaulting to
    :data:`ROUND1_METRIC_UNIT_KG`), aggregates to ``(pa, hh, crop_code)``, and
    compares the 9 served crops against ``{stub}prd94`` in ``area_output_94.tab``.

    A household with a line that has no kilograms (missing quantity, or a unit without a
    factor) is left out of the comparison and counted in ``kg_incomplete_hhs``: its
    partial sum could match, or miss, by accident.
    """
    factors = dict(ROUND1_METRIC_UNIT_KG if unit_to_kg is None else unit_to_kg)
    df = raw_harvest[[pa_col, hh_col, crop_col, qty_col, unit_col]].copy()
    df["_pa"] = pd.to_numeric(df[pa_col], errors="coerce")
    df["_hh"] = pd.to_numeric(df[hh_col], errors="coerce")
    df["_crop"] = _whole_codes(df[crop_col], crop_col)
    df["_qty"] = pd.to_numeric(df[qty_col], errors="coerce")
    df["_unit"] = _whole_codes(df[unit_col], unit_col)
    df = df.dropna(subset=["_pa", "_hh", "_crop"])
    df["_pa"] = df["_pa"].astype(int)
    df["_hh"] = df["_hh"].astype(int)
    df["_crop"] = df["_crop"].astype(int)
    df["_factor"] = df["_unit"].map(lambda u: factors.get(int(u), np.nan) if pd.notna(u) else np.nan)
    df["_kg"] = df["_qty"] * df["_factor"]

    ao = ao_df.copy()
    ao["_pa"] = pd.to_numeric(ao["q1c"], errors="coerce")
    ao["_hh"] = pd.to_numeric(ao["hhid"], errors="coerce")
    ao_idx = ao.dropna(subset=["_pa", "_hh"]).copy()
    ao_idx["_pa"] = ao_idx["_pa"].astype(int)
    ao_idx["_hh"] = ao_idx["_hh"].astype(int)
    ao_idx = ao_idx.set_index(["_pa", "_hh"])

    rows: list[dict[str, object]] = []
    for stub, code, name in SERVED_9_CROPS:
        sub = df[df["_crop"] == code]
        raw_hhs = set(zip(sub["_pa"], sub["_hh"]))
        n_convertible = int(sub["_kg"].notna().sum())
        n_unconverted = int((sub["_qty"].notna() & sub["_kg"].isna()).sum())
        by_hh = sub.groupby(["_pa", "_hh"])["_kg"]
        complete = by_hh.count() == by_hh.size()
        raw_kg = by_hh.sum()[complete]
        ao_prd = pd.to_numeric(ao_idx[f"{stub}prd94"], errors="coerce").dropna()
        ao_hhs = set(ao_prd.index)
        shared_kg = raw_kg.index.intersection(ao_prd.index)
        if len(shared_kg):
            matched = int(
                np.isclose(
                    raw_kg.loc[shared_kg],
                    ao_prd.loc[shared_kg],
                    rtol=rtol,
                    atol=atol,
                ).sum()
            )
            med_ratio = float(
                np.median(
                    (raw_kg.loc[shared_kg] / ao_prd.loc[shared_kg].replace(0, np.nan)).dropna()
                )
            ) if (ao_prd.loc[shared_kg] > 0).any() else np.nan
        else:
            matched = 0
            med_ratio = np.nan

        rows.append({
            "stub": stub,
            "crop_code": code,
            "crop_label": name,
            "raw_rows": int(len(sub)),
            "raw_hhs": int(len(raw_hhs)),
            "raw_convertible_rows": n_convertible,
            "raw_unconverted_rows": n_unconverted,
            "kg_incomplete_hhs": int((~complete).sum()),
            "ao_prd_hhs": int(len(ao_hhs)),
            "hh_overlap": int(len(raw_hhs & ao_hhs)),
            "kg_compared_hhs": int(len(shared_kg)),
            "kg_exact_match_hhs": matched,
            "median_raw_to_ao_ratio": med_ratio,
        })
    return pd.DataFrame(rows)


def summarize_raw_harvest_pulses(
    raw_harvest: pd.DataFrame,
    *,
    unit_to_kg: Mapping[int, float] | None = None,
    pa_col: str = "q1c",
    hh_col: str = "q5",
    crop_col: str = "q24_1",
    qty_col: str = "q24_1a",
    unit_col: str = "q24_1b",
) -> pd.DataFrame:
    """Count code 9 and other pulses in a raw Round-1 harvest table.

    ``convertible_sum_kg`` covers the convertible lines only, and is NaN with none.
    """
    factors = dict(ROUND1_METRIC_UNIT_KG if unit_to_kg is None else unit_to_kg)
    df = raw_harvest[[pa_col, hh_col, crop_col, qty_col, unit_col]].copy()
    df["_pa"] = pd.to_numeric(df[pa_col], errors="coerce")
    df["_hh"] = pd.to_numeric(df[hh_col], errors="coerce")
    df["_crop"] = _whole_codes(df[crop_col], crop_col)
    df["_qty"] = pd.to_numeric(df[qty_col], errors="coerce")
    df["_unit"] = _whole_codes(df[unit_col], unit_col)
    df = df.dropna(subset=["_pa", "_hh", "_crop"])
    df["_pa"] = df["_pa"].astype(int)
    df["_hh"] = df["_hh"].astype(int)
    df["_crop"] = df["_crop"].astype(int)
    df["_factor"] = df["_unit"].map(lambda u: factors.get(int(u), np.nan) if pd.notna(u) else np.nan)
    df["_kg"] = df["_qty"] * df["_factor"]

    rows: list[dict[str, object]] = []
    for code, label in ROUND1_PULSE_CODES.items():
        sub = df[df["_crop"] == code]
        hhs = set(zip(sub["_pa"], sub["_hh"]))
        pos = sub[sub["_qty"] > 0]
        conv = sub[sub["_kg"].notna() & (sub["_kg"] > 0)]
        unconv_units = sorted(
            int(u)
            for u in sub.loc[sub["_qty"].notna() & sub["_kg"].isna(), "_unit"].dropna().unique()
        )
        rows.append({
            "crop_code": code,
            "crop_label": label,
            "n_rows": int(len(sub)),
            "n_hhs": int(len(hhs)),
            "n_pos_qty_rows": int(len(pos)),
            "n_convertible_pos_rows": int(len(conv)),
            "convertible_sum_kg": float(conv["_kg"].sum(min_count=1)),
            "convertible_share": (len(conv) / len(pos)) if len(pos) else np.nan,
            "unconverted_unit_codes": unconv_units,
        })
    return pd.DataFrame(rows)


def inventory_ethiopiarhs_dvc(
    erhs_root: Path | None = None,
    cache_dir: Path | None = None,
) -> pd.DataFrame:
    """Inventory every ``.dvc`` pointer under ``EthiopiaRHS`` and its L1 presence."""
    root = Path(erhs_root) if erhs_root is not None else countries_root() / "EthiopiaRHS"
    cdir = _l1_cache_dir(cache_dir)
    present_md5s = (
        {p.parent.name + p.name for p in cdir.rglob("*") if p.is_file()}
        if cdir.is_dir()
        else set()
    )
    rows: list[dict[str, object]] = []
    for dvc_path in sorted(root.rglob("*.dvc")):
        rel = dvc_path.relative_to(root).as_posix()
        scope = rel.split("/")[0] if "/" in rel else "_root"
        doc = yaml.safe_load(dvc_path.read_text(encoding="utf-8")) or {}
        for out in doc.get("outs", []):
            md5 = str(out.get("md5", ""))
            rows.append({
                "rel_dvc": rel,
                "scope": scope,
                "target_path": str(out.get("path", "")),
                "md5": md5,
                "is_dir": md5.endswith(".dir"),
                "size": out.get("size"),
                "nfiles": out.get("nfiles"),
                "present_in_l1": md5 in present_md5s,
            })
    return pd.DataFrame(rows)


def check_archive_availability(
    erhs_root: Path | None = None,
    cache_dir: Path | None = None,
) -> dict[str, object]:
    """Check whether country-root ``_dataverse_archive.dvc`` is projected in L1."""
    root = Path(erhs_root) if erhs_root is not None else countries_root() / "EthiopiaRHS"
    dvc_path = root / _ARCHIVE_DVC_NAME
    if not dvc_path.exists():
        return {
            "dvc_exists": False,
            "archive_md5": None,
            "nfiles": 0,
            "archive_dir_in_l1": False,
            "r1p2s4t5_available": False,
        }
    doc = yaml.safe_load(dvc_path.read_text(encoding="utf-8")) or {}
    out = (doc.get("outs") or [{}])[0]
    md5 = str(out.get("md5", ""))
    blob = _blob_for_md5(md5, cache_dir)
    dir_in_l1 = blob.is_file()
    r1_available = False
    if dir_in_l1:
        # A DVC .dir file is a JSON list of {"md5": ..., "relpath": ...} entries.
        import json

        entries = json.loads(blob.read_text(encoding="utf-8"))
        for entry in entries:
            if entry.get("relpath") == _ARCHIVE_R1_HARVEST:
                r1_available = _blob_for_md5(str(entry["md5"]), cache_dir).is_file()
                break
    return {
        "dvc_exists": True,
        "archive_md5": md5,
        "nfiles": int(out.get("nfiles") or 0),
        "archive_dir_in_l1": dir_in_l1,
        "r1p2s4t5_available": r1_available,
    }


def read_held_sps_recodes(
    erhs_root: Path | None = None,
    cache_dir: Path | None = None,
) -> dict[str, dict[int, int]]:
    """Read the held Round-1 SPSS recode scripts from the L1 cache.

    None is written for the harvest questions (``q24_*``).  ``q16_5c`` and ``q16_5d`` are
    the item and unit of Part I, Section 6; ``q36_15b`` is a food-module item.
    """
    root = Path(erhs_root) if erhs_root is not None else countries_root() / "EthiopiaRHS"
    scripts = {
        "Codepridp1item1234.SPS": ("q16_5c", "item1234"),
        "Codepridc1item1234.SPS": ("q36_15b", "item1234"),
        "Codeunit1.SPS": ("q16_5d", None),
        "Codeunit1unit1234.SPS": ("q16_5d", "unit1234"),
    }
    out: dict[str, dict[int, int]] = {}
    for name, (source, into) in scripts.items():
        target = root / "1994a" / "Documentation" / name
        if cache_dir is None:
            local_tools._ensure_dvc_pulled(target)
        dvc_path = root / "1994a" / "Documentation" / f"{name}.dvc"
        doc = yaml.safe_load(dvc_path.read_text(encoding="utf-8"))
        md5 = str(doc["outs"][0]["md5"])
        blob = _blob_for_md5(md5, cache_dir)
        out[name] = parse_sps_recode(
            blob.read_text(encoding="utf-8", errors="replace"), source, into
        )
    return out


def _read_stata_dataset_label(blob: Path) -> str | None:
    """Extract Stata dataset ``file_label`` from binary header bytes without pyreadstat."""
    with blob.open("rb") as fh:
        head = fh.read(2048)
    if head.startswith(b"<stata_dta>"):
        m = re.search(rb"<label>(.*?)</label>", head, re.S)
        return m.group(1).decode("utf-8", errors="replace") if m else ""
    rel = head[0] if head else 0
    if rel == 105:
        raw = head[10:42]
    elif rel in (108, 110, 111, 113, 114, 115):
        raw = head[10:91]
    else:
        raise ValueError(f"Unsupported Stata release {rel} in {blob.name}")
    return raw.split(b"\x00", 1)[0].decode("latin-1")


def read_stata_file_labels(
    erhs_root: Path | None = None,
    cache_dir: Path | None = None,
) -> dict[str, str | None]:
    """Read Stata dataset ``file_label`` headers for all held ``area_output_*`` files."""
    root = Path(erhs_root) if erhs_root is not None else countries_root() / "EthiopiaRHS"
    targets = (
        "1994a/Data/area_output_94.tab",
        "1994b/Data/area_output_r2r3rev.tab",
        "1997/Data/area_output_97.tab",
        "2004/Data/area_output_04rev.tab",
        "2009/Data/erhs7_meher_area_output_cereals_2009.tab",
    )
    labels: dict[str, str | None] = {}
    for rel in targets:
        target = root / rel
        if cache_dir is None:
            local_tools._ensure_dvc_pulled(target)
        dvc_path = root / f"{rel}.dvc"
        doc = yaml.safe_load(dvc_path.read_text(encoding="utf-8"))
        md5 = str(doc["outs"][0]["md5"])
        blob = _blob_for_md5(md5, cache_dir)
        labels[rel] = _read_stata_dataset_label(blob)
    return labels


def run_full_audit() -> dict[str, object]:
    """Run the complete GH #1882 held-L1 audit for ``EthiopiaRHS`` ``1994a``."""
    erhs_root = countries_root() / "EthiopiaRHS"

    dvc_inv = inventory_ethiopiarhs_dvc(erhs_root)
    archive_status = check_archive_availability(erhs_root)
    sps_recodes = read_held_sps_recodes(erhs_root)
    file_labels = read_stata_file_labels(erhs_root)

    ao94 = local_tools.get_dataframe(
        erhs_root / "1994a" / "Data" / "area_output_94.tab",
        convert_categoricals=False,
        missing_codes=False,
    )
    land1 = local_tools.get_dataframe(
        erhs_root / "1994a" / "Data" / "land1all.tab",
        convert_categoricals=False,
        missing_codes=False,
    )
    demo = local_tools.get_dataframe(
        erhs_root / "1994a" / "Data" / "demo123.dta",
        convert_categoricals=False,
        missing_codes=False,
    )
    food1 = local_tools.get_dataframe(
        erhs_root / "1994a" / "Data" / "food1.dta",
        convert_categoricals=False,
        missing_codes=False,
    )

    joins = {
        "ao94_vs_demo": household_join_summary(
            ao94, demo, left_pa="q1c", left_hh="hhid", right_pa="q1c", right_hh="hhid"
        ),
        "land1_vs_demo": household_join_summary(
            land1, demo, left_pa="q1c", left_hh="q5", right_pa="q1c", right_hh="hhid"
        ),
        "land1_vs_ao94": household_join_summary(
            land1, ao94, left_pa="q1c", left_hh="q5", right_pa="q1c", right_hh="hhid"
        ),
        "food1_vs_demo": household_join_summary(
            food1, demo, left_pa="q1c", left_hh="q5", right_pa="q1c", right_hh="hhid"
        ),
    }

    ao94_key_identity = {
        **check_ao94_keys(ao94),
        "merge_counts": {
            int(k): int(v) for k, v in ao94["_merge"].value_counts(dropna=False).items()
        },
    }

    land_recon = reconcile_land_areas_with_aggregate(land1, ao94)
    land_pulses = summarize_land_pulses(land1)
    food_pulses, food_vs_land = summarize_food_pulses_vs_land(food1, land1)

    return {
        "dvc_inventory": dvc_inv,
        "archive_status": archive_status,
        "sps_recodes": sps_recodes,
        "stata_file_labels": file_labels,
        "joins": joins,
        "ao94_key_identity": ao94_key_identity,
        "land_reconciliation": land_recon,
        "land_pulses": land_pulses,
        "food_pulses": food_pulses,
        "food_vs_land_horsebeans": food_vs_land,
        "reference_period_docs": HARVEST_REFERENCE_PERIOD_DOCS,
    }

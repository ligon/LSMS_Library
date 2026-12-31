"""Read-only audit of EHCVM bone-in (103/104) and boneless (140/141) meat units (GH #2132).

:func:`run_meat_cut_audit` covers Burkina Faso, Mali and Niger in 2018-19 and 2021-22.
It counts Section 7B lines whose consumption and last purchase name opposite cuts, says
which of the heap pairs have usable unit weights, and compares prices.  Weights and their
flags are read through one product walk, the build's (:func:`lsms_library.ehcvm._nsu_walk`).

Prices are medians over product x (Region | Rural) cells (and size, for heaps), each cell
weighted alike.  They compare groups of purchases, not one vendor's two cuts.

:func:`assess_tas_fold_pooling` is separate and the runner does not call it.

No builder imports this module.  See
``.coder/ledger/2132-ehcvm-meat-bonein-boneless-units.md``.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from . import ehcvm, food_audit, local_tools, transformations as tr
from .paths import countries_root

#: EHCVM countries in the GH #2132 held-data audit scope.
AUDIT_COUNTRIES = ("Burkina_Faso", "Mali", "Niger")
#: EHCVM waves in the GH #2132 held-data audit scope.
AUDIT_WAVES = ("2018-19", "2021-22")

#: Shared EHCVM meat-cut unit codes (reused from ``food_audit``).
BONE_IN_UNIT_CODES = food_audit.BONE_IN_UNIT_CODES      # (103, 104)
BONELESS_UNIT_CODES = food_audit.BONELESS_UNIT_CODES    # (140, 141)
MEAT_HEAP_UNIT_CODES = food_audit.MEAT_HEAP_UNIT_CODES  # (104, 141)
MEAT_KG_UNIT_CODES = (103, 140)
MEAT_UNIT_CODES = (103, 104, 140, 141)

#: Canonical spellings probed against every EHCVM country's read-time ``u`` table.
#: Includes both ``en tas`` (``ehcvm_units.org`` / Mali) and ``au tas`` (Burkina
#: Faso 2021-22 / Niger / Benin / Cote d'Ivoire), plus Niger's 2021-22 prefixed forms.
MEAT_UNIT_PROBE_SPECS = (
    (103, "Avec os au Kg", "bone_in", "kg"),
    (103, "103. Avec os au Kg", "bone_in", "kg"),
    (104, "Avec os en tas", "bone_in", "heap"),
    (104, "Avec os au tas", "bone_in", "heap"),
    (104, "104. Avec os au tas", "bone_in", "heap"),
    (140, "Sans os au Kg", "boneless", "kg"),
    (140, "140. Sans os au Kg", "boneless", "kg"),
    (141, "Sans os au tas", "boneless", "heap"),
    (141, "141. Sans os au tas", "boneless", "heap"),
)


@dataclass(frozen=True)
class CutSwitchAudit:
    """Section 7B bone-in vs boneless switch screen and its counts."""

    rows: pd.DataFrame
    summary: dict[str, int]


@dataclass(frozen=True)
class CutPriceGap:
    """Unpaired and same-stratum paired bone-in vs boneless price & weight gaps."""

    by_kg: pd.DataFrame
    by_heap: pd.DataFrame
    paired_kg: dict[str, float | int]
    paired_heap: dict[str, float | int]


@dataclass(frozen=True)
class TasFoldPooling:
    """Downstream pooling metrics when bone-in and boneless units share served ``u``."""

    unitvalue_cells: pd.DataFrame
    kg_factor_sources: pd.DataFrame
    purchase_gap_imputed: pd.DataFrame
    nonpurchase_imputed: pd.DataFrame


def classify_meat_unit_cut(code) -> str | None:
    """Return ``'bone_in'`` for 103/104, ``'boneless'`` for 140/141, else ``None``.

    A fraction or an infinity is no unit code: 103.5 is ``None``, not bone-in.
    """
    if code is None or pd.isna(code):
        return None
    try:
        c = float(code)
    except (TypeError, ValueError):
        return None
    if c in BONE_IN_UNIT_CODES:
        return "bone_in"
    if c in BONELESS_UNIT_CODES:
        return "boneless"
    return None


def _exclusion_mask_for(country: str, wave: str, rows: pd.DataFrame) -> pd.Series:
    """Rows the build leaves out: GH #1707 (Mali 2018-19) and GH #2054 (Burkina 2021-22).

    A shortcut for the two rules, without the checks ``Mali/2018-19/_/mapping.py`` makes
    before it drops its block.  The column each rule reads must be there: without it the
    wave would look as if nothing were excluded.
    """
    mask = pd.Series(False, index=rows.index)
    if (country, wave) == ("Mali", "2018-19"):
        mask = rows["vague"].isna()
    elif (country, wave) == ("Burkina_Faso", "2021-22"):
        bill = pd.to_numeric(rows["s07bq08"], errors="coerce")
        mask = rows["component"].eq("Panel") & bill.eq(9999)
    return mask


def _codes(values: pd.Series) -> np.ndarray:
    """Integer codes; a blank or a fraction becomes -1, which no table holds."""
    v = pd.to_numeric(values, errors="coerce").astype(float)
    return v.where(v % 1 == 0, -1).astype("int64").to_numpy()


def _heap_cell_check(
    product: int,
    unit: int,
    size: int,
    weight: float,
    spread: dict[tuple[int, int, int], tuple[object, object]],
    product_walk: dict[int, list[int]],
) -> bool | None:
    """Whether a unit-weight cell is usable: ``True``, ``False``, or ``None`` for unknown.

    ``False``: a contributing table cell mixes scales (``several_scales``) or its graded
    sizes are out of order (``size_order == 'inverted'``).  ``None``: no positive weight,
    a product the walk does not reach, a contributing table product with no such cell, or
    sizes that could not be compared.
    """
    if not (np.isfinite(weight) and weight > 0):
        return None
    flags = [spread[key] for tc in product_walk.get(product, []) if (key := (tc, unit, size)) in spread]
    if not flags:
        return None
    if any((pd.notna(several) and several) or (pd.notna(order) and order == "inverted")
           for several, order in flags):
        return False
    if any(pd.isna(several) or pd.isna(order) for several, order in flags):
        return None
    return True


def annotate_cut_switches(
    screened: pd.DataFrame,
    *,
    nsu_weights: pd.Series | None = None,
    nsu_spread: pd.DataFrame | None = None,
    product_walk: dict[int, list[int]] | None = None,
) -> pd.DataFrame:
    """Add ``cut_direction``, ``pair_kind`` and ``physical_check_passed`` to a screened frame.

    ``product_walk`` is ``{product code in the wave: [product codes in the weight table]}``
    and must be the walk that keyed ``nsu_weights``.  Codes are never matched by number: a
    product the walk leaves out is unknown.  ``physical_check_passed`` is NA off the heap
    pairs and wherever :func:`_heap_cell_check` cannot tell; without ``nsu_spread`` or a
    walk that is every row.
    """
    out = screened.copy()
    p = _codes(out["s07bq01"])
    ua, za = _codes(out["s07bq03b"]), _codes(out["s07bq03c"])
    ub, zb = _codes(out["s07bq07b"]), _codes(out["s07bq07c"])
    is_sw = out["cut_switch"].fillna(False).to_numpy(dtype=bool)
    out["cut_direction"] = pd.array(
        np.select(
            [is_sw & np.isin(ua, BONE_IN_UNIT_CODES), is_sw & np.isin(ub, BONE_IN_UNIT_CODES)],
            ["bone_in_to_boneless", "boneless_to_bone_in"],
            default=None,
        ),
        dtype="string",
    )
    out["pair_kind"] = pd.array(
        np.select(
            [
                is_sw & np.isin(ua, MEAT_HEAP_UNIT_CODES) & np.isin(ub, MEAT_HEAP_UNIT_CODES),
                is_sw & np.isin(ua, MEAT_KG_UNIT_CODES) & np.isin(ub, MEAT_KG_UNIT_CODES),
                is_sw,
            ],
            ["both_heaps", "both_kg", "heap_vs_kg"],
            default=None,
        ),
        dtype="string",
    )
    passed = pd.Series(pd.NA, index=out.index, dtype="boolean")
    if nsu_weights is not None:
        w_cons = nsu_weights.reindex(pd.MultiIndex.from_arrays([p, ua, za])).to_numpy(dtype=float)
        w_last = nsu_weights.reindex(pd.MultiIndex.from_arrays([p, ub, zb])).to_numpy(dtype=float)
        out["nsu_kg_cons"] = w_cons
        out["nsu_kg_last"] = w_last
        spread = {} if nsu_spread is None else {
            key: flags for key, flags in zip(
                nsu_spread.index, zip(nsu_spread["several_scales"], nsu_spread["size_order"]))
        }
        for k in np.flatnonzero(out["both_heaps"].fillna(False).to_numpy(dtype=bool)):
            sides = [
                _heap_cell_check(int(p[k]), int(ua[k]), int(za[k]), w_cons[k], spread, product_walk or {}),
                _heap_cell_check(int(p[k]), int(ub[k]), int(zb[k]), w_last[k], spread, product_walk or {}),
            ]
            if False in sides:
                passed.iloc[k] = False
            elif None not in sides:
                passed.iloc[k] = True
    out["physical_check_passed"] = passed
    return out


def detect_cut_switches(
    frame: pd.DataFrame,
    labels: pd.DataFrame,
    *,
    exclude_mask: pd.Series | np.ndarray | None = None,
    nsu_weights: pd.Series | None = None,
    nsu_spread: pd.DataFrame | None = None,
    product_walk: dict[int, list[int]] | None = None,
) -> CutSwitchAudit:
    """Screen Section 7B rows for opposing bone-in (103/104) vs boneless (140/141) switches.

    Reuses :func:`lsms_library.food_audit.screen_last_purchases` (no reinvention of
    ``#876`` eligibility, ``purchased_remainder``, ``cut_switch``, or ``both_heaps``),
    optionally filters excluded records (``#1707`` / ``#2054``), and attaches
    ``cut_direction``, ``pair_kind`` and ``physical_check_passed``
    (:func:`annotate_cut_switches`, which the held audit uses too).
    """
    screened = food_audit.screen_last_purchases(frame, labels).rows
    if exclude_mask is not None:
        excl = pd.Series(exclude_mask, index=frame.index).fillna(False).to_numpy(dtype=bool)
        screened = screened.loc[~excl]
    screened = annotate_cut_switches(
        screened, nsu_weights=nsu_weights, nsu_spread=nsu_spread, product_walk=product_walk
    )
    return CutSwitchAudit(rows=screened, summary=summarize_cut_switches(screened))


def summarize_cut_switches(screened: pd.DataFrame) -> dict[str, int]:
    """Count cut switches with a positive purchased remainder, by kind and check result."""
    sw = screened["cut_switch"].fillna(False).to_numpy(dtype=bool)
    rem = pd.to_numeric(screened["purchased_remainder"], errors="coerce").fillna(0).to_numpy(dtype=float) > 0
    hit = sw & rem
    heaps = hit & screened["both_heaps"].fillna(False).to_numpy(dtype=bool)
    pk = screened["pair_kind"].astype("string")
    phys = heaps & screened["physical_check_passed"].fillna(False).to_numpy(dtype=bool)
    unknown = heaps & screened["physical_check_passed"].isna().to_numpy(dtype=bool)
    valued = hit & screened["valued_876"].fillna(False).to_numpy(dtype=bool)
    return {
        "paid_cut_switches": int(sw.sum()),
        "with_remainder": int(hit.sum()),
        "both_heaps": int(heaps.sum()),
        "both_kg": int((hit & pk.eq("both_kg").fillna(False).to_numpy()).sum()),
        "heap_vs_kg": int((hit & pk.eq("heap_vs_kg").fillna(False).to_numpy()).sum()),
        "both_heaps_physical_ok": int(phys.sum()),
        "both_heaps_physical_unknown": int(unknown.sum()),
        "valued_876": int(valued.sum()),
    }


def audit_unit_label_folding(country: str) -> pd.DataFrame:
    """Inspect how ``country``'s read-time ``u`` table maps the probe labels.

    A label the table does not list passes through, so ``preserves_cut`` says the table
    does not fold that spelling.  It does not say that the country's files use it.
    Guinea-Bissau's files are in Portuguese, so these French labels say nothing about it.
    """
    raw_labels = [spec[1] for spec in MEAT_UNIT_PROBE_SPECS]
    served = list(ehcvm.served_unit_labels(country, raw_labels))
    rows = []
    for (code, raw, cut, measure), out in zip(MEAT_UNIT_PROBE_SPECS, served):
        out_str = str(out)
        folds_to_tas = measure == "heap" and out_str.strip().lower() == "tas"
        folds_to_kg = measure == "kg" and out_str.strip().lower() == "kg"
        rows.append({
            "country": country,
            "code": code,
            "raw_label": raw,
            "cut": cut,
            "measure": measure,
            "served_label": out_str,
            "folds_to_tas": folds_to_tas,
            "folds_to_kg": folds_to_kg,
            "preserves_cut": not (folds_to_tas or folds_to_kg),
        })
    return pd.DataFrame(rows)


def audit_all_ehcvm_u_tables() -> pd.DataFrame:
    """Which probe labels each EHCVM country's ``u`` table folds (:func:`audit_unit_label_folding`)."""
    rows = []
    for country in ehcvm.EHCVM_COUNTRIES:
        tbl = audit_unit_label_folding(country)
        by_raw = tbl.set_index("raw_label")["served_label"].to_dict()
        folds_104_au = by_raw["Avec os au tas"] == "Tas"
        folds_104_en = by_raw["Avec os en tas"] == "Tas"
        folds_141 = by_raw["Sans os au tas"] == "Tas"
        folds_103 = by_raw["Avec os au Kg"] == "Kg"
        folds_140 = by_raw["Sans os au Kg"] == "Kg"
        if folds_104_au and folds_104_en and folds_141:
            heap_policy = "folds_both_heaps_to_Tas"
        elif folds_104_au != folds_104_en and folds_141:
            heap_policy = "asymmetric_au_vs_en_tas_fold"
        elif by_raw["Sans os au tas"] not in (by_raw["Avec os au tas"], by_raw["Avec os en tas"]):
            heap_policy = "preserves_distinct_cuts"
        else:
            heap_policy = "other"
        rows.append({
            "country": country,
            "served_103": by_raw["Avec os au Kg"],
            "served_104_en": by_raw["Avec os en tas"],
            "served_104_au": by_raw["Avec os au tas"],
            "served_140": by_raw["Sans os au Kg"],
            "served_141": by_raw["Sans os au tas"],
            "folds_kg_cuts": folds_103 and folds_140,
            "folds_heap_cuts_all": folds_104_au and folds_104_en and folds_141,
            "asymmetric_104_en_vs_au": folds_104_au != folds_104_en,
            "heap_policy": heap_policy,
        })
    return pd.DataFrame(rows)


def measure_cut_price_and_weight_gap(
    paid_rows: pd.DataFrame,
    *,
    product_col: str = "product",
    unit_col: str = "unit",
    size_col: str = "size",
    stratum_col: str = "stratum",
    unit_value_col: str = "unit_value",
    nsu_kg_col: str = "nsu_kg",
) -> CutPriceGap:
    """Compare bone-in and boneless prices, pooled and within product x stratum cells.

    The ``paired_*`` figures are medians over cells holding both cuts, each cell weighted
    alike.  Rows with no stratum enter the pooled tables only.  A purchase in a kilogram
    unit is priced per nominal kilogram.

    Accepts a DataFrame of paid last-purchase rows on meat products carrying
    numeric unit codes (``100, 103, 104, 140, 141``), size codes, stratum labels,
    unit values (FCFA per reported unit), and NSU weights in kg (``nsu_kg``;
    kg-denominated codes ``100, 103, 140`` at size 0 use ``1.0`` kg).
    """
    df = paid_rows.copy()
    df["_u"] = pd.to_numeric(df[unit_col], errors="coerce").astype("Int64")
    df["_z"] = pd.to_numeric(df[size_col], errors="coerce").fillna(-1).astype("Int64")
    df["_uv"] = pd.to_numeric(df[unit_value_col], errors="coerce").astype(float)
    nsu = pd.to_numeric(df[nsu_kg_col], errors="coerce").astype(float) if nsu_kg_col in df else pd.Series(np.nan, index=df.index)
    kg_per_u = np.where(df["_u"].isin([100, 103, 140]) & df["_z"].eq(0), 1.0, nsu)
    df["_nsu_g"] = nsu * 1000.0
    df["_fcfa_kg"] = df["_uv"] / kg_per_u

    kg_sub = df[df["_u"].isin([100, 103, 140]) & df["_z"].eq(0) & np.isfinite(df["_fcfa_kg"]) & (df["_fcfa_kg"] > 0)]
    if len(kg_sub):
        by_kg = (
            kg_sub.groupby([product_col, "_u"], sort=True)
            .agg(
                n=("_fcfa_kg", "size"),
                median_fcfa_kg=("_fcfa_kg", "median"),
                q25_fcfa_kg=("_fcfa_kg", lambda s: float(s.quantile(0.25))),
                q75_fcfa_kg=("_fcfa_kg", lambda s: float(s.quantile(0.75))),
            )
            .reset_index()
            .rename(columns={"_u": "unit"})
        )
    else:
        by_kg = pd.DataFrame(columns=[product_col, "unit", "n", "median_fcfa_kg", "q25_fcfa_kg", "q75_fcfa_kg"])

    paired_kg: dict[str, float | int] = {"cells": 0, "median_diff_fcfa_kg": np.nan, "median_ratio": np.nan}
    kg_pair_src = kg_sub[kg_sub["_u"].isin([103, 140])]
    if len(kg_pair_src) and stratum_col in kg_pair_src.columns:
        piv = kg_pair_src.groupby([product_col, stratum_col, "_u"])["_fcfa_kg"].median().unstack("_u")
        if 103 in piv.columns and 140 in piv.columns:
            both = piv.dropna(subset=[103, 140])
            if len(both):
                paired_kg = {
                    "cells": int(len(both)),
                    "median_103_fcfa_kg": float(both[103].median()),
                    "median_140_fcfa_kg": float(both[140].median()),
                    "median_diff_fcfa_kg": float((both[140] - both[103]).median()),
                    "median_ratio": float((both[140] / both[103]).median()),
                }

    hp_sub = df[df["_u"].isin([104, 141]) & np.isfinite(df["_uv"]) & (df["_uv"] > 0)]
    if len(hp_sub):
        by_heap = (
            hp_sub.groupby([product_col, "_z", "_u"], sort=True)
            .agg(
                n=("_uv", "size"),
                median_fcfa_heap=("_uv", "median"),
                nsu_median_g=("_nsu_g", "median"),
                median_fcfa_kg=("_fcfa_kg", "median"),
            )
            .reset_index()
            .rename(columns={"_z": "size", "_u": "unit"})
        )
    else:
        by_heap = pd.DataFrame(columns=[product_col, "size", "unit", "n", "median_fcfa_heap", "nsu_median_g", "median_fcfa_kg"])

    paired_heap: dict[str, float | int] = {
        "cells": 0,
        "median_diff_fcfa_heap": np.nan,
        "median_ratio_heap": np.nan,
        "kg_cells": 0,
        "median_diff_fcfa_kg": np.nan,
        "median_ratio_kg": np.nan,
    }
    if len(hp_sub) and stratum_col in hp_sub.columns:
        piv_u = hp_sub.groupby([product_col, "_z", stratum_col, "_u"])["_uv"].median().unstack("_u")
        piv_k = hp_sub.groupby([product_col, "_z", stratum_col, "_u"])["_fcfa_kg"].median().unstack("_u")
        if 104 in piv_u.columns and 141 in piv_u.columns:
            both_u = piv_u.dropna(subset=[104, 141])
            if len(both_u):
                paired_heap["cells"] = int(len(both_u))
                paired_heap["median_diff_fcfa_heap"] = float((both_u[141] - both_u[104]).median())
                paired_heap["median_ratio_heap"] = float((both_u[141] / both_u[104]).median())
        if 104 in piv_k.columns and 141 in piv_k.columns:
            both_k = piv_k.dropna(subset=[104, 141])
            if len(both_k):
                paired_heap["kg_cells"] = int(len(both_k))
                paired_heap["median_diff_fcfa_kg"] = float((both_k[141] - both_k[104]).median())
                paired_heap["median_ratio_kg"] = float((both_k[141] / both_k[104]).median())

    return CutPriceGap(by_kg=by_kg, by_heap=by_heap, paired_kg=paired_kg, paired_heap=paired_heap)


def assess_tas_fold_pooling(
    food_acquired: pd.DataFrame,
    *,
    geo: pd.DataFrame | None = None,
    threshold: int = 10,
) -> TasFoldPooling:
    """Tabulate prices, kg factors and median valuations by served ``(t, j, u)``.

    On a synthetic frame, built with and without the fold, this shows how pooling can move
    a median.  A served frame no longer holds the cut once ``u`` is folded, so there the
    tables show what is pooled, not which cut priced which row.
    """
    fp_u = tr.food_prices_from_acquired(food_acquired, units="unitvalue")
    if len(fp_u):
        uv_df = pd.DataFrame({
            "t": fp_u.index.get_level_values("t").astype(str),
            "j": fp_u.index.get_level_values("j").astype(str),
            "u": fp_u.index.get_level_values("u").astype(str),
            "Price": fp_u["Price"].to_numpy(dtype=float),
        })
        unitvalue_cells = (
            uv_df.groupby(["t", "j", "u"], sort=True)["Price"]
            .agg(n="size", median_price="median", min_price="min", max_price="max")
            .reset_index()
        )
    else:
        unitvalue_cells = pd.DataFrame(columns=["t", "j", "u", "n", "median_price", "min_price", "max_price"])

    kgf = tr.food_kg_factors(food_acquired)
    kg_df = pd.DataFrame({
        "t": food_acquired.index.get_level_values("t").astype(str),
        "j": food_acquired.index.get_level_values("j").astype(str),
        "u": food_acquired.index.get_level_values("u").astype(str),
        "KgFactorSource": kgf["KgFactorSource"].astype(str).to_numpy(),
        "kg_per_unit": kgf["kg_per_unit"].to_numpy(dtype=float),
    })
    kg_factor_sources = (
        kg_df.groupby(["t", "j", "u", "KgFactorSource"], sort=True)["kg_per_unit"]
        .agg(rows="size", median_kg="median")
        .reset_index()
    )

    def _summarize_val(valued: pd.DataFrame, target_source: str) -> pd.DataFrame:
        src = valued["ValuationSource"].astype(str).to_numpy()
        keep = src == target_source
        if not keep.any():
            return pd.DataFrame(columns=["t", "j", "u", "s", "rows", "median_valuation_price"])
        vdf = pd.DataFrame({
            "t": food_acquired.index.get_level_values("t").astype(str)[keep],
            "j": food_acquired.index.get_level_values("j").astype(str)[keep],
            "u": food_acquired.index.get_level_values("u").astype(str)[keep],
            "s": food_acquired.index.get_level_values("s").astype(str)[keep],
            "valuation_price": valued["valuation_price"].to_numpy(dtype=float)[keep],
        })
        return (
            vdf.groupby(["t", "j", "u", "s"], sort=True)["valuation_price"]
            .agg(rows="size", median_valuation_price="median")
            .reset_index()
        )

    pg_val = tr.food_acquired_valued(food_acquired, "purchase_gap_median", geo=geo, threshold=threshold)
    mp_val = tr.food_acquired_valued(food_acquired, "median_price", geo=geo, threshold=threshold)
    return TasFoldPooling(
        unitvalue_cells=unitvalue_cells,
        kg_factor_sources=kg_factor_sources,
        purchase_gap_imputed=_summarize_val(pg_val, "purchase_gap_median"),
        nonpurchase_imputed=_summarize_val(mp_val, "median_price"),
    )


def _product_walk(country: str, wave: str) -> dict[int, list[int]]:
    """``{product code in the wave: [codes in the weight table]}``, as ``ehcvm._nsu_read`` walks.

    A product the weight table does not weigh is not in it.
    """
    spec = ehcvm.NSU_TABLES[country]
    path = countries_root() / country / ehcvm.NSU_TABLE_WAVE / "Data" / spec["table"]
    tab = local_tools.get_dataframe(path, convert_categoricals=False)
    if wave == ehcvm.NSU_TABLE_WAVE:
        return {int(c): [int(c)] for c in tab[spec["product"]].dropna().unique()}
    walk = ehcvm._nsu_walk(country, wave, tab)
    return {int(c): sorted(int(x) for x in g["table_code"]) for c, g in walk.groupby("wave_code")}


def _product_labels(country: str, wave: str, products: set[int]) -> dict[int, str]:
    """``products``' labels, which every Section 7B file of the wave must agree on."""
    labels: dict[int, str] = {}
    for _, path in food_audit._section_7b_files(country, wave):
        named = local_tools.get_categorical_mapping(str(path)).get("s07bq01", {})
        for code, name in named.items():
            if int(code) in products and labels.setdefault(int(code), str(name).strip()) != str(name).strip():
                raise ValueError(f"{country} {wave}: product {code} is labelled two ways")
    return labels


def audit_country_wave(country: str, wave: str) -> dict[str, object]:
    """Run the GH #2132 Section 7B cut-switch & price-gap audit on one held country-wave."""
    from .country import Country

    scr = food_audit.last_purchase_screen(country, waves=[wave])
    raw_rows = scr.rows
    excl = _exclusion_mask_for(country, wave, raw_rows)
    _, nsu_weights, _, _ = ehcvm._nsu_read(country, wave)
    # last_purchase_screen has screened each source file with that wave's own labels, so
    # its rows are annotated here, not screened a second time.
    kept = annotate_cut_switches(
        raw_rows.loc[~excl],
        nsu_weights=nsu_weights,
        nsu_spread=food_audit.ehcvm_unit_weight_spread(country),
        product_walk=_product_walk(country, wave),
    )

    summary = {"country": country, "wave": wave, "excluded_rows": int(excl.sum()), **summarize_cut_switches(kept)}

    # Prices on paid last purchases of products sold in any of the four meat units
    cf = Country(country).cluster_features(waves=[wave]).xs(wave, level="t")
    grappe_stratum = (cf["Region"].astype(str) + " | " + cf["Rural"].astype(str)).to_dict()
    meat_prods = set(
        kept.loc[
            kept["s07bq03b"].isin(MEAT_UNIT_CODES) | kept["s07bq07b"].isin(MEAT_UNIT_CODES),
            "s07bq01",
        ].dropna().astype(int)
    )
    paid_meat = kept[kept["paid"] & kept["s07bq01"].isin(meat_prods) & kept["s07bq07b"].isin([100, *MEAT_UNIT_CODES])].copy()
    p_labs = _product_labels(country, wave, meat_prods)
    paid_meat["product"] = paid_meat["s07bq01"].astype(int).map(lambda x: p_labs.get(x, str(x)))
    paid_meat["stratum"] = paid_meat["grappe"].map(lambda g: grappe_stratum.get(str(int(g)) if pd.notna(g) else "", pd.NA))
    pm_codes = [
        paid_meat["s07bq01"].astype(int).to_numpy(),
        paid_meat["s07bq07b"].astype(int).to_numpy(),
        paid_meat["s07bq07c"].fillna(-1).astype(int).to_numpy(),
    ]
    paid_meat["nsu_kg"] = nsu_weights.reindex(pd.MultiIndex.from_arrays(pm_codes)).to_numpy(dtype=float)
    price_gap = measure_cut_price_and_weight_gap(
        paid_meat,
        product_col="product",
        unit_col="s07bq07b",
        size_col="s07bq07c",
        stratum_col="stratum",
        unit_value_col="unit_value",
        nsu_kg_col="nsu_kg",
    )
    summary["paid_meat_rows"] = len(paid_meat)
    summary["paid_meat_rows_no_stratum"] = int(paid_meat["stratum"].isna().sum())
    return {
        "country": country,
        "wave": wave,
        "summary": summary,
        "price_gap": price_gap,
    }


def run_meat_cut_audit(
    countries: tuple[str, ...] = AUDIT_COUNTRIES,
    waves: tuple[str, ...] = AUDIT_WAVES,
) -> tuple[pd.DataFrame, dict[tuple[str, str], CutPriceGap]]:
    """Run :func:`audit_country_wave` across all requested ``(country, wave)`` cells."""
    summaries = []
    gaps: dict[tuple[str, str], CutPriceGap] = {}
    for country in countries:
        for wave in waves:
            res = audit_country_wave(country, wave)
            summaries.append(res["summary"])
            gaps[(country, wave)] = res["price_gap"]
    return pd.DataFrame(summaries), gaps

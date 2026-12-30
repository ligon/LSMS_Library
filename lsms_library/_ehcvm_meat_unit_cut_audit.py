"""Read-only audit of EHCVM bone-in (103/104) vs boneless (140/141) meat units (GH #2132).

Diagnostic and verification helpers anchored on
``.coder/ledger/2132-ehcvm-meat-bonein-boneless-units.md``.

Deliberately NOT imported by ``lsms_library/__init__.py``, ``country.py``,
``ehcvm.py``, ``transformations.py``, ``build_transforms.py``, or any country
build module: zero ``Country._table_cache_hash`` and zero ``Wave._input_hash``
values move, and no served table is modified.  All survey reads go through
sanctioned library loaders (``local_tools.get_dataframe``,
``local_tools.get_categorical_mapping``, ``food_audit``, ``ehcvm``, ``Country``).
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
    """Section 7B bone-in vs boneless switch screen and aggregate counts."""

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
    """Return ``'bone_in'`` for 103/104, ``'boneless'`` for 140/141, else ``None``."""
    if code is None or pd.isna(code):
        return None
    try:
        c = int(float(code))
    except (TypeError, ValueError):
        return None
    if c in BONE_IN_UNIT_CODES:
        return "bone_in"
    if c in BONELESS_UNIT_CODES:
        return "boneless"
    return None


def _exclusion_mask_for(country: str, wave: str, rows: pd.DataFrame) -> pd.Series:
    """Apply registered GH #1707 (Mali 2018-19) and GH #2054 (Burkina 2021-22) exclusions."""
    mask = pd.Series(False, index=rows.index)
    if (country, wave) == ("Mali", "2018-19") and "vague" in rows.columns:
        mask = rows["vague"].isna()
    elif (country, wave) == ("Burkina_Faso", "2021-22"):
        comp = rows["component"] if "component" in rows.columns else pd.Series("", index=rows.index)
        bill = pd.to_numeric(rows["s07bq08"], errors="coerce")
        mask = comp.eq("Panel") & bill.eq(9999)
    return mask


def detect_cut_switches(
    frame: pd.DataFrame,
    labels: pd.DataFrame,
    *,
    exclude_mask: pd.Series | np.ndarray | None = None,
    nsu_weights: pd.Series | None = None,
    nsu_spread: pd.DataFrame | None = None,
    product_crosswalk: dict[int, list[int]] | None = None,
) -> CutSwitchAudit:
    """Screen Section 7B rows for opposing bone-in (103/104) vs boneless (140/141) switches.

    Reuses :func:`lsms_library.food_audit.screen_last_purchases` (no reinvention of
    ``#876`` eligibility, ``purchased_remainder``, ``cut_switch``, or ``both_heaps``),
    optionally filters excluded records (``#1707`` / ``#2054``), and attaches
    ``cut_direction``, ``pair_kind``, and ``physical_check_passed`` (when ``nsu_weights``
    and ``nsu_spread`` are provided).
    """
    screened = food_audit.screen_last_purchases(frame, labels).rows
    if exclude_mask is not None:
        excl = pd.Series(exclude_mask, index=frame.index).fillna(False).to_numpy(dtype=bool)
        screened = screened.loc[~excl].copy()
    else:
        screened = screened.copy()

    a = pd.to_numeric(screened["s07bq03b"], errors="coerce").to_numpy(dtype=float)
    b = pd.to_numeric(screened["s07bq07b"], errors="coerce").to_numpy(dtype=float)
    is_sw = screened["cut_switch"].fillna(False).to_numpy(dtype=bool)
    a_bone = np.isin(a, BONE_IN_UNIT_CODES)
    b_bone = np.isin(b, BONE_IN_UNIT_CODES)
    a_heap = np.isin(a, MEAT_HEAP_UNIT_CODES)
    b_heap = np.isin(b, MEAT_HEAP_UNIT_CODES)
    a_kg = np.isin(a, MEAT_KG_UNIT_CODES)
    b_kg = np.isin(b, MEAT_KG_UNIT_CODES)

    direction = np.select(
        [is_sw & a_bone, is_sw & b_bone],
        ["bone_in_to_boneless", "boneless_to_bone_in"],
        default=None,
    )
    pair_kind = np.select(
        [is_sw & a_heap & b_heap, is_sw & a_kg & b_kg, is_sw],
        ["both_heaps", "both_kg", "heap_vs_kg"],
        default=None,
    )
    screened["cut_direction"] = pd.array(direction, dtype="string")
    screened["pair_kind"] = pd.array(pair_kind, dtype="string")

    # Optional #1452 physical-check gating on both sides' NSU cells.
    if nsu_weights is not None:
        p = pd.to_numeric(screened["s07bq01"], errors="coerce").fillna(-1).astype("int64").to_numpy()
        ua = pd.to_numeric(screened["s07bq03b"], errors="coerce").fillna(-1).astype("int64").to_numpy()
        za = pd.to_numeric(screened["s07bq03c"], errors="coerce").fillna(-1).astype("int64").to_numpy()
        ub = pd.to_numeric(screened["s07bq07b"], errors="coerce").fillna(-1).astype("int64").to_numpy()
        zb = pd.to_numeric(screened["s07bq07c"], errors="coerce").fillna(-1).astype("int64").to_numpy()
        w_cons = nsu_weights.reindex(pd.MultiIndex.from_arrays([p, ua, za])).to_numpy(dtype=float)
        w_last = nsu_weights.reindex(pd.MultiIndex.from_arrays([p, ub, zb])).to_numpy(dtype=float)
        screened["nsu_kg_cons"] = w_cons
        screened["nsu_kg_last"] = w_last

        def _cell_physical_ok(prod_codes, unit_codes, size_codes, weights_arr):
            ok = np.isfinite(weights_arr) & (weights_arr > 0)
            if nsu_spread is None:
                return ok
            bad_cells = set(nsu_spread.index[nsu_spread["several_scales"].fillna(False)])
            inv_pu = set(
                nsu_spread.index[nsu_spread["size_order"].eq("inverted").fillna(False)]
                .droplevel("size")
            )
            out = np.zeros(len(prod_codes), dtype=bool)
            for idx, (pc, uc, sc, fin) in enumerate(zip(prod_codes, unit_codes, size_codes, ok)):
                if not fin:
                    continue
                t_codes = product_crosswalk.get(int(pc), [int(pc)]) if product_crosswalk else [int(pc)]
                if not t_codes:
                    continue
                cell_ok = True
                for tc in t_codes:
                    if (tc, int(uc), int(sc)) in bad_cells or (tc, int(uc)) in inv_pu:
                        cell_ok = False
                        break
                out[idx] = cell_ok
            return out

        cons_ok = _cell_physical_ok(p, ua, za, w_cons)
        last_ok = _cell_physical_ok(p, ub, zb, w_last)
        both_heaps_arr = screened["both_heaps"].fillna(False).to_numpy(dtype=bool)
        phys_ok = both_heaps_arr & cons_ok & last_ok
        screened["physical_check_passed"] = pd.arrays.BooleanArray(phys_ok, ~both_heaps_arr)
    else:
        screened["physical_check_passed"] = pd.Series(pd.NA, index=screened.index, dtype="boolean")

    return CutSwitchAudit(rows=screened, summary=summarize_cut_switches(screened))


def summarize_cut_switches(screened: pd.DataFrame) -> dict[str, int]:
    """Aggregate cut-switch counts without exposing household identifiers."""
    sw = screened["cut_switch"].fillna(False).to_numpy(dtype=bool)
    rem = pd.to_numeric(screened["purchased_remainder"], errors="coerce").fillna(0).to_numpy(dtype=float) > 0
    hit = sw & rem
    heaps = hit & screened["both_heaps"].fillna(False).to_numpy(dtype=bool)
    pk = screened["pair_kind"].astype("string")
    phys = heaps & screened["physical_check_passed"].fillna(False).to_numpy(dtype=bool)
    valued = hit & screened["valued_876"].fillna(False).to_numpy(dtype=bool)
    return {
        "paid_cut_switches": int(sw.sum()),
        "with_remainder": int(hit.sum()),
        "both_heaps": int(heaps.sum()),
        "both_kg": int((hit & pk.eq("both_kg").fillna(False).to_numpy()).sum()),
        "heap_vs_kg": int((hit & pk.eq("heap_vs_kg").fillna(False).to_numpy()).sum()),
        "both_heaps_physical_ok": int(phys.sum()),
        "valued_876": int(valued.sum()),
    }


def audit_unit_label_folding(country: str) -> pd.DataFrame:
    """Inspect how ``country``'s read-time ``u`` table maps EHCVM meat-cut labels."""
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
    """Summarize meat-cut ``u``-table folding across all eight EHCVM countries."""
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
        else:
            heap_policy = "preserves_distinct_cuts"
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
    """Measure unpaired and same-stratum paired bone-in vs boneless price & weight gaps.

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
    """Assess downstream pooling on ``food_prices``, ``food_kg_factors``, and median valuation.

    Works on either synthetic ``food_acquired`` frames or served ``Country`` frames.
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


def _wave_product_crosswalk(country: str, wave: str) -> dict[int, list[int]] | None:
    """Return ``{wave_product_code: [table_product_codes]}`` for 2018-19 NSU lookup."""
    if wave == ehcvm.NSU_TABLE_WAVE:
        return None
    from .country import Country, _categorical_key_column

    spec = ehcvm.NSU_TABLES[country]
    root = countries_root() / country
    w_src = root / wave / "Data" / spec["sources"][wave]
    t_src = root / ehcvm.NSU_TABLE_WAVE / "Data" / spec["sources"][ehcvm.NSU_TABLE_WAVE]
    w_labs = local_tools.get_categorical_mapping(str(w_src)).get("s07bq01", {})
    t_labs = local_tools.get_categorical_mapping(str(t_src)).get("s07bq01", {})
    t_map = {int(k): [v] for k, v in t_labs.items()}
    hf = Country(country).categorical_mapping.get("harmonize_food")
    harm = None
    if hf is not None and "Preferred Label" in hf.columns:
        kcol = _categorical_key_column(hf)
        if kcol is not None:
            harm = {
                ehcvm._label_key(k): v
                for k, v in zip(hf[kcol], hf["Preferred Label"])
                if isinstance(k, str) and isinstance(v, str) and ehcvm._label_key(k)
            }
    xwalk = ehcvm.nsu_product_crosswalk(w_labs, t_map, harm)
    return {int(w_code): sorted(g["table_code"].astype(int).tolist()) for w_code, g in xwalk.groupby("wave_code")}


def audit_country_wave(country: str, wave: str) -> dict[str, object]:
    """Run the GH #2132 Section 7B cut-switch & price-gap audit on one held country-wave."""
    from .country import Country

    scr = food_audit.last_purchase_screen(country, waves=[wave])
    raw_rows = scr.rows
    excl = _exclusion_mask_for(country, wave, raw_rows)
    _, nsu_weights, _, _ = ehcvm._nsu_read(country, wave)
    nsu_spread = food_audit.ehcvm_unit_weight_spread(country)
    xwalk = _wave_product_crosswalk(country, wave)

    # Re-screen via detect_cut_switches? last_purchase_screen already ran screen_last_purchases
    # per component file with wave formatters; attach direction, pair_kind, and #1452 checks
    # directly onto the screened rows so multi-component waves (Burkina 2021-22) preserve component!
    kept = raw_rows.loc[~excl].copy()
    a = pd.to_numeric(kept["s07bq03b"], errors="coerce").to_numpy(dtype=float)
    b = pd.to_numeric(kept["s07bq07b"], errors="coerce").to_numpy(dtype=float)
    is_sw = kept["cut_switch"].fillna(False).to_numpy(dtype=bool)
    a_bone = np.isin(a, BONE_IN_UNIT_CODES)
    b_bone = np.isin(b, BONE_IN_UNIT_CODES)
    a_heap = np.isin(a, MEAT_HEAP_UNIT_CODES)
    b_heap = np.isin(b, MEAT_HEAP_UNIT_CODES)
    a_kg = np.isin(a, MEAT_KG_UNIT_CODES)
    b_kg = np.isin(b, MEAT_KG_UNIT_CODES)
    kept["cut_direction"] = pd.array(
        np.select([is_sw & a_bone, is_sw & b_bone], ["bone_in_to_boneless", "boneless_to_bone_in"], default=None),
        dtype="string",
    )
    kept["pair_kind"] = pd.array(
        np.select([is_sw & a_heap & b_heap, is_sw & a_kg & b_kg, is_sw], ["both_heaps", "both_kg", "heap_vs_kg"], default=None),
        dtype="string",
    )
    p = pd.to_numeric(kept["s07bq01"], errors="coerce").fillna(-1).astype("int64").to_numpy()
    ua = pd.to_numeric(kept["s07bq03b"], errors="coerce").fillna(-1).astype("int64").to_numpy()
    za = pd.to_numeric(kept["s07bq03c"], errors="coerce").fillna(-1).astype("int64").to_numpy()
    ub = pd.to_numeric(kept["s07bq07b"], errors="coerce").fillna(-1).astype("int64").to_numpy()
    zb = pd.to_numeric(kept["s07bq07c"], errors="coerce").fillna(-1).astype("int64").to_numpy()
    w_cons = nsu_weights.reindex(pd.MultiIndex.from_arrays([p, ua, za])).to_numpy(dtype=float)
    w_last = nsu_weights.reindex(pd.MultiIndex.from_arrays([p, ub, zb])).to_numpy(dtype=float)
    kept["nsu_kg_cons"] = w_cons
    kept["nsu_kg_last"] = w_last

    bad_cells = set(nsu_spread.index[nsu_spread["several_scales"].fillna(False)])
    inv_pu = set(
        nsu_spread.index[nsu_spread["size_order"].eq("inverted").fillna(False)]
        .droplevel("size")
    )
    both_heaps_arr = kept["both_heaps"].fillna(False).to_numpy(dtype=bool)
    phys_ok = np.zeros(len(kept), dtype=bool)
    for idx in np.flatnonzero(both_heaps_arr):
        if not (np.isfinite(w_cons[idx]) and w_cons[idx] > 0 and np.isfinite(w_last[idx]) and w_last[idx] > 0):
            continue
        t_codes = xwalk.get(int(p[idx]), [int(p[idx])]) if xwalk is not None else [int(p[idx])]
        if not t_codes:
            continue
        ok = True
        for tc in t_codes:
            if ((tc, int(ua[idx]), int(za[idx])) in bad_cells
                    or (tc, int(ub[idx]), int(zb[idx])) in bad_cells
                    or (tc, int(ua[idx])) in inv_pu
                    or (tc, int(ub[idx])) in inv_pu):
                ok = False
                break
        phys_ok[idx] = ok
    kept["physical_check_passed"] = pd.arrays.BooleanArray(phys_ok, ~both_heaps_arr)

    summary = {"country": country, "wave": wave, "excluded_rows": int(excl.sum()), **summarize_cut_switches(kept)}

    # Empirical bone-in vs boneless price & weight gap on paid meat purchases
    cf = Country(country).cluster_features(waves=[wave]).xs(wave, level="t")
    grappe_stratum = (cf["Region"].astype(str) + " | " + cf["Rural"].astype(str)).to_dict()
    meat_prods = set(
        kept.loc[
            kept["s07bq03b"].isin(MEAT_UNIT_CODES) | kept["s07bq07b"].isin(MEAT_UNIT_CODES),
            "s07bq01",
        ].dropna().astype(int)
    )
    paid_meat = kept[kept["paid"] & kept["s07bq01"].isin(meat_prods) & kept["s07bq07b"].isin([100, *MEAT_UNIT_CODES])].copy()
    src_path = food_audit._section_7b_files(country, wave)[0][1]
    p_labs = local_tools.get_categorical_mapping(str(src_path)).get("s07bq01", {})
    paid_meat["product"] = paid_meat["s07bq01"].astype(int).map(lambda x: str(p_labs.get(x, x)).strip())
    paid_meat["stratum"] = paid_meat["grappe"].map(lambda g: grappe_stratum.get(str(int(g)) if pd.notna(g) else "", "NA"))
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

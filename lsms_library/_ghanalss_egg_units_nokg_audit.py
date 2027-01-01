"""Read-only diagnostic & policy-comparison audit for GH #1073 (GhanaLSS Egg units).

No library module or build script imports it.  The options compared here are
for @ligon to choose between; nothing below chooses.  Implements:

1. **Complete per-(wave, source ``s``, unit ``u``) ``Egg`` census** across all
   7 ``GhanaLSS`` waves (plus native wave-label inspection via
   ``categorical_mapping.org`` and ``Other Eggs`` verification), tabulating row
   counts, priced counts, quantity quantiles and sums, within-wave expenditure
   totals, median/IQR unit values (``Expenditure / Quantity``), price ratios against
   same-wave ``Single`` and ``Crate`` medians, current ``KgFactorSource`` and
   ``kg_per_unit``, unmasked counterfactual factors, and served kilograms.
2. **Root-cause audit of ``Egg`` metric rows** (``Kg``, ``Liter``, ``Pound``,
   ``Milliliter``, ``Gram``):
   - Non-purchase (``s='produced'``) ``Kg`` baseline: ``286`` produced ``Kg``
     rows (``517.70 kg``; ``288`` total with ``2`` purchased rows in
     ``2016-17``, ``518.70 kg``) price at the per-egg price (``1.00x`` of
     same-wave ``Single`` in ``2005-06`` and ``2012-13``), driving the
     ``item_unit_nonpurchase`` rung to serve ``~1.0 kg`` per egg on ``All``,
     ``Nut``, ``Finger``, ``Stick``, ``Barrel``, ``Bunch`` (``2.0 kg``), and
     ``Tuber`` (``0.5 kg``).
   - Purchase (``s='purchased'``) ``2016-17`` metric baseline (post-GH #1509):
     ``26`` ``Milliliter`` rows (``0.60 GHS`` = ``1.00x Single``) and ``12``
     ``Gram`` rows (``0.50 GHS`` = ``0.833x Single``) dominate the ``44``
     purchased metric rows, setting the ``(2016-17, Egg)`` purchase baseline to
     ``500 GHS/kg`` (~1,000x too high) and driving ``item_unit`` factors to
     ~1--5 grams (``Heap`` ``0.0050 kg``, ``Satchet`` ``0.0014 kg``, and
     counterfactual ``Single`` ``0.0012 kg`` / ``Crate`` ``0.030 kg``).
3. **Audit of ``u == 'All'``** across all ``GhanaLSS`` waves and foods:
   compares ``All`` unit values against ``Kg`` and ``Single``
   on ``Egg`` vs top non-``Egg`` foods.  Produced ``Expenditure`` is a reported
   farmgate price times the quantity, so dividing it by the quantity gives that
   price back: equal prices are consistent with ``All`` counting eggs and do
   not establish what the unit means (``CONTENTS.org``: "a decision for
   @ligon, not taken here").  Also documents the ``NON_PHYSICAL_UNITS``
   divergence between ``GhanaLSS/_/nutrition.py`` and ``Country.food_quantities()``.
4. **In-memory policy simulation** on a single loaded ``food_acquired`` frame:
   compares ``unmasked``, ``baseline``, ``option_i`` (blanket ``item: Egg``),
   ``option_ii`` (add ``All``, ``Nut``, ``Finger``, ``Stick``, ``Barrel``,
   ``Bunch``), ``option_ii_b`` (add remaining item-rung units ``Tuber``,
   ``Heap``, ``Satchet``; a sensitivity added here, not one of the issue's three
   alternatives), and ``option_iii`` (evidence text only) across
   ``food_kg_factors`` (including exact ``u``-pooled spillover verification on
   all non-``Egg`` rows), ``food_quantities(units='kgs')``,
   ``food_prices(units='kgvalue'|'kgprice'|'unitvalue'|'unitprice')``, and
   the food quantities ``nutrition`` starts from.  ``unmasked`` is what
   ``nutrition.py`` did before GH #1072; since then it passes the declaration,
   so ``baseline`` is the current behaviour.  Nutrients are not computed.

What "matches the direct call" covers: ``KgFactorSource``, ``kg_per_unit`` and
the four ``attrs`` records :func:`apply_no_kg_declaration` recomputes.  Other
``attrs`` are dropped rather than carried over stale.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Mapping, Sequence
import warnings

import numpy as np
import pandas as pd
import yaml

from lsms_library._pooled import is_pooled
from lsms_library.country import _categorical_key_column
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    FOOD_KG_FACTOR_LAYERS,
    FOOD_KG_WAVE_SPREAD_REPORT,
    KG_CATCH_ALL_ATTR,
    _apply_kg_conversion,
    _as_float,
    _catch_all_record,
    _declared_no_kg_mask,
    _drop_unpriceable,
    _food_unit_catch_all_mask,
    food_kg_factors,
    food_prices_from_acquired,
)


# ---------------------------------------------------------------------------
# Policy constants
# ---------------------------------------------------------------------------

#: Current count units declared in ``GhanaLSS/_/no_kg_factor.yml`` (GH #1042).
BASELINE_EGG_UNITS: tuple[str, ...] = (
    "Single", "Piece", "Ball", "Pair", "Dozen", "Crate",
)

#: Six single-egg-priced non-purchase units named in GH #1073.
ISSUE_1073_EXTRA_UNITS: tuple[str, ...] = (
    "All", "Nut", "Finger", "Stick", "Barrel", "Bunch",
)

#: Option (ii): baseline count units + the 6 units named in GH #1073.
OPTION_II_EGG_UNITS: tuple[str, ...] = BASELINE_EGG_UNITS + ISSUE_1073_EXTRA_UNITS

#: Remaining item-rung Egg units served from the broken produced/purchased
#: baselines (``Tuber`` on ``item_unit_nonpurchase``; ``Heap`` & ``Satchet`` on
#: the broken ``500 GHS/kg`` 2016-17 ``item_unit`` baseline).
OPTION_II_B_EXTRA_ITEM_UNITS: tuple[str, ...] = ("Tuber", "Heap", "Satchet")

#: Option (ii-b): Option (ii) extended to remove 100% of item-rung Egg units
#: while leaving cross-item ``unit`` / ``unit_nonpurchase`` container fallbacks.
OPTION_II_B_EGG_UNITS: tuple[str, ...] = (
    OPTION_II_EGG_UNITS + OPTION_II_B_EXTRA_ITEM_UNITS
)

#: Units dropped by ``GhanaLSS/_/nutrition.py::_quantities`` before derivation.
NON_PHYSICAL_UNITS_NUTRITION: frozenset[str] = frozenset({"value", "all", "none"})

#: Inferred layers of :data:`FOOD_KG_FACTOR_LAYERS` refused by ``no_kg``.
INFERRED_KG_LAYERS: frozenset[str] = frozenset({
    "item_unit",
    "item_unit_tight",
    "item_unit_nonpurchase",
    "unit",
    "unit_nonpurchase",
})

#: Metric layers unaffected by ``no_kg`` declarations by design.
METRIC_OR_SURVEY_LAYERS: frozenset[str] = frozenset({"survey_kg", "metric"})

#: Canonical policy display order.
POLICY_ORDER: tuple[str, ...] = (
    "unmasked", "baseline", "option_iii", "option_ii", "option_ii_b", "option_i",
)


# ---------------------------------------------------------------------------
# Result containers
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class EggCensusResult:
    """Per-(t, s, u) and per-u ``Egg`` census plus metric baseline root cause."""

    by_wave_source_unit: pd.DataFrame
    by_unit: pd.DataFrame
    metric_detail: pd.DataFrame
    kg_row_breakdown: pd.DataFrame
    wave_reference_medians: dict[str, dict[str, float]]
    summary: dict[str, object]


@dataclass(frozen=True)
class AllUnitAuditResult:
    """Cross-wave and cross-item audit of ``u == 'All'``."""

    by_wave_source: pd.DataFrame
    top_items_comparison: pd.DataFrame
    summary: dict[str, object]


@dataclass(frozen=True)
class PolicyComparisonResult:
    """Exact comparison of ``no_kg`` policy options across derived tables."""

    policy_summary: pd.DataFrame
    nutrition_summary: pd.DataFrame
    residual_units_opt_ii_vs_opt_i: pd.DataFrame
    spillover: dict[str, dict[str, object]]
    summary: dict[str, object]


@dataclass(frozen=True)
class GhanaEggAuditReport:
    """Full GH #1073 diagnostic report bundle."""

    native_labels: pd.DataFrame
    no_kg_yml_config: dict[str, object]
    egg_census: EggCensusResult
    all_unit_audit: AllUnitAuditResult
    policy_comparison: PolicyComparisonResult


# ---------------------------------------------------------------------------
# Low-level numeric & post-mask helpers
# ---------------------------------------------------------------------------

def _to_float_array(series: pd.Series) -> np.ndarray:
    """Pandas-3.0-safe conversion of nullable Float64/numeric Series to float64."""
    return pd.to_numeric(series, errors="coerce").to_numpy(
        dtype=float, na_value=np.nan,
    )


def _index_str(df: pd.DataFrame, level: str) -> np.ndarray:
    """Return index level *level* as an object array of strings."""
    if level in (df.index.names or []):
        vals = df.index.get_level_values(level)
    elif level in df.columns:
        vals = df[level]
    else:
        raise KeyError(f"Expected index level or column {level!r}")
    return vals.astype(str).to_numpy(dtype=object)


def policy_no_kg_specs(
    baseline_cells: Sequence[tuple[str, str | None]] | None = None,
) -> dict[str, tuple[tuple[str, str | None], ...]]:
    """Return the exact ``no_kg`` cell tuples for every simulated policy option.

    Parameters
    ----------
    baseline_cells : sequence of ``(item, unit)`` pairs, optional
        Defaults to ``(('Egg', u) for u in BASELINE_EGG_UNITS)`` when omitted.
        Declarations other than the GH #1042 Egg count units are kept in every
        option but ``unmasked``.
    """
    base = (
        tuple((str(item), None if u is None else str(u)) for item, u in baseline_cells)
        if baseline_cells is not None
        else tuple(("Egg", u) for u in BASELINE_EGG_UNITS)
    )
    # Everything but the GH #1042 Egg count units is kept in every option:
    # other items, and Egg cells declared for another reason (GH #2793: Gallon).
    egg_count = {("Egg", u) for u in BASELINE_EGG_UNITS}
    other = tuple(c for c in base if c not in egg_count)
    return {
        "unmasked": (),
        "baseline": base,
        "option_iii": base,
        "option_ii": other + tuple(("Egg", u) for u in OPTION_II_EGG_UNITS),
        "option_ii_b": other + tuple(("Egg", u) for u in OPTION_II_B_EGG_UNITS),
        "option_i": other + (("Egg", None),),
    }


def _pre_catch_all_candidate_mask(
    df: pd.DataFrame,
    kgf_unmasked: pd.DataFrame,
    *,
    unit_kg: Mapping[str, float] | None = None,
) -> np.ndarray:
    """Boolean mask of rows carrying a pre-``catch_all`` inferred candidate.

    In ``food_kg_factors``, ``no_kg`` runs *before* ``_food_unit_catch_all_mask``
    (GH #2457), whereas ``kgf_unmasked`` has already run ``catch_all`` and wiped
    inferred candidates on catch-all units (e.g. ``(Egg, Other Unit)``).
    For non-catch-all rows, ``src in INFERRED_KG_LAYERS`` is exact.  When any
    catch-all rows exist, relabelling catch-all ``u`` spellings with a non-catch-all
    prefix on a shallow index copy recovers their exact pre-``catch_all``
    inferred-candidate presence without altering any non-catch-all cell (every
    inferred rung groups on ``u`` and non-metric catch-all units carry ``NaN``
    ``Quantity_kg``).
    """
    src = kgf_unmasked["KgFactorSource"].astype(str).to_numpy(dtype=object)
    cand = np.isin(src, list(INFERRED_KG_LAYERS))
    catch_all = _food_unit_catch_all_mask(df)
    if not catch_all.any():
        return cand

    # Build a shallow copy of df whose catch-all u labels are prefixed so
    # _food_unit_catch_all_mask returns False while keeping identical u groups.
    df_probe = df.copy(deep=False)
    if isinstance(df_probe.index, pd.MultiIndex) and "u" in df_probe.index.names:
        u_lvl = df_probe.index.names.index("u")
        u_vals = df_probe.index.get_level_values(u_lvl).astype(str).to_numpy(dtype=object)
        u_probe = np.where(catch_all, "__pre_catchall__" + u_vals.astype(str), u_vals)
        arrays = [
            u_probe if idx_i == u_lvl else df_probe.index.get_level_values(idx_i)
            for idx_i in range(df_probe.index.nlevels)
        ]
        df_probe.index = pd.MultiIndex.from_arrays(arrays, names=df_probe.index.names)
    elif "u" in df_probe.columns:
        u_vals = df_probe["u"].astype(str).to_numpy(dtype=object)
        df_probe["u"] = np.where(catch_all, "__pre_catchall__" + u_vals.astype(str), u_vals)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kgf_probe = food_kg_factors(df_probe, unit_kg=unit_kg, no_kg=None)
    probe_has_inferred = (
        kgf_probe["kg_item_unit"].notna().to_numpy()
        | kgf_probe["kg_unit"].notna().to_numpy()
        | kgf_probe["kg_item_unit_nonpurchase"].notna().to_numpy()
        | kgf_probe["kg_unit_nonpurchase"].notna().to_numpy()
    )
    return np.where(catch_all, probe_has_inferred, cand)


def apply_no_kg_declaration(
    df: pd.DataFrame,
    kgf_unmasked: pd.DataFrame,
    no_kg: Iterable[tuple[str, str | None]] | None,
    *,
    item_col: str = "j",
    unit_kg: Mapping[str, float] | None = None,
    pre_catch_all_cand: np.ndarray | None = None,
) -> pd.DataFrame:
    """Apply a ``no_kg`` declaration over an unmasked ``food_kg_factors`` frame.

    Mirrors ``lsms_library.transformations.food_kg_factors`` (GH #1042 & #2457):
    ``no_kg`` is applied strictly AFTER ``_pooled_kg_rungs`` and BEFORE
    ``_food_unit_catch_all_mask`` (it never re-estimates any other cell), keeps
    ``survey_kg`` and ``metric`` intact, and refuses every inferred layer in
    :data:`INFERRED_KG_LAYERS` to ``'none'``.

    ``attrs`` holds only the four records recomputed here.  The evidence, gate
    and size-pool records would still count refused rows as served, so they are
    left off.  The per-row gate and size-pool columns are not updated either;
    call ``food_kg_factors(no_kg=...)`` for those.
    """
    if len(df) != len(kgf_unmasked):
        raise ValueError(
            f"Length mismatch: df has {len(df)} rows, kgf_unmasked has {len(kgf_unmasked)}"
        )
    if not (kgf_unmasked.index is df.index or kgf_unmasked.index.equals(df.index)):
        raise ValueError("kgf_unmasked is not on df's index in df's order")
    no_kg_t = tuple((item, unit) for item, unit in (no_kg or ()))
    declared, declared_cells = _declared_no_kg_mask(df, no_kg_t, item_col=item_col)

    if pre_catch_all_cand is None:
        pre_catch_all_cand = _pre_catch_all_candidate_mask(df, kgf_unmasked, unit_kg=unit_kg)

    out = kgf_unmasked.copy()
    src = out["KgFactorSource"].astype(str).to_numpy(dtype=object)
    kf = _to_float_array(out["kg_per_unit"])
    inferred = np.isin(src, list(INFERRED_KG_LAYERS))
    active_refused = declared & inferred

    new_src = np.where(active_refused, "none", src)
    new_kf = np.where(active_refused, np.nan, kf)

    out["KgFactorSource"] = new_src
    out["kg_per_unit"] = new_kf
    if "kg_item_unit" in out.columns:
        out["kg_item_unit"] = np.where(declared, np.nan, _to_float_array(out["kg_item_unit"]))
    if "kg_unit" in out.columns:
        out["kg_unit"] = np.where(declared, np.nan, _to_float_array(out["kg_unit"]))
    if "kg_item_unit_nonpurchase" in out.columns:
        out["kg_item_unit_nonpurchase"] = np.where(
            declared, np.nan, _to_float_array(out["kg_item_unit_nonpurchase"]),
        )
    if "kg_unit_nonpurchase" in out.columns:
        out["kg_unit_nonpurchase"] = np.where(
            declared, np.nan, _to_float_array(out["kg_unit_nonpurchase"]),
        )
    if "kg_item_n_waves" in out.columns:
        out["kg_item_n_waves"] = np.where(declared, np.nan, _to_float_array(out["kg_item_n_waves"]))
    if "kg_item_wave_spread" in out.columns:
        out["kg_item_wave_spread"] = np.where(
            declared, np.nan, _to_float_array(out["kg_item_wave_spread"]),
        )

    would_infer = declared & pre_catch_all_cand
    declared_refused = would_infer & (new_src == "none")

    catch_all = _food_unit_catch_all_mask(df)
    would_average = catch_all & (~declared) & pre_catch_all_cand

    out.attrs = {}
    out.attrs["kg_factor_sources"] = {
        layer: int((new_src == layer).sum()) for layer in FOOD_KG_FACTOR_LAYERS
    }
    served_item = np.isin(new_src, ("item_unit", "item_unit_tight"))
    kg_ws = _to_float_array(out["kg_item_wave_spread"]) if "kg_item_wave_spread" in out.columns else np.full(len(df), np.nan)
    kg_nw = _to_float_array(out["kg_item_n_waves"]) if "kg_item_n_waves" in out.columns else np.full(len(df), np.nan)
    wide = served_item & (kg_ws > FOOD_KG_WAVE_SPREAD_REPORT)
    out.attrs["kg_factor_wave_spread"] = {
        "threshold": FOOD_KG_WAVE_SPREAD_REPORT,
        "rows_served_by_item_rung": int(served_item.sum()),
        "rows_over_threshold": int(wide.sum()),
        "rows_single_wave": int((served_item & (kg_nw == 1)).sum()),
    }
    out.attrs["kg_factor_declared_none"] = {
        "rows_matched": int(declared.sum()),
        "rows_refused": int(declared_refused.sum()),
        "cells": {
            f"{item}|{unit if unit is not None else '*'}": {
                "rows_matched": int(m.sum()),
                "rows_refused": int((m & declared_refused).sum()),
            }
            for (item, unit), m in declared_cells.items()
        },
    }
    out.attrs[KG_CATCH_ALL_ATTR] = _catch_all_record(
        df,
        catch_all,
        would_average & (new_src == "none"),
        nest=is_pooled(df, "food_kg_factors"),
    )
    return out


def _derive_food_quantities_kgs_from_kgf(
    df: pd.DataFrame,
    kgf: pd.DataFrame,
) -> pd.DataFrame:
    """The rows of ``food_quantities_from_acquired(df, units='kgs')`` from a precomputed *kgf*.

    The stock function's ``attrs`` disclosures are not reproduced.
    """
    v = _apply_kg_conversion(df, kgf["kg_per_unit"])
    converted = v["Quantity_kg"].notna().to_numpy()
    qty_kg = v["Quantity_kg"].to_numpy()
    qty_native = v["Quantity"].to_numpy()
    qty = np.where(converted, qty_kg, qty_native)

    u_native = v.index.get_level_values("u").astype(str).to_numpy()
    u_new = np.where(converted, "kg", u_native)

    new_levels = [
        u_new if name == "u" else v.index.get_level_values(name).to_numpy()
        for name in v.index.names
    ]
    out = pd.DataFrame(
        {"Quantity": qty},
        index=pd.MultiIndex.from_arrays(new_levels, names=v.index.names),
    )
    out = out.replace(0, np.nan).dropna()
    group_by = [n for n in ["t", "i", "j", "u", "s"] if n in out.index.names]
    return out.groupby(group_by).sum()


def _derive_food_prices_kg_from_kgf(
    df: pd.DataFrame,
    kgf: pd.DataFrame,
    units: str,
) -> pd.DataFrame:
    """The rows of ``food_prices_from_acquired(df, units=...)`` for ``kgvalue`` / ``kgprice``.

    As there, a frame with no ``Price`` cannot serve ``kgprice`` and raises.
    """
    if units == "kgvalue":
        v = _apply_kg_conversion(df, kgf["kg_per_unit"])
        with np.errstate(divide="ignore", invalid="ignore"):
            v = v.assign(Price=v["Expenditure"] / v["Quantity_kg"])
        expected = _as_float(df["Expenditure"]) > 0
    elif units == "kgprice":
        if "Price" not in df.columns:
            raise ValueError("units='kgprice' needs a recorded Price column")
        kg_per_unit = pd.Series(_as_float(kgf["kg_per_unit"]), index=df.index)
        with np.errstate(divide="ignore", invalid="ignore"):
            v = df.assign(
                Price=pd.Series(
                    _as_float(df["Price"]) / _as_float(kg_per_unit),
                    index=df.index,
                )
            )
        expected = ~np.isnan(_as_float(df["Price"]))
    else:
        raise ValueError(f"Unsupported kg price mode: {units!r}")
    v = _drop_unpriceable(v, units, expected)
    group_by = [n for n in ["t", "i", "j", "u", "s"] if n in v.index.names]
    if group_by:
        return v[["Price"]].groupby(group_by).median()
    return v[["Price"]]


def _derive_nutrition_quantities_from_kgf(
    fa_phys: pd.DataFrame,
    kgf_phys: pd.DataFrame,
) -> pd.Series:
    """Per ``(i, t, j)`` kilograms as ``GhanaLSS/_/nutrition.py`` starts from, on prefiltered *fa_phys*."""
    v = _apply_kg_conversion(fa_phys, kgf_phys["kg_per_unit"])
    conv = v["Quantity_kg"].notna().to_numpy()
    q_kg = v.loc[conv, ["Quantity_kg"]].rename(columns={"Quantity_kg": "Quantity"})
    q_kg = q_kg.replace(0, np.nan).dropna()
    group_by = [n for n in ["i", "t", "j"] if n in q_kg.index.names]
    return q_kg["Quantity"].groupby(group_by).sum()


# ---------------------------------------------------------------------------
# 1. Config & native-label inspection (offline / config-only)
# ---------------------------------------------------------------------------

def read_ghanalss_no_kg_yml(root: Path | None = None) -> dict[str, object]:
    """Read ``GhanaLSS/_/no_kg_factor.yml`` read-only with explicit UTF-8 encoding."""
    croot = Path(root) if root is not None else Path(countries_root())
    path = croot / "GhanaLSS" / "_" / "no_kg_factor.yml"
    raw_text = path.read_text(encoding="utf-8")
    doc = yaml.safe_load(raw_text) or {}
    entries = doc.get("no_kg_factor") or []
    return {
        "entries": entries,
        "raw_lines": len(raw_text.splitlines()),
        "egg_entry": next((e for e in entries if e.get("item") == "Egg"), None),
    }


def inspect_ghanalss_egg_native_labels(root: Path | None = None) -> pd.DataFrame:
    """Inspect country and per-wave ``harmonize_food`` mappings for ``Egg`` & ``Other Eggs``.

    Uses sanctioned ``df_from_orgfile`` and :func:`_categorical_key_column`
    (never positional column picks).
    """
    croot = Path(root) if root is not None else Path(countries_root())
    gdir = croot / "GhanaLSS"
    country_cm = df_from_orgfile(
        gdir / "_" / "categorical_mapping.org",
        name="harmonize_food",
        encoding="utf-8",
    )
    key_col = _categorical_key_column(country_cm)
    pref_col = "Preferred Label" if "Preferred Label" in country_cm.columns else key_col
    wave_cols = [
        col for col in country_cm.columns
        if isinstance(col, str) and len(col) == 7 and col[4] == "-" and col[:4].isdigit()
    ]
    rows: list[dict[str, object]] = []
    target_items = ("Egg", "Other Eggs")
    sub = country_cm[country_cm[pref_col].astype(str).str.strip().isin(target_items)]

    for _, crow in sub.iterrows():
        pref = str(crow[pref_col]).strip()
        fct_code = str(crow.get("FCT Code", "")).strip()
        for w in wave_cols:
            mapped_wave_label = str(crow.get(w, "")).strip()
            if not mapped_wave_label:
                continue
            wpath = gdir / w / "_" / "categorical_mapping.org"
            native_purch = ""
            native_prod = ""
            if wpath.exists():
                enc = "ISO-8859-1" if w == "1998-99" else "utf-8"
                wcm = df_from_orgfile(wpath, name="harmonize_food", encoding=enc)
                wpref_col = (
                    "Preferred Label"
                    if "Preferred Label" in wcm.columns
                    else _categorical_key_column(wcm)
                )
                whits = wcm[wcm[wpref_col].astype(str).str.strip() == mapped_wave_label]
                purch_parts: list[str] = []
                prod_parts: list[str] = []
                for _, wrow in whits.iterrows():
                    for code_c, lab_c, bucket in (
                        ("Code_12A", "Label_12A", purch_parts),
                        ("Code_12B", "Label_12B", prod_parts),
                        ("Code_9b", "Label_9b", purch_parts),
                        ("Code_8h", "Label_8h", prod_parts),
                    ):
                        if code_c in wcm.columns and lab_c in wcm.columns:
                            cv = wrow[code_c]
                            lv = str(wrow[lab_c]).strip() if pd.notna(wrow[lab_c]) else ""
                            if pd.notna(cv) and str(cv).strip() != "":
                                cstr = str(int(float(cv))) if str(cv).replace(".", "", 1).isdigit() else str(cv).strip()
                                token = f"{cstr}: {lv}" if lv else cstr
                                if token not in bucket:
                                    bucket.append(token)
                native_purch = "; ".join(purch_parts)
                native_prod = "; ".join(prod_parts)
            rows.append({
                "Preferred Label": pref,
                "t": w,
                "wave_harmonized_label": mapped_wave_label,
                "native_purchased_labels": native_purch,
                "native_produced_labels": native_prod,
                "FCT Code": fct_code,
            })
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# 2. Complete per-(t, s, u) Egg census & metric root-cause audit
# ---------------------------------------------------------------------------

def build_egg_unit_census(
    fa: pd.DataFrame,
    kgf_unmasked: pd.DataFrame,
    kgf_baseline: pd.DataFrame,
    *,
    item: str = "Egg",
    metric_kg_unit: str = "Kg",
) -> EggCensusResult:
    """Tabulate every ``(t, s, u)`` and ``u`` cell for *item* without mutating *fa*."""
    j_all = _index_str(fa, "j")
    egg_m = j_all == item

    egg = fa.loc[egg_m].reset_index()
    qty = _to_float_array(egg["Quantity"])
    exp = _to_float_array(egg["Expenditure"]) if "Expenditure" in egg.columns else np.full(len(egg), np.nan)
    prc = _to_float_array(egg["Price"]) if "Price" in egg.columns else np.full(len(egg), np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        uv = np.where((exp > 0) & (qty > 0), exp / qty, np.nan)

    egg["t"] = egg["t"].astype(str)
    egg["s"] = egg["s"].astype(str) if "s" in egg.columns else "all"
    egg["u"] = egg["u"].astype(str)
    egg["qty"] = qty
    egg["exp"] = exp
    egg["prc"] = prc
    egg["uv"] = uv
    egg["base_kf"] = _to_float_array(kgf_baseline.loc[egg_m, "kg_per_unit"])
    egg["base_src"] = kgf_baseline.loc[egg_m, "KgFactorSource"].astype(str).to_numpy(dtype=object)
    egg["raw_kf"] = _to_float_array(kgf_unmasked.loc[egg_m, "kg_per_unit"])
    egg["raw_src"] = kgf_unmasked.loc[egg_m, "KgFactorSource"].astype(str).to_numpy(dtype=object)
    egg["has_purch"] = (
        kgf_unmasked.loc[egg_m, "kg_cell_has_purchase"].to_numpy(dtype=bool)
        if "kg_cell_has_purchase" in kgf_unmasked.columns
        else np.zeros(len(egg), dtype=bool)
    )
    egg["base_kg"] = egg["qty"] * egg["base_kf"]
    egg["raw_kg"] = egg["qty"] * egg["raw_kf"]

    priced = np.isfinite(uv)
    single_med = {
        str(k): float(v)
        for k, v in egg.loc[priced & (egg["u"] == "Single")].groupby("t")["uv"].median().items()
    }
    crate_med = {
        str(k): float(v)
        for k, v in egg.loc[priced & (egg["u"] == "Crate")].groupby("t")["uv"].median().items()
    }
    kg_med = {
        str(k): float(v)
        for k, v in egg.loc[priced & (egg["u"] == metric_kg_unit)].groupby("t")["uv"].median().items()
    }
    wave_refs = {"Single": single_med, "Crate": crate_med, metric_kg_unit: kg_med}

    # Per-(t, s, u) table
    rows_tsu: list[dict[str, object]] = []
    for (t_val, s_val, u_val), g in egg.groupby(["t", "s", "u"], observed=True):
        gp = g.loc[np.isfinite(g["uv"].to_numpy())]
        gqty = g.loc[np.isfinite(g["qty"].to_numpy()) & (g["qty"].to_numpy() > 0)]
        med_uv = float(gp["uv"].median()) if len(gp) else np.nan
        q25_uv = float(gp["uv"].quantile(0.25)) if len(gp) else np.nan
        q75_uv = float(gp["uv"].quantile(0.75)) if len(gp) else np.nan
        sref = single_med.get(t_val, np.nan)
        cref = crate_med.get(t_val, np.nan)
        rows_tsu.append({
            "t": t_val,
            "s": s_val,
            "u": u_val,
            "rows": int(len(g)),
            "qty_pos_rows": int(len(gqty)),
            "priced_rows": int(len(gp)),
            "qty_min": float(gqty["qty"].min()) if len(gqty) else np.nan,
            "qty_p25": float(gqty["qty"].quantile(0.25)) if len(gqty) else np.nan,
            "qty_median": float(gqty["qty"].median()) if len(gqty) else np.nan,
            "qty_p75": float(gqty["qty"].quantile(0.75)) if len(gqty) else np.nan,
            "qty_max": float(gqty["qty"].max()) if len(gqty) else np.nan,
            "qty_sum": float(np.nansum(g["qty"])),
            "exp_sum": float(np.nansum(g["exp"])),
            "median_uv": med_uv,
            "q25_uv": q25_uv,
            "q75_uv": q75_uv,
            "uv_over_single": (
                med_uv / sref if np.isfinite(med_uv) and np.isfinite(sref) and sref > 0 else np.nan
            ),
            "uv_over_crate": (
                med_uv / cref if np.isfinite(med_uv) and np.isfinite(cref) and cref > 0 else np.nan
            ),
            "baseline_source": ",".join(sorted(g["base_src"].unique())),
            "baseline_kg_factor": float(g["base_kf"].dropna().median()) if g["base_kf"].notna().any() else np.nan,
            "baseline_served_kg": float(np.nansum(g["base_kg"])),
            "unmasked_source": ",".join(sorted(g["raw_src"].unique())),
            "unmasked_kg_factor": float(g["raw_kf"].dropna().median()) if g["raw_kf"].notna().any() else np.nan,
            "unmasked_served_kg": float(np.nansum(g["raw_kg"])),
        })
    tsu_df = pd.DataFrame(rows_tsu).sort_values(
        ["t", "s", "rows", "u"], ascending=[True, True, False, True],
    ).reset_index(drop=True)

    # Per-u summary table
    rows_u: list[dict[str, object]] = []
    for u_val, g in egg.groupby("u", observed=True):
        gp = g.loc[np.isfinite(g["uv"].to_numpy())]
        rows_u.append({
            "u": u_val,
            "rows": int(len(g)),
            "priced_rows": int(len(gp)),
            "waves": ",".join(sorted(g["t"].unique())),
            "sources": ",".join(sorted(g["s"].unique())),
            "qty_sum": float(np.nansum(g["qty"])),
            # no expenditure total: waves before and after the 2007 redenomination
            # are in different cedis
            "baseline_source": ",".join(sorted(g["base_src"].unique())),
            "baseline_kg_factor": float(g["base_kf"].dropna().median()) if g["base_kf"].notna().any() else np.nan,
            "baseline_served_kg": float(np.nansum(g["base_kg"])),
            "unmasked_source": ",".join(sorted(g["raw_src"].unique())),
            "unmasked_kg_factor": float(g["raw_kf"].dropna().median()) if g["raw_kf"].notna().any() else np.nan,
            "unmasked_served_kg": float(np.nansum(g["raw_kg"])),
            "cell_has_purchase": bool(g["has_purch"].any()),
        })
    u_df = pd.DataFrame(rows_u).sort_values(
        ["baseline_served_kg", "rows", "u"], ascending=[False, False, True],
    ).reset_index(drop=True)

    # Metric units detail & Kg root-cause breakdown
    metric_units = sorted(egg.loc[egg["raw_src"] == "metric", "u"].unique())
    metric_df = tsu_df[tsu_df["u"].isin(metric_units)].reset_index(drop=True)

    ekg = egg[egg["u"] == metric_kg_unit]
    kg_rows_list: list[dict[str, object]] = []
    for (t_val, s_val), g in ekg.groupby(["t", "s"], observed=True):
        gp = g.loc[np.isfinite(g["uv"].to_numpy())]
        sref = single_med.get(t_val, np.nan)
        cref = crate_med.get(t_val, np.nan)
        med_uv = float(gp["uv"].median()) if len(gp) else np.nan
        in_single_band = (
            int(gp["uv"].between(0.5 * sref, 2.0 * sref).sum())
            if len(gp) and np.isfinite(sref) and sref > 0
            else 0
        )
        kg_rows_list.append({
            "t": t_val,
            "s": s_val,
            "rows": int(len(g)),
            "qty_pos_rows": int((g["qty"] > 0).sum()),
            "qty_na_rows": int(g["qty"].isna().sum()),
            "priced_rows": int(len(gp)),
            "qty_sum_kg": float(np.nansum(g["qty"])),
            "exp_sum": float(np.nansum(g["exp"])),
            "median_uv": med_uv,
            "q25_uv": float(gp["uv"].quantile(0.25)) if len(gp) else np.nan,
            "q75_uv": float(gp["uv"].quantile(0.75)) if len(gp) else np.nan,
            "uv_over_single": (
                med_uv / sref if np.isfinite(med_uv) and np.isfinite(sref) and sref > 0 else np.nan
            ),
            "uv_over_crate": (
                med_uv / cref if np.isfinite(med_uv) and np.isfinite(cref) and cref > 0 else np.nan
            ),
            "priced_within_2x_single": in_single_band,
            "share_within_2x_single": (in_single_band / len(gp)) if len(gp) and np.isfinite(sref) else np.nan,
        })
    kg_df = pd.DataFrame(kg_rows_list).sort_values(["t", "s"]).reset_index(drop=True)

    # Check Other Eggs presence too
    other_eggs_m = j_all == "Other Eggs"
    other_eggs_units = sorted(set(_index_str(fa.loc[other_eggs_m], "u"))) if other_eggs_m.any() else []

    # 2016-17 purchased metric baseline check (Milliliter + Gram vs Kg + Liter)
    m16_purch = egg[(egg["t"] == "2016-17") & (egg["s"] == "purchased") & (egg["raw_src"] == "metric")]
    m16_priced = m16_purch[np.isfinite(m16_purch["uv"].to_numpy())]
    m16_per_kg = m16_priced["uv"] / m16_priced["raw_kf"] if len(m16_priced) else pd.Series(dtype=float)

    summary = {
        "item": item,
        "total_egg_rows": int(len(egg)),
        "distinct_waves": sorted(egg["t"].unique().tolist()),
        "distinct_units": int(egg["u"].nunique()),
        "metric_units": metric_units,
        "metric_total_rows": int(len(egg[egg["raw_src"] == "metric"])),
        "metric_total_kg": float(np.nansum(egg.loc[egg["raw_src"] == "metric", "raw_kg"])),
        "kg_rows_total": int(len(ekg)),
        "kg_rows_produced": int((ekg["s"] == "produced").sum()),
        "kg_rows_purchased": int((ekg["s"] == "purchased").sum()),
        "kg_total_kg": float(np.nansum(ekg["qty"])),
        "kg_produced_kg": float(np.nansum(ekg.loc[ekg["s"] == "produced", "qty"])),
        "kg_purchased_kg": float(np.nansum(ekg.loc[ekg["s"] == "purchased", "qty"])),
        "purchased_2016_metric_rows": int(len(m16_priced)),
        "purchased_2016_ml_gram_rows": int(m16_priced["u"].isin(["Milliliter", "Gram"]).sum()),
        "purchased_2016_implied_baseline_ghs_per_kg": (
            float(m16_per_kg.median()) if len(m16_per_kg) else np.nan
        ),
        "baseline_egg_kg": float(np.nansum(egg["base_kg"])),
        "unmasked_egg_kg": float(np.nansum(egg["raw_kg"])),
        "other_eggs_rows": int(other_eggs_m.sum()),
        "other_eggs_units": other_eggs_units,
    }
    return EggCensusResult(
        by_wave_source_unit=tsu_df,
        by_unit=u_df,
        metric_detail=metric_df,
        kg_row_breakdown=kg_df,
        wave_reference_medians=wave_refs,
        summary=summary,
    )


# ---------------------------------------------------------------------------
# 3. Audit of u == 'All' across GhanaLSS foods
# ---------------------------------------------------------------------------

def audit_all_unit_pricing(
    fa: pd.DataFrame,
    kgf_baseline: pd.DataFrame,
    *,
    top_n: int = 20,
    metric_kg_unit: str = "Kg",
) -> AllUnitAuditResult:
    """Audit ``u == 'All'`` across all waves/sources and compare ``Egg`` vs other foods."""
    u_all = _index_str(fa, "u")
    j_all = _index_str(fa, "j")
    all_m = u_all == "All"

    all_df = fa.loc[all_m].reset_index()
    all_df["t"] = all_df["t"].astype(str)
    all_df["s"] = all_df["s"].astype(str) if "s" in all_df.columns else "all"
    all_df["j"] = all_df["j"].astype(str)
    all_df["qty"] = _to_float_array(all_df["Quantity"])
    all_df["exp"] = _to_float_array(all_df["Expenditure"]) if "Expenditure" in all_df.columns else np.full(len(all_df), np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        all_df["uv"] = np.where((all_df["exp"] > 0) & (all_df["qty"] > 0), all_df["exp"] / all_df["qty"], np.nan)
    all_df["base_kf"] = _to_float_array(kgf_baseline.loc[all_m, "kg_per_unit"])
    all_df["base_src"] = kgf_baseline.loc[all_m, "KgFactorSource"].astype(str).to_numpy(dtype=object)
    all_df["base_kg"] = all_df["qty"] * all_df["base_kf"]

    by_ws = (
        all_df.groupby(["t", "s"], observed=True)
        .agg(
            rows=("qty", "size"),
            distinct_items=("j", "nunique"),
            qty_sum=("qty", "sum"),
            exp_sum=("exp", "sum"),
            baseline_served_kg=("base_kg", "sum"),
        )
        .reset_index()
        .sort_values(["t", "s"])
        .reset_index(drop=True)
    )

    top_items = (
        all_df.groupby("j", observed=True).size().sort_values(ascending=False).head(top_n).index.tolist()
    )
    if "Egg" in set(all_df["j"]) and "Egg" not in top_items:
        top_items.append("Egg")

    sub_m = np.isin(j_all, top_items) & np.isin(u_all, ["All", metric_kg_unit, "Single"])
    sub_ref = fa.loc[sub_m].reset_index()
    sub_ref["t"] = sub_ref["t"].astype(str)
    sub_ref["j"] = sub_ref["j"].astype(str)
    sub_ref["u"] = sub_ref["u"].astype(str)
    sq = _to_float_array(sub_ref["Quantity"])
    se = _to_float_array(sub_ref["Expenditure"]) if "Expenditure" in sub_ref.columns else np.full(len(sub_ref), np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        sub_ref["uv"] = np.where((se > 0) & (sq > 0), se / sq, np.nan)
    ref_meds = (
        sub_ref.dropna(subset=["uv"])
        .groupby(["j", "t", "u"], observed=True)["uv"]
        .median()
        .unstack("u")
    )

    comp_rows: list[dict[str, object]] = []
    for item in top_items:
        g = all_df[all_df["j"] == item]
        r05 = ref_meds.loc[(item, "2005-06")] if (item, "2005-06") in ref_meds.index else pd.Series(dtype=float)
        r12 = ref_meds.loc[(item, "2012-13")] if (item, "2012-13") in ref_meds.index else pd.Series(dtype=float)

        def _ratio(num: float, den: float) -> float:
            return float(num / den) if np.isfinite(num) and np.isfinite(den) and den > 0 else np.nan

        uv05_all = float(r05.get("All", np.nan))
        uv05_kg = float(r05.get(metric_kg_unit, np.nan))
        uv05_s = float(r05.get("Single", np.nan))
        uv12_all = float(r12.get("All", np.nan))
        uv12_kg = float(r12.get(metric_kg_unit, np.nan))
        uv12_s = float(r12.get("Single", np.nan))
        comp_rows.append({
            "j": item,
            "all_rows": int(len(g)),
            "baseline_source": ",".join(sorted(g["base_src"].unique())),
            "baseline_kg_factor": float(g["base_kf"].dropna().median()) if g["base_kf"].notna().any() else np.nan,
            "baseline_served_kg": float(np.nansum(g["base_kg"])),
            "uv_2005_all": uv05_all,
            "uv_2005_kg": uv05_kg,
            "uv_2005_single": uv05_s,
            "ratio_2005_all_over_single": _ratio(uv05_all, uv05_s),
            "uv_2012_all": uv12_all,
            "uv_2012_kg": uv12_kg,
            "uv_2012_single": uv12_s,
            "ratio_2012_all_over_single": _ratio(uv12_all, uv12_s),
            "ratio_2012_all_over_kg": _ratio(uv12_all, uv12_kg),
        })
    comp_df = pd.DataFrame(comp_rows)

    egg_all = all_df[all_df["j"] == "Egg"]
    u_lower = pd.Series(u_all).str.strip().str.lower().to_numpy()
    nut_dropped = int(np.isin(u_lower, list(NON_PHYSICAL_UNITS_NUTRITION)).sum())

    summary = {
        "total_all_rows": int(len(all_df)),
        "waves_with_all": sorted(all_df["t"].unique().tolist()),
        "sources_with_all": sorted(all_df["s"].unique().tolist()),
        "has_all_in_2016_17": "2016-17" in set(all_df["t"]),
        "total_all_baseline_kg": float(np.nansum(all_df["base_kg"])),
        "egg_all_rows": int(len(egg_all)),
        "egg_all_baseline_kg": float(np.nansum(egg_all["base_kg"])),
        "egg_all_share_of_all_kg": (
            float(np.nansum(egg_all["base_kg"]) / np.nansum(all_df["base_kg"]))
            if np.nansum(all_df["base_kg"]) > 0
            else np.nan
        ),
        "nutrition_non_physical_units": sorted(NON_PHYSICAL_UNITS_NUTRITION),
        "nutrition_dropped_rows": nut_dropped,
    }
    return AllUnitAuditResult(
        by_wave_source=by_ws,
        top_items_comparison=comp_df,
        summary=summary,
    )


# ---------------------------------------------------------------------------
# 4. Policy comparison across food_kg_factors, quantities, prices & nutrition
# ---------------------------------------------------------------------------

def simulate_no_kg_policies(
    fa: pd.DataFrame,
    kgf_unmasked: pd.DataFrame,
    *,
    unit_kg: Mapping[str, float] | None = None,
    baseline_cells: Sequence[tuple[str, str | None]] | None = None,
    include_nutrition: bool = True,
    kgf_nutrition_unmasked: pd.DataFrame | None = None,
    verify_direct_options: Sequence[str] = (),
) -> PolicyComparisonResult:
    """Simulate all GH #1073 ``no_kg`` options in memory on *fa* without mutating it.

    Parameters
    ----------
    fa : pd.DataFrame
        ``food_acquired`` DataFrame.
    kgf_unmasked : pd.DataFrame
        Output of ``food_kg_factors(fa, unit_kg=unit_kg, no_kg=None)``.
    verify_direct_options : sequence of option names, optional
        If provided, additionally runs direct ``food_kg_factors(fa, unit_kg=unit_kg, no_kg=spec)``
        for each named option and raises unless source, factor and the four
        recomputed ``attrs`` records equal :func:`apply_no_kg_declaration`'s.

    Kilograms are quantity times factor, so a frame carrying the survey's own
    ``Quantity_kg`` is refused.  Without a ``Price`` the ``*price`` counts are NaN.
    """
    if "Quantity_kg" in fa.columns and fa["Quantity_kg"].notna().any():
        raise ValueError("this simulation does not handle survey-recorded Quantity_kg")
    specs = policy_no_kg_specs(baseline_cells)
    j_all = _index_str(fa, "j")
    u_all = _index_str(fa, "u")
    egg_m = j_all == "Egg"
    non_egg_m = ~egg_m
    qty_all = _to_float_array(fa["Quantity"])

    # Invariant native-unit price modes (do not depend on no_kg)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fp_uv = food_prices_from_acquired(fa, units="unitvalue", unit_kg=unit_kg, no_kg=specs["baseline"])
        has_price_col = "Price" in fa.columns and fa["Price"].notna().any()
        fp_up = (
            food_prices_from_acquired(fa, units="unitprice", unit_kg=unit_kg, no_kg=specs["baseline"])
            if has_price_col
            else pd.DataFrame(columns=["Price"])
        )
    unitvalue_total = int(len(fp_uv))
    unitvalue_egg = int((_index_str(fp_uv, "j") == "Egg").sum()) if len(fp_uv) else 0
    unitprice_total = int(len(fp_up)) if has_price_col else np.nan
    unitprice_egg = (
        np.nan if not has_price_col
        else int((_index_str(fp_up, "j") == "Egg").sum()) if len(fp_up) else 0
    )

    unmasked_non_egg_src = kgf_unmasked.loc[non_egg_m, "KgFactorSource"].astype(str).to_numpy()
    unmasked_non_egg_kf = _to_float_array(kgf_unmasked.loc[non_egg_m, "kg_per_unit"])
    unmasked_non_egg_u = _to_float_array(kgf_unmasked.loc[non_egg_m, "kg_unit"])
    unmasked_non_egg_unp = _to_float_array(kgf_unmasked.loc[non_egg_m, "kg_unit_nonpurchase"])

    policy_rows: list[dict[str, object]] = []
    spillover: dict[str, dict[str, object]] = {}
    kgf_by_opt: dict[str, pd.DataFrame] = {}
    pre_cand = _pre_catch_all_candidate_mask(fa, kgf_unmasked, unit_kg=unit_kg)
    # Declarations for other items (GH #2793: solids by the gallon) are in
    # every option but ``unmasked``, so a non-Egg row is compared with the
    # frame that carries them; only the Egg cells differ between options.
    other_cells = tuple(c for c in specs["baseline"] if c[0] != "Egg")
    if other_cells:
        kgf_other = apply_no_kg_declaration(
            fa, kgf_unmasked, other_cells, unit_kg=unit_kg, pre_catch_all_cand=pre_cand,
        )
        declared_non_egg = (
            kgf_other.loc[non_egg_m, "KgFactorSource"].astype(str).to_numpy(),
            _to_float_array(kgf_other.loc[non_egg_m, "kg_per_unit"]),
            _to_float_array(kgf_other.loc[non_egg_m, "kg_unit"]),
            _to_float_array(kgf_other.loc[non_egg_m, "kg_unit_nonpurchase"]),
        )
    else:
        declared_non_egg = (unmasked_non_egg_src, unmasked_non_egg_kf,
                            unmasked_non_egg_u, unmasked_non_egg_unp)
    bare_non_egg = (unmasked_non_egg_src, unmasked_non_egg_kf,
                    unmasked_non_egg_u, unmasked_non_egg_unp)

    for opt_name in POLICY_ORDER:
        no_kg_spec = specs[opt_name]
        (unmasked_non_egg_src, unmasked_non_egg_kf,
         unmasked_non_egg_u, unmasked_non_egg_unp) = (
            bare_non_egg if opt_name == "unmasked" else declared_non_egg
        )
        kgf_opt = apply_no_kg_declaration(
            fa, kgf_unmasked, no_kg_spec, unit_kg=unit_kg, pre_catch_all_cand=pre_cand,
        )
        if opt_name in verify_direct_options:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                kgf_direct = food_kg_factors(fa, unit_kg=unit_kg, no_kg=no_kg_spec or None)
            if not np.array_equal(
                kgf_opt["KgFactorSource"].astype(str).to_numpy(),
                kgf_direct["KgFactorSource"].astype(str).to_numpy(),
            ):
                raise AssertionError(f"{opt_name}: KgFactorSource mismatch vs direct food_kg_factors")
            if not np.array_equal(
                _to_float_array(kgf_opt["kg_per_unit"]),
                _to_float_array(kgf_direct["kg_per_unit"]),
                equal_nan=True,
            ):
                raise AssertionError(f"{opt_name}: kg_per_unit mismatch vs direct food_kg_factors")
            if kgf_opt.attrs["kg_factor_declared_none"] != kgf_direct.attrs["kg_factor_declared_none"]:
                raise AssertionError(
                    f"{opt_name}: kg_factor_declared_none mismatch vs direct food_kg_factors: "
                    f"{kgf_opt.attrs['kg_factor_declared_none']} != {kgf_direct.attrs['kg_factor_declared_none']}"
                )
            if kgf_opt.attrs[KG_CATCH_ALL_ATTR] != kgf_direct.attrs[KG_CATCH_ALL_ATTR]:
                raise AssertionError(
                    f"{opt_name}: kg_factor_catch_all mismatch vs direct food_kg_factors"
                )
            if kgf_opt.attrs["kg_factor_wave_spread"] != kgf_direct.attrs["kg_factor_wave_spread"]:
                raise AssertionError(
                    f"{opt_name}: kg_factor_wave_spread mismatch vs direct food_kg_factors"
                )
        kgf_by_opt[opt_name] = kgf_opt

        # Non-Egg spillover verification
        ne_src = kgf_opt.loc[non_egg_m, "KgFactorSource"].astype(str).to_numpy()
        ne_kf = _to_float_array(kgf_opt.loc[non_egg_m, "kg_per_unit"])
        ne_u = _to_float_array(kgf_opt.loc[non_egg_m, "kg_unit"])
        ne_unp = _to_float_array(kgf_opt.loc[non_egg_m, "kg_unit_nonpurchase"])
        kf_diff = ~((np.isnan(ne_kf) & np.isnan(unmasked_non_egg_kf)) | (ne_kf == unmasked_non_egg_kf))
        src_diff = ne_src != unmasked_non_egg_src
        spillover[opt_name] = {
            "non_egg_rows": int(non_egg_m.sum()),
            "changed_source_rows": int(src_diff.sum()),
            "changed_factor_rows": int(kf_diff.sum()),
            "kg_unit_identical": bool(np.array_equal(ne_u, unmasked_non_egg_u, equal_nan=True)),
            "kg_unit_nonpurchase_identical": bool(np.array_equal(ne_unp, unmasked_non_egg_unp, equal_nan=True)),
        }

        # Derived food_quantities(units='kgs') & food_prices(kgvalue/kgprice)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fq = _derive_food_quantities_kgs_from_kgf(fa, kgf_opt)
            fp_kv = _derive_food_prices_kg_from_kgf(fa, kgf_opt, "kgvalue")
            fp_kp = (
                _derive_food_prices_kg_from_kgf(fa, kgf_opt, "kgprice")
                if has_price_col
                else pd.DataFrame(columns=["Price"])
            )

        qu = _index_str(fq, "u")
        qj = _index_str(fq, "j")
        kg_rows = qu == "kg"
        egg_kg_rows = kg_rows & (qj == "Egg")
        egg_native_rows = (~kg_rows) & (qj == "Egg")

        kf_arr = _to_float_array(kgf_opt["kg_per_unit"])
        row_kg = qty_all * kf_arr
        sources = kgf_opt.attrs["kg_factor_sources"]
        decl = kgf_opt.attrs["kg_factor_declared_none"]

        policy_rows.append({
            "option": opt_name,
            "declared_matched": int(decl["rows_matched"]),
            "declared_refused": int(decl["rows_refused"]),
            "src_metric": int(sources["metric"]),
            "src_item_unit": int(sources["item_unit"]),
            "src_item_unit_tight": int(sources["item_unit_tight"]),
            "src_item_unit_nonpurchase": int(sources["item_unit_nonpurchase"]),
            "src_unit": int(sources["unit"]),
            "src_unit_nonpurchase": int(sources["unit_nonpurchase"]),
            "src_none": int(sources["none"]),
            "total_kg": float(np.nansum(row_kg)),
            "egg_kg": float(np.nansum(row_kg[egg_m])),
            "non_egg_kg": float(np.nansum(row_kg[non_egg_m])),
            "fq_kg_rows": int(kg_rows.sum()),
            "fq_egg_kg_rows": int(egg_kg_rows.sum()),
            "fq_egg_native_rows": int(egg_native_rows.sum()),
            "fq_total_kg": float(fq.loc[kg_rows, "Quantity"].sum()),
            "fq_egg_kg": float(fq.loc[egg_kg_rows, "Quantity"].sum()),
            "fp_kgvalue_rows": int(len(fp_kv)),
            "fp_kgvalue_egg_rows": int((_index_str(fp_kv, "j") == "Egg").sum()) if len(fp_kv) else 0,
            "fp_kgprice_rows": int(len(fp_kp)) if has_price_col else np.nan,
            "fp_kgprice_egg_rows": (
                np.nan if not has_price_col
                else int((_index_str(fp_kp, "j") == "Egg").sum()) if len(fp_kp) else 0
            ),
            "fp_unitvalue_rows": unitvalue_total,
            "fp_unitvalue_egg_rows": unitvalue_egg,
            "fp_unitprice_rows": unitprice_total,
            "fp_unitprice_egg_rows": unitprice_egg,
        })

    policy_df = pd.DataFrame(policy_rows)
    base_row = policy_df.loc[policy_df["option"] == "baseline"].iloc[0]
    policy_df["delta_egg_kg_vs_baseline"] = policy_df["egg_kg"] - float(base_row["egg_kg"])
    policy_df["delta_refused_vs_baseline"] = policy_df["declared_refused"] - int(base_row["declared_refused"])

    # Residual unit comparison: Egg units still getting kg under Option (ii) vs Option (i)
    egg_df = fa.loc[egg_m].reset_index()
    egg_df["u"] = egg_df["u"].astype(str)
    egg_df["qty"] = _to_float_array(egg_df["Quantity"])
    egg_df["opt2_src"] = kgf_by_opt["option_ii"].loc[egg_m, "KgFactorSource"].astype(str).to_numpy()
    egg_df["opt2_kf"] = _to_float_array(kgf_by_opt["option_ii"].loc[egg_m, "kg_per_unit"])
    egg_df["opt2_kg"] = egg_df["qty"] * egg_df["opt2_kf"]
    egg_df["opt2b_src"] = kgf_by_opt["option_ii_b"].loc[egg_m, "KgFactorSource"].astype(str).to_numpy()
    egg_df["opt2b_kg"] = egg_df["qty"] * _to_float_array(kgf_by_opt["option_ii_b"].loc[egg_m, "kg_per_unit"])
    egg_df["opt1_src"] = kgf_by_opt["option_i"].loc[egg_m, "KgFactorSource"].astype(str).to_numpy()
    egg_df["opt1_kg"] = egg_df["qty"] * _to_float_array(kgf_by_opt["option_i"].loc[egg_m, "kg_per_unit"])

    res_rows: list[dict[str, object]] = []
    for u_val, g in egg_df.groupby("u", observed=True):
        o2_src = ",".join(sorted(g["opt2_src"].unique()))
        o1_src = ",".join(sorted(g["opt1_src"].unique()))
        if o2_src == "none" and o1_src == "none":
            continue
        res_rows.append({
            "u": u_val,
            "rows": int(len(g)),
            "is_metric": bool(o1_src == "metric"),
            "option_ii_source": o2_src,
            "option_ii_kg_factor": float(g["opt2_kf"].dropna().median()) if g["opt2_kf"].notna().any() else np.nan,
            "option_ii_kg": float(np.nansum(g["opt2_kg"])),
            "option_ii_b_kg": float(np.nansum(g["opt2b_kg"])),
            "option_i_source": o1_src,
            "option_i_kg": float(np.nansum(g["opt1_kg"])),
            "delta_opt_i_minus_opt_ii_kg": float(np.nansum(g["opt1_kg"]) - np.nansum(g["opt2_kg"])),
        })
    residual_df = pd.DataFrame(res_rows).sort_values(
        ["is_metric", "option_ii_kg", "rows", "u"], ascending=[True, False, False, True],
    ).reset_index(drop=True)

    # Nutrition._quantities simulation (NON_PHYSICAL_UNITS dropped first, as in nutrition.py)
    nut_rows: list[dict[str, object]] = []
    if include_nutrition:
        u_low = pd.Series(u_all).str.strip().str.lower().to_numpy()
        fa_phys = fa.loc[~np.isin(u_low, list(NON_PHYSICAL_UNITS_NUTRITION))]
        if kgf_nutrition_unmasked is None:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                kgf_nutrition_unmasked = food_kg_factors(fa_phys, unit_kg=unit_kg, no_kg=None)
        nut_pre_cand = _pre_catch_all_candidate_mask(fa_phys, kgf_nutrition_unmasked, unit_kg=unit_kg)
        for opt_name in POLICY_ORDER:
            no_kg_spec = specs[opt_name]
            kgf_n = apply_no_kg_declaration(
                fa_phys, kgf_nutrition_unmasked, no_kg_spec, pre_catch_all_cand=nut_pre_cand,
            )
            grp = _derive_nutrition_quantities_from_kgf(fa_phys, kgf_n)
            j_idx = grp.index.get_level_values("j").astype(str) if len(grp) else pd.Index([])
            egg_g = grp.loc[j_idx == "Egg"] if len(grp) else pd.Series(dtype=float)
            by_wave_kg: dict[str, float] = {}
            by_wave_cells: dict[str, int] = {}
            if len(egg_g):
                for w, wg in egg_g.groupby(level="t"):
                    by_wave_kg[str(w)] = float(wg.sum())
                    by_wave_cells[str(w)] = int(len(wg))
            nut_rows.append({
                "option": opt_name,
                "label": {
                    "unmasked": "nutrition_before_gh1072_no_declaration",
                    "baseline": "nutrition_current",
                }.get(opt_name, f"nutrition_with_{opt_name}"),
                "total_cells": int(len(grp)),
                "total_kg": float(grp.sum()) if len(grp) else 0.0,
                "egg_cells": int(len(egg_g)),
                "egg_kg": float(egg_g.sum()) if len(egg_g) else 0.0,
                "egg_kg_by_wave": by_wave_kg,
                "egg_cells_by_wave": by_wave_cells,
            })
    nut_df = pd.DataFrame(nut_rows)

    opt_i_row = policy_df.loc[policy_df["option"] == "option_i"].iloc[0]
    opt_ii_row = policy_df.loc[policy_df["option"] == "option_ii"].iloc[0]
    opt_iib_row = policy_df.loc[policy_df["option"] == "option_ii_b"].iloc[0]
    non_metric_res = residual_df[~residual_df["is_metric"]]

    summary = {
        "all_options_zero_non_egg_spillover": all(
            v["changed_source_rows"] == 0 and v["changed_factor_rows"] == 0
            for v in spillover.values()
        ),
        "baseline_egg_kg": float(base_row["egg_kg"]),
        "option_i_egg_kg": float(opt_i_row["egg_kg"]),
        "option_ii_egg_kg": float(opt_ii_row["egg_kg"]),
        "option_ii_b_egg_kg": float(opt_iib_row["egg_kg"]),
        "option_i_vs_option_ii_residual_units": int(len(non_metric_res)),
        "option_i_vs_option_ii_residual_rows": int(non_metric_res["rows"].sum()) if len(non_metric_res) else 0,
        "option_i_vs_option_ii_residual_kg": float(non_metric_res["option_ii_kg"].sum()) if len(non_metric_res) else 0.0,
        "option_iii_identical_to_baseline": bool(
            policy_df.loc[policy_df["option"] == "option_iii", "egg_kg"].iloc[0]
            == base_row["egg_kg"]
            and policy_df.loc[policy_df["option"] == "option_iii", "declared_refused"].iloc[0]
            == base_row["declared_refused"]
        ),
    }
    return PolicyComparisonResult(
        policy_summary=policy_df,
        nutrition_summary=nut_df,
        residual_units_opt_ii_vs_opt_i=residual_df,
        spillover=spillover,
        summary=summary,
    )


# ---------------------------------------------------------------------------
# 5. Held-data entrypoint (not memoized: the caller keeps the report)
# ---------------------------------------------------------------------------

def _load_ghanalss_inputs() -> tuple[pd.DataFrame, dict[str, float], tuple[tuple[str, str | None], ...], pd.DataFrame, pd.DataFrame]:
    """Load ``GhanaLSS`` ``food_acquired`` and its unmasked kg factors."""
    import lsms_library as ll

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = ll.Country("GhanaLSS")
        fa = c.food_acquired()
        unit_kg = c._unit_kg_factors()
        base_no_kg = c._no_kg_factor_cells()
        kgf_unmasked = food_kg_factors(fa, unit_kg=unit_kg, no_kg=None)
        u_low = pd.Series(_index_str(fa, "u")).str.strip().str.lower().to_numpy()
        fa_phys = fa.loc[~np.isin(u_low, list(NON_PHYSICAL_UNITS_NUTRITION))]
        kgf_nut_unmasked = food_kg_factors(fa_phys, unit_kg=unit_kg, no_kg=None)
    return fa, unit_kg, base_no_kg, kgf_unmasked, kgf_nut_unmasked


def run_ghanalss_egg_audit(
    *,
    include_nutrition: bool = True,
    verify_direct_options: Sequence[str] = (),
) -> GhanaEggAuditReport:
    """Run the complete GH #1073 audit on held ``GhanaLSS`` data."""
    fa, unit_kg, base_no_kg, kgf_unmasked, kgf_nut_unmasked = _load_ghanalss_inputs()
    kgf_baseline = apply_no_kg_declaration(fa, kgf_unmasked, base_no_kg)

    native = inspect_ghanalss_egg_native_labels()
    yml_cfg = read_ghanalss_no_kg_yml()
    census = build_egg_unit_census(fa, kgf_unmasked, kgf_baseline)
    all_audit = audit_all_unit_pricing(fa, kgf_baseline)
    policies = simulate_no_kg_policies(
        fa,
        kgf_unmasked,
        unit_kg=unit_kg,
        baseline_cells=base_no_kg,
        include_nutrition=include_nutrition,
        kgf_nutrition_unmasked=kgf_nut_unmasked if include_nutrition else None,
        verify_direct_options=verify_direct_options,
    )
    return GhanaEggAuditReport(
        native_labels=native,
        no_kg_yml_config=yml_cfg,
        egg_census=census,
        all_unit_audit=all_audit,
        policy_comparison=policies,
    )

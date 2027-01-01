"""Read-only feasibility and design audit for GH #1699 (GhanaLSS Phase 3b).

Evaluates whether, for ``GhanaLSS`` ``food_acquired`` rows that record
``Expenditure`` without a physical ``Quantity`` (``u == 'Value'`` rows across
GLSS1--7), the derived ``food_quantities`` path should impute
``Quantity = Expenditure / price`` from an inverted hierarchical median-price
ladder over ``Country('GhanaLSS').community_prices()`` while leaving
``food_acquired`` and ``food_prices`` untouched (GH #1132 / #781).

This is part of what #1699 asks.  The kilogram scenarios count a litre as a kilogram
unless ``volume_as_mass=False``, which is an assumption.  The issue's native-unit path,
with kilograms worked out afterwards, is covered only for items priced in one unit.
The holdout uses rows whose unit the household reported; the rows to be imputed have
none, and are bought in other proportions, so its errors do not measure theirs.

In 2012-13 up to 20 clusters share one market and carry its prices, so "one vote per
cluster" counts a shared market more than once.

No library module imports this file.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

import numpy as np
import pandas as pd

from lsms_library import transformations as tr

DERIVATION_KEY = "GhanaLSS::food_quantities::community-price-imputed"
ALL_GHANALSS_WAVES = (
    "1987-88",
    "1988-89",
    "1991-92",
    "1998-99",
    "2005-06",
    "2012-13",
    "2016-17",
)
HOLDOUT_WAVES = ("1998-99", "2005-06", "2012-13", "2016-17")


def _metric_kg_map(*, volume_as_mass: bool = True) -> dict[str, float]:
    """Canonical lowercase metric unit -> kg factor map from ``transformations``."""
    factors = {str(k).lower(): float(v) for k, v in tr.KNOWN_METRIC.items()}
    if not volume_as_mass:
        for fluid in tr._FLUID_UNITS:
            factors.pop(str(fluid).lower(), None)
    return factors


def _to_flat(df: pd.DataFrame) -> pd.DataFrame:
    """Return a flat copy with named index levels promoted to columns."""
    has_named_index = any(name is not None for name in (df.index.names or []))
    return df.reset_index().copy() if has_named_index else df.copy()


def _cluster_geo(df: pd.DataFrame, geo_col: str) -> pd.DataFrame:
    """One ``geo_col`` per ``(t, v)``; refuses a cluster with two."""
    geo = _to_flat(df)
    if not {"t", "v", geo_col}.issubset(geo.columns):
        raise ValueError(f"cluster_geo_df must contain columns ('t', 'v', {geo_col!r})")
    geo = geo[["t", "v", geo_col]].astype("string").dropna(subset=["t", "v"])
    geo = geo.drop_duplicates().reset_index(drop=True)
    conflicting = int(geo.duplicated(["t", "v"]).sum())
    if conflicting:
        raise ValueError(f"{conflicting} (t, v) with more than one {geo_col}")
    return geo


def _combine_derivation(existing: Any, added: str) -> str:
    """Combine Derivation keys with ``+`` in sorted order per ``derivations.py``."""
    if existing is None or (isinstance(existing, float) and np.isnan(existing)) or pd.isna(existing):
        return added
    parts = [p.strip() for p in str(existing).split("+") if p.strip()]
    if added not in parts:
        parts.append(added)
    return "+".join(sorted(parts))


def normalize_community_prices(
    cp_df: pd.DataFrame,
    *,
    unit_mode: str = "metric_kg",
    apply_gh826_screen: bool = True,
    exclude_clusters: Iterable[str] | None = None,
    volume_as_mass: bool = True,
) -> tuple[pd.DataFrame, dict[str, int]]:
    """Validate and convert ``community_prices`` rows to comparable unit prices.

    Parameters
    ----------
    cp_df : pd.DataFrame
        ``community_prices`` frame with index or columns ``(t, v, j, u, obs)``
        and numeric columns ``Price`` and ``NumberOfUnits``.
    unit_mode : {'metric_kg', 'native', 'kg_else_single_native'}
        - ``'metric_kg'``: retain only metric units in ``KNOWN_METRIC`` (subject
          to ``volume_as_mass``) and compute per-kg price
          ``Price / (NumberOfUnits * kg_per_unit)``, setting ``price_unit='kg'``.
        - ``'native'``: retain all screened valid observations and compute
          ``Price / NumberOfUnits`` at ``price_unit=u``.
        - ``'kg_else_single_native'``: convert metric rows to per-kg
          (``price_unit='kg'``) while retaining non-metric rows at native ``u``
          (``Price / NumberOfUnits``).
    apply_gh826_screen : bool, default True
        Apply the constant-free GH #826 screen on ``2016-17``: retain an
        observation only when ``u`` is metric or ``NumberOfUnits == 1.0``,
        preventing container gram-weight entries (e.g. ``Millet`` / ``Bowl``
        with ``NumberOfUnits = 4000``) from dividing ``Price`` by 4,000.
    exclude_clusters : Iterable[str] or None, default None
        Optional caller-supplied cluster ``v`` IDs to exclude (for example, the
        two documented ``2016-17`` clusters carrying a mis-keyed sibling EA's
        rows per ``GhanaLSS/_/CONTENTS.org:5167-5172``).
    volume_as_mass : bool, default True
        Forwarded to the ``KNOWN_METRIC`` fluid-unit filter.

    Returns
    -------
    tuple[pd.DataFrame, dict[str, int]]
        ``(normalized_df, diagnostics)``.
    """
    if unit_mode not in {"metric_kg", "native", "kg_else_single_native"}:
        raise ValueError(
            f"unit_mode must be 'metric_kg', 'native', or 'kg_else_single_native'; got {unit_mode!r}"
        )

    df = _to_flat(cp_df)
    required = {"t", "v", "j", "u", "Price", "NumberOfUnits"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"community_prices frame lacks required columns: {sorted(missing)}")

    rows_in = int(len(df))
    if rows_in == 0:
        empty = pd.DataFrame(
            columns=["t", "v", "j", "u", "obs", "Price", "NumberOfUnits", "price_unit", "unit_price"]
        )
        return empty, {
            "rows_in": 0,
            "dropped_invalid_price": 0,
            "dropped_invalid_nu": 0,
            "dropped_gh826_screen": 0,
            "dropped_excluded_clusters": 0,
            "dropped_non_metric": 0,
            "rows_out": 0,
        }

    df["t"] = df["t"].astype("string")
    df["v"] = df["v"].astype("string")
    df["j"] = df["j"].astype("string")
    df["u_str"] = df["u"].astype("string")
    df["Price"] = pd.to_numeric(df["Price"], errors="coerce").astype(float)
    df["NumberOfUnits"] = pd.to_numeric(df["NumberOfUnits"], errors="coerce").astype(float)

    metric_map = _metric_kg_map(volume_as_mass=volume_as_mass)
    kg_fac = df["u_str"].str.lower().map(metric_map)
    df["kg_fac"] = kg_fac

    valid_price = df["Price"].notna() & np.isfinite(df["Price"]) & (df["Price"] > 0)
    dropped_invalid_price = int((~valid_price).sum())
    df = df.loc[valid_price].copy()

    valid_nu = (
        df["NumberOfUnits"].notna()
        & np.isfinite(df["NumberOfUnits"])
        & (df["NumberOfUnits"] > 0)
    )
    dropped_invalid_nu = int((~valid_nu).sum())
    df = df.loc[valid_nu].copy()

    dropped_excluded_clusters = 0
    if exclude_clusters is not None:
        excl_set = {str(x) for x in exclude_clusters}
        if excl_set:
            excluded = df["v"].isin(excl_set)
            dropped_excluded_clusters = int(excluded.sum())
            df = df.loc[~excluded].copy()

    dropped_gh826_screen = 0
    if apply_gh826_screen:
        is16 = df["t"] == "2016-17"
        keep_screen = (~is16) | df["kg_fac"].notna() | (df["NumberOfUnits"] == 1.0)
        dropped_gh826_screen = int((~keep_screen).sum())
        df = df.loc[keep_screen].copy()

    dropped_non_metric = 0
    if unit_mode == "metric_kg":
        is_metric = df["kg_fac"].notna()
        dropped_non_metric = int((~is_metric).sum())
        df = df.loc[is_metric].copy()
        df["unit_price"] = df["Price"] / (df["NumberOfUnits"] * df["kg_fac"])
        df["price_unit"] = pd.Series("kg", index=df.index, dtype="string")
    elif unit_mode == "native":
        df["unit_price"] = df["Price"] / df["NumberOfUnits"]
        df["price_unit"] = df["u_str"].astype("string")
    else:
        is_metric = df["kg_fac"].notna()
        df["unit_price"] = np.where(
            is_metric,
            df["Price"] / (df["NumberOfUnits"] * df["kg_fac"]),
            df["Price"] / df["NumberOfUnits"],
        )
        df["price_unit"] = pd.Series(
            np.where(is_metric, "kg", df["u_str"].to_numpy()),
            index=df.index,
            dtype="string",
        )

    keep_cols = ["t", "v", "j", "u", "Price", "NumberOfUnits", "price_unit", "unit_price"]
    if "obs" in df.columns:
        keep_cols.insert(4, "obs")
    out = df[keep_cols].reset_index(drop=True)
    diagnostics = {
        "rows_in": rows_in,
        "dropped_invalid_price": dropped_invalid_price,
        "dropped_invalid_nu": dropped_invalid_nu,
        "dropped_gh826_screen": dropped_gh826_screen,
        "dropped_excluded_clusters": dropped_excluded_clusters,
        "dropped_non_metric": dropped_non_metric,
        "rows_out": int(len(out)),
    }
    return out, diagnostics


def classify_item_units(norm_df: pd.DataFrame) -> pd.DataFrame:
    """Classify each ``(t, j)`` in normalized community prices by unit ambiguity.

    Returns a DataFrame with columns ``(t, j, n_price_units, has_kg, status,
    resolved_unit)`` where ``status`` is one of:

    - ``'metric_kg'``: at least one metric observation exists (``resolved_unit='kg'``).
    - ``'single_nonkg'``: no metric observation, exactly one native unit exists.
    - ``'ambiguous_multi_unit'``: no metric observation and >1 distinct native units
      exist (``resolved_unit=pd.NA``).
    """
    if len(norm_df) == 0:
        return pd.DataFrame(
            columns=["t", "j", "n_price_units", "has_kg", "status", "resolved_unit"]
        )

    grp = norm_df.groupby(["t", "j"], dropna=False)["price_unit"]
    rows = []
    for (t, j), ser in grp:
        units = sorted({str(x) for x in ser.dropna().unique()})
        has_kg = "kg" in units
        if has_kg:
            status = "metric_kg"
            resolved = "kg"
        elif len(units) == 1:
            status = "single_nonkg"
            resolved = units[0]
        else:
            status = "ambiguous_multi_unit"
            resolved = pd.NA
        rows.append(
            {
                "t": t,
                "j": j,
                "n_price_units": len(units),
                "has_kg": has_kg,
                "status": status,
                "resolved_unit": resolved,
            }
        )
    out = pd.DataFrame(rows)
    out["t"] = out["t"].astype("string")
    out["j"] = out["j"].astype("string")
    out["status"] = out["status"].astype("string")
    out["resolved_unit"] = out["resolved_unit"].astype("string")
    return out


def build_community_price_ladder(
    cp_df: pd.DataFrame,
    cluster_geo_df: pd.DataFrame,
    *,
    geo_col: str = "Region",
    obs_reducer: str = "cluster_median_first",
    unit_mode: str = "metric_kg",
    apply_gh826_screen: bool = True,
    exclude_clusters: Iterable[str] | None = None,
    min_v_obs: int = 1,
    min_geo_n: int = 1,
    min_wave_n: int = 1,
    volume_as_mass: bool = True,
) -> dict[str, Any]:
    """Build an inverted hierarchical median-price ladder from ``community_prices``.

    Geography rungs: cluster ``v`` -> intermediate ``geo_col`` (``Region`` or
    ``strata``) -> wave national ``t``.

    Parameters
    ----------
    obs_reducer : {'cluster_median_first', 'pooled_obs'}
        - ``'cluster_median_first'``: collapse vendor ``obs`` within each
          ``(t, v, j, price_unit)`` by median first so every cluster casts one
          equal vote at higher geographic rungs (matching
          ``lsms_library._community_prices._compare``).
        - ``'pooled_obs'``: pool all raw vendor observations directly at higher
          rungs.
    """
    if obs_reducer not in {"cluster_median_first", "pooled_obs"}:
        raise ValueError(
            f"obs_reducer must be 'cluster_median_first' or 'pooled_obs'; got {obs_reducer!r}"
        )

    norm, norm_diag = normalize_community_prices(
        cp_df,
        unit_mode=unit_mode,
        apply_gh826_screen=apply_gh826_screen,
        exclude_clusters=exclude_clusters,
        volume_as_mass=volume_as_mass,
    )
    item_cls = classify_item_units(norm)

    if unit_mode == "kg_else_single_native" and len(norm) > 0:
        resolved = item_cls.loc[item_cls["resolved_unit"].notna(), ["t", "j", "resolved_unit"]]
        norm = norm.merge(resolved, on=["t", "j"], how="inner")
        norm = norm.loc[norm["price_unit"] == norm["resolved_unit"]].drop(
            columns=["resolved_unit"]
        )

    geo = _cluster_geo(cluster_geo_df, geo_col)

    if len(norm) == 0:
        empty_v = pd.DataFrame(columns=["t", "v", "j", "price_unit", "price", "n"])
        empty_g = pd.DataFrame(columns=["t", geo_col, "j", "price_unit", "price", "n"])
        empty_w = pd.DataFrame(columns=["t", "j", "price_unit", "price", "n"])
        return {
            "v_table": empty_v,
            "geo_table": empty_g,
            "wave_table": empty_w,
            "item_unit_classification": item_cls,
            "diagnostics": {
                **norm_diag,
                "geo_col": geo_col,
                "obs_reducer": obs_reducer,
                "unit_mode": unit_mode,
                "ambiguous_multi_unit_items": int(
                    (item_cls["status"] == "ambiguous_multi_unit").sum()
                )
                if len(item_cls)
                else 0,
            },
        }

    norm = norm.merge(geo, on=["t", "v"], how="left", validate="many_to_one")

    v_table = (
        norm.groupby(["t", "v", "j", "price_unit"], dropna=False)["unit_price"]
        .agg(price="median", n="count")
        .reset_index()
    )
    v_table = v_table.loc[v_table["n"] >= min_v_obs].reset_index(drop=True)

    if obs_reducer == "cluster_median_first":
        higher_base = (
            norm.groupby(["t", "v", geo_col, "j", "price_unit"], dropna=False)["unit_price"]
            .median()
            .reset_index()
        )
    else:
        higher_base = norm[["t", "v", geo_col, "j", "price_unit", "unit_price"]].copy()

    geo_valid = higher_base.loc[higher_base[geo_col].notna()]
    geo_table = (
        geo_valid.groupby(["t", geo_col, "j", "price_unit"], dropna=False)["unit_price"]
        .agg(price="median", n="count")
        .reset_index()
    )
    geo_table = geo_table.loc[geo_table["n"] >= min_geo_n].reset_index(drop=True)

    wave_table = (
        higher_base.groupby(["t", "j", "price_unit"], dropna=False)["unit_price"]
        .agg(price="median", n="count")
        .reset_index()
    )
    wave_table = wave_table.loc[wave_table["n"] >= min_wave_n].reset_index(drop=True)

    ambiguous_items = int((item_cls["status"] == "ambiguous_multi_unit").sum())
    return {
        "v_table": v_table,
        "geo_table": geo_table,
        "wave_table": wave_table,
        "item_unit_classification": item_cls,
        "diagnostics": {
            **norm_diag,
            "geo_col": geo_col,
            "obs_reducer": obs_reducer,
            "unit_mode": unit_mode,
            "ambiguous_multi_unit_items": ambiguous_items,
            "v_cells": int(len(v_table)),
            "geo_cells": int(len(geo_table)),
            "wave_cells": int(len(wave_table)),
        },
    }


def impute_value_quantities(
    food_acquired_df: pd.DataFrame,
    cp_df: pd.DataFrame,
    cluster_geo_df: pd.DataFrame,
    *,
    geo_col: str = "Region",
    obs_reducer: str = "cluster_median_first",
    unit_mode: str = "metric_kg",
    apply_gh826_screen: bool = True,
    exclude_clusters: Iterable[str] | None = None,
    min_v_obs: int = 1,
    min_geo_n: int = 1,
    min_wave_n: int = 1,
    volume_as_mass: bool = True,
    derivation_key: str = DERIVATION_KEY,
    target_waves: Iterable[str] | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Prototype Phase 3b imputation on a copy of ``food_acquired``.

    Leaves ``food_acquired_df`` untouched. Only rows with ``u == 'Value'`` (and
    ``t in target_waves`` when given) with finite ``Expenditure > 0`` receive
    ``Quantity = Expenditure / p_hat``, a resolved unit ``u``, ``imputation_rung``,
    and a stamped ``Derivation`` key. Unmatched ``u == 'Value'`` rows and all
    non-``Value`` rows are preserved verbatim.
    """
    if unit_mode not in {"metric_kg", "kg_else_single_native"}:
        raise ValueError(
            "impute_value_quantities requires unit_mode in {'metric_kg', 'kg_else_single_native'}"
        )

    ladder = build_community_price_ladder(
        cp_df,
        cluster_geo_df,
        geo_col=geo_col,
        obs_reducer=obs_reducer,
        unit_mode=unit_mode,
        apply_gh826_screen=apply_gh826_screen,
        exclude_clusters=exclude_clusters,
        min_v_obs=min_v_obs,
        min_geo_n=min_geo_n,
        min_wave_n=min_wave_n,
        volume_as_mass=volume_as_mass,
    )

    # Rows are written back by label below, so the labels must name one row each.
    fa = _to_flat(food_acquired_df).reset_index(drop=True)
    fa["t"] = fa["t"].astype("string")
    fa["v"] = fa["v"].astype("string")
    fa["j"] = fa["j"].astype("string")
    fa["u"] = fa["u"].astype("string")
    fa["Expenditure"] = pd.to_numeric(fa["Expenditure"], errors="coerce").astype(float)
    fa["Quantity"] = pd.to_numeric(fa["Quantity"], errors="coerce").astype(float)
    if "Derivation" not in fa.columns:
        fa["Derivation"] = pd.Series(pd.NA, index=fa.index, dtype="string")
    else:
        fa["Derivation"] = fa["Derivation"].astype("string")

    geo = _cluster_geo(cluster_geo_df, geo_col)

    is_value = fa["u"] == "Value"
    if target_waves is not None:
        target_set = {str(w) for w in target_waves}
        eligible = is_value & fa["t"].isin(target_set)
    else:
        eligible = is_value
    eligible = eligible & fa["Expenditure"].notna() & np.isfinite(fa["Expenditure"]) & (fa["Expenditure"] > 0)

    fa["imputation_rung"] = pd.Series(pd.NA, index=fa.index, dtype="string")
    fa["imputed_price"] = np.nan

    if eligible.any():
        sub = fa.loc[eligible, ["t", "v", "j", "Expenditure"]].copy()
        sub["_row_pos"] = sub.index.to_numpy()
        sub = sub.merge(geo, on=["t", "v"], how="left", validate="many_to_one")

        vt = ladder["v_table"][["t", "v", "j", "price_unit", "price"]].rename(
            columns={"price": "p_v", "price_unit": "u_v"}
        )
        gt = ladder["geo_table"][["t", geo_col, "j", "price_unit", "price"]].rename(
            columns={"price": "p_g", "price_unit": "u_g"}
        )
        wt = ladder["wave_table"][["t", "j", "price_unit", "price"]].rename(
            columns={"price": "p_w", "price_unit": "u_w"}
        )

        sub = sub.merge(vt, on=["t", "v", "j"], how="left", validate="many_to_one")
        sub = sub.merge(gt, on=["t", geo_col, "j"], how="left", validate="many_to_one")
        sub = sub.merge(wt, on=["t", "j"], how="left", validate="many_to_one")

        p_hat = sub["p_v"].fillna(sub["p_g"]).fillna(sub["p_w"])
        u_hat = sub["u_v"].fillna(sub["u_g"]).fillna(sub["u_w"])
        rung = np.where(
            sub["p_v"].notna(),
            "v",
            np.where(
                sub["p_g"].notna(),
                geo_col,
                np.where(sub["p_w"].notna(), "wave", "unmatched"),
            ),
        )
        matched = p_hat.notna().to_numpy()
        pos_all = sub["_row_pos"].to_numpy()
        fa.loc[pos_all, "imputation_rung"] = rung

        if matched.any():
            pos_m = pos_all[matched]
            p_m = p_hat.to_numpy(dtype=float)[matched]
            u_m = u_hat.astype("string").to_numpy()[matched]
            exp_m = sub["Expenditure"].to_numpy(dtype=float)[matched]
            fa.loc[pos_m, "Quantity"] = exp_m / p_m
            fa.loc[pos_m, "u"] = u_m
            fa.loc[pos_m, "imputed_price"] = p_m
            existing_deriv = fa.loc[pos_m, "Derivation"].tolist()
            fa.loc[pos_m, "Derivation"] = pd.Series(
                [_combine_derivation(d, derivation_key) for d in existing_deriv],
                index=pos_m,
                dtype="string",
            )

    rung_counts = (
        fa.loc[eligible, "imputation_rung"].value_counts(dropna=False).to_dict()
        if eligible.any()
        else {}
    )
    summary = {
        "rows_total": int(len(fa)),
        "rows_eligible_value": int(eligible.sum()),
        "rows_imputed": int((fa["imputation_rung"].isin(["v", geo_col, "wave"])).sum()),
        "rung_counts": {str(k): int(v) for k, v in rung_counts.items()},
        "ladder_diagnostics": ladder["diagnostics"],
    }
    return fa, summary


def census_ghanalss_value_vs_community_prices(
    fa_df: pd.DataFrame,
    cp_df: pd.DataFrame,
    sample_df: pd.DataFrame,
    cluster_geo_df: pd.DataFrame,
    *,
    min_v_obs: int = 1,
    min_geo_n: int = 1,
    min_wave_n: int = 1,
    waves: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Coverage of ``u == 'Value'`` rows by ``community_prices``, by wave.

    ``value_exp_j_in_cp_pct`` and the ``value_exp_*_pct`` by unit status are shares of
    expenditure on items the price file covers at all.  They are ceilings.  The
    ``rung_*`` columns count the rows a price reaches, among rows with a finite positive
    ``Expenditure``.
    """
    fa = _to_flat(fa_df)
    cp = _to_flat(cp_df)
    samp = _to_flat(sample_df)
    cgeo = _to_flat(cluster_geo_df)

    for frame in (fa, cp, samp, cgeo):
        for col in ("t", "v", "j", "u", "s", "Region", "strata"):
            if col in frame.columns:
                frame[col] = frame[col].astype("string")

    wave_list = list(waves) if waves is not None else sorted(fa["t"].dropna().unique().tolist())

    # Cluster geography tables: Region (all 7 waves) and strata (NULL in GLSS1/2)
    v_reg = _cluster_geo(cgeo, "Region")
    v_str = _cluster_geo(samp, "strata")

    # Build ladders for comparisons
    lad_cmf = build_community_price_ladder(
        cp, v_reg, geo_col="Region", obs_reducer="cluster_median_first",
        unit_mode="metric_kg", min_v_obs=min_v_obs, min_geo_n=min_geo_n, min_wave_n=min_wave_n,
    )
    lad_pool = build_community_price_ladder(
        cp, v_reg, geo_col="Region", obs_reducer="pooled_obs",
        unit_mode="metric_kg", min_v_obs=min_v_obs, min_geo_n=min_geo_n, min_wave_n=min_wave_n,
    )
    lad_str = build_community_price_ladder(
        cp, v_str, geo_col="strata", obs_reducer="cluster_median_first",
        unit_mode="metric_kg", min_v_obs=min_v_obs, min_geo_n=min_geo_n, min_wave_n=min_wave_n,
    )
    lad_t10 = build_community_price_ladder(
        cp, v_reg, geo_col="Region", obs_reducer="pooled_obs",
        unit_mode="metric_kg", min_v_obs=10, min_geo_n=10, min_wave_n=1,
    )
    lad_kg_nat = build_community_price_ladder(
        cp, v_reg, geo_col="Region", obs_reducer="cluster_median_first",
        unit_mode="kg_else_single_native", min_v_obs=min_v_obs, min_geo_n=min_geo_n, min_wave_n=min_wave_n,
    )

    norm_all, _ = normalize_community_prices(cp, unit_mode="native", apply_gh826_screen=True)
    item_cls_all = lad_kg_nat["item_unit_classification"]

    def _attach_prices(val_df: pd.DataFrame, ladder: dict[str, Any], geo_col: str) -> pd.DataFrame:
        vt = ladder["v_table"][["t", "v", "j", "price"]].rename(columns={"price": "p_v"})
        gt = ladder["geo_table"][["t", geo_col, "j", "price"]].rename(columns={"price": "p_g"})
        wt = ladder["wave_table"][["t", "j", "price"]].rename(columns={"price": "p_w"})
        m = val_df.merge(vt, on=["t", "v", "j"], how="left", validate="many_to_one")
        m = m.merge(gt, on=["t", geo_col, "j"], how="left", validate="many_to_one")
        m = m.merge(wt, on=["t", "j"], how="left", validate="many_to_one")
        m["p_hat"] = m["p_v"].fillna(m["p_g"]).fillna(m["p_w"])
        m["rung"] = np.where(
            m["p_v"].notna(),
            "v",
            np.where(m["p_g"].notna(), geo_col, np.where(m["p_w"].notna(), "wave", "unmatched")),
        )
        return m

    records = []
    for t in wave_list:
        fa_t = fa.loc[fa["t"] == t]
        cp_t = cp.loc[cp["t"] == t]
        norm_t = norm_all.loc[norm_all["t"] == t]
        samp_t = samp.loc[samp["t"] == t]

        is_val = fa_t["u"] == "Value"
        fa_val = fa_t.loc[is_val].copy()
        tot_exp = float(fa_t["Expenditure"].sum(skipna=True))
        val_exp = float(fa_val["Expenditure"].sum(skipna=True))

        val_purch = int((fa_val["s"] == "purchased").sum()) if "s" in fa_val.columns else 0
        val_prod = int((fa_val["s"] == "produced").sum()) if "s" in fa_val.columns else 0

        s_vs = set(samp_t["v"].dropna().unique())
        p_vs = set(cp_t["v"].dropna().unique())
        v_ov = s_vs & p_vs

        fa_val_js = set(fa_val["j"].dropna().unique())
        cp_js = set(cp_t["j"].dropna().unique())
        ov_js = fa_val_js & cp_js

        # Multi-unit check among matched food items in raw community_prices
        cp_matched = cp_t.loc[cp_t["j"].isin(ov_js)]
        multi_unit_matched = int((cp_matched.groupby("j")["u"].nunique() > 1).sum()) if len(cp_matched) else 0

        cls_t = item_cls_all.loc[(item_cls_all["t"] == t) & item_cls_all["j"].isin(fa_val_js)]
        j_metric = set(cls_t.loc[cls_t["status"] == "metric_kg", "j"])
        j_single_nonkg = set(cls_t.loc[cls_t["status"] == "single_nonkg", "j"])
        j_ambig = set(cls_t.loc[cls_t["status"] == "ambiguous_multi_unit", "j"])

        spent = pd.to_numeric(fa_val["Expenditure"], errors="coerce").astype(float)
        fa_eligible = fa_val.loc[np.isfinite(spent) & (spent > 0)]
        fa_val_geo = fa_eligible[["t", "v", "j", "Expenditure"]].merge(v_reg, on=["t", "v"], how="left")
        fa_val_geo = fa_val_geo.merge(v_str, on=["t", "v"], how="left")

        m_cmf = _attach_prices(fa_val_geo, lad_cmf, "Region")
        m_pool = _attach_prices(fa_val_geo, lad_pool, "Region")
        m_str = _attach_prices(fa_val_geo, lad_str, "strata")
        m_t10 = _attach_prices(fa_val_geo, lad_t10, "Region")

        def _exp_pct(df_m: pd.DataFrame, rung_name: str) -> float:
            if val_exp <= 0:
                return 0.0
            return float(df_m.loc[df_m["rung"] == rung_name, "Expenditure"].sum() / val_exp * 100.0)

        both = m_cmf["p_hat"].notna() & m_pool["p_hat"].notna()
        higher = both & (m_cmf["rung"] != "v")
        if both.any():
            diff_all = np.abs(np.log(m_cmf.loc[both, "p_hat"] / m_pool.loc[both, "p_hat"]))
            obs_all_med = float(np.median(diff_all))
            obs_all_p90 = float(np.quantile(diff_all, 0.90))
        else:
            obs_all_med = obs_all_p90 = np.nan
        if higher.any():
            diff_hi = np.abs(np.log(m_cmf.loc[higher, "p_hat"] / m_pool.loc[higher, "p_hat"]))
            obs_hi_med = float(np.median(diff_hi))
            obs_hi_p90 = float(np.quantile(diff_hi, 0.90))
        else:
            obs_hi_med = obs_hi_p90 = np.nan

        records.append(
            {
                "t": t,
                "fa_rows": int(len(fa_t)),
                "value_rows": int(len(fa_val)),
                "value_eligible_rows": int(len(fa_eligible)),
                "value_purchased_rows": val_purch,
                "value_produced_rows": val_prod,
                "value_row_share_pct": float(len(fa_val) / len(fa_t) * 100.0) if len(fa_t) else 0.0,
                "value_exp_share_pct": float(val_exp / tot_exp * 100.0) if tot_exp > 0 else 0.0,
                "cp_rows": int(len(cp_t)),
                "cp_valid_screened_rows": int(len(norm_t)),
                "cp_n_j": int(len(cp_js)),
                "cp_n_u": int(cp_t["u"].nunique(dropna=True)),
                "sample_n_v": int(len(s_vs)),
                "cp_n_v": int(len(p_vs)),
                "cp_v_in_sample": int(len(v_ov)),
                "sample_v_priced_pct": float(len(v_ov) / len(s_vs) * 100.0) if len(s_vs) else 0.0,
                "fa_value_n_j": int(len(fa_val_js)),
                "overlap_n_j": int(len(ov_js)),
                "overlap_metric_kg_n_j": int(len(j_metric)),
                "overlap_single_nonkg_n_j": int(len(j_single_nonkg)),
                "overlap_ambig_nonkg_n_j": int(len(j_ambig)),
                "multi_unit_matched_n_j": multi_unit_matched,
                "value_rows_j_in_cp": int(fa_val["j"].isin(ov_js).sum()),
                "value_exp_j_in_cp_pct": float(
                    fa_val.loc[fa_val["j"].isin(ov_js), "Expenditure"].sum() / val_exp * 100.0
                )
                if val_exp > 0
                else 0.0,
                "value_exp_metric_kg_pct": float(
                    fa_val.loc[fa_val["j"].isin(j_metric), "Expenditure"].sum() / val_exp * 100.0
                )
                if val_exp > 0
                else 0.0,
                "value_exp_single_nonkg_pct": float(
                    fa_val.loc[fa_val["j"].isin(j_single_nonkg), "Expenditure"].sum() / val_exp * 100.0
                )
                if val_exp > 0
                else 0.0,
                "value_exp_ambig_nonkg_pct": float(
                    fa_val.loc[fa_val["j"].isin(j_ambig), "Expenditure"].sum() / val_exp * 100.0
                )
                if val_exp > 0
                else 0.0,
                # Rung expenditure shares (Region ladder, metric_kg, min=1)
                "rung_v_rows": int((m_cmf["rung"] == "v").sum()),
                "rung_region_rows": int((m_cmf["rung"] == "Region").sum()),
                "rung_wave_rows": int((m_cmf["rung"] == "wave").sum()),
                "rung_unmatched_rows": int((m_cmf["rung"] == "unmatched").sum()),
                "rung_v_exp_pct": _exp_pct(m_cmf, "v"),
                "rung_region_exp_pct": _exp_pct(m_cmf, "Region"),
                "rung_wave_exp_pct": _exp_pct(m_cmf, "wave"),
                "rung_unmatched_exp_pct": _exp_pct(m_cmf, "unmatched"),
                # Strata ladder comparison (GLSS1/2 strata is NULL)
                "strata_rung_strata_exp_pct": _exp_pct(m_str, "strata"),
                "strata_rung_wave_exp_pct": _exp_pct(m_str, "wave"),
                # Threshold=10 (median_price_valuation default) comparison
                "thresh10_rung_v_exp_pct": _exp_pct(m_t10, "v"),
                "thresh10_rung_region_exp_pct": _exp_pct(m_t10, "Region"),
                "thresh10_rung_wave_exp_pct": _exp_pct(m_t10, "wave"),
                # obs-reducer sensitivity
                "obs_diff_all_med": obs_all_med,
                "obs_diff_all_p90": obs_all_p90,
                "obs_diff_higher_med": obs_hi_med,
                "obs_diff_higher_p90": obs_hi_p90,
            }
        )

    return {
        "by_wave": pd.DataFrame(records).set_index("t"),
        "ladder_diagnostics": lad_cmf["diagnostics"],
    }


def _summarize_log_errors(
    q_obs: np.ndarray,
    q_hat: np.ndarray,
    n_items: int,
) -> dict[str, Any]:
    """Compute distribution summary of ``log(q_hat / q_obs)``."""
    valid = (
        np.isfinite(q_obs)
        & np.isfinite(q_hat)
        & (q_obs > 0)
        & (q_hat > 0)
    )
    n = int(valid.sum())
    if n == 0:
        return {
            "n_rows": 0,
            "n_items": 0,
            "median_log_error": np.nan,
            "median_ratio": np.nan,
            "mdale": np.nan,
            "mdale_factor": np.nan,
            "iqr_log_error": np.nan,
            "p10": np.nan,
            "p25": np.nan,
            "p75": np.nan,
            "p90": np.nan,
            "within_2x_pct": np.nan,
            "within_1_5x_pct": np.nan,
        }
    le = np.log(q_hat[valid] / q_obs[valid])
    ale = np.abs(le)
    p10, p25, p50, p75, p90 = [float(x) for x in np.quantile(le, [0.10, 0.25, 0.50, 0.75, 0.90])]
    mdale = float(np.median(ale))
    return {
        "n_rows": n,
        "n_items": int(n_items),
        "median_log_error": p50,
        "median_ratio": float(np.exp(p50)),
        "mdale": mdale,
        "mdale_factor": float(np.exp(mdale)),
        "iqr_log_error": float(p75 - p25),
        "p10": p10,
        "p25": p25,
        "p75": p75,
        "p90": p90,
        "within_2x_pct": float((ale <= np.log(2.0)).mean() * 100.0),
        "within_1_5x_pct": float((ale <= np.log(1.5)).mean() * 100.0),
    }


def validate_holdout_quantified_waves(
    fa_df: pd.DataFrame,
    cp_df: pd.DataFrame,
    cluster_geo_df: pd.DataFrame,
    *,
    kg_factors_df: pd.DataFrame | None = None,
    no_kg: Any = None,
    unit_kg: Any = None,
    obs_reducer: str = "cluster_median_first",
    apply_gh826_screen: bool = True,
    exclude_clusters: Iterable[str] | None = None,
    waves: Sequence[str] = HOLDOUT_WAVES,
) -> pd.DataFrame:
    """Compare ``Expenditure / community_price`` with quantities households reported.

    Descriptive.  These rows have a reported unit; the rows to be imputed do not.

    Evaluates both:
    - ``mode='native_exact_ju'``: compares ``Expenditure / p_native(j, u)``
      directly against household reported ``Quantity`` where ``u`` matches
      ``community_prices``.
    - ``mode='metric_kg_vs_quantity_kg'``: compares ``Expenditure / p_kg(j)``
      against ``Quantity * kg_per_unit`` (from ``transformations.food_kg_factors``),
      plus on ``2016-17`` purchased rows splits by household own metric vs
      non-metric unit.
    """
    if kg_factors_df is None:
        kg_factors_df = tr.food_kg_factors(fa_df, no_kg=no_kg, unit_kg=unit_kg)
    # The factors are attached by position.
    if not kg_factors_df.index.equals(fa_df.index):
        raise ValueError("kg_factors_df must have the index of fa_df, in the same order")

    fa = _to_flat(fa_df)
    fa["t"] = fa["t"].astype("string")
    fa["v"] = fa["v"].astype("string")
    fa["j"] = fa["j"].astype("string")
    fa["u_str"] = fa["u"].astype("string")
    fa["s"] = fa["s"].astype("string") if "s" in fa.columns else pd.Series("all", index=fa.index, dtype="string")
    fa["Quantity"] = pd.to_numeric(fa["Quantity"], errors="coerce").astype(float)
    fa["Expenditure"] = pd.to_numeric(fa["Expenditure"], errors="coerce").astype(float)
    fa["kg_per_unit"] = pd.to_numeric(kg_factors_df["kg_per_unit"].to_numpy(), errors="coerce").astype(float)
    fa["Quantity_kg"] = fa["Quantity"] * fa["kg_per_unit"]

    cgeo = _cluster_geo(cluster_geo_df, "Region")
    fa = fa.merge(cgeo, on=["t", "v"], how="left", validate="many_to_one")

    lad_nat = build_community_price_ladder(
        cp_df, cgeo, geo_col="Region", obs_reducer=obs_reducer,
        unit_mode="native", apply_gh826_screen=apply_gh826_screen,
        exclude_clusters=exclude_clusters,
    )
    lad_kg = build_community_price_ladder(
        cp_df, cgeo, geo_col="Region", obs_reducer=obs_reducer,
        unit_mode="metric_kg", apply_gh826_screen=apply_gh826_screen,
        exclude_clusters=exclude_clusters,
    )
    metric_map = _metric_kg_map(volume_as_mass=True)

    vt_n = lad_nat["v_table"][["t", "v", "j", "price_unit", "price"]].rename(
        columns={"price": "p_v", "price_unit": "u_str"}
    )
    gt_n = lad_nat["geo_table"][["t", "Region", "j", "price_unit", "price"]].rename(
        columns={"price": "p_g", "price_unit": "u_str"}
    )
    wt_n = lad_nat["wave_table"][["t", "j", "price_unit", "price"]].rename(
        columns={"price": "p_w", "price_unit": "u_str"}
    )

    vt_k = lad_kg["v_table"][["t", "v", "j", "price"]].rename(columns={"price": "p_v"})
    gt_k = lad_kg["geo_table"][["t", "Region", "j", "price"]].rename(columns={"price": "p_g"})
    wt_k = lad_kg["wave_table"][["t", "j", "price"]].rename(columns={"price": "p_w"})

    rows = []
    for t in waves:
        for s_val in ("purchased", "produced"):
            base = fa.loc[
                (fa["t"] == t)
                & (fa["s"] == s_val)
                & (fa["u_str"] != "Value")
                & (fa["Expenditure"] > 0)
                & (fa["Quantity"] > 0)
            ].copy()

            # 1. Exact native (j, u) match
            if len(base) > 0:
                mn = base.merge(vt_n, on=["t", "v", "j", "u_str"], how="left")
                mn = mn.merge(gt_n, on=["t", "Region", "j", "u_str"], how="left")
                mn = mn.merge(wt_n, on=["t", "j", "u_str"], how="left")
                mn["p_hat"] = mn["p_v"].fillna(mn["p_g"]).fillna(mn["p_w"])
                mn["rung"] = np.where(
                    mn["p_v"].notna(), "v",
                    np.where(mn["p_g"].notna(), "Region", np.where(mn["p_w"].notna(), "wave", "unmatched")),
                )
                mn["q_hat"] = mn["Expenditure"] / mn["p_hat"]
                m_ok = mn.loc[mn["q_hat"].notna()]
                stats_n = _summarize_log_errors(
                    m_ok["Quantity"].to_numpy(dtype=float),
                    m_ok["q_hat"].to_numpy(dtype=float),
                    int(m_ok["j"].nunique()),
                )
            else:
                mn = pd.DataFrame()
                stats_n = _summarize_log_errors(np.array([]), np.array([]), 0)

            rows.append(
                {
                    "t": t,
                    "s": s_val,
                    "mode": "native_exact_ju",
                    "slice": "all",
                    "obs_reducer": obs_reducer,
                    "gh826_screen": apply_gh826_screen,
                    "quantified_rows_in": int(len(base)),
                    **stats_n,
                }
            )

            if t == "2016-17" and s_val == "purchased" and len(mn) > 0:
                for rung in ("v", "Region", "wave"):
                    mr = mn.loc[(mn["rung"] == rung) & mn["q_hat"].notna()]
                    rows.append(
                        {
                            "t": t,
                            "s": s_val,
                            "mode": "native_exact_ju",
                            "slice": f"rung={rung}",
                            "obs_reducer": obs_reducer,
                            "gh826_screen": apply_gh826_screen,
                            "quantified_rows_in": int(len(base)),
                            **_summarize_log_errors(
                                mr["Quantity"].to_numpy(dtype=float),
                                mr["q_hat"].to_numpy(dtype=float),
                                int(mr["j"].nunique()),
                            ),
                        }
                    )

            # 2. Metric per-kg community price vs Quantity_kg
            base_k = base.loc[base["Quantity_kg"].notna() & (base["Quantity_kg"] > 0)].copy()
            if len(base_k) > 0:
                mk = base_k.merge(vt_k, on=["t", "v", "j"], how="left")
                mk = mk.merge(gt_k, on=["t", "Region", "j"], how="left")
                mk = mk.merge(wt_k, on=["t", "j"], how="left")
                mk["p_hat"] = mk["p_v"].fillna(mk["p_g"]).fillna(mk["p_w"])
                mk["rung"] = np.where(
                    mk["p_v"].notna(), "v",
                    np.where(mk["p_g"].notna(), "Region", np.where(mk["p_w"].notna(), "wave", "unmatched")),
                )
                mk["q_hat_kg"] = mk["Expenditure"] / mk["p_hat"]
                mk_ok = mk.loc[mk["q_hat_kg"].notna()]
                stats_k = _summarize_log_errors(
                    mk_ok["Quantity_kg"].to_numpy(dtype=float),
                    mk_ok["q_hat_kg"].to_numpy(dtype=float),
                    int(mk_ok["j"].nunique()),
                )
            else:
                mk = pd.DataFrame()
                stats_k = _summarize_log_errors(np.array([]), np.array([]), 0)

            rows.append(
                {
                    "t": t,
                    "s": s_val,
                    "mode": "metric_kg_vs_quantity_kg",
                    "slice": "all",
                    "obs_reducer": obs_reducer,
                    "gh826_screen": apply_gh826_screen,
                    "quantified_rows_in": int(len(base_k)),
                    **stats_k,
                }
            )

            if t == "2016-17" and s_val == "purchased" and len(mk) > 0:
                is_own_m = mk["u_str"].str.lower().isin(metric_map)
                for sl_name, sl_mask in (
                    ("own_metric_u", is_own_m),
                    ("own_nonmetric_u", ~is_own_m),
                ):
                    ms = mk.loc[sl_mask & mk["q_hat_kg"].notna()]
                    rows.append(
                        {
                            "t": t,
                            "s": s_val,
                            "mode": "metric_kg_vs_quantity_kg",
                            "slice": sl_name,
                            "obs_reducer": obs_reducer,
                            "gh826_screen": apply_gh826_screen,
                            "quantified_rows_in": int(sl_mask.sum()),
                            **_summarize_log_errors(
                                ms["Quantity_kg"].to_numpy(dtype=float),
                                ms["q_hat_kg"].to_numpy(dtype=float),
                                int(ms["j"].nunique()),
                            ),
                        }
                    )

    return pd.DataFrame(rows)


def run_ghanalss_audit(country: Any = None) -> dict[str, Any]:
    """Run the full read-only GH #1699 audit against ``Country('GhanaLSS')``."""
    if country is None:
        from lsms_library import Country

        country = Country("GhanaLSS", preload_panel_ids=False)

    sample = country.sample()
    cluster_features = country.cluster_features()
    community_prices = country.community_prices()
    food_acquired = country.food_acquired()
    kg_factors = tr.food_kg_factors(
        food_acquired, no_kg=country._no_kg_factor_cells(),
        unit_kg=country._unit_kg_factors())

    census = census_ghanalss_value_vs_community_prices(
        food_acquired, community_prices, sample, cluster_features
    )
    holdout_cmf = validate_holdout_quantified_waves(
        food_acquired,
        community_prices,
        cluster_features,
        kg_factors_df=kg_factors,
        obs_reducer="cluster_median_first",
        apply_gh826_screen=True,
    )
    holdout_unscreened = validate_holdout_quantified_waves(
        food_acquired,
        community_prices,
        cluster_features,
        kg_factors_df=kg_factors,
        obs_reducer="cluster_median_first",
        apply_gh826_screen=False,
    )
    return {
        "census": census["by_wave"],
        "ladder_diagnostics": census["ladder_diagnostics"],
        "holdout_screened": holdout_cmf,
        "holdout_unscreened": holdout_unscreened,
    }

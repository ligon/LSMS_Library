"""Read-only simulation and audit of explicit-volume units under ``volume_as_mass=False`` (GH #2090).

This module is intentionally **unimported** by runtime builders (``country.py``,
``transformations.py``, ``build_transforms.py``, country modules, and wave scripts)
so that evaluating policy options moves zero cache hashes and leaves the default
served ``food_quantities()`` outputs approved under GH #1990 completely unchanged.

Background (GH #2090, #1990, #231):
- Under ``volume_as_mass=True`` (the default), :func:`transformations._seeded_kg_factors`
  maps bare fluid spellings (``_FLUID_UNITS``) and explicit-volume container labels
  (e.g. ``Sachet (25 ml)``, ``Litre``, ``Bouteille de 1,5 L``) to kilograms at 1 kg/L.
- Under ``volume_as_mass=False``, those volume labels are stripped from the seeded
  ``metric`` rung, so any row lacking a direct ``Quantity_kg`` (``survey_kg``) or
  explicitly declared ``unit_kg`` falls down into the price-ratio inference ladder:
  ``item_unit`` / ``item_unit_tight`` / ``item_unit_nonpurchase`` -> ``unit`` ->
  ``unit_nonpurchase`` -> ``none``.
- Because price ratios measure *price per unit over price per kg*, small-pack retail
  markups and cross-item pooling on the household-level ``unit`` rung routinely mint
  physically impossible apparent densities (e.g. Uganda 2019-20 cooking oil sachets
  at 2.40–2.93 kg/L; Jug (2 lts) at 0.125 kg/L; Malawi ``Litres`` at 14.51 kg/L).

Policies compared here (pure DataFrame simulation on ``food_acquired`` frames):
- ``'baseline'``: current :func:`transformations.food_kg_factors(..., volume_as_mass=False)`.
- ``'option_a'``: decline all price-inferred kg rungs on explicit-volume units when
  ``volume_as_mass=False``; preserve ``survey_kg`` (direct measured/published FCT mass)
  and explicitly declared ``metric`` overrides; native units carry in ``units='kgs'``
  while ``units='iu'`` preserves exact litres.
- ``'option_b'``: forbid the cross-item pooled ``unit`` / ``unit_nonpurchase`` fallbacks
  on explicit-volume units while keeping item-specific ``(j, u)`` price inference
  (``item_unit`` / ``item_unit_tight`` / ``item_unit_nonpurchase``), ``survey_kg``, and
  declared ``metric``.
- ``'option_b_density'``: decline all price-inferred rungs on explicit-volume units
  except where a caller supplies a documented item-specific physical density table
  (``item_densities: Mapping[str, float]``, kg/L), still giving precedence to
  ``survey_kg`` and declared ``metric``.
"""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import _food_iu
from . import transformations as T
from .local_tools import df_from_orgfile
from .paths import countries_root

POLICIES = ("baseline", "option_a", "option_b", "option_b_density")

_PRICE_INFERRED_RUNGS = frozenset({
    "item_unit",
    "item_unit_tight",
    "item_unit_nonpurchase",
    "unit",
    "unit_nonpurchase",
})

_POOLED_UNIT_RUNGS = frozenset({
    "unit",
    "unit_nonpurchase",
})

_FLUID_UNIT_SET = frozenset(T._FLUID_UNITS)


def explicit_volume_litres(label: object) -> float | None:
    """Return stated litres per unit if *label* is a volume-only metric unit.

    Matches every unit label gated off by ``volume_as_mass=False`` in
    :mod:`lsms_library.transformations`:

    1. Bare fluid spellings in :data:`transformations._FLUID_UNITS`
       (e.g. ``'Litre'``, ``'ml'``, ``'cl'``, ``'Millilitre'``).
    2. Explicit-metric labels where ``_parse_explicit_metric(label, volume_as_mass=True)``
       yields a finite positive factor while ``volume_as_mass=False`` yields ``None``
       (e.g. ``'Sachet (25 ml)'`` -> ``0.025``, ``'Bouteille de 1,5 L'`` -> ``1.5``).

    Returns ``None`` for mass labels, dual mass/volume labels such as
    ``'Packet(1/2lt / 1/2kg)'`` (whose mass token remains active under
    ``volume_as_mass=False``), currency-denominated units, non-metric containers,
    and missing values.
    """
    if not isinstance(label, str):
        return None
    text = label.strip()
    if not text:
        return None
    low = text.lower()
    if low in T._CURRENCY_DENOMINATED_UNITS:
        return None
    if low in _FLUID_UNIT_SET:
        return float(T.KNOWN_METRIC[low])
    if low in T.KNOWN_METRIC:
        return None
    with_vol = T._parse_explicit_metric(text, volume_as_mass=True)
    if with_vol is None or not (np.isfinite(with_vol) and with_vol > 0):
        return None
    without_vol = T._parse_explicit_metric(text, volume_as_mass=False)
    if without_vol is not None and np.isfinite(without_vol) and without_vol > 0:
        return None
    return float(with_vol)


def explicit_volume_mask(df: pd.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Return ``(is_explicit_volume, stated_litres_per_unit)`` aligned to *df* rows."""
    n = len(df)
    if n == 0:
        return np.zeros(0, dtype=bool), np.zeros(0, dtype=float)
    if "u" in (df.index.names or []):
        raw_u = df.index.get_level_values("u")
    elif "u" in df.columns:
        raw_u = df["u"]
    else:
        raise ValueError("explicit_volume_mask: expected a 'u' index level or column")
    codes, uniques = pd.factorize(raw_u, use_na_sentinel=True)
    litres_per_unique = np.array(
        [np.nan if explicit_volume_litres(u) is None else explicit_volume_litres(u)
         for u in uniques],
        dtype=float,
    )
    stated_L = np.full(n, np.nan, dtype=float)
    valid = codes >= 0
    stated_L[valid] = litres_per_unique[codes[valid]]
    is_vol = np.isfinite(stated_L) & (stated_L > 0)
    return is_vol, stated_L


def _served_slice(df: pd.DataFrame, serve_waves) -> pd.DataFrame:
    keep = T._served_rows(df, serve_waves)
    return df if keep is None else df.iloc[keep]


def _apply_volume_policy(
    base: pd.DataFrame,
    served_df: pd.DataFrame,
    policy: str,
    *,
    item_densities: Mapping[str, float] | None = None,
    item_col: str = "j",
) -> pd.DataFrame:
    """Apply *policy* to a precomputed ``food_kg_factors(..., volume_as_mass=False)`` frame."""
    if policy not in POLICIES:
        raise ValueError(f"Unknown policy {policy!r}; expected one of {POLICIES}")

    is_vol, stated_L = explicit_volume_mask(served_df)

    out = base.copy()
    out["stated_L_per_unit"] = stated_L
    out["is_explicit_volume"] = is_vol

    src = out["KgFactorSource"].astype(object).to_numpy(copy=True)
    kg_per = out["kg_per_unit"].to_numpy(dtype=float, copy=True)

    if policy == "baseline":
        declined = np.zeros(len(out), dtype=bool)
    elif policy == "option_a":
        declined = is_vol & np.isin(src, tuple(_PRICE_INFERRED_RUNGS))
        kg_per[declined] = np.nan
        src[declined] = "none"
    elif policy == "option_b":
        declined = is_vol & np.isin(src, tuple(_POOLED_UNIT_RUNGS))
        kg_per[declined] = np.nan
        src[declined] = "none"
    else:  # option_b_density
        norm_dens = {
            str(k).strip().lower(): float(v)
            for k, v in (item_densities or {}).items()
            if np.isfinite(v) and float(v) > 0
        }
        inferred_vol = is_vol & np.isin(src, tuple(_PRICE_INFERRED_RUNGS))
        density_applied = np.zeros(len(out), dtype=bool)
        if norm_dens and (item_col in (served_df.index.names or []) or item_col in served_df.columns):
            raw_j = (
                served_df.index.get_level_values(item_col)
                if item_col in (served_df.index.names or [])
                else served_df[item_col]
            )
            norm_j = pd.Series(raw_j, dtype="string").str.strip().str.lower()
            dens_vals = norm_j.map(norm_dens).to_numpy(dtype=float)
            # Apply physical density to explicit-volume rows not already served by survey_kg/metric.
            eligible = is_vol & ~np.isin(src, ("survey_kg", "metric")) & np.isfinite(dens_vals)
            kg_per[eligible] = stated_L[eligible] * dens_vals[eligible]
            src[eligible] = "physical_density"
            density_applied = eligible
        declined = inferred_vol & ~density_applied
        kg_per[declined] = np.nan
        src[declined] = "none"

    out["kg_per_unit"] = kg_per
    out["KgFactorSource"] = src

    layers = list(T.FOOD_KG_FACTOR_LAYERS)
    if policy == "option_b_density":
        layers.insert(2, "physical_density")
    out.attrs = dict(base.attrs)
    out.attrs["volume_policy"] = policy
    out.attrs["volume_rows_evaluated"] = int(is_vol.sum())
    out.attrs["volume_rows_declined"] = int(declined.sum())
    out.attrs["kg_factor_sources"] = {
        layer: int((src == layer).sum()) for layer in layers
    }
    return out


def simulate_volume_fallback_policy(
    df: pd.DataFrame,
    policy: str = "baseline",
    *,
    unit_kg: Mapping[str, float] | None = None,
    no_kg=None,
    serve_waves=None,
    item_densities: Mapping[str, float] | None = None,
    item_col: str = "j",
    **kg_factor_kwargs: Any,
) -> pd.DataFrame:
    """Simulate :func:`transformations.food_kg_factors(..., volume_as_mass=False)` under *policy*.

    Leaves *df* unmutated and leaves every non-explicit-volume row identical to
    the baseline ``food_kg_factors(..., volume_as_mass=False)`` output.

    Parameters
    ----------
    df : pd.DataFrame
        ``food_acquired``-shaped DataFrame.
    policy : {'baseline', 'option_a', 'option_b', 'option_b_density'}
        Policy variant to simulate on explicit-volume rows.
    item_densities : Mapping[str, float], optional
        Required only when ``policy == 'option_b_density'`` (optional otherwise;
        ignored unless ``policy == 'option_b_density'``). Maps item labels
        (matched case-insensitively after stripping whitespace) to physical
        density in ``kg / L`` (e.g. ``{'cooking oil (refined)': 0.92}``).
    """
    if policy not in POLICIES:
        raise ValueError(f"Unknown policy {policy!r}; expected one of {POLICIES}")

    base = T.food_kg_factors(
        df,
        volume_as_mass=False,
        item_col=item_col,
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=serve_waves,
        **kg_factor_kwargs,
    )
    served_df = _served_slice(df, serve_waves)
    return _apply_volume_policy(
        base, served_df, policy, item_densities=item_densities, item_col=item_col,
    )


def simulate_food_quantities_policy(
    df: pd.DataFrame,
    policy: str = "baseline",
    *,
    unit_kg: Mapping[str, float] | None = None,
    no_kg=None,
    serve_waves=None,
    item_densities: Mapping[str, float] | None = None,
    **kg_factor_kwargs: Any,
) -> pd.DataFrame:
    """Apply the ``food_quantities(units='kgs')`` carry rule under simulated *policy*."""
    kgf = simulate_volume_fallback_policy(
        df,
        policy=policy,
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=serve_waves,
        item_densities=item_densities,
        **kg_factor_kwargs,
    )
    served = _served_slice(df, serve_waves)
    v = T._apply_kg_conversion(served, kgf["kg_per_unit"])
    converted = v["Quantity_kg"].notna().to_numpy()
    qty = np.where(converted, v["Quantity_kg"].to_numpy(), v["Quantity"].to_numpy())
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
    out = out.groupby(group_by).sum()
    out.attrs["volume_policy"] = policy
    out.attrs["kg_factor_sources"] = dict(kgf.attrs["kg_factor_sources"])
    out.attrs["volume_rows_declined"] = kgf.attrs["volume_rows_declined"]
    return out


def audit_explicit_volume_units(
    df: pd.DataFrame,
    *,
    unit_kg: Mapping[str, float] | None = None,
    no_kg=None,
    serve_waves=None,
    low_density: float = 0.5,
    high_density: float = 1.5,
    item_densities: Mapping[str, float] | None = None,
    item_col: str = "j",
) -> dict[str, Any]:
    """Audit explicit-volume unit rows across Default, Baseline, Option A, and Option B.

    Returns a dict with keys:
    - ``by_unit``: DataFrame indexed by ``u`` for every explicit-volume unit present.
    - ``by_item_unit``: DataFrame indexed by ``(j, u)`` exposing apparent density per
      item-unit cell (distinguishing ``item_unit`` vs pooled ``unit`` rungs).
    - ``summary``: aggregate scalar metrics across all explicit-volume rows.
    """
    served = _served_slice(df, serve_waves)
    is_vol, stated_L = explicit_volume_mask(served)

    kf_default = T.food_kg_factors(
        df, volume_as_mass=True, item_col=item_col, unit_kg=unit_kg,
        no_kg=no_kg, serve_waves=serve_waves,
    )
    raw_base = T.food_kg_factors(
        df, volume_as_mass=False, item_col=item_col, unit_kg=unit_kg,
        no_kg=no_kg, serve_waves=serve_waves,
    )
    kf_base = _apply_volume_policy(raw_base, served, "baseline", item_col=item_col)
    kf_a = _apply_volume_policy(raw_base, served, "option_a", item_col=item_col)
    kf_b = _apply_volume_policy(raw_base, served, "option_b", item_col=item_col)
    kf_bd = (
        _apply_volume_policy(
            raw_base, served, "option_b_density",
            item_densities=item_densities, item_col=item_col,
        )
        if item_densities
        else None
    )
    iu = _food_iu.annotate_reported(served)

    qty = T._as_float(served["Quantity"])
    qty_pos = np.where(np.isfinite(qty) & (qty > 0), qty, 0.0)
    row_L = qty_pos * np.where(is_vol, stated_L, np.nan)

    def _row_kg(kf: pd.DataFrame) -> np.ndarray:
        fac = kf["kg_per_unit"].to_numpy(dtype=float)
        return np.where(np.isfinite(fac) & np.isfinite(qty), qty * fac, np.nan)

    kg_def = _row_kg(kf_default)
    kg_base = _row_kg(kf_base)
    kg_a = _row_kg(kf_a)
    kg_b = _row_kg(kf_b)
    kg_bd = _row_kg(kf_bd) if kf_bd is not None else np.full(len(served), np.nan)
    iu_L = np.where(
        iu["iu"].astype("string").eq("L").fillna(False).to_numpy(),
        T._as_float(iu["Quantity_iu"]),
        np.nan,
    )

    vol_idx = np.flatnonzero(is_vol)
    if len(vol_idx) == 0:
        empty_u = pd.DataFrame(
            columns=[
                "stated_L_per_unit", "rows", "native_qty", "stated_L", "iu_L",
                "default_kg", "baseline_kg", "apparent_density", "implausible_density",
                "option_a_kg", "option_a_declined_rows", "option_a_delta_kg",
                "option_b_kg", "option_b_declined_rows", "option_b_delta_kg",
            ],
        )
        empty_u.index.name = "u"
        empty_ju = pd.DataFrame(
            columns=[
                "stated_L_per_unit", "rows", "stated_L", "baseline_kg",
                "apparent_density", "implausible_density", "dominant_rung",
                "option_a_kg", "option_b_kg",
            ],
        )
        empty_ju.index = pd.MultiIndex.from_arrays([[], []], names=[item_col, "u"])
        return {
            "by_unit": empty_u,
            "by_item_unit": empty_ju,
            "summary": {
                "total_rows": int(len(served)),
                "explicit_volume_rows": 0,
                "explicit_volume_units": 0,
                "total_stated_L": 0.0,
                "default_kg": 0.0,
                "baseline_kg": 0.0,
                "option_a_kg": 0.0,
                "option_a_declined_rows": 0,
                "option_b_kg": 0.0,
                "option_b_declined_rows": 0,
                "implausible_unit_count": 0,
                "implausible_rows": 0,
                "baseline_rung_counts": {},
            },
        }

    u_all = (
        served.index.get_level_values("u").astype(str).to_numpy()
        if "u" in (served.index.names or [])
        else served["u"].astype(str).to_numpy()
    )
    has_item = item_col in (served.index.names or []) or item_col in served.columns
    j_all = (
        (served.index.get_level_values(item_col) if item_col in (served.index.names or []) else served[item_col])
        .astype(str).to_numpy()
        if has_item
        else np.full(len(served), "<no_item>", dtype=object)
    )

    work = pd.DataFrame({
        item_col: j_all[vol_idx],
        "u": u_all[vol_idx],
        "stated_L_per_unit": stated_L[vol_idx],
        "native_qty": qty_pos[vol_idx],
        "stated_L": row_L[vol_idx],
        "iu_L": iu_L[vol_idx],
        "default_kg": kg_def[vol_idx],
        "baseline_kg": kg_base[vol_idx],
        "baseline_rung": kf_base["KgFactorSource"].astype(str).to_numpy()[vol_idx],
        "baseline_factor": kf_base["kg_per_unit"].to_numpy(dtype=float)[vol_idx],
        "option_a_kg": kg_a[vol_idx],
        "option_a_rung": kf_a["KgFactorSource"].astype(str).to_numpy()[vol_idx],
        "option_b_kg": kg_b[vol_idx],
        "option_b_rung": kf_b["KgFactorSource"].astype(str).to_numpy()[vol_idx],
        "option_bd_kg": kg_bd[vol_idx],
    })
    work["option_a_declined"] = work["baseline_rung"].isin(_PRICE_INFERRED_RUNGS)
    work["option_b_declined"] = work["baseline_rung"].isin(_POOLED_UNIT_RUNGS)

    unit_rows = []
    for u_name, grp in work.groupby("u", sort=True):
        st_L = float(grp["stated_L"].sum())
        has_b = grp["baseline_kg"].notna().to_numpy()
        conv_L = float(grp.loc[has_b, "stated_L"].sum())
        b_kg = float(np.nansum(grp["baseline_kg"].to_numpy()))
        a_kg = float(np.nansum(grp["option_a_kg"].to_numpy()))
        bo_kg = float(np.nansum(grp["option_b_kg"].to_numpy()))
        def_kg = float(np.nansum(grp["default_kg"].to_numpy()))
        iu_sum = float(np.nansum(grp["iu_L"].to_numpy()))
        dens = b_kg / conv_L if conv_L > 0 else np.nan
        rungs = grp["baseline_rung"].value_counts().to_dict()
        row = {
            "u": u_name,
            "stated_L_per_unit": float(grp["stated_L_per_unit"].iloc[0]),
            "rows": int(len(grp)),
            "native_qty": float(grp["native_qty"].sum()),
            "stated_L": st_L,
            "iu_L": iu_sum,
            "default_kg": def_kg,
            "baseline_kg": b_kg,
            "apparent_density": dens,
            "implausible_density": bool(
                np.isfinite(dens) and (dens < low_density or dens > high_density)
            ),
            "option_a_kg": a_kg,
            "option_a_declined_rows": int(grp["option_a_declined"].sum()),
            "option_a_delta_kg": a_kg - b_kg,
            "option_b_kg": bo_kg,
            "option_b_declined_rows": int(grp["option_b_declined"].sum()),
            "option_b_delta_kg": bo_kg - b_kg,
        }
        if kf_bd is not None:
            bd_kg = float(np.nansum(grp["option_bd_kg"].to_numpy()))
            row["option_b_density_kg"] = bd_kg
            row["option_b_density_delta_kg"] = bd_kg - b_kg
        for layer in T.FOOD_KG_FACTOR_LAYERS:
            row[f"rung_{layer}"] = int(rungs.get(layer, 0))
        unit_rows.append(row)

    by_unit = pd.DataFrame(unit_rows).set_index("u")

    ju_rows = []
    for (j_name, u_name), grp in work.groupby([item_col, "u"], sort=True):
        st_L = float(grp["stated_L"].sum())
        has_b = grp["baseline_kg"].notna().to_numpy()
        conv_L = float(grp.loc[has_b, "stated_L"].sum())
        b_kg = float(np.nansum(grp["baseline_kg"].to_numpy()))
        a_kg = float(np.nansum(grp["option_a_kg"].to_numpy()))
        bo_kg = float(np.nansum(grp["option_b_kg"].to_numpy()))
        dens = b_kg / conv_L if conv_L > 0 else np.nan
        vc = grp["baseline_rung"].value_counts()
        ju_rows.append({
            item_col: j_name,
            "u": u_name,
            "stated_L_per_unit": float(grp["stated_L_per_unit"].iloc[0]),
            "rows": int(len(grp)),
            "stated_L": st_L,
            "baseline_kg": b_kg,
            "apparent_density": dens,
            "implausible_density": bool(
                np.isfinite(dens) and (dens < low_density or dens > high_density)
            ),
            "dominant_rung": str(vc.index[0]),
            "option_a_kg": a_kg,
            "option_b_kg": bo_kg,
        })
    by_item_unit = pd.DataFrame(ju_rows).set_index([item_col, "u"])

    row_dens = work["baseline_factor"].to_numpy() / work["stated_L_per_unit"].to_numpy()
    implausible_row = np.isfinite(row_dens) & (
        (row_dens < low_density) | (row_dens > high_density)
    )
    summary = {
        "total_rows": int(len(served)),
        "explicit_volume_rows": int(len(work)),
        "explicit_volume_units": int(len(by_unit)),
        "total_stated_L": float(by_unit["stated_L"].sum()),
        "total_iu_L": float(by_unit["iu_L"].sum()),
        "default_kg": float(by_unit["default_kg"].sum()),
        "baseline_kg": float(by_unit["baseline_kg"].sum()),
        "option_a_kg": float(by_unit["option_a_kg"].sum()),
        "option_a_declined_rows": int(by_unit["option_a_declined_rows"].sum()),
        "option_a_delta_kg": float(by_unit["option_a_delta_kg"].sum()),
        "option_b_kg": float(by_unit["option_b_kg"].sum()),
        "option_b_declined_rows": int(by_unit["option_b_declined_rows"].sum()),
        "option_b_delta_kg": float(by_unit["option_b_delta_kg"].sum()),
        "implausible_unit_count": int(by_unit["implausible_density"].sum()),
        "implausible_rows": int(implausible_row.sum()),
        "implausible_item_unit_rows": int(
            (implausible_row & work["baseline_rung"].isin({"item_unit", "item_unit_tight", "item_unit_nonpurchase"})).sum()
        ),
        "implausible_pooled_unit_rows": int(
            (implausible_row & work["baseline_rung"].isin(_POOLED_UNIT_RUNGS)).sum()
        ),
        "baseline_rung_counts": {
            str(k): int(v) for k, v in work["baseline_rung"].value_counts().items()
        },
    }
    if kf_bd is not None:
        summary["option_b_density_kg"] = float(by_unit["option_b_density_kg"].sum())
    return {
        "by_unit": by_unit,
        "by_item_unit": by_item_unit,
        "summary": summary,
    }


def scan_corpus_explicit_volume_units(
    countries_dir: str | Path | None = None,
) -> pd.DataFrame:
    """Statically scan ``categorical_mapping.org`` ``u`` tables across all countries.

    Returns one row per ``(country, label)`` where either :func:`explicit_volume_litres`
    is non-null (gated by ``volume_as_mass=False``) or :func:`_food_iu.explicit_unit`
    identifies an exact litre unit (such as named fractions ``Demi-litre`` /
    ``Quart de litre``).
    """
    croot = Path(countries_dir) if countries_dir is not None else countries_root()
    records = []
    for cdir in sorted(croot.iterdir()):
        if not cdir.is_dir():
            continue
        country = cdir.name
        seen: set[str] = set()
        for org in sorted(cdir.rglob("categorical_mapping.org")):
            try:
                tbl = df_from_orgfile(str(org), name="u")
            except Exception:
                continue
            if "Preferred Label" not in tbl.columns:
                continue
            for raw in tbl["Preferred Label"].dropna().astype(str).unique():
                label = raw.strip()
                if not label or label == "---" or label in seen:
                    continue
                vol_L = explicit_volume_litres(label)
                iu = _food_iu.explicit_unit(label)
                iu_is_L = iu is not None and iu[0] == "L"
                if vol_L is not None or iu_is_L:
                    seen.add(label)
                    records.append({
                        "country": country,
                        "label": label,
                        "in_fluid_units": label.lower() in _FLUID_UNIT_SET,
                        "parser_volume_L": vol_L,
                        "iu_volume_L": float(iu[1]) if iu_is_L else np.nan,
                        "gated_by_volume_as_mass": vol_L is not None,
                    })
    return pd.DataFrame(
        records,
        columns=[
            "country",
            "label",
            "in_fluid_units",
            "parser_volume_L",
            "iu_volume_L",
            "gated_by_volume_as_mass",
        ],
    )

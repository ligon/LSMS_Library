"""Read-only diagnostics for GH #845: empirical ``food_acquired.Price``
provenance across ``Panama``, ``GhanaLSS``, ``Guatemala``, and ``Serbia``,
plus a warn-once read-time ``>90%`` ``unitprice``-vs-``unitvalue`` redundancy
diagnostic prototype and cache-closure placement probe.

This module is strictly read-only and unimported by every library/country build
path so it moves zero ``Country._table_cache_hash`` or ``Wave._input_hash``
values.  It reads data exclusively through sanctioned :class:`Country`,
:func:`get_dataframe`, :func:`df_from_orgfile`, and :func:`countries_root`.
"""
from __future__ import annotations

import ast
from dataclasses import dataclass
import functools
import importlib
import warnings

import numpy as np
import pandas as pd

from . import _build_registry as br, country as country_mod, transformations as tr
from .local_tools import df_from_orgfile, format_id, get_dataframe
from .paths import countries_root

# ---------------------------------------------------------------------------
# Constants & warning class (GH #845 item (a))
# ---------------------------------------------------------------------------

DEFAULT_AGREEMENT_THRESHOLD = 0.90
DEFAULT_RTOL = 1e-4
DEFAULT_ATOL = 0.0
DEFAULT_MIN_COMPARABLE = 20

#: Process-local registry of keys that have already emitted a warning.
_WARNED_REDUNDANCY_KEYS: set[tuple[object, ...]] = set()


class PriceUnitValueRedundancyWarning(UserWarning):
    """Emitted when ``Price`` (``unitprice``) agrees with ``Expenditure / Quantity``
    (``unitvalue``) on more than the redundancy threshold of comparable rows.

    Agreement above ``> 90%`` indicates that ``unitprice`` and ``unitvalue`` are
    not independent measurements: either ``Price`` was back-calculated from
    ``Expenditure / Quantity`` (by the statistics office or library builder), or
    ``Expenditure`` was constructed as ``Quantity * Price`` (e.g. GhanaLSS
    ``8h-farmgate``).
    """


def reset_price_redundancy_warnings() -> None:
    """Clear the warn-once deduplication state (primarily for tests)."""
    _WARNED_REDUNDANCY_KEYS.clear()


# ---------------------------------------------------------------------------
# Item (a): Read-time >90% unitprice-vs-unitvalue diagnostic prototype
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class RedundancyDiagnosticResult:
    """Structured result of :func:`check_price_unitvalue_redundancy`."""

    country: str | None
    units: str
    n_comparable: int
    n_agree: int
    agreement_rate: float
    threshold: float
    rtol: float
    atol: float
    exceeds_threshold: bool
    warned: bool
    already_warned: bool
    excluded_currency_rows: int
    median_rel_diff: float
    p95_rel_diff: float
    max_rel_diff: float


def _as_float_array(series: pd.Series) -> np.ndarray:
    return pd.to_numeric(series, errors="coerce").to_numpy(dtype=float)


def _currency_mask(df: pd.DataFrame) -> np.ndarray:
    if "u" in (df.index.names or []):
        u_vals = df.index.get_level_values("u")
        return np.asarray(tr._is_currency_denominated(u_vals), dtype=bool)
    if "u" in df.columns:
        return np.asarray(tr._is_currency_denominated(df["u"]), dtype=bool)
    return np.zeros(len(df), dtype=bool)


def check_price_unitvalue_redundancy(
    df: pd.DataFrame,
    *,
    country: str | None = None,
    units: str = "unitprice",
    threshold: float = DEFAULT_AGREEMENT_THRESHOLD,
    rtol: float = DEFAULT_RTOL,
    atol: float = DEFAULT_ATOL,
    min_comparable: int = DEFAULT_MIN_COMPARABLE,
    warn_once: bool = True,
    exclude_currency_units: bool = True,
) -> RedundancyDiagnosticResult:
    """Measure agreement between ``Price`` and ``Expenditure / Quantity`` and
    emit :class:`PriceUnitValueRedundancyWarning` (once per key) when agreement
    strictly exceeds *threshold* (default ``0.90``).

    Accepts either:
    - a ``food_acquired``-shaped frame carrying ``Price``, ``Expenditure``, and
      ``Quantity`` columns, or
    - a joined comparison frame carrying ``unitprice`` and ``unitvalue`` columns.

    The input DataFrame is never mutated.
    """
    if not (0.0 <= threshold < 1.0):
        raise ValueError(f"threshold must lie in [0.0, 1.0); got {threshold!r}")
    if rtol < 0.0 or atol < 0.0:
        raise ValueError(f"rtol and atol must be non-negative; got rtol={rtol!r}, atol={atol!r}")
    if isinstance(min_comparable, bool) or not isinstance(min_comparable, int) or min_comparable < 1:
        raise ValueError(f"min_comparable must be a positive integer; got {min_comparable!r}")

    resolved_country = country if country is not None else df.attrs.get("country")

    if {"unitprice", "unitvalue"}.issubset(df.columns):
        p_arr = _as_float_array(df["unitprice"])
        uv_arr = _as_float_array(df["unitvalue"])
        base_ok = (p_arr > 0.0) & (uv_arr > 0.0) & np.isfinite(p_arr) & np.isfinite(uv_arr)
    elif {"Price", "Expenditure", "Quantity"}.issubset(df.columns):
        p_arr = _as_float_array(df["Price"])
        e_arr = _as_float_array(df["Expenditure"])
        q_arr = _as_float_array(df["Quantity"])
        with np.errstate(divide="ignore", invalid="ignore"):
            uv_arr = np.where((q_arr > 0.0) & np.isfinite(q_arr), e_arr / q_arr, np.nan)
        base_ok = (
            (p_arr > 0.0)
            & (e_arr > 0.0)
            & (q_arr > 0.0)
            & np.isfinite(p_arr)
            & np.isfinite(uv_arr)
        )
    else:
        return RedundancyDiagnosticResult(
            country=resolved_country,
            units=units,
            n_comparable=0,
            n_agree=0,
            agreement_rate=float("nan"),
            threshold=threshold,
            rtol=rtol,
            atol=atol,
            exceeds_threshold=False,
            warned=False,
            already_warned=False,
            excluded_currency_rows=0,
            median_rel_diff=float("nan"),
            p95_rel_diff=float("nan"),
            max_rel_diff=float("nan"),
        )

    excluded_currency = 0
    if exclude_currency_units:
        curr = _currency_mask(df)
        excluded_currency = int((base_ok & curr).sum())
        comparable = base_ok & ~curr
    else:
        comparable = base_ok

    n_comp = int(comparable.sum())
    if n_comp == 0:
        return RedundancyDiagnosticResult(
            country=resolved_country,
            units=units,
            n_comparable=0,
            n_agree=0,
            agreement_rate=float("nan"),
            threshold=threshold,
            rtol=rtol,
            atol=atol,
            exceeds_threshold=False,
            warned=False,
            already_warned=False,
            excluded_currency_rows=excluded_currency,
            median_rel_diff=float("nan"),
            p95_rel_diff=float("nan"),
            max_rel_diff=float("nan"),
        )

    p_c = p_arr[comparable]
    uv_c = uv_arr[comparable]
    agree_mask = np.isclose(p_c, uv_c, rtol=rtol, atol=atol)
    n_agree = int(agree_mask.sum())
    rate = n_agree / n_comp
    rel_diff = np.abs(p_c - uv_c) / uv_c

    exceeds = (n_comp >= min_comparable) and (rate > threshold)
    key = (resolved_country or "<unknown>", units)
    already_warned = bool(warn_once and key in _WARNED_REDUNDANCY_KEYS)
    did_warn = False

    if exceeds and not already_warned:
        prefix = f"{resolved_country}: " if resolved_country else ""
        warnings.warn(
            f"{prefix}food_prices(units={units!r}): reported Price (unitprice) agrees with "
            f"Expenditure / Quantity (unitvalue) within rtol={rtol:g} on "
            f"{n_agree:,}/{n_comp:,} comparable rows ({rate:.2%}, threshold >{threshold:.0%}). "
            "unitprice and unitvalue are NOT independent measurements here -- either Price "
            "is derived from Expenditure / Quantity (by the statistics office or library "
            "builder) or Expenditure is derived from Quantity * Price (e.g. farmgate "
            "valuation). See country CONTENTS.org for Price provenance (GH #845).",
            PriceUnitValueRedundancyWarning,
            stacklevel=2,
        )
        did_warn = True
        if warn_once:
            _WARNED_REDUNDANCY_KEYS.add(key)

    return RedundancyDiagnosticResult(
        country=resolved_country,
        units=units,
        n_comparable=n_comp,
        n_agree=n_agree,
        agreement_rate=float(rate),
        threshold=float(threshold),
        rtol=float(rtol),
        atol=float(atol),
        exceeds_threshold=bool(exceeds),
        warned=did_warn,
        already_warned=already_warned,
        excluded_currency_rows=excluded_currency,
        median_rel_diff=float(np.median(rel_diff)),
        p95_rel_diff=float(np.quantile(rel_diff, 0.95)),
        max_rel_diff=float(np.max(rel_diff)),
    )


# ---------------------------------------------------------------------------
# Item (b): Served-frame agreement & per-country residual decompositions
# ---------------------------------------------------------------------------


def summarize_price_agreement_by_wave_source(
    fa: pd.DataFrame,
    *,
    country: str | None = None,
) -> pd.DataFrame:
    """Compute per-``(t, s)`` coverage and ``Price == Expenditure / Quantity``
    agreement on an already-loaded ``food_acquired`` DataFrame without mutating it.
    """
    t_vals = fa.index.get_level_values("t")
    s_vals = fa.index.get_level_values("s")
    u_vals = fa.index.get_level_values("u") if "u" in fa.index.names else pd.Series(pd.NA, index=fa.index)
    q = _as_float_array(fa["Quantity"]) if "Quantity" in fa.columns else np.full(len(fa), np.nan)
    e = _as_float_array(fa["Expenditure"]) if "Expenditure" in fa.columns else np.full(len(fa), np.nan)
    p = _as_float_array(fa["Price"]) if "Price" in fa.columns else np.full(len(fa), np.nan)
    deriv = fa["Derivation"].to_numpy() if "Derivation" in fa.columns else np.full(len(fa), None, dtype=object)

    work = pd.DataFrame({
        "t": t_vals,
        "s": s_vals,
        "u": u_vals,
        "q": q,
        "e": e,
        "p": p,
        "d": deriv,
    })
    rows: list[dict[str, object]] = []
    for (tv, sv), g in work.groupby(["t", "s"], sort=True, dropna=False):
        n = int(len(g))
        p_pos = (g["p"] > 0.0) & np.isfinite(g["p"])
        q_pos = (g["q"] > 0.0) & np.isfinite(g["q"])
        e_pos = (g["e"] > 0.0) & np.isfinite(g["e"])
        comp = g[p_pos & q_pos & e_pos]
        n_comp = int(len(comp))
        if n_comp:
            uv = comp["e"].to_numpy(dtype=float) / comp["q"].to_numpy(dtype=float)
            pc = comp["p"].to_numpy(dtype=float)
            rel = np.abs(pc - uv) / uv
            a6 = float(np.isclose(pc, uv, rtol=1e-6, atol=0.0).mean())
            a4 = float(np.isclose(pc, uv, rtol=1e-4, atol=0.0).mean())
            a2 = float(np.isclose(pc, uv, rtol=1e-2, atol=0.0).mean())
            n_diff4 = int((~np.isclose(pc, uv, rtol=1e-4, atol=0.0)).sum())
            nonval_mask = ~np.asarray(tr._is_currency_denominated(comp["u"]), dtype=bool)
            n_nonval = int(nonval_mask.sum())
            nv_a4 = float(np.isclose(pc[nonval_mask], uv[nonval_mask], rtol=1e-4, atol=0.0).mean()) if n_nonval else float("nan")
            q50 = float(np.median(rel))
            q95 = float(np.quantile(rel, 0.95))
            q99 = float(np.quantile(rel, 0.99))
            rmax = float(np.max(rel))
        else:
            a6 = a4 = a2 = nv_a4 = q50 = q95 = q99 = rmax = float("nan")
            n_diff4 = 0
            n_nonval = 0
        d_series = pd.Series(g["d"]).dropna()
        rows.append({
            "country": country,
            "t": str(tv),
            "s": str(sv),
            "n_rows": n,
            "n_price_pos": int(p_pos.sum()),
            "n_qty_pos": int(q_pos.sum()),
            "n_exp_pos": int(e_pos.sum()),
            "n_comparable": n_comp,
            "n_diff_1e4": n_diff4,
            "agree_1e6": a6,
            "agree_1e4": a4,
            "agree_1e2": a2,
            "n_non_value_comparable": n_nonval,
            "non_value_agree_1e4": nv_a4,
            "rel_q50": q50,
            "rel_q95": q95,
            "rel_q99": q99,
            "rel_max": rmax,
            "derivations": d_series.value_counts().to_dict(),
        })
    return pd.DataFrame(rows)


def compare_unitprice_vs_unitvalue(
    fa: pd.DataFrame,
    *,
    country: str | None = None,
    rtol: float = DEFAULT_RTOL,
    atol: float = DEFAULT_ATOL,
) -> dict[str, object]:
    """Compare ``food_prices_from_acquired(..., units='unitprice')`` against
    ``units='unitvalue'`` in memory on an already-loaded ``food_acquired`` frame.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        up = tr.food_prices_from_acquired(fa, units="unitprice")
        uv = tr.food_prices_from_acquired(fa, units="unitvalue")
    joined = up[["Price"]].rename(columns={"Price": "unitprice"}).join(
        uv[["Price"]].rename(columns={"Price": "unitvalue"}),
        how="inner",
    )
    pos = joined[
        (joined["unitprice"] > 0.0)
        & (joined["unitvalue"] > 0.0)
        & np.isfinite(joined["unitprice"])
        & np.isfinite(joined["unitvalue"])
    ]
    by_ws: list[dict[str, object]] = []
    if len(pos):
        p_all = pos["unitprice"].to_numpy(dtype=float)
        u_all = pos["unitvalue"].to_numpy(dtype=float)
        overall_agree = float(np.isclose(p_all, u_all, rtol=rtol, atol=atol).mean())
        overall_agree_1e2 = float(np.isclose(p_all, u_all, rtol=1e-2, atol=atol).mean())
        n_diff = int((~np.isclose(p_all, u_all, rtol=rtol, atol=atol)).sum())
        for (tv, sv), g in pos.groupby(level=["t", "s"], sort=True):
            gp = g["unitprice"].to_numpy(dtype=float)
            gu = g["unitvalue"].to_numpy(dtype=float)
            by_ws.append({
                "t": str(tv),
                "s": str(sv),
                "n_overlap": int(len(g)),
                "n_diff": int((~np.isclose(gp, gu, rtol=rtol, atol=atol)).sum()),
                "agree_rtol": float(np.isclose(gp, gu, rtol=rtol, atol=atol).mean()),
                "agree_1e2": float(np.isclose(gp, gu, rtol=1e-2, atol=atol).mean()),
            })
    else:
        overall_agree = float("nan")
        overall_agree_1e2 = float("nan")
        n_diff = 0
    return {
        "country": country,
        "n_unitprice": int(len(up)),
        "n_unitvalue": int(len(uv)),
        "n_overlap": int(len(pos)),
        "n_diff": n_diff,
        "agree_rtol": overall_agree,
        "agree_1e2": overall_agree_1e2,
        "by_wave_source": by_ws,
    }


def decompose_panama_2008_multi_row(
    raw_purchased: pd.DataFrame,
    *,
    rtol: float = DEFAULT_RTOL,
) -> dict[str, object]:
    """Decompose Panama 2008 pre-groupby vs post-groupby ``_g['Price'].mean()``
    discrepancies on a pre-collapsed purchased frame with columns
    ``['i', 'j', 'u', 'Quantity', 'Expenditure']``.
    """
    work = raw_purchased[["i", "j", "u", "Quantity", "Expenditure"]].copy()
    work["Quantity"] = pd.to_numeric(work["Quantity"], errors="coerce").astype("float64")
    work["Expenditure"] = pd.to_numeric(work["Expenditure"], errors="coerce").astype("float64")
    with np.errstate(divide="ignore", invalid="ignore"):
        work["raw_price"] = work["Expenditure"] / work["Quantity"]
    work.loc[~np.isfinite(work["raw_price"]), "raw_price"] = np.nan

    raw_pos = (work["Quantity"] > 0.0) & (work["Expenditure"] > 0.0)
    raw_exact = float(
        np.isclose(
            work.loc[raw_pos, "raw_price"],
            work.loc[raw_pos, "Expenditure"] / work.loc[raw_pos, "Quantity"],
            rtol=1e-12,
            atol=0.0,
        ).mean()
    ) if raw_pos.any() else float("nan")

    g = work.groupby(["i", "j", "u"], dropna=False)
    agg = g[["Quantity", "Expenditure"]].sum(min_count=1)
    agg["Price"] = g["raw_price"].mean()
    agg["n_rows"] = g.size()
    comp = agg[(agg["Price"] > 0.0) & (agg["Quantity"] > 0.0) & (agg["Expenditure"] > 0.0)].copy()
    comp["uv"] = comp["Expenditure"] / comp["Quantity"]
    comp["rel"] = (comp["Price"] - comp["uv"]).abs() / comp["uv"]
    diff = comp[~np.isclose(comp["Price"], comp["uv"], rtol=rtol, atol=0.0)]
    return {
        "raw_purchased_rows": int(len(work)),
        "raw_pre_groupby_exact_rate": raw_exact,
        "group_size_counts": {int(k): int(v) for k, v in agg["n_rows"].value_counts().sort_index().items()},
        "n_comparable_groups": int(len(comp)),
        "n_multi_row_groups": int((agg["n_rows"] > 1).sum()),
        "n_differing_groups": int(len(diff)),
        "all_differing_are_multi_row": bool((diff["n_rows"] > 1).all()) if len(diff) else True,
        "differing_by_item": diff.index.get_level_values("j").value_counts().to_dict(),
        "max_rel_diff": float(diff["rel"].max()) if len(diff) else 0.0,
    }


def decompose_guatemala_2000_pairs(
    raw_purchased: pd.DataFrame,
    *,
    rtol: float = DEFAULT_RTOL,
) -> dict[str, object]:
    """Decompose Guatemala 2000 ``median(Price)`` vs ``sum(Expenditure) / sum(Quantity)``
    discrepancies on a pre-collapsed purchased frame with columns
    ``['i', 'j', 'Quantity', 'Expenditure']``.
    """
    work = raw_purchased[["i", "j", "Quantity", "Expenditure"]].copy()
    with np.errstate(divide="ignore", invalid="ignore"):
        work["Price"] = (work["Expenditure"] / work["Quantity"]).replace([np.inf, -np.inf], np.nan)
    g = work.groupby(["i", "j"], dropna=False)
    agg = pd.DataFrame({
        "Quantity": g["Quantity"].sum(min_count=1),
        "Expenditure": g["Expenditure"].sum(min_count=1),
        "Price": g["Price"].median(),
        "n_rows": g.size(),
    })
    comp = agg[(agg["Price"] > 0.0) & (agg["Quantity"] > 0.0) & (agg["Expenditure"] > 0.0)].copy()
    comp["uv"] = comp["Expenditure"].astype("float64") / comp["Quantity"].astype("float64")
    comp["rel"] = (comp["Price"].astype("float64") - comp["uv"]).abs() / comp["uv"]
    sing = comp[comp["n_rows"] == 1]
    multi = comp[comp["n_rows"] > 1]
    diff = comp[~np.isclose(comp["Price"], comp["uv"], rtol=rtol, atol=0.0)]
    return {
        "raw_purchased_rows": int(len(work)),
        "n_comparable_groups": int(len(comp)),
        "n_singletons": int(len(sing)),
        "n_multi_row_groups": int(len(multi)),
        "singleton_diff_count": int((~np.isclose(sing["Price"], sing["uv"], rtol=rtol, atol=0.0)).sum()),
        "singleton_max_rel": float(sing["rel"].max()) if len(sing) else 0.0,
        "multi_row_diff_count": int((~np.isclose(multi["Price"], multi["uv"], rtol=rtol, atol=0.0)).sum()),
        "n_differing_total": int(len(diff)),
        "all_differing_are_multi_row": bool((diff["n_rows"] > 1).all()) if len(diff) else True,
        "differing_by_item": diff.index.get_level_values("j").value_counts().to_dict(),
        "diff_rel_median": float(diff["rel"].median()) if len(diff) else 0.0,
        "diff_rel_max": float(diff["rel"].max()) if len(diff) else 0.0,
    }


def decompose_serbia_2007_diary(
    daily_long: pd.DataFrame,
    *,
    rtol: float = DEFAULT_RTOL,
) -> dict[str, object]:
    """Decompose Serbia 2007 7-day diary ``median(daily_price)`` vs
    ``sum(din) / sum(kol)`` discrepancies on a melted daily frame carrying
    ``['i', 'j', 'u', 's', 'kol', 'din']``.
    """
    work = daily_long[["i", "j", "u", "s", "kol", "din"]].copy()
    work["kol"] = pd.to_numeric(work["kol"], errors="coerce").astype("float64")
    work["din"] = pd.to_numeric(work["din"], errors="coerce").astype("float64")
    work = work[(work["kol"] > 0.0) | (work["din"] > 0.0)].copy()
    work["daily_price"] = np.where(work["kol"] > 0.0, work["din"] / work["kol"], np.nan)
    work["zero_kol_pos_din"] = ((work["kol"].isna() | (work["kol"] <= 0.0)) & (work["din"] > 0.0)).astype(int)

    key_cols = ["i", "j", "u", "s"]
    g = work.groupby(key_cols, dropna=False)
    agg = pd.DataFrame({
        "Quantity": g["kol"].sum(min_count=1),
        "Expenditure": g["din"].sum(min_count=1),
        "Price": g["daily_price"].median(),
        "n_days": g.size(),
        "n_zero_kol_pos_din": g["zero_kol_pos_din"].sum(),
        "n_distinct_dp": g["daily_price"].nunique(dropna=True),
    })
    comp = agg[(agg["Price"] > 0.0) & (agg["Quantity"] > 0.0) & (agg["Expenditure"] > 0.0)].copy()
    comp["uv"] = comp["Expenditure"] / comp["Quantity"]
    comp["rel"] = (comp["Price"] - comp["uv"]).abs() / comp["uv"]
    comp["diff"] = ~np.isclose(comp["Price"], comp["uv"], rtol=rtol, atol=0.0)

    single_day = comp["n_days"] == 1
    const_multi = (comp["n_days"] > 1) & (comp["n_distinct_dp"] == 1) & (comp["n_zero_kol_pos_din"] == 0)
    vary_multi = (comp["n_days"] > 1) & (comp["n_distinct_dp"] >= 2) & (comp["n_zero_kol_pos_din"] == 0)
    zero_kol_multi = (comp["n_days"] > 1) & (comp["n_zero_kol_pos_din"] > 0)

    diff = comp[comp["diff"]]
    return {
        "n_daily_entries": int(len(work)),
        "n_comparable_groups": int(len(comp)),
        "n_differing_total": int(len(diff)),
        "agree_rate": float((~comp["diff"]).mean()) if len(comp) else float("nan"),
        "single_day_groups": int(single_day.sum()),
        "single_day_diffs": int(comp.loc[single_day, "diff"].sum()),
        "constant_price_multi_day_groups": int(const_multi.sum()),
        "constant_price_multi_day_diffs": int(comp.loc[const_multi, "diff"].sum()),
        "varying_price_multi_day_groups": int(vary_multi.sum()),
        "varying_price_multi_day_diffs": int(comp.loc[vary_multi, "diff"].sum()),
        "zero_kol_pos_din_multi_day_groups": int(zero_kol_multi.sum()),
        "zero_kol_pos_din_multi_day_diffs": int(comp.loc[zero_kol_multi, "diff"].sum()),
        "diff_rel_median": float(diff["rel"].median()) if len(diff) else 0.0,
        "diff_rel_max": float(diff["rel"].max()) if len(diff) else 0.0,
    }


# ---------------------------------------------------------------------------
# Held-data loaders (cached per process so each country loads ONCE)
# ---------------------------------------------------------------------------


@functools.lru_cache(maxsize=8)
def load_country_food_acquired(country_name: str) -> pd.DataFrame:
    """Load ``Country(country_name).food_acquired()`` once and cache in memory."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return country_mod.Country(country_name).food_acquired()


def load_panama_2008_raw_purchased() -> pd.DataFrame:
    """Load Panama 2008 pre-groupby purchased rows via sanctioned IO."""
    croot = countries_root()
    p08_num = get_dataframe(str(croot / "Panama/2008/Data/05alimentos.dta"), convert_categoricals=False)
    p08_cat = get_dataframe(str(croot / "Panama/2008/Data/05alimentos.dta"), convert_categoricals=True)
    fi = df_from_orgfile(croot / "Panama/_/categorical_mapping.org", name="harmonize_food", encoding="utf-8")
    m08_df = fi[["Preferred Label", "2008"]].copy()
    m08_df["2008"] = m08_df["2008"].astype(str).str.strip()
    m08_df = m08_df.replace(["", "---", "nan"], pd.NA).dropna()
    m08 = dict(zip(m08_df["2008"], m08_df["Preferred Label"].str.strip()))
    unit_code = {12: "gallon", 13: "gram", 20: "pound", 21: "liter", 27: "ounce", 39: "unit", 41: "milliliter"}

    df = p08_num[["hogar", "s11a6a", "s11a6b", "s11a6c"]].copy()
    for c in ("s11a6a", "s11a6c"):
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("float64")
        df.loc[df[c] >= 99999, c] = np.nan
        df.loc[df[c] == 0, c] = np.nan
    df["i"] = df["hogar"].apply(format_id)
    df["j"] = p08_cat["producto"].astype(str).str.strip().map(m08).to_numpy()
    df["u"] = df["s11a6b"].apply(lambda x: unit_code.get(int(x), pd.NA) if pd.notna(x) else pd.NA).astype("string")
    df = df[df["j"].notna()].copy()
    vo = df["s11a6a"].isna() & df["u"].isna() & df["s11a6c"].notna()
    df.loc[vo, "u"] = "Value"
    df.loc[vo, "s11a6a"] = df.loc[vo, "s11a6c"]
    df = df[df["s11a6a"].notna() | df["s11a6c"].notna()].copy()
    return df.rename(columns={"s11a6a": "Quantity", "s11a6c": "Expenditure"})[
        ["i", "j", "u", "Quantity", "Expenditure"]
    ]


def load_guatemala_2000_raw_purchased() -> pd.DataFrame:
    """Load Guatemala 2000 pre-groupby purchased rows via sanctioned IO."""
    croot = countries_root()
    raw = get_dataframe(str(croot / "Guatemala/2000/Data/ECV13G12.DTA"), convert_categoricals=True)
    fi = df_from_orgfile(croot / "Guatemala/_/categorical_mapping.org", name="harmonize_food", encoding="utf-8")
    fl = fi[["Preferred Label", "2000"]].copy()
    fl["2000"] = fl["2000"].str.strip()
    fl = fl.replace(["", "---"], pd.NA).dropna()
    fmap = fl.set_index("2000")["Preferred Label"].str.strip().to_dict()
    for c in ("p12a06a", "p12a06c", "p12a06d", "cnlib"):
        raw[c] = pd.to_numeric(raw[c], errors="coerce")
    pur = raw[raw["p12a06a"] > 0].copy()
    return pd.DataFrame({
        "i": pur["hogar"].astype(int).astype(str).to_numpy(),
        "j": pur["item"].astype(str).str.strip().replace(fmap).to_numpy(),
        "Quantity": (pur["p12a06a"] * pur["p12a06c"] * pur["cnlib"]).to_numpy(),
        "Expenditure": pur["p12a06d"].to_numpy(),
    })


def load_serbia_2007_raw_daily() -> pd.DataFrame:
    """Load Serbia 2007 melted 7-day diary rows via sanctioned IO."""
    croot = countries_root()
    raw = get_dataframe(str(croot / "Serbia/2007/Data/m5_1_diary.dta"), convert_categoricals=False)
    fi = df_from_orgfile(croot / "Serbia/_/categorical_mapping.org", name="harmonize_food", to_numeric=False, encoding="utf-8")
    smap = fi[["Preferred Label", "proizvod"]].replace(["", "---"], pd.NA).dropna()
    code_to_lbl = dict(zip(smap["proizvod"].str.strip(), smap["Preferred Label"].str.strip()))

    hh_key = (
        raw["opstina"].apply(format_id).astype(str)
        + "-"
        + raw["popkrug"].apply(format_id).astype(str)
        + "-"
        + raw["dom"].apply(format_id).astype(str)
    )
    u_ser = raw["mera"].astype(str).replace({"dinar": "Value"})
    j_ser = raw["proizvod"].astype(str).str.strip().replace(code_to_lbl)
    frames = []
    for k in range(1, 8):
        frames.append(
            pd.DataFrame({
                "i": hh_key.to_numpy(),
                "j": j_ser.to_numpy(),
                "u": u_ser.to_numpy(),
                "kol": pd.to_numeric(raw[f"kol_{k}"], errors="coerce").to_numpy(),
                "din": pd.to_numeric(raw[f"din_{k}"], errors="coerce").to_numpy(),
                "izvor": pd.to_numeric(raw[f"izvor_{k}"], errors="coerce").to_numpy(),
            })
        )
    out = pd.concat(frames, ignore_index=True)
    out["s"] = out["izvor"].map({1.0: "purchased", 2.0: "produced", 3.0: "inkind"}).fillna("purchased")
    return out[["i", "j", "u", "s", "kol", "din"]]


# ---------------------------------------------------------------------------
# Item (a) cache-closure placement probe (static across all configured countries)
# ---------------------------------------------------------------------------


def _script_closure_symbols(py_paths: tuple[str, ...]) -> set[str]:
    """Replicate :func:`_build_registry.framework_imports_fingerprint`'s exact
    import resolution and return the set of folded symbol qualnames.
    """
    seen: set[str] = set()
    parts: list[str] = []
    for path in py_paths:
        try:
            with open(path, encoding="utf-8") as fh:
                tree = ast.parse(fh.read())
        except (OSError, SyntaxError, UnicodeDecodeError, ValueError):
            continue
        targets: list[tuple[str, str]] = []
        aliases: dict[str, str] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("lsms_library"):
                for a in node.names:
                    targets.append((node.module, a.name))
            elif isinstance(node, ast.Import):
                for a in node.names:
                    if a.name.startswith("lsms_library"):
                        aliases[a.asname or a.name] = a.name
        if aliases:
            for node in ast.walk(tree):
                if (
                    isinstance(node, ast.Attribute)
                    and isinstance(node.value, ast.Name)
                    and node.value.id in aliases
                ):
                    targets.append((aliases[node.value.id], node.attr))
        for modname, attr in sorted(set(targets)):
            try:
                obj = getattr(importlib.import_module(modname), attr, None)
            except Exception:
                obj = None
            if br._is_build_callable(obj):
                parts += br._closure_parts(obj, seen)
    return {p.split("=", 1)[0] for p in parts}


def probe_cache_closure_placement() -> dict[str, object]:
    """Statically inspect which candidate placements of a read-time diagnostic
    sit inside any configured country's ``framework_imports_fingerprint`` or
    ``_BUILD_TRANSFORMS`` closure.
    """
    croot = countries_root()
    configured = sorted(
        d.name
        for d in croot.iterdir()
        if d.is_dir() and not d.name.startswith("_") and (d / "_" / "data_scheme.yml").exists()
    )

    sym_to_countries: dict[str, list[str]] = {}
    for cname in configured:
        co = country_mod.Country(cname)
        cdir = croot / cname / "_"
        py_files: list[str] = sorted(str(p) for p in cdir.glob("*.py")) if cdir.is_dir() else []
        for w in co.waves:
            wdir = croot / cname / co[w].wave_folder / "_"
            if wdir.is_dir():
                py_files.extend(sorted(str(p) for p in wdir.glob("*.py")))
        for sym in _script_closure_symbols(tuple(sorted(set(py_files)))):
            sym_to_countries.setdefault(sym, []).append(cname)

    bt_syms: dict[str, list[str]] = {}
    for name, (fn, _tables) in sorted(br._BUILD_TRANSFORMS.items()):
        parts = br._closure_parts(fn, set())
        assert len(parts) > 0, f"Empty closure for build transform {name}"
        for part in parts:
            bt_syms.setdefault(part.split("=", 1)[0], []).append(name)

    candidates = (
        "lsms_library.country.Country._finalize_result",
        "lsms_library.country.Country.__getattr__",
        "lsms_library.transformations.food_prices_from_acquired",
        "lsms_library.transformations._drop_unpriceable",
        "lsms_library.transformations.food_quantities_from_acquired",
        "lsms_library.transformations._normalize_columns",
        "lsms_library.transformations._check_derived_food_units",
        "lsms_library.transformations.food_kg_factors",
    )
    placement_impact = {
        qn: {
            "in_excluded_callables": qn in br._EXCLUDED_CALLABLES,
            "framework_import_countries": sorted(set(sym_to_countries.get(qn, []))),
            "build_transform_callers": sorted(set(bt_syms.get(qn, []))),
        }
        for qn in candidates
    }
    return {
        "n_configured_countries": len(configured),
        "n_build_transforms": len(br._BUILD_TRANSFORMS),
        "placements": placement_impact,
    }

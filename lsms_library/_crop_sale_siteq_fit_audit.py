"""Site Q crop-sale screen prototype and fit sensitivity (GH #2301).

Read-only.  No library module imports this file.  Whether the sale fit should
apply the screen is open; the comparison here is exploratory and does not choose.

Provides:
1. ``implausible_crop_sales``: a per-row boolean predicate aligned to a native
   ``crop_production`` DataFrame, mirroring ``quantity_audit.implausible_quantities``
   on ``food_acquired`` while respecting ``quantity_audit._audit_crop_sales``'s
   ``(country, t, season, effective Unit_sold, Condition_sold, j)`` ->
   ``(country, t, season, effective Unit_sold, Condition_sold)`` ladder and
   Q2210-2 ``Unit_sold`` fallback to harvest ``u``.
2. ``crop_sale_siteq_breakdown`` and ``summarize_siteq_sales``: aggregate counts
   of upper/lower tail ``Quantity_sold`` and ``Sale_price`` flags, cross-column
   overlaps, and ``Metrology.capeau_dercon_sales`` default-fit membership (zero
   household identifiers emitted).
3. ``compare_sale_fit_policies``: fit sensitivity across candidate screening
   policies via ``eligible=~flagged`` (observations, sellers, parameter and
   ``price_equivalent`` unit-factor shifts, in-sample log-residual spread, and
   a household holdout).  The screen's thresholds are computed on the whole
   frame, held households included, so the holdout is not a validation.
"""
from __future__ import annotations

import warnings
from typing import Any

import numpy as np
import pandas as pd

from . import quantity_audit as qa
from ._pooled import country_codes, has_country
from .country import Country
from .metrology import Metrology
from .metrology import _fit_sales as fit_sales
from .transformations import _is_currency_denominated, _unit_sentinel_mask

__all__ = [
    "HELD_SALE_COUNTRIES",
    "POLICY_SPECS",
    "VALID_SALE_SCREEN_COLUMNS",
    "VALID_SALE_SCREEN_TAILS",
    "audit_all_held_countries",
    "audit_country_sales",
    "compare_sale_fit_policies",
    "crop_sale_siteq_breakdown",
    "implausible_crop_sales",
    "summarize_siteq_sales",
]

VALID_SALE_SCREEN_COLUMNS: tuple[str, ...] = ("Quantity_sold", "Sale_price")
VALID_SALE_SCREEN_TAILS: tuple[str, ...] = ("high", "low")

HELD_SALE_COUNTRIES: tuple[str, ...] = (
    "Tanzania",
    "Benin",
    "CotedIvoire",
    "Guinea-Bissau",
    "Senegal",
    "Togo",
)

#: Candidate Site Q crop-sale screening policies evaluated for GH #2301.
POLICY_SPECS: dict[str, tuple[tuple[str, ...] | None, tuple[str, ...] | None]] = {
    "baseline": (None, None),
    "qs_high": (("Quantity_sold",), ("high",)),
    "qs_both": (("Quantity_sold",), ("high", "low")),
    "qs_sp_high": (("Quantity_sold", "Sale_price"), ("high",)),
    "qs_sp_both": (("Quantity_sold", "Sale_price"), ("high", "low")),
    "sp_high": (("Sale_price",), ("high",)),
    "sp_both": (("Sale_price",), ("high", "low")),
}

_PRICE_KEY: list[str] = [
    "country", "t", "period", "market", "good", "form", "stage",
    "unit", "currency", "lot",
]
_CONV_KEY: list[str] = [
    "country", "t", "period", "market", "good", "form", "stage",
    "unit", "currency", "u",
]


def _validate_screen_args(
    columns: tuple[str, ...],
    tails: tuple[str, ...],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    cols = tuple(columns)
    tls = tuple(tails)
    if not cols or any(c not in VALID_SALE_SCREEN_COLUMNS for c in cols):
        raise ValueError(
            f"columns must be a non-empty subset of {VALID_SALE_SCREEN_COLUMNS}; "
            f"got {cols!r}"
        )
    if not tls or any(t not in VALID_SALE_SCREEN_TAILS for t in tls):
        raise ValueError(
            f"tails must be a non-empty subset of {VALID_SALE_SCREEN_TAILS}; "
            f"got {tls!r}"
        )
    return cols, tls


def _effective_sold_units(
    df: pd.DataFrame,
    named: dict[str, tuple[np.ndarray, np.ndarray] | None],
    *,
    fallback_to_harvest_u: bool,
) -> tuple[tuple[np.ndarray, np.ndarray], np.ndarray] | None:
    """Resolve effective sale unit axis and unsupported-unit mask.

    When ``fallback_to_harvest_u`` is ``False``, this is the axis and the
    unsupported-unit rule of ``quantity_audit._audit_crop_sales``: labels as
    recorded, so ``'Kg'`` and ``'Kg '`` are two cells, and a currency label is
    a unit.  When ``True``, labels are stripped, a currency label is no unit, and
    a row with missing/blank ``Unit_sold`` borrows its harvest ``u`` provided
    ``u`` names a real unit (neither a sentinel under ``_unit_sentinel_mask``
    nor currency-denominated under ``_is_currency_denominated``), matching
    ``metrology._fit_sales._sale_units`` (ruling Q2210-2).
    """
    n = len(df)
    unit_sold_axis = named["Unit_sold"]
    harvest_axis = named["u"]

    if unit_sold_axis is None and (not fallback_to_harvest_u or harvest_axis is None):
        return None

    if not fallback_to_harvest_u:
        codes, cats = unit_sold_axis
        recorded = pd.Series([cats[c] if c >= 0 else None for c in codes])
        blank = recorded.astype("string").str.strip().eq("").fillna(False)
        return unit_sold_axis, (
            _unit_sentinel_mask(pd.DataFrame({"u": recorded})) | blank.to_numpy(bool)
        )

    if unit_sold_axis is not None:
        codes, cats = unit_sold_axis
        sold = pd.Series(
            [cats[c] if c >= 0 else pd.NA for c in codes],
            dtype="string",
        ).str.strip()
        sold = sold.mask(sold.eq(""))
    else:
        sold = pd.Series(pd.NA, index=range(n), dtype="string")

    if harvest_axis is not None:
        hcodes, hcats = harvest_axis
        harvest = pd.Series(
            [hcats[c] if c >= 0 else pd.NA for c in hcodes],
            dtype="string",
        ).str.strip()
        harvest = harvest.mask(harvest.eq(""))
        probe_h = pd.DataFrame({"u": harvest.to_numpy(dtype=object, na_value=None)})
        real_h = (
            harvest.notna().to_numpy(dtype=bool)
            & ~_unit_sentinel_mask(probe_h)
            & ~_is_currency_denominated(harvest.fillna(""))
        )
        sold = sold.where(sold.notna(), harvest.where(real_h))

    raw_vals = sold.to_numpy(dtype=object, na_value=None)
    probe_s = pd.DataFrame({"u": raw_vals})
    unsupported = (
        _unit_sentinel_mask(probe_s)
        | sold.isna().to_numpy(dtype=bool)
        | _is_currency_denominated(sold.fillna(""))
    )
    eff_codes, eff_cats = pd.factorize(raw_vals, use_na_sentinel=True)
    eff_axis = (eff_codes.astype(np.int64), np.asarray(eff_cats, dtype=object))
    return eff_axis, np.asarray(unsupported, dtype=bool)


def implausible_crop_sales(
    df: pd.DataFrame,
    *,
    columns: tuple[str, ...] = ("Quantity_sold",),
    tails: tuple[str, ...] = ("high",),
    fallback_to_harvest_u: bool = True,
) -> pd.Series:
    """Per-row Site Q boolean screen aligned to a ``crop_production`` frame.

    Mirrors ``quantity_audit.implausible_quantities`` for crop sales while
    preserving ``quantity_audit._audit_crop_sales``'s comparison boundaries:
    ``(country, t, season, effective Unit_sold, Condition_sold, j)`` falling
    back to ``(country, t, season, effective Unit_sold, Condition_sold)``,
    with ``QUANTITY_MIN_CELL = 30`` strictly positive rows, ``K = 100.0``,
    upper ``(p90, floor=1.0)`` and lower ``(p10, floor=0.0)``.

    Never mutates *df*.  Returns a non-null boolean ``pd.Series`` aligned to
    ``df.index``.  Silent (all ``False``) when the required columns are absent,
    the frame is empty, or no rung meets positive support.
    """
    if not isinstance(df, pd.DataFrame):
        raise TypeError("implausible_crop_sales expects a pandas DataFrame")
    cols, tls = _validate_screen_args(columns, tails)
    if has_country(df):
        country_codes(df, "implausible_crop_sales")

    n = len(df)
    flagged = np.zeros(n, dtype=bool)
    if n == 0 or "Quantity_sold" not in df.columns:
        return pd.Series(flagged, index=df.index, dtype=bool)

    named = {
        axis: qa._axis(df, axis)
        for axis in ("country", "t", "season", "j", "u", "Unit_sold", "Condition_sold")
    }
    resolved = _effective_sold_units(
        df, named, fallback_to_harvest_u=fallback_to_harvest_u
    )
    if resolved is None:
        return pd.Series(flagged, index=df.index, dtype=bool)
    eff_axis, unsupported = resolved
    named["Unit_sold"] = eff_axis

    quantity = qa._numeric(df["Quantity_sold"])
    value = (
        qa._numeric(df["Value_sold"])
        if "Value_sold" in df.columns
        else np.full(n, np.nan)
    )

    base = [
        axis
        for axis in ("country", "t", "season", "Unit_sold", "Condition_sold")
        if named[axis] is not None
    ]
    keys = {axis: named[axis] for axis in base + ["j"] if named[axis] is not None}
    fine = base + (["j"] if "j" in keys else [])
    rungs = [(",".join(fine), fine)]
    if fine != base:
        rungs.append((",".join(base), base))

    tail_specs = tuple(qa._TAILS[t] for t in tls)
    for col in cols:
        if col == "Sale_price" and "Value_sold" not in df.columns:
            continue
        eligible = np.isfinite(quantity) & (quantity > 0) & ~unsupported
        q = quantity
        if col == "Sale_price":
            with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
                q = value / quantity
            eligible = (
                eligible
                & np.isfinite(value)
                & (value > 0)
                & np.isfinite(q)
                & (q > 0)
            )
        if not eligible.any():
            continue
        references, _ = qa._cell_references(
            np.where(eligible, q, np.nan), keys, tail_specs, rungs=rungs
        )
        for tail, reference in zip(tls, references):
            with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
                ratio = q / reference if tail == "high" else reference / q
            flagged |= eligible & (ratio > qa.QUANTITY_OUTLIER_K)

    return pd.Series(flagged, index=df.index, dtype=bool)


def crop_sale_siteq_breakdown(
    df: pd.DataFrame,
    *,
    fallback_to_harvest_u: bool = True,
) -> pd.DataFrame:
    """Return per-row Site Q flags for all four ``(column, tail)`` cells."""
    return pd.DataFrame(
        {
            "qs_high": implausible_crop_sales(
                df,
                columns=("Quantity_sold",),
                tails=("high",),
                fallback_to_harvest_u=fallback_to_harvest_u,
            ),
            "qs_low": implausible_crop_sales(
                df,
                columns=("Quantity_sold",),
                tails=("low",),
                fallback_to_harvest_u=fallback_to_harvest_u,
            ),
            "sp_high": implausible_crop_sales(
                df,
                columns=("Sale_price",),
                tails=("high",),
                fallback_to_harvest_u=fallback_to_harvest_u,
            ),
            "sp_low": implausible_crop_sales(
                df,
                columns=("Sale_price",),
                tails=("low",),
                fallback_to_harvest_u=fallback_to_harvest_u,
            ),
        },
        index=df.index,
    )


def _in_fit_mask(
    df: pd.DataFrame,
    fit: Metrology,
    *,
    country: str,
) -> tuple[np.ndarray, np.ndarray, int]:
    """Align ``Metrology.capeau_dercon_sales`` report membership back to *df*."""
    rows, _, pos, _, _, incomplete = fit_sales._sale_rows(df, country, None)
    meas = fit.measurements("crop_production", role="sale")
    if len(rows) != len(meas):
        raise RuntimeError(
            f"Sale report length mismatch for {country}: {len(rows)} vs {len(meas)}"
        )
    sale_mask = np.zeros(len(df), dtype=bool)
    sale_mask[pos] = True
    in_fit = np.zeros(len(df), dtype=bool)
    in_fit[pos] = meas["evaluation"].eq("in_fit").to_numpy(dtype=bool)
    return in_fit, sale_mask, int(incomplete)


def _wave_counts(df: pd.DataFrame, mask: np.ndarray) -> dict[str, int]:
    if not mask.any():
        return {}
    t_axis = qa._axis(df, "t")
    if t_axis is None:
        return {"all": int(mask.sum())}
    codes, cats = t_axis
    counts: dict[str, int] = {}
    for pos in np.flatnonzero(mask):
        code = int(codes[pos])
        label = "missing" if code < 0 else str(cats[code])
        counts[label] = counts.get(label, 0) + 1
    return dict(sorted(counts.items()))


def summarize_siteq_sales(
    df: pd.DataFrame,
    *,
    country: str,
    fallback_to_harvest_u: bool = True,
) -> dict[str, Any]:
    """Aggregate Site Q sale-screen counts, overlaps, and default-fit membership.

    ``fallback_diffs`` counts the verdicts the harvest-``u`` fallback changes, and is
    ``None`` when the fallback is off.
    """
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fit = Metrology.capeau_dercon_sales(df, country=country)

    opts = fit.manifest["options"]
    in_fit, sale_mask, incomplete = _in_fit_mask(df, fit, country=country)
    bd = crop_sale_siteq_breakdown(df, fallback_to_harvest_u=fallback_to_harvest_u)

    qs_hi = bd["qs_high"].to_numpy(dtype=bool)
    qs_lo = bd["qs_low"].to_numpy(dtype=bool)
    sp_hi = bd["sp_high"].to_numpy(dtype=bool)
    sp_lo = bd["sp_low"].to_numpy(dtype=bool)
    qs_any = qs_hi | qs_lo
    sp_any = sp_hi | sp_lo

    def _cell_summary(mask: np.ndarray) -> dict[str, Any]:
        return {
            "total": int(mask.sum()),
            "in_fit": int((mask & in_fit).sum()),
            "not_in_fit": int((mask & ~in_fit).sum()),
            "on_complete_sale": int((mask & sale_mask).sum()),
            "by_wave": _wave_counts(df, mask),
            "in_fit_by_wave": _wave_counts(df, mask & in_fit),
        }

    # Compare the strict verdicts with quantity_audit._audit_crop_sales's.
    strict_bd = (
        bd
        if not fallback_to_harvest_u
        else crop_sale_siteq_breakdown(df, fallback_to_harvest_u=False)
    )
    qa_parity_diffs: dict[str, int] = {}
    fallback_diffs: dict[str, int] | None = {} if fallback_to_harvest_u else None
    for key, col, tail in (
        ("qs_high", "Quantity_sold", "high"),
        ("qs_low", "Quantity_sold", "low"),
        ("sp_high", "Sale_price", "high"),
        ("sp_low", "Sale_price", "low"),
    ):
        reps = qa.audit_quantities(
            df, col, country=country, table="crop_production", tails=(tail,)
        )
        qa_mask = np.zeros(len(df), dtype=bool)
        for rep in reps:
            for offender in rep["offenders"]:
                qa_mask[offender["row_position"]] = True
        qa_parity_diffs[key] = int((strict_bd[key].to_numpy(dtype=bool) != qa_mask).sum())
        if fallback_diffs is not None:
            fallback_diffs[key] = int(
                (bd[key].to_numpy(dtype=bool) != strict_bd[key].to_numpy(dtype=bool)).sum()
            )

    return {
        "country": country,
        "rows": int(len(df)),
        "sales": int(opts["sales"]),
        "observations_in_fit": int(opts["observations"]),
        "sellers": int(opts["sellers"]),
        "incomplete_keys": incomplete,
        "without_unit": int(opts["without_unit"]),
        "unit_source": dict(opts["unit_source"]),
        "derivation_nondonor": int(opts.get("provenance", {}).get("nondonor", 0)),
        "flags": {
            "qs_high": _cell_summary(qs_hi),
            "qs_low": _cell_summary(qs_lo),
            "sp_high": _cell_summary(sp_hi),
            "sp_low": _cell_summary(sp_lo),
        },
        "overlaps": {
            "qs_high_and_sp_high": int((qs_hi & sp_hi).sum()),
            "qs_high_and_sp_low": int((qs_hi & sp_lo).sum()),
            "qs_low_and_sp_high": int((qs_lo & sp_hi).sum()),
            "qs_low_and_sp_low": int((qs_lo & sp_lo).sum()),
            "qs_any_and_sp_any": int((qs_any & sp_any).sum()),
            "in_fit_qs_high_and_sp_high": int((qs_hi & sp_hi & in_fit).sum()),
            "in_fit_qs_high_and_sp_low": int((qs_hi & sp_lo & in_fit).sum()),
            "in_fit_qs_low_and_sp_high": int((qs_lo & sp_hi & in_fit).sum()),
            "in_fit_qs_low_and_sp_low": int((qs_lo & sp_lo & in_fit).sum()),
            "in_fit_qs_any_and_sp_any": int((qs_any & sp_any & in_fit).sum()),
        },
        "policy_unions": {
            "qs_high": {"total": int(qs_hi.sum()), "in_fit": int((qs_hi & in_fit).sum())},
            "qs_both": {"total": int(qs_any.sum()), "in_fit": int((qs_any & in_fit).sum())},
            "qs_sp_high": {
                "total": int((qs_hi | sp_hi).sum()),
                "in_fit": int(((qs_hi | sp_hi) & in_fit).sum()),
            },
            "qs_sp_both": {
                "total": int((qs_any | sp_any).sum()),
                "in_fit": int(((qs_any | sp_any) & in_fit).sum()),
            },
            "sp_high": {"total": int(sp_hi.sum()), "in_fit": int((sp_hi & in_fit).sum())},
            "sp_both": {"total": int(sp_any.sum()), "in_fit": int((sp_any & in_fit).sum())},
        },
        "qa_parity_diffs": qa_parity_diffs,
        "fallback_diffs": fallback_diffs,
    }


def _deterministic_household_holdout(df: pd.DataFrame, *, stride: int) -> pd.Series:
    """Select every *stride*-th sorted unique household ID without persisting IDs."""
    if stride < 2:
        raise ValueError("holdout_stride must be >= 2")
    i_vals = df.index.get_level_values("i")
    uniq = pd.Index(i_vals.dropna().unique()).sort_values()
    chosen = set(uniq[::stride])
    return pd.Series(i_vals.isin(chosen), index=df.index, dtype=bool)


def compare_sale_fit_policies(
    df: pd.DataFrame,
    *,
    country: str,
    policies: tuple[str, ...] = tuple(POLICY_SPECS),
    fallback_to_harvest_u: bool = True,
    holdout_stride: int = 10,
) -> dict[str, dict[str, Any]]:
    """Compare ``Metrology.capeau_dercon_sales`` outcomes across screening policies.

    Passes ``eligible=~flagged`` for each policy and reports observations,
    sellers, price/native-price/``price_equivalent`` shifts vs baseline,
    in-sample log-residual RMSE/MAE/max, and deterministic household-holdout
    log-residual metrics on all and unflagged held-out sales.

    An exploratory sensitivity calculation.  The thresholds and the "clean" subset
    use the held households' own quantities and prices, dropping outliers lowers the
    in-sample spread by construction, and each policy is scored on the held sales it
    can price, whose number (``held_out_compared_*``) can differ.

    ``eligible=`` replaces the fit's own donor rule for training, so a frame with
    sales that rule excludes is refused: the policies would readmit them.
    """
    for p in policies:
        if p not in POLICY_SPECS:
            raise ValueError(f"Unknown policy {p!r}; expected one of {tuple(POLICY_SPECS)}")
    if "baseline" not in policies:
        raise ValueError("policies must include 'baseline' as the comparison anchor")

    hold_mask = _deterministic_household_holdout(df, stride=holdout_stride)
    all_flagged = implausible_crop_sales(
        df,
        columns=("Quantity_sold", "Sale_price"),
        tails=("high", "low"),
        fallback_to_harvest_u=fallback_to_harvest_u,
    )
    _, _, sale_pos, _, _, _ = fit_sales._sale_rows(df, country, None)
    clean_sale_pos = ~all_flagged.to_numpy(dtype=bool)[sale_pos]

    results: dict[str, dict[str, Any]] = {}
    base_prices: pd.Series | None = None
    base_native: pd.Series | None = None
    base_pe: pd.Series | None = None
    base_obs = 0
    base_sellers = 0

    ordered = ("baseline",) + tuple(p for p in policies if p != "baseline")
    for pname in ordered:
        cols, tails = POLICY_SPECS[pname]
        if cols is None or tails is None:
            flagged = pd.Series(False, index=df.index, dtype=bool)
            elig = None
        else:
            flagged = implausible_crop_sales(
                df,
                columns=cols,
                tails=tails,
                fallback_to_harvest_u=fallback_to_harvest_u,
            )
            elig = ~flagged

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fit = Metrology.capeau_dercon_sales(df, country=country, eligible=elig)
            hfit = Metrology.capeau_dercon_sales(
                df, country=country, eligible=elig, holdout=hold_mask
            )

        opts = fit.manifest["options"]
        nondonor = int((opts.get("provenance") or {}).get("nondonor", 0))
        if nondonor:
            raise ValueError(
                f"{nondonor} sales are excluded by the fit's donor rule; "
                "eligible= would readmit them"
            )
        meas = fit.measurements("crop_production", role="sale")
        in_fit = meas[meas["evaluation"].eq("in_fit") & meas["native_price"].notna()]
        obs_price = in_fit["Value_sold"].to_numpy(dtype=float) / in_fit[
            "Quantity_sold"
        ].to_numpy(dtype=float)
        log_res = np.log(obs_price / in_fit["native_price"].to_numpy(dtype=float))
        in_rmse = float(np.sqrt(np.mean(log_res**2))) if len(log_res) else float("nan")
        in_mae = float(np.mean(np.abs(log_res))) if len(log_res) else float("nan")
        in_max = float(np.max(np.abs(log_res))) if len(log_res) else float("nan")

        hmeas = hfit.measurements("crop_production", role="sale")
        is_ho_cmp = hmeas["evaluation"].eq("held_out") & hmeas["check_status"].eq("compared")
        h_all = hmeas[is_ho_cmp]
        h_clean = hmeas[is_ho_cmp & clean_sale_pos]
        hr_all = np.log(h_all["check_ratio"].to_numpy(dtype=float))
        hr_clean = np.log(h_clean["check_ratio"].to_numpy(dtype=float))
        ho_rmse_all = float(np.sqrt(np.mean(hr_all**2))) if len(hr_all) else float("nan")
        ho_rmse_clean = (
            float(np.sqrt(np.mean(hr_clean**2))) if len(hr_clean) else float("nan")
        )
        ho_mae_clean = float(np.mean(np.abs(hr_clean))) if len(hr_clean) else float("nan")
        ho_w125_clean = (
            float(np.mean(np.abs(hr_clean) <= np.log(1.25)))
            if len(hr_clean)
            else float("nan")
        )

        prices_s = fit.prices().set_index(_PRICE_KEY)["price"].dropna()
        convs_df = fit.conversions().set_index(_CONV_KEY)
        native_s = convs_df["native_price"].dropna()
        pe_s = convs_df["price_equivalent"].dropna()

        if pname == "baseline":
            base_prices = prices_s
            base_native = native_s
            base_pe = pe_s
            base_obs = int(opts["observations"])
            base_sellers = int(opts["sellers"])
            p_chg = p_lost = np_chg = pe_chg = 0
            max_p = max_np = max_pe = 0.0
        else:
            assert base_prices is not None and base_native is not None and base_pe is not None
            shared_p = base_prices.index.intersection(prices_s.index)
            dp = np.abs(np.log(prices_s.loc[shared_p] / base_prices.loc[shared_p]))
            p_chg = int((dp > 1e-12).sum())
            p_lost = int(len(base_prices.index.difference(prices_s.index)))
            max_p = float(dp.max()) if len(dp) else 0.0

            shared_np = base_native.index.intersection(native_s.index)
            dnp = np.abs(np.log(native_s.loc[shared_np] / base_native.loc[shared_np]))
            np_chg = int((dnp > 1e-12).sum())
            max_np = float(dnp.max()) if len(dnp) else 0.0

            shared_pe = base_pe.index.intersection(pe_s.index)
            dpe = np.abs(np.log(pe_s.loc[shared_pe] / base_pe.loc[shared_pe]))
            pe_chg = int((dpe > 1e-12).sum())
            max_pe = float(dpe.max()) if len(dpe) else 0.0

        results[pname] = {
            "flagged_rows": int(flagged.sum()),
            "observations": int(opts["observations"]),
            "dropped_observations": base_obs - int(opts["observations"]),
            "sellers": int(opts["sellers"]),
            "dropped_sellers": base_sellers - int(opts["sellers"]),
            "prices_estimated": int(len(prices_s)),
            "prices_changed": p_chg,
            "prices_lost": p_lost,
            "max_abs_log_price_shift": max_p,
            "native_prices_changed": np_chg,
            "max_abs_log_native_price_shift": max_np,
            "price_equivalents_changed": pe_chg,
            "max_abs_log_price_equivalent_shift": max_pe,
            "in_sample_rmse": in_rmse,
            "in_sample_mae": in_mae,
            "in_sample_max_abs_resid": in_max,
            "held_out_compared_all": int(len(hr_all)),
            "held_out_compared_clean": int(len(hr_clean)),
            "held_out_rmse_all": ho_rmse_all,
            "held_out_rmse_clean": ho_rmse_clean,
            "held_out_mae_clean": ho_mae_clean,
            "held_out_within_125_clean": ho_w125_clean,
        }

    return {p: results[p] for p in policies}


def audit_country_sales(
    country: str,
    *,
    policies: tuple[str, ...] = tuple(POLICY_SPECS),
    fallback_to_harvest_u: bool = True,
    holdout_stride: int = 10,
) -> dict[str, Any]:
    """Run full Site Q sale-screen and policy-sensitivity audit on one country."""
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = Country(country).crop_production()
    return {
        "summary": summarize_siteq_sales(
            df, country=country, fallback_to_harvest_u=fallback_to_harvest_u
        ),
        "policies": compare_sale_fit_policies(
            df,
            country=country,
            policies=policies,
            fallback_to_harvest_u=fallback_to_harvest_u,
            holdout_stride=holdout_stride,
        ),
    }


def audit_all_held_countries(
    countries: tuple[str, ...] = HELD_SALE_COUNTRIES,
    *,
    policies: tuple[str, ...] = tuple(POLICY_SPECS),
    fallback_to_harvest_u: bool = True,
    holdout_stride: int = 10,
) -> dict[str, dict[str, Any]]:
    """Run ``audit_country_sales`` across all requested held sale countries."""
    return {
        c: audit_country_sales(
            c,
            policies=policies,
            fallback_to_harvest_u=fallback_to_harvest_u,
            holdout_stride=holdout_stride,
        )
        for c in countries
    }

"""Read-only counterfactual audit for GH #1725: scoping Guinea-Bissau 2021-22
rounded-key rows out of ``food_kg_factors`` estimation evidence.

Runtime builders do not import this diagnostic. It uses the production
factor ladder in memory. Option A is the approved serving policy.

Background (GH #1725, #1697, #1487, #1509)
------------------------------------------
- ``Guinea-Bissau`` ``2021-22`` ``food_acquired`` stamps ``Derivation`` key
  :data:`ROUNDED_DERIVATION_KEY` on every positive-quantity row (129,384 rows,
  including the odd own-production and gift exceptions) and
  :data:`ZERO_WITHHELD_DERIVATION_KEY` on the 3,945 consumed rows rounded to
  zero (served with ``Quantity = NA`` and ``Expenditure = NA``).
- Because :func:`lsms_library.transformations.food_kg_factors` pools priced
  purchase rows across all waves of a country (GH #1487, #1509), the rounded
  ``2021-22`` rows entered the historical price-ratio pool and altered ``2018-19``'s
  inferred ``kg_per_unit`` factors at read time.
- The maintainer chose earlier-wave estimates with provenance. The baseline
  pools both waves. Both alternatives mask rounded reports before the
  purchase and nonpurchase estimators. The labels remain in the frame
  and can still trigger size pooling.
- Option A lets 2021-22 borrow inferred factors from 2018-19. Sharing a
  label alone does not establish that a conversion is available. Option B
  withholds inferred factors on the selected reports. Both alternatives
  retain genuine survey totals and stated mass. Unconverted reports keep
  their native units.
"""

from __future__ import annotations

import re
import warnings
from collections import Counter
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
import pandas as pd

from . import transformations as T
from ._pooled import refuse_pooled
from .derivations import KEY_SEP, MULTI_SEP

__all__ = [
    "INFERRED_KG_RUNGS",
    "ROUNDED_DERIVATION_KEY",
    "SERVE_POLICIES",
    "ZERO_WITHHELD_DERIVATION_KEY",
    "audit_guinea_bissau_rounded_kg_evidence",
    "compare_serving_options",
    "decompose_wave_impact",
    "derivation_key_mask",
    "derive_food_quantities_and_prices",
    "food_kg_factors_excluding_derivation_keys",
    "parse_derivation_tokens",
]

#: Registry key stamped on every positive-quantity Guinea-Bissau 2021-22 row.
ROUNDED_DERIVATION_KEY = (
    "Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even"
)

#: Registry key stamped on the 3,945 Guinea-Bissau 2021-22 zero-rounded rows.
ZERO_WITHHELD_DERIVATION_KEY = (
    "Guinea-Bissau::food_acquired::s07bq03a-rounded-to-zero-withheld"
)

#: Serving policies compared in this counterfactual audit.
SERVE_POLICIES = ("baseline", "option_a", "option_b")

#: Price-inferred kg factor rungs (all rungs below ``survey_kg`` and ``metric``).
INFERRED_KG_RUNGS = frozenset(T.FOOD_KG_FACTOR_LAYERS) - {"survey_kg", "metric", "none"}
_DONOR, _TARGET = "2018-19", "2021-22"
_FOOD_GROUP = ("t", "i", "j", "u", "s")


def parse_derivation_tokens(value: object) -> tuple[str, ...]:
    """Split a ``Derivation`` cell into stripped non-empty key tokens.

    Only ``+`` joins registry keys. Accept the prototype's other delimiters
    between complete keys, preserving punctuation within a single key.
    """
    if value is None:
        return ()
    if not isinstance(value, str):
        if pd.isna(value):
            return ()
        value = str(value)
    tokens = []
    for key in value.split(MULTI_SEP):
        parts = re.split(r"[|;,]", key)
        if all(part.count(KEY_SEP) == 2 for part in parts):
            tokens.extend(part.strip() for part in parts)
        elif key.strip():
            tokens.append(key.strip())
    return tuple(tokens)


def _normalize_key_set(keys: Iterable[str] | str | None) -> frozenset[str]:
    if keys is None:
        return frozenset()
    if isinstance(keys, str):
        keys = (keys,)
    return frozenset(str(k).strip() for k in keys if str(k).strip())


def derivation_key_mask(
    df: pd.DataFrame,
    derivation_keys: Iterable[str] | str | None,
    *,
    col: str = "Derivation",
) -> np.ndarray:
    """Boolean row mask matching rows carrying any exact token in *derivation_keys*."""
    n = len(df)
    targets = _normalize_key_set(derivation_keys)
    if n == 0 or not targets or col not in df.columns:
        return np.zeros(n, dtype=bool)
    series = df[col]
    notna = series.notna().to_numpy(dtype=bool)
    if not notna.any():
        return np.zeros(n, dtype=bool)
    out = np.zeros(n, dtype=bool)
    pos = np.flatnonzero(notna)
    codes, uniques = pd.factorize(series.iloc[pos].astype(str).to_numpy())
    hits = np.array(
        [bool(targets.intersection(parse_derivation_tokens(u))) for u in uniques],
        dtype=bool,
    )
    out[pos] = hits[codes]
    return out


def _served_slice(df: pd.DataFrame, serve_waves: Iterable[str] | None) -> pd.DataFrame:
    keep = T._served_rows(df, serve_waves)
    return df if keep is None else df.iloc[keep]


def _single_country(df):
    if "country" in df.index.names and "country" in df.columns:
        raise ValueError("Supply country once, as an index level or a column")
    refuse_pooled(df, "Guinea-Bissau kg audit", "the comparison uses one country's prices")


def _comparison_keys(df, keys):
    """Prove which wave can supply prices before calling it a donor."""
    _single_country(df)
    if T._rows_country(df) not in (None, "Guinea-Bissau"):
        raise ValueError("The #1725 comparison requires Guinea-Bissau")
    keys = _normalize_key_set(keys)
    if ROUNDED_DERIVATION_KEY not in keys or keys - {
        ROUNDED_DERIVATION_KEY, ZERO_WITHHELD_DERIVATION_KEY
    }:
        raise ValueError("Exclude the rounded key and optionally the zero-withheld key")
    if not {"Derivation", "Quantity", "Expenditure"} <= set(df.columns):
        raise ValueError("The comparison needs row-level Derivation, Quantity and Expenditure")
    if any(n not in df.index.names or df.index.get_level_values(n).hasnans for n in _FOOD_GROUP):
        raise ValueError("The comparison requires complete t, i, j, u and s index levels")
    waves = df.index.get_level_values("t")
    if set(waves.unique()) != {_DONOR, _TARGET}:
        raise ValueError("The comparison requires exactly 2018-19 and 2021-22")
    rounded = derivation_key_mask(df, ROUNDED_DERIVATION_KEY)
    withheld = derivation_key_mask(df, ZERO_WITHHELD_DERIVATION_KEY)
    if (rounded & withheld).any() or not np.array_equal(rounded | withheld, waves == _TARGET):
        raise ValueError("Rounded and withheld keys must partition 2021-22 only")
    q = T._as_float(df["Quantity"])[rounded]
    if not len(q) or not (np.isfinite(q) & (q > 0)).all():
        raise ValueError("Rounded reports must have positive finite quantities")
    for col in ("Quantity", "Expenditure", "Quantity_kg"):
        if col in df and df[col].iloc[withheld].notna().any():
            raise ValueError("Zero-withheld reports must have missing quantities and expenditure")
    if not (T._priced_rows(df) & (waves == _DONOR)).any():
        raise ValueError("The 2018-19 donor has no priced reports")
    return keys


def _recount_served_factors(out: pd.DataFrame, source: np.ndarray) -> None:
    """Separate evidence-fit diagnostics from counts after policy overrides."""
    # Some diagnostics (e.g. fallback eligibility and reasons for missing
    # factors) need the estimator's private masks. Keep those with the fit.
    out.attrs = {"kg_factor_before_serving_policy": dict(out.attrs)}
    item = np.isin(source, ("item_unit", "item_unit_tight"))
    wide = out["kg_item_wave_spread"].to_numpy() > T.FOOD_KG_WAVE_SPREAD_REPORT
    single = out["kg_item_n_waves"].to_numpy() == 1
    out.attrs["kg_factor_wave_spread"] = {
        "threshold": T.FOOD_KG_WAVE_SPREAD_REPORT,
        "rows_served_by_item_rung": int(item.sum()),
        "rows_over_threshold": int((item & wide).sum()),
        "rows_single_wave": int((item & single).sum()),
    }
    # Both overrides can only take rows off an inferred rung.
    pooled = out["kg_size_pooled"].to_numpy() & np.isin(source, tuple(INFERRED_KG_RUNGS))
    out["kg_size_pooled"] = pooled
    pooled_item = pooled & (item | (source == T.FOOD_KG_NONPURCHASE_LAYER))
    units = out.index.get_level_values("u")[pooled] if pooled.any() else ()
    out.attrs["kg_factor_size_pool"] = {
        "rows_served": int(pooled.sum()),
        "served_by_item_rung": int(pooled_item.sum()),
        "served_by_unit_rung": int((pooled & ~pooled_item).sum()),
        "labels": sorted({str(u) for u in units}),
    }


def _historical_fit_input(df: pd.DataFrame) -> pd.DataFrame:
    """Reproduce the pre-#1725 pool without changing the serving frame.

    A control fit can omit the exact registered marker. Other
    derivations, including metric copies, still constrain the estimator.
    """
    if "Derivation" not in df:
        return df

    def omit_marker(value):
        if not isinstance(value, str):
            return value
        parts = value.split(MULTI_SEP)
        keep = [part for part in parts if part.strip() != ROUNDED_DERIVATION_KEY]
        if len(keep) == len(parts):
            return value
        return MULTI_SEP.join(keep) or pd.NA

    return df.assign(Derivation=df["Derivation"].astype(object).map(omit_marker))


def food_kg_factors_excluding_derivation_keys(
    df: pd.DataFrame,
    *,
    exclude_derivation_keys: Iterable[str] | str | None = None,
    policy: str = "option_a",
    withhold_derivation_keys: Iterable[str] | str | None = None,
    volume_as_mass: bool = True,
    item_col: str = "j",
    unit_kg: Mapping[str, float] | None = None,
    no_kg: Iterable[tuple[str, str | None]] | None = None,
    serve_waves: Iterable[str] | None = None,
    **kg_factor_kwargs: Any,
) -> pd.DataFrame:
    """Read-only prototype of :func:`transformations.food_kg_factors` with
    ``exclude_derivation_keys`` evidence scoping and Option A / Option B serving.

    Parameters
    ----------
    df : pd.DataFrame
        ``food_acquired``-shaped DataFrame (never mutated).
    exclude_derivation_keys : iterable of str or str, optional
        Exact ``Derivation`` key tokens excluded from the price-ratio
        estimation pool (both purchase and non-purchase evidence) under
        ``policy`` in ``{'option_a', 'option_b'}``. Ignored under
        ``policy == 'baseline'``. A control that omits the rounded key
        from this list also fits the historical pool for those reports.
        The high-level comparison requires this key in both alternatives.
    policy : {'baseline', 'option_a', 'option_b'}, default 'option_a'
        - ``'baseline'``: replays the historical pooled fit on a copy without
          the rounded-quantity marker. No released value changes.
        - ``'option_a'``: blanks ``Expenditure`` (and ``Quantity_kg`` in the
          evidence copy) on flagged rows so they do not vote in price-ratio
          estimation, while still serving clean donor factors to every row.
        - ``'option_b'``: same evidence exclusion as ``'option_a'``, plus
          withholds all price-inferred rungs (:data:`INFERRED_KG_RUNGS`) on rows
          carrying *withhold_derivation_keys* (defaulting to
          *exclude_derivation_keys*). A direct survey total survives even
          without a usable native quantity. If it implies no factor, only
          a stated metric factor may remain on that row.
    withhold_derivation_keys : iterable of str or str, optional
        Override which flagged rows have inferred rungs withheld under
        ``policy == 'option_b'``. Defaults to *exclude_derivation_keys*.

    When a row changes source, ``attrs["kg_factor_before_serving_policy"]``
    records the original fit including its fallback and refusal diagnostics.
    Top-level source counts, wave spread and size pooling describe the final rows.
    """
    _single_country(df)
    if policy not in SERVE_POLICIES:
        raise ValueError(f"Unknown policy {policy!r}; expected one of {SERVE_POLICIES}")

    # Both the estimator and the serving overlay need the same selection.
    if serve_waves is not None:
        serve_waves = tuple(serve_waves)
    excl_keys = frozenset()
    if policy != "baseline":
        excl_keys = _normalize_key_set(exclude_derivation_keys)
    withhold_keys = frozenset()
    if policy == "option_b":
        if withhold_derivation_keys is None or withhold_derivation_keys is exclude_derivation_keys:
            withhold_keys = excl_keys
        else:
            withhold_keys = _normalize_key_set(withhold_derivation_keys)
    if (excl_keys or withhold_keys) and "Derivation" not in df:
        raise ValueError("A key filter requires the row-level Derivation column")

    # The same screen as the estimator and the conversion. A copy of a
    # labelled metric quantity is not an independent survey weight (#2444).
    df = T._without_metric_totals(df)
    if "Quantity_kg" in df and (
        df["Quantity_kg"].notna().to_numpy() & derivation_key_mask(df, T._METRIC_PURCHASE_KEYS)
    ).any():
        raise ValueError("Metric restatements require canonical '+'-joined registry keys")

    excluded_mask = derivation_key_mask(df, excl_keys)
    priced_all = T._priced_rows(df)
    purchased_mask = T._purchase_rows(df)
    if purchased_mask is None:
        priced_purchase_excluded = int((excluded_mask & priced_all).sum())
        priced_nonpurchase_excluded = 0
    else:
        priced_purchase_excluded = int((excluded_mask & priced_all & purchased_mask).sum())
        priced_nonpurchase_excluded = int((excluded_mask & priced_all & ~purchased_mask).sum())

    # Blank Expenditure (and Quantity_kg if present) on flagged rows in an
    # evidence-only copy, following the same row-preserving masking pattern as
    # transformations._purchase_evidence (ledger #1725, §2/§4).
    # The baseline and the low-level serving-only control both need the
    # historical pool. Keep the independent evidence and serving masks
    # effective even when production excludes rounded reports by default.
    evidence = df
    if ROUNDED_DERIVATION_KEY not in excl_keys:
        evidence = _historical_fit_input(df)
    if excluded_mask.any():
        if evidence is df:
            evidence = df.copy()
        for col in ("Expenditure", "Quantity_kg"):
            if col in df:
                evidence[col] = df[col].mask(excluded_mask)

    kgf = T.food_kg_factors(
        evidence,
        volume_as_mass=volume_as_mass,
        item_col=item_col,
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=serve_waves,
        **kg_factor_kwargs,
    )
    out = kgf.copy()
    out.attrs = dict(kgf.attrs)

    # Restore direct survey_kg on served flagged rows if the original frame
    # carried exact survey-reported Quantity_kg (never enters inference above,
    # still served as survey_kg on its own row).
    served_df = _served_slice(df, serve_waves)
    if "Quantity_kg" in served_df.columns and excluded_mask.any():
        served_excl = derivation_key_mask(served_df, excl_keys)
        qkg_orig = T._as_float(served_df["Quantity_kg"])
        qty_orig = T._as_float(served_df["Quantity"])
        restore = served_excl & np.isfinite(qkg_orig)
        if restore.any():
            with np.errstate(divide="ignore", invalid="ignore"):
                implied = T._valid_factor(qkg_orig / qty_orig)
            kg_survey = out["kg_survey"].to_numpy(dtype=float, copy=True)
            kg_per = out["kg_per_unit"].to_numpy(dtype=float, copy=True)
            src = out["KgFactorSource"].astype(object).to_numpy(copy=True)
            kg_survey[restore] = implied[restore]
            has_implied = restore & np.isfinite(implied)
            kg_per[has_implied] = implied[has_implied]
            src[restore] = "survey_kg"
            out["baseline_refused_spread"] = (
                out["baseline_refused_spread"].to_numpy() & ~has_implied
            )
            out["kg_survey"] = kg_survey
            out["kg_per_unit"] = kg_per
            out["KgFactorSource"] = src

    served_withheld = 0
    if withhold_keys:
        withhold_mask = derivation_key_mask(served_df, withhold_keys)
        src = out["KgFactorSource"].astype(object).to_numpy(copy=True)
        kg_per = out["kg_per_unit"].to_numpy(dtype=float, copy=True)
        inferred = np.isin(src, tuple(INFERRED_KG_RUNGS))
        # T retains a ladder factor under survey_kg if kg / quantity is
        # undefined. B keeps that total but withholds any borrowed factor.
        borrowed = (
            (src == "survey_kg") & out["kg_survey"].isna().to_numpy()
            & out["kg_metric"].isna().to_numpy() & np.isfinite(kg_per)
        )
        drop = withhold_mask & (inferred | borrowed)
        served_withheld = int(drop.sum())
        if served_withheld:
            kg_per[drop] = np.nan
            src[drop & inferred] = "none"
            out["kg_per_unit"] = kg_per
            out["KgFactorSource"] = src

    src_final = out["KgFactorSource"].astype(str).to_numpy()
    if not np.array_equal(src_final, kgf["KgFactorSource"].to_numpy()):
        _recount_served_factors(out, src_final)
    out.attrs["kg_factor_sources"] = {
        layer: int((src_final == layer).sum()) for layer in T.FOOD_KG_FACTOR_LAYERS
    }
    out.attrs["kg_factor_derivation_exclusion"] = {
        "policy": policy,
        "exclude_derivation_keys": sorted(excl_keys),
        "withhold_derivation_keys": sorted(withhold_keys),
        "rows_flagged_in_evidence": int(excluded_mask.sum()),
        "priced_purchase_rows_excluded": priced_purchase_excluded,
        "priced_nonpurchase_rows_excluded": priced_nonpurchase_excluded,
        "served_rows_withheld_inferred": served_withheld,
    }
    if "t" in evidence.index.names:
        waves = evidence.index.get_level_values("t")
        priced = T._priced_rows(evidence)
        out.attrs["kg_factor_derivation_exclusion"]["priced_rows_by_wave"] = {
            str(w): int((priced & (waves == w)).sum()) for w in waves.unique()
        }
    return out


def derive_food_quantities_and_prices(
    df: pd.DataFrame,
    kgf: pd.DataFrame,
    *,
    serve_waves: Iterable[str] | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Apply precomputed *kgf* to *df* using the canonical ``food_quantities``
    (``units='kgs'`` carry rule) and ``food_prices`` (``units='kgvalue'``) rules.

    Reuses :func:`transformations._apply_kg_conversion` and groups the
    converted values locally. It does not reproduce the runtime drop ledgers.
    """
    return _group_food(_converted_food(df, kgf, serve_waves))


def _converted_food(df, kgf, serve_waves=None):
    _single_country(df)
    served = _served_slice(T._normalize_columns(df.copy(deep=False)), serve_waves)
    # T consumes the factor Series positionally, even on non-unique indices.
    if served.index.names != kgf.index.names or not served.index.equals(kgf.index):
        raise ValueError("The factor index must match the served reports in order")
    converted = T._apply_kg_conversion(served, kgf["kg_per_unit"])
    if np.isinf(T._as_float(converted["Quantity_kg"])).any():
        raise ValueError("An infinite mass cannot be attributed to a finite change")
    return converted


def _group_food(v):
    """Sum converted or native quantities and take medians of unit values."""
    # food_quantities(units='kgs'): carry rule
    converted = v["Quantity_kg"].notna().to_numpy()
    qty_kg = T._as_float(v["Quantity_kg"])
    qty_native = T._as_float(v["Quantity"])
    qty = np.where(converted, qty_kg, qty_native)

    u_native = v.index.get_level_values("u").astype(str).to_numpy()
    u_new = np.where(converted, "kg", u_native)
    new_levels = [
        u_new if name == "u" else v.index.get_level_values(name).to_numpy()
        for name in v.index.names
    ]
    new_idx = pd.MultiIndex.from_arrays(new_levels, names=v.index.names)
    fq = pd.DataFrame({"Quantity": qty}, index=new_idx).replace(0, np.nan).dropna()
    group_by = [n for n in _FOOD_GROUP if n in fq.index.names]
    if group_by:
        fq = fq.groupby(group_by).sum()

    # food_prices(units='kgvalue'): Expenditure / Quantity_kg, drop 0/inf/NaN, median
    with np.errstate(divide="ignore", invalid="ignore"):
        fp = v.assign(Price=v["Expenditure"] / v["Quantity_kg"])[["Price"]]
    fp = fp.replace([np.inf, -np.inf, 0], np.nan).dropna()
    if group_by:
        fp = fp.groupby(group_by).median()

    return fq, fp


def _capture_warnings(fn, *args, **kwargs):
    """Keep categories and counts. Warning text can contain survey examples."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", T.StatedVsInferredKgWarning)
        result = fn(*args, **kwargs)
    return result, dict(Counter(w.category.__name__ for w in caught))


def _changed_values(left, right):
    """One numeric tolerance for factor parity, transitions and grouped outputs."""
    return ~np.isclose(
        left.to_numpy(dtype=float, na_value=np.nan),
        right.to_numpy(dtype=float, na_value=np.nan),
        rtol=1e-12, atol=1e-15, equal_nan=True,
    )


def _same_factor_column(left, right):
    if pd.api.types.is_numeric_dtype(left) and not pd.api.types.is_bool_dtype(left):
        return not _changed_values(left, right).any()
    return left.equals(right)


def _impact_columns(metric, baseline, excluded):
    """Split the signed change into within-support changes, losses and gains."""
    old, new = np.isfinite(baseline), np.isfinite(excluded)
    matched = np.where(old & new, excluded - baseline, 0.0)
    lost = np.where(old & ~new, -baseline, 0.0)
    gained = np.where(~old & new, excluded, 0.0)
    return {
        f"{metric}_baseline": baseline,
        f"{metric}_excluded": excluded,
        f"delta_{metric}_matched": matched,
        f"delta_{metric}_lost": lost,
        f"delta_{metric}_gained": gained,
        f"delta_{metric}": matched + lost + gained,
    }


def _cell_source(values):
    """A direct weight can occur alongside an inferred factor in one cell."""
    return values.iloc[0] if values.nunique() == 1 else "mixed"


def _cell_value(values):
    return values.iloc[0] if values.nunique(dropna=False) == 1 else np.nan


def _prices_once_per_group(df, prices, before, after, changed):
    """Attribute a grouped median once, only where its transition is unambiguous."""
    group = pd.MultiIndex.from_arrays(
        [df.index.get_level_values(n) for n in prices.index.names], names=prices.index.names
    )
    aligned = prices.reindex(group)
    if not group.is_unique:
        repeated = group.duplicated(keep=False) & group.isin(prices.index)
        visits = pd.DataFrame(
            {"before": before[repeated], "after": after[repeated], "changed": changed[repeated]},
            index=group[repeated],
        )
        if visits.groupby(level=list(prices.index.names)).nunique().gt(1).any().any():
            raise ValueError("Cannot assign a grouped price across different factor transitions")
        aligned.iloc[group.duplicated()] = np.nan
    return T._as_float(aligned["Price_base"]), T._as_float(aligned["Price_excl"])


def _kg_sum_on_kg_rows(fq: pd.DataFrame) -> float:
    if fq.empty or "u" not in (fq.index.names or []):
        return float(fq["Quantity"].sum()) if not fq.empty else 0.0
    u = fq.index.get_level_values("u")
    mask = u == "kg"
    return float(fq.loc[mask, "Quantity"].sum()) if mask.any() else 0.0


def decompose_wave_impact(
    df: pd.DataFrame,
    *,
    target_wave: str = "2018-19",
    exclude_derivation_keys: Iterable[str] | str = (ROUNDED_DERIVATION_KEY,),
    unit_kg: Mapping[str, float] | None = None,
    no_kg: Iterable[tuple[str, str | None]] | None = None,
    top_n: int = 10,
    **kg_factor_kwargs: Any,
) -> dict[str, Any]:
    """Compare baseline pooled ``food_kg_factors`` vs evidence-excluded
    counterfactual on *target_wave* (default ``'2018-19'``).

    Requires both Guinea-Bissau waves and their registered row keys.
    The historical ``exact_single_wave_parity_*`` fields compare to a fit on
    *target_wave* alone (rtol=1e-12, atol=1e-15, matching missing values
    and exact source labels). Fit attributes intentionally differ.

    Kilograms add over reports. Prices are medians over visits. A grouped
    price spanning different source transitions cannot be assigned to a
    unique transition and is refused. All changes are excluded minus baseline.
    The item/unit table marks heterogeneous sources as ``mixed`` and leaves
    non-unique factors blank. The transition table retains each actual source.
    """
    if target_wave not in (_DONOR, _TARGET):
        raise ValueError("The target must be 2018-19 or 2021-22")
    exclude_derivation_keys = _comparison_keys(df, exclude_derivation_keys)
    no_kg = tuple(no_kg) if no_kg is not None else ()
    kgf_base, base_warnings = _capture_warnings(
        food_kg_factors_excluding_derivation_keys,
        df,
        policy="baseline",
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=[target_wave],
        **kg_factor_kwargs,
    )
    kgf_excl, excl_warnings = _capture_warnings(
        food_kg_factors_excluding_derivation_keys,
        df,
        exclude_derivation_keys=exclude_derivation_keys,
        policy="option_a",
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=[target_wave],
        **kg_factor_kwargs,
    )

    target_df = _served_slice(df, [target_wave])
    kgf_single, single_warnings = _capture_warnings(
        T.food_kg_factors, target_df, unit_kg=unit_kg, no_kg=no_kg, **kg_factor_kwargs
    )

    parity_kg = _same_factor_column(kgf_excl["kg_per_unit"], kgf_single["kg_per_unit"])
    parity_src = kgf_excl["KgFactorSource"].equals(kgf_single["KgFactorSource"])
    parity_all_cols = (
        kgf_excl.index.identical(kgf_single.index)
        and kgf_excl.columns.identical(kgf_single.columns)
        and kgf_excl.dtypes.equals(kgf_single.dtypes)
        and all(_same_factor_column(kgf_excl[c], kgf_single[c]) for c in kgf_single)
    )

    v_base = _converted_food(target_df, kgf_base)
    v_excl = _converted_food(target_df, kgf_excl)
    fq_base, fp_base = _group_food(v_base)
    fq_excl, fp_excl = _group_food(v_excl)

    fq_join = fq_base.join(fq_excl, lsuffix="_base", rsuffix="_excl", how="outer")
    fq_changed_rows = int(_changed_values(fq_join["Quantity_base"], fq_join["Quantity_excl"]).sum())
    fp_join = fp_base.join(fp_excl, lsuffix="_base", rsuffix="_excl", how="outer")
    fp_changed_rows = int(_changed_values(fp_join["Price_base"], fp_join["Price_excl"]).sum())

    # Row-level decomposition on target_df
    u = target_df.index.get_level_values("u").astype(str).to_numpy()
    j = target_df.index.get_level_values("j").astype(str).to_numpy()

    fb = kgf_base["kg_per_unit"].to_numpy(dtype=float)
    fe = kgf_excl["kg_per_unit"].to_numpy(dtype=float)
    sb = kgf_base["KgFactorSource"].astype(str).to_numpy()
    se = kgf_excl["KgFactorSource"].astype(str).to_numpy()
    nwb = kgf_base["kg_item_n_waves"].to_numpy(dtype=float)

    factor_changed = _changed_values(kgf_base["kg_per_unit"], kgf_excl["kg_per_unit"])
    kg_b = T._as_float(v_base["Quantity_kg"].replace(0, np.nan))
    kg_e = T._as_float(v_excl["Quantity_kg"].replace(0, np.nan))
    pb, pe = _prices_once_per_group(target_df, fp_join, sb, se, factor_changed)
    impact = {
        **_impact_columns("kg", kg_b, kg_e),
        **_impact_columns("price_sum", pb, pe),
    }
    totals = {col: (col, "sum") for col in impact}

    row_df = pd.DataFrame({
        "j": j,
        "u": u,
        "source_baseline": sb,
        "source_excluded": se,
        "factor_changed": factor_changed,
        "n_waves_baseline": nwb,
        "wave_spread": kgf_base["kg_item_wave_spread"].where(
            (nwb > 1) & np.isin(sb, ("item_unit", "item_unit_tight"))
        ).to_numpy(),
        "nw1": np.isclose(nwb, 1.0),
        "nw2": np.isclose(nwb, 2.0),
        "factor_baseline": fb,
        "factor_excluded": fe,
        **impact,
        "priced": np.isfinite(pb),
    })

    by_cell = row_df.groupby(["j", "u"], observed=True).agg(
        rows=("factor_changed", "size"),
        changed_rows=("factor_changed", "sum"),
        priced_rows=("priced", "sum"),
        source_baseline=("source_baseline", _cell_source),
        source_excluded=("source_excluded", _cell_source),
        n_waves_baseline=("n_waves_baseline", _cell_value),
        factor_baseline=("factor_baseline", _cell_value),
        factor_excluded=("factor_excluded", _cell_value),
        **totals,
    )
    by_cell["abs_delta_kg"] = by_cell["delta_kg"].abs()
    by_cell["abs_delta_price_sum"] = by_cell["delta_price_sum"].abs()

    cell_keys = (
        row_df[["j", "u", "source_baseline", "source_excluded", "factor_changed"]]
        .drop_duplicates()
        .groupby(["source_baseline", "source_excluded", "factor_changed"], observed=True)
        .size()
        .rename("cells")
    )
    rung_transitions = (
        row_df.groupby(
            ["source_baseline", "source_excluded", "factor_changed"], observed=True
        )
        .agg(
            rows=("factor_changed", "size"),
            priced_rows=("priced", "sum"),
            n_waves_baseline_1_rows=("nw1", "sum"),
            n_waves_baseline_2_rows=("nw2", "sum"),
            median_baseline_item_wave_spread=("wave_spread", "median"),
            **totals,
        )
        .join(cell_keys)
    )

    # Spotlight families named in GH #1725 / Guinea-Bissau CONTENTS.org
    sillure_cells = by_cell.loc[
        by_cell.index.get_level_values("j").str.contains("Sillure", case=False, na=False)
    ]
    monte_changed = by_cell.loc[
        by_cell.index.get_level_values("u").str.contains("Monte", case=False, na=False)
        & (by_cell["changed_rows"] > 0)
    ]
    litro_cells = by_cell.loc[by_cell.index.get_level_values("u") == "Litro"]

    all_u = df.index.get_level_values("u").astype(str)
    all_t = df.index.get_level_values("t").astype(str)
    saco_25_by_wave = (
        pd.Series(all_t[all_u.str.lower() == "saco (25 kg)"]).value_counts().to_dict()
    )
    inteiro_by_wave = (
        pd.Series(all_t[all_u.str.contains("Inteiro", case=False, na=False)])
        .value_counts()
        .to_dict()
    )

    fq_base_kg = _kg_sum_on_kg_rows(fq_base)
    fq_excl_kg = _kg_sum_on_kg_rows(fq_excl)
    fp_base_sum = float(fp_base["Price"].sum()) if not fp_base.empty else 0.0
    fp_excl_sum = float(fp_excl["Price"].sum()) if not fp_excl.empty else 0.0

    summary = {
        "target_wave": target_wave,
        "input_rows": int(len(target_df)),
        "factor_changed_rows": int(factor_changed.sum()),
        "rung_changed_rows": int((sb != se).sum()),
        "fq_baseline_rows": int(len(fq_base)),
        "fq_excluded_rows": int(len(fq_excl)),
        "fq_changed_rows": fq_changed_rows,
        "fq_baseline_kg_rows": int((fq_base.index.get_level_values("u") == "kg").sum())
        if not fq_base.empty
        else 0,
        "fq_excluded_kg_rows": int((fq_excl.index.get_level_values("u") == "kg").sum())
        if not fq_excl.empty
        else 0,
        "fq_baseline_total_kg": fq_base_kg,
        "fq_excluded_total_kg": fq_excl_kg,
        "fq_delta_kg_excl_minus_base": fq_excl_kg - fq_base_kg,
        "fq_pct_kg_base_over_excl": (
            100.0 * (fq_base_kg - fq_excl_kg) / fq_excl_kg if fq_excl_kg else np.nan
        ),
        "fp_baseline_rows": int(len(fp_base)),
        "fp_excluded_rows": int(len(fp_excl)),
        "fp_changed_rows": fp_changed_rows,
        "fp_baseline_price_sum": fp_base_sum,
        "fp_excluded_price_sum": fp_excl_sum,
        "fp_delta_price_sum_excl_minus_base": fp_excl_sum - fp_base_sum,
        "fp_pct_price_base_over_excl": (
            100.0 * (fp_base_sum - fp_excl_sum) / fp_excl_sum if fp_excl_sum else np.nan
        ),
        "kg_factor_sources_baseline": dict(kgf_base.attrs["kg_factor_sources"]),
        "kg_factor_sources_excluded": dict(kgf_excl.attrs["kg_factor_sources"]),
        "kg_factor_wave_spread_baseline": dict(kgf_base.attrs["kg_factor_wave_spread"]),
        "kg_factor_wave_spread_excluded": dict(kgf_excl.attrs["kg_factor_wave_spread"]),
        "kg_factor_size_pool_baseline": dict(kgf_base.attrs["kg_factor_size_pool"]),
        "kg_factor_size_pool_excluded": dict(kgf_excl.attrs["kg_factor_size_pool"]),
        "kg_factor_evidence_baseline": dict(kgf_base.attrs["kg_factor_evidence"]),
        "kg_factor_evidence_excluded": dict(
            kgf_excl.attrs.get("kg_factor_before_serving_policy", kgf_excl.attrs)["kg_factor_evidence"]
        ),
        "kg_factor_derivation_exclusion": dict(
            kgf_excl.attrs["kg_factor_derivation_exclusion"]
        ),
        "stated_vs_inferred_warnings_baseline": base_warnings.get("StatedVsInferredKgWarning", 0),
        "stated_vs_inferred_warnings_excluded": excl_warnings.get("StatedVsInferredKgWarning", 0),
        "warning_counts": {
            "baseline": base_warnings, "excluded": excl_warnings, "single": single_warnings,
        },
        "exact_single_wave_parity_kg_per_unit": parity_kg,
        "exact_single_wave_parity_source": parity_src,
        "exact_single_wave_parity_all_columns": parity_all_cols,
    }

    spotlight = {
        "sillure_fume": {
            "cells": int(len(sillure_cells)),
            "rows": int(sillure_cells["rows"].sum()),
            "priced_rows": int(sillure_cells["priced_rows"].sum()),
            "delta_kg": float(sillure_cells["delta_kg"].sum()),
            "delta_price_sum": float(sillure_cells["delta_price_sum"].sum()),
            "share_of_total_price_delta_pct": (
                100.0
                * float(sillure_cells["delta_price_sum"].sum())
                / (fp_excl_sum - fp_base_sum)
                if fp_excl_sum != fp_base_sum
                else np.nan
            ),
        },
        "monte_sizes_changed": {
            "cells": int(len(monte_changed)),
            "rows": int(monte_changed["rows"].sum()),
            "priced_rows": int(monte_changed["priced_rows"].sum()),
            "delta_kg": float(monte_changed["delta_kg"].sum()),
            "delta_price_sum": float(monte_changed["delta_price_sum"].sum()),
        },
        "litro": {
            "cells": int(len(litro_cells)),
            "rows": int(litro_cells["rows"].sum()),
            "changed_rows": int(litro_cells["changed_rows"].sum()),
            "priced_rows": int(litro_cells["priced_rows"].sum()),
            "in_known_metric": "litro" in T.KNOWN_METRIC,
            "delta_kg": float(litro_cells["delta_kg"].sum()),
            "delta_price_sum": float(litro_cells["delta_price_sum"].sum()),
        },
        "saco_25_kg_rows_by_wave": {str(k): int(v) for k, v in saco_25_by_wave.items()},
        "inteiro_rows_by_wave": {str(k): int(v) for k, v in inteiro_by_wave.items()},
    }

    return {
        "summary": summary,
        "rung_transitions": rung_transitions,
        "by_item_unit": by_cell,
        "top_kg_cells": by_cell.sort_values("abs_delta_kg", ascending=False).head(top_n),
        "top_price_cells": by_cell.sort_values("abs_delta_price_sum", ascending=False).head(
            top_n
        ),
        "spotlight": spotlight,
    }


def compare_serving_options(
    df: pd.DataFrame,
    *,
    target_wave: str = "2021-22",
    donor_wave: str = "2018-19",
    exclude_derivation_keys: Iterable[str] | str = (ROUNDED_DERIVATION_KEY,),
    unit_kg: Mapping[str, float] | None = None,
    no_kg: Iterable[tuple[str, str | None]] | None = None,
    **kg_factor_kwargs: Any,
) -> dict[str, Any]:
    """Compare Baseline, Option A, and Option B on *target_wave* (default ``'2021-22'``).

    - **Baseline**: pooled multi-wave evidence served to *target_wave*.
    - **Option A**: *exclude_derivation_keys* excluded from estimation evidence,
      still serving clean donor factors (from *donor_wave*) to *target_wave*.
    - **Option B**: *exclude_derivation_keys* excluded from estimation evidence
      AND inferred rungs withheld on rows carrying *exclude_derivation_keys*,
      serving only direct ``survey_kg`` / ``metric`` on those rows.

    This comparison has one fixed donor and target. Priced counts refer to
    eligible input reports before estimator thresholds. The dropped-unit
    table covers every A ``none`` row, with separate counts for newly lost
    conversions. An item is lost only if the baseline converted it.
    """
    if (donor_wave, target_wave) != (_DONOR, _TARGET):
        raise ValueError("Only 2018-19 as donor for 2021-22 is supported")
    if "withhold_derivation_keys" in kg_factor_kwargs:
        raise ValueError("This comparison withholds on the excluded keys")
    exclude_derivation_keys = _comparison_keys(df, exclude_derivation_keys)
    no_kg = tuple(no_kg) if no_kg is not None else ()
    target_df = _served_slice(df, [target_wave])
    donor_df = _served_slice(df, [donor_wave])

    rounded_mask = derivation_key_mask(target_df, ROUNDED_DERIVATION_KEY)
    withheld_mask = derivation_key_mask(target_df, (ZERO_WITHHELD_DERIVATION_KEY,))
    q = T._as_float(target_df["Quantity"])
    pos_mask = np.isfinite(q) & (q > 0)
    j_target = target_df.index.get_level_values("j").astype(str).to_numpy()
    u_target = target_df.index.get_level_values("u").astype(str).to_numpy()
    total_pos_items = int(len(set(j_target[pos_mask]))) if pos_mask.any() else 0

    kgfs: dict[str, pd.DataFrame] = {}
    fqs: dict[str, pd.DataFrame] = {}
    fps: dict[str, pd.DataFrame] = {}
    masses = {}
    warning_counts = {}
    for pol in SERVE_POLICIES:
        kgfs[pol], warning_counts[pol] = _capture_warnings(
            food_kg_factors_excluding_derivation_keys,
            df,
            exclude_derivation_keys=exclude_derivation_keys,
            policy=pol,
            unit_kg=unit_kg,
            no_kg=no_kg,
            serve_waves=[target_wave],
            **kg_factor_kwargs,
        )
        converted = _converted_food(target_df, kgfs[pol])
        masses[pol] = T._as_float(converted["Quantity_kg"])
        fqs[pol], fps[pol] = _group_food(converted)

    base_total_kg = _kg_sum_on_kg_rows(fqs["baseline"])
    base_fp_rows = int(len(fps["baseline"]))

    # Also compute Option B when withholding inferred factors on ALL target_wave
    # rows (rounded + zero-withheld) for completeness of the kg_factor_sources
    # partition; food_quantities and food_prices are identical because zero-withheld
    # rows have Quantity = NA and Expenditure = NA.
    kgf_optb_all, warning_counts["option_b_all"] = _capture_warnings(
        food_kg_factors_excluding_derivation_keys,
        df,
        exclude_derivation_keys=exclude_derivation_keys,
        policy="option_b",
        withhold_derivation_keys=exclude_derivation_keys | {ZERO_WITHHELD_DERIVATION_KEY},
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=[target_wave],
        **kg_factor_kwargs,
    )

    coverage = {
        pol: pos_mask & np.isfinite(kg) & (kg > 0) for pol, kg in masses.items()
    }
    records = []
    for pol in SERVE_POLICIES:
        kgf = kgfs[pol]
        fq = fqs[pol]
        fp = fps[pol]
        src = kgf["KgFactorSource"].astype(str).to_numpy()
        pos_converted = coverage[pol]

        fq_kg = _kg_sum_on_kg_rows(fq)
        fq_kg_rows = (
            int((fq.index.get_level_values("u") == "kg").sum()) if not fq.empty else 0
        )
        fq_native_rows = int(len(fq) - fq_kg_rows)

        p_vals = fp["Price"].to_numpy(dtype=float) if not fp.empty else np.array([], dtype=float)
        row_rec = {
            "policy": pol,
            "total_rows": int(len(target_df)),
            "rounded_key_rows": int(rounded_mask.sum()),
            "withheld_key_rows": int(withheld_mask.sum()),
            "positive_qty_rows": int(pos_mask.sum()),
            **{f"all_{k}_rows": n for k, n in kgf.attrs["kg_factor_sources"].items()},
            **{
                f"pos_{k}_rows": int((pos_mask & (src == k)).sum())
                for k in T.FOOD_KG_FACTOR_LAYERS
            },
            "pos_converted_rows": int(pos_converted.sum()),
            "pos_row_kg_coverage_pct": (
                100.0 * int(pos_converted.sum()) / int(pos_mask.sum())
                if pos_mask.any()
                else np.nan
            ),
            "distinct_items_converted": int(len(set(j_target[pos_converted]))),
            "distinct_items_total": total_pos_items,
            "fq_rows": int(len(fq)),
            "fq_kg_rows": fq_kg_rows,
            "fq_native_carry_rows": fq_native_rows,
            "fq_total_kg": fq_kg,
            "fq_kg_share_of_baseline_pct": (
                100.0 * fq_kg / base_total_kg if base_total_kg else np.nan
            ),
            "fp_rows": int(len(fp)),
            "fp_row_share_of_baseline_pct": (
                100.0 * len(fp) / base_fp_rows if base_fp_rows else np.nan
            ),
            "fp_price_sum": float(p_vals.sum()) if len(p_vals) else 0.0,
            "fp_price_median": float(np.median(p_vals)) if len(p_vals) else np.nan,
            "fp_price_p25": float(np.percentile(p_vals, 25)) if len(p_vals) else np.nan,
            "fp_price_p75": float(np.percentile(p_vals, 75)) if len(p_vals) else np.nan,
            "fp_price_p90": float(np.percentile(p_vals, 90)) if len(p_vals) else np.nan,
            "fp_price_p99": float(np.percentile(p_vals, 99)) if len(p_vals) else np.nan,
            "stated_vs_inferred_warnings": warning_counts[pol].get("StatedVsInferredKgWarning", 0),
        }
        records.append(row_rec)

    policy_comparison = pd.DataFrame(records).set_index("policy")

    # Baseline -> Option A rung transition crosstab on target_wave
    src_base = kgfs["baseline"]["KgFactorSource"].astype(str).to_numpy()
    src_optA = kgfs["option_a"]["KgFactorSource"].astype(str).to_numpy()
    option_a_rung_transitions_all = pd.crosstab(
        pd.Series(src_base, name="baseline"),
        pd.Series(src_optA, name="option_a"),
    )
    option_a_rung_transitions_pos = pd.crosstab(
        pd.Series(src_base[pos_mask], name="baseline"),
        pd.Series(src_optA[pos_mask], name="option_a"),
    )

    # Breakdown of target_wave-only (j, u) cells vs shared with donor_wave
    donor_units = T._normalise_join_key(donor_df.index.get_level_values("u"))
    donor_cells = set(zip(T._normalise_join_key(donor_df.index.get_level_values("j")), donor_units))
    target_units = T._normalise_join_key(u_target)
    target_cells_norm = zip(T._normalise_join_key(j_target), target_units)
    in_donor_cell = np.array([cell in donor_cells for cell in target_cells_norm], dtype=bool)
    cell_frame = pd.DataFrame({
        "j": j_target,
        "u": u_target,
        "in_donor_cell": in_donor_cell,
        "pos": pos_mask,
        "withheld": withheld_mask,
        "in_donor_wave": pd.Index(target_units).isin(donor_units),
        "had_conversion": coverage["baseline"],
        "src_base": src_base,
        "src_optA": src_optA,
        "kg_optA": masses["option_a"],
    })

    only_target_cells_df = (
        cell_frame[~cell_frame["in_donor_cell"]]
        .groupby(["j", "u"], observed=True)
        .agg(
            rows=("pos", "size"),
            positive_rows=("pos", "sum"),
            src_base=("src_base", _cell_source),
            src_optA=("src_optA", _cell_source),
        )
    )
    target_only_cell_transitions = pd.crosstab(
        only_target_cells_df["src_base"], only_target_cells_df["src_optA"]
    )
    target_only_row_transitions = pd.crosstab(
        cell_frame.loc[~cell_frame["in_donor_cell"], "src_base"],
        cell_frame.loc[~cell_frame["in_donor_cell"], "src_optA"],
    )

    dropped_units = (
        cell_frame[cell_frame["src_optA"] == "none"]
        .groupby("u", observed=True)
        .agg(
            rows=("pos", "size"),
            positive_rows=("pos", "sum"),
            withheld_rows=("withheld", "sum"),
            in_donor_wave=("in_donor_wave", "first"),
            newly_unconverted_positive_rows=("had_conversion", "sum"),
            distinct_items=("j", "nunique"),
        )
        .sort_values("rows", ascending=False)
    )

    lost_items_list = set(j_target[coverage["baseline"]]) - set(j_target[coverage["option_a"]])
    lost_items = (
        cell_frame[cell_frame["pos"] & cell_frame["j"].isin(lost_items_list)]
        .groupby("j", observed=True)
        .agg(
            positive_rows=("pos", "sum"),
            distinct_units=("u", "nunique"),
            units=("u", lambda s: ", ".join(sorted(set(s)))),
        )
        .sort_values("positive_rows", ascending=False)
    )

    metric_units = (
        cell_frame[cell_frame["src_optA"] == "metric"]
        .groupby("u", observed=True)
        .agg(
            rows=("pos", "size"),
            positive_rows=("pos", "sum"),
            withheld_rows=("withheld", "sum"),
            total_kg=("kg_optA", "sum"),
        )
        .sort_values("rows", ascending=False)
    )

    return {
        "policy_comparison": policy_comparison,
        "priced_evidence_by_wave": {
            pol: factors.attrs["kg_factor_derivation_exclusion"]["priced_rows_by_wave"]
            for pol, factors in kgfs.items()
        },
        "warning_counts": warning_counts,
        "option_b_withhold_all_wave_sources": dict(
            kgf_optb_all.attrs["kg_factor_sources"]
        ),
        "option_a_rung_transitions_all": option_a_rung_transitions_all,
        "option_a_rung_transitions_pos": option_a_rung_transitions_pos,
        "target_only_distinct_cells": int(len(only_target_cells_df)),
        "target_total_distinct_cells": int(
            cell_frame[["j", "u"]].drop_duplicates().shape[0]
        ),
        "target_only_cell_transitions": target_only_cell_transitions,
        "target_only_row_transitions": target_only_row_transitions,
        "option_a_dropped_units": dropped_units,
        "option_a_lost_items": lost_items,
        "metric_units": metric_units,
    }


def audit_guinea_bissau_rounded_kg_evidence(
    country=None,
    *,
    fa: pd.DataFrame | None = None,
    unit_kg: Mapping[str, float] | None = None,
    no_kg: Iterable[tuple[str, str | None]] | None = None,
    top_n: int = 10,
) -> dict[str, Any]:
    """Run the GH #1725 audit with the country's declarations even for a supplied frame.

    Explicit empty declarations override the country defaults. With ``fa=``,
    the caller is responsible for any warnings from loading acquisitions.
    """
    if country is None:
        from .country import Country

        country = Country("Guinea-Bissau", preload_panel_ids=False)
    if country.name != "Guinea-Bissau":
        raise ValueError("The #1725 audit requires Guinea-Bissau declarations")
    load_warnings = {}
    if fa is None:
        fa, load_warnings = _capture_warnings(country.food_acquired)
    if unit_kg is None:
        unit_kg = country._unit_kg_factors()
    if no_kg is None:
        no_kg = country._no_kg_factor_cells()
    no_kg = tuple(no_kg) if no_kg is not None else ()

    wave_2018_19 = decompose_wave_impact(
        fa,
        target_wave="2018-19",
        exclude_derivation_keys=(ROUNDED_DERIVATION_KEY,),
        unit_kg=unit_kg,
        no_kg=no_kg,
        top_n=top_n,
    )
    wave_2021_22 = compare_serving_options(
        fa,
        target_wave="2021-22",
        donor_wave="2018-19",
        exclude_derivation_keys=(ROUNDED_DERIVATION_KEY,),
        unit_kg=unit_kg,
        no_kg=no_kg,
    )
    return {
        "load_warning_counts": load_warnings,
        "wave_2018_19": wave_2018_19,
        "wave_2021_22": wave_2021_22,
    }

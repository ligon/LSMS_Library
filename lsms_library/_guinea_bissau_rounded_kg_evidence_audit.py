"""Read-only counterfactual audit for GH #1725: scoping Guinea-Bissau 2021-22
rounded-key rows out of ``food_kg_factors`` estimation evidence.

This module is intentionally **unimported** by runtime builders (``country.py``,
``transformations.py``, ``_build_registry.py``, country modules, and wave
scripts) so that running pre-ruling counterfactuals moves **zero** cache hashes
and leaves every served ``food_acquired`` / ``food_quantities`` / ``food_prices``
output on ``development`` unchanged until a maintainer ruling and bundled
``transformations.py`` re-warm land.

Background (GH #1725, #1697, #1487, #1509)
------------------------------------------
- ``Guinea-Bissau`` ``2021-22`` ``food_acquired`` stamps ``Derivation`` key
  :data:`ROUNDED_DERIVATION_KEY` on every positive-quantity row (129,384 rows;
  released ``s07b`` quantities were rounded to even integers upstream) and
  :data:`ZERO_WITHHELD_DERIVATION_KEY` on the 3,945 consumed rows rounded to
  zero (served with ``Quantity = NA`` and ``Expenditure = NA``).
- Because :func:`lsms_library.transformations.food_kg_factors` pools priced
  purchase rows across all waves of a country (GH #1487, #1509), the rounded
  ``2021-22`` rows enter the price-ratio evidence pool and alter ``2018-19``'s
  inferred ``kg_per_unit`` factors at read time.
- GH #1725 also poses an open maintainer question for ``2021-22`` itself once
  rounded-key rows are excluded from the estimation pool:

  - **Baseline** (current ``development``): ``2018-19 + 2021-22`` pooled
    evidence served to both waves.
  - **Option A** (``2018-19``-only evidence, still serving inferred donor
    factors to ``2021-22``): excludes flagged rows from estimation evidence
    while letting ``2021-22`` read clean ``2018-19`` donor factors on shared
    cells/units and fall cleanly to native carry (``none``) on ``2021-22``-only
    units.
  - **Option B** (``2018-19``-only evidence AND withholding inferred factors on
    flagged ``2021-22`` rows): serves only direct ``survey_kg`` / ``metric``
    factors (e.g. ``Kg``, ``Saco (25 Kg)``) on flagged rows and drops all
    price-inferred rungs on those rows to ``none``.
"""

from __future__ import annotations

import re
import warnings
from collections.abc import Iterable, Mapping
from typing import Any

import numpy as np
import pandas as pd

from . import transformations as T
from .derivations import MULTI_SEP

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

#: Serving policies compared in this pre-ruling counterfactual audit.
SERVE_POLICIES = ("baseline", "option_a", "option_b")

#: Price-inferred kg factor rungs (all rungs below ``survey_kg`` and ``metric``).
INFERRED_KG_RUNGS = frozenset({
    "item_unit",
    "item_unit_tight",
    "item_unit_nonpurchase",
    "unit",
    "unit_nonpurchase",
})

#: Token split pattern: canonical ``+`` (``derivations.MULTI_SEP``) plus
#: defensive support for ``|``, ``;``, and ``,`` composite Derivation strings.
_DERIVATION_TOKEN_SPLIT = re.compile(
    rf"[{re.escape(MULTI_SEP)}|;,]"
)


def parse_derivation_tokens(value: object) -> tuple[str, ...]:
    """Split a ``Derivation`` cell into stripped non-empty key tokens.

    Handles canonical ``+``-joined keys (``lsms_library.derivations.MULTI_SEP``)
    as well as pipe (``|``), semicolon (``;``), and comma (``,``) delimited
    composite strings without substring false positives.
    """
    if value is None:
        return ()
    if not isinstance(value, str):
        if pd.isna(value):
            return ()
        value = str(value)
    if not value.strip():
        return ()
    return tuple(tok.strip() for tok in _DERIVATION_TOKEN_SPLIT.split(value) if tok.strip())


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
        ``policy == 'baseline'``.
    policy : {'baseline', 'option_a', 'option_b'}, default 'option_a'
        - ``'baseline'``: delegates directly to :func:`transformations.food_kg_factors`.
        - ``'option_a'``: blanks ``Expenditure`` (and ``Quantity_kg`` in the
          evidence copy) on flagged rows so they do not vote in price-ratio
          estimation, while still serving clean donor factors to every row.
        - ``'option_b'``: same evidence exclusion as ``'option_a'``, plus
          withholds all price-inferred rungs (:data:`INFERRED_KG_RUNGS`) on rows
          carrying *withhold_derivation_keys* (defaulting to
          *exclude_derivation_keys*), leaving only direct ``survey_kg`` and
          ``metric`` factors on those rows.
    withhold_derivation_keys : iterable of str or str, optional
        Override which flagged rows have inferred rungs withheld under
        ``policy == 'option_b'``. Defaults to *exclude_derivation_keys*.

    When a row changes source, ``attrs["kg_factor_before_serving_policy"]``
    records the original fit including its fallback and refusal diagnostics.
    Top-level source counts, wave spread and size pooling describe the final rows.
    """
    if policy not in SERVE_POLICIES:
        raise ValueError(f"Unknown policy {policy!r}; expected one of {SERVE_POLICIES}")

    # Both the estimator and the serving overlay need the same selection.
    if serve_waves is not None:
        serve_waves = tuple(serve_waves)
    excl_keys = _normalize_key_set(exclude_derivation_keys)
    withhold_keys = (
        _normalize_key_set(withhold_derivation_keys)
        if withhold_derivation_keys is not None
        else excl_keys
    )

    if policy == "baseline" or not (excl_keys or (policy == "option_b" and withhold_keys)):
        out = T.food_kg_factors(
            df,
            volume_as_mass=volume_as_mass,
            item_col=item_col,
            unit_kg=unit_kg,
            no_kg=no_kg,
            serve_waves=serve_waves,
            **kg_factor_kwargs,
        )
        out = out.copy()
        out.attrs = dict(out.attrs)
        out.attrs["kg_factor_derivation_exclusion"] = {
            "policy": policy,
            "exclude_derivation_keys": sorted(excl_keys) if policy != "baseline" else [],
            "withhold_derivation_keys": [],
            "rows_flagged_in_evidence": 0,
            "priced_purchase_rows_excluded": 0,
            "priced_nonpurchase_rows_excluded": 0,
            "served_rows_withheld_inferred": 0,
        }
        return out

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
    evidence = df.copy()
    if "Expenditure" in evidence.columns and excluded_mask.any():
        evidence["Expenditure"] = evidence["Expenditure"].mask(excluded_mask)
    if "Quantity_kg" in evidence.columns and excluded_mask.any():
        evidence["Quantity_kg"] = evidence["Quantity_kg"].mask(excluded_mask)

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
        qkg_orig = pd.to_numeric(served_df["Quantity_kg"], errors="coerce").to_numpy(dtype=float)
        qty_orig = pd.to_numeric(served_df["Quantity"], errors="coerce").to_numpy(dtype=float)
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
    if policy == "option_b" and withhold_keys:
        withhold_mask = derivation_key_mask(served_df, withhold_keys)
        src = out["KgFactorSource"].astype(object).to_numpy(copy=True)
        kg_per = out["kg_per_unit"].to_numpy(dtype=float, copy=True)
        drop = withhold_mask & np.isin(src, tuple(INFERRED_KG_RUNGS))
        served_withheld = int(drop.sum())
        if served_withheld:
            kg_per[drop] = np.nan
            src[drop] = "none"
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
        "withhold_derivation_keys": sorted(withhold_keys) if policy == "option_b" else [],
        "rows_flagged_in_evidence": int(excluded_mask.sum()),
        "priced_purchase_rows_excluded": priced_purchase_excluded,
        "priced_nonpurchase_rows_excluded": priced_nonpurchase_excluded,
        "served_rows_withheld_inferred": served_withheld,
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
    served_df = _served_slice(T._normalize_columns(df), serve_waves)
    if len(served_df) != len(kgf):
        raise ValueError(
            f"Served frame length ({len(served_df)}) does not match kgf length ({len(kgf)})"
        )
    v = T._apply_kg_conversion(served_df, kgf["kg_per_unit"])

    # food_quantities(units='kgs'): carry rule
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
    new_idx = pd.MultiIndex.from_arrays(new_levels, names=v.index.names)
    fq = pd.DataFrame({"Quantity": qty}, index=new_idx).replace(0, np.nan).dropna()
    group_by = [n for n in ("t", "i", "j", "u", "s") if n in fq.index.names]
    if group_by:
        fq = fq.groupby(group_by).sum()

    # food_prices(units='kgvalue'): Expenditure / Quantity_kg, drop 0/inf/NaN, median
    with np.errstate(divide="ignore", invalid="ignore"):
        fp = v.assign(Price=v["Expenditure"] / v["Quantity_kg"])[["Price"]]
    fp = fp.replace([np.inf, -np.inf, 0], np.nan).dropna()
    group_by_p = [n for n in ("t", "i", "j", "u", "s") if n in fp.index.names]
    if group_by_p:
        fp = fp.groupby(group_by_p).median()

    return fq, fp


def _capture_kg_factors_with_warnings(fn, *args, **kwargs):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = fn(*args, **kwargs)
    stated_warnings = [
        str(w.message)
        for w in caught
        if issubclass(w.category, T.StatedVsInferredKgWarning)
    ]
    return result, stated_warnings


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

    Also checks exact parity against estimating on *target_wave* alone.
    """
    kgf_base, base_stated_warns = _capture_kg_factors_with_warnings(
        food_kg_factors_excluding_derivation_keys,
        df,
        policy="baseline",
        unit_kg=unit_kg,
        no_kg=no_kg,
        serve_waves=[target_wave],
        **kg_factor_kwargs,
    )
    kgf_excl, excl_stated_warns = _capture_kg_factors_with_warnings(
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
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kgf_single = T.food_kg_factors(
            target_df,
            unit_kg=unit_kg,
            no_kg=no_kg,
            **kg_factor_kwargs,
        )

    parity_kg = bool(
        np.allclose(
            kgf_excl["kg_per_unit"].to_numpy(dtype=float),
            kgf_single["kg_per_unit"].to_numpy(dtype=float),
            rtol=1e-12,
            atol=1e-15,
            equal_nan=True,
        )
    )
    parity_src = bool(
        (
            kgf_excl["KgFactorSource"].astype(str).to_numpy()
            == kgf_single["KgFactorSource"].astype(str).to_numpy()
        ).all()
    )
    parity_all_cols = True
    for col in kgf_single.columns:
        a, b = kgf_excl[col], kgf_single[col]
        if pd.api.types.is_numeric_dtype(a) and not pd.api.types.is_bool_dtype(a):
            if not np.allclose(
                a.to_numpy(dtype=float),
                b.to_numpy(dtype=float),
                rtol=1e-12,
                atol=1e-15,
                equal_nan=True,
            ):
                parity_all_cols = False
                break
        elif not (a.to_numpy() == b.to_numpy()).all():
            parity_all_cols = False
            break

    fq_base, fp_base = derive_food_quantities_and_prices(
        df, kgf_base, serve_waves=[target_wave]
    )
    fq_excl, fp_excl = derive_food_quantities_and_prices(
        df, kgf_excl, serve_waves=[target_wave]
    )

    fq_join = fq_base.join(fq_excl, lsuffix="_base", rsuffix="_excl", how="outer")
    fq_changed_rows = int(
        (
            ~np.isclose(
                fq_join["Quantity_base"].to_numpy(dtype=float),
                fq_join["Quantity_excl"].to_numpy(dtype=float),
                rtol=1e-12,
                atol=1e-15,
                equal_nan=True,
            )
        ).sum()
    )
    fp_join = fp_base.join(fp_excl, lsuffix="_base", rsuffix="_excl", how="outer")
    fp_changed_rows = int(
        (
            ~np.isclose(
                fp_join["Price_base"].to_numpy(dtype=float),
                fp_join["Price_excl"].to_numpy(dtype=float),
                rtol=1e-12,
                atol=1e-15,
                equal_nan=True,
            )
        ).sum()
    )

    # Row-level decomposition on target_df
    q = pd.to_numeric(target_df["Quantity"], errors="coerce").to_numpy(dtype=float)
    e = pd.to_numeric(target_df["Expenditure"], errors="coerce").to_numpy(dtype=float)
    u = target_df.index.get_level_values("u").astype(str).to_numpy()
    j = target_df.index.get_level_values("j").astype(str).to_numpy()

    fb = kgf_base["kg_per_unit"].to_numpy(dtype=float)
    fe = kgf_excl["kg_per_unit"].to_numpy(dtype=float)
    sb = kgf_base["KgFactorSource"].astype(str).to_numpy()
    se = kgf_excl["KgFactorSource"].astype(str).to_numpy()
    nwb = kgf_base["kg_item_n_waves"].to_numpy(dtype=float)

    factor_changed = ~np.isclose(fb, fe, rtol=1e-12, atol=1e-15, equal_nan=True)
    kg_b = np.where(np.isfinite(fb) & np.isfinite(q), q * fb, np.nan)
    kg_e = np.where(np.isfinite(fe) & np.isfinite(q), q * fe, np.nan)
    dkg = np.where(np.isfinite(kg_b) & np.isfinite(kg_e), kg_e - kg_b, 0.0)

    with np.errstate(divide="ignore", invalid="ignore"):
        pb = np.where((e > 0) & (kg_b > 0), e / kg_b, np.nan)
        pe = np.where((e > 0) & (kg_e > 0), e / kg_e, np.nan)
    dp = np.where(np.isfinite(pb) & np.isfinite(pe), pe - pb, 0.0)

    row_df = pd.DataFrame({
        "j": j,
        "u": u,
        "source_baseline": sb,
        "source_excluded": se,
        "factor_changed": factor_changed,
        "n_waves_baseline": nwb,
        "nw1": np.isclose(nwb, 1.0),
        "nw2": np.isclose(nwb, 2.0),
        "factor_baseline": fb,
        "factor_excluded": fe,
        "kg_baseline": kg_b,
        "kg_excluded": kg_e,
        "delta_kg": dkg,
        "price_baseline": pb,
        "price_excluded": pe,
        "delta_price": dp,
        "priced": np.isfinite(pb),
    })

    by_cell = row_df.groupby(["j", "u"], observed=True).agg(
        rows=("factor_changed", "size"),
        changed_rows=("factor_changed", "sum"),
        priced_rows=("priced", "sum"),
        source_baseline=("source_baseline", "first"),
        source_excluded=("source_excluded", "first"),
        n_waves_baseline=("n_waves_baseline", "first"),
        factor_baseline=("factor_baseline", "first"),
        factor_excluded=("factor_excluded", "first"),
        kg_baseline=("kg_baseline", "sum"),
        kg_excluded=("kg_excluded", "sum"),
        delta_kg=("delta_kg", "sum"),
        price_sum_baseline=("price_baseline", "sum"),
        price_sum_excluded=("price_excluded", "sum"),
        delta_price_sum=("delta_price", "sum"),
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
            kg_baseline=("kg_baseline", "sum"),
            kg_excluded=("kg_excluded", "sum"),
            delta_kg=("delta_kg", "sum"),
            price_sum_baseline=("price_baseline", "sum"),
            price_sum_excluded=("price_excluded", "sum"),
            delta_price_sum=("delta_price", "sum"),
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
        "stated_vs_inferred_warnings_baseline": len(base_stated_warns),
        "stated_vs_inferred_warnings_excluded": len(excl_stated_warns),
        "stated_vs_inferred_warning_messages_baseline": base_stated_warns,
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
    """
    target_df = _served_slice(df, [target_wave])
    donor_df = _served_slice(df, [donor_wave])

    rounded_mask = derivation_key_mask(target_df, exclude_derivation_keys)
    withheld_mask = derivation_key_mask(target_df, (ZERO_WITHHELD_DERIVATION_KEY,))
    q = pd.to_numeric(target_df["Quantity"], errors="coerce").to_numpy(dtype=float)
    pos_mask = np.isfinite(q) & (q > 0)
    j_target = target_df.index.get_level_values("j").astype(str).to_numpy()
    u_target = target_df.index.get_level_values("u").astype(str).to_numpy()
    total_pos_items = int(len(set(j_target[pos_mask]))) if pos_mask.any() else 0

    kgfs: dict[str, pd.DataFrame] = {}
    fqs: dict[str, pd.DataFrame] = {}
    fps: dict[str, pd.DataFrame] = {}
    stated_warns: dict[str, list[str]] = {}
    for pol in SERVE_POLICIES:
        kgfs[pol], stated_warns[pol] = _capture_kg_factors_with_warnings(
            food_kg_factors_excluding_derivation_keys,
            df,
            exclude_derivation_keys=exclude_derivation_keys,
            policy=pol,
            unit_kg=unit_kg,
            no_kg=no_kg,
            serve_waves=[target_wave],
            **kg_factor_kwargs,
        )
        fqs[pol], fps[pol] = derive_food_quantities_and_prices(
            df, kgfs[pol], serve_waves=[target_wave]
        )

    base_total_kg = _kg_sum_on_kg_rows(fqs["baseline"])
    base_fp_rows = int(len(fps["baseline"]))

    # Also compute Option B when withholding inferred factors on ALL target_wave
    # rows (rounded + zero-withheld) for completeness of the kg_factor_sources
    # partition; food_quantities and food_prices are identical because zero-withheld
    # rows have Quantity = NA and Expenditure = NA.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        kgf_optb_all = food_kg_factors_excluding_derivation_keys(
            df,
            exclude_derivation_keys=exclude_derivation_keys,
            policy="option_b",
            withhold_derivation_keys=(
                tuple(_normalize_key_set(exclude_derivation_keys))
                + (ZERO_WITHHELD_DERIVATION_KEY,)
            ),
            unit_kg=unit_kg,
            no_kg=no_kg,
            serve_waves=[target_wave],
            **kg_factor_kwargs,
        )

    records = []
    for pol in SERVE_POLICIES:
        kgf = kgfs[pol]
        fq = fqs[pol]
        fp = fps[pol]
        src = kgf["KgFactorSource"].astype(str).to_numpy()
        has_factor = kgf["kg_per_unit"].notna().to_numpy()
        pos_converted = pos_mask & has_factor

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
            "all_metric_rows": int((src == "metric").sum()),
            "all_item_unit_rows": int((src == "item_unit").sum()),
            "all_item_unit_tight_rows": int((src == "item_unit_tight").sum()),
            "all_unit_rows": int((src == "unit").sum()),
            "all_none_rows": int((src == "none").sum()),
            "pos_metric_rows": int((pos_mask & (src == "metric")).sum()),
            "pos_item_unit_rows": int((pos_mask & (src == "item_unit")).sum()),
            "pos_item_unit_tight_rows": int((pos_mask & (src == "item_unit_tight")).sum()),
            "pos_unit_rows": int((pos_mask & (src == "unit")).sum()),
            "pos_none_rows": int((pos_mask & (src == "none")).sum()),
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
            "stated_vs_inferred_warnings": len(stated_warns[pol]),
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
    donor_cells = set(
        zip(
            donor_df.index.get_level_values("j").astype(str).str.strip().str.lower(),
            donor_df.index.get_level_values("u").astype(str).str.strip().str.lower(),
        )
    )
    target_cells_norm = list(
        zip(
            pd.Series(j_target).str.strip().str.lower(),
            pd.Series(u_target).str.strip().str.lower(),
        )
    )
    in_donor_cell = np.array([cell in donor_cells for cell in target_cells_norm], dtype=bool)
    cell_frame = pd.DataFrame({
        "j": j_target,
        "u": u_target,
        "in_donor_cell": in_donor_cell,
        "pos": pos_mask,
        "rounded": rounded_mask,
        "withheld": withheld_mask,
        "src_base": src_base,
        "src_optA": src_optA,
        "q": q,
        "kg_optA": q * kgfs["option_a"]["kg_per_unit"].to_numpy(dtype=float),
    })

    only_target_cells_df = (
        cell_frame[~cell_frame["in_donor_cell"]]
        .groupby(["j", "u"], observed=True)
        .agg(
            rows=("pos", "size"),
            positive_rows=("pos", "sum"),
            src_base=("src_base", "first"),
            src_optA=("src_optA", "first"),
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
            distinct_items=("j", "nunique"),
        )
        .sort_values("rows", ascending=False)
    )

    pos_items_ok_A = set(
        cell_frame.loc[cell_frame["pos"] & (cell_frame["src_optA"] != "none"), "j"]
    )
    lost_items_list = sorted(set(cell_frame.loc[cell_frame["pos"], "j"]) - pos_items_ok_A)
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
    """Run the complete GH #1725 pre-ruling counterfactual audit on Guinea-Bissau."""
    if fa is None:
        if country is None:
            from .country import Country

            country = Country("Guinea-Bissau", preload_panel_ids=False)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fa = country.food_acquired()
        if unit_kg is None:
            unit_kg = country._unit_kg_factors()
        if no_kg is None:
            no_kg = country._no_kg_factor_cells()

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
        "wave_2018_19": wave_2018_19,
        "wave_2021_22": wave_2021_22,
    }

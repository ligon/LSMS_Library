"""Live IU inference. See ledgers metrology-inference and 2484 §§3–5."""
from __future__ import annotations

from functools import partial

import numpy as np
import pandas as pd

from ..transformations import (
    _declared_no_kg_mask, _food_unit_catch_all_mask, _unit_sentinel_mask,
)
from ._contract import MEASURES
from ._frames import _numeric


RATIO = "median_price_ratio"
ITEM = "item_unit"
PUBLISHED = "published"


def choices(inference):
    """Freeze the order, including for an explicit opt-out."""
    if inference is None:
        return ()
    steps = tuple(inference) if isinstance(inference, (list, tuple)) else (inference,)
    for step in steps:
        if not (callable(step) or isinstance(step, str) and step in (RATIO, ITEM, PUBLISHED)):
            raise TypeError("Choose 'median_price_ratio', 'item_unit', 'published', a callable, "
                            "an ordered list of these or None for inference")
    return steps


def _inputs(reports, use, country):
    """Keep usable mass reports, including unpriced requests and metric donors."""
    frame = reports.evidence(True).iloc[use].copy()
    # A caller may have supplied a hierarchy or other regressors. Keep
    # those alongside the screened amounts, without passing derived IU.
    for key in reports.work.columns.difference(frame.columns):
        frame[key] = reports.work[key].iloc[use].array
    if "currency" in frame.index.names:
        # The fit stores currency with its target, outside the report key.
        frame = frame.reset_index("currency")
    if country is not None:
        frame.attrs["country"] = country
    # Attach a report key where relabelling produced duplicates. This key
    # is local to this call. It must never be joined to a later survey read.
    if not frame.index.is_unique:
        key = "_iu_row"
        while key in frame.index.names or key in frame:
            key += "_"
        frame = frame.set_index(pd.Index(use, name=key), append=True)
    return frame


def _from_fit(fit, frame):
    """A reader can use the public CD / HCD fitters with their own settings."""
    from . import Metrology

    if type(fit) is Metrology:
        m, method = fit._measurements("food_acquired", "acquisition", inference=True)
    else:
        # A subclass can supply its own reader and manifest.
        m = fit.measurements("food_acquired", role="acquisition")
        method = fit.manifest["method"]
    countries = m.index.unique("country")
    country = frame.attrs.get("country")
    if len(countries) != 1 or (country is not None and countries[0] != country):
        raise ValueError("Inference returned a fit for a different country")
    m = m.droplevel("country").reorder_levels(frame.index.names)
    if not m.index.equals(frame.index):
        raise ValueError("Inference must return a fit on the supplied reports in order")
    # The same keys can survive changes to amounts, geography, currency
    # or donor eligibility. A live call must use the supplied snapshot.
    # Also check the reverse direction. A previous fit can have bills
    # or donor information that are absent from the current reports.
    # Currency is a target field. Check its values below when supplied.
    for key in m.columns.difference(MEASURES):
        if key not in frame:
            raise ValueError(f"Inference returned a fit with unexpected {key}")
    for key, original in frame.items():
        if key not in m:
            raise ValueError(f"Inference returned a fit without {key}")
        equal = m[key].eq(original).fillna(False) | (m[key].isna() & original.isna())
        if not equal.all():
            raise ValueError(f"Inference returned a fit on different {key} values")
    if (m.price_equivalent.notna() & ~m.unit.eq("kg")).any():
        raise ValueError("Supply price equivalents in kg per native unit")
    errors = m.equivalent_se_log.to_numpy(float, na_value=np.nan)
    return m.price_equivalent, errors, method


def _call(step, frame):
    from . import _LADDER_FITTERS

    # The ladder consumes its own built-in fit immediately. A callback
    # (including a subclass of partial) always sees ordinary reports.
    target = step.func if type(step) is partial and not step.args else step
    if any(target is fitter for fitter in _LADDER_FITTERS):
        from ._fit_food import _ForLadder
        return step(_ForLadder(frame))
    return step(frame)


def _estimate(step, frame):
    from . import Metrology

    result = _call(step, frame.copy())
    if isinstance(result, Metrology):
        factors, se, label = _from_fit(result, frame)
    elif isinstance(result, pd.Series):
        if not result.index.identical(frame.index):
            raise ValueError("Inference must preserve the supplied report index and order")
        factors, se = result, np.nan
        label = getattr(step, "__name__", type(step).__name__)
    else:
        raise TypeError("Inference must return an aligned Series or a Metrology fit")
    values = _numeric(factors, "kg per native unit").to_numpy()
    if np.any(np.isinf(values) | (values <= 0)):
        raise ValueError("Supply positive finite kg per native unit or missing values")
    return values, se, f"inference/{label}"


def _eligible(reports, no_kg):
    """Reports admissible for live mass inference or its evaluation."""
    return (reports.valid & ~reports.blocked & ~reports.volume & ~reports.conflict
            & ~_unit_sentinel_mask(reports.work)
            & ~_food_unit_catch_all_mask(reports.work)
            & ~_declared_no_kg_mask(reports.work, no_kg)[0])


def estimate(reports, no_kg, *, steps, country, survey=None):
    """Keep physical evidence first and fill each eligible gap at most once."""
    if no_kg is not None:
        no_kg = tuple(no_kg)
    has_ratio = any(isinstance(step, str) and step in (RATIO, ITEM) for step in steps)
    base = reports.ladder_factors(has_ratio, no_kg)
    physical = base.KgFactorSource.isin(["metric", "survey_kg"]).to_numpy()
    kg = base.kg_per_unit.where(physical).to_numpy(dtype=float, copy=True)
    source = base.KgFactorSource.where(physical, "none").to_numpy(dtype=object, copy=True)
    se = np.full(len(kg), np.nan)
    eligible = _eligible(reports, no_kg)
    missing = (eligible & ~physical & ~np.isfinite(reports.coded)
               & ~np.isfinite(reports.total))
    # Fitters require complete report keys. A missing village must not
    # remove a report or block price ratios that need no village ID.
    index = reports.work.index
    complete = (np.logical_and.reduce([code >= 0 for code in index.codes])
                if isinstance(index, pd.MultiIndex) else ~index.isna())
    use = np.flatnonzero(eligible & complete)
    frame = None
    borrowed = None
    for step in steps:
        if not missing.any():
            break
        if isinstance(step, str) and step == PUBLISHED:
            # A borrowed weight fills a gap without changing the data
            # available to any estimator, even a later callback (#2484).
            from ._published import published_weights

            result = published_weights(reports, missing, country, survey)
            if result is not None:
                pos, values, wave = result
                kg[pos] = values
                source[pos] = PUBLISHED
                if borrowed is None:
                    borrowed = np.full(len(kg), None, dtype=object)
                borrowed[pos] = wave
                missing[pos] = False
        elif isinstance(step, str):
            available = missing & base.kg_per_unit.notna().to_numpy()
            if step == ITEM:
                available &= base.KgFactorSource.isin(["item_unit", "item_unit_tight"]).to_numpy()
            kg[available] = base.kg_per_unit.to_numpy()[available]
            source[available] = base.KgFactorSource.to_numpy()[available]
            missing[available] = False
        elif missing[use].any():
            if frame is None:
                frame = _inputs(reports, use, country)
            values, uncertainty, label = _estimate(step, frame)
            accepted = missing[use] & np.isfinite(values)
            pos = use[accepted]
            kg[pos] = values[accepted]
            source[pos] = label
            if not np.isscalar(uncertainty):
                se[pos] = uncertainty[accepted]
            missing[pos] = False
    result = pd.DataFrame({"kg_per_unit": kg, "KgFactorSource": source,
                           "equivalent_se_log": se}, index=reports.work.index)
    if borrowed is not None:
        result["kg_source_wave"] = borrowed
    return result

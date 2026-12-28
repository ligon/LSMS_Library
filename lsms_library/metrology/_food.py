"""Read-time food views of the live country ladder and of pinned estimates."""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial
import json

import numpy as np
import pandas as pd

from .._food_iu import IU_COLUMNS, _Reports, _mass_conflict, annotate_food
from .._pooled import has_country
from ..transformations import _unit_sentinel_mask
from ._contract import MEASURES
from ._inference import PUBLISHED, RATIO, estimate

FOOD_TABLES = ("food_acquired", "food_quantities")


def check_food_request(metrology, allow_inferred, labels, period):
    """Validate the two IU selectors before any country read."""
    from . import Metrology

    if not isinstance(allow_inferred, bool):
        raise TypeError("allow_inferred must be a bool")
    if metrology is not None and not isinstance(metrology, (Metrology, FoodLadder)):
        raise TypeError("Use a Metrology result or Metrology.ladder() with units='iu'")
    if isinstance(labels, dict) and any(str(name).lower() == "u" for name in labels):
        raise TypeError("International units require the survey's usual unit labels")
    if isinstance(metrology, Metrology):
        if labels not in (None, "Preferred", "Preferred Label") or period is not None:
            raise TypeError("A fitted result fixes the report labels and recall window")


def _coverage(reports):
    by_wave = {str(wave): group.value_counts().to_dict()
               for wave, group in reports["iu_source"].groupby(
                   level="t", observed=True, dropna=False, sort=False)}
    return coverage_summary(by_wave)


def coverage_summary(by_wave):
    """Tally only the requested waves, including reports without a conversion."""
    counts = Counter()
    for sources in by_wave.values():
        counts.update(sources)
    rows, unresolved = counts.total(), counts["unsupported"]
    return dict(rows=rows, converted=rows - unresolved, unresolved=unresolved,
                by_source=dict(counts), by_wave=by_wave)


def merge_iu_coverage(sources):
    """Feature captures the flat country record under its country name."""
    return {country: counts for attrs in sources
            for country, counts in attrs.get("iu_coverage", {}).items()}


def period_visits(reports):
    """Supply the recall diagnostic with comparable quantities in each wave."""
    if "Quantity" not in reports:
        return None
    if "visit" not in reports.index.names and "visit" not in reports:
        return reports
    # A single understatement ratio for mixed mass and volume has no
    # unit. Missing conversions could also hide an entire visit.
    carrying = pd.to_numeric(reports.Quantity, errors="coerce").fillna(0).ne(0)
    units = reports.loc[carrying, "iu"]
    if units.isna().any() or units.groupby(level="t", observed=True).nunique().gt(1).any():
        return None
    return reports[["visit"] if "visit" in reports else []].assign(Quantity=reports.Quantity_iu)


def quantities(reports):
    """Sum converted rows only, keeping litres, kilograms and sources distinct.

    Reuse the location on the acquisition. A second sample join could
    multiply a household with repeated sample keys. Shared factor errors
    cannot be summed as independent errors, so SEs stay on report rows.
    """
    required = ["t", "i", "j"]
    if "s" in reports:
        required.append("s")
    missing = [key for key in required if key not in reports.index.names]
    if missing:
        if any(key not in reports for key in missing):
            from ..errors import UnitsUnavailableError
            raise UnitsUnavailableError(units="iu", missing=missing, table="food_quantities")
        reports = reports.set_index(missing, append=True)
    if "v" in reports and "v" not in reports.index.names:
        reports = reports.set_index("v", append=True)
    dims = ["country", "t", "v", "m", "i", "j", "u", "s"]
    keys = [n for n in dims if n == "u" or n in reports.index.names]
    keep = reports["Quantity_iu"].notna().to_numpy()
    amounts = reports.loc[keep, "Quantity_iu"].rename("Quantity")
    arrays = [reports.loc[keep, "iu"].array if n == "u"
              else amounts.index.get_level_values(n) for n in keys]
    amounts.index = pd.MultiIndex.from_arrays(arrays, names=keys)
    # Group the integer codes and restore the original labels. Grouping
    # object levels directly can round large IDs when a country slice
    # contains integers and floats. Code -1 also retains missing keys.
    result = amounts.groupby(list(amounts.index.codes), sort=False).sum(min_count=1).to_frame()
    result.index = amounts.index[~amounts.index.duplicated()]
    result = result.sort_index()
    result.attrs = {k: reports.attrs[k] for k in ("fit_id", "id_converted") if k in reports.attrs}
    result.attrs["iu_coverage"] = _coverage(reports)
    return result


_DEFAULT = ContextVar("lsms_food_ladder", default=None)


def live_ladder(provider):
    """Explicit choice, then caller's default, then the library default."""
    from . import Metrology
    return provider if provider is not None else _DEFAULT.get() or Metrology.ladder()


@dataclass(frozen=True)
class FoodLadder:
    """Live IU provider. Each call reads the country's current food reports."""

    inference: tuple

    @contextmanager
    def as_default(self):
        """Use this live ladder for IU reads in the current context."""
        token = _DEFAULT.set(self)
        try:
            yield self
        finally:
            _DEFAULT.reset(token)

    def apply(self, food, *, country=None, unit_kg=None, no_kg=None,
              serve_waves=None, allow_inferred=True):
        """Annotate one country's reports. Pass country declarations for raw frames."""
        from ..country import Country

        check_food_request(self, allow_inferred, None, None)
        if has_country(food):
            raise ValueError("Use one country's native food reports or a Feature provider")
        # The built-in ratio and the custom estimators consult the same
        # country-specific unit rules. Leave the caller's metadata intact.
        # Country reads can resolve regional schedules against their own
        # sample. A standalone frame must supply any required geography.
        survey = country if isinstance(country, Country) else None
        if survey is not None:
            country = survey.name
        reported = food.attrs.get("country")
        if country is None:
            country = reported
        elif country != reported:
            if allow_inferred and PUBLISHED in self.inference and reported is not None:
                raise ValueError("Published weights require matching country metadata")
            food = food.copy(deep=False)
            food.attrs["country"] = country
        infer = None
        if self.inference and self.inference != (RATIO,):
            infer = partial(estimate, steps=self.inference, country=country, survey=survey)
        return annotate_food(food, unit_kg=unit_kg, no_kg=no_kg,
                             serve_waves=serve_waves, infer=infer,
                             allow_inferred=allow_inferred and bool(self.inference))

    def bind(self, name):
        if name not in FOOD_TABLES:
            raise ValueError(f"The live ladder only serves {FOOD_TABLES}")
        return FoodView(None, name, self)

    def feature(self, name):
        from ..feature import Feature
        return Feature(name, provider=self)


def _fitted_reports(measured, allow_inferred):
    """Select one alternative per original report without any lookup in live data."""
    raw = measured.drop(columns=MEASURES)
    required = {"country", "t", "i", "j", "u", "s"}
    if not required.issubset(raw.index.names) or "Quantity" not in raw:
        raise ValueError("Expected food_acquired reports indexed by country, t, i, j, u, s")
    inputs = _Reports(raw)
    out = inputs.serve()
    unsupported = out.Quantity_iu.isna()
    eligible = inputs.valid & ~inputs.ambiguous & ~_unit_sentinel_mask(raw)
    gaps = eligible & ~inputs.blocked & unsupported
    out.loc[gaps, "iu_rung"] = measured.factor_status.loc[gaps]
    # The report mapping can specify a defined unit even for a local spelling.
    for column, source, uncertainty in (
        ("quantity_as_coded", "exact", None),
        ("physical_quantity", "weighed", "factor_se_log"),
        ("equivalent_quantity", "price_equivalent", "equivalent_se_log"),
    ):
        if source == "price_equivalent" and not allow_inferred:
            continue
        amount = measured[column]
        use = eligible & np.isfinite(amount)
        if source != "exact":
            use &= ~inputs.blocked & out.Quantity_iu.isna()
        if not use.any():
            continue
        out.loc[use, "Quantity_iu"] = amount[use]
        out.loc[use, "iu"] = measured.unit[use]
        out.loc[use, "iu_source"] = source
        if uncertainty is None:
            conflict = inputs.conflict | _mass_conflict(amount, inputs.total)
            out.loc[use, "iu_rung"] = "metric"
            out.loc[use & conflict & measured.unit.eq("kg"), "iu_rung"] = "metric_vs_survey_kg"
            out.loc[use, "Quantity_iu_se"] = 0.
        else:
            # Delta method for a fixed count times an estimated factor.
            out.loc[use, "Quantity_iu_se"] = amount[use] * measured.loc[use, uncertainty]
    return out


@dataclass(frozen=True)
class FoodView:
    """Provider-bound queries use the same acquisition rows for both food views."""

    fit: object
    name: str
    ladder: FoodLadder | None = None

    @property
    def fit_id(self):
        return self.fit.fit_id if self.fit is not None else None

    @property
    def description(self):
        owner = f"fit {self.fit_id}" if self.fit else "the live food ladder"
        return (f"Read {self.name} in kg and L from {owner}. Use units='iu'. "
                "Set allow_inferred=False to exclude economic equivalents and "
                "any borrowing selected on the live ladder.")

    @property
    def columns(self):
        return ["Quantity", *IU_COLUMNS] if self.name == "food_acquired" else ["Quantity"]

    @property
    def countries(self):
        if self.fit is None:
            from ..feature import Feature
            return Feature(self.name).countries
        for view in json.loads(self.fit._payload)["reports"]:
            if (view["table"], view["role"]) == ("food_acquired", "acquisition"):
                return sorted({row[0] for row in view["rows"]["data"]})
        raise KeyError(("food_acquired", "acquisition"))

    def read_country(self, country, **kwargs):
        """Use Country's level order and flat coverage record."""
        frame = self.read(countries=[country], **kwargs).droplevel("country")
        frame.attrs["country"] = country
        if "iu_coverage" in frame.attrs:
            frame.attrs["iu_coverage"] = frame.attrs["iu_coverage"].get(
                country, coverage_summary({}))
        first = [n for n in ("i", "t", "v", "m") if n in frame.index.names]
        return frame.reorder_levels(first + [n for n in frame.index.names if n not in first])

    def read(self, *, countries=None, waves=None, currency="index",
             units=None, allow_inferred=True, **kwargs):
        if units != "iu":
            raise ValueError("Use units='iu' with a food provider")
        if self.fit is None:
            from ..feature import Feature
            with self.ladder.as_default():
                return Feature(self.name)(countries, waves=waves, currency=currency,
                                          units=units, allow_inferred=allow_inferred, **kwargs)
        if kwargs:
            raise TypeError(f"Unsupported options for fitted food reports: {sorted(kwargs)}")
        check_food_request(self.fit, allow_inferred, None, None)
        if currency not in ("index", "column", None):
            raise ValueError("currency must be 'index', 'column' or None")
        measured = self.fit.measurements("food_acquired", role="acquisition",
                                         countries=countries, waves=waves)
        reports = _fitted_reports(measured, allow_inferred)
        if self.name == "food_quantities":
            result = quantities(reports)
            result.attrs["iu_coverage"] = {
                country: _coverage(group)
                for country, group in reports.groupby(level="country", observed=True)}
        else:
            result = reports
            if currency is not None:
                result["currency"] = measured.currency
                if currency == "index":
                    result = result.set_index("currency", append=True)
        result.attrs["fit_id"] = self.fit_id
        return result

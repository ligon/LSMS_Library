"""Read-time food views of the live country ladder and of pinned estimates."""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import json

import numpy as np
import pandas as pd

from .._food_iu import IU_COLUMNS, _Reports, _mass_conflict, annotate_food
from ..transformations import _unit_sentinel_mask
from ._contract import MEASURES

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


def ladder_quantities(food, **kwargs):
    """Run the same country conversion as food_acquired(units='iu') before summing."""
    return quantities(annotate_food(food, **kwargs))


def quantities(reports, *, keep_location=False):
    """Sum converted rows only, keeping litres, kilograms and sources distinct.

    On the live path the country finalizer restores v from sample. A pinned
    report must use its own location. Shared factor errors cannot be summed
    as though observations were independent, so SEs stay on report rows.
    """
    dims = ["country", "t"]
    if keep_location:
        dims += ["v", "m"]
    dims += ["i", "j", "u", "s"]
    keys = [n for n in dims if n == "u" or n in reports.index.names]
    keep = reports["Quantity_iu"].notna().to_numpy()
    amounts = reports.loc[keep, "Quantity_iu"].rename("Quantity")
    arrays = [reports.loc[keep, "iu"].array if n == "u"
              else amounts.index.get_level_values(n) for n in keys]
    amounts.index = pd.MultiIndex.from_arrays(arrays, names=keys)
    result = amounts.groupby(level=keys, observed=True, dropna=False).sum(min_count=1).to_frame()
    result.attrs = {k: reports.attrs[k] for k in ("fit_id", "id_converted") if k in reports.attrs}
    result.attrs["iu_coverage"] = _coverage(reports)
    return result


@dataclass(frozen=True)
class FoodLadder:
    """Live IU provider. Each call reads the country's current food reports."""

    def bind(self, name):
        if name not in FOOD_TABLES:
            raise ValueError(f"The live ladder only serves {FOOD_TABLES}")
        return FoodView(None, name)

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
            conflict = _mass_conflict(amount, inputs.total)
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

    @property
    def fit_id(self):
        return self.fit.fit_id if self.fit is not None else None

    @property
    def description(self):
        owner = f"fit {self.fit_id}" if self.fit else "the live food ladder"
        return (f"Read {self.name} in kg and L from {owner}. Use units='iu'. "
                "Set allow_inferred=False to exclude economic equivalents.")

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
            result = quantities(reports, keep_location=True)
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

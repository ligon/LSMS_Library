"""Published food weights that can be used outside their source wave.

Only transfer explicitly matched schedules (ledger 2484 §§3–5). A ratio
of household totals can mix sizes, inherit an earlier imputation or use
a coarse label shared by different questionnaire responses.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from ..derivations import resolve_callable
from ..local_tools import load_categorical_level
from ..paths import countries_root
from ..transformations import _identified, _key_values


def _malawi_table(factors, items, wave):
    """Keep the source's unit codes and regions when mapping to preferred names."""
    # Reuse the audited item concordance (#2398) and the wave scripts'
    # spelling rules. No nearest-name search or collapse over unit sizes.
    module = "lsms_library.countries.Malawi._.malawi:"
    published = resolve_callable(module + "published_food_factors")
    normalize = resolve_callable(module + "_normalize_label_key")
    tables = load_categorical_level(countries_root() / "Malawi" / "_")
    labels = tables["harmonize_food"].dropna(subset=[wave])
    foods = labels.set_index(labels[wave].map(normalize))["Preferred Label"]
    units = tables["u"].set_index("Code")["Preferred Label"]
    cells = published(factors, items).rename("kg_per_unit").reset_index()
    cells["j"] = cells["item"].map(normalize).map(foods)
    cells["u"] = cells["unit"].map(units)
    return cells


def _ihs3_cells():
    """IHS3 Appendix D as transcribed for 2010–11, in kg per native unit."""
    root = countries_root() / "Malawi" / "2010-11" / "_"
    return _malawi_table(
        pd.read_csv(root / "ihs3_conversions.csv", dtype={"unit_code": "string"}),
        pd.read_csv(root / "kg_factor_items.csv", dtype="string"), "2010-11",
    )


def _ihs3():
    """Unique matches for the reviewed IHS2 units."""
    cells = _ihs3_cells()
    # The IHS2 questionnaire has unsized units. Only these unsized IHS3
    # codes have the same meaning. A named plate or pail is not a match.
    cells = cells.loc[cells.unit.isin(["08", "09", "10", "16", "17", "21"])]
    key = ["j", "u", "region"]
    factors = cells.dropna(subset=key).set_index(key)["kg_per_unit"]
    if not factors.index.is_unique:
        raise ValueError("Ambiguous regional IHS3 food weight")
    return factors


def _region(frame, survey):
    """Use a supplied Region, or the survey's household location in that wave."""
    region = _key_values(frame, "Region")
    if region is not None:
        return region
    household = _key_values(frame, "i")
    if survey is None or household is None:
        return None
    regions = survey.sample(waves=["2004-05"]).get("Region")
    if regions is None:
        return None
    regions = regions.loc[_identified(regions.index.get_level_values("i"))]
    keys = pd.MultiIndex.from_arrays([_key_values(frame, k) for k in regions.index.names])
    return regions.reindex(keys).to_numpy()


def published_weights(reports, missing, country, survey):
    """Positions, factors and source wave for eligible gaps in the native reports."""
    frame = reports.work
    if country != "Malawi" or "t" not in frame.index.names:
        return None
    use = np.flatnonzero(missing & (reports.quantity > 0)
                         & frame.index.get_level_values("t").isin(["2004-05"]))
    if not len(use):
        return None
    target = frame.iloc[use]
    item = _key_values(target, "j")
    if item is None:
        return None
    region = _region(target, survey)
    if region is None:
        return None
    # All three dimensions must match. Never pool over missing geography.
    keys = pd.MultiIndex.from_arrays([item, _key_values(target, "u"), region])
    kg = _ihs3().reindex(keys).to_numpy(dtype=float, na_value=np.nan)
    ok = np.isfinite(kg) & (kg > 0)
    if ok.any():
        return use[ok], kg[ok], "2010-11"
    return None

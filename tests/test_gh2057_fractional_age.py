"""GH #2057: a country's ``Age: int`` must not round the canonical float Age.

``_finalize_result`` applies the country's declared dtypes, then the canonical
ones.  29 countries declare ``household_roster`` ``Age: int``; the first pass
rounded DOB-derived fractional ages, and the canonical ``Float64`` cast then
served the rounded values.  Source-free: config is read, no data.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.country import (_enforce_canonical_dtypes,
                                  _enforce_declared_dtypes)
from lsms_library.paths import countries_root
from lsms_library.transformations import age_intervals, roster_to_characteristics

AGES = [0.75, 3.49, 3.8, 4.0, 8.999, 9.0, None]


class _Loader(yaml.SafeLoader):
    pass


_Loader.add_multi_constructor("!", lambda loader, suffix, node: None)


def _int_age_countries():
    out = []
    for p in sorted(countries_root().glob("*/_/data_scheme.yml")):
        scheme = yaml.load(p.read_text(), Loader=_Loader) or {}
        scheme = scheme.get("Data Scheme", scheme) or {}
        entry = scheme.get("household_roster")
        if isinstance(entry, dict):
            age = entry.get("Age")
            if isinstance(age, dict):
                age = age.get("type")
            if age == "int":
                out.append(p.parent.parent.name)
    return out


INT_AGE = _int_age_countries()


def _served(frame, scheme, table="household_roster"):
    _enforce_declared_dtypes(frame, scheme, country="Invented", table=table)
    _enforce_canonical_dtypes(frame, table, country="Invented")
    return frame


def test_the_census_is_the_one_the_issue_measured():
    assert len(INT_AGE) == 29
    assert {"Burkina_Faso", "Guinea-Bissau", "Mali", "Niger", "Senegal",
            "Uganda"} <= set(INT_AGE)


def test_a_declared_int_age_keeps_its_fractions():
    out = _served(pd.DataFrame({"Age": AGES}), {"Age": "int"})
    assert out.Age.dtype == pd.Float64Dtype()
    assert out.Age.iloc[:6].tolist() == AGES[:6]
    assert pd.isna(out.Age.iloc[6])                     # missingness kept


def test_brackets_follow_the_fractional_age():
    out = _served(pd.DataFrame({"Age": AGES}), {"Age": "int"})
    codes = age_intervals(out.Age).cat.codes.tolist()
    # 3.8 stays in [0, 4) (rounded, it moved to [4, 9)); 8.999 in [4, 9).
    assert codes == [0, 0, 0, 1, 1, 2, -1]


def test_an_int_column_off_the_canonical_float_still_rounds():
    """Keyed on the table: an ``Age: int`` elsewhere is still an integer."""
    out = _served(pd.DataFrame({"Age": [3.8, None]}), {"Age": "int"},
                  table="invented_table")
    assert out.Age.dtype == pd.Int64Dtype()
    assert out.Age.iloc[0] == 4 and pd.isna(out.Age.iloc[1])
    other = pd.DataFrame({"Generation": [0.6]})
    _served(other, {"Generation": "int"})
    assert other.Generation.dtype == pd.Int64Dtype() and other.Generation.iloc[0] == 1


@pytest.mark.parametrize("country", INT_AGE)
def test_every_declaring_country_serves_fractions(country):
    """The real scheme entry, as ``_finalize_result`` passes it."""
    path = countries_root() / country / "_" / "data_scheme.yml"
    scheme = yaml.load(path.read_text(), Loader=_Loader) or {}
    entry = (scheme.get("Data Scheme", scheme) or {})["household_roster"]
    out = _served(pd.DataFrame({"Age": AGES}), dict(entry))
    assert out.Age.iloc[:6].tolist() == AGES[:6]


def test_a_zero_month_infant_counts_and_a_zero_month_one_year_old_does_not():
    """The ``age < 1`` inclusion rule needs the fraction: 0.75 rounded to 1."""
    idx = pd.MultiIndex.from_tuples(
        [("1", "v", "h", "p1"), ("1", "v", "h", "p2"), ("1", "v", "h", "p3")],
        names=["t", "v", "i", "pid"])
    roster = pd.DataFrame({"Sex": ["F", "M", "F"], "Age": [0.75, 1.0, 30.0],
                           "MonthsSpent": [0.0, 0.0, 12.0]}, index=idx)
    roster = _served(roster, {"Age": "int", "MonthsSpent": "float"})
    hc = roster_to_characteristics(roster)
    assert np.exp(hc["log HSize"].iloc[0]) == pytest.approx(2.0)
    assert hc.filter(like="00-03").sum(axis=1).iloc[0] == 1

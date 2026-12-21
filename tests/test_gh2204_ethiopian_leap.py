"""GH #2204: the Ethiopian leap rule is ``year % 4 == 3``.

Three places depend on it: ``calendars.ethiopian_to_gregorian`` (its own
tests are in ``test_ethiopian_calendar.py``); the build-time parser's
``calendar='ethiopian'`` date kind (``test_gh1045_parse_datetime.py``),
which no served spec uses today; and the one served table that converts
Ethiopian dates day by day, Ethiopia 2013-14 ``household_roster``, whose
``Age`` hook turns an Ethiopian date of birth into a Gregorian one
(``2013-14/_/mapping.py``).  The expected dates below are literals, not
converter output.
"""
from __future__ import annotations

import doctest
import importlib.util
import warnings
from datetime import date

import pandas as pd
import pytest

import lsms_library.calendars as calendars
from lsms_library.paths import countries_root


def test_the_module_doctests_pass():
    result = doctest.testmod(calendars)
    assert result.attempted >= 3 and result.failed == 0


def _w2_mapping():
    path = countries_root() / "Ethiopia" / "2013-14" / "_" / "mapping.py"
    spec = importlib.util.spec_from_file_location("ethiopia_w2_mapping_2204", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _dob(module, *, day, month, yy, age):
    """The Gregorian (y, m, d) the W2 Age hook derives from an EC birth date."""
    out = module.Age(pd.Series([age, None, day, month, yy, None], dtype=object))
    return out[4], out[3], out[2]


def test_w2_birth_in_an_ec_year_divisible_by_4():
    """1 Meskerem 2000 EC is 12 September 2007, not the 11th."""
    m = _w2_mapping()
    assert _dob(m, day=1, month="Meskerem", yy=0, age=6) == (2007, 9, 12)
    assert _dob(m, day=10, month="Tir", yy=4, age=2) == (2012, 1, 19)


def test_w2_pagume_6_of_a_leap_year_is_its_own_day():
    """2003 EC is leap: Pagume 6 is 11 September 2011, not a fallback."""
    m = _w2_mapping()
    assert _dob(m, day=6, month="Pagume", yy=3, age=3) == (2011, 9, 11)


def test_w2_pagume_6_of_a_common_year_falls_back_to_pagume_1():
    """2004 EC has five Pagume days; the hook serves Pagume 1 instead."""
    m = _w2_mapping()
    assert _dob(m, day=6, month="Pagume", yy=4, age=2) == (2012, 9, 6)


def test_w2_years_not_divisible_by_4_do_not_move():
    """1989 EC (the issue's spot value) and 2005 EC convert as before."""
    m = _w2_mapping()
    assert _dob(m, day=1, month="Yekatit", yy=89, age=17) == (1997, 2, 8)
    assert _dob(m, day=1, month="Meskerem", yy=5, age=1) == (2012, 9, 11)
    assert calendars.ethiopian_to_gregorian(2005, 1, 1) == date(2012, 9, 11)


def test_w2_miaziya_and_nehassie_births_are_dated():
    """The release spells months 8 and 12 `Miaziya` and `Nehassie`; until
    PR #2222 the lookup knew neither, and those births were undated.
    10 Miyazya 2004 EC (a year divisible by 4) is 18 April 2012; 5 Nehase
    1990 EC is 11 August 1998."""
    m = _w2_mapping()
    assert _dob(m, day=10, month="Miaziya", yy=4, age=2) == (2012, 4, 18)
    assert _dob(m, day=5, month="Nehassie", yy=90, age=15) == (1998, 8, 11)


def test_w2_day_99_stays_undated():
    """Day 99 is a missing code, not a day: no date of birth is derived."""
    m = _w2_mapping()
    assert _dob(m, day=99, month="Miaziya", yy=4, age=2) == (None, None, None)


def test_w2_birth_on_23_tahsas_1936():
    """The one W2 birth whose served Age the fix moves (see below):
    1 Meskerem 1936 EC was 12 September 1943 (1935 EC is leap), so
    23 Tahsas is 2 January 1944 -- not 1 January."""
    m = _w2_mapping()
    assert _dob(m, day=23, month="Tahsas", yy=36, age=69) == (1944, 1, 2)


@pytest.mark.requires_s3
def test_w2_served_age_that_the_fix_moves():
    """Measured cold 2026-12-20, development 04325397a against the fix.

    605 W2 roster rows carry a complete Ethiopian date of birth; the 169 in
    an EC year divisible by 4 move one day later, 33 fractional ages fall by
    0.01, and one served (Int64) Age moves: individual 12010208880040111401,
    born 23 Tahsas 1936 EC.  Against the nominal 1 July 2013 reference the
    age was 69.50 years, which rounds half-to-even to 70; it is now 69.49,
    served as 69.  No household_characteristics bracket moves.
    """
    from lsms_library import Country

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        roster = Country("Ethiopia").household_roster(waves=["2013-14"])
    row = roster.xs("12010208880040111401", level="pid")
    assert row["Age"].tolist() == [69]

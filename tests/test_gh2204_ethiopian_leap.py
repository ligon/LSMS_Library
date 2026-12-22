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
    """The one W2 birth whose served Age the fix moved when Age was served
    rounded (see below): 1 Meskerem 1936 EC was 12 September 1943 (1935 EC
    is leap), so 23 Tahsas is 2 January 1944 -- not 1 January.

    2026-12-21, GH #2057: served unrounded, the leap year moves 33 W2 ages,
    each by -0.01 years; this one is served 69.49, where it was 69.50."""
    m = _w2_mapping()
    assert _dob(m, day=23, month="Tahsas", yy=36, age=69) == (1944, 1, 2)


# The 14 W2 served ages that PR #2222 moved while Age was served rounded,
# measured cold 2026-12-21, development 04325397a against 32f54045a.
# 12010208880040111401 is the leap-year fix (born 23 Tahsas 1936 EC, which is
# 2 January 1944: 69.50 years against the nominal 1 July 2013, now 69.49, so
# the rounded age crossed a half-year, 70 to 69).  The other 13 are births
# spelled Miaziya or Nehassie, undated until then and served their reported
# age.
#
# 2026-12-21, GH #2057 (ruling Q-2057, maintainer 2026-12-20: a correction,
# "ship it"): a country's ``Age: int`` declaration no longer rounds the served
# Age, so these are served to the hundredth.  pid -> (served before PR #2222,
# served now), both unrounded, measured cold on 60c25cebb (development
# 5b50bfdea merged into PR #2213), with "before" the same tree with
# calendars.py as it was before PR #2222.  PR #2222 measured these pairs
# rounded: (70, 69), (9, 10), (40, 39), (9, 8), (37, 36), (7, 6), (2, 1),
# (13, 12), (3, 2), (11, 10), (5, 4), (47, 46), (14, 13), (8, 7).  Served
# unrounded, PR #2222 moves 70 W2 ages, not 14: 33 by -0.01 years (the leap
# year) and 37 newly from a date of birth (the spellings).  These 14 are the
# ones whose rounded age moves, kept as the pin.
W2_SERVED_AGE_MOVES = {
    "12010208880040111401": (69.5, 69.49),
    "01030308880060504008": (9.0, 9.87),
    "03011408880081615202": (40.0, 39.22),
    "03020508880190701803": (9.0, 8.16),
    "03050108880150400401": (37.0, 36.19),
    "03050108880150400404": (7.0, 6.2),
    "03052108880080814905": (2.0, 1.21),
    "03090208880250122203": (13.0, 12.16),
    "04140908880050105507": (3.0, 2.15),
    "07011108880040106205": (11.0, 10.18),
    "07061008880090201607": (5.0, 4.18),
    "12010208880040116801": (47.0, 46.19),
    "12030108880010720005": (14.0, 13.18),
    "12040108880160208606": (8.0, 7.2),
}


@pytest.mark.requires_s3
def test_w2_served_ages_that_pr_2222_moves():
    """Of 687 W2 roster rows with a day, a month and an EC year, 655 now
    convert (32 have day 99, a missing code).  Before PR #2222, 605 did: the
    169 of those in an EC year divisible by 4 move one day later, and 50
    spelled Miaziya or Nehassie are newly dated.  14 served ages moved
    while Age was served rounded.

    2026-12-21, GH #2057: served unrounded, 70 ages move (33 by -0.01
    years, 37 newly dated); the 14 above are pinned at their unrounded
    values."""
    from lsms_library import Country

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        roster = Country("Ethiopia").household_roster(waves=["2013-14"])
    pid = roster.index.get_level_values("pid")
    got = {p: roster.loc[pid == p, "Age"].tolist() for p in W2_SERVED_AGE_MOVES}
    assert got == {p: [now] for p, (_, now) in W2_SERVED_AGE_MOVES.items()}


@pytest.mark.requires_s3
def test_w2_household_characteristics_that_pr_2222_moves():
    """Two of those ages cross a bracket, both of boys: 9 to 8 and 14 to 13.

    2026-12-21, GH #2057: served unrounded, a third household moves.  In
    07120102802002 a girl newly dated by the spellings goes from 9 to 8.88,
    so from F 09-13 to F 04-08; rounded, she stayed 9."""
    from lsms_library import Country

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        hc = Country("Ethiopia").household_characteristics(waves=["2013-14"])
    hh = hc.index.get_level_values("i")
    cols = ["M 04-08", "M 09-13", "M 14-18"]
    assert hc.loc[hh == "03020501907018", cols].values.tolist() == [[1, 0, 0]]
    assert hc.loc[hh == "12030100107200", cols].values.tolist() == [[0, 2, 0]]
    girls = ["F 04-08", "F 09-13", "F 14-18"]
    assert hc.loc[hh == "07120102802002", girls].values.tolist() == [[2, 1, 0]]

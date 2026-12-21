"""Tests for the Ethiopian calendar conversion in lsms_library.calendars."""
from datetime import date, timedelta

import pytest

from lsms_library.calendars import (
    disambiguate_two_digit_eth_year,
    ethiopian_to_gregorian,
    ethiopian_to_jdn,
    is_ethiopian_leap_year,
    jdn_to_gregorian,
    parse_ethiopian_month,
)


# ---------------------------------------------------------------------------
# Forward conversion: Ethiopian -> Gregorian
# ---------------------------------------------------------------------------


class TestEthiopianToGregorian:
    """Cross-check known Ethiopian -> Gregorian conversions (GH #2204).

    Anchor points:

      * Eth 2000/1/1 = 12 Sep 2007 Greg (the Ethiopian Millennium)
      * Eth 2007/1/1 = 11 Sep 2014 Greg
      * Eth 2007/13/6 = 11 Sep 2015 Greg (Pagume 6: Eth 2007 is leap)
      * Eth 2008/1/1 = 12 Sep 2015 Greg (the day after it)
      * Eth 2012/1/1 = 12 Sep 2019 Greg

    Eth leap years are ``year % 4 == 3`` (1999, 2003, 2007, 2011, 2015):
    the leap day, Pagume 6, ends the Ethiopian year that runs into the
    September before a Gregorian leap year, and the next Ethiopian year
    starts on 12 September.  Until #2204 the library used ``% 4 == 0``
    and served every date of 2000, 2004, 2008, 2012 and 2016 EC one day
    early.
    """

    def test_eth_2000_new_year(self):
        """The Ethiopian Millennium = 12 Sep 2007 Greg."""
        assert ethiopian_to_gregorian(2000, 1, 1) == date(2007, 9, 12)

    def test_eth_2007_new_year(self):
        assert ethiopian_to_gregorian(2007, 1, 1) == date(2014, 9, 11)

    def test_eth_2007_pagume_6(self):
        """Pagume 6 of Eth 2007 (leap) is the day before Eth 2008/1/1."""
        assert ethiopian_to_gregorian(2007, 13, 6) == date(2015, 9, 11)

    def test_eth_2008_new_year(self):
        """Eth 2007 has 366 days, so Eth 2008/1/1 = Sep 12, 2015."""
        assert ethiopian_to_gregorian(2008, 1, 1) == date(2015, 9, 12)

    def test_eth_2012_new_year(self):
        assert ethiopian_to_gregorian(2012, 1, 1) == date(2019, 9, 12)

    def test_eth_1989_yekatit_1(self):
        """Spot value from Ethiopia 2013-14 GHS data: Eth 1989 Yekatit 1."""
        # Yekatit (month 6) starts ~ Feb 8 in Greg.
        result = ethiopian_to_gregorian(1989, 6, 1)
        assert result == date(1997, 2, 8)


# 1 Meskerem (Enkutatash) of each Ethiopian year, typed as literals, not
# computed by the code under test.  2000-2017: `convertdate`, through its
# Coptic calendar (EC = Coptic + 276), as run in the review that found #2204
# (version not recorded); they agree with the Calendrical Calculations
# fixed-day formula.
# 1996-1999: the rule those agree with -- 12 September in a year that
# precedes a leap year (Julian and Gregorian agree from 1901 to 2099), 11
# September otherwise.  All 22 also agree with the Julian-calendar
# derivation in `_independent_new_year` below (checked 2026-12-20 before
# this table was committed); the PR #2222 review checked all 22 against
# `convertdate` 2.5.1 and Emacs 26.1's Ethiopic calendar.
MESKEREM_1 = {
    1996: date(2003, 9, 12),
    1997: date(2004, 9, 11),
    1998: date(2005, 9, 11),
    1999: date(2006, 9, 11),
    2000: date(2007, 9, 12),
    2001: date(2008, 9, 11),
    2002: date(2009, 9, 11),
    2003: date(2010, 9, 11),
    2004: date(2011, 9, 12),
    2005: date(2012, 9, 11),
    2006: date(2013, 9, 11),
    2007: date(2014, 9, 11),
    2008: date(2015, 9, 12),
    2009: date(2016, 9, 11),
    2010: date(2017, 9, 11),
    2011: date(2018, 9, 11),
    2012: date(2019, 9, 12),
    2013: date(2020, 9, 11),
    2014: date(2021, 9, 11),
    2015: date(2022, 9, 11),
    2016: date(2023, 9, 12),
    2017: date(2024, 9, 11),
}


@pytest.mark.parametrize("year", sorted(MESKEREM_1))
def test_new_year_matches_the_independent_table(year):
    assert ethiopian_to_gregorian(year, 1, 1) == MESKEREM_1[year]


def _julian_to_gregorian(y, m, d):
    """A Julian-calendar date as a (proleptic) Gregorian ``date``.

    The standard Julian-calendar Julian Day Number formula, then Python's
    own ordinal: no code shared with ``lsms_library.calendars``, which
    counts Ethiopian days from an epoch and converts with Richards'
    Gregorian formula.
    """
    a = (14 - m) // 12
    yy = y + 4800 - a
    mm = m + 12 * a - 3
    jdn = d + (153 * mm + 2) // 5 + 365 * yy + yy // 4 - 32083
    return date.fromordinal(jdn - 1721425)


def _independent_new_year(eth_year):
    """1 Meskerem of ``eth_year`` from the Coptic/Ethiopian rule as usually
    stated: 29 August (Julian), or 30 August in the Julian year before a
    Julian leap year.  The Gregorian year of 1 Meskerem is ``eth_year + 7``.
    """
    g = eth_year + 7
    return _julian_to_gregorian(g, 8, 30 if (g + 1) % 4 == 0 else 29)


def test_the_julian_derivation_is_anchored():
    # The Gregorian reform: Julian 4 October 1582 was followed by
    # Gregorian 15 October 1582.
    assert _julian_to_gregorian(1582, 10, 5) == date(1582, 10, 15)
    assert [_independent_new_year(y) for y in sorted(MESKEREM_1)] == \
        [MESKEREM_1[y] for y in sorted(MESKEREM_1)]


def test_every_day_1900_2100_matches_the_julian_derivation():
    """Every Ethiopian date of EC 1900-2100 (every day of Gregorian
    1907-2108, across the Gregorian 2100 century year), and the length of
    Pagume, against ``_independent_new_year``."""
    wrong = []
    for year in range(1900, 2101):
        first, nxt = _independent_new_year(year), _independent_new_year(year + 1)
        pagume = (nxt - first).days - 360
        if is_ethiopian_leap_year(year) != (pagume == 6):
            wrong.append(("leap", year))
        for month in range(1, 14):
            for day in range(1, (pagume if month == 13 else 30) + 1):
                want = first + timedelta(days=30 * (month - 1) + day - 1)
                if ethiopian_to_gregorian(year, month, day) != want:
                    wrong.append((year, month, day))
        with pytest.raises(ValueError):
            ethiopian_to_jdn(year, 13, pagume + 1)
    assert wrong == []


def test_agrees_with_convertdate_when_installed():
    """``convertdate`` (Coptic year = EC - 276), when the venv has it."""
    coptic = pytest.importorskip("convertdate.coptic")
    for year in range(1990, 2031):
        for month, day in ((1, 1), (5, 10), (12, 30), (13, 5)):
            assert ethiopian_to_gregorian(year, month, day) == \
                date(*coptic.to_gregorian(year - 276, month, day))
        if is_ethiopian_leap_year(year):
            assert ethiopian_to_gregorian(year, 13, 6) == \
                date(*coptic.to_gregorian(year - 276, 13, 6))


@pytest.mark.parametrize("year", range(1990, 2031))
def test_the_years_are_contiguous(year):
    """The last day of Pagume is the day before the next 1 Meskerem.

    This ties the leap rule (how many Pagume days are valid) to the
    leap-day count in the date arithmetic: change either alone and a
    year gains or loses a day.
    """
    last = 6 if is_ethiopian_leap_year(year) else 5
    gap = (ethiopian_to_gregorian(year + 1, 1, 1)
           - ethiopian_to_gregorian(year, 13, last))
    assert gap.days == 1


class TestEthiopianLeapYear:
    """Eth leap years are ``year % 4 == 3``."""

    @pytest.mark.parametrize("year,expected", [
        (1999, True),    # leap
        (2000, False),
        (2001, False),
        (2002, False),
        (2003, True),    # leap
        (2004, False),
        (2007, True),    # leap
        (2008, False),
        (2011, True),    # leap
        (2012, False),
        (2015, True),    # leap
        (2016, False),
        (1, False),
        (3, True),       # the first leap year
        (4, False),
    ])
    def test_leap_year_rule(self, year, expected):
        assert is_ethiopian_leap_year(year) is expected


class TestEthiopianValidation:
    """``ethiopian_to_jdn`` rejects impossible dates."""

    def test_rejects_month_zero(self):
        with pytest.raises(ValueError):
            ethiopian_to_jdn(2000, 0, 15)

    def test_rejects_month_14(self):
        with pytest.raises(ValueError):
            ethiopian_to_jdn(2000, 14, 1)

    def test_rejects_day_31_in_month_1(self):
        with pytest.raises(ValueError):
            ethiopian_to_jdn(2000, 1, 31)

    @pytest.mark.parametrize("year", [2000, 2004, 2008, 2012, 2016, 2006])
    def test_rejects_day_6_in_pagume_non_leap(self, year):
        # Pagume has 5 days unless year % 4 == 3.
        with pytest.raises(ValueError):
            ethiopian_to_jdn(year, 13, 6)

    @pytest.mark.parametrize("year,greg", [
        (1999, date(2007, 9, 11)),
        (2003, date(2011, 9, 11)),
        (2007, date(2015, 9, 11)),
        (2011, date(2019, 9, 11)),
        (2015, date(2023, 9, 11)),
    ])
    def test_accepts_day_6_in_pagume_leap(self, year, greg):
        # Pagume 6 exists in a leap year and is the day before the next
        # 1 Meskerem, which is therefore 12 September.
        assert ethiopian_to_gregorian(year, 13, 6) == greg
        assert MESKEREM_1[year + 1] == date(greg.year, 9, 12)


# ---------------------------------------------------------------------------
# Month-name parser
# ---------------------------------------------------------------------------


class TestParseEthiopianMonth:
    @pytest.mark.parametrize("name,expected", [
        ("Yekatit", 6),
        ("yekatit", 6),
        ("YEKATIT", 6),
        ("Hamle", 11),
        ("Tikimt", 2),
        ("Tahsas", 4),
        ("Hidar", 3),
        ("Tir", 5),
        ("Sene", 10),
        ("Megabit", 7),
        ("Pagume", 13),
        # alternate spellings
        ("Tekemt", 2),
        ("Tahesas", 4),
    ])
    def test_known_names(self, name, expected):
        assert parse_ethiopian_month(name) == expected

    @pytest.mark.parametrize("name", ["", "  ", "garbage", "January", None])
    def test_unknown_returns_none(self, name):
        assert parse_ethiopian_month(name) is None

    # Every month spelling `hh_s1q04g_2` (Ethiopia 2013-14 roster date of
    # birth) uses, with its row count in the release.  `Miaziya` and
    # `Nehassie` were missing until PR #2222: the 58 rows so spelled read as
    # undated, 50 of them otherwise datable (the other 8 lack a usable day
    # or year).
    ESS2_SPELLINGS = {
        "Meskerem": 1, "Tikimt": 2, "Hidar": 3, "Tahsas": 4, "Tir": 5,
        "Yekatit": 6, "Megabit": 7, "Miaziya": 8, "Ginbot": 9, "Sene": 10,
        "Hamle": 11, "Nehassie": 12, "Pagume": 13,
    }

    @pytest.mark.parametrize("name,expected", sorted(ESS2_SPELLINGS.items()))
    def test_every_ess2_spelling_is_read(self, name, expected):
        assert parse_ethiopian_month(name) == expected

    def test_ess2_spellings_cover_all_thirteen_months(self):
        assert sorted(self.ESS2_SPELLINGS.values()) == list(range(1, 14))

    def test_numeric_passthrough(self):
        assert parse_ethiopian_month(7) == 7
        assert parse_ethiopian_month(7.0) == 7

    def test_numeric_out_of_range_returns_none(self):
        assert parse_ethiopian_month(0) is None
        assert parse_ethiopian_month(14) is None


# ---------------------------------------------------------------------------
# 2-digit year disambiguation
# ---------------------------------------------------------------------------


class TestDisambiguateTwoDigitEthYear:
    """LSMS Ethiopia 2013-14 records Eth year as 2-digit ints (89 = 1989)."""

    def test_eth_89_in_2006_resolves_to_1989(self):
        # Only 1989 is plausible (2089 would be future).
        assert disambiguate_two_digit_eth_year(89, interview_eth_year=2006) == 1989

    def test_eth_49_in_2006_resolves_to_1949(self):
        # 2049 future, 1949 plausible (age 57).
        assert disambiguate_two_digit_eth_year(49, interview_eth_year=2006) == 1949

    def test_eth_5_in_2006_resolves_to_2005(self):
        # 1905 → age 101 plausible; 2005 → age 1 plausible.  Default to
        # 2005 (more recent) when no reported age provided.
        assert disambiguate_two_digit_eth_year(5, interview_eth_year=2006) == 2005

    def test_eth_5_in_2006_with_high_reported_age_resolves_to_1905(self):
        # 1905 → age 101 matches reported; 2005 → age 1 doesn't.
        result = disambiguate_two_digit_eth_year(
            5, interview_eth_year=2006, reported_age=101,
        )
        assert result == 1905

    def test_eth_5_in_2006_with_low_reported_age_resolves_to_2005(self):
        result = disambiguate_two_digit_eth_year(
            5, interview_eth_year=2006, reported_age=1,
        )
        assert result == 2005

    def test_already_4_digit_passthrough(self):
        assert disambiguate_two_digit_eth_year(1989, interview_eth_year=2006) == 1989

    def test_implausibly_old_returns_none(self):
        # If both centuries yield ages outside [0, 120], return None.
        # E.g., Eth year 200 would be Eth 1200 or Eth 2200 — neither
        # plausible for a 2006 interview.
        assert disambiguate_two_digit_eth_year(
            200, interview_eth_year=2006,
        ) is None

    def test_garbage_input_returns_none(self):
        assert disambiguate_two_digit_eth_year(None, interview_eth_year=2006) is None
        assert disambiguate_two_digit_eth_year("abc", interview_eth_year=2006) is None


# ---------------------------------------------------------------------------
# JDN round-trip sanity
# ---------------------------------------------------------------------------


class TestJdnRoundTrip:
    """For each anchor date, jdn_to_gregorian(ethiopian_to_jdn(...)) must
    return the documented Gregorian date."""

    @pytest.mark.parametrize("eth,greg", [
        ((2000, 1, 1), (2007, 9, 12)),
        ((2007, 1, 1), (2014, 9, 11)),
        ((2008, 1, 1), (2015, 9, 12)),
        ((2007, 13, 6), (2015, 9, 11)),  # Pagume 6 of Eth 2007, a leap year
        ((2012, 1, 1), (2019, 9, 12)),
        ((1989, 6, 1), (1997, 2, 8)),
    ])
    def test_round_trip(self, eth, greg):
        jdn = ethiopian_to_jdn(*eth)
        assert jdn_to_gregorian(jdn) == date(*greg)

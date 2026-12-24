"""Malawi IHPS household rainfall as ``household_rainfall`` (GH #2292).

The country ``mapping.py`` binds :func:`household_rainfall` as the df_edit hook of the
2016-17 and 2019-20 blocks.  Each reads the PANEL file alone, by the panel household's
own id, so a cross-section household never gets panel rainfall.

The weather year runs July to June, and the year in a field's name is the year it
ENDS: ``h2016_tot`` is July 2015 to June 2016 (its label: "starting July 2015").  In
the 2010-11 file, not served, the same style of name gives the starting year.  The
labels decide, and ``tests/test_gh2294_ethiopia_malawi_household_rainfall.py`` checks
them.  Start dekads count from July.  See ``CONTENTS.org``, "Household rainfall".

``lsms_library.household_rainfall`` is build code: an edit there rebuilds Malawi.
"""
from lsms_library.household_rainfall import AVERAGE, RainfallSeries, melt_rainfall


class MalawiRainfallError(Exception):
    """A wave this table is not declared for (GH #2292)."""


QUARTER = 'wettest quarter'


def _ending(year):
    period = f'{year - 1}-07/{year}-06'
    return (RainfallSeries(f'h{year}_tot', None, period, 'year', 'Jul-Jun'),
            RainfallSeries(f'h{year}_wetQ', f'h{year}_wetQstart', period, QUARTER, 'Jul-Jun'))


_AVERAGES = (
    RainfallSeries('anntot_avg', None, AVERAGE, 'year', 'Jul-Jun'),
    RainfallSeries('wetQ_avg', 'wetQ_avgstart', AVERAGE, QUARTER, 'Jul-Jun'),
)

#: Wave -> (series, what a guide states).  No guide held names the rainfall product or
#: the years averaged.  Location: IHPS 2016 guide p. 29; no guide to the 2019 panel
#: file is held, and the IHS5 guide describes the cross-section's file.
RELEASES = {
    '2016-17': (_AVERAGES + _ending(2015) + _ending(2016),
                dict(member='3819/HouseholdGeovariablesIHPSY3.dta',
                     location_basis='unmodified household location')),
    '2019-20': (_AVERAGES + _ending(2018) + _ending(2019),
                dict(member='3819/householdgeovariables_y4.dta', location_basis='not stated')),
}


def household_rainfall(df):
    """df_edit hook: the wave's panel rainfall, long by weather period and window."""
    waves = sorted(set(df.index.get_level_values('t')))
    if len(waves) != 1 or waves[0] not in RELEASES:
        raise MalawiRainfallError(f'Malawi/household_rainfall: not declared for {waves}')
    series, stated = RELEASES[waves[0]]
    return melt_rainfall(df, series, clock_start='July', **stated)

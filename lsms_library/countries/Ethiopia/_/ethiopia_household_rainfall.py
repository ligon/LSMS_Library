"""Ethiopia ESS household rainfall as ``household_rainfall`` (GH #2294).

The country ``mapping.py`` binds :func:`household_rainfall` as the df_edit hook of
each serving wave's block.  Periods, windows and clocks come from the files'
variable labels, which ``tests/test_gh2294_ethiopia_malawi_household_rainfall.py``
checks.  Ruling 23 of 2026-12-23: 2015-16 and 2021-22 in full; 2011-12 and 2018-19
without start dates; 2013-14 not served.  Why: ``CONTENTS.org``, "Household rainfall".

``lsms_library.household_rainfall`` is build code: an edit there rebuilds Ethiopia.
"""
import pandas as pd

from lsms_library.household_rainfall import AVERAGE, RainfallSeries, melt_rainfall


class EthiopiaRainfallError(Exception):
    """A wave this table is not declared for (GH #2294)."""


KEY_START_WITHHELD = 'Ethiopia::household_rainfall::start-dekad-withheld'
KEY_2013_WITHHELD = 'Ethiopia::household_rainfall::2013-14-not-served'

QUARTER = 'wettest quarter'
_AVERAGES = (
    RainfallSeries('anntot_avg', None, AVERAGE, 'year', 'Jan-Dec'),
    RainfallSeries('wetQ_avg', 'wetQ_avgstart', AVERAGE, QUARTER, 'Jan-Dec'),
)


def _year(year):
    period = f'{year}-01/{year}-12'
    return (RainfallSeries(f'h{year}_tot', None, period, 'year', 'Jan-Dec'),
            RainfallSeries(f'h{year}_wetQ', f'h{year}_wetQstart', period, QUARTER, 'Jan-Dec'))


_RFE = 'NOAA CPC Rainfall Estimates (RFE), 0.1 degree'
_UNMODIFIED = 'unmodified household location'

#: Wave -> (series, what the wave's guide states).  2011-12: no guide held covers
#: its geovariables.  2015-16: guide pp. 36 and 41.  2018-19: guide p. 27 for the
#: location; it has no table of the rainfall fields.  2021-22: guide pp. 23, 27, 28.
RELEASES = {
    '2011-12': (_AVERAGES + _year(2011),
                dict(member='2053/Pub_ETH_HouseholdGeovariables_Y1.dta',
                     location_basis='not stated')),
    '2015-16': (_AVERAGES + _year(2015),
                dict(member='2783/ETH_HouseholdGeovars_y3.dta', location_basis=_UNMODIFIED,
                     product=_RFE, normal_period='2001-2015')),
    '2018-19': (_AVERAGES + _year(2018) + _year(2019),
                dict(member='3823/ETH_HouseholdGeovariables_Y4.dta',
                     location_basis=_UNMODIFIED)),
    '2021-22': (_AVERAGES + _year(2021),
                dict(member='6161/eth_householdgeovariables_y5.dta',
                     location_basis='anonymised location',
                     product=_RFE, normal_period='2001-2021')),
}
#: Waves whose released starts are not believed, the average's included.
START_WITHHELD = ('2011-12', '2018-19')


def derive_start_withheld(table):
    """Blank ``StartDekad`` and key each row that had one."""
    out = table.copy()
    had = out['StartDekad'].notna()
    out['StartDekad'] = out['StartDekad'].mask(had)
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string').mask(
        had, KEY_START_WITHHELD)
    return out


def household_rainfall(df):
    """df_edit hook: the wave's rainfall, long by weather period and window."""
    waves = sorted(set(df.index.get_level_values('t')))
    if len(waves) != 1 or waves[0] not in RELEASES:
        raise EthiopiaRainfallError(f'Ethiopia/household_rainfall: not declared for {waves}')
    series, stated = RELEASES[waves[0]]
    out = melt_rainfall(df, series, clock_start='January', **stated)
    return derive_start_withheld(out) if waves[0] in START_WITHHELD else out


def _read(wave, file, hhid, columns):
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root
    raw = get_dataframe(str(countries_root() / 'Ethiopia' / wave / 'Data' / file))
    raw = raw.assign(t=wave, i=raw[hhid].map(format_id)).set_index(['t', 'i'])
    return raw[columns]


def inputs_start_withheld(wave):
    """Registry ``inputs`` of :data:`KEY_START_WITHHELD`: the released starts, one row a
    household, joining the served rows on ``(t, i)``."""
    if wave not in START_WITHHELD:
        raise ValueError(f'{KEY_START_WITHHELD} is on {START_WITHHELD}, not {wave!r}')
    series, stated = RELEASES[wave]
    return _read(wave, stated['member'].split('/')[1], 'household_id',
                 [s.start for s in series if s.start])


def rows_2013_not_served(released):
    """The 2013-14 rule: no row of the file is served."""
    return released.iloc[:0]


def inputs_2013_not_served(wave):
    """Registry ``inputs`` of :data:`KEY_2013_WITHHELD`: the 2013-14 file's rainfall as
    released, one row a household."""
    if wave != '2013-14':
        raise ValueError(f'{KEY_2013_WITHHELD} is on 2013-14, not {wave!r}')
    fields = [f for s in _AVERAGES + _year(2013) for f in (s.rainfall, s.start) if f]
    return _read(wave, 'Pub_ETH_HouseholdGeovars_Y2.dta', 'household_id2', fields)

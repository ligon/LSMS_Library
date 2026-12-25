"""Released household consumption aggregates, round 4 (2014-15) only (GH #2212).

The producer released round 4 in two files, each household in one of them:

* Refresh sample, 3,352 households: ``consumption_real_y4.dta``, shipped with the
  2020-21 release.  The NPS wave 5 report (Appendix A) says these were rebuilt
  "to include rent and durables".
* Extended sample, 988 households: ``consumptionnps4_extended_panel.dta``, in the
  2014-15 Extended release.  Its ``expm`` leaves out rent, durables and clothing.

So ``expm`` does not mean the same thing in the two samples.  A Refresh household
has ``rent`` and ``durables`` rows and an Extended one has not, which tells the
two apart and lets a reader take both out of the Refresh total.  Rounds 1 to 3
have no released aggregate.

``i`` is ``y4_hhid``, which is ``r_hhid`` for round 4, the key of ``sample``.
"""
import pandas as pd

from lsms_library.consumption import melt_aggregates
from lsms_library.local_tools import format_id, get_dataframe, to_parquet

# Each series: (Component, Basis, Period, Prices, PriceBase).
_REFRESH_CONSUMPTION = {
    'series': {
        'expm': ('total', 'household', 'year', 'nominal', None),
        'foodIN': ('food', 'household', 'year', 'nominal', None),
        'foodOUT': ('food away from home', 'household', 'year', 'nominal', None),
        'rent_exp': ('rent', 'household', 'year', 'nominal', None),
        'dur_exp': ('durables', 'household', 'year', 'nominal', None),
    },
    'household_size': 'hhsize',
}

_REFRESH_CONSUMPTION_EVIDENCE = {
    'expm': {
        'Basis, Period, Prices': ('variable-label', 'Total consumption, annual, nominal, hh'),
    },
    'foodIN': {
        'Component, Basis, Period, Prices': ('variable-label',
             'Food, beverages, alcohol: at home, annual, nominal, hh'),
    },
    'foodOUT': {
        'Component, Basis, Period, Prices': ('variable-label',
             'Food, beverages, alcohol and tobacco: outside of home, annual, '
             'nominal, hh'),
    },
    'rent_exp': {
        'Component, Basis, Period, Prices': ('variable-label', 'Housing/rent (imputed), annual, nominal, hh'),
    },
    'dur_exp': {
        'Component, Basis, Period, Prices': ('variable-label',
             'Durables expenditures (user cost), annual, nominal, hh'),
    },
}

_EXTENDED_CONSUMPTION = {
    'series': {
        'expm': ('total', 'household', 'year', 'nominal', None),
        'expmR': ('total', 'household', 'year', 'spatially and temporally adjusted', 'NPS round 4 (2014-15)'),
        'foodIN': ('food', 'household', 'year', 'nominal', None),
        'foodINR': ('food', 'household', 'year', 'spatially and temporally adjusted', 'NPS round 4 (2014-15)'),
        'foodOUT': ('food away from home', 'household', 'year', 'nominal', None),
        'foodOUTR': ('food away from home', 'household', 'year', 'spatially and temporally adjusted', 'NPS round 4 (2014-15)'),
    },
    'household_size': 'hhsize',
}

_EXTENDED_CONSUMPTION_EVIDENCE = {
    'expm': {
        'Period, Prices': ('variable-label', 'Total consumption, annual, nominal'),
        'Basis': ('derived-from-data',
             'expm = foodIN + foodOUT + utilities + hhexpenses + health + '
             'transport + communic + recreat + educa + other exactly in the '
             'household file. As a separate check, the most common ratio of '
             'foodIN to reported 7-day household food purchases is 52 '
             '(about one household in seven).'),
    },
    'expmR': {
        'Period': ('variable-label', 'Total consumption, annual, real'),
        'Basis, Prices': ('derived-from-data',
             'expmR = expm / fisherb4c4 exactly; the index varies by area and '
             'quarter'),
        'PriceBase': ('variable-label',
             'fisherb4c4: Fisher, base NPS4, comparison NPS4 by area and '
             'quarter'),
    },
    'foodIN': {
        'Component, Period, Prices': ('variable-label',
             'Food, beverages, alcohol and tobacco: inside, annual, nominal'),
        'Basis': ('derived-from-data',
             'expm = foodIN + foodOUT + utilities + hhexpenses + health + '
             'transport + communic + recreat + educa + other exactly'),
    },
    'foodINR': {
        'Component, Period': ('variable-label',
             'Food, beverages, alcohol and tobacco: inside, annual, real'),
        'Basis, Prices': ('derived-from-data',
             'foodINR = foodIN / fisherb4c4 exactly; the index varies by area '
             'and quarter'),
        'PriceBase': ('variable-label',
             'fisherb4c4: Fisher, base NPS4, comparison NPS4 by area and '
             'quarter'),
    },
    'foodOUT': {
        'Component, Period, Prices': ('variable-label',
             'Food, beverages, alcohol and tobacco: outside, annual, nominal'),
        'Basis': ('derived-from-data',
             'expm = foodIN + foodOUT + utilities + hhexpenses + health + '
             'transport + communic + recreat + educa + other exactly'),
    },
    'foodOUTR': {
        'Component, Period': ('variable-label',
             'Food, beverages, alcohol and tobacco: outside, annual, real'),
        'Basis, Prices': ('derived-from-data',
             'foodOUTR = foodOUT / fisherb4c4 exactly; the index varies by area'
             ' and quarter'),
        'PriceBase': ('variable-label',
             'fisherb4c4: Fisher, base NPS4, comparison NPS4 by area and '
             'quarter'),
    },
}


def long(raw, spec):
    """One released file, one row per household and series."""
    columns = [*spec['series'], spec['household_size']]
    df = raw[columns].assign(i=raw['y4_hhid'].map(format_id), t='2014-15')
    return melt_aggregates(df.set_index(['t', 'i']), **spec)


refresh = long(get_dataframe('../../2020-21/Data/consumption_real_y4.dta'), _REFRESH_CONSUMPTION)
extended = long(
    get_dataframe('../../2014-15-EXT/Data/TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11/consumptionnps4_extended_panel.dta'),
    _EXTENDED_CONSUMPTION)

both = refresh.index.unique('i').intersection(extended.index.unique('i'))
assert both.empty, f'{len(both)} households are in both round-4 aggregate files'

to_parquet(pd.concat([refresh, extended]).sort_index(), 'consumption.parquet')

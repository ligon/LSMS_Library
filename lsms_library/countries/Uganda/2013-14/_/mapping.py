"""Wave-level formatting helpers for Uganda 2013-14.

Reconstructs ``Age`` from h2q9a/b/c (day/month/year of birth) when the
direct h2q8 is missing.  All sentinel handling and the ``age_handler``
call live in the shared module ``../../_/_age_helpers.py``; this file
supplies the wave-specific ``INTERVIEW_YEAR``.  GH #177.

It also serves age 0 to the babies who joined a household after its recorded
interview: the registered derivation
``Uganda::household_roster::age-joined-after-interview``, this wave only.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

import lsms_library.local_tools as _tools

_HELPERS = Path(__file__).resolve().parent.parent.parent / "_" / "_age_helpers.py"
_spec = importlib.util.spec_from_file_location("_uganda_age_helpers", _HELPERS)
_mod = importlib.util.module_from_spec(_spec)
_tools._exec_declared_source_module(_spec, _mod)

INTERVIEW_YEAR = 2013

#: The registry key of the babies who joined later (Uganda/_/derivations.yml).
KEY_JOINED_LATER = 'Uganda::household_roster::age-joined-after-interview'


def Age(value):
    """Pre-process the YAML ``Age:`` list per row (sentinel cleanup)."""
    return _mod.age_components(value)


def household_roster(df):
    """Reduce list-valued ``Age`` to a scalar via age_handler.

    A baby it leaves without an age is 0 if born in the year of the household's visit
    (ruling 31(a), @ligon 2026-12-22), or if born in 2014 in a household interviewed in
    late 2013 (``joined_after_interview``).  Seven in ten households were visited in
    2014, not in ``INTERVIEW_YEAR``; everyone else's age still uses that nominal year.
    """
    birth_years = [parts[3] for parts in df['Age']]
    visit_years = df['VisitYear'].to_numpy()
    df = _mod.run_household_roster(df, interview_year=INTERVIEW_YEAR)
    ages = [_tools.infant_age(*person)
            for person in zip(df['Age'], birth_years, visit_years)]
    joined = joined_after_interview(ages, birth_years, visit_years)
    df['Age'] = [0 if late else age for age, late in zip(ages, joined)]
    df['Derivation'] = pd.Series(np.where(joined, KEY_JOINED_LATER, None),
                                 index=df.index, dtype='string')
    return df.drop(columns='VisitYear')


def joined_after_interview(age, birth_year, interview_year):
    """The registered function of KEY_JOINED_LATER: True for the people it serves as 0.

    All three must hold: the person has no age by any other route (none stated, none
    from the birth date, none from ``infant_age``); the birth year is 2014; and the
    household's recorded interview (GSEC1) is in 2013, which in this wave means
    September to December.

    Such a person was born after the recorded interview and so joined the roster at a
    later visit, whose date is not recorded.  Fieldwork ended in October 2014, so
    whoever was born in 2014 was under one at any visit.  Of the 30 people, 29 are
    "New born" in ``h2q6``, and for 21 AGSEC1 records a visit in 2014.  Ruled @ligon
    2026-12-23.
    """
    number = lambda values: pd.to_numeric(pd.Series(list(values), dtype=object), errors='coerce')
    return (number(age).isna() & number(birth_year).eq(2014)
            & number(interview_year).eq(2013)).to_numpy(dtype=bool)


def inputs_joined_after_interview(wave):
    """Registry ``inputs`` of KEY_JOINED_LATER: each person's GSEC2 answers and the
    household's GSEC1 interview year and month, as recorded, at ``(t, i, pid)``."""
    from lsms_library.paths import countries_root
    data = Path(countries_root()) / 'Uganda' / wave / 'Data'
    people, cover = (_tools.get_dataframe(str(data / name))
                     for name in ('GSEC2.dta', 'GSEC1.dta'))
    raw = people.merge(cover[['HHID', 'year', 'month']], on='HHID', how='left',
                       validate='many_to_one')
    # No stated age is the only other route here: a birth year after 2013 gives none.
    rows = raw[joined_after_interview(raw['h2q8'], raw['h2q9c'], raw['year'])]
    index = pd.MultiIndex.from_arrays(
        [[wave] * len(rows), [_tools.format_id(x) for x in rows['HHID']],
         [_tools.format_id(x) for x in rows['PID']]], names=['t', 'i', 'pid'])
    return rows[['h2q8', 'h2q9a', 'h2q9b', 'h2q9c', 'h2q6', 'year', 'month']].set_axis(index)


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'nrrexp30': ('total', 'household', 'month', 'spatially adjusted', None),
        'cpexp30': ('total', 'household', 'month', 'real', '2005/06'),
        'welfare': ('total', 'per adult equivalent', 'month', 'real', '2005/06'),
    },
    'household_size': 'hsize',
}

_CONSUMPTION_EVIDENCE = {
    'nrrexp30': {
        'Basis, Period, Prices': ('variable-label',
             'Monthly nominal household expenditures in market prices & after '
             'regional price a[djustments; cut at 80 characters]'),
    },
    'cpexp30': {
        'Basis, Period, Prices': ('variable-label',
             'Monthly household expenditures in constant prices after adjusting'
             ' for regional p[rices; cut at 80 characters]'),
        'PriceBase': ('variable-label',
             'spline: Poverty line in 2005/06 constant prices; poor_13 = '
             '(welfare < spline) for every household'),
    },
    'welfare': {
        'Basis, Period, Prices, PriceBase': ('derived-from-data',
             'welfare = cpexp30 / equiv exactly, and equiv is the adult '
             'equivalence scale'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    out = _melt_aggregates(df, **_CONSUMPTION)
    # The melt refuses conflicting duplicates, so every remaining repeat
    # in the original index was an exact copy. Keep this wave statistic
    # through parquet and concatenation (which can discard frame attrs).
    out['WaveRepeatsDropped'] = int(df.index.duplicated().sum())
    return out


def inputs_consumption_exact_repeat(wave=None):
    """The line of the 2013-14 aggregate file that `melt_aggregates` drops, raw.

    Uganda::consumption::exact-repeat-dropped (GH #2166 rule 1).
    One HHID occurs twice, identical in every served column.
    """
    from lsms_library.paths import countries_root
    raw = _tools.get_dataframe(str(Path(countries_root()) / 'Uganda' / '2013-14' / 'Data'
                                   / 'UNPS 2013-14 Consumption Aggregate.dta'))
    used = ['HHID', *_CONSUMPTION['series'], _CONSUMPTION['household_size']]
    rows = raw.loc[raw[used].duplicated(keep='first'), used]
    index = pd.MultiIndex.from_arrays(
        [['2013-14'] * len(rows), [_tools.format_id(x) for x in rows['HHID']]],
        names=['t', 'i'])
    return rows.drop(columns='HHID').set_axis(index)

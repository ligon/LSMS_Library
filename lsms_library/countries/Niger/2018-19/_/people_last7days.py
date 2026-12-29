"""Build people_last7days for Niger EHCVM 2018-19 (GAP 3, item-level).

Three source files:
  s04_me_ner2018.dta — the 7-day employment module (participation dummies).
  s01_me_ner2018.dta — the individual roster (age for working_age).
  s00_me_ner2018.dta — the visit date, for an age computed from a birth date.
Merged on (grappe, menage, s01q00a) — the same person key household_roster
uses.  Grain (t, i, pid); pid = s01q00a; i = EHCVM composite via niger.i.

EHCVM's 7-day module records only the three participation DUMMIES in an
ECVMA-comparable form (s04q06 farm, s04q07 own-business, s04q08 wage) and
working_age (roster Age >= 6).  It does NOT record productive-work hours or
the WB 7-day industry section code, so farm_hrs / SB_hrs / wage_hrs and
Industry are NA (declared for cross-wave schema parity).  Build shared with
2021-22 via niger.people_last7days_ehcvm.

working_age uses the roster's own age (mapping.roster_age).  Until 2026-12-23 it used
2018 minus the birth year where no age was stated.
"""
import sys

import pandas as pd

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from niger import people_last7days_ehcvm, _finish_people_last7days
from mapping import Age, roster_age


s04 = get_dataframe('../Data/s04_me_ner2018.dta', convert_categoricals=False)
# With its labels, as household_roster reads it: `Age` takes the month by name.
s01 = get_dataframe('../Data/s01_me_ner2018.dta')
s00 = get_dataframe('../Data/s00_me_ner2018.dta', convert_categoricals=False)

HOUSEHOLD = ['grappe', 'menage']
s01 = s01.merge(s00[HOUSEHOLD + ['s00q23a']], on=HOUSEHOLD, how='left', validate='many_to_one')
visit = pd.to_datetime(s01['s00q23a'], format='%Y-%m-%dT%H:%M:%S')
s01['age'] = [roster_age(*Age(pd.Series(person)), visited) for *person, visited in zip(
    s01['s01q04a'], s01['s01q03a'], s01['s01q03b'], s01['s01q03c'], visit)]

df = people_last7days_ehcvm(s04, s01, '2018-19')
df = _finish_people_last7days(df, '2018-19')

assert len(df) > 0, 'people_last7days 2018-19 produced no rows'
to_parquet(df, 'people_last7days.parquet')

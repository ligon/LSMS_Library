"""Build people_last7days for Niger EHCVM 2021-22 (GAP 3, item-level).

Three source files:
  s04a_me_ner2021.dta — the 7-day employment module (participation dummies).
  s01_me_ner2021.dta  — the individual roster (age for working_age).
  s00_me_ner2021.dta  — the visit date, for an age computed from a birth date.
Merged on (grappe, menage, membres__id) — the same person key
household_roster uses this wave.  Grain (t, i, pid); pid = membres__id;
i = EHCVM composite via niger.i.

As in 2018-19, EHCVM's 7-day module records only the three participation
DUMMIES (s04q06 farm, s04q07 own-business, s04q08 wage) and working_age
(roster Age >= 6); productive-work hours and the WB 7-day industry code are
not recorded, so farm_hrs / SB_hrs / wage_hrs and Industry are NA.  Build
shared with 2018-19 via niger.people_last7days_ehcvm (here the person key is
membres__id, not 2018-19's s01q00a).

working_age uses the roster's own age (mapping.roster_age).  Until 2026-12-22 it
used 2021 minus the birth year where no age was stated.  s04a has a line for every
roster member; children under five are not asked, so their dummies are NA and a
known age gives working_age False.
"""
import sys

import pandas as pd

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from niger import people_last7days_ehcvm, _finish_people_last7days
from mapping import roster_age


s04 = get_dataframe('../Data/s04a_me_ner2021.dta', convert_categoricals=False)
s01 = get_dataframe('../Data/s01_me_ner2021.dta', convert_categoricals=False)
s00 = get_dataframe('../Data/s00_me_ner2021.dta', convert_categoricals=False)

HOUSEHOLD = ['grappe', 'menage']
s01 = s01.merge(s00[HOUSEHOLD + ['s00q23a']], on=HOUSEHOLD, how='left', validate='many_to_one')
visit = pd.to_datetime(s01['s00q23a'], format='%Y-%m-%dT%H:%M:%S')
s01['age'] = [roster_age(*person) for person in zip(
    s01['s01q04a'], s01['s01q03a'], s01['s01q03b'], s01['s01q03c'], visit)]

df = people_last7days_ehcvm(s04, s01, '2021-22', pid_col='membres__id', age_col='age')
df = _finish_people_last7days(df, '2021-22')

assert len(df) > 0, 'people_last7days 2021-22 produced no rows'
to_parquet(df, 'people_last7days.parquet')

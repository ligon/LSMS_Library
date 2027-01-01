"""Build people_last7days for Benin EHCVM 2021-22 (GH #1697).

s04a_me_ben2021.dta holds the 7-day answers and carries one row per person in s01, where
2018-19's s04 holds only members 5 and over. 6,138 of its 48,798 rows are people who have
left the household (s01q00aa = non). Work covers current members only. The roster
also serves leavers with Departed set to True (#1565). Of the 42,660 current members, 5,987 have no answer, and they are served with the dummies NA.  The person key is
membres__id, as in this wave's roster; its Stata label here reads "Qui est le répondant",
which is wrong: it joins s01 one to one.

working_age = Age >= 6, Age the roster's (mapping.roster_age).  Until 2026-12-23 it was the
stated years else 2021 less the birth year.  The module asks no hours and no industry on
this grain, so those columns are NA, as in 2018-19.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.local_tools import get_dataframe, to_parquet
from mapping import Age, household_ids, members, roster_age

KEY = ['grappe', 'menage', 'membres__id']

s04 = members(get_dataframe('../Data/s04a_me_ben2021.dta', convert_categoricals=False))
# With its labels, as household_roster reads it: `Age` takes the month by name.
s01 = get_dataframe('../Data/s01_me_ben2021.dta')
s00 = get_dataframe('../Data/s00_me_ben2021.dta', convert_categoricals=False)

HOUSEHOLD = ['grappe', 'menage']
s01 = s01.merge(s00[HOUSEHOLD + ['s00q23a']], on=HOUSEHOLD, how='left', validate='many_to_one')
s01['age'] = [roster_age(*Age(pd.Series(person)), visited) for *person, visited in zip(
    s01['s01q04a'], s01['s01q03a'], s01['s01q03b'], s01['s01q03c'], s01['s00q23a'])]
src = s04[KEY + ['s04q06', 's04q07', 's04q08']].merge(
    s01[KEY + ['age']], on=KEY, how='left', validate='one_to_one')


def _yes_no(series):
    code = pd.to_numeric(series, errors='coerce')
    out = pd.Series(pd.NA, index=code.index, dtype='boolean')
    return out.mask(code == 1, True).mask(code == 2, False)


age = src['age']

df = pd.DataFrame({
    't': '2021-22',
    'i': household_ids(src).astype('string').values,
    'pid': src['membres__id'].apply(tools.format_id).astype('string').values,
    'farm_work': _yes_no(src['s04q06']).values,
    'SOB_work': _yes_no(src['s04q07']).values,
    'wage_work': _yes_no(src['s04q08']).values,
    'farm_hrs': pd.array([pd.NA] * len(src), dtype='Float64'),
    'SB_hrs': pd.array([pd.NA] * len(src), dtype='Float64'),
    'wage_hrs': pd.array([pd.NA] * len(src), dtype='Float64'),
    'Industry': pd.array([pd.NA] * len(src), dtype='string'),
    'working_age': (age >= 6).astype('boolean').where(age.notna(), pd.NA).values,
}).set_index(['t', 'i', 'pid'])

assert df.index.is_unique, 'people_last7days 2021-22 repeats a person'
assert len(df) == len(s04), 'people_last7days 2021-22 lost a person'
to_parquet(df, 'people_last7days.parquet')

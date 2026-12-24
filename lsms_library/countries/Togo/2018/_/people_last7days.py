"""Build people_last7days for Togo EHCVM 2018 (individual 7-day activity),
cloned from the Niger 2018-19 EHCVM template.  The build/finish helpers are
inlined here; the person-id formatter (``togo.pid``, GH #2295) and the age
(``mapping.roster_age``) are the ones household_roster uses, so neither can drift.

Three source files:
  s04_me_tgo2018.dta — the 7-day employment module (participation dummies).
  s01_me_tgo2018.dta — the individual roster (age for working_age).
  s00_me_tgo2018.dta — the visit date, for an age computed from a birth date.
Merged on (grappe, menage, s01q00a) — the same person key household_roster
uses.  Grain (t, i, pid); pid = the roster's (grappe, menage, s01q00a)
composite; `i` is Togo's composite household id (grappe + '0' +
zero-padded menage; NO 'E_' prefix), matching sample() (t='2018').

*** TOGO PATH / WAVE QUIRKS: sources in 2018/Data1/; wave dir 2018; code
suffix tgo2018; t='2018'; standardized modules (NOT Togo_survey2018_*). ***

EHCVM's 7-day module records only the three participation DUMMIES in an
ECVMA-comparable form (s04q06 farm, s04q07 own-business, s04q08 wage) and
working_age (roster Age >= 6).  It does NOT record productive-work hours or
the WB 7-day industry section code, so farm_hrs / SB_hrs / wage_hrs and
Industry are NA (declared for cross-wave schema parity).

working_age uses the roster's own age (mapping.roster_age).  Until 2026-12-23 it used
2018 minus the birth year where no age was stated.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.local_tools import get_dataframe, to_parquet
from togo import pid as roster_pid
from mapping import Age, roster_age


def i(value):
    """Composite household id from (grappe, menage), matching Togo's
    sample().  Inlined VERBATIM from togo.i() / 2018/_/livestock.py: grappe
    + '0' separator + zero-padded (2-digit) menage.  NO 'E_' prefix."""
    return tools.format_id(value.iloc[0]) + '0' + tools.format_id(value.iloc[1], zeropadding=2)


def _yn_bool(series, yes=1, no=2):
    """Map a 1=Oui / 2=Non survey item to nullable boolean (other codes ->
    NA).  Inlined from niger._yn_bool."""
    s = pd.to_numeric(series, errors='coerce')
    out = pd.Series(pd.NA, index=s.index, dtype='boolean')
    out = out.mask(s == yes, True)
    out = out.mask(s == no, False)
    return out


def people_last7days_ehcvm(s04, s01, t, pid_col='s01q00a'):
    """Build people_last7days from the EHCVM s04 (7-day) + s01 (roster)
    modules.  Inlined from niger.people_last7days_ehcvm, but uses Togo's i().

    farm_work/SOB_work/wage_work from s04q06/07/08 (1=Oui / 2=Non).  working_age =
    Age >= 6, on the roster's age (`age`).  Returns the (i, pid, farm_work, SOB_work,
    wage_work, working_age) frame ready for _finish_people_last7days."""
    key = ['grappe', 'menage', pid_col]
    merged = s04[key + ['s04q06', 's04q07', 's04q08']].merge(
        s01[key + ['age']], on=key, how='left')

    hh = merged.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                            index=['grappe', 'menage'])), axis=1)
    # The roster's formatter, not a copy of it: the bare member number this
    # line used to serve matched no household_roster key (GH #2295).
    pid = merged[key].apply(roster_pid, axis=1)

    age = merged['age']
    working_age = (age >= 6)
    working_age = working_age.where(age.notna(), pd.NA)

    df = pd.DataFrame({
        'i': hh.values,
        'pid': pid.values,
        'farm_work': _yn_bool(merged['s04q06']).values,
        'SOB_work': _yn_bool(merged['s04q07']).values,
        'wage_work': _yn_bool(merged['s04q08']).values,
        'working_age': working_age.values,
    })
    return df


def _finish_people_last7days(df, t):
    """Common tail (inlined from niger._finish_people_last7days): coerce
    dtypes, guarantee the full schema column set (NA where the wave lacks a
    field), drop rows with no individual key, build the (t, i, pid) index."""
    df = df.copy()
    df['t'] = t
    df['pid'] = df['pid'].astype('string')
    for col in ['farm_work', 'SOB_work', 'wage_work', 'working_age']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = df[col].astype('boolean')
    for col in ['farm_hrs', 'SB_hrs', 'wage_hrs']:
        if col not in df.columns:
            df[col] = pd.NA
        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
    if 'Industry' not in df.columns:
        df['Industry'] = pd.NA
    df['Industry'] = df['Industry'].astype('string')
    df = df[df['i'].notna() & df['pid'].notna()]
    keep = ['t', 'i', 'pid', 'farm_work', 'SOB_work', 'wage_work',
            'farm_hrs', 'SB_hrs', 'wage_hrs', 'Industry', 'working_age']
    df = df[keep]
    # --- (t, i, pid) key soundness reviewed 2026-07-21 -- GH #637 ----------
    # This collapse is a NO-OP on the shipped Togo data: there is nothing to
    # collapse, so `.first()`'s per-column skipna=True can form no composite
    # row here.  Measured on the SOURCE directly (this table is
    # `materialize: make`, so it builds out-of-process and an in-process
    # groupby probe cannot see it -- see the #637 thread):
    #   s04_me_tgo2018 rows 25,282; duplicate (grappe, menage, s01q00a)
    #     groups 0
    #   s01_me_tgo2018 rows 27,480; duplicate person-key groups 0
    #     -> the how='left' merge fans out 0 rows (merged == 25,282)
    #   i() is INJECTIVE: 6,171 distinct (grappe, menage) pairs in the full
    #     roster -> 6,171 distinct ids
    #   groups on (t, i, pid) 25,282 == rows 25,282  ->  0 duplicate groups
    # So the key merges no distinct persons -- the ONLY situation in which the
    # composite would be wrong (GH #637 correction thread; GH #323 D1: the fix
    # for a merged entity is the identifier, never a reducer).
    # Do NOT "fix" this to `.first(skipna=False)`: in this codebase NaN is
    # absence, not contradiction, and skipna=False would return <NA> for
    # values the survey actually recorded.
    # `dropna=False` governs NA *group keys* only; rows with NA i/pid are
    # already dropped above and `t` is a literal, so it too is inert here.
    df = (df.groupby(['t', 'i', 'pid'], dropna=False, as_index=False).first())
    df = df.set_index(['t', 'i', 'pid'])
    return df


s04 = get_dataframe('../Data1/s04_me_tgo2018.dta', convert_categoricals=False)
# With its labels, as household_roster reads it: `Age` takes the month by name.
s01 = get_dataframe('../Data1/s01_me_tgo2018.dta')
s00 = get_dataframe('../Data1/s00_me_tgo2018.dta', convert_categoricals=False)

HOUSEHOLD = ['grappe', 'menage']
s01 = s01.merge(s00[HOUSEHOLD + ['s00q23a']], on=HOUSEHOLD, how='left', validate='many_to_one')
s01['age'] = [roster_age(*Age(pd.Series(person)), visited) for *person, visited in zip(
    s01['s01q04a'], s01['s01q03a'], s01['s01q03b'], s01['s01q03c'], s01['s00q23a'])]

df = people_last7days_ehcvm(s04, s01, '2018')
df = _finish_people_last7days(df, '2018')

assert len(df) > 0, 'people_last7days 2018 produced no rows'
to_parquet(df, 'people_last7days.parquet')

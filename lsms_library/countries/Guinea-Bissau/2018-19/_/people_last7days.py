"""Build people_last7days for Guinea-Bissau EHCVM 2018-19 (GAP 3, item-level).

Cloned from Niger/2018-19/_/people_last7days.py but SELF-CONTAINED: the
EHCVM 7-day reducer and the (t, i, pid) finish tail are inlined here so
this script does not import the niger module.

Three source files:
  s04_me_gnb2018.dta — the 7-day employment module (participation dummies).
  s01_me_gnb2018.dta — the individual roster (age for working_age).
  s00_me_gnb2018.dta — the visit date, for an age computed from a birth date.
Merged on (grappe, menage, s01q00a) — the same person key household_roster
uses.  Grain (t, i, pid); pid = s01q00a; i = EHCVM composite via the
Guinea-Bissau helper (grappe + '0' + zero-padded menage, NO 'E_' prefix).

EHCVM's 7-day module records only the three participation DUMMIES in an
ECVMA-comparable form (s04q06 farm, s04q07 own-business, s04q08 wage) and
working_age (roster Age >= 6).  It does NOT record productive-work hours or
the WB 7-day industry section code, so farm_hrs / SB_hrs / wage_hrs and
Industry are NA (declared for cross-wave schema parity).  No categorical
tables are needed: the dummies are integer-coded (1=yes / 2=no) and age is
numeric, so the Portuguese value labels are irrelevant (loaded
convert_categoricals=False), except the month of birth, which the roster's own
``Age`` reads by name.

working_age uses the roster's own age (mapping.roster_age).  Until 2026-12-23 it used
2018 minus the birth year where no age was stated.
"""
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.local_tools import get_dataframe, to_parquet
from mapping import Age, roster_age


def i(value):
    """Guinea-Bissau EHCVM household id from (grappe, menage).  No 'E_'
    prefix (single EHCVM wave).  Inlined for self-containment."""
    if isinstance(value, pd.Series):
        grappe = tools.format_id(value.iloc[0])
        menage = tools.format_id(value.iloc[1], zeropadding=2)
        if grappe is None or menage is None:
            return None
        return grappe + '0' + menage
    return tools.format_id(value)


def _yn_bool(series, yes=1, no=2):
    """Map a 1=Oui/Sim / 2=Non/Não survey item to nullable boolean (other
    codes, e.g. 9 'no answer', -> NA).  Keyed on the integer code, so the
    Portuguese labels do not matter."""
    s = pd.to_numeric(series, errors='coerce')
    out = pd.Series(pd.NA, index=s.index, dtype='boolean')
    out = out.mask(s == yes, True)
    out = out.mask(s == no, False)
    return out


def people_last7days_ehcvm(s04, s01, t, pid_col='s01q00a'):
    """Build people_last7days for the EHCVM wave from its s04 (7-day dummies)
    and s01 (roster age) modules.  working_age = Age >= 6, on the roster's
    age (`age`)."""
    key = ['grappe', 'menage', pid_col]
    merged = s04[key + ['s04q06', 's04q07', 's04q08']].merge(
        s01[key + ['age']], on=key, how='left')

    hh = merged.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                            index=['grappe', 'menage'])),
                      axis=1)
    pid = merged[pid_col].apply(tools.format_id)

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
    """Coerce dtypes, guarantee the full schema column set (NA where the wave
    lacks a field), drop rows with no individual key, build the (t, i, pid)
    index keeping the first reported line per individual."""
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
    # This collapse is a NO-OP on the shipped Guinea-Bissau data: there is
    # nothing to collapse, so `.first()`'s per-column skipna=True can form no
    # composite row here.  Measured on the SOURCE directly (this table is
    # `materialize: make`, so it builds out-of-process and an in-process
    # groupby probe cannot see it -- see the #637 thread):
    #   s04_me_gnb2018 rows 42,839; duplicate (grappe, menage, s01q00a)
    #     groups 0
    #   s01_me_gnb2018 rows 42,839; duplicate person-key groups 0
    #     -> the how='left' merge fans out 0 rows (merged == 42,839)
    #   i() is INJECTIVE: 5,351 distinct (grappe, menage) pairs -> 5,351
    #     distinct ids.  Note Guinea-Bissau's grappe is a wide code (max
    #     27,711,109, not a 3-digit cluster number as in the other EHCVM
    #     countries); the '0'-separated form still collides on none of it.
    #   groups on (t, i, pid) 42,839 == rows 42,839  ->  0 duplicate groups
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


s04 = get_dataframe('../Data/s04_me_gnb2018.dta', convert_categoricals=False)
# With its labels, as household_roster reads it: `Age` takes the month by name.
s01 = get_dataframe('../Data/s01_me_gnb2018.dta')
s00 = get_dataframe('../Data/s00_me_gnb2018.dta', convert_categoricals=False)

HOUSEHOLD = ['grappe', 'menage']
s01 = s01.merge(s00[HOUSEHOLD + ['s00q23a']], on=HOUSEHOLD, how='left', validate='many_to_one')
s01['age'] = [roster_age(*Age(pd.Series(person)), visited) for *person, visited in zip(
    s01['s01q04a'], s01['s01q03a'], s01['s01q03b'], s01['s01q03c'], s01['s00q23a'])]

df = people_last7days_ehcvm(s04, s01, '2018-19')
df = _finish_people_last7days(df, '2018-19')

assert len(df) > 0, 'people_last7days 2018-19 produced no rows'
to_parquet(df, 'people_last7days.parquet')

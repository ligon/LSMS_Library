"""Build plot_labor for Guinea-Bissau EHCVM 2018-19 (GAP 3, item-level).

Cloned from Niger/2018-19/_/plot_labor.py but SELF-CONTAINED: the EHCVM
s16a labor-grid reducer and the (t, i, plot, source) finish tail are
inlined here so this script does not import the niger module.

Single source file: s16a_me_gnb2018.dta (agriculture-parcel module — the
same file plot_features reads, so plot ids align by construction).  EHCVM
records plot labor at the parcel level, family vs non-family (hired) only
(NO free/exchange "other" labor):

  Family labor (per family member, member-grid suffix _1.._N, three phases):
    s16aq33b_*  days each member worked, prep/sowing phase
    s16aq35b_*  days each member worked, maintenance phase
    s16aq37b_*  days each member worked, harvest phase
  -> family PersonDays = Σ over members & phases of those member-day cells.

  Non-family / hired labor (per worker gender category, grid suffix _1.._4,
  three phases; a = #workers, b = days each, c = wage paid):
    s16aq39{a,b,c}_*  prep/sowing phase
    s16aq41{a,b,c}_*  maintenance phase
    s16aq43{a,b,c}_*  harvest phase
  -> hired PersonDays = Σ over categories & phases of (a workers × b days);
     hired Wage       = Σ over categories & phases of c (cash paid).

One row per (plot, source); plot = "{s16aq02}_{s16aq03}" aligns with
crop_production / plot_features plot_id.  i = EHCVM composite via the
Guinea-Bissau helper (grappe + '0' + zero-padded menage, NO 'E_' prefix —
single EHCVM wave, no panel-namespace collision).  No categorical tables
are needed: the labor grids are pure numeric day / worker / wage cells, so
the Portuguese value labels of the other s16a columns are irrelevant here.
"""
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.labor_days import (MEMBER_DAY_SUM, WORKERS_TIMES_DAYS, line_keys,
                                     union_line_keys)
from lsms_library.local_tools import get_dataframe, to_parquet


# Canonical labor-source Preferred Labels (the `source` index level).  Tiny
# fixed vocabulary assigned in code (not read from a raw label column).
LABOR_SOURCE_FAMILY = 'family'
LABOR_SOURCE_HIRED = 'hired'


def i(value):
    """Guinea-Bissau EHCVM household id from (grappe, menage).

    Inlined from Guinea-Bissau/_/guinea_bissau.py so this script is
    self-contained.  No 'E_' prefix (single EHCVM wave)."""
    if isinstance(value, pd.Series):
        grappe = tools.format_id(value.iloc[0])
        menage = tools.format_id(value.iloc[1], zeropadding=2)
        if grappe is None or menage is None:
            return None
        return grappe + '0' + menage
    return tools.format_id(value)


def plot_labor_ehcvm(src, t):
    """Build the long (i, plot, source, PersonDays, Wage) frame from one
    EHCVM wave's s16a parcel module.  family PersonDays = Σ member-day cells;
    hired PersonDays = Σ(#workers × days); hired Wage = Σ cash paid."""
    cols = list(src.columns)

    def _num(col):
        return pd.to_numeric(src[col], errors='coerce').astype('Float64')

    hh = src.apply(lambda r: i(pd.Series([r['grappe'], r['menage']],
                                         index=['grappe', 'menage'])),
                   axis=1)
    field = src['s16aq02'].apply(tools.format_id)
    parcel = src['s16aq03'].apply(tools.format_id)
    plot = field.astype('string') + '_' + parcel.astype('string')

    # family: sum member-day cells across the three phase grids
    fam_cols = [c for c in cols
                if c.startswith('s16aq33b_')
                or c.startswith('s16aq35b_')
                or c.startswith('s16aq37b_')]
    fam_days = sum(_num(c).fillna(0) for c in fam_cols)
    fam_any = pd.concat([_num(c).notna() for c in fam_cols], axis=1).any(axis=1)
    fam_days = fam_days.where(fam_any.values, pd.NA)
    fam = pd.DataFrame({
        'i': hh.values, 'plot_id': plot.values,
        'source': LABOR_SOURCE_FAMILY,
        'PersonDays': fam_days.values, 'Wage': pd.NA,
        # GH #2142: the members' day cells, summed over the three phases
        'Derivation': line_keys(fam_days.notna().to_numpy(),
                                {MEMBER_DAY_SUM: True}).to_numpy(),
    })

    # hired: Σ(#workers × days) person-days, Σ wage, over phase × category
    hired_days = pd.Series(0.0, index=src.index, dtype='Float64')
    hired_wage = pd.Series(0.0, index=src.index, dtype='Float64')
    any_days = pd.Series(False, index=src.index)
    any_wage = pd.Series(False, index=src.index)
    for base in ['s16aq39', 's16aq41', 's16aq43']:
        for ac in [c for c in cols if c.startswith(base + 'a_')]:
            suf = ac[len(base + 'a'):]   # e.g. '_1' (keeps the underscore)
            bc, cc = base + 'b' + suf, base + 'c' + suf
            workers = _num(ac)
            days = _num(bc) if bc in cols else pd.Series(pd.NA, index=src.index, dtype='Float64')
            wage = _num(cc) if cc in cols else pd.Series(pd.NA, index=src.index, dtype='Float64')
            pd_cell = workers * days
            hired_days = hired_days.add(pd_cell.fillna(0))
            any_days = any_days | pd_cell.notna().values
            hired_wage = hired_wage.add(wage.fillna(0))
            any_wage = any_wage | wage.notna().values
    hired_days = hired_days.where(any_days.values, pd.NA)
    hired_wage = hired_wage.where(any_wage.values, pd.NA)
    hired = pd.DataFrame({
        'i': hh.values, 'plot_id': plot.values,
        'source': LABOR_SOURCE_HIRED,
        'PersonDays': hired_days.values, 'Wage': hired_wage.values,
        # GH #2142: a x b, registered against the printed total
        'Derivation': line_keys(hired_days.notna().to_numpy(),
                                {WORKERS_TIMES_DAYS: True}).to_numpy(),
    })

    return pd.concat([fam, hired], ignore_index=True)


def _finish_plot_labor(df, t):
    """Tag t, sum PersonDays / Wage within (t, i, plot, source) so the strata
    (family members, hired-worker categories, phases) collapse onto the
    natural (plot, source) item grain, drop placeholder rows, build the index.
    min_count=1 keeps an all-NA group NA rather than 0."""
    df = df.copy()
    df['t'] = t
    df['source'] = df['source'].astype('string')
    df['plot_id'] = df['plot_id'].astype('string')
    df['PersonDays'] = pd.to_numeric(df.get('PersonDays'), errors='coerce').astype('Float64')
    if 'Wage' not in df.columns:
        df['Wage'] = pd.NA
    df['Wage'] = pd.to_numeric(df['Wage'], errors='coerce').astype('Float64')
    df = df[df['i'].notna() & df['plot_id'].notna() & df['source'].notna()]
    by = ['t', 'i', 'plot_id', 'source']
    keys = union_line_keys(df, by)
    df = (df.groupby(by, dropna=False)[['PersonDays', 'Wage']]
            .sum(min_count=1)
            .reset_index())
    assert keys.index.equals(pd.MultiIndex.from_frame(df[by])), \
        'plot_labor: the keys and the sums are grouped differently'
    df['Derivation'] = keys.to_numpy()
    df = df[df['PersonDays'].notna() | df['Wage'].notna()]
    df = df.set_index(['t', 'i', 'plot_id', 'source'])
    return df


src = get_dataframe('../Data/s16a_me_gnb2018.dta', convert_categoricals=False)
df = plot_labor_ehcvm(src, '2018-19')
df = _finish_plot_labor(df, '2018-19')

assert len(df) > 0, 'plot_labor 2018-19 produced no rows'
to_parquet(df, 'plot_labor.parquet')

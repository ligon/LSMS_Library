"""Build plot_labor (item-level plot labor by source) for Mali EACI 2017-18.

GAP 3a (parity loop).  One row per (t, i, plot, source), source in
{family, hired, other}.

Sources (both at the plot grain):
  - eaci17_s11ep1.dta  post-planting (PP) plot-labor roster, s11e vars.
  - eaci17_s7ep2.dta   post-harvest (PH) plot-labor roster, s7e vars.

plot = "{field}_{parcel}" (s11eq01_s11eq02 for PP; s7eq01_s7eq02 for PH) —
the SAME plot id as crop_production / plot_inputs / plot_features.  i is
built from (grappe, exploitation) (the 2017-18 EACI household key).

REPORTED person-days per source only:
  PersonDays = persons * days-each, summed over the man/woman/child
               demographic splits and the two passages (PP + PH).
  Wage       = reported cash paid to hired labor (FCFA); NA for family/other.
  Derivation = ::plot_labor::workers-times-days on every row with days: the
               grids are headed "Effectif | Nbres Pers-Jours" (11E) or
               "Effectif | Personnes-Jours" (7E), and persons x
               the second column is served against that heading (ruling
               G9 Q1, 2026-12-20; mali.plot_labor_finalize carries the key);
               plus ::plot_labor::gate-overruled where a block gate
               (11E.04 / 06 / 08, 7E.04 to 7E.14, read as codes) says No
               beside a positive product of its own grid, which is served
               all the same (GH #2007, ruling G9 Q3: 1,510 post-planting
               11E.08 lines and 4 post-harvest ones).
NO total_labor_days / total_*_labor_days / hired_labor_value — those are
transformations over these rows.

Variable map traced from MLI_EACI2.do (WB harmonised plot-labor section):
  PP family (gate s11eq04): man s11eq05a1*s11eq05a2, woman s11eq05b1*05b2,
                            child s11eq05c1*05c2.
  PP hired  (gate s11eq06): man s11eq07a1*07a2 (wage s11eq07a3),
                            woman s11eq07b1*07b2 (wage s11eq07b3),
                            child s11eq07c1*07c2 (wage s11eq07c3).
  PP other  (gate s11eq08): man s11eq09a1*09a2, woman s11eq09b1*09b2,
                            child s11eq09c1*09c2.
  PH family: blocks q05 (a1/a2,b1/b2,c1/c2) and q11 (a1/a2,b1/b2,c1/c2).
  PH hired:  blocks q07 (a1/a2 wage a3; b...; c...) and q13 (a1/a2 wage a3;
             ...).  NB: the WB .do uses `s7eq13c1*s7eq13c3` for child days
             (c3 is the WAGE column) — a copy-paste slip; we use the
             consistent persons*days `s7eq13c1*s7eq13c2` so a wage value
             never leaks into PersonDays.
  PH other:  blocks q09 (a1/a2,b1/b2,c1/c2) and q15 (a1/a2,b1/b2,c1/c2).
"""
import sys

sys.path.append('../../_/')
import numpy as np
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.labor_days import (GATE_OVERRULED, WORKERS_TIMES_DAYS, line_keys,
                                     said_no_beside)
from mali import eaci17_i as mali_i, plot_labor_finalize

WAVE = '2017-18'


def _hhid(df):
    return df.apply(lambda r: mali_i(pd.Series([r['grappe'], r['exploitation']])), axis=1)


def _plot(df, fcol, pcol):
    f = df[fcol].astype('Int64').astype('string')
    p = df[pcol].astype('Int64').astype('string')
    return (f + '_' + p).where(f.notna() & p.notna(), pd.NA)


# EACI "Manquant" / refusal sentinels on the persons / days / wage
# components (cf. MLI_EACI2.do which clears 99/999/99999999 before forming
# persons*days).  Cleared at the COMPONENT level so a sentinel never
# multiplies into a spurious huge person-day total.
_SENTINELS = [99, 999, 9999, 99999, 999999, 9999999, 99999999]


def _num(df, col):
    if col in df.columns:
        s = pd.to_numeric(df[col], errors='coerce')
        return s.mask(s.isin(_SENTINELS))
    return pd.Series(pd.NA, index=df.index, dtype='Float64')


def _prod(df, persons_col, days_col):
    return _num(df, persons_col) * _num(df, days_col)


def _sumcols(*series):
    out = series[0]
    for s in series[1:]:
        out = out.add(s, fill_value=0)
    return out


def _keys(days, overruled=None):
    """Each line's registry key: every 11E / 7E grid is Effectif x a second
    column, served as workers x days against the printed "Pers-Jours"
    (ruling G9 Q1; ::plot_labor::workers-times-days).  A line whose block gate
    says No beside a positive product of its own grid is served the grid all
    the same (GH #2007) and also carries ::plot_labor::gate-overruled (ruling
    G9 Q3, rule (c) style)."""
    return line_keys(days.notna().to_numpy(),
                     {WORKERS_TIMES_DAYS: True, GATE_OVERRULED: overruled}).to_numpy()


def _block(df, q):
    """The three persons x days products (men, women, children) of grid *q*."""
    return pd.concat([_prod(df, f'{q}{c}1', f'{q}{c}2') for c in 'abc'], axis=1)


def _overruled(codes, df, *blocks):
    """True where some (gate, grid) block's gate, read as its code in *codes*,
    is No (2) beside a positive product of its own grid in *df* (GH #2007)."""
    out = np.zeros(len(df), dtype=bool)
    for gate, q in blocks:
        out |= said_no_beside(codes[gate], _block(df, q))
    return out


def _gate_codes(path, like):
    """The file's gates as codes (the read above labels them), row-aligned."""
    codes = get_dataframe(path, convert_categoricals=False)
    assert codes.index.equals(like.index) and len(codes) == len(like), path
    return codes


pieces = []

# ---------------- post-planting (PP) roster: s11e ------------------------
pp = get_dataframe('../Data/eaci17_s11ep1.dta').copy()
pp_codes = _gate_codes('../Data/eaci17_s11ep1.dta', pp)
pp['i'] = _hhid(pp)
pp['plot_id'] = _plot(pp, 's11eq01', 's11eq02')

fam = _sumcols(_prod(pp, 's11eq05a1', 's11eq05a2'),
               _prod(pp, 's11eq05b1', 's11eq05b2'),
               _prod(pp, 's11eq05c1', 's11eq05c2'))
pieces.append(pd.DataFrame({'t': WAVE, 'i': pp['i'], 'plot_id': pp['plot_id'],
                            'source': 'family', 'PersonDays': fam, 'Wage': pd.NA,
                            'Derivation': _keys(fam, _overruled(pp_codes, pp, ('s11eq04', 's11eq05')))}))

hir = _sumcols(_prod(pp, 's11eq07a1', 's11eq07a2'),
               _prod(pp, 's11eq07b1', 's11eq07b2'),
               _prod(pp, 's11eq07c1', 's11eq07c2'))
hir_wage = _sumcols(_num(pp, 's11eq07a3'), _num(pp, 's11eq07b3'),
                    _num(pp, 's11eq07c3'))
pieces.append(pd.DataFrame({'t': WAVE, 'i': pp['i'], 'plot_id': pp['plot_id'],
                            'source': 'hired', 'PersonDays': hir, 'Wage': hir_wage,
                            'Derivation': _keys(hir, _overruled(pp_codes, pp, ('s11eq06', 's11eq07')))}))

oth = _sumcols(_prod(pp, 's11eq09a1', 's11eq09a2'),
               _prod(pp, 's11eq09b1', 's11eq09b2'),
               _prod(pp, 's11eq09c1', 's11eq09c2'))
pieces.append(pd.DataFrame({'t': WAVE, 'i': pp['i'], 'plot_id': pp['plot_id'],
                            'source': 'other', 'PersonDays': oth, 'Wage': pd.NA,
                            'Derivation': _keys(oth, _overruled(pp_codes, pp, ('s11eq08', 's11eq09')))}))

# ---------------- post-harvest (PH) roster: s7e --------------------------
ph = get_dataframe('../Data/eaci17_s7ep2.dta').copy()
ph_codes = _gate_codes('../Data/eaci17_s7ep2.dta', ph)
ph['i'] = _hhid(ph)
ph['plot_id'] = _plot(ph, 's7eq01', 's7eq02')

ph_fam = _sumcols(_prod(ph, 's7eq05a1', 's7eq05a2'),
                  _prod(ph, 's7eq05b1', 's7eq05b2'),
                  _prod(ph, 's7eq05c1', 's7eq05c2'),
                  _prod(ph, 's7eq11a1', 's7eq11a2'),
                  _prod(ph, 's7eq11b1', 's7eq11b2'),
                  _prod(ph, 's7eq11c1', 's7eq11c2'))
pieces.append(pd.DataFrame({'t': WAVE, 'i': ph['i'], 'plot_id': ph['plot_id'],
                            'source': 'family', 'PersonDays': ph_fam, 'Wage': pd.NA,
                            'Derivation': _keys(ph_fam, _overruled(
                                ph_codes, ph, ('s7eq04', 's7eq05'), ('s7eq10', 's7eq11')))}))

ph_hir = _sumcols(_prod(ph, 's7eq07a1', 's7eq07a2'),
                  _prod(ph, 's7eq07b1', 's7eq07b2'),
                  _prod(ph, 's7eq07c1', 's7eq07c2'),
                  _prod(ph, 's7eq13a1', 's7eq13a2'),
                  _prod(ph, 's7eq13b1', 's7eq13b2'),
                  _prod(ph, 's7eq13c1', 's7eq13c2'))
ph_hir_wage = _sumcols(_num(ph, 's7eq07a3'), _num(ph, 's7eq07b3'),
                       _num(ph, 's7eq07c3'), _num(ph, 's7eq13a3'),
                       _num(ph, 's7eq13b3'), _num(ph, 's7eq13c3'))
pieces.append(pd.DataFrame({'t': WAVE, 'i': ph['i'], 'plot_id': ph['plot_id'],
                            'source': 'hired', 'PersonDays': ph_hir, 'Wage': ph_hir_wage,
                            'Derivation': _keys(ph_hir, _overruled(
                                ph_codes, ph, ('s7eq06', 's7eq07'), ('s7eq12', 's7eq13')))}))

ph_oth = _sumcols(_prod(ph, 's7eq09a1', 's7eq09a2'),
                  _prod(ph, 's7eq09b1', 's7eq09b2'),
                  _prod(ph, 's7eq09c1', 's7eq09c2'),
                  _prod(ph, 's7eq15a1', 's7eq15a2'),
                  _prod(ph, 's7eq15b1', 's7eq15b2'),
                  _prod(ph, 's7eq15c1', 's7eq15c2'))
pieces.append(pd.DataFrame({'t': WAVE, 'i': ph['i'], 'plot_id': ph['plot_id'],
                            'source': 'other', 'PersonDays': ph_oth, 'Wage': pd.NA,
                            'Derivation': _keys(ph_oth, _overruled(
                                ph_codes, ph, ('s7eq08', 's7eq09'), ('s7eq14', 's7eq15')))}))

df = pd.concat(pieces, ignore_index=True)
# _num masked each answer before the products were summed.
df = plot_labor_finalize(df, days_are_totals=True)

assert len(df) > 0, "plot_labor 2017-18 produced no rows"
assert df.index.is_unique, "Non-unique (t,i,plot,source) in plot_labor 2017-18"

to_parquet(df, 'plot_labor.parquet')

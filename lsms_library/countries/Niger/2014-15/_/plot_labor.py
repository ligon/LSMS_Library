"""Build plot_labor for Niger ECVMA 2014-15 (GAP 3, item-level).

Two source files (the WB ${lab_roster} / ${lab_roster2}):
  ECVMA2_AS2AP1.dta — post-planting (PP) plot labor.  Family days
    AS02AQ17B..AS02AQ22B; hired AS02AQ24{a gate / b,c,d days / e wage};
    other AS02AQ23{a gate / b,c,d days}.  plot = (AS01Q01, AS01Q03).
  ECVMA2_AS2AP2.dta — post-harvest (PH) plot labor, asked at two stages
    of the season on the same parcel row.  Sowing and upkeep: family days
    AS02AQ28B..33B; hired AS02AQ35{a/b-d/e}; mutual aid (Gayya, Bogou)
    AS02AQ34{a/b-d}.  Harvest: family days AS02AQ36B..41B; hired
    AS02AQ43{a/b-d/e}; mutual aid AS02AQ42{a/b-d} (GH #2013; questionnaire
    ecvma2_quest_ag_el_p2.pdf, 2A.42-2A.43, "sur cette parcelle pendant la
    période des récoltes").  plot = (AS02AQ01, AS02AQ03).  The mutual-aid
    outlay (34E, 42E: cash or food for helpers) is not a wage and is not read.

One row per (plot, source). Average repeated sowing/upkeep line totals
within a parcel and source before adding PP and harvest (GH #2249).
Use the full ECVMA2 household key including EXTENSION (GH #679), and
the same "{field}_{parcel}" plot_id as crop_production.
"""
from pathlib import Path

import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.derivations import union_keys
from lsms_library.labor_days import member_day_sum, union_line_keys

# Also loaded as a derivation module. Bind the same helpers as the script,
# independent of the caller's working directory.
_country = tools.get_formatting_functions(
    Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')
ecvma_labor_line_keys = _country['ecvma_labor_line_keys']
_HH = ['GRAPPE', 'MENAGE', 'EXTENSION']
_MEAN = 'Niger::plot_labor::preharvest-parcel-mean'


def _parcels(df, field, parcel):
    # Both 2014–15 passages use the three-component ECVMA key (#679).
    hh = df[_HH].apply(
        lambda r: _country['i'](pd.Series(
            [r['GRAPPE'], r['MENAGE'], r['EXTENSION']], index=_HH)),
        axis=1)
    plot = (df[field].map(tools.format_id).astype('string') + '_'
            + df[parcel].map(tools.format_id).astype('string'))
    return df.assign(t='2014-15', i=hh, plot_id=plot).set_index(['t', 'i', 'plot_id'])


def _rows(df, source, day_cols, gate_col=None, wage_col=None):
    cells = [_country['_coerce_days'](df[c]) for c in day_cols]
    days = member_day_sum(pd.concat(cells, axis=1))
    gate = None
    if gate_col is not None:
        gate = pd.to_numeric(df[gate_col], errors='coerce').astype(float)
        # Rule (c), ruling Q2 (2026-12-21): a No fills 0 only where every
        # cell is blank (a gate zero); beside recorded days the days are served.
        days = days.mask(gate.eq(2) & days.isna(), 0)
    wage = (_country['_coerce_wage'](df[wage_col]) if wage_col
            else pd.Series(index=df.index, dtype='Float64'))
    key = ecvma_labor_line_keys(cells, days, gate)
    return pd.DataFrame({
        'i': df.index.get_level_values('i'),
        'plot_id': df.index.get_level_values('plot_id'),
        'source': source,
        'PersonDays': days.array,
        'Wage': wage.array,
        'Derivation': key.to_numpy(),
    })


def inputs_preharvest(wave):
    """One row per original PH order, including blanks and both stages."""
    if wave != '2014-15':
        raise KeyError('The ECVMA2 parcel mean applies only to Niger 2014-15')
    path = Path(__file__).parent / '../Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2AP2.dta'
    ph = tools.get_dataframe(path, convert_categoricals=False)
    ids = _HH + ['AS02AQA', 'AS02AQ01', 'AS02AQ03']
    # format_id casts numeric identifiers to integers and i defaults a
    # missing extension to zero. Neither may merge distinct parcel reports.
    headers = ph[ids].apply(pd.to_numeric, errors='coerce')
    if (headers.empty or not headers.mod(1).eq(0).fillna(False).all().all()
            or not headers['EXTENSION'].isin([0, 1, 2]).all()
            or headers.duplicated(_HH + ['AS02AQA']).any()):
        raise ValueError('Niger 2014-15 2A needs complete integer parcel keys and unique household orders')
    # The order identifies the line, not a crop. Each page must refer to
    # that same line and parcel before we can use its labour answers.
    for page, order in zip(('05', '06', '07'), 'EFG'):
        for original, copy in [('AS02AQA', 'AS02AQ' + order),
                               ('AS02AQ01', 'AS02AQ01_' + page),
                               ('AS02AQ03', 'AS02AQ03_' + page)]:
            if not ph[original].eq(ph[copy]).fillna(False).all():
                raise ValueError('Niger 2014-15 2A order or parcel differs across pages')
    family = [f'AS02AQ{q}B' for q in (*range(28, 34), *range(36, 42))]
    others = [f'AS02AQ{q}{x}' for q in (34, 35, 42, 43) for x in 'ABCD']
    return _parcels(ph[ids + family + others + ['AS02AQ35E', 'AS02AQ43E']],
                    'AS02AQ01', 'AS02AQ03')


def derive_preharvest(ph):
    """Return the sowing/upkeep contribution by parcel and labour source.

    Average each endpoint over the lines that report it. Equal totals count
    once in the result, while A, A, B gives (2A + B)/3. A gate zero is a
    day report only. The harvest grids on these same lines stay additive.
    """
    lines = pd.concat([
        _rows(ph, 'family', ['AS02AQ28B', 'AS02AQ29B', 'AS02AQ30B',
                             'AS02AQ31B', 'AS02AQ32B', 'AS02AQ33B']),
        _rows(ph, 'hired', ['AS02AQ35B', 'AS02AQ35C', 'AS02AQ35D'],
              gate_col='AS02AQ35A', wage_col='AS02AQ35E'),
        _rows(ph, 'other', ['AS02AQ34B', 'AS02AQ34C', 'AS02AQ34D'],
              gate_col='AS02AQ34A'),
    ], ignore_index=True)
    by = ['i', 'plot_id', 'source']
    groups = lines.groupby(by, dropna=False)[['PersonDays', 'Wage']]
    result = groups.mean()
    result['Repeated'] = groups.count().ge(2).any(axis=1)
    result['Derivation'] = union_line_keys(lines, by)
    return result


def _build():
    pp = tools.get_dataframe('../Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2AP1.dta',
                             convert_categoricals=False)
    pp = _parcels(pp, 'AS01Q01', 'AS01Q03')
    ph = inputs_preharvest('2014-15')
    pre = derive_preharvest(ph)
    lines = pd.concat([
        _rows(pp, 'family', ['AS02AQ17B', 'AS02AQ18B', 'AS02AQ19B',
                             'AS02AQ20B', 'AS02AQ21B', 'AS02AQ22B']),
        _rows(pp, 'hired', ['AS02AQ24B', 'AS02AQ24C', 'AS02AQ24D'],
              gate_col='AS02AQ24A', wage_col='AS02AQ24E'),
        _rows(pp, 'other', ['AS02AQ23B', 'AS02AQ23C', 'AS02AQ23D'],
              gate_col='AS02AQ23A'),
        pre.reset_index(),
        # Harvest, including hired 2A.43, retains every line (GH #2013).
        _rows(ph, 'family', ['AS02AQ36B', 'AS02AQ37B', 'AS02AQ38B',
                             'AS02AQ39B', 'AS02AQ40B', 'AS02AQ41B']),
        _rows(ph, 'hired', ['AS02AQ43B', 'AS02AQ43C', 'AS02AQ43D'],
              gate_col='AS02AQ43A', wage_col='AS02AQ43E'),
        _rows(ph, 'other', ['AS02AQ42B', 'AS02AQ42C', 'AS02AQ42D'],
              gate_col='AS02AQ42A'),
    ], ignore_index=True)
    df = _country['_finish_plot_labor'](lines, '2014-15')
    # Let #2142 determine the final day origin first, including gate-only
    # parcels. A repeated pay report can also be the only endpoint present.
    repeated = df.index.droplevel('t').isin(pre.index[pre['Repeated']])
    df.loc[repeated, 'Derivation'] = df.loc[repeated, 'Derivation'].map(
        lambda key: union_keys([key, _MEAN]))
    assert len(df) and df.index.is_unique, 'Niger 2014-15 plot_labor needs unique plot/source rows'
    tools.to_parquet(df, 'plot_labor.parquet')


if __name__ == '__main__':
    _build()

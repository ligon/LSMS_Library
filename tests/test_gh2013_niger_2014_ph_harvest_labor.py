"""GH #2013: Niger ECVMA2 2014-15 ``plot_labor`` reads both post-harvest stages.

The PH agriculture questionnaire (``ecvma2_quest_ag_el_p2.pdf``) asks the
non-family blocks twice on the same parcel row: sowing and upkeep (2A.34
mutual aid, 2A.35 hired) and harvest (2A.42 mutual aid, 2A.43 hired, "sur
cette parcelle pendant la période des récoltes").  The wave script read only
the first stage.  Data-free: the real wave script runs on synthetic
AS2AP1/AS2AP2 frames, and a static check pins its PH blocks to 2011-12's.
"""
from __future__ import annotations

import ast
import runpy
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library.local_tools as tools


ROOT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Niger'
NA = np.nan

PP_COLS = (['GRAPPE', 'MENAGE', 'EXTENSION', 'AS01Q01', 'AS01Q03']
           + [f'AS02AQ{q}B' for q in range(17, 23)]
           + [f'AS02AQ23{x}' for x in 'ABCD'] + [f'AS02AQ24{x}' for x in 'ABCDE'])
PH_COLS = (['GRAPPE', 'MENAGE', 'EXTENSION', 'AS02AQ01', 'AS02AQ03']
           + ['AS02AQA', 'AS02AQE', 'AS02AQF', 'AS02AQG']
           + [f'AS02AQ{q}_{page}' for q in ('01', '03') for page in ('05', '06', '07')]
           + [f'AS02AQ{q}B' for q in [*range(28, 34), *range(36, 42)]]
           + [f'AS02AQ{q}{x}' for q in (34, 35, 42, 43) for x in 'ABCDE'])

# One parcel per case, all in one household.  Unlisted cells are blank.
CASES = {
    # Harvest hired only: the sowing gate says no.
    'q43_only': {'AS02AQ35A': 2, 'AS02AQ43A': 1, 'AS02AQ43B': 2, 'AS02AQ43C': 1,
                 'AS02AQ43D': 0, 'AS02AQ43E': 5000},
    # Harvest mutual aid only; its outlay (42E) is not a wage.
    'q42_only': {'AS02AQ34A': 2, 'AS02AQ42A': 1, 'AS02AQ42B': 4, 'AS02AQ42C': 0,
                 'AS02AQ42D': 1, 'AS02AQ42E': 3000},
    # Both stages, both sources.
    'both': {'AS02AQ35A': 1, 'AS02AQ35B': 2, 'AS02AQ35C': 0, 'AS02AQ35D': 0, 'AS02AQ35E': 1000,
             'AS02AQ43A': 1, 'AS02AQ43B': 1, 'AS02AQ43C': 0, 'AS02AQ43D': 0, 'AS02AQ43E': 2000,
             'AS02AQ34A': 1, 'AS02AQ34B': 1, 'AS02AQ34C': 0, 'AS02AQ34D': 0, 'AS02AQ34E': 500,
             'AS02AQ42A': 1, 'AS02AQ42B': 2, 'AS02AQ42C': 0, 'AS02AQ42D': 0, 'AS02AQ42E': 700},
    # Every gate says no: zero days, no wage.
    'skips': {'AS02AQ34A': 2, 'AS02AQ35A': 2, 'AS02AQ42A': 2, 'AS02AQ43A': 2},
    # Day sentinels 99/999 and the 999999 wage sentinel are not amounts.
    'sentinels': {'AS02AQ43A': 1, 'AS02AQ43B': 999, 'AS02AQ43C': 2, 'AS02AQ43E': 999999,
                  'AS02AQ42A': 1, 'AS02AQ42B': 99},
    # A parcel with no answers at all (the blank gates of the release).
    'blank': {},
}
EXPECTED = {  # (plot, source) -> (PersonDays, Wage)
    ('q43_only', 'hired'): (3, 5000),
    ('q42_only', 'other'): (5, NA),
    ('both', 'hired'): (3, 3000),
    ('both', 'other'): (3, NA),
    ('skips', 'hired'): (0, NA),
    ('skips', 'other'): (0, NA),
    ('sentinels', 'hired'): (2, NA),
}


def _frames():
    pp = pd.DataFrame([{c: NA for c in PP_COLS}])
    pp[['GRAPPE', 'MENAGE', 'EXTENSION', 'AS01Q01', 'AS01Q03']] = [1, 1, 0, 9, 9]
    rows = []
    for n, values in enumerate(CASES.values(), start=1):
        row = {c: NA for c in PH_COLS}
        row.update(GRAPPE=1, MENAGE=1, EXTENSION=0, AS02AQ01=1, AS02AQ03=n, **values)
        for order in 'AEFG':
            row['AS02AQ' + order] = n
        for page in ('05', '06', '07'):
            row['AS02AQ01_' + page], row['AS02AQ03_' + page] = 1, n
        rows.append(row)
    return pp, pd.DataFrame(rows, columns=PH_COLS)


def _run_script(monkeypatch, pp, ph):
    """Run the actual wave producer with invented passage frames only."""
    captured = {}

    def read(path, convert_categoricals=True, **kwargs):
        name = Path(path).name
        assert name in ('ECVMA2_AS2AP1.dta', 'ECVMA2_AS2AP2.dta'), name
        assert not convert_categoricals
        return (pp if name.endswith('AP1.dta') else ph).copy()

    def write(frame, path, **kwargs):
        assert path == 'plot_labor.parquet'
        captured['frame'] = frame

    monkeypatch.chdir(ROOT / '2014-15' / '_')
    monkeypatch.setattr(tools, 'get_dataframe', read)
    monkeypatch.setattr(tools, 'to_parquet', write)
    runpy.run_path(str(ROOT / '2014-15' / '_' / 'plot_labor.py'), run_name='__main__')
    return captured['frame']


def _build(monkeypatch):
    plots = {f'1_{n}': case for n, case in enumerate(CASES, start=1)}
    frame = _run_script(monkeypatch, *_frames()).reset_index()
    frame['case'] = frame['plot_id'].map(plots)
    return frame.set_index(['case', 'source'])[['PersonDays', 'Wage']]


def test_both_post_harvest_stages_are_read(monkeypatch):
    got = _build(monkeypatch)
    assert set(got.index) == set(EXPECTED)
    for key, (days, wage) in EXPECTED.items():
        assert got.loc[key, 'PersonDays'] == days, key
        if np.isnan(wage):
            assert pd.isna(got.loc[key, 'Wage']), key
        else:
            assert got.loc[key, 'Wage'] == wage, key


def _ph_blocks(wave):
    """(source, day columns, gate, wage) of each post-harvest `_rows` call."""
    tree = ast.parse((ROOT / wave / '_' / 'plot_labor.py').read_text())
    out = set()
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and getattr(node.func, 'id', None) == '_rows'):
            continue
        args = node.args
        source = (args[1].id.removeprefix('LABOR_SOURCE_').lower()
                  if isinstance(args[1], ast.Name) else args[1].value)
        days = next(a for a in args if isinstance(a, ast.List))
        cols = tuple(c.value.lower() for c in days.elts)
        if int(cols[0][6:8]) < 28:  # post-planting numbering differs by wave
            continue
        kw = {k.arg: k.value.value.lower() for k in node.keywords}
        out.add((source, cols, kw.get('gate_col'), kw.get('wage_col')))
    return out


def test_post_harvest_blocks_match_2011_12():
    # #2249 separates the two family lists before applying different
    # reductions. All twelve cells and the four non-family blocks survive.
    old = _ph_blocks('2011-12')
    sow = tuple(f'as02aq{q}b' for q in range(28, 34))
    harvest = tuple(f'as02aq{q}b' for q in range(36, 42))
    old.remove(('family', sow + harvest, None, None))
    assert len(old) == 4
    assert _ph_blocks('2014-15') == old | {
        ('family', sow, None, None), ('family', harvest, None, None)}

"""Uganda ``plantings``: the plot-crop roster, planted area and crop share (issue 2293).

The planted area is the whole plot's, repeated on each of its crops, so a sum
over crops double counts.  Failures print counts only.
"""
from __future__ import annotations

import importlib.util
import re
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import quantity_audit as qa
from lsms_library.countries.Uganda._ import uganda as ug

ROOT = Path(__file__).resolve().parents[1]
PLOT_VISIT = ['t', 'i', 'plot_id', 'season']


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2293', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC4A/4B')


# ---- synthetic ---------------------------------------------------------------

def _roster(season, rows):
    v = season.lower()
    names = ['hhid', 'parcelID', 'pltid', 'cropID', f's4{v}q07', f's4{v}q08', f's4{v}q09']
    return pd.DataFrame(rows, columns=names)


def _build(monkeypatch, a, b):
    monkeypatch.setattr(ug, '_crop_label_map', lambda: {
        130: 'Maize', 210: 'Beans', 811: 'Coffee', 812: 'Coffee'})
    return ug.plantings_for_wave('2018-19', {'A': _roster('A', a), 'B': _roster('B', b)},
                                 ug.PLANTING_COLMAPS['2018-19'])


A = [('x', 1, 1, 130, 2.0, 2, 60.0), ('x', 1, 1, 210, 2.0, 2, 40.0),
     ('x', 1, 2, 811, 1.0, 2, 50.0), ('x', 1, 2, 812, 1.0, 2, np.nan),
     ('x', 2, 1, 130, 0.5, 1, np.nan)]
B = [('x', 1, 1, 130, 1.5, 2, 30.0), ('x', 1, 1, 210, 1.5, 2, 70.0),
     ('x', 2, 1, 210, 0.5, 1, 100.0), ('x', 2, 2, 210, np.nan, np.nan, np.nan)]


def test_shares_kept_and_plot_counted_once_per_visit(monkeypatch):
    out = _build(monkeypatch, A, B)
    assert len(out) == len(A) + len(B) and out.index.is_unique
    plot = out.xs('x-1-1', level='plot_id')['percent_planted']
    assert plot.xs('A', level='season').tolist() == [60.0, 40.0]
    assert plot.xs('B', level='season').tolist() == [30.0, 70.0]
    area = out['PlotAreaPlanted'].groupby(PLOT_VISIT).first().groupby('season').sum()
    assert area.to_dict() == {'A': 3.5, 'B': 2.0}
    assert out['PlotAreaPlanted'].groupby('season').sum()['A'] == 6.5
    assert set(out['AreaUnit']) == {'acres'}


def test_several_harvest_conditions_do_not_repeat_the_planting(monkeypatch):
    """The harvest side has one row per condition; the planting stays one row."""
    out = _build(monkeypatch, A, B)
    key = ['t', 'i', 'plot_id', 'j', 'season']
    harvest = pd.DataFrame({'t': '2018-19', 'i': 'x', 'plot_id': 'x-1-1', 'j': 'Maize',
                            'season': 'A', 'condition': ['Fresh', 'Dry'], 'Quantity': [3., 4.]})
    harvested = harvest.set_index(key)['Quantity'].groupby(level=key).size()
    line = harvested.reindex(out.index.droplevel('production_obs'))
    assert len(line) == len(out) and line.notna().sum() == 1 and line.max() == 2


def test_missing_share_is_not_a_pure_stand(monkeypatch):
    out = _build(monkeypatch, A, B)
    missing = out[out['percent_planted'].isna()]
    assert missing['intercropped'].isna().sum() == 1
    assert missing['intercropped'].eq(True).sum() == 1
    assert missing['intercropped'].eq(False).sum() == 1
    pure = out[out['intercropped'].eq(False).fillna(False)]
    assert sorted(pure['percent_planted'].dropna()) == [100.0]     # as recorded, never filled


def test_varieties_with_one_label_stay_two_rows(monkeypatch):
    out = _build(monkeypatch, A, B)
    coffee = out.xs('Coffee', level='j')
    assert list(coffee.index.get_level_values('production_obs')) == [
        'reported:crop_code:811', 'reported:crop_code:812']


def test_disagreeing_areas_are_served_and_detectable(monkeypatch):
    rows = [*A[:1], ('x', 1, 1, 210, 9.0, 2, 40.0)]
    out = _build(monkeypatch, rows, B)
    answers = out['PlotAreaPlanted'].groupby(PLOT_VISIT).nunique()
    assert (answers > 1).sum() == 1
    assert sorted(out.xs('A', level='season')['PlotAreaPlanted']) == [2.0, 9.0]


@pytest.mark.parametrize('row, message', [
    (('x', 1, 1, 999, 2.0, 2, 60.0), 'unknown crop code'),
    (('x', 1, 1, np.nan, 2.0, 2, 60.0), 'unknown crop code'),
    (('x', np.nan, 1, 130, 2.0, 2, 60.0), 'missing household, parcel or plot'),
    (('x', 1, 1, 130, 2.0, 3, 60.0), 'unknown crop stand code'),
    (A[0], '1 repeated roster line'),
])
def test_a_line_it_cannot_read_stops_the_build(monkeypatch, row, message):
    with pytest.raises(ValueError, match=message):
        _build(monkeypatch, [*A, row], B)


def test_a_renamed_source_column_stops_the_build(monkeypatch):
    bad = {**ug.PLANTING_COLMAPS['2018-19']['A'], 'area': 's4aq7'}
    with pytest.raises(ug.CropColmapError):
        ug.plantings_for_wave('2018-19', {'A': _roster('A', A)}, {'A': bad})


# ---- the quantity screen -----------------------------------------------------

def _screen_frame(areas, crops=1, season='A'):
    """One plot per area, each with ``crops`` rows."""
    return pd.DataFrame([
        {'t': 'w', 'i': f'h{season}{n}', 'plot_id': 'p', 'j': f'c{c}', 'season': season,
         'PlotAreaPlanted': a}
        for n, a in enumerate(areas) for c in range(crops)])


def _audit(frame):
    frame = frame.set_index(['t', 'i', 'plot_id', 'j', 'season'])
    return qa.audit_quantities(frame, 'PlotAreaPlanted', country='Uganda', table='plantings')


def test_screen_names_a_plot_once_however_many_crops():
    [report] = _audit(_screen_frame([1.0] * 40 + [500.0], crops=3))
    assert report['n_implausible'] == 1
    assert report['offenders'][0]['season'] == 'A'


def test_a_plot_with_many_crops_does_not_set_the_scale():
    """Six plots of 50 with 20 crops each: by rows the p90 is 50, by plots 1."""
    frame = pd.concat([_screen_frame([1.0] * 80 + [101.0]),
                       _screen_frame([50.0] * 6, crops=20).assign(i=lambda d: 'big' + d['i'])])
    [report] = _audit(frame)
    assert report['offenders'][0]['reference'] == 1.0


def test_a_second_different_value_on_a_plot_is_judged():
    frame = _screen_frame([1.0] * 40, crops=2)
    frame.loc[1, 'PlotAreaPlanted'] = 800.0
    [report] = _audit(frame)
    assert report['offenders'][0]['value'] == 800.0


def test_visits_are_not_pooled():
    frame = pd.concat([_screen_frame([1.0] * 40 + [150.0]),
                       _screen_frame([20.0] * 400, season='B')])
    [report] = _audit(frame)
    assert report['offenders'][0]['season'] == 'A'


# ---- the released files ------------------------------------------------------

@pytest.fixture(scope='module')
def served():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        frame = ll.Country('Uganda').plantings()
    named = [w for w in caught if issubclass(w.category, qa.QuantityImplausibleWarning)
             and 'PlotAreaPlanted' in str(w.message)]
    return frame, len(named)


@needs_data
def test_rows_and_answers_by_wave_and_visit(served):
    frame, _ = served
    assert list(frame.index.names) == ['t', 'v', 'i', 'plot_id', 'j', 'season', 'production_obs']
    assert frame.index.is_unique
    by = frame.groupby(['t', 'season'])
    keys = [('2018-19', 'A'), ('2018-19', 'B'), ('2019-20', 'A'), ('2019-20', 'B')]
    assert by.size().to_dict() == dict(zip(keys, (8776, 7063, 8429, 9356)))
    areas = by['PlotAreaPlanted'].count()
    assert [int(areas[k]) for k in keys[:2]] == [8715, 6981]
    stand = frame['intercropped']
    counts = {(k, s): int((stand.eq(s).fillna(False)
                           & (frame.index.get_level_values('t') == k[0])
                           & (frame.index.get_level_values('season') == k[1])).sum())
              for k in keys[:2] for s in (True, False)}
    assert list(counts.values()) == [4388, 4033, 3564, 3490]


@needs_data
def test_shares_as_recorded(served):
    frame, _ = served
    wave = frame.xs('2018-19', level='t')
    for season, mixed_missing, pure_100 in (('A', 7, 0), ('B', 23, 2958)):
        visit = wave.xs(season, level='season')
        mixed = visit['intercropped'].eq(True).fillna(False)
        pure = visit['intercropped'].eq(False).fillna(False)
        assert int(visit.loc[mixed, 'percent_planted'].isna().sum()) == mixed_missing
        assert int(visit.loc[pure, 'percent_planted'].eq(100).sum()) == pure_100
        assert int(visit.loc[pure, 'percent_planted'].notna().sum()) == pure_100


@needs_data
def test_the_guide_counts_each_plot_once(served):
    """Run the guide's own code: one area per plot and visit, not per crop."""
    frame, _ = served
    text = (ROOT / 'docs/guide/plantings.md').read_text(encoding='utf-8')
    first, second = re.findall(r'```python\n(.*?)```', text, flags=re.S)
    scope = {}
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        exec(first, scope)
        exec(second, scope)
    once = {k: round(float(x)) for k, x in scope['total'].items()}
    assert once == {('2018-19', 'A'): 4114, ('2018-19', 'B'): 3722,
                    ('2019-20', 'A'): 4291, ('2019-20', 'B'): 4828}
    assert len(scope['disagree']) == 0
    area = frame['PlotAreaPlanted']
    rows = area[area.lt(50).fillna(False)].groupby(['t', 'season']).sum()
    assert [round(float(x)) for x in rows] == [6461, 5522, 6669, 7464]


@needs_data
def test_extremes_are_served_and_named(served):
    frame, warned = served
    area = frame['PlotAreaPlanted'].groupby(PLOT_VISIT).first()
    assert int(area.isin([2017, 2018]).sum()) == 4
    assert warned > 0
    reports = [r for r in qa.quantity_reports(country='Uganda', table='plantings')]
    assert reports and {r['wave'] for r in reports} == {'2018-19'}
    flagged = {(o['season'], o['value']) for r in reports for o in r['offenders']}
    assert {s for s, x in flagged if x in (2017.0, 2018.0)} == {'A', 'B'}


@needs_data
def test_plantings_without_a_harvest_line_are_kept(served):
    frame, _ = served
    key = ['i', 'plot_id', 'j', 'season']
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        harvest = ll.Country('Uganda').crop_production(waves=['2018-19'])
    planted = frame.xs('2018-19', level='t').reset_index()[key]
    lines = planted.merge(harvest.reset_index()[key].drop_duplicates(), how='left',
                          on=key, indicator=True)
    without = lines['_merge'].eq('left_only').groupby(lines['season']).sum()
    assert len(lines) == 8776 + 7063
    assert int(without['A']) > 1500

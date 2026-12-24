"""Uganda ``plantings``: the plot-crop roster, planted area and crop share (issue 2293).

The planted area is the whole plot's, repeated on each of its crops, so a sum
over crops double counts.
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
HA = ug.HECTARES_PER_ACRE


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
    assert area.to_dict() == pytest.approx({'A': 3.5 * HA, 'B': 2.0 * HA})
    assert out['PlotAreaPlanted'].groupby('season').sum()['A'] == pytest.approx(6.5 * HA)
    assert set(out['AreaUnit']) == {'acres'}


def test_hectares_divided_by_the_factor_are_the_recorded_acres(monkeypatch):
    out = _build(monkeypatch, A, B)
    recorded = [row[4] for row in A + B]
    assert HA == pytest.approx(0.404685642)
    acres = (out['PlotAreaPlanted'] / HA).astype(float).tolist()
    assert acres == pytest.approx(recorded, nan_ok=True)
    assert set(out['AreaUnit']) == {'acres'}


def test_several_harvest_conditions_do_not_repeat_the_planting(monkeypatch):
    """The harvest side has one row per condition; the planting stays one row."""
    out = _build(monkeypatch, A, B)
    key = ['t', 'i', 'plot_id', 'j', 'season']
    harvest = pd.DataFrame({'t': '2018-19', 'i': 'x', 'plot_id': 'x-1-1', 'j': 'Maize',
                            'season': 'A', 'condition': ['Fresh', 'Dry'], 'Quantity': [3., 4.]})
    harvested = harvest.set_index(key)['Quantity'].groupby(level=key).size()
    line = harvested.reindex(out.index.droplevel('planting_obs'))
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
    assert list(coffee.index.get_level_values('planting_obs')) == [
        'reported:crop_code:811', 'reported:crop_code:812']


def test_planting_obs_is_registered_like_the_other_obs_levels():
    from lsms_library.feature import _canonical_index_levels, _missing_level_sentinels
    assert _canonical_index_levels('plantings') == [
        't', 'v', 'i', 'plot_id', 'j', 'season', 'planting_obs']
    assert _missing_level_sentinels('plantings') == {
        'season': 'unknown_season', 'planting_obs': 'unresolved_observation'}


def test_disagreeing_areas_are_served_and_detectable(monkeypatch):
    rows = [*A[:1], ('x', 1, 1, 210, 9.0, 2, 40.0)]
    out = _build(monkeypatch, rows, B)
    answers = out['PlotAreaPlanted'].groupby(PLOT_VISIT).nunique()
    assert (answers > 1).sum() == 1
    assert sorted(out.xs('A', level='season')['PlotAreaPlanted']) == pytest.approx([2 * HA, 9 * HA])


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
    assert (report['rows'], report['n_judged']) == (123, 41)


def test_the_warning_counts_plots_not_rows():
    frame = pd.concat([_screen_frame([1.0] * 40 + [500.0, None], crops=3),
                       _screen_frame([1.0] * 50, crops=2).assign(t='other')])
    frame = frame.set_index(['t', 'i', 'plot_id', 'j', 'season'])
    with pytest.warns(qa.QuantityImplausibleWarning, match=r'w: 1 of 41 plot\(s\) ') as caught:
        # Not 'Uganda': the reports of a process are kept by country.
        qa.check_quantities(frame, country='Testland', table='plantings')
    assert len(caught) == 1


def test_the_verdict_marks_one_row_of_a_plot():
    frame = _screen_frame([1.0] * 40 + [500.0], crops=3)
    assert qa.implausible_quantities(frame, 'PlotAreaPlanted', table='plantings').sum() == 1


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

KEYS = [('2018-19', 'A'), ('2018-19', 'B'), ('2019-20', 'A'), ('2019-20', 'B')]
LINE = ['t', 'i', 'plot_id', 'j', 'season']


def _by_visit(series):
    """Counts of a True/False series, in the order of KEYS."""
    got = series.fillna(False).astype(bool).groupby(['t', 'season']).sum()
    return [int(got.get(k, -1)) for k in KEYS]


def _differs_from_raw(frame):
    """Per KEYS: values that, divided by the factor, are not the file's acres."""
    from lsms_library.local_tools import get_dataframe
    files = {'2018-19': 'AGSEC4{season}.dta', '2019-20': 'Agric/agsec4{visit}.dta'}
    acres, out = (frame['PlotAreaPlanted'] / HA).astype(float), []
    for t, season in KEYS:
        raw = get_dataframe(f'Uganda/{t}/Data/' + files[t].format(season=season,
                            visit=season.lower()), convert_categoricals=False)
        raw = np.sort(raw[ug.PLANTING_COLMAPS[t][season]['area']].dropna().to_numpy(float))
        got = np.sort(acres.xs((t, season), level=('t', 'season')).dropna().to_numpy())
        out.append(int((~np.isclose(got, raw)).sum()) if len(got) == len(raw) else -1)
    return out


class _Served:
    """Counts and totals by wave and visit of the served table."""

    def __init__(self):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            frame = ll.Country('Uganda').plantings()
            harvest = ll.Country('Uganda').crop_production(waves=['2018-19'])
        self.warned = sum('PlotAreaPlanted' in str(w.message) for w in caught
                          if issubclass(w.category, qa.QuantityImplausibleWarning))
        self.named = sum(r['n_implausible'] for r in qa.quantity_reports('Uganda', 'plantings'))
        self.levels, self.columns = sorted(frame.index.names), list(frame.columns)
        assert self.levels == sorted([*LINE, 'v', 'planting_obs'])
        assert self.columns == ['PlotAreaPlanted', 'AreaUnit', 'intercropped', 'percent_planted']
        self.unique = bool(frame.index.is_unique)
        self.units = set(frame['AreaUnit'])
        area, share = frame['PlotAreaPlanted'], frame['percent_planted']
        mixed, pure = (frame['intercropped'].eq(x).fillna(False) for x in (True, False))
        self.n = {name: _by_visit(flag) for name, flag in {
            'rows': area.eq(area) | area.isna(), 'areas': area.notna(),
            'mixed': mixed, 'pure': pure, 'mixed without share': mixed & share.isna(),
            'pure with share': pure & share.notna(), 'pure at 100': pure & share.eq(100)}.items()}
        rows = area[area.lt(20).fillna(False)].groupby(['t', 'season']).sum()
        self.hectares_over_rows = [round(float(rows[k])) for k in KEYS]
        plots = area.groupby(PLOT_VISIT).first()
        self.years = _by_visit((plots / HA).round(6).isin([2017, 2018]))
        self.large_unflagged = _by_visit((plots / HA).round(6).between(60, 100))
        self.pure_with_crops = _by_visit(pure.groupby(PLOT_VISIT).any()
                                         & (pure.groupby(PLOT_VISIT).size() > 1))
        self.raw_differs = _differs_from_raw(frame)
        harvest_levels = list(harvest.index.names)
        assert set(LINE) <= set(harvest_levels)
        planted = frame.reset_index()[LINE].query("t == '2018-19'")
        lines = planted.merge(harvest.reset_index()[LINE].drop_duplicates(), how='left',
                              on=LINE, indicator=True)
        unharvested = lines['_merge'].eq('left_only').groupby(lines['season']).sum()
        self.unharvested = {k: int(x) for k, x in unharvested.items()}

    def __repr__(self):
        return '<served plantings>'


@pytest.fixture(scope='module')
def served():
    return _Served()


@needs_data
def test_rows_and_answers_by_wave_and_visit(served):
    assert served.unique and served.units == {'acres'}
    assert served.n['rows'] == [8776, 7063, 8429, 9356]
    assert served.n['areas'][:2] == [8715, 6981]
    assert served.n['mixed'][:2] == [4388, 3564]
    assert served.n['pure'][:2] == [4033, 3490]


@needs_data
def test_served_hectares_are_the_files_acres(served):
    assert served.raw_differs == [0, 0, 0, 0]


@needs_data
def test_shares_as_recorded(served):
    assert served.n['mixed without share'] == [7, 23, 0, 3]
    assert served.n['pure with share'] == [0, 2958, 0, 0]
    assert served.n['pure at 100'] == [0, 2958, 0, 0]


@needs_data
def test_the_guide_counts_each_plot_once(served):
    """Run the guide's own code: one area per plot and visit, not per crop."""
    text = (ROOT / 'docs/guide/plantings.md').read_text(encoding='utf-8')
    scope = {}
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        for block in re.findall(r'```python\n(.*?)```', text, flags=re.S):
            exec(block, scope)
    once = [round(float(scope['total'][k])) for k in KEYS]
    assert once == [1665, 1506, 1737, 1954]
    assert served.hectares_over_rows == [2615, 2235, 2699, 3021]
    disagree = len(scope['disagree'])
    assert disagree == 0


@needs_data
def test_extremes_are_served_and_named(served):
    assert served.years == [3, 1, 0, 0]
    assert served.warned > 0
    named = {(r['wave'], o['season']): 0 for r in qa.quantity_reports('Uganda', 'plantings')
             for o in r['offenders'] if round(o['value'] / HA, 6) in (2017, 2018)}
    assert sorted(named) == KEYS[:2]
    assert served.named == 4
    # GH #2293 review: 60 to 100 acres, below the screen's 100 hectares, so not flagged.
    assert served.large_unflagged == [6, 1, 0, 0]


@needs_data
def test_a_pure_stand_can_list_several_crops(served):
    assert served.pure_with_crops == [106, 5, 1, 0]


@needs_data
def test_plantings_without_a_harvest_line_are_kept(served):
    assert served.unharvested == {'A': 1653, 'B': 22}

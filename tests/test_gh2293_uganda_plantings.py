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


REFS = {'A': 'dvc:AGSEC4A.dta:abc', 'B': 'dvc:AGSEC4B.dta:def'}


def _build_older(monkeypatch, a, b=(), refs=REFS, t='2015-16'):
    """One of the rounds that pass source references."""
    monkeypatch.setattr(ug, '_crop_label_map', lambda: {
        130: 'Maize', 210: 'Beans', 930: 'Fallow', 960: 'Plantation Trees', 990: 'Other Forest',
        890: 'Other Crop'})
    cm = ug.PLANTING_COLMAPS[t]
    names = ['hhid', 'parcel', 'plot', 'crop', 'area', 'stand', 'share']
    if 'text' in cm['A']:
        names.append('text')
        a, b = ([row if len(row) == 8 else (*row, '') for row in rows] for rows in (a, b))
    rosters = {s: pd.DataFrame(list(rows), columns=[cm[s][k] for k in names])
               for s, rows in (('A', a), ('B', b))}
    if t == '2005-06':
        rosters['B']['a4bq3a'] = np.nan
    return ug.plantings_for_wave(t, rosters, cm, source_refs=refs)


def test_a_line_without_a_plot_or_a_crop_is_served_as_unknown(monkeypatch):
    a = [('x', 1, 1, 130, 2.0, 1, np.nan), ('x', 1, np.nan, 210, 1.0, 1, np.nan),
         ('x', 1, 2, 0, 0.6, 2, 20.0), ('x', 1, 3, np.nan, 0.5, 1, np.nan)]
    out = _build_older(monkeypatch, a).reset_index()
    assert out['plot_id'].tolist() == ['x-1-1', 'unknown_plot', 'x-1-2', 'x-1-3']
    assert out['j'].tolist() == ['Maize', 'Beans', 'unknown_crop', 'unknown_crop']
    assert out['planting_obs'].tolist() == [
        'reported:crop_code:130', 'reported:crop_code:210', 'reported:crop_code:0',
        'missing-id:row:dvc:AGSEC4A.dta:abc:3']


def test_every_member_of_a_repeated_identity_takes_its_file_row(monkeypatch):
    a = [('x', 1, 1, 130, 2.0, 2, 10.0), ('x', 1, 1, 210, 2.0, 2, 60.0),
         ('x', 1, 1, 130, 2.0, 2, 30.0),
         ('x', np.nan, 1, 130, 1.0, 1, np.nan), ('x', 2, np.nan, 130, 3.0, 1, np.nan)]
    out = _build_older(monkeypatch, a)
    assert out.index.is_unique and out['percent_planted'].tolist()[:3] == [10.0, 60.0, 30.0]
    row = 'reported:crop_code:130/row:dvc:AGSEC4A.dta:abc:'
    assert out.index.get_level_values('planting_obs').tolist() == [
        row + '0', 'reported:crop_code:210', row + '2', row + '3', row + '4']


def test_a_line_with_no_crop_and_no_answer_is_left_out(monkeypatch):
    blank = (np.nan,) * 3
    a = [('x', 1, 1, 130, *blank), ('x', 1, 2, np.nan, *blank), ('x', 1, 3, 210, 1.0, 1, np.nan)]
    out = _build_older(monkeypatch, a)
    assert out.index.get_level_values('plot_id').tolist() == ['x-1-1', 'x-1-3']
    assert out.iloc[0].drop('AreaUnit').isna().all()


def test_land_without_a_crop_is_left_out_and_planted_trees_stay(monkeypatch):
    a = [('x', 1, n, code, 1.0, 1, np.nan) for n, code in enumerate([130, 930, 960, 990])]
    out = _build_older(monkeypatch, a, t='2010-11')
    assert out.index.get_level_values('j').tolist() == ['Maize', 'Plantation Trees', 'Other Forest']
    assert ug._PLANTING_LAND_USE == (910, 920, 930, 940, 950)


def test_a_code_no_list_has_is_an_unknown_crop_in_one_roster_only(monkeypatch):
    blank = (np.nan,) * 3
    rows = [('x', 1, 1, 621, 1.0, 1, np.nan), ('x', 1, 2, 42, *blank), ('x', 1, 3, 130, *blank)]
    out = _build_older(monkeypatch, [], rows, t='2009-10')
    assert out.reset_index()[['j', 'planting_obs']].values.tolist() == [
        ['unknown_crop', 'reported:crop_code:621'], ['Maize', 'reported:crop_code:130']]
    with pytest.raises(ValueError, match='unknown crop code'):
        _build_older(monkeypatch, rows, t='2009-10')


@pytest.mark.parametrize('rows, refs, message', [
    ([(np.nan, 1, 1, 130, 2.0, 2, 60.0)], REFS, 'missing household'),
    ([('x', 1, 1, 999, 2.0, 2, 60.0)], REFS, 'unknown crop code'),
    ([('x', 1, 1, 130, 2.0, 3, 60.0)], REFS, 'unknown crop stand code'),
    ([A[0], A[0]], {**REFS, 'A': 'missing:AGSEC4A.dta'}, '1 repeated roster line'),
])
def test_what_still_stops_the_older_rounds(monkeypatch, rows, refs, message):
    with pytest.raises(ValueError, match=message):
        _build_older(monkeypatch, rows, refs=refs)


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


def _uneven(frame):
    frame = frame.set_index(['t', 'i', 'plot_id', 'j', 'season'],
                            append='country' in frame.index.names)
    return qa.audit_uneven_plot_areas(frame, country='Uganda', table='plantings')


def test_the_uneven_screen_counts_plots_with_several_areas():
    frame = pd.concat([_screen_frame([1.0, 2.0, 3.0, None], crops=3),
                       _screen_frame([1.0] * 5, crops=2).assign(t='other')], ignore_index=True)
    frame.loc[1, 'PlotAreaPlanted'] = 4.0                        # one plot, 1 and 4
    frame.loc[4, 'PlotAreaPlanted'] = None                       # a gap is no disagreement
    pooled = _screen_frame([5.0, 6.0]).assign(i='h', plot_id='unknown_plot', t='w')
    [report] = _uneven(pd.concat([frame, pooled], ignore_index=True))
    assert (report['wave'], report['n_implausible'], report['n_judged']) == ('w', 1, 3)
    [plot] = report['offenders']
    assert (plot['i'], plot['season'], plot['reference'], plot['value']) == ('hA0', 'A', 1.0, 4.0)


def test_one_plot_with_another_area_at_the_other_visit_is_not_uneven():
    frame = pd.concat([_screen_frame([1.0]), _screen_frame([2.0], season='B').assign(i='hA0')])
    assert _uneven(frame) == []


def test_the_uneven_screen_keeps_countries_apart():
    """The same household and plot ids in two countries are two plots."""
    a = _screen_frame([1.0, 2.0], crops=2).assign(country='A')
    b = _screen_frame([5.0, 6.0], crops=2).assign(country='B')
    assert _uneven(pd.concat([a, b]).set_index('country', append=True)) == []
    b.loc[1, 'PlotAreaPlanted'] = 7.0
    [report] = _uneven(pd.concat([a, b]).set_index('country', append=True))
    assert (report['country'], report['n_implausible'], report['n_judged']) == ('B', 1, 2)


def test_visits_are_not_pooled():
    frame = pd.concat([_screen_frame([1.0] * 40 + [150.0]),
                       _screen_frame([20.0] * 400, season='B')])
    [report] = _audit(frame)
    assert report['offenders'][0]['season'] == 'A'


# ---- the released files ------------------------------------------------------

WAVES = ['2005-06', '2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20']
KEYS = [(t, season) for t in WAVES for season in 'AB']
LINE = ['t', 'i', 'plot_id', 'j', 'season']
UNEVEN = 'uneven-plot-area'


def _level(frame, name):
    return pd.Series(frame.index.get_level_values(name), index=frame.index).astype('string')


def _by_visit(series):
    """Counts of a True/False series, in the order of KEYS."""
    got = series.fillna(False).astype(bool).groupby(['t', 'season']).sum()
    return [int(got.get(k, -1)) for k in KEYS]


def _differs_from_raw(frame):
    """Per KEYS: values that, divided by the factor, are not the file's acres."""
    from lsms_library.local_tools import get_dataframe
    acres, out = (frame['PlotAreaPlanted'] / HA).astype(float), []
    for t, season in KEYS:
        name = f'Agric/agsec4{season.lower()}.dta' if t == '2019-20' else f'AGSEC4{season}.dta'
        raw = get_dataframe(f'Uganda/{t}/Data/{name}', convert_categoricals=False)
        cm = ug.PLANTING_COLMAPS[t][season]
        raw = raw[~raw[cm['crop']].isin(ug._PLANTING_LAND_USE)]
        if 'text' in cm:
            text = raw[cm['text']].astype(str).str.strip().str.lower()
            crop = raw[cm['crop']].isin(list(ug._crop_label_map())) & raw[cm['crop']].ne(890)
            raw = raw[crop | ~text.isin(ug._PLANTING_LAND_USE_TEXTS)]
        if (t, season) == ('2005-06', 'B'):
            expected = np.sort(raw['a4bq3a'].dropna().to_numpy(float)) * HA
            gps = frame['PlotAreaPlantedGPS'].xs((t, season), level=('t', 'season'))
            assert np.array_equal(np.sort(gps.dropna().to_numpy(float)), expected)
        raw = np.sort(raw[cm['area']].dropna().to_numpy(float))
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
            farm = ll.Country('Uganda').crop_production(waves=['2005-06']).reset_index()
            seeds = ll.Country('Uganda').plot_inputs(waves=['2013-14']).reset_index()['j']
        self.seed_labels = {x: int(seeds.eq(x).sum()) for x in ('Watermelon', '790')}
        self.uneven_warned = sum(issubclass(w.category, qa.UnevenPlotAreaWarning) for w in caught)
        self.warned = sum('PlotAreaPlanted' in str(w.message) for w in caught
                          if w.category is qa.QuantityImplausibleWarning)
        reports = qa.quantity_reports('Uganda', 'plantings')
        self.named = {r['wave']: r['n_implausible'] for r in reports if r['site'] != UNEVEN}
        self.uneven = {r['wave']: r['n_implausible'] for r in reports if r['site'] == UNEVEN}
        self.levels, self.columns = sorted(frame.index.names), list(frame.columns)
        assert self.levels == sorted([*LINE, 'v', 'planting_obs'])
        assert self.columns == ['PlotAreaPlanted', 'AreaUnit', 'intercropped', 'percent_planted',
                                'PlotAreaPlantedGPS']
        self.unique = bool(frame.index.is_unique)
        self.units = set(frame['AreaUnit'])
        area, share = frame['PlotAreaPlanted'], frame['percent_planted']
        gps = frame['PlotAreaPlantedGPS']
        mixed, pure = (frame['intercropped'].eq(x).fillna(False) for x in (True, False))
        self.n = {name: _by_visit(flag) for name, flag in {
            'rows': area.eq(area) | area.isna(), 'areas': area.notna(),
            'gps': gps.notna(), 'gps only': gps.notna() & area.isna(),
            'gps zero': gps.eq(0), 'gps zero with positive estimate': gps.eq(0) & area.gt(0),
            'mixed': mixed, 'pure': pure, 'mixed without share': mixed & share.isna(),
            'pure with share': pure & share.notna(), 'pure at 100': pure & share.eq(100),
            'unknown plot': _level(frame, 'plot_id').eq('unknown_plot'),
            'unknown crop': _level(frame, 'j').eq('unknown_crop'),
            'watermelon': _level(frame, 'j').eq('Watermelon'),
            'file row': _level(frame, 'planting_obs').str.contains('/row:')}.items()}
        rows = area[area.lt(20).fillna(False)].groupby(['t', 'season']).sum()
        self.hectares_over_rows = [round(float(rows[k])) for k in KEYS]
        plots = area.groupby(PLOT_VISIT).first()
        self.left_out, self.left_out_b = {}, {}
        for name in ('empty-lines-left-out', 'land-use-lines-left-out'):
            omitted = ll.Country('Uganda').derivation_inputs(f'Uganda::plantings::{name}')
            self.left_out[name] = omitted.groupby('t').size().to_dict()
            early = omitted.xs('2005-06', level='t')
            readings = early.loc[early['season'].eq('B'), 'a4bq3a']
            self.left_out_b[name] = (len(readings), readings.count())
        answered = pd.DataFrame({'ok': mixed & share.notna(), 'share': share})[
            _level(frame, 'plot_id').ne('unknown_plot')].groupby(PLOT_VISIT)
        full = answered['ok'].all()
        self.full_shares = list(zip(
            _by_visit(full & answered['share'].sum().astype(float).round(3).eq(100)), _by_visit(full)))
        self.years = _by_visit((plots / HA).round(6).isin([2017, 2018]))
        self.large_unflagged = _by_visit((plots / HA).round(6).between(60, 100))
        by_plot = pure[_level(frame, 'plot_id').ne('unknown_plot')].groupby(PLOT_VISIT)
        self.pure_with_crops = _by_visit(by_plot.any() & (by_plot.size() > 1))
        self.raw_differs = _differs_from_raw(frame)
        harvest_levels = list(harvest.index.names)
        assert set(LINE) <= set(harvest_levels)
        planted = frame.reset_index()[LINE].query("t == '2018-19'")
        lines = planted.merge(harvest.reset_index()[LINE].drop_duplicates(), how='left',
                              on=LINE, indicator=True)
        unharvested = lines['_merge'].eq('left_only').groupby(lines['season']).sum()
        self.unharvested = {k: int(x) for k, x in unharvested.items()}
        self.farm_plots = set(farm['plot_id'])
        key = ['i', 'j', 'season']
        lines = frame.reset_index().query("t == '2005-06'")[key].merge(
            farm[key].drop_duplicates(), how='left', on=key, indicator=True)
        self.with_farm_harvest = {
            k: int(x) for k, x in lines['_merge'].eq('both').groupby(lines['season']).sum().items()}

    def __repr__(self):
        return '<served plantings>'


@pytest.fixture(scope='module')
def served():
    return _Served()


@needs_data
def test_rows_and_answers_by_wave_and_visit(served):
    assert served.unique and served.units == {'acres'}
    assert served.n['rows'] == [12664, 15408, 12175, 10853, 11662, 9421, 10933, 9059, 10550, 9144, 10823, 9691, 8776, 7063, 8429, 9356]
    assert served.n['areas'][:14] == [12570, 15351, 11951, 10707, 11631, 9368, 10933, 9031, 10550, 9133, 10823, 9678, 8715, 6981]
    assert served.n['mixed'][:14] == [7981, 10360, 7046, 5672, 6845, 5020, 6379, 4835, 5789, 4495, 5728, 5189, 4388, 3564]
    assert served.n['pure'][:14] == [4681, 5025, 4969, 5075, 4808, 4385, 4548, 4221, 4761, 4615, 5094, 4239, 4033, 3490]


@needs_data
def test_the_lines_that_are_hard_to_key(served):
    assert served.n['unknown plot'] == [33, 20, 124, 234, 0, 0, 5, 0, 1, 3, 0, 5, 0, 0, 0, 0]
    assert served.n['unknown crop'] == [40, 54, 0, 2, 0, 0, 1, 0, 0, 0, 0, 1, 0, 0, 0, 0]
    assert served.n['file row'] == [47, 95, 22, 18, 2, 2, 17, 19, 0, 6, 0, 12, 0, 0, 0, 0]
    assert served.n['watermelon'] == [0, 0, 0, 0, 0, 0, 0, 0, 4, 3, 1, 3, 0, 0, 0, 0]
    assert served.seed_labels == {'Watermelon': 7, '790': 0}
    assert served.left_out == {
        'empty-lines-left-out': {'2005-06': 565, '2009-10': 3689, '2013-14': 2},
        'land-use-lines-left-out': {'2005-06': 3558, '2009-10': 692, '2010-11': 986, '2011-12': 6}}


@needs_data
def test_uneven_plots_are_counted_on_the_read(served):
    assert served.uneven == {'2005-06': 193, '2009-10': 451, '2010-11': 266, '2011-12': 60, '2013-14': 86, '2015-16': 85}
    assert served.uneven_warned == 6


@needs_data
def test_served_hectares_are_the_files_acres(served):
    assert served.raw_differs == [0] * len(KEYS)


@needs_data
def test_2005_06_visit_b_gps_coverage_and_exclusions(served):
    assert served.n['gps'] == [0, 12667] + [0] * 14
    assert served.n['gps only'][1] == 25
    assert served.n['gps zero'][1] == 71
    assert served.n['gps zero with positive estimate'][1] == 57
    assert served.left_out_b == {
        'empty-lines-left-out': (558, 0), 'land-use-lines-left-out': (1761, 1357)}


@needs_data
def test_shares_as_recorded(served):
    assert served.n['mixed without share'] == [7, 12, 236, 179, 83, 131, 0, 1, 0, 51, 0, 67, 7, 23, 0, 3]
    assert served.n['pure with share'] == [4678, 5022, 8, 16, 57, 9, 0, 0, 4761, 0, 0, 4211, 0, 2958, 0, 0]
    assert served.n['pure at 100'] == [4651, 4970, 1, 1, 1, 0, 0, 0, 4761, 0, 0, 4210, 0, 2958, 0, 0]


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
    assert once == [2177, 2373, 2462, 2005, 2132, 1731, 2016, 1676, 2033, 1751, 1908, 1732, 1665, 1506, 1737, 1954]
    assert served.hectares_over_rows == [3718, 4203, 3989, 3226, 3914, 3057, 3352, 2620, 3103, 2643, 2865, 2657, 2615, 2235, 2699, 3021]
    shares = re.findall(r'(?m)^\| 20\d\d-\d\d \| ([\d,]+) of ([\d,]+) \| ([\d,]+) of ([\d,]+) \|$', text)
    shares = [int(x.replace(',', '')) for row in shares for x in row]
    assert served.full_shares == list(zip(shares[::2], shares[1::2]))
    left_out = scope['uneven'].groupby(['t', 'season']).sum()
    assert [int(left_out[k]) for k in KEYS] == [64, 129, 235, 216, 178, 88, 11, 49, 19, 67, 9, 76, 0, 0, 0, 0]
    counts = scope['distinct_areas']['PlotAreaPlantedGPS']
    assert (len(counts), counts.gt(0).sum(), counts.gt(1).sum()) == (9181, 7297, 144)
    ratio = scope['gps_ratio']
    assert len(ratio) == 7043
    assert ratio.quantile([0.25, 0.5, 0.75]).round(2).tolist() == [0.52, 0.83, 1.26]


@needs_data
def test_extremes_are_served_and_named(served):
    assert served.years == [0] * 12 + [3, 1, 0, 0]
    assert served.warned > 0
    named = {(r['wave'], o['season']): 0 for r in qa.quantity_reports('Uganda', 'plantings')
             for o in r['offenders'] if round(o['value'] / HA, 6) in (2017, 2018)}
    assert sorted(named) == [('2018-19', 'A'), ('2018-19', 'B')]
    assert served.named == {'2010-11': 1, '2018-19': 4}
    # GH #2293 review: 60 to 100 acres, below the screen's 100 hectares, so not flagged.
    assert served.large_unflagged[-4:] == [6, 1, 0, 0]


@needs_data
def test_a_pure_stand_can_list_several_crops(served):
    assert served.pure_with_crops == [43, 89, 57, 44, 29, 16, 66, 67, 14, 12, 0, 9, 106, 5, 1, 0]


@needs_data
def test_plantings_without_a_harvest_line_are_kept(served):
    assert served.unharvested == {'A': 1653, 'B': 22}


@needs_data
def test_2005_06_joins_its_harvest_by_household_and_crop(served):
    assert served.farm_plots == {'Farm-level'}
    assert served.with_farm_harvest == {'A': 11910, 'B': 13508}


def test_2005_06_serves_the_farmers_area_and_gps_separately(monkeypatch):
    b = pd.DataFrame({'HHID': ['x'], 'a4bq1': 1, 'a4bq2': 1, 'a4bq5b': 743, 'a4bq5a': 'MATOOKE',
                      'a4bq3a': 9.0, 'a4bq3b': 3.0, 'a4bq4': 2, 'a4bq6': 10.0})
    monkeypatch.setattr(ug, '_crop_label_map', lambda: {130: 'Maize'})
    cm = {'B': ug.PLANTING_COLMAPS['2005-06']['B']}
    out = ug.plantings_for_wave('2005-06', {'B': b}, cm, source_refs=REFS)
    assert out.index.get_level_values('j').tolist() == ['unknown_crop']
    assert (out['PlotAreaPlanted'] / HA).tolist() == pytest.approx([3.0])
    assert (out['PlotAreaPlantedGPS'] / HA).tolist() == pytest.approx([9.0])
    with pytest.raises(ug.CropColmapError):
        ug.plantings_for_wave('2005-06', {'B': b.drop(columns='a4bq3a')}, cm, source_refs=REFS)


def test_gps_keeps_conflicting_readings_on_their_source_lines(monkeypatch):
    monkeypatch.setattr(ug, '_crop_label_map', lambda: {130: 'Maize', 930: 'Fallow'})
    small = np.float32(0.003)
    b = pd.DataFrame({
        'HHID': 'x', 'a4bq1': 1, 'a4bq2': [1, 2, 1, 3, 4, 5],
        'a4bq5b': [130, 930, 130, 130, np.nan, np.nan], 'a4bq5a': '',
        'a4bq3a': np.array([0, 2, small, np.nan, np.nan, 1], dtype='float32'),
        'a4bq3b': [3, 2, np.nan, 4, np.nan, np.nan], 'a4bq4': np.nan, 'a4bq6': np.nan})
    cm = {'B': ug.PLANTING_COLMAPS['2005-06']['B']}
    out = ug.plantings_for_wave('2005-06', {'B': b}, cm, source_refs=REFS)
    row = 'reported:crop_code:130/row:dvc:AGSEC4B.dta:def:'
    assert out.index.get_level_values('planting_obs').tolist() == [
        row + '0', row + '2', 'reported:crop_code:130', 'missing-id:row:dvc:AGSEC4B.dta:def:5']
    assert out['PlotAreaPlantedGPS'].tolist() == [0, float(small) * HA, pd.NA, HA]
    assert out['PlotAreaPlanted'].tolist() == [3 * HA, pd.NA, 4 * HA, pd.NA]


@pytest.mark.parametrize('t', ['2005-06', '2011-12', '2015-16'])
def test_land_use_written_out_is_left_out_unless_the_code_is_a_crop(monkeypatch, t):
    """Whole values only, and only where the code is missing, not in the list or 890."""
    monkeypatch.setattr(ug, '_PLANTING_UNLISTED_CODES', {(t, 'A')})
    a = [('x', 1, 1, 890, 2.0, 1, 100.0, 'Lemon grass'), ('x', 1, 2, 930, 1.0, 1, 100.0, ''),
         ('x', 1, 3, 90, 1.0, 1, 100.0, 'FALLOW'), ('x', 1, 4, np.nan, 1.0, 2, np.nan, 'Under fallow '),
         ('x', 1, 5, np.nan, 1.0, 1, np.nan, 'MILLET'), ('x', 1, 6, 210, 1.0, 1, np.nan, 'fallow'),
         ('x', 1, 7, 890, 1.0, 1, 100.0, 'GRAZING LAND'), ('x', 1, 8, 890, 1.0, 1, 100.0, 'forest')]
    out = _build_older(monkeypatch, a, t=t)
    assert [p[-1] for p in out.index.get_level_values('plot_id')] == ['1', '5', '6', '8']
    assert ug._PLANTING_LAND_USE_TEXTS == ('fallow', 'under fallow', 'grass', 'pasture', 'grazing land')

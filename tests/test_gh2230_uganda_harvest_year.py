"""GH #2230 (P10, 2026-12-21) -- Uganda crop_production.harvest_year.

The calendar year the harvest ENDED, as recorded, per row and per condition
slot, beside ``harvest_month``: 2013-14 / 2015-16 ``a5aq6f_1`` /
``a5bq6f_1``, 2018-19 / 2019-20 ``s5aq06f_1_<slot>`` / ``s5bq06f_1_<slot>``.
NA where the wave or the slot records none (2005-06 to 2011-12).  Served as
recorded: no range mask.  Adding it moves no other column and no key.

Tiers: synthetic (always run), wiring (always run), held AGSEC5A / 5B
(credential gated).
"""
from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2230', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC5A/5B')

HH = 'c84b673ff1804b62a4766dcfffa77d48'
CM = {season: {'production_id': None, 'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
               'crop': 'cropID',
               'conditions': [{'production_slot': 1, 'qty': 'q1', 'month': 'm1', 'year': 'y1'},
                              {'production_slot': 2, 'qty': 'q2', 'month': 'm2', 'year': 'y2'}]}
      for season in ('A', 'B')}


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _raw(q1, y1, q2=None, y2=None):
    n = len(q1)
    crop = next(iter(ug._crop_label_map()))
    nan = [np.nan] * n
    return pd.DataFrame({'hhid': [HH] * n, 'parcelID': [1] * n, 'pltid': list(range(1, n + 1)),
                         'cropID': [crop] * n, 'q1': q1, 'm1': [12.] * n, 'y1': y1,
                         'q2': q2 if q2 is not None else nan, 'm2': [1.] * n,
                         'y2': y2 if y2 is not None else nan})


def _build(raw, cm=CM):
    return ug.crop_production_for_wave('2019-20', raw, None, None, cm,
                                       source_refs={'A': 'synthetic:A'}).reset_index()


def _without_year(cm):
    cm = copy.deepcopy(cm)
    for season in ('A', 'B'):
        if season in cm:
            for cond in cm[season]['conditions']:
                cond.pop('year', None)
    return cm


def test_each_slot_carries_its_own_year_as_recorded():
    out = _build(_raw(q1=[5., 3.], y1=[2018., 2819.], q2=[2., np.nan], y2=[2019., np.nan]))
    out = out.sort_values(['plot_id', 'production_obs'])
    assert str(out['harvest_year'].dtype) == 'Int64'
    got = list(zip(out['plot_id'], out['harvest_month'].tolist(), out['harvest_year'].tolist()))
    assert len(got) == 3
    # slot 1 of plot 1 ended Dec 2018, its slot 2 Jan 2019; plot 2's junk year is served as is.
    assert sorted(y for _, _, y in got) == [2018, 2019, 2819]


def test_a_blank_year_is_na_and_adds_no_row():
    out = _build(_raw(q1=[5., np.nan], y1=[np.nan, 2018.]))
    assert len(out) == 1 and out['harvest_year'].isna().all()


def test_adding_the_year_moves_no_other_column_or_key():
    raw = _raw(q1=[5., 3., np.nan], y1=[2018., 2019., 2018.], q2=[1., np.nan, 4.],
               y2=[2019., np.nan, 2019.])
    wired, unwired = _build(raw), _build(raw, _without_year(CM))
    assert unwired['harvest_year'].isna().all()
    pd.testing.assert_frame_equal(wired.drop(columns='harvest_year'),
                                  unwired.drop(columns='harvest_year'))


def test_a_named_year_column_that_is_absent_is_refused():
    raw = _raw(q1=[5.], y1=[2018.]).drop(columns='y1')
    with pytest.raises(ug.CropColmapError, match="'y1'"):
        _build(raw)


def test_the_year_column_sits_beside_the_month():
    out = ug.crop_production_for_wave('2019-20', _raw(q1=[5.], y1=[2018.]), None, None, CM,
                                      source_refs={'A': 'synthetic:A'})
    cols = list(out.columns)
    assert cols[cols.index('harvest_month') + 1] == 'harvest_year'


# ---------------------------------------------------------------------------
# wiring
# ---------------------------------------------------------------------------

YEAR_WAVES = {'2013-14', '2015-16', '2018-19', '2019-20'}


def test_every_slot_of_a_wave_that_records_the_year_reads_it():
    for wave, cm in ug.CROP_COLMAPS.items():
        for season in ('A', 'B'):
            for cond in cm[season]['conditions']:
                if wave in YEAR_WAVES:
                    # The end-year field is the month's name with _1 appended
                    # (2013-14 / 2015-16), or s5?q06f_1_<slot> (2018-19 on).
                    month, year = cond['month'], cond['year']
                    if wave in {'2013-14', '2015-16'}:
                        assert year == f'{month}_1', (wave, season)
                    else:
                        assert year == f"{month[:-2]}_1_{cond['production_slot']}", (wave, season)
                else:
                    assert not cond.get('year'), (wave, season)
    for wave, cm in ug.FARM_CROP_COLMAPS.items():
        for season in ('A', 'B'):
            assert not any(c.get('year') for c in cm[season]['conditions']), wave


def test_the_schemas_declare_it_optional():
    import lsms_library
    import yaml
    info = yaml.safe_load((Path(lsms_library.__file__).parent / 'data_info.yml').read_text())
    decl = info['Columns']['crop_production']['harvest_year']
    assert decl['type'] == 'int' and decl['optional'] is True
    scheme = yaml.safe_load((countries_root() / 'Uganda' / '_' / 'data_scheme.yml').read_text()
                            .replace('!make', ''))
    assert scheme['Data Scheme']['crop_production']['harvest_year'] == {
        'type': 'int', 'optional': True}


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

def _held(wave, season):
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / 'Uganda' / wave / 'Data'
    name = f'AGSEC5{season}.dta'
    path = data / 'Agric' / name.lower() if wave == '2019-20' else data / name
    return get_dataframe(str(path), convert_categoricals=False)


# The modal end year per wave and visit, and its share of the rows with a year.
HELD_MODE = {('2013-14', 'A'): 2013, ('2013-14', 'B'): 2013, ('2015-16', 'A'): 2014,
             ('2015-16', 'B'): 2015, ('2018-19', 'A'): 2017, ('2018-19', 'B'): 2018,
             ('2019-20', 'A'): 2018, ('2019-20', 'B'): 2019}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(YEAR_WAVES))
@pytest.mark.parametrize('season', ['A', 'B'])
def test_held_year_is_the_records_own_answer(wave, season):
    raw = _held(wave, season)
    a, b = (raw, None) if season == 'A' else (None, raw)
    kw = dict(status=ug.CROP_STATUS.get(wave), source_refs={season: f'held:{wave}:{season}'})
    wired = ug.crop_production_for_wave(wave, a, b, None, ug.CROP_COLMAPS[wave], **kw)
    plain = ug.crop_production_for_wave(wave, a, b, None, _without_year(ug.CROP_COLMAPS[wave]), **kw)
    pd.testing.assert_frame_equal(wired.drop(columns='harvest_year'),
                                  plain.drop(columns='harvest_year'))
    assert plain['harvest_year'].isna().all()
    year = wired['harvest_year']
    assert year.notna().mean() > 0.6
    assert year.mode().iloc[0] == HELD_MODE[(wave, season)]

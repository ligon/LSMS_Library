"""GH #1275: Malawi 2024-25 plot_features from Modules C and D.

Invented inputs only.  The driver is run as its own ``__main__``; the frame it
would write is captured.  IHS6 owns the shared refreshment interview, a recorded
GPS zero is served as 0 ha, the farmer estimate fills ``Area`` only where GPS is
blank, and a system in either D28 slot counts as irrigation.
"""
from pathlib import Path
import runpy

import pandas as pd
import pytest

from lsms_library import local_tools

MALAWI = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi'
WAVE = '2024-25'
DRIVER = MALAWI / WAVE / '_/plot_features.py'
ACRE = 0.404686
XS, PN = 'Cross_Sectional', 'Panel'
NAN = float('nan')


def _c(key, rows):
    return pd.DataFrame(rows, columns=[key, 'gardenid', 'plotid', 'ag_c04a', 'ag_c04b', 'ag_c04c']).assign(
        ag_c04b_oth=pd.NA, ag_c06=7)


def _files():
    files = {
        f'{XS}/hh_mod_a_filt.dta': pd.DataFrame({'case_id': ['shared', 'own']}),
        f'{PN}/hh_mod_a_filt_24.dta': pd.DataFrame({
            'y5_hhid': ['retained', 'refresh'], 'y4_hhid': ['old', None],
            'case_id': ['baseline', 'shared']}),
        f'{XS}/ag_mod_c.dta': _c('case_id', [
            ('shared', 1, 1, 2.0, 1, 0.0),       # recorded GPS zero
            ('own', 1, 1, 1.0, 2, NAN),          # blank GPS: estimate in ha
            ('own', 1, 2, 5000.0, 3, 3000.0),    # GPS above the clamp: estimate in m2
            ('own', 2, 1, 3.0, 4, NAN),          # Other unit, blank GPS
        ]),
        f'{PN}/ag_mod_c_24.dta': _c('y5_hhid', [
            ('retained', 1, 1, 1.0, 1, 1.5),
            ('refresh', 1, 1, 9.0, 1, 9.0),      # the IHS6 interview's Panel copy
        ]),
    }
    for side, suffix, key in ((XS, '', 'case_id'), (PN, '_24', 'y5_hhid')):
        plots = files[f'{side}/ag_mod_c{suffix}.dta'][[key, 'gardenid', 'plotid']]
        files[f'{side}/ag_mod_d{suffix}.dta'] = plots.assign(
            ag_d14=NAN, ag_d25a=NAN, ag_d28a=NAN, ag_d28b=NAN)
    return files


@pytest.fixture
def modern_area(monkeypatch):
    files = _files()
    calls = []

    def read(path, **kwargs):
        key = Path(path).resolve().relative_to(MALAWI / WAVE / 'Data').as_posix()
        calls.append(key)
        return files[key].copy(deep=True)

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    return files, calls


def _run(monkeypatch):
    writes = []

    def take(frame, filename):
        assert filename == 'plot_features.parquet'
        writes.append(frame.copy(deep=True))

    monkeypatch.setattr(local_tools, 'to_parquet', take)
    runpy.run_path(str(DRIVER), run_name='__main__')
    [written] = writes
    return written


def test_older_wave_area_rule_and_ownership(modern_area, monkeypatch):
    files, calls = modern_area
    out = _run(monkeypatch)
    assert list(out.index.names) == ['t', 'i', 'plot_id'] and out.index.is_unique
    # Both covers and both C/D pairs. ihps24_refreshed also reads the
    # panel cover independently to validate the refreshment bridge.
    assert sorted(calls) == sorted([*files, f'{PN}/hh_mod_a_filt_24.dta'])
    rows = out.droplevel('t')
    assert set(rows.index) == {('cs-24-shared', '1_1'), ('cs-24-own', '1_1'), ('cs-24-own', '1_2'),
                               ('cs-24-own', '2_1'), ('retained', '1_1')}
    # A recorded GPS zero is Area 0, distinct from missing; the estimate stays separate.
    zero = rows.loc[('cs-24-shared', '1_1')]
    assert zero['Area'] == 0 and zero['AreaUnit'] == 'acres'
    assert zero['AreaSelfReported'] == pytest.approx(2 * ACRE)
    assert rows.loc[('cs-24-own', '1_1'), 'Area'] == 1.0
    assert rows.loc[('cs-24-own', '1_2'), 'Area'] == pytest.approx(0.5)
    other = rows.loc[('cs-24-own', '2_1')]
    assert pd.isna(other['Area']) and pd.isna(other['AreaSelfReported']) and pd.isna(other['AreaUnit'])
    assert rows.loc[('retained', '1_1'), 'Area'] == pytest.approx(1.5 * ACRE)
    for column in ('SoilType', 'Irrigated', 'Fallow', 'ErosionProtection',
                   'Tenure', 'TenureSystem', 'PlotOwned'):
        assert out[column].isna().all(), column
    assert 'Derivation' not in out


def test_d_answers_follow_the_plot_and_its_owner(modern_area, monkeypatch):
    files, _ = modern_area
    fields = ['ag_d14', 'ag_d25a', 'ag_d28a', 'ag_d28b']
    xs = files[f'{XS}/ag_mod_d.dta']
    xs[fields] = [[4, 3, 7, 2], [1, 1, 7, NAN], [8, NAN, NAN, NAN], [1, 9, NAN, 7]]
    files[f'{XS}/ag_mod_d.dta'] = xs.iloc[::-1].reset_index(drop=True)
    files[f'{PN}/ag_mod_d_24.dta'][fields] = [
        [1, 1, 5, 7], [1, 1, 7, NAN]]  # shared panel copy contradicts IHS6
    rows = _run(monkeypatch).droplevel('t')
    flags = ['Fallow', 'ErosionProtection', 'Irrigated']
    assert all(str(rows[k].dtype) == 'boolean' for k in flags)
    assert rows.loc[('cs-24-shared', '1_1'), flags].tolist() == [True, True, True]
    assert rows.loc[('retained', '1_1'), flags].tolist() == [False, False, True]
    assert rows.loc[('cs-24-own', '1_1'), flags].tolist() == [False, False, False]
    home = rows.loc[('cs-24-own', '1_2')]
    assert not home.Fallow and pd.isna(home.ErosionProtection) and pd.isna(home.Irrigated)
    blank_area = rows.loc[('cs-24-own', '2_1')]
    assert blank_area[flags].tolist() == [False, True, False]
    assert blank_area[['Area', 'AreaUnit', 'AreaSelfReported']].isna().all()
    assert rows[['SoilType', 'Tenure', 'TenureSystem', 'PlotOwned']].isna().all().all()


@pytest.mark.parametrize('first,second,want', [
    (7, NAN, False), (NAN, 7, False), (7, 7, False), (NAN, NAN, None),
    (1, NAN, True), (NAN, 2, True), (7, 2, True), (5, 7, True), (8, 9, True),
])
def test_irrigation_uses_either_rank_only(modern_area, monkeypatch, first, second, want):
    files, _ = modern_area
    d = files[f'{PN}/ag_mod_d_24.dta']
    d[['ag_d28a', 'ag_d28b']] = pd.DataFrame(
        {'ag_d28a': [first, NAN], 'ag_d28b': [second, NAN]}, dtype='Int64')
    d['ag_d29'] = NAN if want else 1  # method and water source never supply a system
    d['ag_d30'] = 1
    got = _run(monkeypatch).loc[(WAVE, 'retained', '1_1'), 'Irrigated']
    if want is None:
        assert pd.isna(got)
    else:
        assert bool(got) is want


@pytest.mark.parametrize('field', ['ag_d14', 'ag_d25a', 'ag_d28a', 'ag_d28b'])
@pytest.mark.parametrize('problem', ['absent', 'unknown-code'])
def test_unreviewed_d_release_fails(modern_area, monkeypatch, field, problem):
    files, _ = modern_area
    d = files[f'{XS}/ag_mod_d.dta']
    if problem == 'absent':
        del d[field]
    else:
        d.loc[0, field] = 99
    with pytest.raises(ValueError, match=field):
        _run(monkeypatch)


@pytest.mark.parametrize('problem', ['outside-cover', 'blank', 'repeat', 'missing', 'extra', 'wrong-plot'])
def test_require_one_d_row_on_each_owned_c_plot(modern_area, monkeypatch, problem):
    files, _ = modern_area
    path = f'{XS}/ag_mod_d.dta'
    d = files[path]
    if problem == 'outside-cover':
        d.loc[0, 'case_id'] = 'elsewhere'
    elif problem == 'blank':
        d.loc[0, 'gardenid'] = NAN
    elif problem == 'repeat':
        d.loc[len(d)] = d.iloc[0]
    elif problem == 'missing':
        files[path] = d.iloc[1:]
    elif problem == 'extra':
        d.loc[len(d)] = d.iloc[0]
        d.loc[len(d) - 1, 'plotid'] = 3
    else:
        d.loc[0, 'plotid'] = 3
    with pytest.raises(ValueError, match='plot_features'):
        _run(monkeypatch)


@pytest.mark.parametrize('case', ['outside-cover', 'blank-plot', 'repeated-plot'])
def test_changed_release_fails_rather_than_shrinks(modern_area, monkeypatch, case):
    files, _ = modern_area
    xs = files[f'{XS}/ag_mod_c.dta']
    if case == 'outside-cover':
        xs.loc[0, 'case_id'] = 'stranger'
    elif case == 'blank-plot':
        xs['plotid'] = xs['plotid'].astype('Float64')
        xs.loc[0, 'plotid'] = pd.NA
    else:
        xs.loc[1, ['case_id', 'gardenid', 'plotid']] = ['shared', 1, 1]
    # The shared cover helpers name this table, not crop_production (MW24 N3).
    match = 'plot_features has a record outside' if case == 'outside-cover' else None
    with pytest.raises(ValueError, match=match):
        _run(monkeypatch)

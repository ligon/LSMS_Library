"""GH #1275 (R24 a): Malawi 2024-25 plot_features, Module C area by the older-wave rule.

Invented inputs only.  The driver is run as its own ``__main__``; the frame it
would write is captured.  IHS6 owns the shared refreshment interview, a recorded
GPS zero is served as 0 ha, the farmer estimate fills ``Area`` only where GPS is
blank, and Module D attributes are NA for this wave.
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
    return {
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
    _, calls = modern_area
    out = _run(monkeypatch)
    assert list(out.index.names) == ['t', 'i', 'plot_id'] and out.index.is_unique
    assert {f'{XS}/ag_mod_c.dta', f'{PN}/ag_mod_c_24.dta'} <= set(calls)
    assert not any('ag_mod_d' in c for c in calls)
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

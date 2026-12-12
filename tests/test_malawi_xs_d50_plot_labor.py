"""The two own XS D50 roles, distinct from their Panel labor surveys."""
from pathlib import Path
from unittest.mock import patch
import shutil
import sys

import pandas as pd
import pytest

from tests.test_malawi_2010_plot_labor_branches import (
    ROOT, _copy_stock, _write_generated_source, _model, _assert_built, _run_isolated,
)


CASE = '81001'
PANEL = '1001-001'
WAVES = {'2016-17': ('16', 'y3_hhid'), '2019-20': ('19', 'y4_hhid')}


def _inputs(tmp_path, wave):
    data = tmp_path / 'managed'
    config = tmp_path / 'countries'
    country = _copy_stock(config)
    year, panel_field = WAVES[wave]
    xs_member = 'Data/Cross_Sectional/ag_mod_d.dta'
    pn_member = f'Data/Panel/ag_mod_d_{year}.dta'
    xs = [
        # GH #1934 option B: a split report keeps the split; D46 is ignored here.
        dict(gardenid=1, plotid=1, ag_d50a=3., ag_d50b=2., ag_d50c=1.,
             ag_d46a=80., ag_d46a1=80., ag_d46b1=99., ag_d47a1=2., ag_d47b1=7.,
             ag_d42b1=2., ag_d42c1=3.),
        dict(gardenid=0, plotid=None, ag_d50b=4.),
        dict(gardenid=0, plotid=None, ag_d50a=2.),
        dict(gardenid=1, plotid=2, ag_d50a=0.),
        dict(gardenid=1, plotid=3),
        # No split report (a zero split day alone is none): D46 is served.
        dict(gardenid=2, plotid=1, ag_d46a1=5., ag_d46a3=1., ag_d46b1=300.,
             ag_d48a1=0.),
        # Only a recorded zero D46 day and no wage: nothing hired is served.
        dict(gardenid=2, plotid=2, ag_d46a2=0.),
    ]
    captured = pd.DataFrame(xs).assign(case_id=int(CASE), ag_d55_2oth='unselected generated text')
    assert not any(c.startswith(('ag_d52', 'ag_d54')) for c in captured.columns)
    panel = [
        dict(gardenid=1, plotid=1, ag_d50a=80., ag_d52a=4., ag_d54b=3.,
             ag_d46a=80., ag_d47a1=2., ag_d48a1=3., ag_d48b1=9.),
        dict(gardenid=0, plotid=None, ag_d52c=2., ag_d50a=80.),
    ]
    blobs = [
        _write_generated_source(country, data, wave, xs_member, captured),
        _write_generated_source(country, data, wave, pn_member,
                                pd.DataFrame(panel).assign(**{panel_field:PANEL})),
    ]
    return config, data, blobs


def _xs_id(wave):
    return f'cs-{("17" if wave == "2016-17" else "19")}-{CASE}'


def _check_rows(result, wave):
    year, _ = WAVES[wave]
    xs = _xs_id(wave)
    assert result.index.is_unique
    ix = result.reset_index().set_index(['i', 'plot_id', 'source', 'labor_obs'])
    legacy = 'unresolved_observation'
    panel_key = next(k for k in ix.index if k[:3] == (PANEL, 'unknown_plot', 'other'))
    assert f'Data/Panel/ag_mod_d_{year}.dta@dvc:' in panel_key[-1] and panel_key[-1].endswith(':1')
    assert {k[:2] for k in ix.index if k[0] == PANEL} == {(PANEL, '1_1'), (PANEL, 'unknown_plot')}
    controls = {
        (xs, '1_1', 'hired', legacy): (2., 7.),
        (xs, '2_1', 'hired', legacy): (6., 300.),
        (xs, '1_1', 'family', legacy): (6., None),
        (PANEL, '1_1', 'hired', legacy): (5., 9.),
        (PANEL, '1_1', 'other', legacy): (7., None),
        panel_key: (2., None),
    }

    def exact(key, expected):
        for val, e in zip(ix.loc[key, ['PersonDays', 'Wage']], expected, strict=True):
            assert pd.isna(val) if e is None else val == e

    for k, expected in controls.items():
        exact(k, expected)
    xs_other = [k for k in ix.index if k[0] == xs and k[2] == 'other']
    assert len(xs_other) == 3, f'{wave} own cross-section D50 omitted'
    known = (xs, '1_1', 'other', legacy)
    exact(known, (6., None))
    keyed = {k[-1].rsplit(':', 1)[1]: k for k in xs_other if k[1] == 'unknown_plot'}
    assert set(keyed) == {'1', '2'}
    assert all('Data/Cross_Sectional/ag_mod_d.dta@dvc:' in k[-1] for k in keyed.values())
    exact(keyed['1'], (4., None))
    exact(keyed['2'], (2., None))
    assert set(ix.index) == controls.keys() | {known, *keyed.values()}


def _cold(data, wave):
    model = _model(data, wave, [_xs_id(wave), PANEL])
    result = model.plot_labor(waves=[wave])
    _assert_built(model, data, wave, result)
    _check_rows(result, wave)
    result.to_pickle(data / 'expected.pkl')


def _direct(data, wave):
    from lsms_library import Country, country, __file__ as package_file
    from lsms_library.paths import countries_root
    assert Path(package_file).resolve() == ROOT / 'lsms_library/__init__.py'
    target = f'../{wave}/_/plot_labor.parquet'
    physical = data / f'Malawi/{wave}/_/plot_labor.parquet'
    incumbent = data / 'Malawi/var/plot_labor.parquet'
    assert not physical.exists() and not incumbent.exists()
    original = country._run_wave_script_command
    observed = []

    def run(argv, cwd, env, **kwargs):
        assert Path(argv[0]).name == 'make' and argv[-1] == target
        assert Path(cwd) == countries_root() / 'Malawi/_'
        observed.append(target)
        return original(argv, cwd, env, **kwargs)

    with patch.object(country, '_run_wave_script_command', run):
        cold = Country('Malawi', preload_panel_ids=False)[wave].plot_labor()
        _check_rows(cold, wave)
        assert physical.is_file() and not incumbent.exists()
        identity = physical.stat().st_ino, physical.stat().st_mtime_ns, physical.read_bytes()
        warm = Country('Malawi', preload_panel_ids=False)[wave].plot_labor()
        pd.testing.assert_frame_equal(cold, warm, check_exact=True)
        assert (physical.stat().st_ino, physical.stat().st_mtime_ns, physical.read_bytes()) == identity
    assert observed == [target] and not incumbent.exists()


def _warm(data, wave):
    from tests.test_malawi_2010_plot_labor_branches import _warm_stock
    _warm_stock(data, wave)


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock ordinary GNU Make leaves')
@pytest.mark.parametrize('wave', WAVES)
def test_cross_section_d50_through_stock_plot_labor(tmp_path, wave):
    config, data, blobs = _inputs(tmp_path, wave)
    _run_isolated(Path(__file__), config, data, 'cold', wave)
    for i, blob in enumerate(blobs):
        blob.rename(tmp_path / f'withheld-invented-{i}.dta')
    _run_isolated(Path(__file__), config, data, 'warm', wave)


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises standalone stock Wave GNU Make')
@pytest.mark.parametrize('wave', WAVES)
def test_cross_section_d50_through_standalone_wave_make(tmp_path, wave):
    config, data, _ = _inputs(tmp_path, wave)
    _run_isolated(Path(__file__), config, data, 'direct', wave)


if __name__ == '__main__':
    {'cold': _cold, 'warm': _warm, 'direct': _direct}[sys.argv[1]](Path(sys.argv[2]), sys.argv[3])

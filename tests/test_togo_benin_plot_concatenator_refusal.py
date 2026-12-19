"""GH #1736: the Togo and Benin plot_features concatenators refuse a declared wave with no parquet.

Mirrors tests/test_senegal_plot_concatenator_refusal.py: the real country
script runs under ``runpy`` against a private country tree, with the reader,
the writer and ``data_root`` stubbed.  A fake third wave with no
plot_features script stands in for an unwired wave.

No Country/Feature builds, provider reads or real parquet operations. Dummy
output markers and copied script declarations are private tmp_path fixtures.
"""
from __future__ import annotations

import ast
from pathlib import Path
import runpy

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from lsms_library import Country, local_tools, paths


COUNTRIES = Path(__file__).resolve().parents[1] / 'lsms_library/countries'
#: The waves that declare plot_features, and a fake unwired one sorting first.
WAVES = {'Togo': ['2018', '2021-22'], 'Benin': ['2018-19', '2021-22']}
CASES = [(c, w) for c, ws in WAVES.items() for w in ws]


def _frame(wave):
    ids = ['1023', '12003'] if wave == '2021-22' else ['1023', '59811']
    df = pd.DataFrame({
        't': [wave, wave], 'i': ids, 'plot_id': ['1_1', '2_1'],
        'Area': pd.array([1.25, pd.NA], dtype='Float64'),
        'Tenure': pd.array(['Owned', pd.NA], dtype='string'),
    }).set_index(['t', 'i', 'plot_id'])
    df.attrs = {'id_converted': False, 'synthetic': {'source': 'native'}}
    return df


@pytest.fixture
def run_concat(tmp_path, monkeypatch):
    state = {}

    def run(name, *, missing=None, error=None, undeclare=None, outside_cwd=False,
            duplicate=False):
        waves = WAVES[name]
        country = tmp_path / 'countries' / name
        build = country / '_'
        build.mkdir(parents=True)
        all_waves = ['2011', *waves]
        (build / 'data_scheme.yml').write_text(
            f"Country: {name}\nWaves: {all_waves!r}\n"
            'Data Scheme:\n  plot_features:\n    materialize: make\n')
        target = build / 'plot_features.py'
        target.write_text((COUNTRIES / name / '_' / 'plot_features.py').read_text())
        for wave in all_waves:
            (country / wave / '_').mkdir(parents=True)
            if wave in waves and wave != undeclare:
                (country / wave / '_' / 'plot_features.py').write_text('# declaration only\n')
        root = tmp_path / 'data'
        frames = {wave: _frame(wave) for wave in waves}
        if duplicate:
            frames[waves[-1]] = pd.concat([frames[waves[-1]], frames[waves[-1]]])
        present = set(waves) - ({missing} if missing else set())
        failures = {waves[-1]: error} if error else {}
        reads, writes = [], []

        def read(fn, **kwargs):
            path = Path(fn)
            wave = path.parts[-3]
            reads.append((wave, path))
            if wave not in present:
                raise FileNotFoundError(f'injected absent wave {wave}')
            if wave in failures:
                raise failures[wave]
            return frames[wave].copy(deep=True)

        for wave in present:
            d = root / name / wave / '_'
            d.mkdir(parents=True, exist_ok=True)
            (d / 'plot_features.parquet').touch()  # marker only, never decoded
        monkeypatch.setattr(local_tools, 'get_dataframe', read)
        monkeypatch.setattr(local_tools, 'to_parquet',
                            lambda frame, *a, **k: writes.append(frame.copy(deep=True)))
        monkeypatch.setattr(paths, 'data_root',
                            lambda country=None: root / country if country else root)
        monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(country.parent))
        paths.countries_root.cache_clear()
        monkeypatch.chdir(tmp_path if outside_cwd else build)
        state.update(reads=reads, writes=writes, root=root, frames=frames)
        try:
            runpy.run_path(str(target), run_name=f'__{name.lower()}_concat_test__')
        finally:
            paths.countries_root.cache_clear()
        return writes

    run.state = state
    yield run
    paths.countries_root.cache_clear()


@pytest.mark.parametrize('name', WAVES)
def test_current_wave_metadata_declares_exactly_the_concatenated_waves(name):
    country = Country(name)
    assert [w for w in country.waves if 'plot_features' in country[w].data_scheme] == WAVES[name]


@pytest.mark.parametrize('name', WAVES)
def test_the_script_has_no_silent_skip(name):
    """No handler at all, and no hardcoded wave list: the waves come from metadata."""
    tree = ast.parse((COUNTRIES / name / '_' / 'plot_features.py').read_text())
    assert not [n for n in ast.walk(tree) if isinstance(n, (ast.Try, ast.ExceptHandler))]
    assert 'WAVES' not in {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}


@pytest.mark.parametrize('name,missing', CASES)
def test_missing_declared_output_refuses_before_country_write(run_concat, name, missing):
    with pytest.raises(FileNotFoundError, match=f'{name} plot_features: wave {missing} declares'):
        run_concat(name, missing=missing)
    assert run_concat.state['writes'] == []


@pytest.mark.parametrize('name', WAVES)
@pytest.mark.parametrize('error', [ValueError('injected corrupt parquet'),
                                  PermissionError('injected unreadable parquet')])
def test_reader_errors_propagate_without_partial_write(run_concat, name, error):
    with pytest.raises(type(error), match=str(error)) as caught:
        run_concat(name, error=error)
    assert caught.value is error
    assert run_concat.state['writes'] == []


@pytest.mark.parametrize('name', WAVES)
@pytest.mark.parametrize('outside_cwd', [False, True])
def test_healthy_concat_preserves_typed_native_frame(run_concat, name, outside_cwd):
    written = run_concat(name, outside_cwd=outside_cwd)
    assert len(written) == 1
    frames = run_concat.state['frames']
    expected = pd.concat([frames[w] for w in WAVES[name]])
    assert_frame_equal(written[0], expected, check_exact=True)
    assert written[0].attrs == expected.attrs
    assert [w for w, _ in run_concat.state['reads']] == WAVES[name]  # undeclared 2011 unread
    root = run_concat.state['root']
    assert all(p == root / name / w / '_' / 'plot_features.parquet'
               for w, p in run_concat.state['reads'])


@pytest.mark.parametrize('name,undeclare', CASES)
def test_retired_wave_is_skipped_before_reader(run_concat, name, undeclare):
    # An absent script AND absent YAML means genuinely unwired.
    run_concat(name, undeclare=undeclare)
    retained = [w for w in WAVES[name] if w != undeclare]
    assert [w for w, _ in run_concat.state['reads']] == retained
    assert_frame_equal(run_concat.state['writes'][0], run_concat.state['frames'][retained[0]],
                       check_exact=True)


@pytest.mark.parametrize('name', WAVES)
def test_duplicate_index_still_refuses(run_concat, name):
    with pytest.raises(AssertionError, match='Non-unique'):
        run_concat(name, duplicate=True)
    assert run_concat.state['writes'] == []

"""GH #1287. Run the GhanaLSS compiler and Make rules on invented inputs."""
from pathlib import Path
import runpy
import shutil
import subprocess
import warnings

import pandas as pd
import pytest

from lsms_library import Country, local_tools, paths
from lsms_library.country import _launch_wave_stamp, _script_subprocess_env
from lsms_library.errors import LostWaveError


SOURCE = Path(__file__).resolve().parents[1] / 'lsms_library/countries/GhanaLSS'
TABLE = 'community_prices'
DECLARED = ['1987-88', '1988-89', '1991-92', '1998-99', '2012-13', '2016-17']
UNWIRED = '2005-06'
NEW = '2022-23'
LEAF = """\
from pathlib import Path
import pandas as pd
from lsms_library.local_tools import to_parquet

t = Path.cwd().parent.name
index = pd.MultiIndex.from_tuples([(t, 'synthetic', 'item', 'Unit', 1)],
                                  names=['t', 'v', 'j', 'u', 'obs'])
frame = pd.DataFrame({'Price': [2.5], 'NumberOfUnits': [1.0],
                      'Description': ['synthetic']}, index=index)
to_parquet(frame, 'community_prices.parquet')
"""


def _frame(wave):
    frame = pd.DataFrame({
        't': [wave, wave], 'v': ['synthetic'] * 2, 'j': ['item'] * 2,
        'u': ['Unit'] * 2, 'obs': [1, 4],
        'Price': pd.array([2.5, 3.0], dtype='Float64'),
        'NumberOfUnits': pd.array([1.0, pd.NA], dtype='Float64'),
        'Description': pd.array(['synthetic', pd.NA], dtype='string'),
    }).set_index(['t', 'v', 'j', 'u', 'obs'])
    frame.attrs['synthetic'] = True
    return frame


@pytest.fixture
def tree(tmp_path, monkeypatch):
    """Two script waves (one new), with an intentionally unwired wave between."""
    base = tmp_path / 'countries' / 'GhanaLSS'
    build = base / '_'
    build.mkdir(parents=True)
    for name in ['Makefile', 'community_prices.py']:
        shutil.copyfile(SOURCE / '_' / name, build / name)
    waves = ['1987-88', UNWIRED, NEW]
    (build / 'ghanalss.py').write_text(f'waves = {waves!r}\n')
    for name in ['glss_prices.py', 'categorical_mapping.org']:
        (build / name).touch()
    (build / 'data_scheme.yml').write_text(f"""Country: GhanaLSS
Waves: {waves}
Data Scheme:
  community_prices:
    index: (t, v, j, u, obs)
    Price: float
    NumberOfUnits: float
    Description: {{type: str, optional: true}}
    materialize: make
""")
    for w in waves:
        (base / w / '_').mkdir(parents=True)
        if w != UNWIRED:
            (base / w / '_' / 'community_prices.py').write_text(LEAF)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(base.parent))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    for key in ('LSMS_BUILD_BACKEND', 'LSMS_NO_CACHE', local_tools._WAVE_STAMP_ENV,
                'LSMS_MAKE_BUILD_STACK', 'LSMS_DATA_ROOT', 'VAR_DIR'):
        monkeypatch.delenv(key, raising=False)
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()
    monkeypatch.chdir(tmp_path)  # plain compiler must not depend on the cwd
    try:
        country = Country('GhanaLSS', preload_panel_ids=False)
        assert country.waves == waves
        yield country
    finally:
        paths.countries_root.cache_clear()
        paths.data_root.cache_clear()


def _output(folder):
    return paths.data_root('GhanaLSS') / folder / '_' / 'community_prices.parquet'


def _target():
    return paths.data_root('GhanaLSS') / 'var' / 'community_prices.parquet'


def _publish(country, wave, frame=None):
    path = _output(wave)
    path.parent.mkdir(parents=True, exist_ok=True)
    with _launch_wave_stamp(country[wave], TABLE):
        local_tools.to_parquet(_frame(wave) if frame is None else frame, path, absolute_path=True)
    return local_tools.get_dataframe(path)


def _compile(country):
    runpy.run_path(str(country.file_path / '_' / 'community_prices.py'))


def test_current_declarations():
    country = Country('GhanaLSS', preload_panel_ids=False)
    assert UNWIRED in country.waves
    assert [w for w in country.waves if TABLE in country[w].data_scheme] == DECLARED


def test_no_declarations_cannot_publish_a_table_from_old_files(tree):
    for w in ('1987-88', NEW):
        (tree.file_path / w / '_' / 'community_prices.py').unlink()
        _output(w).parent.mkdir(parents=True)
        _output(w).write_bytes(b'old output')
    with pytest.raises(ValueError, match='no wave declares'):
        _compile(tree)
    assert not _target().exists()


@pytest.mark.parametrize('missing', ['1987-88', NEW])
def test_missing_declaration_output_never_uses_in_tree_or_old_country(tree, missing):
    for w in ('1987-88', NEW):
        if w != missing:
            _publish(tree, w)
    (tree.file_path / missing / '_' / 'community_prices.parquet').touch()
    _target().parent.mkdir(parents=True, exist_ok=True)
    _target().write_bytes(b'previous output')
    with pytest.raises(FileNotFoundError, match=f'wave {missing} declares community_prices'):
        _compile(tree)
    assert _target().read_bytes() == b'previous output'


def test_yaml_only_is_also_a_declaration(tree):
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    wave = tree.file_path / UNWIRED / '_'
    (wave / 'data_info.yml').write_text('community_prices:\n  file: invented.dta\n')
    with pytest.raises(FileNotFoundError, match=f'wave {UNWIRED} declares community_prices'):
        _compile(tree)
    assert not _target().exists()


@pytest.mark.parametrize('empty', [False, True])
def test_new_wave_contributes_once_and_undeclared_parquet_is_never_read(tree, empty):
    left = _publish(tree, '1987-88')
    _output(UNWIRED).parent.mkdir(parents=True)
    _output(UNWIRED).write_bytes(b'must not be read')
    right = _publish(tree, NEW, _frame(NEW).iloc[:0] if empty else _frame(NEW))
    _compile(tree)
    actual = local_tools.get_dataframe(_target())
    expected = pd.concat([left, right])
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert actual.attrs == expected.attrs


def test_unreadable_declared_parquet_keeps_cause_and_wave(tree, monkeypatch):
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    error = PermissionError('injected read failure')
    real = local_tools.get_dataframe

    def read(path):
        if Path(path) == _output(NEW):
            raise error
        return real(path)

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    with pytest.raises(PermissionError) as caught:
        _compile(tree)
    assert caught.value is error
    assert NEW in ' '.join(error.__notes__)
    assert not _target().exists()


@pytest.mark.parametrize('bad', ['wrong wave', 'duplicate', 'missing column', 'wrong index'])
def test_invalid_input_never_publishes(tree, bad):
    _publish(tree, '1987-88')
    other = _frame(UNWIRED if bad == 'wrong wave' else NEW)
    if bad == 'duplicate':
        other = pd.concat([other, other])
    if bad == 'missing column':
        other = other.drop(columns='Price')
    if bad == 'wrong index':
        other = other.reset_index('obs')
    _publish(tree, NEW, other)
    with pytest.raises(ValueError, match='community_prices'):
        _compile(tree)
    assert not _target().exists()


def _make(country, target=None):
    return subprocess.run(['make', '-s', target or str(_target())], cwd=country.file_path / '_',
                          env=_script_subprocess_env(), capture_output=True, text=True)


@pytest.mark.skipif(not shutil.which('make'), reason='requires GNU Make')
@pytest.mark.parametrize('exit_code', [0, 7])
def test_make_cannot_borrow_old_wave_after_failed_or_no_output_producer(tree, exit_code):
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    producer = tree.file_path / NEW / '_' / 'community_prices.py'
    producer.write_text(f'raise SystemExit({exit_code})\n')
    _target().parent.mkdir(parents=True, exist_ok=True)
    _target().write_bytes(b'previous output')
    result = _make(tree)
    assert result.returncode != 0
    assert NEW in result.stderr
    assert _target().read_bytes() == b'previous output'


@pytest.mark.skipif(not shutil.which('make'), reason='requires GNU Make')
@pytest.mark.parametrize('target', [None, 'community_prices.parquet'])
def test_direct_country_make_from_empty_data_root(tree, target):
    result = _make(tree, target)
    assert result.returncode == 0, result.stderr
    inputs = [local_tools.get_dataframe(_output(w)) for w in ('1987-88', NEW)]
    pd.testing.assert_frame_equal(local_tools.get_dataframe(_target()), pd.concat(inputs),
                                  check_exact=True)
    assert not _output(UNWIRED).exists()
    assert not list(tree.file_path.rglob('*.parquet'))


def test_compiler_refuses_existing_stale_file_after_input_change(tree):
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    (tree.file_path / NEW / '_' / 'community_prices.py').write_text('# changed\n')
    with pytest.raises(RuntimeError, match=f'{NEW}.*stale'):
        _compile(tree)
    assert not _target().exists()


@pytest.mark.parametrize('backend, no_make', [('dvc', False), ('make', False),
                                             ('dvc', True), ('make', True)])
def test_unwired_cold_subset_and_healthy_country_routes(tree, monkeypatch, backend, no_make):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    if no_make:
        monkeypatch.setenv('PATH', '')
    expect_fallback = shutil.which('make') is None
    with warnings.catch_warnings(record=True) as reports:
        warnings.simplefilter('always')
        absent = tree.community_prices(waves=[UNWIRED])
    assert any('Makefile execution failed' in str(w.message) for w in reports) == expect_fallback
    assert not any('no freshness proof' in str(w.message) for w in reports)
    assert absent.empty
    assert not _output(UNWIRED).exists()
    full = tree.community_prices()
    assert list(full.index.get_level_values('t')) == ['1987-88', NEW]
    assert full['Price'].tolist() == [2.5, 2.5]
    for w in tree.waves:
        subset = tree.community_prices(waves=[w])
        want = full[full.index.get_level_values('t') == w]
        pd.testing.assert_frame_equal(subset, want, check_exact=True)
    pd.testing.assert_frame_equal(tree.community_prices(), full, check_exact=True)
    assert not list(tree.file_path.rglob('*.parquet'))


@pytest.mark.parametrize('backend', ['dvc', 'make'])
def test_country_does_not_use_old_parquets_when_one_producer_fails(tree, monkeypatch, backend):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    _target().parent.mkdir(parents=True, exist_ok=True)
    local_tools.to_parquet(_frame('1987-88'), _target(), absolute_path=True)
    (tree.file_path / NEW / '_' / 'community_prices.py').write_text('raise SystemExit(7)\n')
    with pytest.raises((subprocess.CalledProcessError, RuntimeError)) as caught:
        tree.community_prices()
    assert NEW in str(caught.value)


def test_readable_yaml_only_wave_is_included(tree):
    (tree.file_path / UNWIRED / '_' / 'data_info.yml').write_text(
        'community_prices:\n  file: invented.dta\n')
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    path = _output(UNWIRED)
    path.parent.mkdir(parents=True)
    local_tools.to_parquet(_frame(UNWIRED), path, absolute_path=True,
                           cache_hash=tree[UNWIRED]._input_hash(TABLE))
    _compile(tree)
    assert local_tools.get_dataframe(_target()).index.unique('t').tolist() == tree.waves


def test_unstamped_manual_producer_is_disclosed(tree):
    _publish(tree, '1987-88')
    _output(NEW).parent.mkdir(parents=True)
    local_tools.to_parquet(_frame(NEW), _output(NEW), absolute_path=True)
    with pytest.warns(RuntimeWarning, match=f'{NEW}.*no freshness proof'):
        _compile(tree)
    assert local_tools.get_dataframe(_target()).index.unique('t').tolist() == ['1987-88', NEW]


def test_corrupt_file_stops_before_write(tree):
    _publish(tree, '1987-88')
    _output(NEW).parent.mkdir(parents=True)
    _output(NEW).write_bytes(b'invalid')
    with pytest.raises(local_tools.ParquetFormatError) as caught:
        _compile(tree)
    assert NEW in ' '.join(caught.value.__notes__)
    assert not _target().exists()


def test_replacement_during_read_cannot_authenticate_the_previous_frame(tree, monkeypatch):
    _publish(tree, '1987-88')
    _publish(tree, NEW)
    real = local_tools.get_dataframe

    def replace(path):
        frame = real(path)
        if Path(path) == _output(NEW):
            with _launch_wave_stamp(tree[NEW], TABLE):
                local_tools.to_parquet(_frame(NEW), path, absolute_path=True)
        return frame

    monkeypatch.setattr(local_tools, 'get_dataframe', replace)
    with pytest.raises(RuntimeError, match=f'{NEW}.*changed'):
        _compile(tree)
    assert not _target().exists()


def test_prepared_inputs_are_verified_without_rerunning_producers(tree, monkeypatch):
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    monkeypatch.setenv('LSMS_MAKE_BUILD_STACK', '[["GhanaLSS", "community_prices"]]')
    for w in ('1987-88', NEW):
        (tree.file_path / w / '_' / 'community_prices.py').write_text('raise SystemExit(7)\n')
        _publish(tree, w)
    _compile(tree)
    saved = _target().read_bytes()
    local_tools.to_parquet(_frame(NEW), _output(NEW), absolute_path=True)
    with pytest.raises(RuntimeError, match=f'{NEW}.*unproved'):
        _compile(tree)
    assert _target().read_bytes() == saved


def test_python_fallback_cannot_reuse_unstamped_output_after_noop(tree, monkeypatch):
    monkeypatch.setenv('PATH', '')
    _publish(tree, '1987-88')
    _output(NEW).parent.mkdir(parents=True)
    local_tools.to_parquet(_frame(NEW), _output(NEW), absolute_path=True)
    (tree.file_path / NEW / '_' / 'community_prices.py').write_text('raise SystemExit(0)\n')
    with pytest.warns(UserWarning, match='Makefile execution failed'), pytest.raises(
            LostWaveError, match=NEW) as caught:
        tree.community_prices()
    assert caught.value.country == tree.name
    assert caught.value.table == TABLE
    assert caught.value.waves == (NEW,)
    # GH #1748 lets the ordinary API cache proved subsets even when the full
    # request fails. This file must neither claim nor serve the missing wave.
    covered = local_tools.read_parquet_cache_waves(_target())
    assert '1987-88' in covered and NEW not in covered
    assert list(tree.community_prices(waves=['1987-88']).index.unique('t')) == ['1987-88']
    with pytest.warns(UserWarning, match='Makefile execution failed'), pytest.raises(
            LostWaveError, match=NEW):
        tree.community_prices()

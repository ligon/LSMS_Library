"""GH1204: real Uganda routing respects native crop wave coverage.

The actual registry and Makefile select the builder. Synthetic native writes
exercise the shipped Wave read/audit path without requiring microdata.
Held-source raw/public/Feature and fresh-process checks are separate evidence.

Since GH #2152 (U13) every Uganda wave has a native crop builder, 2005-06's on
Farm-level rows.  The barren-wave cases (a declared wave with no native
builder) run on a copy of Uganda's config tree with that one script removed,
which is the configuration they were written against.
"""
from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pandas as pd
import pytest

import lsms_library.country as C
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root, data_root


needs_make = pytest.mark.skipif(shutil.which('make') is None,
                                reason='GNU make not on PATH')
SUPPORTED = '2018-19'
BARREN = '2005-06'   # barren only in the `barren_tree` copy (GH #2152)
NATIVE_INDEX = ['t', 'i', 'plot_id', 'j', 'u', 'condition', 'season',
                'production_obs']
NATIVE_COLUMNS = ['Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold',
                  'Condition_sold', 'harvest_month', 'harvest_year', 'intercropped',
                  'KgFactor', 'KgFactor_sold', 'KgFactor_raw', 'harvest_status']


@needs_make
def test_uganda_crop_has_no_country_builder():
    assert C.Country('Uganda', preload_panel_ids=False)._has_country_builder(
        'crop_production') is False


@pytest.fixture
def barren_tree(tmp_path, monkeypatch):
    """Uganda's config tree without 2005-06's crop script (pre-GH #2152)."""
    root = tmp_path / 'countries'
    shutil.copytree(countries_root() / 'Uganda', root / 'Uganda',
                    ignore=shutil.ignore_patterns('*.parquet', '__pycache__'))
    (root / 'Uganda' / BARREN / '_' / 'crop_production.py').unlink()
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    countries_root.cache_clear()
    yield root
    countries_root.cache_clear()


def _make_crop_scripts(tmp_path):
    c = C.Country('Uganda', preload_panel_ids=False)
    result = subprocess.run(
        ['make', '-n', f'LSMS_DATA_ROOT={tmp_path / "data"}', 'crop_production'],
        cwd=c.file_path / '_', capture_output=True, text=True, check=True)
    lines = [line for line in result.stdout.splitlines()
             if 'python ./crop_production.py' in line]
    assert 'var/crop_production.parquet' not in result.stdout
    assert not (tmp_path / 'data').exists()
    return c, result.stdout, lines


@needs_make
def test_direct_make_crop_target_builds_every_native_wave(tmp_path):
    c, stdout, lines = _make_crop_scripts(tmp_path)
    assert len(lines) == len(c.waves) == 8
    assert all(f'../{w}/_' in stdout for w in c.waves)


@needs_make
def test_direct_make_crop_target_builds_native_waves_only(barren_tree, tmp_path):
    c, stdout, lines = _make_crop_scripts(tmp_path)
    assert c.file_path == barren_tree / 'Uganda'
    assert len(lines) == 7
    assert all(f'../{w}/_' in stdout for w in c.waves if w != BARREN)
    assert f'../{BARREN}/_' not in stdout


@pytest.fixture
def native_crop(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    data_root.cache_clear()
    C._GRAIN_LEDGER.clear()
    built = []

    def write_native(cwd, relative, *, force=False):
        wave = Path(relative).parts[0]
        assert (C.Country('Uganda', preload_panel_ids=False).file_path
                / wave / '_' / 'crop_production.py').exists()
        built.append(wave)
        frame = pd.DataFrame({
            't': [wave] * 3, 'i': ['raw-house'] * 3,
            'plot_id': ['plot'] * 3, 'j': ['Maize'] * 3, 'u': ['Kg'] * 3,
            'condition': ['fresh'] * 3, 'season': ['A'] * 3,
            'production_obs': ['slot:1', 'slot:2', 'slot:3'],
            # Match crop_production_for_wave's explicit final projection,
            # independently of the empty constructor's grouping policy.
            'Quantity': [2.5, 2.5, 0.0],
            'Quantity_sold': [1.0, 1.0, 0.0], 'Value_sold': [9.0, 9.0, 0.0],
            'Unit_sold': pd.array(['Kg', 'Kg', None], dtype='string'),
            'Condition_sold': pd.array(['fresh', 'fresh', None], dtype='string'),
            'harvest_month': pd.array([6, 6, None], dtype='Int64'),
            'harvest_year': pd.array([2018, 2018, None], dtype='Int64'),
            'intercropped': pd.array([False, False, None], dtype='boolean'),
            'KgFactor': [1.0, 1.0, 1.0],
            'KgFactor_sold': pd.array([None, None, None], dtype='Float64'),
            'KgFactor_raw': pd.array([None, None, None], dtype='Float64'),
            'harvest_status': pd.array(['mature', 'mature', None], dtype='string'),
        }).set_index(NATIVE_INDEX)
        assert list(frame.columns) == NATIVE_COLUMNS
        frame.attrs['transport_marker'] = {'flag': True, 'integer': 1}
        # Synthetic audit payload tests transport through the real wave read.
        # It makes no claim about Uganda's current native source observations.
        report = {'site': 'reduce_to_agreed', 'kind': 'cells_blanked',
                  'country': 'Uganda', 'table': 'crop_production', 'wave': wave,
                  'levels': NATIVE_INDEX, 'rows': 3, 'groups': 3,
                  'destroyed': 0, 'nan_key_rows': 0, 'cells_blanked': 1,
                  'conflicting_groups': 1, 'columns': {'Unit_sold': 1},
                  'examples': ['synthetic GH1204 transport fixture']}
        target = data_root('Uganda') / wave / '_' / 'crop_production.parquet'
        target.parent.mkdir(parents=True, exist_ok=True)
        # The reviewed native Uganda crop recipes issue their own input key.
        # Model that producer receipt, not the unsupported legacy incumbent.
        key = C.Country('Uganda', preload_panel_ids=False)[wave]._input_hash('crop_production')
        assert key
        lt.to_parquet(frame, target, absolute_path=True, cache_hash=key, grain_audit=[report])

    monkeypatch.setattr(C, '_build_wave_script_target', write_native)
    monkeypatch.setattr(lt, '_warm_dvc_cache_for_feature', lambda *a, **k: None)
    # Preserve real metadata/finalization, without building a second feature.
    monkeypatch.setattr(C.Country, '_join_v_from_sample', lambda self, df: df)
    real_run = C.subprocess.run

    def probe_only(command, *args, **kwargs):
        if isinstance(command, list) and command and command[0] == 'make' and '-n' in command:
            return real_run(command, *args, **kwargs)
        raise AssertionError('selected the retired country crop builder')

    monkeypatch.setattr(C.subprocess, 'run', probe_only)

    def country():
        c = C.Country('Uganda', preload_panel_ids=False)
        c._panel_ids_attempted = True
        c._updated_ids_cache = {w: {'raw-house': 'canonical-house'} for w in c.waves}
        return c

    yield country, built, data_root('Uganda') / 'var' / 'crop_production.parquet'
    C._GRAIN_LEDGER.clear()
    data_root.cache_clear()


def _waves(frame):
    return set(frame.index.get_level_values('t'))


@needs_make
@pytest.mark.parametrize('backend', ['dvc', 'make'])
def test_supported_cold_subset_keeps_native_observations_and_audit(
        native_crop, monkeypatch, backend):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    country, built, var = native_crop
    out = country().crop_production(waves=[SUPPORTED], currency=None)
    assert built == [SUPPORTED]
    assert len(out) == 3 and out.index.is_unique
    assert _waves(out) == {SUPPORTED}
    assert out.index.get_level_values('i').tolist() == ['canonical-house'] * 3
    assert out.index.get_level_values('production_obs').tolist() == ['slot:1', 'slot:2', 'slot:3']
    assert out.Quantity.tolist() == [2.5, 2.5, 0.0]
    assert out.KgFactor.tolist() == [1.0, 1.0, 1.0]
    # GH1535: the public carrier is text; cached native answers stay numeric.
    assert out.harvest_month.iloc[:2].tolist() == ['6', '6']
    assert out.intercropped.iloc[:2].tolist() == [False, False]
    assert pd.isna(out.harvest_month.iloc[2]) and pd.isna(out.intercropped.iloc[2])
    assert out.attrs['id_converted'] is True
    assert out.attrs['transport_marker'] == {'flag': True, 'integer': 1}
    assert [r['wave'] for r in C.grain_reports('Uganda', 'crop_production')] == [SUPPORTED]
    native = pd.read_parquet(var.parent.parent / SUPPORTED / '_' / 'crop_production.parquet')
    assert native.harvest_month.dtype == pd.Int64Dtype()
    assert native.harvest_month.iloc[:2].tolist() == [6, 6]
    assert pd.isna(native.harvest_month.iloc[2])
    if backend == 'dvc':
        raw = pd.read_parquet(var)
        assert raw.harvest_month.dtype == pd.Int64Dtype()
        assert raw.harvest_month.iloc[:2].tolist() == [6, 6]
        assert _waves(raw) == {SUPPORTED} and len(raw) == 3
        assert raw.attrs['id_converted'] is True
        assert lt.read_parquet_cache_waves(var) == [SUPPORTED]
        assert lt.read_parquet_grain_audit(var)[0]['wave'] == SUPPORTED
    else:
        assert not var.exists()


@needs_make
@pytest.mark.parametrize('backend', ['dvc', 'make'])
def test_barren_cold_subset_never_populates_crop_cache(barren_tree, native_crop, monkeypatch,
                                                       backend):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    country, built, var = native_crop
    out = country().crop_production(waves=[BARREN], currency=None)
    assert out.empty and not built and not var.exists()
    assert 'production_obs' in out.index.names and 'Quantity' in out.columns


@needs_make
@pytest.mark.parametrize('backend', ['dvc', 'make'])
def test_alternating_requests_keep_raw_coverage_true(barren_tree, native_crop, monkeypatch,
                                                     backend):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    country, built, var = native_crop
    country().crop_production(waves=[SUPPORTED], currency=None)
    before = var.read_bytes() if var.exists() else None
    empty = country().crop_production(waves=[BARREN], currency=None)
    assert empty.empty
    if before is not None:
        assert var.read_bytes() == before, 'barren request replaced other-wave raw cache'
    full = country().crop_production(currency=None)
    assert len(full) == 21 and _waves(full) == set(country().waves) - {BARREN}
    before = var.read_bytes() if var.exists() else None
    subset = country().crop_production(waves=[SUPPORTED], currency=None)
    assert len(subset) == 3 and _waves(subset) == {SUPPORTED}
    assert country().crop_production(waves=[BARREN], currency=None).empty
    if backend == 'dvc' and C._no_cache():
        # Under LSMS_NO_CACHE (`make test-full`) the coverage manifest is not
        # consulted, and the subset build rewrites var/ with its own coverage
        # by design (AGENTS.md, GH #891 caveat; PR #2225 round-2 review).  What
        # must stay true is the manifest: it names what the parquet was built from.
        assert lt.read_parquet_cache_waves(var) == [SUPPORTED]
        assert _waves(pd.read_parquet(var)) == {SUPPORTED}
    elif backend == 'dvc':
        assert var.read_bytes() == before
        assert len(pd.read_parquet(var)) == 21
        assert lt.read_parquet_cache_waves(var) == country().waves
    else:
        assert not var.exists()


@needs_make
@pytest.mark.parametrize('backend', ['dvc', 'make'])
def test_every_wave_is_native_since_2152(native_crop, monkeypatch, backend):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    country, built, var = native_crop
    full = country().crop_production(currency=None)
    assert sorted(built) == country().waves
    assert len(full) == 24 and _waves(full) == set(country().waves)
    lone = country().crop_production(waves=[BARREN], currency=None)
    assert len(lone) == 3 and _waves(lone) == {BARREN}


@needs_make
@pytest.mark.parametrize('backend', ['dvc', 'make'])
@pytest.mark.parametrize('prior', ['cold', 'supported', 'all'])
def test_barren_crop_order_matches_native_declaration_without_cache_writes(
        barren_tree, native_crop, monkeypatch, backend, prior):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    country, built, var = native_crop
    if prior != 'cold':
        populated = country().crop_production(
            waves=[SUPPORTED] if prior == 'supported' else None, currency=None)
        assert list(populated.columns) == NATIVE_COLUMNS
        assert len(populated) == (3 if prior == 'supported' else 21)
    before_built = list(built)
    before = {
        path: (path.read_bytes(), path.stat().st_mode, path.stat().st_mtime_ns)
        for path in var.parent.parent.rglob('*.parquet')
    }
    empty = country().crop_production(waves=[BARREN], currency=None)
    assert empty.empty and list(empty.columns) == NATIVE_COLUMNS
    assert built == before_built
    assert set(var.parent.parent.rglob('*.parquet')) == set(before)
    for path, receipt in before.items():
        assert (path.read_bytes(), path.stat().st_mode, path.stat().st_mtime_ns) == receipt
    assert empty.Quantity.dtype == pd.Float64Dtype()
    assert empty.Quantity_sold.dtype == pd.Float64Dtype()
    assert empty.Value_sold.dtype == pd.Float64Dtype()
    assert empty.KgFactor.dtype == pd.Float64Dtype()
    assert empty.harvest_month.dtype == pd.StringDtype()
    assert empty.intercropped.dtype == pd.BooleanDtype()
    assert empty.Unit_sold.dtype == pd.StringDtype()
    assert empty.Condition_sold.dtype == pd.StringDtype()
    assert 'production_obs' in empty.index.names
    assert empty.attrs['country'] == 'Uganda'
    if backend == 'make' or prior == 'cold':
        assert not var.exists()

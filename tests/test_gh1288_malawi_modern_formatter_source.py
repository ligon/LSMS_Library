"""The ordinary modern Wave hooks must execute the country bytes in their key."""

import os
from pathlib import Path
import shutil
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country, local_tools, paths


WAVE = '2024-25'
STOCK = Path(ll.__file__).parent / 'countries' / 'Malawi'
XS = 'Cross_Sectional/hh_mod_a_filt.dta'
PANEL = 'Panel/hh_mod_a_filt_24.dta'
META = 'Cross_Sectional/hh_mod_meta.dta'
DATE_READS = [XS, PANEL, META, PANEL, PANEL]
MELT = "    return melt_visit_intervals(df, start_base='int_t', out_start='Int_t')"
DAY_MARKER = ("    result = melt_visit_intervals(df, start_base='int_t', out_start='Int_t')\n"
              "    return result.assign(Int_t=result['Int_t'] + pd.Timedelta(days=1))")


@pytest.fixture
def modern(tmp_path, monkeypatch):
    config = tmp_path / 'countries' / 'Malawi'
    for folder, names in (
        ('', ('data_scheme.yml', 'categorical_mapping.org', 'mapping.py', 'malawi.py',
              '_malawi_interview_dates.py',
              'malawi_shocks.py', 'malawi_household_rainfall.py',
              'malawi_household_residence.py',
              'malawi_sample_component.py')),
        (WAVE, ('data_info.yml', 'mapping.py')),
    ):
        dst = config / folder / '_'
        dst.mkdir(parents=True)
        for name in names:
            shutil.copyfile(STOCK / folder / '_' / name, dst / name)
    marker = config / WAVE / 'Documentation' / 'SOURCE.org'
    marker.parent.mkdir()
    marker.touch()

    managed = tmp_path / 'managed'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config.parent))
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.setattr(sys, 'path', sys.path.copy())
    for name in ('malawi', 'malawi_sample_component'):
        # Start clean and restore even if the stock mapping adds an entry.
        monkeypatch.setitem(sys.modules, name, None)
        monkeypatch.delitem(sys.modules, name)
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()

    common = {'ea_id': 'ea', 'district': 'Blantyre', 'region': 'South', 'reside': 'Urban'}
    frames = {
        XS: pd.DataFrame({
            **common, 'case_id': [11, 12], 'interviewDate': ['2024-02-29', '2024-07-11'],
            'hh_wgt': [7., 8.],
        }),
        PANEL: pd.DataFrame({
            **common, 'case_id': [11, 118, 119], 'y5_hhid': ['refresh', 'retained', 'undated'],
            'y4_hhid': ['', 'old-18', 'old-19'], 'interviewDate': ['2024-02-29', '2024-08-15', ''],
            'consumption_date': ['2024-03-03T09:10:11', '2024-08-18T07:00:00',
                                 '2024-09-20T08:00:00'],
            'wt_cross': [3., 4., 5.], 'wt_long': [float('nan'), 6., 7.],
        }),
        META: pd.DataFrame({
            'case_id': [11, 12],
            'moduleG_start_date': ['2024-03-03T09:10:11', '2024-07-11T12:00:00'],
        }),
    }
    reads = []

    def reader(path, **kwargs):
        key = Path(path).resolve().relative_to(config / WAVE / 'Data').as_posix()
        assert key in frames
        reads.append(key)
        return frames[key].copy()

    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    monkeypatch.setattr(country, 'get_dataframe', reader)
    try:
        yield config, managed, reads
    finally:
        paths.countries_root.cache_clear()
        paths.data_root.cache_clear()


def _wave():
    return ll.Country('Malawi', preload_panel_ids=False)[WAVE]


def _edit(source, old, new):
    content = source.read_text()
    assert content.count(old) == 1
    source.write_text(content.replace(old, new))


def _build(table, managed):
    wave = _wave()
    key = wave._input_hash(table)
    frame = wave.grab_data(table)
    parquet = managed / 'Malawi' / WAVE / '_' / f'{table}.parquet'
    assert key and local_tools.read_parquet_cache_hash(parquet) == key
    # PyArrow reads the non-missing nullable visit level back as int64.
    pd.testing.assert_frame_equal(pd.read_parquet(parquet), frame,
                                  check_index_type=table != 'interview_date')
    return key, frame, parquet


def test_date_reload_and_warm_serve_the_new_country_source(modern, monkeypatch):
    config, managed, reads = modern
    key_a, old, parquet = _build('interview_date', managed)
    assert old.index.names == ['t', 'i', 'visit']
    assert old.index.is_unique and set(old.index.get_level_values('visit')) == {1}
    assert str(old['Int_t'].dtype) == 'datetime64[us]'
    assert old.droplevel(['t', 'visit'])['Int_t'].to_dict() == {
        'cs-24-11': pd.Timestamp('2024-02-29'),
        'cs-24-12': pd.Timestamp('2024-07-11'),
        'retained': pd.Timestamp('2024-08-15'),
    }
    assert reads == DATE_READS
    _edit(config / '_' / 'malawi.py', MELT, DAY_MARKER)

    reads.clear()
    key_b, rebuilt, _ = _build('interview_date', managed)
    assert key_b != key_a and reads == DATE_READS
    snapshot = parquet.stat(), parquet.read_bytes()

    def no_rebuild(*args, **kwargs):
        pytest.fail('B-stamped warm Wave must not execute a formatter or read a cover')

    monkeypatch.setattr(local_tools, 'get_dataframe', no_rebuild)
    monkeypatch.setattr(country, 'get_dataframe', no_rebuild)
    monkeypatch.setattr(country.Wave, 'formatting_functions', property(no_rebuild))
    warm = _wave().grab_data('interview_date')
    assert (parquet.stat().st_ino, parquet.stat().st_mtime_ns, parquet.read_bytes()) == (
        snapshot[0].st_ino, snapshot[0].st_mtime_ns, snapshot[1])
    assert local_tools.read_parquet_cache_hash(parquet) == key_b
    expected = old.assign(Int_t=old['Int_t'] + pd.Timedelta(days=1))
    # Compare both answers after the warm read, so a red run also witnesses
    # the stale payload being served from a B-stamped parquet.
    actual_days = [frame['Int_t'].dt.strftime('%Y-%m-%d').tolist() for frame in (rebuilt, warm)]
    expected_days = expected['Int_t'].dt.strftime('%Y-%m-%d').tolist()
    assert actual_days == [expected_days, expected_days]
    pd.testing.assert_frame_equal(rebuilt, expected)
    pd.testing.assert_frame_equal(warm, expected, check_index_type=False)


def test_sample_reload_binds_both_component_callbacks(modern):
    config, managed, reads = modern
    key_a, old, _ = _build('sample', managed)
    by_i = old.droplevel('t')
    assert by_i.SampleComponent.to_dict() == {
        'cs-24-11': 'IHS', 'cs-24-12': 'IHS', 'retained': 'IHPS', 'undated': 'IHPS',
    }
    assert by_i.loc['cs-24-11', ['weight', 'ihps_hhid', 'ihps_weight']].tolist() == [
        7., 'refresh', 3.,
    ]
    assert by_i.loc['retained', ['weight', 'panel_weight', 'ihps_weight']].tolist() == [
        4., 6., 4.,
    ]
    assert pd.isna(by_i.loc['cs-24-11', 'panel_weight'])

    source = config / '_' / 'malawi_sample_component.py'
    stat = source.stat()
    _edit(source, "return 'IHS'", "return 'IXS'")
    _edit(source, "return 'IHPS'", "return 'IPNL'")
    os.utime(source, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert source.stat().st_size == stat.st_size
    reads.clear()
    key_b, rebuilt, _ = _build('sample', managed)
    assert key_b != key_a and reads == [XS, PANEL, PANEL]
    expected = old.assign(SampleComponent=old.SampleComponent.replace({'IHS': 'IXS', 'IHPS': 'IPNL'}))
    pd.testing.assert_frame_equal(rebuilt, expected)


def test_reloaded_refresh_refusal_leaves_the_previous_parquet(modern):
    config, managed, reads = modern
    key_a, _, parquet = _build('interview_date', managed)
    previous = parquet.read_bytes()
    _edit(config / '_' / 'malawi.py',
          "    generation = cached_file_hash(cover.with_suffix('.dta.dvc'))",
          "    raise ValueError('invented refusal in the current refresh helper')")
    wave = _wave()
    assert wave._input_hash('interview_date') != key_a
    reads.clear()
    with pytest.raises(ValueError, match='current refresh helper'):
        wave.grab_data('interview_date')
    assert reads == DATE_READS[:-1]
    assert parquet.read_bytes() == previous
    assert local_tools.read_parquet_cache_hash(parquet) == key_a


def test_linked_mapping_uses_the_configured_country(modern, tmp_path):
    config, managed, _ = modern
    donor = tmp_path / 'donor' / 'Malawi'
    shutil.copytree(config, donor)
    mapping = config / WAVE / '_' / 'mapping.py'
    mapping.unlink()
    mapping.symlink_to(donor / WAVE / '_' / mapping.name)
    _edit(config / '_' / 'malawi.py', 'CS_24 = "cs-24-"', 'CS_24 = "local-"')
    _edit(config / '_' / 'malawi.py', MELT, DAY_MARKER)

    _, dates, _ = _build('interview_date', managed)
    assert dates.droplevel(['t', 'visit'])['Int_t'].to_dict() == {
        'local-11': pd.Timestamp('2024-03-01'),
        'local-12': pd.Timestamp('2024-07-12'),
        'retained': pd.Timestamp('2024-08-16'),
    }


@pytest.mark.parametrize('problem, error, match', [
    ('prefix', TypeError, 'CS_24'),
    ('missing-callback', ImportError, 'ihps_component'),
    ('noncallable', TypeError, 'ihps_component'),
    ('file', ImportError, 'malawi_sample_component.py'),
])
def test_missing_or_malformed_named_binding_is_loud(modern, problem, error, match):
    config, managed, reads = modern
    component = config / '_' / 'malawi_sample_component.py'
    if problem == 'prefix':
        _edit(config / '_' / 'malawi.py', 'CS_24 = "cs-24-"', 'CS_24 = 24')
    elif problem == 'missing-callback':
        _edit(component, 'def ihps_component', 'def another_name')
    elif problem == 'noncallable':
        component.write_text(component.read_text() + '\nihps_component = None\n')
    else:
        component.unlink()
    with pytest.raises(error, match=match):
        _wave().grab_data('sample')
    assert not reads and not list(managed.rglob('*.parquet'))

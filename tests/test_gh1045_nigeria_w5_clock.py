"""Invented W5 household covers exercise the real shared-script date producer."""

import runpy
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.datetime_parse import DatetimeParseWarning, _clear_datetime_reports
from lsms_library.paths import countries_root


PP = '../Data/Post Planting Wave 5/Household/secta_plantingw5.dta'
PH = '../Data/Post Harvest Wave 5/Household/secta_harvestw5.dta'


def test_w5_uses_own_cover_clocks_and_stamps_each_visit(monkeypatch, tmp_path):
    nigeria = countries_root() / 'Nigeria'
    script = nigeria / '2023-24' / '_' / 'interview_date.py'
    covers = {
        PP: pd.DataFrame({
            'hhid': ['101', '102', '103'],
            'InterviewStart': ['2023-11-05T23:59:59', '', '2023-08-01T09:08:07'],
            'interview_result': ['7. REFUSED', '1. COMPLETE', '6. UNAVAILABLE FOR INTERVIEW'],
        }),
        PH: pd.DataFrame({
            'hhid': ['101', '105', '106', '107', '108'],
            'InterviewStart': ['2024-05-03T00:01:02', '2024-02-02T07:06:05',
                               '2024-02-30T09:00:01', '2024-02-03T01:02:03Z', None],
            'interview_result': ['1. COMPLETE', '8. ALL HH MEMBERS DECEASED',
                                 '1. COMPLETE', '7. REFUSED', '1. COMPLETE'],
            # Simulate values carried forward from the other visit.
            'InterviewStart_pp': ['2023-11-05T23:59:59'] * 5,
        }),
    }
    reads = []

    def read_cover(path, *, convert_categoricals, **kwargs):
        assert convert_categoricals
        reads.append(path)
        return covers[path].copy()

    _clear_datetime_reports()
    local_tools._resolve_data_path.cache_clear()
    monkeypatch.delenv('LSMS_DATE_STRICT', raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(nigeria / '_'))
    monkeypatch.setattr(local_tools, 'get_dataframe', read_cover)
    monkeypatch.setattr(local_tools, 'data_root', lambda country: tmp_path / country)
    try:
        with pytest.warns(DatetimeParseWarning) as warned:
            runpy.run_path(str(script))

        assert [item.message.report['wave'] for item in warned] == ['2024Q1']
        assert reads == [PP, PH]
        assert {p for p in local_tools.scan_script_data_refs(script)
                if Path(p).suffix == '.dta'} == {PP, PH}

        output = tmp_path / 'Nigeria' / '2023-24' / '_' / 'interview_date.parquet'
        frame = pd.read_parquet(output)
        index = pd.MultiIndex.from_tuples(
            [('101', '2023Q3'), ('103', '2023Q3'), ('101', '2024Q1'), ('105', '2024Q1')],
            names=['i', 't'],
        )
        expected = pd.DataFrame({
            'int_t': pd.array(['2023-11-05T23:59:59', '2023-08-01T09:08:07',
                               '2024-05-03T00:01:02', '2024-02-02T07:06:05'],
                              dtype='datetime64[us]'),
            'InterviewResult': pd.array(['Refused', 'Unavailable for interview', 'Completed',
                                         'All household members deceased'], dtype='str'),
        }, index=index)
        pd.testing.assert_frame_equal(frame, expected, check_exact=True, check_index_type=False)
        assert frame.index.is_unique
        assert frame['int_t'].dt.tz is None

        reports = local_tools.read_parquet_datetime_audit(output)
        assert len(reports) == 2
        by_wave = {report['wave']: report for report in reports}
        assert set(by_wave) == {'2023Q3', '2024Q1'}
        for report in by_wave.values():
            assert report['calendar'] == 'gregorian'
            assert report['wave_folder'] == '2023-24'
            assert report['imputed_day'] == report['imputed_month'] == report['outside_window'] == 0
        assert (by_wave['2023Q3']['n'], by_wave['2023Q3']['missing'],
                by_wave['2023Q3']['parsed']) == (3, 1, 2)
        assert (by_wave['2024Q1']['n'], by_wave['2024Q1']['missing'],
                by_wave['2024Q1']['parsed'], by_wave['2024Q1']['unparsed']) == (5, 1, 2, 2)
    finally:
        _clear_datetime_reports()
        local_tools._resolve_data_path.cache_clear()


def test_country_make_reuses_prepared_w5_output(tmp_path):
    """The strict Make parent prepares the managed output, not the old alias."""
    import os
    import shutil
    import subprocess

    if shutil.which('make') is None:
        pytest.skip('GNU make not on PATH')
    source = countries_root() / 'Nigeria' / '_' / 'Makefile'
    config = tmp_path / 'config' / 'Nigeria'
    country_dir = config / '_'
    wave_dir = config / '2023-24' / '_'
    country_dir.mkdir(parents=True)
    wave_dir.mkdir(parents=True)
    shutil.copyfile(source, country_dir / 'Makefile')
    (wave_dir / 'interview_date.py').write_text('raise SystemExit(17)\n')
    (country_dir / 'interview_date.py').write_text('print("invented concat ran")\n')
    data = tmp_path / 'managed'
    prepared = data / 'Nigeria' / '2023-24' / '_' / 'interview_date.parquet'
    prepared.parent.mkdir(parents=True)
    prepared.write_text('invented prepared evidence\n')
    old_bytes = prepared.read_bytes()
    old_mtime = prepared.stat().st_mtime_ns
    target = data / 'Nigeria' / 'var' / 'interview_date.parquet'
    env = dict(os.environ, LSMS_DATA_ROOT=str(data), LSMS_DATA_DIR=str(data))
    result = subprocess.run(
        ['make', '-s', '-j1', f'VAR_DIR={target.parent}', str(target)],
        cwd=country_dir, env=env, capture_output=True, text=True, timeout=20,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == 'invented concat ran'
    assert prepared.read_bytes() == old_bytes and prepared.stat().st_mtime_ns == old_mtime
    assert not (wave_dir / 'interview_date.parquet').exists()

"""Strict Ethiopia prepared Make reads original physical Ethiopian MONTH proof."""
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, country as ct, datetime_parse as dt, local_tools as lt

from tests.test_gh1045_ethiopia_crop_month_ordinary import OPERANDS, TABLE, W1, W4, pair


def prepared_paths(root):
    ownership = {Path('Ethiopia') / w / '_' / 'crop_production.parquet': ([w], False)
                 for w in OPERANDS}
    return ownership, [root / rel for rel in ownership]


def put(path, reports):
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table({'invented': [1]})
    if reports is not None:
        table = table.replace_schema_metadata({lt._DATETIME_AUDIT_KEY: json.dumps(reports).encode()})
    pq.write_table(table, path)


@pytest.mark.parametrize('fault', ['missing', 'foreign', 'wrong-wave', 'wrong-table', 'calendar',
                                  'duplicate', 'cache-derived', 'extra', 'wrong-count'])
def test_preparation_does_not_certify_unproved_report(tmp_path, fault):
    ownership, paths = prepared_paths(tmp_path)
    for path in paths:
        wave = path.parent.parent.name
        reports = pair(wave)
        if wave == W4:
            if fault == 'missing':
                reports = None
            elif fault == 'duplicate':
                reports[1] = dict(reports[0])
            elif fault == 'extra':
                reports.append({**reports[0], 'column': 'not_owned'})
            else:
                field, value = {
                    'foreign': ('country', 'Mali'), 'wrong-wave': ('wave_folder', '2021-22'),
                    'wrong-table': ('table', 'plot_inputs'), 'calendar': ('calendar', 'gregorian'),
                    'cache-derived': ('from_cache', True), 'wrong-count': ('n', 73),
                }[fault]
                reports[0][field] = value
        put(path, reports)
    with pytest.raises(dt.DatetimeParseError, match='no unique usable month-parse report'):
        ct._ethiopia_prepared_crop_month_reports(tmp_path, paths, ownership, {W4})
    notes = ct._ethiopia_prepared_crop_month_reports(tmp_path, paths, ownership, {W1})
    assert {r['wave'] for r in notes} == set(OPERANDS) - {W4}


def test_preparation_requires_five_distinct_physical_files(tmp_path):
    ownership, paths = prepared_paths(tmp_path)
    for path in paths:
        put(path, pair(path.parent.parent.name))
    for damaged in (paths[:-1], paths[:-1] + paths[:1]):
        with pytest.raises(dt.DatetimeParseError, match='incomplete prepared Wave ownership'):
            ct._ethiopia_prepared_crop_month_reports(tmp_path, damaged, ownership, {W1})
    paths[-1].unlink()
    paths[-1].symlink_to(paths[0])
    with pytest.raises(dt.DatetimeParseError, match='incomplete prepared Wave ownership'):
        ct._ethiopia_prepared_crop_month_reports(tmp_path, paths, ownership, {W1})


def test_prepared_report_is_opened_original_with_zero_and_bad_sibling(tmp_path, monkeypatch):
    ownership, paths = prepared_paths(tmp_path)
    for path in paths:
        wave = path.parent.parent.name
        put(path, pair(wave, bad=wave == W4, empty_planting=wave == W1))

    def path_only(*args):
        raise AssertionError('must not collect reports via a path fallback')

    monkeypatch.setattr(ct, 'read_parquet_datetime_audit', path_only)
    reports = ct._ethiopia_prepared_crop_month_reports(tmp_path, paths, ownership, {W1})
    assert len(reports) == 10
    assert next(r for r in reports if (r['wave'], r['column']) == (W1, OPERANDS[W1][1]))['n'] == 0
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    with dt._strict_date_consumer('Ethiopia', TABLE, [W4], {}):
        with pytest.raises(dt.DatetimeParseError, match=r'2018-19/s9q08b.*out_of_range=1'):
            dt.replay_datetime_audit(reports, 'Ethiopia', TABLE, waves=[W4])


@pytest.mark.parametrize('claim', ['ordinary', 'Mali-marker', 'altered', 'no-manifest', 'duplicate-coverage'])
def test_warm_make_needs_same_snapshot_private_marker(tmp_path, monkeypatch, claim):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    obj = Country('Ethiopia', preload_panel_ids=False)
    monkeypatch.setattr(obj, '_table_cache_hash', lambda a, b: 'current')
    path = tmp_path / 'crop_production.parquet'
    dates = [r for wave in OPERANDS for r in pair(wave)]
    pd.DataFrame({'invented': [1]}).to_parquet(path)
    coverage = list(OPERANDS) if claim != 'no-manifest' else None
    if claim == 'duplicate-coverage':
        coverage += [W1]
    marker = None if claim in {'ordinary', 'Mali-marker'} else ct._ethiopia_crop_month_make_stamp(dates)
    if claim == 'altered':
        dates[0]['column'] = 'not_owned'
    if claim == 'duplicate-coverage':
        # The writer intentionally canonicalizes coverage. A malformed footer
        # from a different writer still cannot satisfy the exact Make gate.
        t = pq.read_table(path)
        t = t.replace_schema_metadata({**t.schema.metadata,
            lt._CACHE_WAVES_KEY: json.dumps(coverage).encode()})
        pq.write_table(t, path)
        coverage = None
    foreign = b'other-country-marker' if claim == 'Mali-marker' else None
    assert lt.stamp_parquet_hash(path, 'current', cache_waves=coverage, datetime_audit=dates,
                                 _ethiopia_prepared_crop_months=marker,
                                 _mali_prepared_crop_months=foreign)
    options = {'_ethiopia_prepared_crop_months': True}
    if claim in {'ordinary', 'Mali-marker'}:
        value, _, reason = obj._read_l2_country_cache(TABLE, path, [W1], **options)
        assert value is None and 'no reviewed Ethiopia prepared Make receipt' in reason
    else:
        with pytest.raises(dt.DatetimeParseError, match='malformed or changed prepared Make receipt'):
            obj._read_l2_country_cache(TABLE, path, [W1], **options)


def test_authorized_prepared_footer_is_not_ordinary_evidence(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    obj = Country('Ethiopia', preload_panel_ids=False)
    obj.assume_cache_fresh = True
    monkeypatch.setattr(ct, 'data_root', lambda name: tmp_path)
    monkeypatch.setattr(obj, '_table_cache_hash', lambda *args: 'current')
    path = tmp_path / 'var' / f'{TABLE}.parquet'
    path.parent.mkdir()
    notes = [report for w in OPERANDS for report in pair(w, empty_planting=w == W1)]
    index = pd.MultiIndex.from_tuples([(W1, 'Invented')], names=['t', 'i'])
    pd.DataFrame({'Quantity': [1.5]}, index=index).to_parquet(path)
    assert lt.stamp_parquet_hash(path, 'current', cache_waves=list(OPERANDS),
                                 make_inputs={'tables': {}, 'sources': {}}, datetime_audit=notes,
                                 _ethiopia_prepared_crop_months=ct._ethiopia_crop_month_make_stamp(notes))
    original = path.read_bytes()
    with dt._strict_date_consumer('Ethiopia', TABLE, [W1], {}):
        ordinary, covered, reason = obj._read_l2_country_cache(TABLE, path, [W1])
        assert ordinary is covered is None and 'no reviewed ordinary' in reason
        assert obj._read_assumed_fresh_cache(TABLE, [W1]) is None
        approved, covered, reason = obj._read_l2_country_cache(
            TABLE, path, [W1], _ethiopia_prepared_crop_months=True)
        assert approved['Quantity'].tolist() == [1.5]
        assert set(covered) == set(OPERANDS) and reason is None
    assert path.read_bytes() == original

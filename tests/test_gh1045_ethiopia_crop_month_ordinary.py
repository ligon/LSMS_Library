"""Strict Ethiopia crop MONTH admission uses the original Wave footer."""
from types import SimpleNamespace

import pytest

from lsms_library import Country, country as ct, datetime_parse as dt


TABLE = 'crop_production'
W1, W4 = '2011-12', '2018-19'
OPERANDS = {
    W1: ('ph_s9q13_b', 'pp_s4q12_a'),
    '2013-14': ('ph_s9q07_b', 'pp_s4q12_a'),
    '2015-16': ('ph_s9q07_b', 'pp_s4q12_a'),
    W4: ('s9q08b', 's4q13a'),
    '2021-22': ('s9q08b', 's4q13a'),
}


@pytest.fixture
def strict(monkeypatch):
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.setattr(dt, '_DATETIME_LEDGER', {})
    monkeypatch.setattr(ct, '_GRAIN_LEDGER', {})


def pair(wave, *, bad=False, empty_planting=False):
    base = dict.fromkeys((*dt._PARTITION, *dt._SUBSETS), 0)
    return [{**base, 'country': 'Ethiopia', 'table': TABLE, 'wave': wave, 'wave_folder': wave,
             'site': 'parse_datetime', 'kind': 'month', 'calendar': 'ethiopian',
             'column': name, 'n': n, 'parsed': n - bad, 'out_of_range': int(bad)}
            for name, n in zip(OPERANDS[wave], (2, 0 if empty_planting else 3))]


def replay(wave, reports):
    held = SimpleNamespace(_country_grain_stamp=lambda: None,
                           _country_datetime_stamp=lambda: reports)
    ct._replay_wave_stamp(None, 'Ethiopia', TABLE, wave, footer=held)


@pytest.mark.parametrize('wave', OPERANDS)
def test_exact_five_ethiopia_crop_month_owners(wave, strict):
    assert dt._date_receipt_columns('Ethiopia', TABLE, wave) == OPERANDS[wave]
    assert dt.internal_month_operand_fingerprint('Ethiopia', wave, TABLE)
    assert not dt.internal_month_operand_fingerprint('Ethiopia', wave, 'sample')
    with dt._strict_date_consumer('Ethiopia', TABLE, [wave], {}):
        replay(wave, pair(wave, empty_planting=True))
    reports = dt.datetime_reports('Ethiopia', TABLE)
    assert len(reports) == 2 and reports[-1]['n'] == 0 and reports[-1]['from_cache']


@pytest.mark.parametrize('fault', ['missing', 'calendar', 'country', 'table', 'folder', 'duplicate',
                                  'cached', 'extra'])
def test_selected_does_not_borrow_unproved_footer(strict, fault):
    reports = pair(W4)
    if fault == 'missing':
        reports.pop()
    elif fault == 'duplicate':
        reports[1] = dict(reports[0])
    elif fault == 'extra':
        reports.append({**reports[0], 'column': 'other'})
    else:
        field, value = {'calendar': ('calendar', 'gregorian'), 'country': ('country', 'Mali'),
                        'table': ('table', 'plot_inputs'), 'folder': ('wave_folder', '2021-22'),
                        'cached': ('from_cache', True)}[fault]
        reports[0][field] = value
    with dt._strict_date_consumer('Ethiopia', TABLE, [W4], {}):
        with pytest.raises(dt.DatetimeParseError, match='no unique usable month-parse report'):
            replay(W4, reports)
    assert not dt.datetime_reports('Ethiopia', TABLE)


def test_selected_requires_the_opened_wave_descriptor(strict, monkeypatch):
    # A path-only fallback must not fetch and adopt an apparent good footer.
    monkeypatch.setattr(ct, 'read_parquet_grain_audit', lambda *a: None)

    def path_only(*args):
        raise AssertionError('must not read Wave dates from a different open')

    monkeypatch.setattr(ct, 'read_parquet_datetime_audit', path_only)
    with dt._strict_date_consumer('Ethiopia', TABLE, [W1], {}):
        with pytest.raises(dt.DatetimeParseError, match='no unique usable month-parse report'):
            ct._replay_wave_stamp(None, 'Ethiopia', TABLE, W1)


def test_unselected_bad_months_keep_owned_proof_only(strict, monkeypatch):
    with dt._strict_date_consumer('Ethiopia', TABLE, [W1], {}):
        replay(W1, pair(W1))
        spoof = pair(W4)
        for report in spoof:
            report['country'] = 'Mali'
        replay(W4, spoof)
        assert {r['wave'] for r in dt.datetime_reports('Ethiopia', TABLE)} == {W1}
        replay(W4, pair(W4, bad=True))
    reports = dt.datetime_reports('Ethiopia', TABLE)
    assert len(reports) == 4
    with dt._strict_date_consumer('Ethiopia', TABLE, [W4], {}):
        with pytest.raises(dt.DatetimeParseError, match=r'2018-19/s9q08b.*out_of_range=1'):
            dt.replay_datetime_audit(reports, 'Ethiopia', TABLE, waves=[W4])
    # Nonstrict seed must not pre-normalize foreign evidence for strict warm.
    monkeypatch.delenv('LSMS_DATE_STRICT')
    dt._clear_datetime_reports()
    replay(W4, spoof)
    assert not dt.datetime_reports('Ethiopia', TABLE)


def test_unknown_backend_cannot_enter_country_builder(strict, monkeypatch):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'unsupported')
    obj = object.__new__(Country)
    obj.name = 'Ethiopia'
    with pytest.raises(dt.DatetimeParseError, match='ordinary Country or reviewed Make'):
        obj._serve_with_proven_empty_visits([W1], TABLE)


def test_ordinary_configured_stage_is_not_admitted(strict, monkeypatch):
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    actor = Country('Ethiopia', preload_panel_ids=False)
    monkeypatch.setattr(actor, '_resolve_materialize_stages',
                        lambda table, waves: [object()] if waves == [W4] else [])
    with pytest.raises(dt.DatetimeParseError, match='2018-19.*physical Wave'):
        actor._serve_with_proven_empty_visits([W1], TABLE)


@pytest.mark.parametrize('assume_fresh', [False, True])
def test_generic_make_country_stamp_cannot_prove_strict_ordinary_receipts(
        tmp_path, strict, monkeypatch, assume_fresh):
    import json

    import pyarrow as pa
    import pyarrow.parquet as pq

    actor = Country('Ethiopia', preload_panel_ids=False)
    actor.assume_cache_fresh = assume_fresh
    monkeypatch.setattr(ct, 'data_root', lambda country: tmp_path)
    monkeypatch.setattr(actor, '_table_cache_hash', lambda *args: 'current-key')
    path = tmp_path / 'var' / f'{TABLE}.parquet'
    path.parent.mkdir()
    metadata = {
        b'lsms_cache_hash': b'current-key',
        b'lsms_cache_waves': json.dumps([W1]).encode(),
        b'lsms_datetime_audit': json.dumps(pair(W1)).encode(),
        b'lsms_make_inputs': b'{"tables": {}, "sources": {}}',
    }
    pq.write_table(pa.table({'fixture': [1]}).replace_schema_metadata(metadata), path)
    before = path.read_bytes()

    def must_not_decode(*args):
        pytest.fail('generic Make payload reached the ordinary decoder')

    monkeypatch.setattr(ct, '_read_open_country_parquet_cache', must_not_decode)
    with dt._strict_date_consumer('Ethiopia', TABLE, [W1], {}):
        if assume_fresh:
            assert actor._read_assumed_fresh_cache(TABLE, [W1]) is None
        else:
            loaded, coverage, reason = actor._read_l2_country_cache(TABLE, path, [W1])
            assert loaded is None and coverage is None
            assert 'no reviewed ordinary Ethiopia crop-month receipt' in reason
    assert path.read_bytes() == before


@pytest.mark.parametrize('physical_rows, expected', [(0, True), (1, False), (None, False)])
def test_empty_completion_requires_same_open_physical_zero(strict, physical_rows, expected):
    capture = ct._EthiopiaEmptyCropRead(W4)
    token = ct._ETHIOPIA_EMPTY_CROP_READ.set(capture)
    try:
        footer = SimpleNamespace(_country_grain_stamp=lambda: None,
                                 _country_datetime_stamp=lambda: pair(W4))
        with dt._strict_date_consumer('Ethiopia', TABLE, [W4], {}):
            ct._replay_wave_stamp(None, 'Ethiopia', TABLE, W4, footer=footer,
                                  physical_rows=physical_rows)
        assert capture.physical_zero is expected
    finally:
        ct._ETHIOPIA_EMPTY_CROP_READ.reset(token)
    assert ct._ETHIOPIA_EMPTY_CROP_READ.get() is None


def test_empty_completion_does_not_borrow_another_wave(strict):
    capture = ct._EthiopiaEmptyCropRead(W4)
    token = ct._ETHIOPIA_EMPTY_CROP_READ.set(capture)
    try:
        footer = SimpleNamespace(_country_grain_stamp=lambda: None,
                                 _country_datetime_stamp=lambda: pair(W1))
        with dt._strict_date_consumer('Ethiopia', TABLE, [W4], {}):
            ct._replay_wave_stamp(None, 'Ethiopia', TABLE, W1, footer=footer, physical_rows=0)
        assert not capture.physical_zero
    finally:
        ct._ETHIOPIA_EMPTY_CROP_READ.reset(token)

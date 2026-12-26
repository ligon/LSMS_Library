"""Script-Wave frame and both audit stamps must come from one opened file."""

import os
from pathlib import Path
import warnings

import pandas as pd
import pytest
import pyarrow.parquet as pq

from lsms_library import country as C, datetime_parse as D, local_tools as L
from tests.test_gh1040_wave_read_gates import root, _plant


TABLE = 'interview_date'
PP, PH = '2015Q3', '2016Q1'


@pytest.fixture
def script(root, monkeypatch):
    country = C.Country('Nigeria', preload_panel_ids=False)
    wave = country[PH]
    (path,) = wave._script_parquet_candidates(TABLE)
    assert wave.wave_folder == country[PP].wave_folder == '2015-16'
    assert TABLE in wave.data_scheme and not wave.resources.get(TABLE)
    monkeypatch.setattr(C.Wave, '_input_hash', lambda *a: 'unused-for-hashless')
    monkeypatch.setattr(D, '_DATETIME_LEDGER', {})
    monkeypatch.delenv('LSMS_DATE_STRICT', raising=False)
    return country, wave, path


def plant(path, marker, *, audits=True):
    index = pd.MultiIndex.from_tuples([(PP, 'i1'), (PH, 'i2')], names=['t', 'i'])
    frame = pd.DataFrame({
        'int_t': pd.array(['2016-03-06', '2016-03-07'], dtype='datetime64[us]'),
        'InterviewResult': pd.array([marker, marker], dtype='string'),
    }, index=index)
    frame.attrs['id_converted'] = True
    date_stamp = [{'wave': q, 'wave_folder': '2015-16', 'column': 'int_t',
                   'calendar': 'gregorian', 'kind': 'date', 'n': 3,
                   'out_of_range': int(q == PH and marker == 'original')}
                  for q in (PP, PH)]
    grain_stamp = [{'wave': PH, 'marker': marker}]
    # GH #2079: a producer writes the public name inside its launch scope; a
    # retained handoff is that same file (see local_tools._publish_parquet).
    public = path if path.parent.name == '_' else path.parent.parent / path.name
    with C._launch_wave_stamp(C.Country('Nigeria', preload_panel_ids=False)[PH], TABLE):
        _plant(public, frame, datetime_audit=date_stamp if audits else None,
               grain_audit=grain_stamp if audits else None)
    if public != path:
        path.parent.mkdir(parents=True, exist_ok=True)
        os.replace(public, path)
    return path


@pytest.mark.skipif(os.name == 'nt', reason='Windows may disallow unlink or replacement of an open file')
@pytest.mark.parametrize('route', ['existing', 'fresh'])
@pytest.mark.parametrize('change', ['evict', 'replace'])
def test_script_wave_replays_the_opened_file(script, monkeypatch, route, change):
    country, wave, path = script
    replacement = plant(path.with_suffix('.replacement'), 'other')
    alternative = replacement.stat()
    makes, inode, grain = [], [], []

    def build(*a, **k):
        assert route == 'fresh' and not path.exists()
        makes.append(True)
        plant(path, 'original')

    monkeypatch.setattr(C, '_build_wave_script_target', build)
    if route == 'existing':
        plant(path, 'original')
    decode = pd.read_parquet

    def change_after_payload(stream, **kwargs):
        assert Path(stream.name) == path and not inode
        admitted = os.fstat(stream.fileno())
        frame = decode(stream, **kwargs)
        if change == 'evict':
            country._evict_hashless_wave_caches(TABLE)
            if route == 'fresh':
                # During a launch the ordinary eviction now defers (GH #1748).
                # Remove the public name externally to exercise the same
                # open-descriptor guarantee on this route too.
                assert path.exists()
                path.unlink()
            assert not path.exists()
        else:
            os.replace(replacement, path)
            assert path.stat().st_ino == alternative.st_ino != admitted.st_ino
        # The open entry genuinely still carries the original PH diagnosis.
        assert b'"out_of_range": 1' in pq.read_schema(stream).metadata[L._DATETIME_AUDIT_KEY]
        inode.append(admitted.st_ino)
        return frame

    monkeypatch.setattr(pd, 'read_parquet', change_after_payload)
    monkeypatch.setattr(C, '_replay_grain_audit', lambda reports, *a, **k: grain.append(reports))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        got, origin = wave.grab_data(TABLE, _with_origin=True)
    assert len(inode) == 1 and makes == ([True] if route == 'fresh' else [])
    assert origin == 'parquet' and got.attrs['id_converted'] is True
    assert got.index.tolist() == [(PH, 'i2')]
    expected = pd.Series(pd.array(['2016-03-07'], dtype='datetime64[us]'),
                         index=got.index, name='int_t')
    pd.testing.assert_series_equal(got['int_t'], expected, check_exact=True)
    assert got['InterviewResult'].tolist() == ['original']
    if change == 'evict':
        assert not path.exists()
    else:
        assert path.stat().st_ino == alternative.st_ino and L.read_parquet_cache_hash(path) is None
    notices = [w.message for w in caught if isinstance(w.message, D.DatetimeParseWarning)]
    assert [w.report['out_of_range'] for w in notices] == [1]
    assert [(r['wave'], r['out_of_range']) for r in D.datetime_reports('Nigeria', TABLE)] == [(PH, 1)]
    assert grain == [[{'wave': PH, 'marker': 'original'}]]


def test_retained_and_unstamped_script_reads_keep_scope_and_strictness(script, monkeypatch):
    country, wave, path = script
    retained = plant(path.parent / '.fixture-handoff' / path.name, 'original')
    plant(path, 'other', audits=False)
    before = path.read_bytes()
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')

    def impossible(*a, **k):
        pytest.fail('unexpected Make from a retained handoff or existing output')

    monkeypatch.setattr(C, '_build_wave_script_target', impossible)
    key = C._PROVEN_WAVE_OUTPUTS.set({('Nigeria', TABLE, str(path.absolute())): retained})
    try:
        # PP of the same file stays clean even though PH must refuse.
        pp = country[PP].grab_data(TABLE)
        assert pp.index.tolist() == [(PP, 'i1')]
        assert pp['InterviewResult'].tolist() == ['original']
        with pytest.raises(D.DatetimeParseError, match='2016Q1.*out_of_range=1'):
            wave.grab_data(TABLE)
        assert [r['wave'] for r in D.datetime_reports('Nigeria', TABLE)] == [PP, PH]
    finally:
        C._PROVEN_WAVE_OUTPUTS.reset(key)
    D._clear_datetime_reports()
    actual = wave.grab_data(TABLE)
    assert actual.index.tolist() == [(PH, 'i2')]
    assert actual['InterviewResult'].tolist() == ['other']
    assert D.datetime_reports('Nigeria', TABLE) == [] and path.read_bytes() == before

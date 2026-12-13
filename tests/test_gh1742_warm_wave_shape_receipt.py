"""Positive current YAML reuse and opaque/changed-file controls for #1742."""
import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import country, local_tools
from lsms_library._wave_column_schema import (
    DirectYAMLSchemaOrigin, KEY, WAVE_KEY, WAVE_READ_EVIDENCE, decode,
)
from tests.test_gh1742_ordered_column_receipt import EARLY, LATE, forbid, scope  # noqa: F401


def path_for(scope, year):
    return scope.root / 'Uganda' / year / '_' / 'sample.parquet'


def rewrite(path, tag, *, destination=None):
    blob = pq.read_table(path)
    md = dict(blob.schema.metadata)
    tag(md)
    pq.write_table(blob.replace_schema_metadata(md), destination or path)


def no_receipt(md):
    assert md.pop(WAVE_KEY)


@pytest.mark.parametrize('years', [[EARLY], [EARLY, LATE]])
def test_country_reuses_current_yaml_with_its_own_columns(scope, monkeypatch, years):
    for year in years:
        wave = scope.new()[year]
        frame, origin = wave.grab_data('sample', _with_origin=True)
        assert len(frame) == 1 and origin == 'materialized'
        assert isinstance(origin, DirectYAMLSchemaOrigin)
        expected = dict(country='Uganda', table='sample', wave=year, columns=list(frame.columns))
        assert json.loads(pq.read_schema(path_for(scope, year)).metadata[WAVE_KEY]) == expected
    for year in years:
        frame, origin = scope.new()[year].grab_data('sample', _with_origin=True)
        assert len(frame) == 1 and origin == 'parquet'
        assert isinstance(origin, DirectYAMLSchemaOrigin)
    if len(years) == 2:
        monkeypatch.setattr(country, 'df_data_grabber', forbid)
    full = scope.new().sample()
    assert {'early', 'late', 'missing'} <= set(full)
    assert set(decode(pq.read_schema(scope.cache).metadata[KEY])) == {EARLY,LATE}
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    warm = scope.new().sample(waves=[EARLY])
    assert 'late' not in warm and warm['early'].tolist() == [7] and warm['missing'].isna().all()
    assert WAVE_READ_EVIDENCE.get() is None


@pytest.mark.parametrize('kind', ['missing','wrong-country','wrong-table','wrong-wave',
                                  'wrong-columns','duplicate','bad-utf8','drop-stamp','hashless'])
def test_only_matching_current_same_payload_wave_record_is_authority(scope, monkeypatch, kind):
    wave = scope.new()[EARLY]
    original = wave.grab_data('sample')
    path = path_for(scope, EARLY)

    def alter(md):
        if kind == 'missing':
            no_receipt(md)
        elif kind == 'hashless':
            del md[local_tools._CACHE_HASH_KEY]
        elif kind == 'drop-stamp':
            md[local_tools._BUILD_DROPS_KEY] = b'[]'
        elif kind == 'bad-utf8':
            md[WAVE_KEY] = b'\xff'
        elif kind == 'duplicate':
            md[WAVE_KEY] = b'{"country":"Mali",' + md[WAVE_KEY][1:]
        else:
            field = kind.split('-')[1]
            data = json.loads(md[WAVE_KEY])
            data[field] = ['not emitted'] if field == 'columns' else 'other'
            md[WAVE_KEY] = json.dumps(data).encode()

    rewrite(path, alter)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    result, origin = scope.new()[EARLY].grab_data('sample', _with_origin=True)
    pd.testing.assert_frame_equal(result, original)
    assert origin == 'parquet' and type(origin) is str
    assert WAVE_READ_EVIDENCE.get() is None
    if kind == 'hashless':
        assert WAVE_KEY not in pq.read_schema(path).metadata
        frame, origin = scope.new()[EARLY].grab_data('sample', _with_origin=True)
        pd.testing.assert_frame_equal(frame, original)
        assert type(origin) is str  # hash repair never mints an emission


@pytest.mark.parametrize('starting_proof', [False, True])
def test_wave_proof_tracks_open_file_not_replaced_name(scope, monkeypatch, starting_proof):
    wave = scope.new()[EARLY]
    original = wave.grab_data('sample')
    path = path_for(scope, EARLY)
    replacement = path.with_name('private-stand-in.parquet')
    if starting_proof:
        rewrite(path, no_receipt, destination=replacement)
    else:
        replacement.write_bytes(path.read_bytes())
        rewrite(path, no_receipt)
    real = local_tools._read_parquet_with_index_policy
    reads = []

    def replace_during_read(stream, **opts):
        if Path(stream.name) == path and not reads:
            reads.append(path)
            replacement.replace(path)
        return real(stream, **opts)

    monkeypatch.setattr(local_tools, '_read_parquet_with_index_policy', replace_during_read)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    before, first = scope.new()[EARLY].grab_data('sample', _with_origin=True)
    after, second = scope.new()[EARLY].grab_data('sample', _with_origin=True)
    pd.testing.assert_frame_equal(before, original)
    pd.testing.assert_frame_equal(after, original)
    assert isinstance(first, DirectYAMLSchemaOrigin) is starting_proof
    assert isinstance(second, DirectYAMLSchemaOrigin) is not starting_proof
    assert reads == [path] and WAVE_READ_EVIDENCE.get() is None


def test_wave_read_scope_unwinds_on_payload_exception(scope, monkeypatch):
    wave = scope.new()[EARLY]
    wave.grab_data('sample')
    class PolicyError(RuntimeError):
        pass
    def broken(*args,**kwargs):
        raise PolicyError("synthetic read policy error")
    monkeypatch.setattr(local_tools, '_read_parquet_with_index_policy', broken)
    with pytest.raises(PolicyError):
        scope.new()[EARLY].grab_data('sample', _with_origin=True)
    assert WAVE_READ_EVIDENCE.get() is None


def test_wave_receipt_requires_hash_on_payload_descriptor_not_earlier_lookup(scope, monkeypatch):
    wave = scope.new()[EARLY]
    original = wave.grab_data('sample')
    path = path_for(scope, EARLY)
    replacement = path.with_name('private-stale-stand-in.parquet')
    rewrite(path, lambda md: md.update({local_tools._CACHE_HASH_KEY: b'not-current'}),
            destination=replacement)
    original_open = local_tools._read_managed_parquet_cache

    def select_different_file(candidate, **opts):
        assert Path(candidate) == path
        replacement.replace(path)  # after old path lookup, before actual open
        return original_open(candidate, **opts)

    monkeypatch.setattr(country, '_read_managed_parquet_cache', select_different_file)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    frame, origin = wave.grab_data('sample', _with_origin=True)
    pd.testing.assert_frame_equal(frame, original)
    assert type(origin) is str  # existing availability unchanged, but no proof


def test_receipt_reuses_parsed_wave_footer_without_another_read(scope, monkeypatch):
    wave = scope.new()[EARLY]
    wave.grab_data('sample')
    path = path_for(scope, EARLY)
    calls = []
    real = pq.read_schema

    def observe(arg, *args, **kw):
        if Path(getattr(arg, 'name', arg)) == path or str(arg) == str(path):
            calls.append('open' if hasattr(arg, 'read') else 'path')
        return real(arg, *args, **kw)

    monkeypatch.setattr(pq, 'read_schema', observe)
    assert len(wave.grab_data('sample')) == 1
    normal = calls.copy()
    assert normal.count('open') == 1
    calls.clear()
    frame, origin = wave.grab_data('sample', _with_origin=True)
    assert len(frame) == 1 and isinstance(origin, DirectYAMLSchemaOrigin)
    assert calls == normal

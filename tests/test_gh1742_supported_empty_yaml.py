"""Ordinary Country cold schema for stock, positively observed empty YAML."""
import json

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, _wave_column_schema, country, local_tools
from lsms_library._wave_column_schema import EMPTY_KEY, KEY, decode, decode_empty
from lsms_library.paths import data_root
from tests.test_gh1742_ordered_column_receipt import EARLY, LATE, forbid, scope, with_repo

THIRD = '2013-14'
SELECTED = 'empty_emitted'


def arrange(scope, *, producer='supported'):
    cfg = scope.conf / 'Uganda' / '_'
    scheme = cfg / 'data_scheme.yml'
    scheme.write_text(scheme.read_text().replace("'2011-12']", "'2011-12', '2013-14']")
                      + "    empty_emitted: {type: int, optional: true}\n"
                      + "    third: {type: float, optional: true}\n")
    early = scope.conf / 'Uganda' / EARLY / '_'
    if producer == 'unsupported':
        (early / 'data_info.yml').write_text('{}\n')
    else:
        code = ('frame["early"].astype("Int64")' if producer == 'supported'
                else 'frame["early"].astype("category")')
        (early / 'mapping.py').write_text(
            'def sample(frame):\n'
            f'    frame["empty_emitted"] = {code}\n'
            '    return frame.iloc[:0].copy()\n')
    third = scope.conf / 'Uganda' / THIRD
    (third / '_').mkdir(parents=True)
    (third / 'Data').mkdir()
    (third / 'Data' / 'Generated.csv').write_text('HHID,cluster,wgt,n,blank\ninvented3,100,5,9,\n')
    (third / '_' / 'data_info.yml').write_text(
        'sample:\n    file: Generated.csv\n    idxvars:\n        i: HHID\n'
        '    myvars:\n        third: n\n        v: cluster\n        weight: wgt\n')


def independent(scope, monkeypatch, years):
    with monkeypatch.context() as m:
        m.setenv('LSMS_DATA_DIR', str(scope.root.with_name('cold_' + str(len(years)))))
        data_root.cache_clear()
        own = scope.new().sample(waves=years)
    data_root.cache_clear()
    return own


@pytest.mark.parametrize('use_repo', [False, True])
def test_supported_empty_warm_subsets_follow_cold_membership(scope, monkeypatch, use_repo):
    arrange(scope)
    if use_repo:
        with_repo(scope)
    own = independent(scope, monkeypatch, [EARLY])
    mixed = independent(scope, monkeypatch, [EARLY, LATE])
    assert not len(own) and own.columns.tolist() == ['early', 'missing', 'v', 'weight', SELECTED]
    assert str(own[SELECTED].dtype) == 'Int64'
    assert mixed.columns.tolist() == ['late', 'v', 'weight']
    full = scope.new().sample()
    assert full.columns.tolist() == ['late', 'v', 'weight', 'third']
    assert not (scope.root / 'Uganda' / EARLY / '_' / 'sample.parquet').exists()
    footer = pq.read_schema(scope.cache).metadata
    assert json.loads(footer[b'lsms_cache_waves']) == [EARLY, LATE, THIRD]
    assert set(decode(footer[KEY])) == {LATE, THIRD}
    empty, no_builder = decode_empty(footer[EMPTY_KEY])
    assert no_builder and set(empty) == {EARLY}
    assert 'invented0' not in footer[EMPTY_KEY].decode()
    assert 'levels' not in footer[EMPTY_KEY].decode()
    content = scope.cache.read_bytes()
    with monkeypatch.context() as m:
        m.setattr(country, 'df_data_grabber', forbid)
        m.setattr(country, 'Repo', forbid)
        m.setattr(country.Country, '_has_country_builder', forbid)
        got = scope.new().sample(waves=[EARLY])
        pd.testing.assert_frame_equal(got, own)
        got_mixed = scope.new().sample(waves=[EARLY, LATE])
        pd.testing.assert_frame_equal(got_mixed, mixed.astype({'late': 'float64'}))
        pd.testing.assert_frame_equal(scope.new().sample(), full)
    assert scope.cache.read_bytes() == content


@pytest.mark.parametrize('producer', ['unsupported', 'category'])
def test_no_empty_reconstruction_from_missing_or_unrepresentable_producer(scope, monkeypatch, producer):
    arrange(scope, producer=producer)
    scope.new().sample()
    assert EMPTY_KEY not in pq.read_schema(scope.cache).metadata
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    got = scope.new().sample(waves=[EARLY])
    assert not len(got) and got.columns.tolist() == ['late', 'v', 'weight', 'third']
    mixed = scope.new().sample(waves=[EARLY, LATE])
    # Mixed true structural absence is now separately proved; the categorical
    # empty is still unrepresentable and supplies no schema authority.
    assert ('third' in mixed) == (producer == 'category')


def test_no_cache_publishes_only_the_observed_stock_empty_and_positive_columns(scope, monkeypatch):
    arrange(scope)
    own = independent(scope, monkeypatch, [EARLY])
    with monkeypatch.context() as m:
        m.setenv('LSMS_NO_CACHE', '1')
        scope.new().sample()
    footer = pq.read_schema(scope.cache).metadata
    assert set(decode(footer.get(KEY)) or ()) == {LATE, THIRD}
    empty, no_builder = decode_empty(footer.get(EMPTY_KEY))
    assert no_builder and set(empty) == {EARLY}
    assert not list(scope.cache.parent.parent.glob('*/_/sample.parquet'))
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    pd.testing.assert_frame_equal(scope.new().sample(waves=[EARLY]), own)


@pytest.mark.parametrize('end', [None, 'changed'])
def test_no_cache_retains_unproved_empty_if_wave_generation_cannot_bind(scope, monkeypatch, end):
    arrange(scope)
    source_fingerprint = country.source_fingerprint
    calls = []

    def observe(path):
        context = _wave_column_schema.NO_CACHE_WAVE.get()
        if context is not None and context[0].year == EARLY:
            calls.append(context[1])
            if end is None:
                raise OSError('cannot fingerprint invented opening input')
            if len(calls) > 1:
                return end
        return source_fingerprint(path)

    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    monkeypatch.setattr(country, 'source_fingerprint', observe)
    scope.new().sample()
    footer = pq.read_schema(scope.cache).metadata
    assert calls == ['sample'] * (2 if end else 1)
    assert EMPTY_KEY not in footer
    assert set(decode(footer[KEY])) == {LATE, THIRD}
    assert not list(scope.cache.parent.parent.glob('*/_/sample.parquet'))


@pytest.mark.parametrize('proof', [b'{"waves":{"2010-11":{"columns":[["bogus","Cattype"]],"index":[["t","object"]]}},"no_country_builder":true}',
                                  b'\xff', None])
def test_malformed_or_old_footer_has_no_empty_authority(scope, monkeypatch, proof):
    arrange(scope)
    scope.new().sample()
    table = pq.read_table(scope.cache)
    footer = dict(table.schema.metadata)
    if proof is None:
        del footer[EMPTY_KEY]
    else:
        footer[EMPTY_KEY] = proof
    pq.write_table(table.replace_schema_metadata(footer), scope.cache)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    assert scope.new().sample(waves=[EARLY]).columns.tolist() == ['late', 'v', 'weight', 'third']


def test_nonordinary_reads_and_restamp_do_not_apply_empty_schema(scope, monkeypatch):
    arrange(scope)
    scope.new().sample()
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    legacy = Country('Uganda', assume_cache_fresh=True)
    assert legacy.sample(waves=[EARLY]).columns.tolist() == ['late', 'v', 'weight', 'third']
    borrowed, _, reason = scope.new()._read_l2_country_cache(
        'sample', scope.cache, [EARLY], _borrowed_input=True, _recover_unreadable=False)
    assert reason is None and 'third' in borrowed
    assert local_tools.stamp_parquet_hash(scope.cache, 'other generation')
    assert EMPTY_KEY not in pq.read_schema(scope.cache).metadata


def test_potential_country_builder_blocks_empty_only_reconstruction(scope, monkeypatch):
    arrange(scope)
    (scope.conf / 'Uganda' / '_' / 'Makefile').write_text('# possible alternate cold producer\n')
    scope.new().sample()
    empty, no_builder = decode_empty(pq.read_schema(scope.cache).metadata[EMPTY_KEY])
    assert set(empty) == {EARLY} and not no_builder
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    assert 'third' in scope.new().sample(waves=[EARLY])
    assert 'third' not in scope.new().sample(waves=[EARLY, LATE])


def test_two_selected_empty_witnesses_keep_cold_concat_order(scope, monkeypatch):
    arrange(scope)
    fourth = '2015-16'
    cfg = scope.conf / 'Uganda' / '_'
    scheme = cfg / 'data_scheme.yml'
    scheme.write_text(scheme.read_text().replace("'2013-14']", "'2013-14', '2015-16']")
                      + "    fourth_empty: {type: str, optional: true}\n")
    leaf = scope.conf / 'Uganda' / fourth
    (leaf / '_').mkdir(parents=True)
    (leaf / 'Data').mkdir()
    (leaf / 'Data' / 'Generated.csv').write_text('HHID,cluster,wgt,n\ninvented4,100,5,four\n')
    (leaf / '_' / 'data_info.yml').write_text(
        'sample:\n    file: Generated.csv\n    idxvars:\n        i: HHID\n'
        '    myvars:\n        fourth_empty: n\n        v: cluster\n        weight: wgt\n')
    (leaf / '_' / 'mapping.py').write_text('def sample(frame):\n    return frame.iloc[:0].copy()\n')
    wanted = [fourth, EARLY]
    cold = independent(scope, monkeypatch, wanted)
    scope.new().sample()
    empty, _ = decode_empty(pq.read_schema(scope.cache).metadata[EMPTY_KEY])
    assert set(empty) == {EARLY, fourth}
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    warm = scope.new().sample(waves=wanted)
    assert set(warm) == {'fourth_empty', 'early', 'missing', 'empty_emitted', 'v', 'weight'}
    pd.testing.assert_frame_equal(warm, cold)


def test_nonstock_getter_cannot_certify_even_its_actual_yaml_empty(scope, monkeypatch):
    arrange(scope)

    def nonstock(self, *, _with_origin=False):
        return self.grab_data('sample', _with_origin=_with_origin)

    monkeypatch.setattr(country.Wave, 'sample', nonstock, raising=False)
    scope.new().sample()
    assert EMPTY_KEY not in pq.read_schema(scope.cache).metadata
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    assert 'third' in scope.new().sample(waves=[EARLY])


def test_partial_stage_configuration_blocks_empty_receipt(scope, monkeypatch):
    arrange(scope)
    with_repo(scope)
    resolve = country.Country._resolve_materialize_stages

    def partial(self, table, waves):
        return [object()] if table == 'sample' and waves == [EARLY] else resolve(self, table, waves)

    monkeypatch.setattr(country.Country, '_resolve_materialize_stages', partial)
    scope.new().sample()
    assert EMPTY_KEY not in pq.read_schema(scope.cache).metadata


@pytest.mark.parametrize('appeared_during_build', [False, True])
def test_no_cache_unknown_or_changed_stage_cannot_give_schema_proof(scope, monkeypatch,
                                                              appeared_during_build):
    arrange(scope)
    with_repo(scope)
    # The ordinary resolver can miss a partial stage or retain a memo. This
    # negative exercises the fresh map check before capture and publication.
    monkeypatch.setattr(country.Country, '_resolve_materialize_stages', lambda *_: [])
    stage = scope.conf / 'dvc.yaml'
    definition = """stages:
  materialize:
    foreach:
      early: {country: Uganda, wave: '2010-11', table: sample}
    do:
      outs: ['${item.country}/${item.wave}/_/sample.parquet']
"""
    if appeared_during_build:
        extract = country.df_data_grabber

        def observed(*args, **kwargs):
            if not stage.exists():
                stage.write_text(definition)
            return extract(*args, **kwargs)

        monkeypatch.setattr(country, 'df_data_grabber', observed)
    else:
        stage.write_text(definition)
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    assert len(scope.new().sample()) == 2
    meta = pq.read_schema(scope.cache).metadata
    assert KEY not in meta and EMPTY_KEY not in meta
    assert not list(scope.cache.parent.parent.glob('*/_/sample.parquet'))


def test_no_cache_custom_getter_cannot_copy_stock_receipt_authority(scope, monkeypatch):
    arrange(scope)

    def nonstock(self, *, _with_origin=False):
        frame = self.grab_data('sample')
        if not _with_origin:
            return frame
        return frame, _wave_column_schema.DirectYAMLSchemaOrigin('memory')

    nonstock._ordered_column_supplier = _wave_column_schema.DirectYAMLSchemaOrigin
    monkeypatch.setattr(country.Wave, 'sample', nonstock, raising=False)
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    assert len(scope.new().sample()) == 2
    meta = pq.read_schema(scope.cache).metadata
    assert KEY not in meta and EMPTY_KEY not in meta
    assert not list(scope.cache.parent.parent.glob('*/_/sample.parquet'))


def test_no_cache_wave_observation_never_writes_after_ambient_flag_changes(scope, monkeypatch):
    wave = scope.new()[EARLY]
    extract = country.df_data_grabber

    def observed(*args, **kwargs):
        monkeypatch.delenv('LSMS_NO_CACHE')
        return extract(*args, **kwargs)

    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    monkeypatch.setattr(country, 'df_data_grabber', observed)
    token = _wave_column_schema.NO_CACHE_WAVE.set((wave, 'sample'))
    try:
        frame, origin = wave.grab_data('sample', _with_origin=True)
    finally:
        _wave_column_schema.NO_CACHE_WAVE.reset(token)
    assert len(frame) == 1 and isinstance(origin, _wave_column_schema.DirectYAMLSchemaOrigin)
    assert not list(scope.root.rglob('*.parquet'))

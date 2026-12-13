"""The private #1742 choice preserves observed current YAML subset membership."""
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, country, local_tools
from lsms_library.paths import data_root
from lsms_library._wave_column_schema import KEY, WAVE_KEY, decode, select

EARLY = '2010-11'
LATE = '2011-12'


@pytest.fixture
def scope(tmp_path, monkeypatch):
    conf = tmp_path / 'countries'
    root = tmp_path / 'managed'
    cfg = conf / 'Uganda' / '_'
    cfg.mkdir(parents=True)
    (cfg / 'data_scheme.yml').write_text(
        "Country: Uganda\nWaves: ['2010-11', '2011-12']\nData Scheme:\n"
        "  sample:\n    index: (t,i)\n    v: str\n    weight: float\n"
        "    early: {type: float, optional: true}\n"
        "    missing: {type: float, optional: true}\n"
        "    late: {type: float, optional: true}\n")
    for pos, wave in enumerate((EARLY, LATE)):
        own = conf / 'Uganda' / wave
        (own / '_').mkdir(parents=True)
        (own / 'Data').mkdir()
        (own / 'Data' / 'Generated.csv').write_text(
            f'HHID,cluster,wgt,n,blank\ninvented{pos},100,5,{pos + 7},\n')
        (own / '_' / 'data_info.yml').write_text(
            "sample:\n    file: Generated.csv\n    idxvars:\n        i: HHID\n"
            "    myvars:\n"
            + ("        early: n\n        missing: blank\n" if pos == 0 else "        late: n\n")
            + "        v: cluster\n        weight: wgt\n")
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(conf))
    monkeypatch.setenv('LSMS_DATA_DIR', str(root))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    return SimpleNamespace(
        conf=conf, root=root, cache=root / 'Uganda' / 'var' / 'sample.parquet',
        new=lambda: Country('Uganda', preload_panel_ids=False))


def forbid(*a, **k):
    pytest.fail('warm Country is not allowed any producer or stage query')


def with_repo(scope):
    dvc = scope.conf / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')


def replace_witness(cache, raw):
    # A private generated bad-policy input, not an existing cache edit.
    source = pq.read_table(cache)
    md = dict(source.schema.metadata)
    if raw is None:
        md.pop(KEY, None)
    else:
        md[KEY] = raw
    pq.write_table(source.replace_schema_metadata(md), cache)


@pytest.mark.parametrize('use_repo', [False, True])
def test_public_full_then_warm_subset_matches_own_cold_columns(scope, monkeypatch, use_repo):
    if use_repo:
        with_repo(scope)
    with monkeypatch.context() as m:
        m.setenv('LSMS_DATA_DIR', str(scope.root.with_name('independent')))
        data_root.cache_clear()
        own = scope.new().sample(waves=[EARLY])
    data_root.cache_clear()
    assert own['missing'].isna().all() and 'late' not in own
    both = scope.new().sample()
    assert 'early' in both and 'late' in both and 'missing' in both
    stored = decode(pq.read_schema(scope.cache).metadata[KEY])
    assert set(stored) == {EARLY,LATE}
    assert 'missing' in stored[EARLY] and 'missing' not in stored[LATE]
    before = scope.cache.read_bytes()
    with monkeypatch.context() as m:
        m.setattr(country, 'df_data_grabber', forbid)
        m.setattr(country, 'Repo', forbid)
        m.setattr(country, '_build_wave_script_target', forbid)
        warm = scope.new().sample(waves=[EARLY])
        # Column membership is the issue, not undoing concat's dtype
        # promotion. Prove that exact pre-existing limitation separately.
        assert str(own['early'].dtype) == 'int64'
        assert str(warm['early'].dtype) == 'float64'
        pd.testing.assert_frame_equal(warm, own.astype({'early': 'float64'}))
        pd.testing.assert_frame_equal(scope.new().sample(), both)
    assert before == scope.cache.read_bytes()


def test_existing_yaml_wave_file_cannot_mint_new_country_receipt(scope, monkeypatch):
    wave = scope.new()[EARLY]
    assert len(wave.grab_data('sample')) == 1
    path = scope.root / 'Uganda' / EARLY / '_' / 'sample.parquet'
    body = pq.read_table(path)
    meta = dict(body.schema.metadata)
    assert meta.pop(WAVE_KEY)
    pq.write_table(body.replace_schema_metadata(meta), path)
    scope.new().sample()
    stamp = decode(pq.read_schema(scope.cache).metadata[KEY])
    assert set(stamp) == {LATE}
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    assert 'late' in scope.new().sample(waves=[EARLY])  # prior row-only fallback
    assert 'early' not in scope.new().sample(waves=[LATE])  # actual later emission


@pytest.mark.parametrize('shape', [None, b'{"2010-11": [], "2010-11": ["v"]}',
                                   b'{"2010-11":["early","missing","absent"]}',
                                   b'{"2010-11":["v","weight","missing"]}', b'\xff'])
def test_missing_invalid_and_contradictory_metadata_never_drops_values(scope, monkeypatch, shape):
    scope.new().sample()
    replace_witness(scope.cache, shape)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    warm = scope.new().sample(waves=[EARLY])
    assert {'early','missing','late'} <= set(warm.columns)
    assert warm['early'].tolist() == [7]


def test_witness_and_payload_follow_the_same_open_file(scope, monkeypatch):
    scope.new().sample()
    source = pq.read_table(scope.cache)
    df = source.to_pandas()
    metadata = pq.read_schema(scope.cache).metadata
    witness = decode(metadata[KEY])
    # Version B has a different named/value-bearing output for early wave.
    df = df.rename(columns={'early': 'replacement'})
    witness[EARLY] = ['replacement' if c == 'early' else c for c in witness[EARLY]]
    contender = scope.cache.with_name('private-candidate.parquet')
    local_tools.to_parquet(df, contender, absolute_path=True,
                           cache_hash=local_tools.read_parquet_cache_hash(scope.cache),
                           cache_waves=[EARLY,LATE], _country_wave_columns=witness)
    original = country._read_open_country_parquet_cache
    opened = []

    def swap(path, stream):
        if Path(path) == scope.cache and not opened:
            opened.append(True)
            contender.replace(scope.cache)
        return original(path, stream)

    monkeypatch.setattr(country, '_read_open_country_parquet_cache', swap)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    first = scope.new().sample(waves=[EARLY])
    second = scope.new().sample(waves=[EARLY])
    assert 'early' in first and 'replacement' not in first and 'late' not in first
    assert 'replacement' in second and 'early' not in second and 'late' not in second
    assert first['early'].tolist() == second['replacement'].tolist() == [7]


def test_new_metadata_stamp_cannot_carry_old_producer_membership(scope):
    scope.new().sample()
    assert KEY in pq.read_schema(scope.cache).metadata
    assert local_tools.stamp_parquet_hash(scope.cache,'different')
    assert KEY not in pq.read_schema(scope.cache).metadata


def test_projection_never_infers_an_empty_wave_or_drops_live_value():
    ix = pd.MultiIndex.from_tuples([(EARLY,'one')],names=['t','i'])
    data = pd.DataFrame({'full': [7], 'null': [None]}, index=ix)
    assert select(data,[EARLY],[EARLY,LATE], {LATE:['full']}) is data
    assert select(data,[EARLY],[EARLY,LATE], {EARLY:['null']}) is data
    assert select(data,[EARLY],[EARLY,LATE], {EARLY:['full']}).columns.tolist() == ['full']

def test_cold_union_publishes_full_but_serves_requested_schema(scope, monkeypatch):
    scope.cache.parent.mkdir(parents=True)
    old = pd.DataFrame({'stale': [99, 101]}, index=pd.MultiIndex.from_tuples(
        [(EARLY,'old'),(LATE,'old')],names=['t','i']))
    local_tools.to_parquet(old, scope.cache, absolute_path=True,
                           cache_hash='stale', cache_waves=[EARLY,LATE])
    fresh = scope.new().sample(waves=[EARLY])
    assert 'early' in fresh and 'missing' in fresh and 'late' not in fresh and 'stale' not in fresh
    assert set(decode(pq.read_schema(scope.cache).metadata[KEY])) == {EARLY,LATE}
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    pd.testing.assert_frame_equal(fresh, scope.new().sample(waves=[EARLY]))


def test_assumed_fresh_legacy_behavior_keeps_the_previous_row_only_contract(scope, monkeypatch):
    scope.new().sample()
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    trusting = Country('Uganda', assume_cache_fresh=True)
    assert 'late' in trusting.sample(waves=[EARLY])

"""#1742 positive ordinary schema from the two stock explicit Wave wrappers."""
from __future__ import annotations

import json

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, country, local_tools
from lsms_library._wave_column_schema import ABSENT_KEY, EMPTY_KEY, KEY, decode, decode_empty
from lsms_library.paths import data_root
from tests.test_gh1742_ordered_column_receipt import EARLY, LATE, forbid, scope

THIRD = '2012-13'
TABLES = ('cluster_features', 'food_acquired')


def configure(scope, table):
    conf = scope.conf / 'Uganda'
    cluster = table == 'cluster_features'
    idx = '(t, v)' if cluster else '(t, v, i, j, u, s)'
    required = ('    Region: str\n' if cluster
                else '    Quantity: float\n    Expenditure: float\n')
    (conf / '_' / 'data_scheme.yml').write_text(
        f"Country: Uganda\nWaves: ['{EARLY}', '{LATE}', '{THIRD}']\nData Scheme:\n"
        f"  {table}:\n    index: {idx}\n{required}"
        "    early_null: {type: float, optional: true}\n"
        "    later_only: {type: float, optional: true}\n")
    for wave in (EARLY, LATE, THIRD):
        wd = conf / wave / '_'
        wd.mkdir(exist_ok=True, parents=True)
        if wave == LATE:
            (wd / 'data_info.yml').write_text('{}\n')
            continue
        raw = wd.parent / 'Data'
        raw.mkdir(exist_ok=True)
        (raw / 'Fixture.csv').write_text('hh,cluster,region,item,unit,source,qty,exp,num,blank\n'
                                         f'hh{wave},102,Central,Millet,Kg,purchased,3,11,8,\n')
        indices = '        v: cluster\n        i: hh\n'
        if not cluster:
            indices += '        j: item\n        u: unit\n        s: source\n'
        values = ('        m: region\n' if cluster else
                  '        Quantity: qty\n        Expenditure: exp\n')
        values += '        early_null: blank\n' if wave == EARLY else '        later_only: num\n'
        (wd / 'data_info.yml').write_text(
            f'{table}:\n    file: Fixture.csv\n    idxvars:\n{indices}    myvars:\n{values}')
    return conf / EARLY, scope.cache.with_name(f'{table}.parquet')


def serve(table, waves=None):
    c = Country('Uganda', preload_panel_ids=False)
    return getattr(c, table)(waves=waves)


@pytest.mark.parametrize('table', TABLES)
def test_stock_positive_wrappers_prove_their_normalized_output(scope, monkeypatch, table):
    _, cache = configure(scope, table)
    with monkeypatch.context() as m:
        m.setenv('LSMS_DATA_DIR', str(scope.root.with_name('cold')))
        data_root.cache_clear()
        cold = serve(table, [EARLY, LATE])
    data_root.cache_clear()
    wide = serve(table)
    assert 'later_only' in wide and wide.xs(THIRD, level='t')['later_only'].notna().all()
    assert 'later_only' not in cold
    assert cold['early_null'].isna().all()
    wave_meta = pq.read_schema(scope.root / 'Uganda' / EARLY / '_' / f'{table}.parquet').metadata
    footprint = pq.read_schema(cache).metadata
    assert json.loads(footprint[ABSENT_KEY]) == [LATE]
    schemas = decode(footprint[KEY])
    assert set(schemas) == {EARLY, THIRD}
    assert set(schemas[EARLY]) == set(cold.columns)
    assert EMPTY_KEY not in footprint
    if table == 'cluster_features':
        assert 'Region' in schemas[EARLY] and 'm' not in schemas[EARLY]
        assert 'm' in json.loads(wave_meta[b'lsms_wave_yaml_columns_v1'])['columns']
        assert tuple(cold.index.names) == ('t', 'v')
    old = cache.read_bytes()
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    monkeypatch.setattr(country, 'Repo', forbid)
    warm = serve(table, [EARLY, LATE])
    pd.testing.assert_frame_equal(cold, warm)
    pd.testing.assert_frame_equal(serve(table), wide)
    assert cache.read_bytes() == old


@pytest.mark.parametrize('table', TABLES)
@pytest.mark.parametrize('replacement', ['getter', 'grab_data'])
def test_override_does_not_inherit_explicit_stock_authority(scope, monkeypatch, table, replacement):
    _, cache = configure(scope, table)
    name = table if replacement == 'getter' else 'grab_data'
    saved = getattr(country.Wave, name)

    def override(self, *args, _with_origin=False, **kwargs):
        return saved(self, *args, _with_origin=_with_origin, **kwargs)

    monkeypatch.setattr(country.Wave, name, override)
    wide = serve(table)
    assert 'later_only' in wide
    meta = pq.read_schema(cache).metadata
    assert KEY not in meta and ABSENT_KEY not in meta
    monkeypatch.setattr(local_tools, 'get_dataframe', forbid)
    assert 'later_only' in serve(table, [EARLY, LATE])


@pytest.mark.parametrize('table', TABLES)
def test_stock_wrapper_does_not_upgrade_an_old_wave_footer(scope, monkeypatch, table):
    _, cache_path = configure(scope, table)
    c = Country('Uganda', preload_panel_ids=False)
    assert len(c[EARLY].grab_data(table))
    opaque = scope.root / 'Uganda' / EARLY / '_' / f'{table}.parquet'
    artifact = pq.read_table(opaque)
    meta = dict(artifact.schema.metadata)
    assert meta.pop(b'lsms_wave_yaml_columns_v1')
    pq.write_table(artifact.replace_schema_metadata(meta), opaque)
    serve(table)
    md = pq.read_schema(cache_path).metadata
    assert ABSENT_KEY not in md
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    assert 'later_only' in serve(table, [EARLY, LATE])


@pytest.mark.parametrize('table', TABLES)
@pytest.mark.parametrize('replacement', ['getter', 'grab_data'])
def test_current_override_does_not_use_an_old_stock_receipt(scope, monkeypatch, table, replacement):
    _, cache = configure(scope, table)
    serve(table)
    old = cache.read_bytes()
    meta = pq.read_schema(cache).metadata
    assert KEY in meta and ABSENT_KEY in meta
    name = table if replacement == 'getter' else 'grab_data'
    monkeypatch.setattr(country.Wave, name, forbid)
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    # The compatible warm behavior is row-only for both ordinary projections.
    assert 'later_only' in serve(table, [EARLY])
    assert 'later_only' in serve(table, [EARLY, LATE])
    assert cache.read_bytes() == old


@pytest.mark.parametrize('table', TABLES)
def test_stock_wrapper_reuses_a_proved_yaml_wave_then_mints_its_returned_columns(
        scope, monkeypatch, table):
    _, cache = configure(scope, table)
    c = Country('Uganda', preload_panel_ids=False)
    assert len(c[EARLY].grab_data(table)) and len(c[THIRD].grab_data(table))
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    wide = serve(table)
    meta = pq.read_schema(cache).metadata
    assert json.loads(meta[ABSENT_KEY]) == [LATE]
    schema = decode(meta[KEY])
    assert schema[EARLY] == [c for c in wide.columns if c != 'later_only']
    if table == 'cluster_features':
        assert 'Region' in schema[EARLY] and 'm' not in schema[EARLY]
    assert 'later_only' not in serve(table, [EARLY, LATE])


@pytest.mark.parametrize('replacement', [None, 'cluster_features', 'grab_data'])
@pytest.mark.parametrize('seed', ['wide', 'union'])
def test_stock_cluster_empty_uses_post_wrapper_schema_and_checks_live_identity(
        scope, monkeypatch, replacement, seed):
    early, cache = configure(scope, 'cluster_features')
    # The original YAML computation reaches the actual Wave wrapper with
    # a typed empty. Region replaces its raw m, as on the populated route.
    (early / '_' / 'mapping.py').write_text(
        'def cluster_features(frame):\n'
        '    frame["early_null"] = frame["early_null"].astype("Float64")\n'
        '    return frame.iloc[:0].copy()\n')
    with monkeypatch.context() as m:
        m.setenv('LSMS_DATA_DIR', str(scope.root.with_name('cold-empty')))
        data_root.cache_clear()
        cold = serve('cluster_features', [EARLY])
    data_root.cache_clear()
    assert cold.empty and cold.attrs['_constructed_empty']
    assert cold.columns.tolist() == ['Region', 'early_null']
    if seed == 'union':
        serve('cluster_features', [THIRD])
        # This selection is absent from the current cache. The ordinary
        # writer builds the union, then must restore the requested empty.
        with_empty = serve('cluster_features', [EARLY])
        pd.testing.assert_frame_equal(with_empty, cold)
        assert with_empty.attrs == cold.attrs
        wide = serve('cluster_features', [EARLY, THIRD])
    else:
        wide = serve('cluster_features')
    assert list(wide.columns) == ['Region', 'later_only']
    original = cache.read_bytes()
    meta = pq.read_schema(cache).metadata
    empty, no_builder = decode_empty(meta[EMPTY_KEY])
    assert no_builder and list(empty) == [EARLY]
    assert empty[EARLY].columns.tolist() == ['Region', 'early_null']
    assert not (scope.root / 'Uganda' / EARLY / '_' / 'cluster_features.parquet').exists()
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    monkeypatch.setattr(country.Country, '_has_country_builder', forbid)
    if replacement:
        monkeypatch.setattr(country.Wave, replacement, forbid)
    warm = serve('cluster_features', [EARLY])
    if replacement:
        assert warm.empty and warm.columns.tolist() == wide.columns.tolist()
    else:
        pd.testing.assert_frame_equal(warm, cold)
        assert warm.attrs == cold.attrs
    assert cache.read_bytes() == original

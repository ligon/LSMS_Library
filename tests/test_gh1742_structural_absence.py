"""Ordinary #1742: no Wave producer is neither a zero emission nor unknown."""
import json

import pandas as pd
import pyarrow.parquet as pq
import pytest
import yaml

from lsms_library import Country, country, local_tools
from lsms_library._wave_column_schema import ABSENT_KEY, EMPTY_KEY, KEY, decode
from tests.test_gh1742_ordered_column_receipt import EARLY, LATE, forbid, scope, with_repo
from tests.test_gh1742_supported_empty_yaml import THIRD, arrange, independent


def configure(scope):
    arrange(scope, producer='unsupported')
    # This genuinely supplied all-null column may not be dropped from the
    # positively proved Wave even though the unrequested third field is null.
    late = scope.conf / 'Uganda' / LATE / '_' / 'data_info.yml'
    late.write_text(late.read_text() + "        missing: blank\n")


def forbid_descent(monkeypatch):
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    monkeypatch.setattr(country, 'Repo', forbid)
    monkeypatch.setattr(country.Country, '_has_country_builder', forbid)
    monkeypatch.setattr(country.Country, '_evict_hashless_wave_caches', forbid)


@pytest.mark.parametrize('use_repo, no_cache', [(False, False), (True, False), (True, True)])
def test_mixed_proved_absence_matches_cold_positive_membership(scope, monkeypatch, use_repo,
                                                               no_cache):
    configure(scope)
    if use_repo:
        with_repo(scope)
    cold = independent(scope, monkeypatch, [EARLY, LATE])
    assert cold.columns.tolist() == ['late', 'v', 'weight', 'missing']
    assert cold['missing'].isna().all()
    with monkeypatch.context() as m:
        if no_cache:
            m.setenv('LSMS_NO_CACHE', '1')
        wide = scope.new().sample()
    footer = pq.read_schema(scope.cache).metadata
    assert json.loads(footer[ABSENT_KEY]) == [EARLY]
    assert set(decode(footer[KEY])) == {LATE, THIRD}
    assert EMPTY_KEY not in footer
    assert 'third' in wide
    original = scope.cache.read_bytes()
    forbid_descent(monkeypatch)
    warm = scope.new().sample(waves=[EARLY, LATE])
    pd.testing.assert_frame_equal(warm, cold.astype({'late': 'float64'}))
    pd.testing.assert_frame_equal(scope.new().sample(), wide)
    assert scope.cache.read_bytes() == original


@pytest.mark.parametrize('raw', [None, b'\xff', b'[]', b'["2010-11","2010-11"]',
                                 b'["2010-11","unregistered"]',
                                 b'["2010-11","2011-12"]'])
def test_unusable_absence_receipt_keeps_row_only(scope, monkeypatch, raw):
    configure(scope)
    scope.new().sample()
    table = pq.read_table(scope.cache)
    footer = dict(table.schema.metadata)
    assert footer.pop(ABSENT_KEY)
    if raw is not None:
        footer[ABSENT_KEY] = raw
    pq.write_table(table.replace_schema_metadata(footer), scope.cache)
    forbid_descent(monkeypatch)
    assert 'third' in scope.new().sample(waves=[EARLY, LATE])


def test_assumed_borrowed_and_generic_rewrite_do_not_adopt_absence(scope, monkeypatch):
    configure(scope)
    scope.new().sample()
    forbid_descent(monkeypatch)
    assert 'third' in Country('Uganda', assume_cache_fresh=True).sample(waves=[EARLY, LATE])
    borrowed, _, reason = scope.new()._read_l2_country_cache(
        'sample', scope.cache, [EARLY, LATE], _borrowed_input=True, _recover_unreadable=False)
    assert reason is None and 'third' in borrowed
    assert local_tools.stamp_parquet_hash(scope.cache, 'other generation')
    assert ABSENT_KEY not in pq.read_schema(scope.cache).metadata


@pytest.mark.parametrize('kind', ['make_declared', 'country_script', 'declared_fallback',
                                  'stage', 'unknown_stage', 'missing_wave_config'])
def test_plausible_alternate_or_unknown_route_does_not_publish_absence(scope, monkeypatch, kind):
    configure(scope)
    if kind in ('stage', 'unknown_stage'):
        def resolve(self, table, waves):
            if table == 'sample' and waves == [EARLY]:
                if kind == 'unknown_stage':
                    raise ValueError('uninspectable stage declarations')
                return [object()]
            return []
        monkeypatch.setattr(country.Country, '_resolve_materialize_stages', resolve)
    elif kind == 'missing_wave_config':
        recipe = scope.conf / 'Uganda' / EARLY / '_' / 'data_info.yml'
        recipe.rename(recipe.with_suffix('.disabled'))
    else:
        cfg = scope.conf / 'Uganda' / '_'
        if kind == 'country_script':
            (cfg / 'sample.py').write_text('# possible explicit Country supplier\n')
        else:
            registry = cfg / 'data_scheme.yml'
            orig = registry.read_text()
            if kind == 'make_declared':
                registry.write_text(orig.replace('  sample:\n', '  sample:\n    materialize: make\n'))
            else:
                registry.write_text('Country Fallback Scripts: [sample]\n' + orig)
    scope.new().sample()
    assert ABSENT_KEY not in pq.read_schema(scope.cache).metadata
    forbid_descent(monkeypatch)
    assert 'third' in scope.new().sample(waves=[EARLY, LATE])


def test_same_open_absence_does_not_override_new_scope(scope, monkeypatch):
    configure(scope)
    scope.new().sample()
    assert ABSENT_KEY in pq.read_schema(scope.cache).metadata
    original = scope.cache.read_bytes()
    monkeypatch.setattr(country.Country, '_resolve_materialize_stages',
                        lambda self, table, waves: [object()] if waves == [EARLY] else [])
    forbid_descent(monkeypatch)
    assert 'third' in scope.new().sample(waves=[EARLY, LATE])
    assert scope.cache.read_bytes() == original


def test_unproved_wider_wave_never_mints_structural_receipt(scope, monkeypatch):
    configure(scope)
    wave = scope.new()[THIRD]
    assert len(wave.grab_data('sample')) == 1
    path = scope.root / 'Uganda' / THIRD / '_' / 'sample.parquet'
    table = pq.read_table(path)
    footer = dict(table.schema.metadata)
    footer.pop(b'lsms_wave_yaml_columns_v1')
    pq.write_table(table.replace_schema_metadata(footer), path)
    scope.new().sample()
    assert ABSENT_KEY not in pq.read_schema(scope.cache).metadata
    forbid_descent(monkeypatch)
    assert 'third' in scope.new().sample(waves=[EARLY, LATE])


@pytest.mark.parametrize('location', ['dvc.yaml', 'Uganda/2010-11/dvc.yaml'])
@pytest.mark.parametrize('when', ['before_write', 'after_write'])
def test_actual_new_stage_rechecked_after_empty_inventory_memo(scope, monkeypatch, location, when):
    configure(scope)
    if when == 'after_write':
        scope.new().sample()
        assert ABSENT_KEY in pq.read_schema(scope.cache).metadata
    c = scope.new()
    assert not c._resolve_materialize_stages('sample', [EARLY])
    p = scope.conf / location
    p.write_text(yaml.safe_dump({'stages': {'materialize': {
        'foreach': {'s': {'country': 'Uganda', 'wave': EARLY, 'table': 'sample'}},
        'do': {'cmd': 'false', 'outs': ['${item.country}/var/${item.table}.parquet']},
    }}}))
    assert not c._resolve_materialize_stages('sample', [EARLY])  # Deliberate old memo.
    if when == 'before_write':
        c.sample()
        assert ABSENT_KEY not in pq.read_schema(scope.cache).metadata
    original = scope.cache.read_bytes()
    forbid_descent(monkeypatch)
    assert 'third' in c.sample(waves=[EARLY, LATE])
    assert scope.cache.read_bytes() == original


@pytest.mark.parametrize('recipe', ['matching-fallback', 'unrelated'])
def test_country_makefile_is_not_a_supplier_on_the_positive_mixed_route(scope, monkeypatch, recipe):
    configure(scope)
    cfg = scope.conf / 'Uganda' / '_'
    tripwire = scope.root.with_name('make-reached')
    target = 'sample' if recipe == 'matching-fallback' else 'other'
    (cfg / 'Makefile').write_text(
        f'$(VAR_DIR)/{target}.parquet:\n\ttouch "{tripwire}"\n\t@exit 37\n')
    monkeypatch.setattr(country.Country, '_has_country_builder', forbid)
    cold = independent(scope, monkeypatch, [EARLY, LATE])
    assert 'third' not in cold
    scope.new().sample()
    assert ABSENT_KEY in pq.read_schema(scope.cache).metadata
    forbid_descent(monkeypatch)
    assert 'third' not in scope.new().sample(waves=[EARLY, LATE])
    assert not tripwire.exists()
    # A wider opaque file is not inferred from that same configured route.
    tbl = pq.read_table(scope.cache)
    footer = dict(tbl.schema.metadata)
    footer.pop(ABSENT_KEY)
    pq.write_table(tbl.replace_schema_metadata(footer), scope.cache)
    assert 'third' in scope.new().sample(waves=[EARLY, LATE])
    assert not tripwire.exists()


def test_no_raw_stage_walk_if_admitted_columns_do_not_change(scope, monkeypatch):
    configure(scope)
    late = scope.conf / 'Uganda' / LATE / '_' / 'data_info.yml'
    late.write_text(late.read_text().replace('late: n', 'same: n'))
    third = scope.conf / 'Uganda' / THIRD / '_' / 'data_info.yml'
    third.write_text(third.read_text().replace('third: n', 'same: n') + '        missing: blank\n')
    scope.new().sample()
    assert ABSENT_KEY in pq.read_schema(scope.cache).metadata
    forbid_descent(monkeypatch)
    monkeypatch.setattr(country, '_read_materialize_stage_map', forbid)
    assert scope.new().sample(waves=[EARLY, LATE]).columns.tolist() == ['same', 'v', 'weight', 'missing']

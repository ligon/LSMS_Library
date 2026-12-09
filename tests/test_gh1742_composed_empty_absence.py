"""A typed zero plus structural no-producer matches the cold ordinary answer."""
import pandas as pd
import pyarrow.parquet as pq
import pytest
import yaml

from lsms_library import country
from lsms_library._wave_column_schema import ABSENT_KEY, EMPTY_KEY, DirectYAMLSchemaOrigin, decode_absence, decode_empty
from tests.test_gh1742_ordered_column_receipt import EARLY, LATE, forbid, scope
from tests.test_gh1742_structural_absence import forbid_descent
from tests.test_gh1742_supported_empty_yaml import THIRD, arrange, independent


def configure(scope):
    arrange(scope)
    late = scope.conf / 'Uganda' / LATE / '_' / 'data_info.yml'
    late.write_text('{}\n')


def assert_receipts(cache):
    meta = pq.read_schema(cache).metadata
    assert decode_absence(meta[ABSENT_KEY]) == {LATE}
    empty, no_builder = decode_empty(meta[EMPTY_KEY])
    assert set(empty) == {EARLY} and no_builder


@pytest.mark.parametrize('after_union', [False, True])
def test_composed_zero_matches_independent_cold(scope, monkeypatch, after_union):
    configure(scope)
    wanted = [LATE, EARLY]
    cold = independent(scope, monkeypatch, wanted)
    assert cold.empty
    assert cold.columns.tolist() == ['early', 'missing', 'v', 'weight', 'empty_emitted']
    assert str(cold['empty_emitted'].dtype) == 'Int64'

    if after_union:
        # A disjoint positive incumbent forces the live union writer to
        # answer the current mixed request, not a subsequent warm read.
        assert len(scope.new().sample(waves=[THIRD])) == 1
        sent = scope.new().sample(waves=wanted)
    else:
        assert len(scope.new().sample()) == 1
    assert_receipts(scope.cache)
    original = scope.cache.read_bytes()
    forbid_descent(monkeypatch)
    warm = scope.new().sample(waves=wanted)
    pd.testing.assert_frame_equal(warm, cold)
    if after_union:
        pd.testing.assert_frame_equal(sent, cold)
    assert scope.cache.read_bytes() == original


@pytest.mark.parametrize('kind', [
    'absent-only', 'missing-receipt', 'changed-stage', 'changed-entry',
    'changed-class-getter', 'changed-grabber', 'changed-lookup',
    'changed-instance-getter', 'other-wave-grabber',
])
def test_composed_zero_keeps_unsupported_authority_separate(scope, monkeypatch, kind):
    configure(scope)
    scope.new().sample()
    assert_receipts(scope.cache)
    c = scope.new()
    assert not c._resolve_materialize_stages('sample', [LATE])  # memo predates change
    wanted = [EARLY, LATE]
    if kind == 'absent-only':
        wanted = [LATE]
    elif kind == 'missing-receipt':
        table = pq.read_table(scope.cache)
        metadata = dict(table.schema.metadata)
        metadata.pop(ABSENT_KEY)
        pq.write_table(table.replace_schema_metadata(metadata), scope.cache)
    elif kind == 'changed-stage':
        (scope.conf / 'Uganda' / LATE / 'dvc.yaml').write_text(yaml.safe_dump({
            'stages': {'materialize': {'foreach': {'s': {
                'country': 'Uganda', 'wave': LATE, 'table': 'sample'}},
                'do': {'cmd': 'false', 'outs': ['${item.country}/var/${item.table}.parquet']}}}}))
        assert not c._resolve_materialize_stages('sample', [LATE])
    elif kind == 'changed-entry':
        # Alternate entrypoint is not covered by the historical uppercase
        # Makefile no-builder bit; changing it must not confer new proof.
        (scope.conf / 'Uganda' / '_' / 'GNUmakefile').write_text('# alternative entrypoint\n')
    elif kind == 'changed-grabber':
        monkeypatch.setattr(country.Wave, 'grab_data', forbid)
    else:
        def copied_marker(*a, **kw):
            forbid(*a, **kw)

        copied_marker._ordered_column_supplier = DirectYAMLSchemaOrigin
        if kind == 'changed-class-getter':
            monkeypatch.setattr(country.Wave, 'sample', copied_marker, raising=False)
        elif kind == 'changed-lookup':
            original_getattr = country.Wave.__getattr__

            def altered_lookup(wave, name):
                return copied_marker if name == 'sample' else original_getattr(wave, name)

            monkeypatch.setattr(country.Wave, '__getattr__', altered_lookup)
        else:
            original_getitem = country.Country.__getitem__

            def altered_wave(owner, visit):
                wave = original_getitem(owner, visit)
                if visit == EARLY:
                    if kind == 'other-wave-grabber':
                        wave.grab_data = original_getitem(owner, THIRD).grab_data
                    else:
                        wave.sample = copied_marker
                return wave

            monkeypatch.setattr(country.Country, '__getitem__', altered_wave)
    original = scope.cache.read_bytes()
    forbid_descent(monkeypatch)
    got = c.sample(waves=wanted)
    assert got.empty and got.columns.tolist() == ['third', 'v', 'weight']
    assert scope.cache.read_bytes() == original

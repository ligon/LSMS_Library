"""Positive #1742 dtype evidence cannot be inferred from pooled values."""
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, _wave_column_schema, country, local_tools
from lsms_library._wave_column_schema import (
    ABSENT_KEY, EMPTY_KEY, ESS3_ROSTER_DTYPE_KEY, ESS3_ROSTER_WAVE_DTYPE_KEY, KEY,
    matches_ess3_roster_dtype, restore_ess3_roster_dtype,
)
from lsms_library.paths import countries_root, data_root

ESS3, ESS4 = '2015-16', '2018-19'
ALL = ['2011-12', '2013-14', ESS3, ESS4, '2021-22']
TABLE = 'household_roster'
COLUMNS = ['Sex', 'Age', 'Relationship', 'MonthsAway']
STOCK = Path(country.__file__).parent / 'countries' / 'Ethiopia'


def forbid(*args, **kwargs):
    pytest.fail('warm ordinary Country should not descend into a producer')


@pytest.mark.parametrize('array', [
    np.array([np.nan]), np.array([np.inf]), np.array([-0.]), np.array([0.5]),
    np.array([2.**31]), np.array([-2.**31 - 1]), np.array([7], dtype='int64'),
    pd.array([7.], dtype='Float64'), pd.Categorical([7.]), np.array([7], dtype=object),
])
def test_dtype_conversion_refuses_unsupported_or_nonexact_buffers(array):
    frame = pd.DataFrame({'MonthsAway': array})
    assert restore_ess3_roster_dtype(frame) is frame


def test_admitted_signed_int32_domain_is_lossless_and_does_not_mutate():
    signed = np.array([-2**31, -1, 0, 2**31 - 1], dtype='int32')
    wide = pd.DataFrame({'MonthsAway': signed.astype('float64'), 'another': ['a'] * 4})
    wide.attrs['kept'] = True
    result = restore_ess3_roster_dtype(wide)
    assert result is not wide and result.attrs == wide.attrs
    assert str(wide.MonthsAway.dtype) == 'float64'
    assert str(result.MonthsAway.dtype) == 'int32'
    np.testing.assert_array_equal(result.MonthsAway, signed)
    pd.testing.assert_series_equal(result.another, wide.another)


def test_optional_ess3_dtype_receipt_declines_decoder_recursion(monkeypatch):
    wave_hash, country_hash = 'a' * 64, 'b' * 64
    tiers = [
        (json.dumps(_wave_column_schema.ess3_roster_dtype_record(key, wave_hash)).encode(), key)
        for key in (None, country_hash)
    ]
    assert all(matches_ess3_roster_dtype(raw, key, wave_hash) for raw, key in tiers)

    def unavailable_decoder(*args, **kwargs):
        raise RecursionError('mock optional receipt decoder failure')

    with monkeypatch.context() as scoped:
        scoped.setattr(_wave_column_schema, 'json', SimpleNamespace(loads=unavailable_decoder))
        assert not any(matches_ess3_roster_dtype(raw, key, wave_hash) for raw, key in tiers)
    assert all(matches_ess3_roster_dtype(raw, key, wave_hash) for raw, key in tiers)


def _stage_config(output):
    return f'''stages:
  materialize:
    foreach:
      roster:
        country: Ethiopia
        wave: {ESS3}
        table: {TABLE}
        output: {output}
    do:
      outs:
        - generated.parquet
'''


@pytest.mark.skipif(sys.platform != 'linux', reason='ordinary cooperative publisher is Linux-only')
@pytest.mark.parametrize('late_stage', [False, True], ids=['normal', 'late-stage'])
def test_stock_roster_subset_round_trips_only_verified_type(tmp_path, monkeypatch, late_stage):
    config = tmp_path / 'countries'
    active = config / 'Ethiopia'
    # Keep the real direct YAML, formatters and scheme. Substitute only
    # decoded invented operands and the explicit all-wave Sample cover.
    for visit in ('', *ALL):
        dest = active / visit / '_'
        dest.mkdir(parents=True)
        for path in (STOCK / visit / '_').iterdir():
            if path.is_file() and (path.suffix in {'.org', '.yml', '.py'} or path.name == 'Makefile'):
                shutil.copyfile(path, dest / path.name)
    (active / '_' / 'updated_ids.json').write_text(json.dumps({w: {} for w in ALL}))
    (active / '_' / 'panel_ids.json').write_text('{}')

    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        frames = {
            'sect1_hh_w3.dta': pd.DataFrame({
                'household_id2': ['h2'], 'individual_id2': ['p2'], 'hh_s1q03': ['Male'],
                'hh_s1q04a': [41], 'hh_s1q04b': [0], 'hh_s1q02': ['Head'],
                'hh_s1q05': np.array([2], dtype='int32'),
            }),
            'sect1_hh_w4.dta': pd.DataFrame({
                'household_id': ['h3'], 'individual_id': ['p3'], 's1q02': ['2. Female'],
                's1q03a': [28], 's1q01': ['Head'], 's1q06': np.array([3], dtype='int32'),
            }),
        }
        reads = []

        def source(path, **kwargs):
            assert Path(path).resolve().is_relative_to(config)
            key = Path(path).name
            reads.append(key)
            return frames[key].copy(deep=True)

        monkeypatch.setattr(local_tools, 'get_dataframe', source)
        # Country imports get_dataframe independently for serving cache; do
        # not replace it. The source callback above is only df_data_grabber's
        # decoder boundary. All files in the Country cache are real parquets.
        def seed(root):
            monkeypatch.setenv('LSMS_DATA_DIR', str(root))
            data_root.cache_clear()
            model = Country('Ethiopia', preload_panel_ids=False, assume_cache_fresh=False)
            cover = pd.DataFrame(
                {'v': [f'v{i}' for i in range(5)], 'weight': 1., 'panel_weight': 1.,
                 'Rural': 'Rural', 'strata': 'invented'},
                index=pd.MultiIndex.from_tuples(
                    [(f'h{i}', w) for i, w in enumerate(ALL)], names=['i', 't']))
            path = root / 'Ethiopia/var/sample.parquet'
            path.parent.mkdir(parents=True)
            local_tools.to_parquet(cover, path, absolute_path=True,
                                   cache_hash=model._table_cache_hash('sample', ALL), cache_waves=ALL)
            return model

        model = seed(tmp_path / 'independent')
        cold = model.household_roster(waves=[ESS3])
        assert cold.index.tolist() == [('h2', ESS3, 'v2', 'p2')]
        assert str(cold.MonthsAway.dtype) == 'int32'
        model = seed(tmp_path / 'wide')
        dvc_yaml = config / 'dvc.yaml'
        stage_changes = []
        if late_stage:
            normalize = Country._augment_index_from_related_tables

            def change_owner(self, frame, scheme, year):
                if self.name == 'Ethiopia' and year == ESS3 and 'MonthsAway' in frame:
                    built = data_root('Ethiopia') / ESS3 / '_' / f'{TABLE}.parquet'
                    assert ESS3_ROSTER_WAVE_DTYPE_KEY in pq.read_schema(built).metadata
                    dvc_yaml.write_text(_stage_config('Ethiopia/2015-16/_/household_roster.parquet'))
                    stage_changes.append(year)
                return normalize(self, frame, scheme, year)

            monkeypatch.setattr(Country, '_augment_index_from_related_tables', change_owner)
        wide = model.household_roster(waves=[ESS3, ESS4])
        assert wide.index.tolist() == [('h2', ESS3, 'v2', 'p2'), ('h3', ESS4, 'v3', 'p3')]
        assert str(wide.MonthsAway.dtype) == 'float64'
        assert reads == ['sect1_hh_w3.dta', 'sect1_hh_w3.dta', 'sect1_hh_w4.dta']

        parquet = data_root('Ethiopia') / 'var' / f'{TABLE}.parquet'
        stored = pq.read_table(parquet)
        meta = dict(stored.schema.metadata)
        if late_stage:
            assert stage_changes == [ESS3]
            assert KEY in meta and ESS3_ROSTER_DTYPE_KEY not in meta
            return  # a newly visible stage cannot qualify the completed Wave
        positive = meta[ESS3_ROSTER_DTYPE_KEY]
        key = model._table_cache_hash(TABLE, [ESS3])
        wave_key = model[ESS3]._input_hash(TABLE)
        assert matches_ess3_roster_dtype(positive, key, wave_key)
        assert not matches_ess3_roster_dtype(positive, key, '0' * 64)

        def read(**kwargs):
            model = Country('Ethiopia', preload_panel_ids=False, **kwargs)
            return model.household_roster(waves=[ESS3])

        def snapshot():
            st = parquet.stat()
            return st.st_ino, st.st_mtime_ns, sha256(parquet.read_bytes()).hexdigest()

        monkeypatch.setattr(country, 'df_data_grabber', forbid)
        monkeypatch.setattr(country, 'Repo', forbid)
        monkeypatch.setattr(country.Wave, '_read_l2_wave_cache', forbid)
        before = snapshot()
        pd.testing.assert_frame_equal(cold, read(), check_exact=True)
        forced = read(assume_cache_fresh=True)
        assert 'WeeksAway' in forced and str(forced.MonthsAway.dtype) == 'float64'
        assert snapshot() == before

        # New live stage without a table-key change vetoes only the dtype
        # assertion. A valid projection still serves names and rows.
        dvc_yaml.write_text(_stage_config('Ethiopia/2015-16/_/household_roster.parquet'))
        assert str(read().MonthsAway.dtype) == 'float64' and snapshot() == before
        dvc_yaml.rename(config / 'withheld-dvc.yaml')
        pd.testing.assert_frame_equal(cold, read(), check_exact=True)

        # Copy the real generated wider fixture to substitute only unsafe
        # metadata. Never invent type authority from that file's values.
        for replacement in (None, b'{"dtype":"int32","dtype":"int32"}',
                            positive.replace(wave_key.encode(), b'0' * 64)):
            changed = dict(meta)
            if replacement is None:
                changed.pop(ESS3_ROSTER_DTYPE_KEY)
            else:
                changed[ESS3_ROSTER_DTYPE_KEY] = replacement
            pq.write_table(stored.replace_schema_metadata(changed), parquet)
            before = snapshot()
            ordinary = read()
            assert [c for c in ordinary if c not in ('Generation', 'Distance', 'Affinity')] == COLUMNS
            assert str(ordinary.MonthsAway.dtype) == 'float64' and snapshot() == before

        # A selected frame with exactly the desired names can conceal a
        # wider footer's impossible claim. Check the same opened pool, not
        # merely that selected frame, and refuse even malformed absence keys.
        names_only_selected = stored.filter(pc.equal(stored['t'], ESS3)).drop(['WeeksAway'])
        bad_names = json.loads(meta[KEY])
        bad_names[ESS4].append('unemitted-column')
        for malformed_table, additions in [
            (names_only_selected, {}),
            (names_only_selected, {KEY: json.dumps(bad_names).encode()}),
            (stored, {ABSENT_KEY: b'invalid'}),
            (stored, {EMPTY_KEY: b'invalid'}),
            (stored, {b'lsms_cache_waves': json.dumps([ESS3, ESS4, ESS4]).encode()}),
        ]:
            pq.write_table(malformed_table.replace_schema_metadata({**meta, **additions}), parquet)
            before = snapshot()
            assert str(read().MonthsAway.dtype) == 'float64' and snapshot() == before

        valid = tmp_path / 'generated-restamp.parquet'
        pq.write_table(stored, valid)
        assert local_tools.stamp_parquet_hash(valid, 'a' * 64)
        restamped = pq.read_schema(valid).metadata
        assert ESS3_ROSTER_DTYPE_KEY not in restamped and KEY not in restamped
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()

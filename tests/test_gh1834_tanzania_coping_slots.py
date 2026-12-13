"""Tanzania modern Section R has two coping positions; pooled R3 has three."""
import json
from pathlib import Path
import runpy
import shutil

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, Feature, local_tools
from lsms_library._wave_column_schema import KEY, WAVE_KEY, decode
from lsms_library.paths import countries_root, data_root


SOURCE = Path(local_tools.__file__).resolve().parent / 'countries' / 'Tanzania'
MODERN = ('2019-20', '2020-21')
R3 = '2012-13'


@pytest.fixture
def stock_shocks(tmp_path, monkeypatch):
    cfg = tmp_path / 'countries'
    tz = cfg / 'Tanzania'
    root = tmp_path / 'data'
    for folder in ('', '2008-15', *MODERN):
        own = tz / folder / '_'
        own.mkdir(parents=True)
        for f in (SOURCE / folder / '_').iterdir():
            if f.is_file() and (f.suffix in {'.py', '.yml', '.org'} or f.name == 'Makefile'):
                shutil.copyfile(f, own / f.name)
    for companion in ('panel_ids', 'updated_ids'):
        (tz / '_' / (companion + '.json')).write_text('{}')
    dvc = cfg / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    for folder, name, hh, shock, pre in [
        ('2008-15', 'upd4_hh_r.dta', 'r_hhid', 'hr_00', 'hr'),
        ('2019-20', 'HH_SEC_R.dta', 'sdd_hhid', 'shock_id', 'hh_r'),
        ('2020-21', 'hh_sec_r.dta', 'y5_hhid', 'shockid', 'hh_r'),
    ]:
        role = tz / folder / 'Data' / name
        role.parent.mkdir()
        first, second = ('hr_06_1', 'hr_06_2') if folder == '2008-15' else ('hh_r04_1', 'hh_r04_2')
        rank = pre + ('_02' if pre == 'hr' else '02')
        effect = pre + ('_03' if pre == 'hr' else '03')
        labels = {rank: {1: 'MOST SEVERE'}, effect: {1: 'INCOME LOSS'},
                  first: {1: 'SOLD ASSETS'}, second: {1: 'RELIED ON OWN-SAVINGS'}}
        frame = pd.DataFrame({
            hh: ['invented', 'invented'], shock: ['Drought', 'Floods'],
            pre + ('_01' if pre == 'hr' else '01'): ['YES', 'YES'],
            **{col: [1., float('nan')] for col in labels},
        })
        if folder == '2008-15':
            # GH #1917: hr_04 and the hr_05 date are unserved follow-ups the
            # script reads raw (here unanswered).
            frame = frame.assign(round=3, hr_06_3=[1., float('nan')],
                                 **{c: [float('nan')] * 2 for c in ('hr_04', 'hr_05_1', 'hr_05_2')})
            labels['hr_06_3'] = {1: 'CHANGED EATING PATTERNS'}
            frame = pd.concat([frame.assign(UPHI=1), frame.assign(UPHI=2)], ignore_index=True)
        frame.to_stata(role, version=118, write_index=False, value_labels=labels)

    for n, v in [('LSMS_COUNTRIES_ROOT', cfg), ('LSMS_DATA_DIR', root),
                 ('LSMS_BUILD_BACKEND', 'dvc'), ('LSMS_BUILD_WORKERS', 1),
                 ('LSMS_SKIP_AUTH', 1), ('LSMS_ALLOW_INTREE_SOURCES', 1)]:
        monkeypatch.setenv(n, str(v))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()
    assert Country('Tanzania', preload_panel_ids=False).file_path == tz
    try:
        yield root
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


@pytest.mark.parametrize('wave', MODERN)
def test_public_modern_cold_and_singleton_feature(stock_shocks, wave):
    c = Country('Tanzania', preload_panel_ids=False)
    cold = c.shocks(waves=[wave])
    assert set(cold.index.get_level_values('t')) == {wave}
    assert len(cold) == 2 and cold['Experienced'].all() and cold['Rank'].isna().sum() == 1
    assert [n for n in cold if n.startswith('HowCoped')] == ['HowCoped0', 'HowCoped1', 'HowCopedSet']
    assert cold['HowCoped1'].dropna().tolist() == ['RELIED ON OWN-SAVINGS']
    featured = Feature('shocks')(['Tanzania'], waves=[wave])
    assert set(featured.index.get_level_values('country')) == {'Tanzania'}
    assert list(featured.index.names) == ['country', 't', 'i', 'Shock']
    pd.testing.assert_frame_equal(
        featured.droplevel('country').reorder_levels(cold.index.names), cold)


def test_optional_slot_does_not_weaken_other_required_fields(stock_shocks):
    c = Country('Tanzania', preload_panel_ids=False)
    frame = c[MODERN[0]].grab_data('shocks')
    entry = c.resources['Data Scheme']['shocks']
    c._assert_built_required_columns(frame, 'shocks', entry, True)
    with pytest.raises(RuntimeError, match='HowCoped1'):
        c._assert_built_required_columns(frame.drop(columns='HowCoped1'), 'shocks', entry, True)


@pytest.mark.parametrize('opaque_modern', (False, True))
def test_pool_third_response_survives_and_warm_projection_has_actual_proof(stock_shocks, opaque_modern):
    c = Country('Tanzania', preload_panel_ids=False)
    selected = MODERN[0]
    if opaque_modern:
        # Omit only the owned Wave-schema receipt on this invented cache.
        # Its input hash remains genuine. With the real local source still
        # present, the ordinary builder must recover a new actual contribution.
        c[selected].grab_data('shocks')
        path = stock_shocks / 'Tanzania' / selected / '_' / 'shocks.parquet'
        arrow = pq.read_table(path)
        md = dict(arrow.schema.metadata)
        assert md.pop(WAVE_KEY)
        pq.write_table(arrow.replace_schema_metadata(md), path)
        opaque = path.read_bytes()
    wide = c.shocks(waves=[R3, selected])
    assert len(wide) == 4  # one R3 row per shock, not one per UPHI copy
    assert wide.xs(R3, level='t')['HowCoped2'].dropna().tolist() == ['CHANGED EATING PATTERNS']
    path = stock_shocks / 'Tanzania' / 'var' / 'shocks.parquet'
    md = pq.read_schema(path).metadata
    proof = decode(md.get(KEY)) or {}
    assert selected in proof and 'HowCoped2' not in proof[selected]
    assert json.loads(md[b'lsms_cache_waves']) == [R3, selected]
    before = path.read_bytes()
    warm = Country('Tanzania', preload_panel_ids=False).shocks(waves=[selected])
    assert set(warm.index.get_level_values('t')) == {selected}
    assert 'HowCoped2' not in warm
    if opaque_modern:
        modern_path = stock_shocks / 'Tanzania' / selected / '_' / 'shocks.parquet'
        assert modern_path.read_bytes() == opaque
    assert path.read_bytes() == before


def test_pooled_producer_still_rejects_missing_raw_third_slot(stock_shocks, monkeypatch):
    c = Country('Tanzania', preload_panel_ids=False)
    pooled = c[R3].file_path
    raw = local_tools.get_dataframe(pooled / 'Data' / 'upd4_hh_r.dta')
    monkeypatch.syspath_prepend(str(c.file_path / '_'))
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *args, **kwargs: raw.drop(columns='hr_06_3'))

    def forbid_write(*args, **kwargs):
        pytest.fail('missing pooled input cannot produce an output')

    monkeypatch.setattr(local_tools, 'to_parquet', forbid_write)
    with pytest.raises(AttributeError, match='hr_06_3'):
        runpy.run_path(str(pooled / '_' / 'shocks.py'), run_name='__gh1834_missing_third__')

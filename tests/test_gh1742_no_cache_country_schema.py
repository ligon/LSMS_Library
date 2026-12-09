"""Generated stock Tanzania no-cache publication and ordinary warm read."""
import json

import pandas as pd
import pyarrow.parquet as pq

from lsms_library import Country, country
from lsms_library._wave_column_schema import KEY, decode
from lsms_library.paths import data_root
from tests.test_gh1834_tanzania_coping_slots import MODERN, R3, stock_shocks


def test_no_cache_tanzania_shocks_keeps_real_modern_membership(stock_shocks, monkeypatch):
    modern = MODERN[0]
    selected, wide_scope = [modern], [R3, modern]
    with monkeypatch.context() as m:
        m.setenv('LSMS_DATA_DIR', str(stock_shocks.with_name('independent')))
        data_root.cache_clear()
        cold = Country('Tanzania', preload_panel_ids=False).shocks(waves=selected)
    data_root.cache_clear()
    assert 'HowCoped2' not in cold and len(cold) == 2

    c = Country('Tanzania', preload_panel_ids=False)
    target = stock_shocks / 'Tanzania' / 'var' / 'shocks.parquet'
    wave = stock_shocks / 'Tanzania' / modern / '_' / 'shocks.parquet'
    # Neither a preexisting valid YAML Wave nor a covering Country file may
    # supply the new proof. Only the Country file is published again.
    c.shocks(waves=wide_scope)
    country_before = target.stat().st_ino
    wave_before = (wave.stat().st_ino, wave.stat().st_mtime_ns, wave.read_bytes())
    extractor, reads = country.df_data_grabber, []

    def observed(*args, **kwargs):
        reads.append(str(args[0]))
        return extractor(*args, **kwargs)

    with monkeypatch.context() as m:
        m.setenv('LSMS_NO_CACHE', '1')
        m.setattr(country, 'df_data_grabber', observed)
        wide = Country('Tanzania', preload_panel_ids=False).shocks(waves=wide_scope)
    assert any('2019-20' in path for path in reads)
    assert target.stat().st_ino != country_before
    assert (wave.stat().st_ino, wave.stat().st_mtime_ns, wave.read_bytes()) == wave_before
    assert len(wide) == 4
    assert wide.xs(R3, level='t')['HowCoped2'].dropna().tolist() == ['CHANGED EATING PATTERNS']
    footer = pq.read_schema(target).metadata
    assert footer[b'lsms_cache_hash'] == c._table_cache_hash('shocks', wide_scope).encode()
    assert json.loads(footer[b'lsms_cache_waves']) == wide_scope
    assert b'lsms_make_inputs' not in footer
    receipt = decode(footer.get(KEY))
    assert receipt is not None and list(receipt) == [modern]
    assert 'HowCoped2' not in receipt[modern]
    stat = target.stat()
    before = (stat.st_ino, stat.st_mtime_ns, target.read_bytes())

    def forbid(*_, **__):
        raise AssertionError('warm Country must not descend to a producer')

    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    monkeypatch.setattr(country, 'Repo', forbid)
    monkeypatch.setattr(country.Country, '_evict_hashless_wave_caches', forbid)
    monkeypatch.setattr(country.Wave, '_read_l2_wave_cache', forbid)
    warm = Country('Tanzania', preload_panel_ids=False).shocks(waves=selected)
    pd.testing.assert_frame_equal(warm, cold, check_dtype=False)
    assert (target.stat().st_ino, target.stat().st_mtime_ns, target.read_bytes()) == before

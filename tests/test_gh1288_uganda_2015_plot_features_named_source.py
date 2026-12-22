"""The ordinary Uganda 2015–16 plot cache must reflect its declared source."""

from datetime import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import py_compile
import shutil
import struct
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import __file__ as package_file

# GH #2092: the children below build through real Make, 7 Python processes
# in all.  Profiled on an unloaded node (2026-12-20) the slowest child took
# 35 s under cProfile and the whole test 47 s without it, nearly all of it
# interpreter start and `import lsms_library` (3.3 s a process, 2.1 s of
# that `cfe`, imported by transformations.py).  Loaded xdist runs exceeded
# the old 75 s deadline.  Same finite deadline as the income test (#2170),
# below the 600 s per-test limit CI passes to pytest-timeout.
CHILD_DEADLINE = 420


PACKAGE = Path(package_file).resolve().parent
STOCK = PACKAGE / 'countries' / 'Uganda'
WAVE, TABLE = '2015-16', 'plot_features'
VISITS = ('2005-06', '2009-10', '2010-11', '2011-12', '2013-14', WAVE, '2018-19', '2019-20')
RAW, CANONICAL, AG_ONLY = 'H99001-05-01', 'H99001-04-01', 'H99002-05-01'
PARISH = '901'


def configure(tmp_path):
    countries = tmp_path / 'countries'
    config = countries / 'Uganda'
    for visit in ('', *VISITS):
        src, dst = STOCK / visit / '_', config / visit / '_'
        dst.mkdir(parents=True)
        for path in src.iterdir():
            if path.is_file() and (path.suffix in {'.py', '.yml', '.org'} or path.name == 'Makefile'):
                shutil.copyfile(path, dst / path.name)
    for name, obj in (
        ('panel_ids', {}),
        ('updated_ids', {visit: {RAW: CANONICAL} if visit == WAVE else {} for visit in VISITS}),
    ):
        (config / '_' / (name + '.json')).write_text(json.dumps(obj))
    dvc = countries / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    data = config / WAVE / 'Data'
    data.mkdir()
    quarter = {'HHID': [RAW], 'parcelID': [1]}
    roles = {
        'AGSEC2A.dta': dict(quarter, a2aq4=[2.], a2aq5=[1.5], a2aq7=[1],
                           a2aq8=[1], a2aq16=[1], a2aq18=[1], a2aq23=[1], a2aq22a=[8]),
        'AGSEC2B.dta': dict(quarter, a2bq4=[float('nan')], a2bq5=[3.], a2bq7=[2],
                           a2bq8=[1], a2bq14=[3], a2bq16=[2], a2bq20a=[1]),
        'gsec1.dta': {'HHID': [RAW], 'parish_code': [901], 'ea': [801], 'h_xwgt_W5': [10.],
                      'hwgt_W5': [20.], 'sregion': ['R1'], 'urban': ['Rural'],
                      'region': ['North'], 'district': ['Home']},
        'AGSEC1.dta': {'HHID': [RAW, AG_ONLY], 'parish_code': [901, 902], 'ea': [801, 802],
                       'hwgt_W5': [90., 30.], 'sregion': ['R1', 'R2'], 'urban': ['Rural', 'Urban'],
                       'region': ['North', 'East'], 'district': ['Home', 'Other']},
    }
    payloads = {}
    for name, columns in roles.items():
        raw = tmp_path / name
        pd.DataFrame(columns).to_stata(
            raw, version=118, write_index=False, time_stamp=datetime(2000, 1, 1))
        payload = raw.read_bytes()
        digest = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        (data / f'{name}.dvc').write_text(f'outs:\n- md5: {digest}\n  path: {name}\n')
        payloads[digest] = payload
    assert len(payloads) == len(roles)
    assert not list(config.rglob('*.dta'))
    return config, payloads


def state(root):
    return {
        p.relative_to(root): (p.stat().st_ino, p.stat().st_mtime_ns, hashlib.sha256(p.read_bytes()).hexdigest())
        for p in (root / 'Uganda').rglob('*.parquet')
    }


def held_sample(model, target, key):
    from lsms_library import local_tools

    selected = model.sample(waves=[WAVE])
    assert local_tools.read_parquet_cache_waves(target) == [WAVE]
    vals = selected.reset_index().set_index('i')
    assert set(vals.index) == {CANONICAL, AG_ONLY}
    assert vals.v.to_dict() == {CANONICAL: PARISH, AG_ONLY: '902'}
    assert vals.ea.to_dict() == {CANONICAL: '801', AG_ONLY: '802'}
    # Served weights are scaled within the wave. Test source ownership at the
    # managed boundary and use the genuine pre-finalization rows below.
    selected = pd.read_parquet(target)
    raw = selected.reset_index().set_index('i')
    assert raw.loc[CANONICAL, ['weight', 'panel_weight']].tolist() == [10., 20.]
    assert pd.isna(raw.loc[AG_ONLY, 'weight']) and raw.loc[AG_ONLY, 'panel_weight'] == 30.

    # The selected two rows above came from the actual two-cover producer.
    # Other visit rows only keep the public unsliced Sample join independent
    # of unrelated survey inputs. The actor does not test their production.
    peers = []
    for visit in VISITS:
        if visit == WAVE:
            continue
        peer = selected.iloc[:1].copy()
        peer.index = pd.MultiIndex.from_arrays(
            [[visit if axis == 't' else f'invented-{visit}'] for axis in peer.index.names],
            names=peer.index.names,
        )
        peer['v'] = f'invented-parish-{visit}'
        peers.append(peer)
    local_tools.to_parquet(pd.concat([selected, *peers]), target, absolute_path=True,
                           cache_hash=key, cache_waves=list(VISITS))


def checks(frame, public):
    assert len(frame) == 2 and frame.index.is_unique
    assert frame.index.names == (['i', 't', 'v', 'plot_id'] if public else ['t', 'i', 'plot_id'])
    assert set(frame.index.get_level_values('t')) == {WAVE}
    assert set(frame.index.get_level_values('i')) == {CANONICAL if public else RAW}
    if public:
        assert set(frame.index.get_level_values('v')) == {PARISH}
    rows = frame.reset_index().set_index('plot_id').loc[['1_A', '1_B']]
    assert rows.Tenure.tolist() == ['owned', 'use_right']
    assert rows.AreaUnit.tolist() == ['acres', 'acres']
    assert rows.Irrigated.tolist() == [True, False]
    assert bool(rows.loc['1_A', 'PlotOwned'])
    assert bool(rows.loc['1_A', 'PlotCertificate']) and pd.isna(rows.loc['1_B', 'PlotCertificate'])
    assert rows.ErosionProtection.tolist() == [False, True]
    assert str(frame.Area.dtype) == str(frame.SelfReportedArea.dtype) == 'Float64'
    assert str(frame.Irrigated.dtype) == str(frame.PlotCertificate.dtype) == 'boolean'
    return rows


def child(mode, stage):
    import pyarrow.parquet as pq
    from lsms_library import Country, country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert PACKAGE == Path(os.environ['PLOT_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert data_root() == Path(os.environ['LSMS_DATA_DIR'])
    model = Country('Uganda', preload_panel_ids=False)
    assert model.waves == list(VISITS)
    assert model.updated_ids[WAVE] == {RAW: CANONICAL}
    wave = model[WAVE]
    assert TABLE not in wave.resources and TABLE in wave.data_scheme
    assert model._owned_wave_contract(TABLE) is None
    key, wave_key = model._table_cache_hash(TABLE, [WAVE]), wave._input_hash(TABLE)
    assert key and wave_key

    root = data_root()
    sample = root / 'Uganda/var/sample.parquet'
    sample_key = model._table_cache_hash('sample', list(VISITS))
    assert sample_key
    if mode == 'cold':
        held_sample(model, sample, sample_key)
    assert local_tools.read_parquet_cache_hash(sample) == sample_key
    assert local_tools.read_parquet_cache_waves(sample) == list(VISITS)

    def refuse_raw(*_, **__):
        raise AssertionError('plot serving must use the already admitted all-wave Sample companion')

    country.df_data_grabber = refuse_raw
    # Keep the stock command and relative recipe, and reject any unexpected route.
    targets = []
    original = country._build_wave_script_target

    def make(directory, target, **kwargs):
        assert mode == 'cold'
        assert directory == countries_root() / 'Uganda/_'
        assert target == Path(WAVE) / '_' / f'{TABLE}.parquet'
        targets.append(target.as_posix())
        return original(directory, target, **kwargs)

    country._build_wave_script_target = make
    before = state(root)
    assert model.sample().index.get_level_values('t').nunique() == len(VISITS)
    served = model.plot_features(waves=[WAVE])
    rows = checks(served, public=True)
    assert targets == ([f'{WAVE}/_/{TABLE}.parquet'] if mode == 'cold' else [])

    managed = root / f'Uganda/var/{TABLE}.parquet'
    physical = root / f'Uganda/{WAVE}/_/{TABLE}.parquet'
    assert local_tools.read_parquet_cache_hash(managed) == key
    assert local_tools.read_parquet_cache_waves(managed) == [WAVE]
    assert b'lsms_make_inputs' not in pq.read_schema(managed).metadata
    assert local_tools.read_parquet_cache_hash(physical) is None
    native = checks(pd.read_parquet(physical), public=False)
    pd.testing.assert_series_equal(native.Area, rows.Area)
    pd.testing.assert_series_equal(native.SelfReportedArea, rows.SelfReportedArea)
    after = state(root)
    sample_name = sample.relative_to(root)
    assert after[sample_name] == before[sample_name]
    if mode == 'warm':
        assert after == before

    served.to_pickle(root / f'{stage}.pickle')
    summary = {'stage': stage, 'keys': [key, wave_key], 'sample_key': sample_key, 'sample_visits': len(VISITS),
               'rows': len(served), 'parcels': rows.index.tolist(), 'v': PARISH,
               'area': rows.Area.tolist(), 'reported_area': rows.SelfReportedArea.tolist(),
               'relative_make': targets, 'l1_payloads': sum(p.is_file() for p in (root / 'dvc-cache').glob('*/*'))}
    (root / f'{stage}.json').write_text(json.dumps(summary))
    print(json.dumps(summary, sort_keys=True))


def launch(config, root, payloads, mode, stage):
    blobs = []
    for digest, payload in payloads.items():
        blob = root / 'dvc-cache' / digest[:2] / digest[2:]
        if mode == 'cold':
            blob.parent.mkdir(parents=True, exist_ok=True)
            blob.write_bytes(payload)
        else:
            assert not blob.exists()
        blobs.append(blob)

    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_BUILD_WORKERS': '1', 'LSMS_MAKE_JOBS': '1',
           'PLOT_PACKAGE': str(PACKAGE), 'PYTHONDONTWRITEBYTECODE': '1'}
    env['PYTHONPATH'] = os.pathsep.join(filter(None, (str(PACKAGE.parent), env.get('PYTHONPATH', ''))))
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX'):
        env.pop(key, None)
    env['MAKEFILES'] = str(config / '_/generated-1288.mk')
    subprocess.run([sys.executable, '-B', __file__, mode, stage],
                   cwd=PACKAGE.parent, env=env, check=True, timeout=CHILD_DEADLINE)
    assert not list(config.rglob('*.parquet')) and not list(config.rglob('*.dta'))
    if mode == 'cold':
        assert [blob.read_bytes() for blob in blobs] == list(payloads.values())
    else:
        assert not any(blob.exists() for blob in blobs)
    return pd.read_pickle(root / f'{stage}.pickle'), json.loads((root / f'{stage}.json').read_text())


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the real GNU Make stock Wave recipe')
def test_uganda_2015_plot_features_executes_current_hash_named_source(tmp_path):
    config, payloads = configure(tmp_path)
    # Retain the actual relative-Make path for this source-freshness control.
    # The stock Country ownership path is covered by the #1831 regression.
    (config / '_/generated-1288.mk').write_text('# Unenrolled test route, no recipe changes.\n')
    source = config / '_/uganda.py'
    old, stat_a = source.read_bytes(), source.stat()
    pyc = Path(py_compile.compile(str(source), cfile=importlib.util.cache_from_source(str(source)),
                                 doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old_pyc = pyc.read_bytes()
    _, flags, mtime, size = struct.unpack('<IIII', old_pyc[:16])
    assert (flags, mtime, size) == (0, int(stat_a.st_mtime), len(old))

    a, info_a = launch(config, tmp_path / 'a', payloads, 'cold', 'A')
    factor_a, factor_b = '2.471053814671653', '4.471053814671653'
    token = f'ACRES_PER_HECTARE = {factor_a}'.encode()
    assert old.count(token) == 1
    updated = old.replace(token, f'ACRES_PER_HECTARE = {factor_b}'.encode())
    assert len(old) == len(updated)
    source.write_bytes(updated)
    os.utime(source, ns=(stat_a.st_atime_ns, stat_a.st_mtime_ns))
    assert (source.stat().st_size, source.stat().st_mtime_ns) == (stat_a.st_size, stat_a.st_mtime_ns)
    assert pyc.read_bytes() == old_pyc

    b_root = tmp_path / 'stale-b'
    b, info_b = launch(config, b_root, payloads, 'cold', 'B-old-pyc')
    assert all(left != right for left, right in zip(info_a['keys'], info_b['keys']))
    assert info_a['sample_key'] != info_b['sample_key']
    for digest in payloads:
        blob = b_root / 'dvc-cache' / digest[:2] / digest[2:]
        blob.rename(b_root / f'{digest}.withheld')
    before = state(b_root)
    warm, info_warm = launch(config, b_root, payloads, 'warm', 'B-warm')
    assert info_warm['keys'] == info_b['keys'] and state(b_root) == before
    assert info_warm['sample_key'] == info_b['sample_key']
    assert info_warm['l1_payloads'] == 0

    assert pyc.read_bytes() == old_pyc
    held = pyc.with_suffix('.held')
    pyc.rename(held)
    try:
        clean, info_clean = launch(config, tmp_path / 'clean-b', payloads, 'cold', 'B-clean')
    finally:
        held.rename(pyc)
    assert info_clean['keys'] == info_b['keys'] and pyc.read_bytes() == old_pyc
    assert info_clean['sample_key'] == info_b['sample_key']
    for frame, factor in ((a, factor_a), (clean, factor_b)):
        rows = checks(frame, public=True)
        assert rows.Area.tolist() == pytest.approx([2 / float(factor), 3 / float(factor)])
        assert rows.SelfReportedArea.tolist() == pytest.approx([1.5 / float(factor), 3 / float(factor)])
        # GH #2101: the GPS reading alone; 1_B has none, so no fallback to 3.
        assert rows.loc['1_A', 'MeasuredArea'] == pytest.approx(2 / float(factor))
        assert pd.isna(rows.loc['1_B', 'MeasuredArea'])
    unchanged = a.columns.difference(['Area', 'SelfReportedArea', 'MeasuredArea'])
    pd.testing.assert_frame_equal(a[unchanged], clean[unchanged])
    for frame in (b, warm):
        pd.testing.assert_frame_equal(frame, clean)


if __name__ == '__main__':
    child(*sys.argv[1:])

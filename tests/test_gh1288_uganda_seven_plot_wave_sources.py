"""Seven stock Uganda plot leaves must execute their declared country source."""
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

# GH #2092: the children below build through real Make, 19 Python processes
# in all.  Profiled on an unloaded node (2026-12-20) the slowest child took
# 64 s under cProfile and the whole test 75 s without it, nearly all of it
# interpreter start and `import lsms_library` (3.3 s a process, 2.1 s of
# that `cfe`, imported by transformations.py).  Loaded xdist runs exceeded
# the old 125 s deadline.  Same finite deadline as the income test (#2170),
# below the 600 s per-test limit CI passes to pytest-timeout.
CHILD_DEADLINE = 420


PACKAGE = Path(package_file).resolve().parent
STOCK = PACKAGE / 'countries' / 'Uganda'
WAVES = ('2005-06', '2009-10', '2010-11', '2011-12', '2013-14', '2018-19', '2019-20')
WARM = (WAVES[0], WAVES[-1])
TABLE = 'plot_features'
FACTOR_A, FACTOR_B = '2.471053814671653', '4.471053814671653'

# For each physical role: household field, plot field, GPS area, farmer area.
ROLES = {
    '2005-06': (('HHID', 'a2aq2', 'a2aq4', 'a2aq5'), ('HHID', 'a2bq2', 'a2bq4', 'a2bq5')),
    '2009-10': (('HHID', 'a2aq2', 'a2aq4', 'a2aq5'), ('HHID', 'a2bq2', 'a2bq4', 'a2bq5')),
    '2010-11': (('HHID', 'prcid', 'a2aq4', 'a2aq5'), ('HHID', 'prcid', 'a2bq4', 'a2bq5')),
    '2011-12': (('HHID', 'parcelID', 'a2aq4', 'a2aq5'), ('HHID', 'parcelID', 'a2bq4', 'a2bq5')),
    '2013-14': (('hh', 'parcelID', 'a2aq4', 'a2aq5'), ('hh', 'parcelID', 'a2bq4', 'a2bq5')),
    '2018-19': (('hhid', 'parcelID', 's2aq4', 's2aq5'), ('hhid', 'parcelID', 's2aq04', 's2aq05')),
    '2019-20': (('hhid', 'parcelID', 's2aq4', 's2aq5'), ('hhid', 'parcelID', 's2aq04', 's2aq05')),
}
IDS = {w: f'invented-{w}' for w in WAVES} | {'2013-14': 'H99033-04-01', '2018-19': '99180019'}
# 2018-19's "has the size of this parcel changed since last wave?" (GH #2126).
CHANGE_2018 = {'A': 's2aq3_1a', 'B': 's2aq03_1'}
# Location, tenure, soil and topography, asked only of a new parcel.
NEW_2018 = {'A': ('s2aq6', 's2aq7', 's2aq16', 's2aq19'),
            'B': ('s2aq06', 's2aq07', 's2aq16', 's2aq19')}


def configure(tmp_path):
    country = tmp_path / 'countries' / 'Uganda'
    for visit in ('', *WAVES, '2015-16'):
        src, dst = STOCK / visit / '_', country / visit / '_'
        dst.mkdir(parents=True)
        for path in src.iterdir():
            if path.is_file() and (path.suffix in {'.py', '.yml', '.org'} or path.name == 'Makefile'):
                shutil.copyfile(path, dst / path.name)
    for name in ('panel_ids', 'updated_ids'):
        (country / '_' / (name + '.json')).write_text('{}')
    dvc = country.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    seeds = tmp_path / 'invented'
    seeds.mkdir()
    blobs = {}
    for visit, roles in ROLES.items():
        for role, (hhid, parcel, gps, reported) in zip('AB', roles):
            name = f'AGSEC2{role}.dta'
            data = country / visit / 'Data'
            if visit == '2019-20':
                data /= 'Agric'
                name = name.lower()
            data.mkdir(parents=True, exist_ok=True)
            household = int(IDS[visit]) if visit == '2018-19' else IDS[visit]
            cols = {hhid: [household], parcel: [1],
                    gps: [2. if role == 'A' else float('nan')],
                    reported: [1.5 if role == 'A' else 3.]}
            if visit == '2013-14':
                cols['HHID'] = [991314]  # Wrong namespace, deliberately different from hh.
            if visit == '2018-19':
                # The columns the GH #2126 carry requires, all blank: no parcel is
                # unchanged, so nothing is carried and no other source is read.
                for col in (CHANGE_2018[role], *NEW_2018[role]):
                    cols[col] = [float('nan')]
            raw = seeds / f'{visit}-{role}.dta'
            pd.DataFrame(cols).to_stata(
                raw, write_index=False, version=118, time_stamp=datetime(2000, 1, 1))
            payload = raw.read_bytes()
            digest = hashlib.md5(payload, usedforsecurity=False).hexdigest()
            (data / f'{name}.dvc').write_text(f'outs:\n- md5: {digest}\n  path: {name}\n')
            blobs[digest] = payload
    assert len(blobs) == 14 and not list(country.rglob('*.dta'))
    return country, blobs


def identity(path):
    return path.stat().st_ino, path.stat().st_mtime_ns, hashlib.sha256(path.read_bytes()).hexdigest()


def role_rows(frame, visit):
    assert frame.index.names == ['t', 'i', 'plot_id'] and frame.index.is_unique
    assert list(frame.index) == [(visit, IDS[visit], '1_A'), (visit, IDS[visit], '1_B')]
    assert frame.AreaUnit.tolist() == ['acres', 'acres']
    assert str(frame.Area.dtype) == str(frame.SelfReportedArea.dtype) == 'Float64'
    assert str(frame.PlotCertificate.dtype) == str(frame.ErosionProtection.dtype) == 'boolean'
    assert frame.ErosionProtection.isna().all()  # No erosion answer supplied in either role.
    return frame


def child(stage):
    from lsms_library import Country, country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert PACKAGE == Path(os.environ['PLOT_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert data_root() == Path(os.environ['LSMS_DATA_DIR'])
    model = Country('Uganda', preload_panel_ids=False)
    assert model.waves == sorted((*WAVES, '2015-16'))
    # Enrollment is a Country transaction only. Direct Wave calls below must
    # still use their checked relative Make targets and leave hashless files.
    contract = model._owned_wave_contract(TABLE)
    assert contract is not None and set(contract[1]) == set(model.waves)
    assert country._OWNED_WAVE_SCOPE.get() is None
    root = data_root()
    visits = WARM if stage == 'B-warm' else WAVES
    keys = {v: [model[v]._input_hash(TABLE), model._table_cache_hash(TABLE, [v])] for v in visits}
    assert all(all(pair) for pair in keys.values())
    launch_targets, frames = [], {}
    if stage != 'A-keys':
        run_make = country._build_wave_script_target

        def make(directory, target, **kwargs):
            assert stage != 'B-warm', 'a raw-free warm Wave cannot run Make'
            assert directory == countries_root() / 'Uganda/_'
            launch_targets.append(target.as_posix())
            return run_make(directory, target, **kwargs)

        country._build_wave_script_target = make
        for visit in visits:
            wave = model[visit]
            assert TABLE not in wave.resources and TABLE in wave.data_scheme
            parquet = root / 'Uganda' / visit / '_' / f'{TABLE}.parquet'
            before = identity(parquet) if stage == 'B-warm' else None
            frames[visit] = role_rows(wave.plot_features(), visit)
            assert local_tools.read_parquet_cache_hash(parquet) is None
            pd.testing.assert_frame_equal(frames[visit], role_rows(pd.read_parquet(parquet), visit))
            if before is not None:
                assert identity(parquet) == before
        assert launch_targets == ([] if stage == 'B-warm' else [f'{v}/_/{TABLE}.parquet' for v in visits])
        assert not (root / f'Uganda/var/{TABLE}.parquet').exists()
    summary = {'stage': stage, 'keys': keys, 'make_targets': launch_targets,
               'area': {v: frame.Area.tolist() for v, frame in frames.items()},
               'l1_payloads': sum(x.is_file() for x in (root / 'dvc-cache').glob('*/*'))}
    (root / f'{stage}.json').write_text(json.dumps(summary))
    pd.to_pickle(frames, root / f'{stage}.pickle')
    print(json.dumps(summary, sort_keys=True))


def launch(config, root, blobs, stage):
    root.mkdir(exist_ok=True)
    if stage in ('B-stale', 'B-clean'):
        for digest, payload in blobs.items():
            path = root / 'dvc-cache' / digest[:2] / digest[2:]
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(payload)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PLOT_PACKAGE': str(PACKAGE), 'PYTHONDONTWRITEBYTECODE': '1'}
    env['PYTHONPATH'] = os.pathsep.join(filter(None, (str(PACKAGE.parent), env.get('PYTHONPATH', ''))))
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__, stage], cwd=PACKAGE.parent, env=env,
                   check=True, timeout=CHILD_DEADLINE)
    assert not list(config.rglob('*.parquet')) and not list(config.rglob('*.dta'))
    return pd.read_pickle(root / f'{stage}.pickle'), json.loads((root / f'{stage}.json').read_text())


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the real GNU Make Uganda relative Wave recipes')
def test_seven_stock_uganda_plot_leaves_obey_current_country_source(tmp_path):
    config, blobs = configure(tmp_path)
    path = config / '_/uganda.py'
    old, stat_a = path.read_bytes(), path.stat()
    pyc = Path(py_compile.compile(str(path), cfile=importlib.util.cache_from_source(str(path)),
                                 doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old_pyc = pyc.read_bytes()
    _, flags, mtime, size = struct.unpack('<IIII', old_pyc[:16])
    assert (flags, mtime, size) == (0, int(stat_a.st_mtime), len(old))
    _, a = launch(config, tmp_path / 'a', blobs, 'A-keys')

    token = f'ACRES_PER_HECTARE = {FACTOR_A}'.encode()
    assert old.count(token) == 1
    b_source = old.replace(token, f'ACRES_PER_HECTARE = {FACTOR_B}'.encode())
    assert len(old) == len(b_source)
    path.write_bytes(b_source)
    os.utime(path, ns=(stat_a.st_atime_ns, stat_a.st_mtime_ns))
    assert (path.stat().st_size, path.stat().st_mtime_ns) == (stat_a.st_size, stat_a.st_mtime_ns)
    assert pyc.read_bytes() == old_pyc

    b_root = tmp_path / 'b'
    dirty, b = launch(config, b_root, blobs, 'B-stale')
    assert b['l1_payloads'] == 14
    assert all(all(x != y for x, y in zip(a['keys'][v], b['keys'][v])) for v in WAVES)
    for digest in blobs:
        address = b_root / 'dvc-cache' / digest[:2] / digest[2:]
        address.rename(b_root / f'{digest}.withheld')
    warm, held = launch(config, b_root, blobs, 'B-warm')
    assert held['l1_payloads'] == 0 and held['keys'] == {v: b['keys'][v] for v in WARM}

    assert pyc.read_bytes() == old_pyc
    parked = pyc.with_suffix('.held')
    pyc.rename(parked)
    try:
        oracle, clean = launch(config, tmp_path / 'clean', blobs, 'B-clean')
    finally:
        parked.rename(pyc)
    assert clean['keys'] == b['keys'] and pyc.read_bytes() == old_pyc
    for v in WAVES:
        assert oracle[v].Area.tolist() == pytest.approx([2 / float(FACTOR_B), 3 / float(FACTOR_B)])
        assert oracle[v].SelfReportedArea.tolist() == pytest.approx([1.5 / float(FACTOR_B), 3 / float(FACTOR_B)])
        other = oracle[v].columns.difference(['Area', 'SelfReportedArea'])
        pd.testing.assert_frame_equal(dirty[v][other], oracle[v][other])
    # Evaluate every cold Wave before raising on stock, so the RED identifies
    # distinguishing failures for the complete seven-leaf scope.
    assert {v: dirty[v].Area.tolist() for v in WAVES} == {v: oracle[v].Area.tolist() for v in WAVES}
    for v in WAVES:
        pd.testing.assert_frame_equal(dirty[v], oracle[v])
    for v in WARM:
        pd.testing.assert_frame_equal(warm[v], oracle[v])


if __name__ == '__main__':
    child(sys.argv[1])

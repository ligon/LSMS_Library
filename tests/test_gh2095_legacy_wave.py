"""Regression for #2095. Uses the real Uganda Makefile and one invented wage.

This exercises the loader before income.py checks its arguments.
The one-shot miss does not remove or edit a cache.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


CHECK = """
import os
from pathlib import Path
import lsms_library as ll
from lsms_library import local_tools as tools

assert Path(ll.__file__).resolve() == Path.cwd() / 'lsms_library/__init__.py'
assert tools.countries_root().resolve() == Path(os.environ['LSMS_COUNTRIES_ROOT']).resolve()
assert tools.data_root().resolve() == Path(os.environ['LSMS_DATA_DIR']).resolve()
u = ll.Country('Uganda')
waves = u.waves
p = tools.data_root('Uganda') / 'var/earnings.parquet'
layout = os.environ['VISIT_LAYOUT']
if layout.startswith('refuse-'):
    from lsms_library.errors import LostWaveError
    try:
        u.earnings()
    except LostWaveError as exc:
        assert exc.country == 'Uganda' and exc.table == 'earnings'
        phrase = 'shared wave folder' if 'shared' in layout else 'household key'
        assert phrase in str(exc)
        assert (tools.data_root() / 'attempted').is_file()
        assert not p.exists()
        raise SystemExit(0)
    raise AssertionError('unusable household keys must prevent publication')
answer = u.earnings()
assert (tools.data_root() / 'attempted').is_file()
assert tools.cache_freshness(p, u._table_cache_hash('earnings', u.waves)) == 'fresh'
assert tools.read_parquet_cache_waves(p) == waves
for frame in (answer, tools.get_dataframe(str(p))):
    assert {'t', 'i'}.issubset(frame.index.names)
    assert list(frame.index.get_level_values('t')) == waves
    assert list(frame.index.get_level_values('i')) == ['canonical-' + w for w in waves]
    assert frame['Earnings'].tolist() == [4., 5.][:len(waves)]
"""


@pytest.mark.parametrize('layout', [
    'untagged-single', 'household-column-single', 'column', 'index',
    'both-columns', 'visit-index', 'refuse-shared', 'refuse-shared-column',
    'refuse-no-household', 'refuse-null-household', 'refuse-null-visit',
])
def test_retried_earnings_visits_before_publication(tmp_path, layout):
    if not shutil.which('make'):
        pytest.skip('make unavailable')
    root = Path(__file__).resolve().parents[1]
    w = '2019-20'
    cfg, data = tmp_path / 'countries', tmp_path / 'cache'
    common = cfg / 'Uganda/_'
    wave = cfg / 'Uganda' / w / '_'
    for d in (common, wave, data):
        d.mkdir(parents=True)
    shutil.copyfile(root / 'lsms_library/countries/Uganda/_/Makefile', common / 'Makefile')
    waves = [w] if layout.endswith('-single') else ['2018-19', w]
    config = f'waves = {waves!r}\n'
    if len(waves) > 1:
        config += f'wave_folder_map = {dict.fromkeys(waves, w)!r}\n'
        sibling = cfg / 'Uganda' / waves[0] / '_'
        sibling.mkdir(parents=True)
        (sibling / 'data_info.yml').write_text('{}')
    (common / 'uganda.py').write_text(config)
    (common / 'categorical_mapping.org').write_text('')
    (common / 'data_scheme.yml').write_text("""Country: Uganda
Data Scheme:
  panel_ids: !make
  earnings: {materialize: make, index: '(t, i)', Earnings: float}
""")
    (common / 'panel_ids.json').write_text('{}')
    ids = {t: {'raw': 'canonical-' + t} for t in waves}
    (common / 'updated_ids.json').write_text(json.dumps(ids))
    (wave / 'data_info.yml').write_text('{}')
    (wave / 'earnings.py').write_text("""from pathlib import Path
import os
import pandas as pd
from lsms_library.local_tools import to_parquet
mark = Path(os.environ['LSMS_DATA_DIR']) / 'attempted'
if not mark.exists():
    mark.touch()
    raise SystemExit(0)
layout = os.environ['VISIT_LAYOUT']
x = pd.DataFrame({'Earnings': [4.]}, index=pd.Index(['raw'], name='i'))
if layout == 'household-column-single':
    x = x.reset_index()
elif layout != 'untagged-single':
    x = pd.DataFrame({'Earnings': [4., 5.], 'i': ['raw', 'raw'],
                      't': ['2018-19', '2019-20']})
    if layout.startswith('refuse-shared'):
        x = x.drop(columns='t')
    if layout == 'refuse-no-household':
        x = x.drop(columns='i')
    if layout == 'refuse-null-household':
        x.loc[0, 'i'] = None
    if layout == 'refuse-null-visit':
        x.loc[0, 't'] = None
    if layout in ('refuse-shared', 'column'):
        x = x.set_index('i')
    elif layout == 'visit-index':
        x = x.set_index('t')
    elif layout == 'index':
        x = x.set_index(['t', 'i'])
to_parquet(x, 'earnings.parquet')
""")
    env = dict(os.environ, VISIT_LAYOUT=layout, LSMS_COUNTRIES_ROOT=str(cfg), LSMS_DATA_DIR=str(data),
               PYTHONPATH=str(root), LSMS_BUILD_BACKEND='dvc', LSMS_BUILD_WORKERS='1',
               LSMS_MAKE_JOBS='1', LSMS_SKIP_AUTH='1', LSMS_ISSUES_LOG=os.devnull)
    for key in ('VAR_DIR', 'LSMS_DATA_ROOT', 'LSMS_NO_CACHE', 'MAKEFLAGS', 'LSMS_ALLOW_INTREE_SOURCES'):
        env.pop(key, None)
    p = data / 'Uganda/var/earnings.parquet'
    for warm in (False, True):
        old = p.stat() if warm else None
        proc = subprocess.run([sys.executable, '-c', CHECK], env=env, cwd=root,
                              text=True, capture_output=True, timeout=420)
        assert proc.returncode == 0, proc.stderr[-1000:]
        if layout.startswith('refuse-'):
            break
        if warm:
            assert (old.st_ino, old.st_mtime_ns) == (p.stat().st_ino, p.stat().st_mtime_ns)

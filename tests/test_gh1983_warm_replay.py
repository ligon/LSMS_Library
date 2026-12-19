"""The missing-code report survives the cache (PR #2155 review, finding 2).

A decoded cell is reported on ``attrs['missing_codes']``.  A warm read builds
nothing, so the report has to come back from the parquet's stamp, at each read
gate: the L2-country read, the ``assume_cache_fresh`` short-circuit and the
wave tier.  A derived food table reports the reads of the ``food_acquired`` it
is built from.  Each read below runs in a FRESH process, so no in-process
ledger can stand in for the stamp (the hole GH #1045 had and closed).
"""
import json
import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[1]
NAME = 'Codeland1983'
TABLES = ('food_acquired', 'food_quantities')
WRITES = ('no-stage', 'dvc-fallback')
_FALLBACK_MARK = 'DVC unavailable for food_acquired'
_SHIPPED_DVC_CONFIG = REPO / 'lsms_library' / 'countries' / '.dvc' / 'config'

_SCHEME = """\
Country: Codeland1983
Waves: ['2000']
Data Scheme:
  food_acquired:
    index: (t, i, j, u, s)
    Quantity: float
    Expenditure: float
"""

_INFO = """\
food_acquired:
  file: ../Data/food.csv
  idxvars:
    i: hhid
    j: item
    u: unit
    s: source
  myvars:
    Quantity: qty
    Expenditure: spent
"""

_CURATED = """\
decisions:
  - file: 2000/Data/food.csv
    variable: qty
    codes: [9999]
    meaning: missing
    tier: B
    evidence:
      - kind: documentation
        locator: synthetic
"""

_PROBE = """\
import json, sys, warnings
warnings.simplefilter('ignore')
import lsms_library as ll
from lsms_library import missing_codes as mc
name, mode = sys.argv[1], sys.argv[2]
kw = {'assume_cache_fresh': True} if mode == 'fresh' else {}
c = ll.Country(name, preload_panel_ids=False, **kw)
out = {'attrs': {}, 'reports': {}}
if mode == 'wave':
    c['2000'].grab_data('food_acquired')
else:
    for t in %r:
        df = getattr(c, t)()
        out['attrs'][t] = df.attrs.get('missing_codes')
out['reports'] = mc.missing_code_reports(name, 'food_acquired')
print(json.dumps(out, default=str))
""" % (TABLES,)


def _env(tmp_path):
    env = dict(os.environ)
    env.update(LSMS_COUNTRIES_ROOT=str(tmp_path / 'countries'),
               LSMS_DATA_DIR=str(tmp_path / 'data'),
               LSMS_ISSUES_LOG=str(tmp_path / 'issues.log'),
               PYTHONPATH=str(REPO) + os.pathsep + env.get('PYTHONPATH', ''),
               LSMS_BUILD_WORKERS='1',
               # The source is a sidecar-less csv in a tmp config tree (GH #831).
               LSMS_ALLOW_INTREE_SOURCES='1')
    for k in ('LSMS_NO_CACHE', 'LSMS_BUILD_BACKEND', 'LSMS_READ_STRICT',
              'LSMS_QUANTITY_STRICT'):
        env.pop(k, None)
    return env


def _make_country(tmp_path, write):
    if write == 'no-stage':
        # As in tests/test_gh1045_parse_datetime.py: a DVC repo with no stage,
        # the write route a real checkout takes.
        shipped = _SHIPPED_DVC_CONFIG.read_text()
        assert shipped.startswith('[core]\n'), 'shipped .dvc/config changed shape'
        dvc = tmp_path / 'countries' / '.dvc'
        dvc.mkdir(parents=True)
        (dvc / 'config').write_text(shipped.replace('[core]\n', '[core]\n    no_scm = true\n', 1))
    c = tmp_path / 'countries' / NAME
    (c / '_').mkdir(parents=True)
    (c / '2000' / '_').mkdir(parents=True)
    (c / '2000' / 'Data').mkdir(parents=True)
    (c / '_' / 'data_scheme.yml').write_text(_SCHEME)
    (c / '_' / 'missing_codes.yml').write_text(_CURATED)
    (c / '2000' / '_' / 'data_info.yml').write_text(_INFO)
    rows = []
    for h in range(8):
        for item in ('Rice', 'Beans'):
            rows.append(dict(hhid=f'h{h}', item=item, unit='kg', source='purchased',
                             qty=1.0 + h, spent=10.0 * (1 + h)))
            rows.append(dict(hhid=f'h{h}', item=item, unit='Cup', source='purchased',
                             qty=2.0, spent=5.0 + h))
    rows[3]['qty'] = 9999.0                       # the one decoded cell
    pd.DataFrame(rows).to_csv(c / '2000' / 'Data' / 'food.csv', index=False)


def _probe(tmp_path, mode):
    r = subprocess.run([sys.executable, '-c', _PROBE, NAME, mode], env=_env(tmp_path),
                       cwd=str(tmp_path), capture_output=True, text=True, timeout=600)
    assert r.returncode == 0, r.stderr[-3000:]
    out = json.loads(r.stdout.strip().splitlines()[-1])
    out['_stderr'] = r.stderr
    return out


def _one_cell(summary):
    assert summary is not None, 'no missing_codes attr'
    s = summary[NAME]
    return s['cells'], s['by_tier'], s['by_meaning']


@pytest.mark.parametrize('write', WRITES)
def test_the_report_survives_a_warm_read_in_a_fresh_process(tmp_path, write):
    _make_country(tmp_path, write)
    data = tmp_path / 'data' / NAME
    parquets = [data / 'var' / 'food_acquired.parquet',
                data / '2000' / '_' / 'food_acquired.parquet']

    cold = _probe(tmp_path, 'cold')                       # process 1: builds
    assert (_FALLBACK_MARK in cold['_stderr']) == (write == 'dvc-fallback'), cold['_stderr'][-2000:]
    for t in TABLES:
        assert _one_cell(cold['attrs'][t]) == (1, {'B': 1}, {'missing': 1}), t
    (rep,) = cold['reports']
    assert rep['variable'] == 'qty' and rep['cells'] == 1 and not rep.get('from_cache')
    stamp = {p: p.stat().st_mtime_ns for p in parquets}

    # process 2: the L2-country read gate; nothing is rebuilt.
    warm = _probe(tmp_path, 'warm')
    assert {p: p.stat().st_mtime_ns for p in parquets} == stamp, 'the read was not warm'
    for t in TABLES:
        assert warm['attrs'][t] == cold['attrs'][t], t
    (wrep,) = warm['reports']
    assert wrep['from_cache'] is True and wrep['cells'] == 1

    # process 3: the assume_cache_fresh short-circuit.
    fresh = _probe(tmp_path, 'fresh')
    assert {p: p.stat().st_mtime_ns for p in parquets} == stamp
    for t in TABLES:
        assert fresh['attrs'][t] == cold['attrs'][t], t

    # process 4: the wave tier (the L2-wave parquet's own stamp).
    wave = _probe(tmp_path, 'wave')
    assert {p: p.stat().st_mtime_ns for p in parquets} == stamp
    (vrep,) = wave['reports']
    assert vrep['from_cache'] is True and vrep['cells'] == 1 and vrep['wave'] == '2000'
    assert not list((tmp_path / 'countries').rglob('*.parquet')), 'GH #803: nothing in-tree'

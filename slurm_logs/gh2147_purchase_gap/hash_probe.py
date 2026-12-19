#!/usr/bin/env python
"""Cache-hash probe for GH #2147.  Every country, every declared table:
Country._table_cache_hash; every wave x table: Wave._input_hash; per-table
build_transforms_fingerprint; per-country framework_imports_fingerprint.

Run with PYTHONPATH=<tree>, cwd=<tree>, LSMS_COUNTRIES_ROOT=<tree>/lsms_library/countries.
Config-only: reads config and sidecars, builds nothing.
"""
import json, os, subprocess, sys, warnings
warnings.filterwarnings('ignore')
import lsms_library
top = os.environ.get("PROBE_TOP") or subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()
assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top) + os.sep), lsms_library.__file__
from lsms_library.country import Country
from lsms_library.paths import countries_root
from lsms_library._build_registry import build_transforms_fingerprint, framework_imports_fingerprint

out = {'_lsms_library': lsms_library.__file__}
tables_seen = set()
for cdir in sorted(countries_root().iterdir()):
    if not (cdir / '_' / 'data_scheme.yml').exists():
        continue
    c = cdir.name
    try:
        C = Country(c)
        tables = [t for t in C.data_scheme if t not in ('panel_ids', 'updated_ids')]
        waves = list(C.waves)
    except Exception as e:
        out[f'country:{c}'] = f'ERR {type(e).__name__}'
        continue
    pys = tuple(sorted(str(p) for p in (cdir / '_').glob('*.py')))
    out[f'fwimp:{c}'] = framework_imports_fingerprint(pys)
    for t in sorted(tables):
        tables_seen.add(t)
        try:
            out[f'tch:{c}/{t}'] = C._table_cache_hash(t, waves)
        except Exception as e:
            out[f'tch:{c}/{t}'] = f'ERR {type(e).__name__}'
        for w in waves:
            try:
                out[f'wih:{c}/{w}/{t}'] = C[w]._input_hash(t)
            except Exception as e:
                out[f'wih:{c}/{w}/{t}'] = f'ERR {type(e).__name__}'
for t in sorted(tables_seen) + ['food_expenditures', None]:
    out[f'btf:{t}'] = build_transforms_fingerprint(t)
json.dump(out, open(sys.argv[1], 'w'), indent=0, sort_keys=True)
print(len(out) - 1, 'hashes ->', sys.argv[1])

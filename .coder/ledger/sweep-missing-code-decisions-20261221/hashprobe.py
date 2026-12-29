"""Corpus cache-hash probe for this lane (GH #2161 review, finding F5).

usage (from a checkout, with PYTHONPATH and LSMS_COUNTRIES_ROOT pointing at
it and a private LSMS_DATA_DIR)::

    python .coder/ledger/sweep-missing-code-decisions-20261221/hashprobe.py OUT.json
    python .coder/ledger/sweep-missing-code-decisions-20261221/hashprobe.py OUT.json --include-panel-ids

Records, for every country with a ``_/data_scheme.yml``:

- ``table``: ``Country._table_cache_hash(table, waves)`` for each table of
  ``Country.data_scheme`` (all waves);
- ``wave``: ``Country[w]._input_hash(table)`` for each (wave, table);
- ``btf``: ``build_transforms_fingerprint(table)`` for each table seen, and
  ``'<all>'`` for ``build_transforms_fingerprint(None)``;
- ``fwimp``: ``framework_imports_fingerprint`` of the country's ``_/*.py``.

``panel_ids`` and ``updated_ids`` are excluded by default.  They are
``@property`` dicts, not tables, but ``data_scheme`` lists ``panel_ids`` in
the twelve panel countries; counting them gives the denominators this lane
quoted before the review (559 tables, 2,345 waves, 45 btf).  Excluded, the
same tree gives 547 / 2,280 / 44 / 38, the denominators CLAUDE.md quotes and
the review used (``panel_ids``: 12 tables and 65 waves; btf: ``panel_ids``).

Nothing is built: only config and sidecar reads.  ``hashcmp.py`` compares two
outputs.
"""
import argparse
import json
import os
import subprocess
import time
import warnings

warnings.simplefilter('ignore')

NOT_TABLES = {'panel_ids', 'updated_ids'}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('out')
    ap.add_argument('--include-panel-ids', action='store_true',
                    help='count panel_ids / updated_ids as tables (the pre-review denominators)')
    args = ap.parse_args()

    import lsms_library
    top = subprocess.check_output(['git', 'rev-parse', '--show-toplevel'], text=True).strip()
    assert os.path.realpath(lsms_library.__file__).startswith(os.path.realpath(top) + os.sep), \
        lsms_library.__file__
    from lsms_library import Country
    from lsms_library._build_registry import (build_transforms_fingerprint,
                                              framework_imports_fingerprint)
    from lsms_library.paths import countries_root, data_root
    assert '.local/share' not in str(data_root()), data_root()

    out = {'head': subprocess.check_output(['git', 'log', '--oneline', '-1'], text=True).strip(),
           'include_panel_ids': args.include_panel_ids,
           'table': {}, 'wave': {}, 'btf': {}, 'fwimp': {}, 'err': {}}
    tables = set()
    t0 = time.time()
    for cdir in sorted(countries_root().iterdir()):
        if not (cdir / '_' / 'data_scheme.yml').exists():
            continue
        name = cdir.name
        try:
            c = Country(name, preload_panel_ids=False, verbose=False)
            scheme = [t for t in c.data_scheme
                      if args.include_panel_ids or t not in NOT_TABLES]
            waves = list(c.waves)
        except Exception as e:  # recorded, never fatal: a probe, not a test
            out['err'][name] = repr(e)[:300]
            continue
        try:
            out['fwimp'][name] = framework_imports_fingerprint(
                tuple(sorted(str(p) for p in (cdir / '_').glob('*.py'))))
        except Exception as e:
            out['fwimp'][name] = 'ERR:' + type(e).__name__
        for t in scheme:
            tables.add(t)
            try:
                out['table'][f'{name}/{t}'] = c._table_cache_hash(t, waves)
            except Exception as e:
                out['table'][f'{name}/{t}'] = 'ERR:' + type(e).__name__
            for w in waves:
                try:
                    out['wave'][f'{name}/{w}/{t}'] = c[w]._input_hash(t)
                except Exception as e:
                    out['wave'][f'{name}/{w}/{t}'] = 'ERR:' + type(e).__name__
        print(name, len(scheme), round(time.time() - t0, 1), flush=True)
    for t in sorted(tables):
        try:
            out['btf'][t] = build_transforms_fingerprint(t)
        except Exception as e:
            out['btf'][t] = 'ERR:' + type(e).__name__
    out['btf']['<all>'] = build_transforms_fingerprint(None)
    with open(args.out, 'w') as f:
        json.dump(out, f, indent=0, sort_keys=True)
    print('DONE', {k: len(v) for k, v in out.items() if isinstance(v, dict)})


if __name__ == '__main__':
    main()

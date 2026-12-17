"""Which cache hashes would a decision-file placement move? (#1983 design)

    python -m bench.sentinel_audit.hash_probe ARM --out FILE.json

Run each ARM in a fresh process; compare the JSON files. Arms:
``base`` (as shipped) and ``yml-suffix`` (``.yml`` added to
``country._BUILD_INPUT_SUFFIXES``, i.e. every ``.yml`` in a wave or country
``_/`` folded into ``binp:``/``cbinp:``). Configuration only; reads no data.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path


def probe(arm):
    from lsms_library import country as co
    import lsms_library as ll

    if arm == 'yml-suffix':
        co._BUILD_INPUT_SUFFIXES.add('.yml')
    elif arm != 'base':
        raise ValueError(arm)
    tables, waves = {}, {}
    for name in sorted(ll.countries()):
        try:
            c = ll.Country(name)
            scheme = list(((c.resources or {}).get('Data Scheme') or {}).keys())
        except Exception as error:
            tables[name] = type(error).__name__
            continue
        for table in scheme:
            try:
                tables[f'{name}/{table}'] = c._table_cache_hash(table, list(c.waves))
            except Exception as error:
                tables[f'{name}/{table}'] = 'error:' + type(error).__name__
            for w in c.waves:
                try:
                    waves[f'{name}/{w}/{table}'] = c[w]._input_hash(table)
                except Exception as error:
                    waves[f'{name}/{w}/{table}'] = 'error:' + type(error).__name__
    return dict(arm=arm, tables=tables, waves=waves)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('arm')
    parser.add_argument('--out', required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    args.out.write_text(json.dumps(probe(args.arm), sort_keys=True))


if __name__ == '__main__':
    main()

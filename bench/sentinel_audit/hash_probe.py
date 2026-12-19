"""Which cache hashes would a decision-file placement move? (#1983 design)

    python -m bench.sentinel_audit.hash_probe ARM --out FILE.json

Run each ARM in a fresh process; compare the JSON files. Arms:
``base`` (as shipped), ``yml-suffix`` (``.yml`` added to
``country._BUILD_INPUT_SUFFIXES``, i.e. every ``.yml`` in a wave or country
``_/`` folded into ``binp:``/``cbinp:``) and ``by-name`` (a country's
``_/missing_codes.yml`` folded into each wave hash only where the file
exists). Point ``LSMS_COUNTRIES_ROOT`` at a scratch copy holding one such
file for the positive control. Configuration only; reads no data.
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
    elif arm == 'by-name':
        # Fold _/missing_codes.yml, by name and only where it exists, into
        # the wave hash (the country hash composes the wave hashes).
        original = co.Wave._input_hash

        def _input_hash(self, table):
            value = original(self, table)
            extra = [d / '_' / 'missing_codes.yml' for d in (self.country.file_path,)]
            extra = [f for f in extra if f.is_file()]
            if value is None or not extra:
                return value
            import hashlib
            h = hashlib.sha256(value.encode())
            for f in extra:
                h.update(f.read_bytes())
            return h.hexdigest()
        co.Wave._input_hash = _input_hash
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

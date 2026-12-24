"""Compare two hashprobe.py outputs.

usage: python hashcmp.py A.json B.json [--exclude-panel-ids]

Prints, per kind (table, wave, btf, fwimp), the keys whose hash differs, out
of the union of keys, and the moved keys by country (by table for btf).
``--exclude-panel-ids`` drops ``panel_ids`` / ``updated_ids`` keys from both
sides, so an output taken with ``--include-panel-ids`` can be compared on the
default denominators.
"""
import collections
import json
import sys

NOT_TABLES = {'panel_ids', 'updated_ids'}


def _drop(d, kind):
    if kind == 'btf':
        return {k: v for k, v in d.items() if k not in NOT_TABLES}
    if kind in ('table', 'wave'):
        return {k: v for k, v in d.items() if k.split('/')[-1] not in NOT_TABLES}
    return d


def main():
    paths = [a for a in sys.argv[1:] if not a.startswith('--')]
    exclude = '--exclude-panel-ids' in sys.argv
    a, b = (json.load(open(p)) for p in paths[:2])
    print('A', a['head'], '| B', b['head'])
    for kind in ('table', 'wave', 'btf', 'fwimp'):
        ak, bk = a[kind], b[kind]
        if exclude:
            ak, bk = _drop(ak, kind), _drop(bk, kind)
        keys = sorted(set(ak) | set(bk))
        moved = [k for k in keys if ak.get(k) != bk.get(k)]
        none_both = sum(1 for k in keys if ak.get(k) is None and bk.get(k) is None)
        errs = sum(1 for k in keys if str(ak.get(k)).startswith('ERR')
                   or str(bk.get(k)).startswith('ERR'))
        by = (collections.Counter(moved) if kind == 'btf'
              else collections.Counter(k.split('/')[0] for k in moved))
        print(f'{kind}: moved {len(moved)} of {len(keys)} (None both sides {none_both}, '
              f'ERR {errs}); by: {dict(by)}')
    print('errors A', a['err'], 'B', b['err'])


if __name__ == '__main__':
    main()

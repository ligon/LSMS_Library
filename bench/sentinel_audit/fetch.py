"""Warm a PRIVATE L1 cache with the blobs a full scan opens (#1983).

    PYTHONPATH="$PWD" LSMS_DATA_DIR="$PRIVATE" python -m bench.sentinel_audit.fetch \
        --out-dir "$PRIVATE/fetch-0" --shard 0/1

The scan itself never fetches: it reads ``data_root()/dvc-cache`` and calls
an absent blob ``unavailable``. This helper fills that cache through the
library's own lock-free reader, ``local_tools._ensure_dvc_pulled`` (sidecar
md5, then one direct GET from the configured remote). It never calls the
``dvc`` CLI, never takes a repository lock and never decodes a file.

Point ``LSMS_DATA_DIR`` at a private root: the shared cache must not be
written by an audit. Members of a tracked DVC directory have no sidecar of
their own, so each is fetched through the same function from a temporary
sidecar that names the member's md5 from the verified directory manifest.
The scan checks every blob against its md5 again before reading it.
"""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time

from lsms_library.local_tools import _DVC_CACHE_DIR, _ensure_dvc_pulled
from lsms_library.paths import countries_root
from lsms_library.source_access import (
    _git_manifest, _refuse_source_links, _sidecar_record, _TABULAR_SUFFIXES, WaveSources,
)

# What scan.py and containers.py open: tabular sources, Lotus sheets, the
# dictionaries of fixed-width files, ZIPs and DVC directories (no suffix).
OPENED = frozenset(_TABULAR_SUFFIXES | {'.wk1', '.dct', '.zip', ''})


def _cached(md5):
    return any(p.is_file() for p in (_DVC_CACHE_DIR / md5[:2] / md5[2:],
                                      _DVC_CACHE_DIR / 'files' / 'md5' / md5[:2] / md5[2:]))


def _pull(path, md5):
    if _cached(md5):
        return 'cached'
    _ensure_dvc_pulled(path)
    return 'fetched' if _cached(md5) else 'unavailable'


def _members(manifest_md5, scratch):
    """Fetch each member blob named by a directory manifest already in L1."""
    rel = Path(manifest_md5[:2]) / manifest_md5[2:]
    for base in (_DVC_CACHE_DIR, _DVC_CACHE_DIR / 'files' / 'md5'):
        if (base / rel).is_file():
            entries = json.loads((base / rel).read_bytes())
            break
    else:
        return Counter()
    counts = Counter()
    for i, item in enumerate(entries):
        md5 = item.get('md5', '') if isinstance(item, dict) else ''
        if len(md5) != 32 or not all(c in '0123456789abcdef' for c in md5):
            counts['member_invalid'] += 1
            continue
        stub = scratch / f'member{i}'
        (scratch / f'member{i}.dvc').write_text(f'outs:\n- md5: {md5}\n  path: member{i}\n')
        counts['member_' + _pull(stub, md5)] += 1
    return counts


def fetch(out_dir, *, shard=(0, 1)):
    root = countries_root()
    manifest = _git_manifest(root)
    if not manifest:
        raise ValueError('Run in a Git checkout containing tracked survey sidecars')
    out_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    totals = Counter()
    selected = [n for n in sorted(manifest)
                if Path(n[:-4]).suffix.lower() in OPENED and len(Path(n[:-4]).parts) >= 2]
    with (out_dir / 'fetch.jsonl').open('x') as log, TemporaryDirectory() as tmp:
        for i, name in enumerate(selected):
            if i % shard[1] != shard[0]:
                continue
            start = time.monotonic()
            record = dict(file=name[:-4])
            try:
                if Path(name[:-4]).suffix:
                    md5, _ = WaveSources._record(root, manifest, name)
                else:  # a DVC directory, as in containers.scan_members
                    _refuse_source_links(root, root / name)
                    md5, _ = _sidecar_record(root / name, manifest[name], directory=True)
                record['status'] = _pull(root / name[:-4], md5)
                if md5.endswith('.dir') and record['status'] != 'unavailable':
                    record['members'] = dict(_members(md5, Path(tmp)))
                    totals.update(record['members'])
            except Exception as error:  # one bad sidecar must not stop the run
                record.update(status='error', error=type(error).__name__)
            record['seconds'] = round(time.monotonic() - start, 3)
            totals[record['status']] += 1
            log.write(json.dumps(record) + '\n')
            log.flush()
    summary = dict(shard=list(shard), selected=len(selected), counts=dict(totals))
    (out_dir / 'summary.json').write_text(json.dumps(summary) + '\n')
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--out-dir', required=True, type=Path, help='New directory')
    parser.add_argument('--shard', default='0/1', metavar='K/N')
    args = parser.parse_args()
    os.umask(0o077)
    k, n = (int(x) for x in args.shard.split('/'))
    print(json.dumps(fetch(args.out_dir, shard=(k, n)), sort_keys=True))


if __name__ == '__main__':
    main()

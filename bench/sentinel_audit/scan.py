"""Run an offline audit of native survey fields, including unmapped columns.

Run from the checkout with python -m bench.sentinel_audit.scan --out-dir NEW.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from contextlib import contextmanager, ExitStack
import hashlib
import json
import os
import re
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
import warnings

from dvc_data.hashfile.hash import fobj_md5

# Importing the library normally may try to unlock credentials. This CLI
# only reads pinned local files, including on a new, unconfigured system.
if __name__ == '__main__':
    os.environ['LSMS_SKIP_AUTH'] = '1'

import lsms_library as ll
from lsms_library.paths import countries_root, data_root
from lsms_library.local_tools import _dct_path_for
from lsms_library.source_access import (
    WaveSources, _git_manifest, _refuse_source_links, _TABULAR_SUFFIXES,
)

from .readers import detected_format, examine, provisional_dat, Unsupported


def _declared_rounds(names):
    """List potential visits per physical folder, including empty ones."""
    folders = defaultdict(list)
    for name in names:
        country = ll.Country(name)
        mapping = country.wave_folder_map
        for wave in country.waves:
            folders[(name, str(mapping.get(wave, wave)))].append(str(wave))
    return folders


def _raw_md5(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, lambda: hashlib.md5(usedforsecurity=False)).hexdigest()


@contextmanager
def _verified(blob_root, checksum, convention, *, record=None):
    """Read only the bytes checked against the sidecar, in a private snapshot."""
    if not re.fullmatch(r'[0-9a-f]{32}(?:\.dir)?', checksum):
        raise Unsupported('invalid_checksum')
    expected = checksum.removesuffix('.dir')
    relative = Path(checksum[:2]) / checksum[2:]
    for rel in (relative, Path('files/md5') / relative):
        candidate = blob_root / rel
        _refuse_source_links(blob_root, candidate)
        if candidate.is_file():
            break
    else:
        raise Unsupported('unavailable')
    with TemporaryDirectory(prefix='lsms-field-audit-') as work:
        snapshot = Path(work) / 'input'
        with candidate.open('rb') as src, snapshot.open('xb') as out:
            shutil.copyfileobj(src, out, length=1024**2)
        # The legacy DOS-to-Unix heuristic can classify a binary file as
        # text. Prefer the exact bytes (as in WaveSources._read_pinned).
        # Only the older convention permits a normalized-text digest.
        raw_md5 = _raw_md5(snapshot)
        if raw_md5 != expected:
            with snapshot.open('rb') as src:
                if convention != 'md5-dos2unix' or fobj_md5(src, name=convention) != expected:
                    raise Unsupported('checksum_mismatch')
        if record is not None:
            # The legacy DVC pin can identify multiple line-ending variants.
            # Deduplicate the actual bytes read (inventory ledger §4).
            record['raw_md5'] = raw_md5
        yield snapshot


def _dat_gap(snapshot, record):
    """Keep tentative text evidence outside all verified field counts."""
    record['status'] = 'no_dictionary'
    try:
        record['dat_probe'] = provisional_dat(snapshot)
    except Unsupported as reason:
        record['dat_probe_gap'] = str(reason)
    except Exception as error:
        record['dat_probe_gap'] = type(error).__name__
    return []


def _inspect(name, manifest, record, root, cache, *, inventory_only):
    checksum, convention = WaveSources._record(root, manifest, name)
    record.update(checksum=checksum, convention=convention)
    if inventory_only:
        record['status'] = 'inventory_only'
        return []
    with ExitStack() as stack:
        snapshot = stack.enter_context(_verified(cache, checksum, convention, record=record))
        dictionary = None
        record['reader_format'] = detected_format(snapshot, record['format'])
        if record['reader_format'] == '.dat':
            path, suffixes = _dct_path_for(name[:-4])
            # Only an actual tracked companion with verified bytes can supply
            # fixed-width boundaries. Never borrow an in-tree dictionary.
            for suffix in suffixes:
                dct = str(path.with_suffix(suffix).as_posix()) + '.dvc'
                if dct not in manifest:
                    continue
                code, algo = WaveSources._record(root, manifest, dct)
                try:
                    verified = {}
                    dictionary = stack.enter_context(_verified(cache, code, algo, record=verified))
                except Unsupported as reason:
                    raise Unsupported('dictionary_' + str(reason)) from reason
                record['dictionary'] = dct[:-4]
                record['dictionary_md5'] = verified['raw_md5']
                break
            if dictionary is None:
                return _dat_gap(snapshot, record)
        fields = examine(snapshot, record['format'], dictionary)
    _field_counts(record, fields)
    return fields


def _field_counts(record, fields):
    rows = max(f['rows'] for f in fields)
    uncached = sum(f.get('uncached_formulas', 0) for f in fields)
    # File counts and survey coverage answer different questions. Preserve
    # evidence from documentation and forms without counting them as waves.
    if not rows:
        status = 'metadata_only'
    elif uncached:
        status = 'uncached_formulas'
        record['uncached_formulas'] = uncached
    elif record.get('documentation') or 'documentation' in (
            p.casefold() for p in Path(record['file']).parts):
        status = 'documentation'
    elif rows == 1 and (fields[0].get('possible_dat_header') or record['reader_format'] in {
            '.csv', '.txt', '.tab', '.tsv', '.xlsx', '.xls', '.wk1'}):
        status = 'single_unverified_row'
    else:
        status = 'examined'
    gaps = sum(bool(f.get('label_set_unavailable')) for f in fields)
    if gaps:
        record['label_sets_unavailable'] = gaps
    if 'dat_realigned_rows' in fields[0]:
        record['dat_realigned_rows'] = fields[0]['dat_realigned_rows']
    record.update(status=status, fields=len(fields),
                  signals=sum(bool(f['signals']) for f in fields))


def _evidence(field):
    """Assign one review category per field. None of these is a recode."""
    signals = tuple(field['signals'])
    if any(s.startswith(('tag:', 'declared:', 'stata:')) for s in signals):
        return 'format_missing'
    if any(s.startswith('label:') for s in signals):
        return 'label'
    if any(s.startswith('text:') and s != 'text:blank' for s in signals):
        return 'text'
    if any(s.startswith('code:') and '9999' in s.replace('.', '') for s in signals):
        return 'long_nines'
    if signals:
        return 'other_screen'
    return 'no_signal'


def _line(file, record):
    file.write(json.dumps(record, ensure_ascii=False, allow_nan=False) + '\n')


def _index(manifest, selected):
    for name in sorted(manifest):
        p = Path(name[:-4])
        if len(p.parts) < 2 or (selected and p.parts[0] not in selected):
            continue
        country, folder = p.parts[:2]
        yield name, dict(country=country, folder=folder, file=p.as_posix(),
                         format=p.suffix.lower(), fields=0, signals=0)


def scan(root, cache, out_dir, *, countries=(), inventory_only=False, containers=False):
    """Write an inventory for every selected Git sidecar and declared wave.

    The field file is joined to files by file path. The coverage file counts
    potential inputs by physical source folder, not households per visit.
    """
    if inventory_only and containers:
        raise ValueError('A container listing requires reading the container bytes')
    manifest = _git_manifest(root)
    if not manifest:
        raise ValueError('Run in a Git checkout containing tracked survey sidecars')
    registered = set(ll.countries())
    selected = set(countries)
    if selected - registered:
        raise ValueError('Unknown countries: ' + ', '.join(sorted(selected - registered)))
    rounds = _declared_rounds(sorted(selected or registered))
    coverage = {k: Counter() for k in rounds}
    out_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    total = Counter()
    evidence = Counter()
    with (out_dir / 'files.jsonl').open('x') as files, (out_dir / 'fields.jsonl').open('x') as cols:
        for name, record in _index(manifest, selected):
            key = record['country'], record['folder']
            record['rounds'] = rounds.get(key, [])
            ext = record['format']
            if ext not in _TABULAR_SUFFIXES and ext != '.wk1':
                record['status'] = 'dictionary' if ext == '.dct' else 'outside_reader_formats'
            else:
                try:
                    fields = _inspect(name, manifest, record, root, cache,
                                      inventory_only=inventory_only)
                except Unsupported as gap:
                    record['status'] = str(gap)
                except Exception as error:
                    # A single bad source must not abort the census. Exception
                    # messages can contain free text, paths or respondent IDs.
                    record['status'] = 'error'
                    record['error'] = type(error).__name__
                else:
                    for field in fields:
                        category = _evidence(field)
                        evidence[category] += 1
                        _line(cols, {'file': record['file'], 'evidence': category, **field})
                line = coverage.setdefault(key, Counter())
                line[record['status']] += 1
                line['fields'] += record['fields']
                line['signals'] += record['signals']
                line['tabular'] += 1
            total[record['status']] += 1
            total['fields'] += record['fields']
            total['signals'] += record['signals']
            _line(files, record)
    with (out_dir / 'coverage.jsonl').open('x') as stream:
        for key, counts in sorted(coverage.items()):
            _line(stream, dict(country=key[0], folder=key[1], rounds=rounds.get(key, []),
                               no_files_examined=not counts['examined'], counts=dict(counts)))
    # Write this last. Its absence means the inventory did not finish.
    missing = sum(not counts['examined'] for k, counts in coverage.items() if k in rounds)
    summary = dict(counts=dict(total), evidence=dict(evidence), registered_folders=len(rounds),
                   registered_folders_unexamined=missing, inventory_only=inventory_only)
    if containers:
        from .containers import scan_members
        summary['containers'] = scan_members(root, cache, out_dir, manifest)
    with (out_dir / 'summary.json').open('x') as stream:
        _line(stream, summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out-dir', required=True, type=Path, help='New private directory')
    parser.add_argument('--countries', nargs='+', default=(), help='Default is the whole checkout')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--inventory-only', action='store_true', help='Never open data blobs')
    mode.add_argument('--containers', action='store_true',
                      help='Also inspect ZIPs and the contents of DVC directories')
    args = parser.parse_args()
    os.umask(0o077)
    with warnings.catch_warnings():
        # An unattended reader can warn with the literal contents of a cell.
        warnings.simplefilter('ignore')
        result = scan(countries_root(), data_root() / 'dvc-cache', args.out_dir,
                      countries=args.countries, inventory_only=args.inventory_only,
                      containers=args.containers)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()

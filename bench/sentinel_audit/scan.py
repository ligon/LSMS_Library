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


def _write_field(cols, labels, file, field, values=None):
    """One field record. Optional label text and value statistics go to their
    own private files; neither ever reaches ``fields.jsonl``."""
    private = field.pop('label_text', None)
    stats = field.pop('value_stats', None)
    category = _evidence(field)
    _line(cols, {'file': file, 'evidence': category, **field})
    where = {k: field[k] for k in ('part', 'position', 'variable', 'storage')}
    if private and labels is not None:
        for item in private.values():
            _line(labels, dict(file=file, **where, **item))
    if stats and values is not None:
        from .signals import final_value_stats
        _line(values, dict(file=file, **where, **final_value_stats(stats)))
    return category


def _index(manifest, selected):
    for name in sorted(manifest):
        p = Path(name[:-4])
        if len(p.parts) < 2 or (selected and p.parts[0] not in selected):
            continue
        country, folder = p.parts[:2]
        yield name, dict(country=country, folder=folder, file=p.as_posix(),
                         format=p.suffix.lower(), fields=0, signals=0)


def scan(root, cache, out_dir, *, countries=(), inventory_only=False, containers=False,
         shard=None, label_text=False, value_stats=False):
    """Write an inventory for every selected Git sidecar and declared wave.

    The field file is joined to files by file path. The coverage file counts
    potential inputs by physical source folder, not households per visit.
    ``shard=(k, n)`` keeps every n-th selected sidecar from the k-th; merge()
    combines the n parts into the output of one unsharded run.
    ``label_text`` also writes ``labels.jsonl``: the value-label text of
    screened codes and of labels with a hint (private, #1983 tier A).
    ``value_stats`` also writes ``values.jsonl``: each numeric field's
    maximum, minimum, sum and top mass points (private, #1983 phase 2c).
    Container members get no value statistics.
    """
    if inventory_only and containers:
        raise ValueError('A container listing requires reading the container bytes')
    if shard is not None and containers:
        raise ValueError('Run the containers once, in merge(), after all shards')
    if shard is not None and not 0 <= shard[0] < shard[1]:
        raise ValueError('A shard is (k, n) with 0 <= k < n')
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
    with ExitStack() as stack:
        files = stack.enter_context((out_dir / 'files.jsonl').open('x'))
        cols = stack.enter_context((out_dir / 'fields.jsonl').open('x'))
        labels = (stack.enter_context((out_dir / 'labels.jsonl').open('x'))
                  if label_text else None)
        values = (stack.enter_context((out_dir / 'values.jsonl').open('x'))
                  if value_stats else None)
        for i, (name, record) in enumerate(_index(manifest, selected)):
            if shard is not None and i % shard[1] != shard[0]:
                continue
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
                        evidence[_write_field(cols, labels, record['file'], field,
                                              values)] += 1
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
    if shard is not None:
        summary.update(shard=list(shard), countries=sorted(selected), label_text=label_text,
                       value_stats=value_stats)
    if containers:
        from .containers import scan_members
        summary['containers'] = scan_members(root, cache, out_dir, manifest,
                                             label_text=label_text)
    with (out_dir / 'summary.json').open('x') as stream:
        _line(stream, summary)
    return summary


def merge(root, cache, parts, out_dir, *, containers=False):
    """Combine the complete shards of one run, in unsharded file order.

    Every shard must have finished (its summary.json is written last) and
    the shards must be 0..n-1 of the same n, countries and options. The
    containers, which deduplicate against every ordinary file, run here.
    """
    summaries = []
    for part in parts:
        with (part / 'summary.json').open() as stream:
            summaries.append(json.loads(stream.read()))
    shape = {(tuple(x['countries']), x['shard'][1], x['inventory_only'], x['label_text'],
              x.get('value_stats', False))
             for x in summaries if 'shard' in x}
    if (len(shape) != 1 or len(summaries) != len(parts)
            or sorted(x['shard'][0] for x in summaries) != list(range(len(parts)))
            or next(iter(shape))[1] != len(parts)):
        raise ValueError('Merge needs every shard 0..n-1 of one run, each complete')
    countries, _, inventory_only, label_text, value_stats = next(iter(shape))
    private = {'labels': label_text, 'values': value_stats}
    if inventory_only and containers:
        raise ValueError('A container listing requires reading the container bytes')
    manifest = _git_manifest(root)
    rounds = _declared_rounds(sorted(countries or ll.countries()))
    out_dir.mkdir(mode=0o700, parents=True, exist_ok=False)
    order = {}
    grouped = {name: defaultdict(list) for name in ('fields', 'labels', 'values')}
    coverage = {}
    for part in parts:
        with (part / 'files.jsonl').open() as stream:
            for line in stream:
                order[json.loads(line)['file']] = line
        for name, rows in grouped.items():
            if not private.get(name, True):
                continue
            with (part / f'{name}.jsonl').open() as stream:
                for line in stream:
                    rows[json.loads(line)['file']].append(line)
        with (part / 'coverage.jsonl').open() as stream:
            for line in stream:
                item = json.loads(line)
                key = item['country'], item['folder']
                coverage.setdefault(key, Counter()).update(item['counts'])
    # The unsharded run visits sidecars in sorted order (file + '.dvc').
    ordered = sorted(order, key=lambda f: f + '.dvc')
    for name, rows in [('files', None), *grouped.items()]:
        if not private.get(name, True):
            continue
        with (out_dir / f'{name}.jsonl').open('x') as stream:
            for file in ordered:
                stream.writelines([order[file]] if rows is None else rows.get(file, ()))
    with (out_dir / 'coverage.jsonl').open('x') as stream:
        for key, counts in sorted(coverage.items()):
            _line(stream, dict(country=key[0], folder=key[1], rounds=rounds.get(key, []),
                               no_files_examined=not counts['examined'], counts=dict(counts)))
    total, evidence = Counter(), Counter()
    for x in summaries:
        total.update(x['counts'])
        evidence.update(x['evidence'])
    missing = sum(not counts['examined'] for k, counts in coverage.items() if k in rounds)
    summary = dict(counts=dict(total), evidence=dict(evidence), registered_folders=len(rounds),
                   registered_folders_unexamined=missing, inventory_only=inventory_only)
    if containers:
        from .containers import scan_members
        summary['containers'] = scan_members(root, cache, out_dir, manifest,
                                             label_text=label_text)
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
    parser.add_argument('--label-text', action='store_true',
                        help='Also write private labels.jsonl (value-label text, #1983)')
    parser.add_argument('--value-stats', action='store_true',
                        help='Also write private values.jsonl (per-field max, sum, mass points, #1983)')
    parser.add_argument('--shard', metavar='K/N',
                        help='Every N-th sidecar from the K-th (0-based); see --merge')
    parser.add_argument('--merge', nargs='+', type=Path, metavar='SHARD_DIR',
                        help='Combine complete shards into --out-dir (with --containers)')
    args = parser.parse_args()
    os.umask(0o077)
    if args.label_text:
        from . import signals
        signals.LABEL_TEXT = True
    if args.value_stats:
        from . import signals
        signals.VALUE_STATS = True
    with warnings.catch_warnings():
        # An unattended reader can warn with the literal contents of a cell.
        warnings.simplefilter('ignore')
        if args.merge:
            if args.shard or args.countries or args.inventory_only:
                parser.error('--merge takes its countries and options from the shards')
            with (args.merge[0] / 'summary.json').open() as stream:
                first = json.loads(stream.read())
                from . import signals
                signals.LABEL_TEXT = bool(first.get('label_text'))
                signals.VALUE_STATS = bool(first.get('value_stats'))
            result = merge(countries_root(), data_root() / 'dvc-cache', args.merge,
                           args.out_dir, containers=args.containers)
        else:
            shard = None
            if args.shard:
                k, n = (int(x) for x in args.shard.split('/'))
                shard = (k, n)
            result = scan(countries_root(), data_root() / 'dvc-cache', args.out_dir,
                          countries=args.countries, inventory_only=args.inventory_only,
                          containers=args.containers, shard=shard, label_text=args.label_text,
                          value_stats=args.value_stats)
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()

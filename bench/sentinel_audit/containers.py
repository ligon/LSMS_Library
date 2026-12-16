"""Additional fields from verified local DVC directories and ZIP members.

Nothing is extracted by name. Member ordinals are one-based and refer to
the original manifest or central directory order, including folder entries.
"""
from __future__ import annotations

from collections import Counter
from contextlib import contextmanager, ExitStack
import json
from pathlib import Path, PurePosixPath
import re
import stat
from tempfile import TemporaryDirectory
import zipfile

from lsms_library.source_access import (
    _refuse_source_links, _sidecar_record, _TABULAR_SUFFIXES, WaveSources,
)

from .readers import detected_format, examine, Unsupported
from .scan import _evidence, _field_counts, _line, _raw_md5, _verified


def _suffix(name):
    ext = PurePosixPath(name).suffix.lower()
    return ext if re.fullmatch(r'\.[a-z0-9]{1,8}', ext) else 'other'


class _Budget:
    """One allowance across the nested ZIPs inside one outer source."""

    def __init__(self):
        self.entries = 5000
        self.remaining = 2 * 1024**3

    @contextmanager
    def copy(self, book, info):
        if (not 0 <= info.file_size <= min(256 * 1024**2, self.remaining)
                or info.file_size > 1000 * max(1, info.compress_size)):
            raise Unsupported('archive_budget')
        if (info.flag_bits & 1 or stat.S_ISLNK(info.external_attr >> 16)
                or info.compress_type not in {zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED}):
            raise Unsupported('unsupported_member')
        self.remaining -= info.file_size
        with TemporaryDirectory(prefix='lsms-member-') as tmp:
            dest = Path(tmp) / 'input'
            with book.open(info) as stream, dest.open('xb') as output:
                left = info.file_size
                while left:
                    block = stream.read(min(left, 1024**2))
                    if not block:
                        raise Unsupported('short_member')
                    output.write(block)
                    left -= len(block)
                if stream.read(1):
                    raise Unsupported('long_member')
            yield dest


def _directory(path):
    if path.stat().st_size > 16 * 1024**2:
        raise Unsupported('manifest_budget')
    entries = json.loads(path.read_bytes())
    if (not isinstance(entries, list) or len(entries) > 100_000
            or any(not isinstance(x, dict)
                   or not isinstance(x.get('relpath'), str)
                   or not isinstance(x.get('md5'), str)
                   or not re.fullmatch(r'[0-9a-f]{32}', x['md5']) for x in entries)):
        raise Unsupported('invalid_directory')
    return [(i, x['relpath'], x['md5']) for i, x in enumerate(entries, 1)]


def _error(record, error):
    if isinstance(error, Unsupported):
        record['status'] = str(error)
    else:
        # Reader messages can include responses, labels and member names.
        record.update(status='error', error=type(error).__name__)


def _companion(name):
    return name.replace('\\', '/').casefold().rsplit('.', 1)[0]


def _identity(record):
    # DAT interpretations can change when only the dictionary changes.
    return record['raw_md5'], record.get('dictionary_md5')


class _Report:
    def __init__(self, files, fields):
        self.files, self.fields = files, fields
        self.counts, self.evidence = Counter(), Counter()
        self.examined = {}
        self.archives = {}

    def record(self, record, fields=()):
        self.counts[record['status']] += 1
        self.counts['fields'] += len(fields)
        self.counts['signals'] += record.get('signals', 0)
        _line(self.files, record)
        for field in fields:
            category = _evidence(field)
            self.evidence[category] += 1
            _line(self.fields, dict(file=record['file'], evidence=category, **field))

    def archive(self, src, record, budget, depth):
        h = record['raw_md5']
        if depth > 4:
            raise Unsupported('nesting_limit')
        if h in self.archives:
            record.update(status='duplicate_container', duplicate_of=self.archives[h])
            return
        if src.stat().st_size > 256 * 1024**2:
            raise Unsupported('archive_budget')
        with zipfile.ZipFile(src) as book:
            infos = book.infolist()
            budget.entries -= len(infos)
            if budget.entries < 0:
                raise Unsupported('archive_budget')
            entries = [(i, x.filename, x) for i, x in enumerate(infos, 1) if not x.is_dir()]
            self.contents(record, entries, lambda x: budget.copy(book, x), budget, depth)
        record.update(status='container', members=len(entries))
        self.archives[h] = record['file']

    def contents(self, parent, entries, opener, budget, depth):
        dictionaries = {}
        for _, name, handle in entries:
            if _suffix(name) == '.dct':
                dictionaries.setdefault(_companion(name), []).append(handle)
        for ordinal, name, handle in entries:
            ext = _suffix(name)
            record = dict(file=f"{parent['file']}!{ordinal}", country=parent['country'],
                          folder=parent['folder'], rounds=parent['rounds'], format=ext)
            if parent.get('documentation') or 'documentation' in PurePosixPath(name.lower()).parts:
                record['documentation'] = True
            fields = []
            if ext == '.dct':
                record['status'] = 'dictionary'
            elif ext not in _TABULAR_SUFFIXES | {'.zip', '.asc', '.sd2', 'other', '.wk1'}:
                record['status'] = 'outside_reader_formats'
            else:
                try:
                    companion = dictionaries.get(_companion(name), []) if ext == '.dat' else []
                    with opener(handle) as src:
                        fields = self.member(src, record, companion, opener, budget, depth)
                except Exception as error:
                    _error(record, error)
            self.record(record, fields)

    def member(self, src, record, companions, opener, budget, depth):
        h = _raw_md5(src)
        record.update(checksum=h, raw_md5=h)
        ext = record['format']
        if ext == '.zip':
            self.archive(src, record, budget, depth + 1)
            return []
        kind = detected_format(src, ext)
        if kind in {'.asc', 'other'}:
            kind = '.txt'
        record['reader_format'] = kind
        with ExitStack() as stack:
            dictionary = None
            if kind == '.dat':
                if not companions:
                    raise Unsupported('no_dictionary')
                if len(companions) != 1:
                    raise Unsupported('ambiguous_dictionary')
                dictionary = stack.enter_context(opener(companions[0]))
                record['dictionary_md5'] = _raw_md5(dictionary)
            key = _identity(record)
            if key in self.examined:
                record.update(status='duplicate_payload', duplicate_of=self.examined[key])
                return []
            fields = examine(src, kind, dictionary)
        _field_counts(record, fields)
        if record['status'] == 'examined':
            self.examined[key] = record['file']
        return fields


def scan_members(root, cache, out_dir, manifest):
    """Count additional payloads separately from ordinary physical sidecars."""
    with ((out_dir / 'members.jsonl').open('x') as files,
          (out_dir / 'member_fields.jsonl').open('x') as fields,
          (out_dir / 'files.jsonl').open() as flat):
        report = _Report(files, fields)
        sources = []
        for line in flat:
            info = json.loads(line)
            if info['status'] == 'examined':
                report.examined[_identity(info)] = info['file']
            if info['format'] in {'.zip', ''}:
                sources.append(info)
        for item in sources:
            name = item['file'] + '.dvc'
            sidecar = root / name
            try:
                budget = _Budget()
                directory = item['format'] == ''
                if directory:
                    _refuse_source_links(root, sidecar)
                    if not sidecar.is_file():
                        raise Unsupported('missing_sidecar')
                    h, mode = _sidecar_record(sidecar, manifest[name], directory=True)
                else:
                    h, mode = WaveSources._record(root, manifest, name)
                item['checksum'] = h
                item['documentation'] = 'documentation' in PurePosixPath(name.lower()).parts
                with _verified(cache, h, mode, record=item) as src:
                    if directory:
                        members = _directory(src)
                        report.contents(item, members, lambda code: _verified(cache, code, mode),
                                        budget, 0)
                        item.update(status='directory', members=len(members))
                    else:
                        report.archive(src, item, budget, 1)
            except Exception as error:
                _error(item, error)
            report.record(item)
        return dict(counts=dict(report.counts), evidence=dict(report.evidence))

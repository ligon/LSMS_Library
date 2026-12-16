"""Decode only verified local blobs. No access to the DVC remote or survey sites."""
from __future__ import annotations

from collections import Counter
from pathlib import Path
import csv

import pandas as pd
import pyreadstat

from lsms_library import local_tools as lt
from .signals import profile


class Unsupported(ValueError):
    """An explicit coverage gap rather than a successful empty read."""


def _readstat(path, ext, *, legacy_encoding):
    """Preserve SPSS user missings and Stata extended missing tags."""
    fn = pyreadstat.read_dta if ext == '.dta' else pyreadstat.read_sav
    options = dict(user_missing=True, disable_datetime_conversion=True,
                   apply_value_formats=False)
    with path.open('rb') as src:
        head = src.read(128)
    release = lt._stata_release(head) if ext == '.dta' else None
    if ext == '.dta' and release is None:
        raise Unsupported('not_stata')
    # Old Stata dictionaries predate Unicode. Try their native 8-bit
    # encoding when conversion fails, without applying any value labels.
    if legacy_encoding or (release and release < 118):
        options['encoding'] = 'latin1'
    _, meta = fn(path, metadataonly=True, **options)
    n = meta.number_rows
    ncols = meta.number_columns
    if not ncols:
        raise Unsupported('no_columns')
    if n is None or n <= 0:
        frame, meta = fn(path, **options)
        yield 0, frame, meta, release
        return
    # Use a bounded number of cells, even on a wide file. ReadStat seeks
    # directly to the requested Stata rows and returns the native metadata.
    step = max(1, 5_000_000 // ncols)
    for start in range(0, n, step):
        frame, chunk = fn(path, row_offset=start, row_limit=min(step, n-start), **options)
        if len(frame) != min(step, n-start) or frame.shape[1] != ncols:
            raise Unsupported('incomplete_read')
        yield 0, frame, chunk, release


def _stata_long_strings(path):
    """Recover legacy strL bytes in old questionnaire text inside Stata 118.

    Both ReadStat and pandas can fail on one non-UTF-8 strL, even when
    the variable dictionary uses UTF-8. Read the dictionary separately.
    Keep system missings and tags distinct. This reader never rewrites
    the snapshot, and errors still leave an explicit gap in the census.
    """
    from pandas.io.stata import StataMissingValue, StataReader

    class LegacyLongStrings(StataReader):
        def _read_strls(self):
            original = self._encoding
            try:
                self._encoding = 'latin-1'
                super()._read_strls()
            finally:
                self._encoding = original

    with path.open('rb') as src:
        release = lt._stata_release(src.read(128))
    if release not in (118, 119):
        raise Unsupported('unsupported_string_encoding')
    _, meta = pyreadstat.read_dta(
        path, metadataonly=True, user_missing=True,
        disable_datetime_conversion=True, apply_value_formats=False)
    with LegacyLongStrings(
        path, convert_dates=False, convert_missing=True,
        preserve_dtypes=True, convert_categoricals=False,
    ) as reader:
        count = 0
        step = max(1, 5_000_000 // max(1, meta.number_columns))
        while count < meta.number_rows:
            frame = reader.read(nrows=min(step, meta.number_rows - count))
            if frame.columns.tolist() != meta.column_names or not len(frame):
                raise Unsupported('incomplete_read')
            for name, dtype in frame.dtypes.items():
                if dtype != object:
                    continue
                if meta.readstat_variable_types[name] in ('string', 'string_ref'):
                    continue
                tags = set()

                def decode(value):
                    if not isinstance(value, StataMissingValue):
                        return value
                    if value.string == '.':
                        return float('nan')
                    tags.add(value.string[1:])
                    return value.string[1:]

                frame[name] = frame[name].map(decode)
                if tags:
                    meta.missing_user_values[name] = sorted(tags)
            count += len(frame)
            yield 0, frame, meta, release
        if count != meta.number_rows:
            raise Unsupported('incomplete_read')


def _delimited(path, ext):
    """Treat nonempty strings as data, including the spellings NA and NULL."""
    with path.open('rb') as stream:
        sample = stream.read(65536)
    if b'\0' in sample:
        raise Unsupported('binary_delimited')
    try:
        text = sample.decode('utf-8-sig')
        encoding = 'utf-8-sig'
    except UnicodeDecodeError:
        text = sample.decode('latin-1')
        encoding = 'latin-1'
    try:
        sep = csv.Sniffer().sniff(text, delimiters=',;\t|').delimiter
    except csv.Error:
        sep = '\t' if ext in {'.tab', '.tsv'} else ','
    frames = pd.read_csv(path, encoding=encoding, sep=sep, na_filter=False,
                         dtype=object, header=None, chunksize=50_000)
    names = None
    with frames:
        for frame in frames:
            if frame.shape[1] <= 1:
                raise Unsupported('unknown_delimiter')
            if names is None:
                first = frame.iloc[0].astype(str)
                if first.str.fullmatch(r'[^\W\d][\w. -]{0,79}').all() and first.is_unique:
                    names = first.tolist()
                    frame = frame.iloc[1:]
                else:
                    # No reliable header. Use positions and include the
                    # first row. Do not report cell text as a variable name.
                    names = [None for _ in frame.columns]
            if names[0] is not None:
                frame.columns = names
            yield 0, frame, None, None


def _chunks(path, ext, dictionary, *, legacy_encoding):
    if ext in {'.sav', '.zsav', '.dta'}:
        yield from _readstat(path, ext, legacy_encoding=legacy_encoding)
    elif ext in {'.csv', '.tab', '.tsv', '.txt'}:
        yield from _delimited(path, ext)
    elif ext == '.dat':
        if dictionary is None:
            raise Unsupported('no_dictionary')
        layout = lt._parse_dct(dictionary.read_bytes().decode('latin-1'))
        if layout is None:
            raise Unsupported('unsupported_dictionary')
        frame = lt._read_dat_with_dct(path.read_bytes(), *layout, fn=path)
        yield 0, frame, None, None
    elif ext == '.ssp':
        yield 0, lt._read_sas_xport(str(path), path, None), None, None
    elif ext in {'.xlsx', '.xls'}:
        with pd.ExcelFile(path) as book:
            for i in range(len(book.sheet_names)):
                # Some workbooks are forms. Do not assume the first row
                # names a variable, and never output worksheet or cell text.
                frame = book.parse(sheet_name=i, header=None, na_filter=False)
                if frame.shape[1]:
                    yield i, frame, None, None
    elif ext in {'.parquet', '.feather'}:
        if ext == '.parquet':
            # Include any physical index fields as columns too.
            import pyarrow.parquet as pq
            frame = pq.read_table(path).to_pandas(ignore_metadata=True)
        else:
            frame = pd.read_feather(path)
        yield 0, frame, None, None
    else:
        raise Unsupported('unsupported_format')


def examine(path: Path, ext: str, dictionary: Path | None = None):
    """Return all fields or fail the entire file. A partial read is a gap."""
    try:
        return _inspect_chunks(_chunks(path, ext, dictionary, legacy_encoding=False))
    except (UnicodeDecodeError, pyreadstat.ReadstatError):
        if ext not in {'.sav', '.zsav', '.dta'}:
            raise
        # Some Stata 118 files contain 8-bit text (e.g. Mali 2017–18).
        # Retry the entire file to avoid a mix of encodings across chunks,
        # mark every column, and leave any further failure visible.
        encoding = 'latin1'
        try:
            result = _inspect_chunks(_chunks(path, ext, dictionary, legacy_encoding=True))
        except UnicodeDecodeError:
            if ext != '.dta':
                raise
            result = _inspect_chunks(_stata_long_strings(path))
            encoding = 'latin1-strL'
        for entry in result:
            entry['encoding_retry'] = encoding
        return result


def _inspect_chunks(chunks):
    totals = {}
    for sheet, frame, meta, release in chunks:
        for pos, name in enumerate(frame.columns):
            key = (sheet, pos)
            entry = profile(frame.iloc[:, pos], meta, release=release)
            entry.update(part=sheet + 1, position=pos + 1,
                         variable=str(name) if isinstance(name, str) else None)
            if key not in totals:
                totals[key] = entry
                continue
            previous = totals[key]
            if entry['variable'] != previous['variable']:
                raise Unsupported('unstable_schema')
            for metric in ('rows', 'numeric', 'zeros', 'negative', 'nulls'):
                previous[metric] += entry[metric]
            previous['signals'] = dict(Counter(previous['signals']) + Counter(entry['signals']))
    if not totals:
        raise Unsupported('no_columns')
    return list(totals.values())

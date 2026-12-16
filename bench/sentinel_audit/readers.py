"""Decode only verified local blobs. No access to the DVC remote or survey sites."""
from __future__ import annotations

from collections import Counter
from contextlib import ExitStack
from itertools import islice
from pathlib import Path
import csv
import io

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


def _records(stream, sep, *, columns=None, skip_header=False):
    """Validate *every* width and byte, including the start of new chunks."""
    rows = []
    width = None if columns is None else len(columns)
    for row in csv.reader(stream, delimiter=sep, strict=True):
        if not row:
            continue
        if any('\0' in value for value in row):
            raise Unsupported('binary_delimited')
        if width is None:
            width = len(row)
        if len(row) != width:
            raise Unsupported('inconsistent_width')
        if width <= 1 and columns is None:
            raise Unsupported('unknown_delimiter')
        if skip_header:
            skip_header = False
            continue
        rows.append(row)
        if len(rows) >= min(50_000, max(1, 2_000_000 // width)):
            yield 0, pd.DataFrame(rows, columns=columns, dtype=object), None, None
            rows = []
    if rows:
        yield 0, pd.DataFrame(rows, columns=columns, dtype=object), None, None


def _separator(path, encoding, ext):
    """A consistent sample can fit two layouts. Don't guess which is right."""
    if ext in {'.tsv', '.tab'}:
        return '\t'
    options = []
    with path.open('r', encoding=encoding, newline='') as stream:
        for sep in ',;\t|':
            stream.seek(0)
            reader = csv.reader(stream, delimiter=sep, strict=True)
            try:
                widths = {len(row) for row in islice(reader, 100) if row}
            except csv.Error:
                continue
            if len(widths) == 1 and next(iter(widths)) > 1:
                options.append(sep)
    if len(options) > 1:
        raise Unsupported('ambiguous_delimiter')
    if not options:
        raise Unsupported('unknown_delimiter')
    return options[0]


def _delimited(path, ext, *, legacy_encoding):
    """No verified dictionary. Treat even a header-like first line as data."""
    encoding = 'latin-1' if legacy_encoding else 'utf-8-sig'
    sep = _separator(path, encoding, ext)
    with path.open('r', encoding=encoding, newline='') as stream:
        yield from _records(stream, sep)


def _dictionary_chunks(path, names, colspecs):
    """Use the library's layout detector. Preserve literal '.', NA, and codes."""
    data = path.read_bytes()
    try:
        text = data.decode('utf-8-sig')
    except UnicodeDecodeError:
        text = data.decode('latin-1')
    if '\0' in text:
        raise Unsupported('binary_dictionary_data')
    lines = [line for line in io.StringIO(text, newline=None) if line.strip()]
    clean = [line.rstrip('\r\n') for line in lines]
    layout = lt._detect_dat_layout(clean, names, colspecs)
    if layout == 'fixed':
        if len(names) > 1 and all(line.count(',') == len(names) - 1 for line in clean):
            raise Unsupported('ambiguous_layout')
        # The detector has checked widths and whitespace gaps across ALL
        # records. Extract only the declared positions without type inference.
        step = max(1, 2_000_000 // len(names))
        for start in range(0, len(lines), step):
            values = ([row[a:b].strip() for a, b in colspecs]
                      for row in clean[start:start + step])
            yield 0, pd.DataFrame(values, columns=names, dtype=object), None, None
    elif layout in {'csv-header', 'csv-noheader'}:
        yield from _records(lines, ',', columns=names, skip_header=layout == 'csv-header')
    else:
        raise Unsupported('unsupported_layout')


def _workbook(path):
    """Include a physical column even when its only cells are formulas.

    Inspect cached values without evaluating formulas or following links.
    A formula without a cached result is an explicit gap on that field.
    """
    from openpyxl import load_workbook

    with path.open('rb') as raw, path.open('rb') as cached:
        with ExitStack() as stack:
            def book(file, values):
                result = load_workbook(file, read_only=True, data_only=values, keep_links=False)
                stack.callback(result.close)
                return result

            source = book(raw, False)
            values = book(cached, True)
            for sheet, (src, val) in enumerate(zip(source.worksheets, values.worksheets, strict=True)):
                src.reset_dimensions()
                val.reset_dimensions()
                rows = []
                formulas, uncached = Counter(), Counter()
                for row, answers in zip(src.rows, val.values, strict=True):
                    for col, (cell, answer) in enumerate(zip(row, answers, strict=True)):
                        if cell.data_type == 'f':
                            formulas[col] += 1
                            if answer is None:
                                uncached[col] += 1
                    rows.append(answers)
                if rows:
                    frame = pd.DataFrame(rows, dtype=object)
                    frame.attrs.update(formulas=formulas, uncached=uncached)
                    yield sheet, frame, None, None


def _chunks(path, ext, dictionary, *, legacy_encoding):
    if ext in {'.sav', '.zsav', '.dta'}:
        yield from _readstat(path, ext, legacy_encoding=legacy_encoding)
    elif ext in {'.csv', '.tab', '.tsv', '.txt'}:
        yield from _delimited(path, ext, legacy_encoding=legacy_encoding)
    elif ext == '.dat':
        if dictionary is None:
            raise Unsupported('no_dictionary')
        layout = lt._parse_dct(dictionary.read_bytes().decode('latin-1'))
        if layout is None:
            raise Unsupported('unsupported_dictionary')
        yield from _dictionary_chunks(path, *layout)
    elif ext == '.ssp':
        yield 0, lt._read_sas_xport(str(path), path, None), None, None
    elif ext == '.xlsx':
        yield from _workbook(path)
    elif ext == '.xls':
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
            from pyarrow import feather
            frame = feather.read_table(path).to_pandas(ignore_metadata=True)
        yield 0, frame, None, None
    else:
        raise Unsupported('unsupported_format')


def examine(path: Path, ext: str, dictionary: Path | None = None):
    """Return all fields or fail the entire file. A partial read is a gap."""
    try:
        return _inspect_chunks(_chunks(path, ext, dictionary, legacy_encoding=False))
    except (UnicodeDecodeError, pyreadstat.ReadstatError):
        if ext not in {'.sav', '.zsav', '.dta', '.csv', '.tab', '.tsv', '.txt'}:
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
            if frame.attrs.get('formulas', {}).get(pos):
                entry['formula_cells'] = frame.attrs['formulas'][pos]
                entry['uncached_formulas'] = frame.attrs['uncached'][pos]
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

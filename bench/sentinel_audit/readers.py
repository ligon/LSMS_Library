"""Decode only verified local blobs. No access to the DVC remote or survey sites."""
from __future__ import annotations

from collections import Counter
from contextlib import ExitStack
from itertools import combinations_with_replacement, islice
from pathlib import Path
from types import SimpleNamespace
import csv
import io
import re
import struct

import numpy as np
import pandas as pd
import pyreadstat

from lsms_library import local_tools as lt
from .signals import _as_number, _hint, _OTHER_BLANKS, profile


_LEGACY_CHUNK_CELLS = 2_000_000
_READSTAT_CHUNK_CELLS = 5_000_000


class Unsupported(ValueError):
    """An explicit coverage gap rather than a successful empty read."""


def detected_format(path, ext):
    """Dataverse .tab labels can describe binary Stata and SPSS exports."""
    with path.open('rb') as src:
        head = src.read(128)
    if lt._is_stata_dta(head):
        return '.dta'
    if lt._is_spss(head, path):
        return '.sav'
    if lt._is_sas_xport(head):
        return '.ssp'
    return ext


def _readstat(path, ext, *, legacy_encoding):
    """Preserve SPSS user missings and Stata extended missing tags."""
    fn = pyreadstat.read_dta if ext == '.dta' else pyreadstat.read_sav
    options = dict(user_missing=True, disable_datetime_conversion=True,
                   apply_value_formats=False)
    with path.open('rb') as src:
        head = src.read(128)
    release = lt._stata_release(head) if ext == '.dta' else None
    if ext == '.dta' and (release is None or not lt._is_stata_dta(head)):
        raise Unsupported('not_stata')
    if release in (104, 105, 108):
        # ReadStat can succeed on Stata 108 yet leave every value-label
        # assignment unresolved. Use the reader checked on the old records.
        yield from _legacy_stata(path, release)
        return
    # Old Stata dictionaries predate Unicode. Try their native 8-bit
    # encoding when conversion fails, without applying any value labels.
    if legacy_encoding or (release and release < 118):
        options['encoding'] = 'latin1'
    _, meta = fn(path, metadataonly=True, **options)
    n = meta.number_rows
    ncols = meta.number_columns
    if not ncols:
        raise Unsupported('no_columns')
    def read_block(**limits):
        if ext != '.dta':
            return fn(path, **options, **limits)
        # In pyreadstat 1.3.6 a tagged missing in an integer column can
        # cause subsequent system missings to be counted as numbers by
        # the pandas output. Dictionary output preserves both kinds (#2080).
        data, info = fn(path, output_format='dict', **options, **limits)
        if list(data) != info.column_names or len(data) != ncols:
            raise Unsupported('unstable_schema')
        return pd.DataFrame(data), info

    if n is None or n <= 0:
        frame, meta = read_block()
        yield 0, frame, meta, release
        return
    # Use a bounded number of cells, even on a wide file. ReadStat seeks
    # directly to the requested Stata rows and returns the native metadata.
    step = max(1, _READSTAT_CHUNK_CELLS // ncols)
    for start in range(0, n, step):
        frame, chunk = read_block(row_offset=start, row_limit=min(step, n-start))
        if len(frame) != min(step, n-start) or frame.shape[1] != ncols:
            raise Unsupported('incomplete_read')
        yield 0, frame, chunk, release


def _decode_tags(frame, meta):
    """Give the two pandas fallbacks the same missing tags as ReadStat."""
    from pandas.io.stata import StataMissingValue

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


def _label_blocks_complete(path, start, release, byteorder):
    """Check the pre-117 label stream before pandas decodes it (ledger §4).

    The old reader accepts a short final text read as a complete label.
    Check each block's extent without allocating from untrusted counts.
    """
    if release < 108:
        header = struct.Struct(byteorder + 'H10x')  # count, 9-byte name, pad
    else:
        # Length, name (9 or 33 bytes), padding, count, text length.
        header = struct.Struct(byteorder + ('I12xII' if release == 108 else 'I36xII'))
    end = path.stat().st_size
    with path.open('rb') as src:
        src.seek(start)
        while src.tell() < end:
            block = src.read(header.size)
            if len(block) != header.size:
                return False
            if release < 108:
                count, = header.unpack(block)
                size = 10 * count  # int16 codes, then 8-byte labels
            else:
                length, count, text_size = header.unpack(block)
                size = 8 * count + text_size  # int32 offsets and codes, then text
                if length != 8 + size:
                    return False
            if size > end - src.tell():
                return False
            src.seek(size, 1)
        return src.tell() == end


def _legacy_stata(path, release):
    """Recover old files for which ReadStat cannot read the dictionary.

    pandas has a separate old-format parser. Check the physical layout
    before trusting its labels, tags or missing-value conversion.
    """
    from pandas.io.stata import StataReader

    with StataReader(path, convert_dates=False, convert_missing=True,
                     preserve_dtypes=True, convert_categoricals=False) as reader:
        try:
            reader.variable_labels()  # open the header
        except (EOFError, struct.error) as error:
            raise Unsupported('truncated_legacy_stata') from error
        names = reader._varlist
        count = reader._nobs
        dtype = reader._setup_dtype()
        # Each 9- or 33-byte name slot must include a terminator.
        limit = 8 if release <= 108 else 32
        if (release != reader._format_version or not names
                or len(names) != reader._nvar
                or any(not name.strip() or len(name) > limit for name in names)
                or count < 0 or path.stat().st_size < reader._data_location + count * dtype.itemsize):
            raise Unsupported('invalid_legacy_header')
        # Some China 1995–97 names collide at eight characters. Use a
        # temporary key for *every* position in that case, so even a real
        # name like v1 cannot clash. Keep these keys through profile() for
        # the type, missing tags and labels to stay with the right column.
        native_names = names
        repeated = {name for name, n in Counter(names).items() if n > 1}
        if repeated:
            reader._varlist = names = [f'v{i}' for i in range(len(names))]
        types = dict(zip('bhlfd', ('int8', 'int16', 'int32', 'float', 'double')))
        storage = {name: types.get(key, 'string')
                   for name, key in zip(names, reader._typlist, strict=True)}
        # A damaged section cannot establish all assignments. Keep the
        # numeric observations and expose each unresolved reference.
        labels = {}
        label_start = reader._data_location + count * dtype.itemsize
        if _label_blocks_complete(path, label_start, release, reader._byteorder):
            with StataReader(path, convert_dates=False, convert_categoricals=False) as label_reader:
                labels = label_reader.value_labels()
        assignments = {name: labels[key] for name, key in zip(names, reader._lbllist, strict=True)
                       if key and key in labels}
        meta = SimpleNamespace(readstat_variable_types=storage, missing_user_values={},
                               variable_value_labels=assignments, value_labels=labels,
                               variable_to_label=dict(zip(names, reader._lbllist, strict=True)))
        if repeated:
            meta.native_names = native_names
            meta.duplicate_names = repeated
        raw = None
        if count and release in (104, 105):
            raw = np.memmap(path, mode='r', dtype=dtype, offset=reader._data_location,
                            shape=(count,))
        step = max(1, _LEGACY_CHUNK_CELLS // len(names))
        for start in range(0, max(1, count), step):
            n = min(step, count - start)
            frame = reader.read(nrows=n)
            if frame.columns.tolist() != names or len(frame) != n:
                raise Unsupported('incomplete_read')
            _decode_tags(frame, meta)
            if raw is not None:
                # These releases used this exact double as a system missing.
                # pandas can expose only NaN, hiding the original signal.
                for pos, name in enumerate(names):
                    if storage[name] == 'double':
                        old = raw[dtype.names[pos]][start:start + n] == 2.0**333
                        if old.any():
                            frame.loc[old, name] = 2.0**333
            yield 0, frame, meta, release


def _stata_long_strings(path):
    """Recover legacy strL bytes in old questionnaire text inside Stata 118.

    Both ReadStat and pandas can fail on one non-UTF-8 strL, even when
    the variable dictionary uses UTF-8. Read the dictionary separately.
    Keep system missings and tags distinct. This reader never rewrites
    the snapshot, and errors still leave an explicit gap in the census.
    """
    from pandas.io.stata import StataReader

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
            _decode_tags(frame, meta)
            count += len(frame)
            yield 0, frame, meta, release
        if count != meta.number_rows:
            raise Unsupported('incomplete_read')


def _records(stream, sep, *, columns=None, skip_header=False, max_width=None):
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
        if max_width is not None and width > max_width:
            raise Unsupported('dat_probe_budget')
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


def _separator(stream, ext):
    """A consistent sample can fit two layouts. Don't guess which is right."""
    if ext in {'.tsv', '.tab'}:
        return '\t'
    options = []
    for sep in ',;\t|':
        stream.seek(0)
        reader = csv.reader(stream, delimiter=sep, strict=True)
        try:
            widths = {len(row) for row in islice(reader, 100) if row}
        except csv.Error:
            continue
        if len(widths) == 1 and next(iter(widths)) > 1:
            options.append(sep)
    stream.seek(0)
    if len(options) > 1:
        raise Unsupported('ambiguous_delimiter')
    if not options:
        raise Unsupported('unknown_delimiter')
    return options[0]


def _delimited(path, ext, *, legacy_encoding):
    """No verified dictionary. Treat even a header-like first line as data."""
    encoding = 'latin-1' if legacy_encoding else 'utf-8-sig'
    with path.open('r', encoding=encoding, newline='') as stream:
        yield from _records(stream, _separator(stream, ext))


def provisional_dat(path):
    """Screen small undocumented DATs as possible text, never as proven columns."""
    if path.stat().st_size > 16 * 1024**2:
        raise Unsupported('dat_probe_budget')
    raw = path.read_bytes()
    marker = b'\x1a' in raw
    if marker:
        # Only a single SUB on a line of its own at physical EOF.
        if raw.count(b'\x1a') != 1 or not raw.endswith((b'\r\x1a', b'\n\x1a')):
            raise Unsupported('ambiguous_dos_marker')
        raw = raw[:-1]
    try:
        text = raw.decode('utf-8-sig')
    except UnicodeDecodeError:
        text = raw.decode('latin-1')
    with io.StringIO(text, newline='') as stream:
        sep = _separator(stream, '.txt')
        fields = _inspect_chunks(_records(stream, sep, max_width=1024))
    return dict(terminal_dos_marker=marker, columns=fields)


def _dat_real_status(value):
    """Which tokens can occupy a real field in a proposed DAT alignment?"""
    # Match the production DAT reader's dot plus pandas' default NA tokens
    # (ledger §§2,4). A missing answer can occupy a real column. Keep the
    # original token for the screen, including blanks and exponents.
    from pandas._libs.parsers import STR_NA_VALUES

    token = value.strip()
    if token in lt._DAT_NA_VALUES or token in STR_NA_VALUES:
        return 'valid'
    number = _as_number(token)
    if np.isfinite(number):
        return 'valid'
    # Other hints can rule out uniqueness without establishing a valid
    # numeric field on their own.
    if (np.isinf(number) or token.casefold() in _OTHER_BLANKS
            or token.casefold() in {'+nan', '-nan'}
            or re.fullmatch(r'\.[a-z]', token, re.I)
            or _hint(token, exact=True)):
        return 'uncertain'
    return 'text'


def _align_dat_row(line, kinds):
    """Assign up to two surplus commas only when one text allocation fits."""
    tokens = line.split(',')
    extra = len(tokens) - len(kinds)
    if not 0 <= extra <= 2:
        raise Unsupported('inconsistent_width')
    text = [i for i, kind in enumerate(kinds) if kind == 'c']
    match = None
    unverified = False
    for attempt, locations in enumerate(combinations_with_replacement(text, extra)):
        if attempt >= 256:
            raise Unsupported('alignment_budget')
        pos, values = 0, []
        tentative = False
        for i, kind in enumerate(kinds):
            end = pos + 1 + locations.count(i)
            value = ','.join(tokens[pos:end])
            if kind == 'r':
                status = _dat_real_status(value)
                if status == 'text':
                    break
                tentative |= status == 'uncertain'
            values.append(value)
            pos = end
        else:
            if match is not None:
                raise Unsupported('ambiguous_layout')
            match = values
            unverified = tentative
    if match is None or unverified or ','.join(match) != line:
        raise Unsupported('inconsistent_width')
    return match


def _dictionary_chunks(path, names, colspecs, dictionary):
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
    elif (layout == 'csv-header' and '"' not in text and
          any(row.count(',') >= len(names) for row in clean[1:])):
        # The common layout detector proved a dictionary header. Narrow
        # recovery further to an unquoted, typed export (ledger §§2,4).
        variables = [m for line in dictionary.splitlines() if (m := lt._DCT_VAR_RE.match(line))]
        kinds = [m.group(3) for m in variables]
        if ([m.group(4) for m in variables] != names or set(kinds) != {'c', 'r'}
                or [n.casefold() for n in clean[0].split(',')] != [n.casefold() for n in names]):
            raise Unsupported('inconsistent_width')
        step = max(1, 2_000_000 // len(names))
        for start in range(1, len(clean), step):
            rows = clean[start:start + step]
            frame = pd.DataFrame((_align_dat_row(row, kinds) for row in rows),
                                 columns=names, dtype=object)
            frame.attrs['dat_realigned_rows'] = sum(row.count(',') >= len(names) for row in rows)
            yield 0, frame, None, None
    elif layout in {'csv-header', 'csv-noheader'}:
        header = layout == 'csv-header'
        for sheet, frame, meta, release in _records(lines, ',', columns=names, skip_header=header):
            if not header and len(clean) == 1:
                # A lone reordered or partial header also fits csv-noheader.
                # Retain its evidence without claiming survey coverage.
                declared = {name.upper() for name in names}
                if any(value.strip().upper() in declared for value in frame.iloc[0]):
                    frame.attrs['possible_dat_header'] = True
            yield sheet, frame, meta, release
        if header and len(clean) == 1:
            # The complete name list matched the dictionary and passed CSV
            # validation. No record follows it (CILSS 1987-88, GH #1983).
            yield 0, pd.DataFrame(columns=names, dtype=object), None, None
    else:
        raise Unsupported('unsupported_layout')


def _lotus_labels(path):
    """The four old WK1 books in this inventory have only LABEL cells.

    Restrict this reader to that record grammar. A numeric cell, a formula,
    an unfamiliar record or a range mismatch leaves an explicit gap.
    """
    if path.stat().st_size > 16 * 1024**2:
        raise Unsupported('large_lotus')
    data = path.read_bytes()
    offset = 0
    cells = {}
    bounds = None
    done = False
    controls = {2, 3, 4, 5, 7, 8, 11, 26, 36, 37, 38, 39, 40, 41, 45, 47, 48, 49, 100}
    while offset + 4 <= len(data):
        kind, size = struct.unpack_from('<HH', data, offset)
        body = data[offset + 4:offset + 4 + size]
        if len(body) != size or (offset == 0 and (kind, size) != (0, 2)):
            raise Unsupported('invalid_lotus')
        if kind == 0 and offset == 0:
            if body not in {b'\x04\x04', b'\x06\x04'}:
                raise Unsupported('unsupported_lotus_version')
        elif kind == 1 and size == 0:
            done = True
            offset += 4
            break
        elif kind == 6 and size == 8 and bounds is None:
            bounds = struct.unpack('<HHHH', body)
        elif kind == 15 and size >= 7 and body[-1:] == b'\0' and b'\0' not in body[6:-1]:
            # Only the observed apostrophe and backslash justification
            # markers may be stripped. A digit here could be a response.
            if body[5:6] not in {b"'", b'\\'}:
                raise Unsupported('invalid_lotus_prefix')
            col, row = struct.unpack_from('<HH', body, 1)
            if col >= 256 or row >= 8192 or (row, col) in cells:
                raise Unsupported('invalid_lotus_cell')
            cells[row, col] = body[6:-1].decode('latin-1')
        elif kind not in controls:
            raise Unsupported('unsupported_lotus_record')
        offset += 4 + size
    if not done or offset != len(data) or not cells:
        raise Unsupported('incomplete_lotus')
    rows = max(key[0] for key in cells) + 1
    cols = max(key[1] for key in cells) + 1
    first = min(r for r, c in cells), min(c for r, c in cells)
    if first != (0, 0) or bounds != (0, 0, cols - 1, rows - 1) or rows * cols > 1_000_000:
        raise Unsupported('invalid_lotus_bounds')
    return pd.DataFrame([[cells.get((r, c)) for c in range(cols)] for r in range(rows)],
                        dtype=object)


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
        text = dictionary.read_bytes().decode('latin-1')
        layout = lt._parse_dct(text)
        if layout is None:
            raise Unsupported('unsupported_dictionary')
        yield from _dictionary_chunks(path, *layout, text)
    elif ext == '.ssp':
        yield 0, lt._read_sas_xport(str(path), path, None), None, None
    elif ext == '.wk1':
        yield 0, _lotus_labels(path), None, None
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
    ext = detected_format(path, ext)
    try:
        return _inspect_chunks(_chunks(path, ext, dictionary, legacy_encoding=False))
    except (UnicodeDecodeError, pyreadstat.ReadstatError):
        if ext not in {'.sav', '.zsav', '.dta', '.csv', '.tab', '.tsv', '.txt'}:
            raise
        if ext == '.dta':
            with path.open('rb') as src:
                release = lt._stata_release(src.read(128))
            if release is not None and release < 117:
                try:
                    result = _inspect_chunks(_legacy_stata(path, release))
                except (struct.error, EOFError) as error:
                    raise Unsupported('truncated_legacy_stata') from error
                for entry in result:
                    entry['reader_retry'] = 'pandas_legacy_stata'
                return result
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
            if release is not None:
                entry['stata_release'] = release
                assigned = (getattr(meta, 'variable_to_label', None) or {}).get(name)
                if assigned and assigned not in (getattr(meta, 'value_labels', None) or {}):
                    entry['label_set_unavailable'] = True
                if hasattr(meta, 'native_names'):
                    name = meta.native_names[pos]
                    if name in meta.duplicate_names:
                        entry['duplicate_variable'] = True
            entry.update(part=sheet + 1, position=pos + 1,
                         variable=str(name) if isinstance(name, str) else None)
            if frame.attrs.get('possible_dat_header'):
                entry['possible_dat_header'] = True
            if 'dat_realigned_rows' in frame.attrs:
                entry['dat_realigned_rows'] = frame.attrs['dat_realigned_rows']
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
            if 'dat_realigned_rows' in entry:
                previous['dat_realigned_rows'] += entry['dat_realigned_rows']
            previous['signals'] = dict(Counter(previous['signals']) + Counter(entry['signals']))
            if 'value_stats' in entry or 'value_stats' in previous:
                from .signals import merge_value_stats
                previous['value_stats'] = merge_value_stats(previous.get('value_stats'),
                                                            entry.get('value_stats'))
            if 'round_number_aliases' in entry:
                previous.setdefault('round_number_aliases', {}).update(entry['round_number_aliases'])
            # Optional private label text (--label-text). The dictionary is
            # per file; only the occurrence count accumulates over chunks.
            for key, item in entry.get('label_text', {}).items():
                kept = previous.setdefault('label_text', {}).setdefault(key, dict(item, n=0))
                kept['n'] += item['n']
    if not totals:
        raise Unsupported('no_columns')
    return list(totals.values())

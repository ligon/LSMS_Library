"""Pre-push missing-value code scanner for newly acquired survey files (GH #2160).

Implements Ruling 5 of GH #1983 (``.coder/ledger/1983-missing-codes.md`` §§5.6,
5.8): when ``add_wave`` or ``populate_and_push`` lands raw survey files in a
wave's ``Data/`` directory, scan them BEFORE any DVC/S3 push and write
deterministic, privacy-safe review artifacts under
``data_root() / "missing_code_review" / country / wave``:

* ``proposed_tier_a.yml`` -- Tier-A entries in the exact
  ``missing_codes_tier_a.yml`` schema (validated with
  :func:`lsms_library.missing_codes.load_tier_a`).
* ``suspect_candidates.yml`` -- Tier-B / Tier-C ``[9]+[789]`` (signed, decimal,
  and float32-precision alias) suspect candidates ranked by
  ``candidate_mass_share = (abs(code) * count) / sum(abs(col))``, with
  per-field ``min``, ``max``, ``sum``, ``storage_width``, ``top_mass_points``,
  ``neighbor_counts``, ``has_value_label``, and existing config coverage.
* ``summary.json`` -- aggregate counts of scanned/skipped/unreadable files,
  Tier-A variables/cells, suspect variables/cells, and format-defined missing
  counts.

This module NEVER edits files inside ``countries_root()`` and is NEVER imported
by build-path modules (``local_tools``, ``country``, ``missing_codes``,
``build_transforms``, ``transformations``), so edits here move zero L2 cache
hashes or ``build_transforms_fingerprint`` values.
"""
from __future__ import annotations

from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass
from functools import lru_cache
import csv
import gzip
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from typing import Any, Iterable, Sequence

import numpy as np
import pandas as pd
import yaml

from . import local_tools as lt
from . import missing_codes as mc
from .paths import countries_root, data_root

SCHEMA = 1
REVIEW_DIR_NAME = "missing_code_review"
MASS_POINTS = 5
_MASS_KEEP = 50
_UNIQUE_ID_GUARD_MIN_N = 20

_READSTAT_CHUNK_CELLS = 5_000_000
_LEGACY_CHUNK_CELLS = 2_000_000
_DELIMITED_CHUNK_ROWS = 50_000

DICTIONARY_FORMATS = frozenset({".dta", ".sav", ".zsav", ".por"})
DELIMITED_FORMATS = frozenset({".csv", ".tab", ".tsv"})
EXCEL_FORMATS = frozenset({".xlsx", ".xls"})
SUPPORTED_FORMATS = (
    DICTIONARY_FORMATS | DELIMITED_FORMATS | EXCEL_FORMATS | frozenset({".dat", ".dta.gz"})
)


class _SkippedFile(Exception):
    """Explicit skip reason (unsupported format, missing dictionary, etc.)."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


# ---------------------------------------------------------------------------
# Candidate vocabulary: signed [9]+[789] with decimals and float32 aliases
# ---------------------------------------------------------------------------

def _nines_digits():
    """Digit strings matching ``[9]+[789]`` for widths 2..12."""
    for width in range(2, 13):
        prefix = "9" * (width - 1)
        for last in ("7", "8", "9"):
            yield prefix + last


@lru_cache(maxsize=2)
def _screen(single: bool) -> dict[float, str]:
    """Candidate numeric code vocabulary at source precision.

    Matches the ``[9]+[789]`` subset of ``bench/sentinel_audit/signals.py``:
    widths 2..12, positive and negative, up to ``min(width, 5)`` decimal places,
    plus float32 precision aliases (colliding tokens joined with ``|`` in single
    precision, and promoted float32 decimal aliases prefixed ``float32:`` in
    double precision).
    """
    tokens: set[str] = set()
    for digits in _nines_digits():
        width = len(digits)
        for dp in range(min(width, 5)):
            text = digits if dp == 0 else digits[:-dp] + "." + digits[-dp:]
            tokens.add(text)
            tokens.add("-" + text)
    dtype = np.float32 if single else np.float64
    groups: dict[float, list[str]] = {}
    for token in sorted(tokens):
        groups.setdefault(float(dtype(token)), []).append(token)
    if not single:
        for token in sorted(tokens):
            if "." not in token or len(token.lstrip("-")) > 8:
                continue
            promoted = float(np.float32(token))
            if promoted != float(token) and not promoted.is_integer():
                groups.setdefault(promoted, []).append("float32:" + token)
    return {val: "|".join(toks) for val, toks in groups.items()}


@lru_cache(maxsize=2)
def _sorted_screen(single: bool) -> tuple[np.ndarray, tuple[str, ...]]:
    screen = _screen(single)
    items = sorted(screen.items())
    return np.array([k for k, _ in items], dtype=np.float64), tuple(v for _, v in items)


@lru_cache(maxsize=1)
def _round_number_aliases() -> dict[str, int]:
    """Single-precision tokens whose rounded value is a signed power of 10."""
    return {
        token: int(value)
        for value, token in _screen(True).items()
        if value.is_integer() and re.fullmatch(r"10+", str(abs(int(value))))
    }


def _neighbor_values_for(code: float) -> list[int | float]:
    """Informative neighbor values around a candidate code.

    For integer codes (e.g. ``9999``, ``998``, ``-99``), includes immediate
    neighbors ``c - 1`` and ``c + 1``, plus the nearest signed power of ten
    (e.g. ``10000``, ``1000``, ``-100``) and ``c - 2``/``c + 2`` so round-number
    distributions are immediately distinguishable from isolated sentinel spikes.
    """
    if not math.isfinite(code):
        return []
    out: set[int | float] = set()
    if float(code).is_integer():
        ci = int(code)
        out.update((ci - 2, ci - 1, ci + 1, ci + 2))
        mag = abs(ci)
        if mag >= 90:
            sign = -1 if ci < 0 else 1
            k = len(str(mag))
            p10 = sign * (10 ** k)
            if p10 != ci and abs(abs(p10) - mag) <= 5:
                out.add(p10)
    else:
        lo = math.floor(code)
        hi = math.ceil(code)
        out.update((lo, hi))
        if abs(code) >= 90:
            sign = -1 if code < 0 else 1
            k = len(str(int(abs(code))))
            p10 = sign * (10 ** k)
            if abs(abs(p10) - abs(code)) <= 5:
                out.add(p10)
    out.discard(int(code) if float(code).is_integer() else code)
    return sorted(out)


@lru_cache(maxsize=2)
def _neighbor_targets(single: bool) -> np.ndarray:
    """Sorted universe of all neighbor floats tracked across chunks."""
    targets: set[float] = set()
    for val in _screen(single):
        for nb in _neighbor_values_for(val):
            targets.add(float(nb))
    return np.array(sorted(targets), dtype=np.float64)


def _is_float32_alias(value: float, token: str, single: bool) -> bool:
    if token.startswith("float32:"):
        return True
    if not single:
        return False
    parts = token.split("|")
    if len(parts) > 1:
        return True
    try:
        return float(parts[0]) != value
    except ValueError:
        return False


def _token_source_codes(token: str) -> list[Any]:
    """Underlying numeric code(s) represented by a candidate token string."""
    out: list[Any] = []
    for part in token.split("|"):
        raw = part.removeprefix("float32:")
        try:
            out.append(mc._code_key(float(raw)))
        except ValueError:
            continue
    return out


# ---------------------------------------------------------------------------
# Per-column chunked accumulator
# ---------------------------------------------------------------------------

def _as_number(value: Any) -> float:
    if isinstance(value, bool):
        return float("nan")
    if isinstance(value, str) and "_" in value:
        return float("nan")
    try:
        return float(value)
    except (ValueError, TypeError, OverflowError):
        return float("nan")


def _format_storage_width(storage_type: str, display_format: str | None) -> str:
    if display_format:
        return f"{storage_type} ({display_format})"
    return storage_type


def _num_scalar(value: float) -> int | float:
    if math.isfinite(value) and value.is_integer():
        return int(value)
    return float(value)


class _ColumnAccum:
    """Bounded-memory per-column statistics and sentinel counts."""

    def __init__(
        self,
        variable: str,
        storage_type: str,
        display_format: str | None = None,
        storage_bytes: int | None = None,
        labels: dict[Any, Any] | None = None,
        missing_tags: Iterable[str] = (),
        missing_ranges: Sequence[dict[str, Any]] = (),
        is_csv: bool = False,
    ) -> None:
        self.variable = variable
        self.storage_type = storage_type
        self.display_format = display_format
        self.storage_bytes = storage_bytes
        self.is_csv = is_csv
        self.single = storage_type in ("float", "float32")
        self.labels = dict(labels or {})
        self.missing_tags = set(missing_tags or ())
        self.missing_ranges = list(missing_ranges or ())

        self.n_rows = 0
        self.n_nonnull = 0
        self.field_min: float | None = None
        self.field_max: float | None = None
        self.field_sum = 0.0
        self.field_abs_sum = 0.0
        self.all_integral = True

        self.chunks = 0
        self.mass_truncated = False
        self.mass_counts: Counter[float] = Counter()
        self.candidate_counts: Counter[float] = Counter()
        self.neighbor_counts: Counter[float] = Counter()

        self.tier_a_info = mc.classify_dictionary(self.labels) if self.labels else None
        self.tier_a_code_counts: Counter[Any] = Counter()
        self.format_missing: Counter[str] = Counter()

    def update(self, series: pd.Series, *, release: int | None = None) -> None:
        self.chunks += 1
        self.n_rows += len(series)
        if not len(series):
            return

        missing = series.isna().to_numpy(dtype=bool)
        data = series.to_numpy()[~missing]
        if not len(data):
            return

        text_values: dict[str, int] = {}
        if data.dtype.kind in "iuf":
            numeric = data
        else:
            unique = series[~missing].value_counts(sort=False)
            text_values = {s: int(n) for s, n in unique.items() if isinstance(s, str) and n}
            for token, cnt in text_values.items():
                if token in self.missing_tags:
                    if re.fullmatch(r"[a-z]", token):
                        self.format_missing["stata_extended_tags"] += cnt
                    else:
                        self.format_missing["spss_user_missing"] += cnt
            numbers = np.fromiter(map(_as_number, data), dtype=np.float64, count=len(data))
            numeric = numbers[~np.isnan(numbers)]

        if self.missing_ranges:
            matched = np.zeros(len(data), dtype=bool)
            for interval in self.missing_ranges:
                lo, hi = interval["lo"], interval["hi"]
                if isinstance(lo, str) or isinstance(hi, str):
                    matched |= np.asarray(
                        [isinstance(v, str) and lo <= v <= hi for v in data], dtype=bool
                    )
                elif data.dtype.kind in "iuf":
                    matched |= (data >= lo) & (data <= hi)
                else:
                    matched |= np.asarray(
                        [
                            not isinstance(v, (str, bool))
                            and isinstance(v, (int, float, np.number))
                            and lo <= float(v) <= hi
                            for v in data
                        ],
                        dtype=bool,
                    )
            cnt = int(matched.sum())
            if cnt:
                self.format_missing["spss_user_missing"] += cnt

        values = np.array([], dtype=np.float64)
        freq = np.array([], dtype=np.int64)
        if len(numeric):
            values, freq = np.unique(numeric, return_counts=True)
            if release in (104, 105) and self.storage_type == "double":
                legacy_n = int(np.count_nonzero(numeric == 2.0**333))
                if legacy_n:
                    self.format_missing["stata_legacy_missing"] += legacy_n

            finite_mask = np.isfinite(values)
            if release in (104, 105) and self.storage_type == "double":
                finite_mask = finite_mask & (values != 2.0**333)
            fv = values[finite_mask].astype(np.float64)
            ff = freq[finite_mask]

            if len(fv):
                chunk_n = int(ff.sum())
                self.n_nonnull += chunk_n
                cmin = float(fv.min())
                cmax = float(fv.max())
                self.field_min = cmin if self.field_min is None else min(self.field_min, cmin)
                self.field_max = cmax if self.field_max is None else max(self.field_max, cmax)
                self.field_sum += float(np.dot(fv, ff))
                self.field_abs_sum += float(np.dot(np.abs(fv), ff))
                if self.all_integral and not np.all(np.floor(fv) == fv):
                    self.all_integral = False

                # Top mass points (bounded per chunk)
                if len(fv) > _MASS_KEEP:
                    self.mass_truncated = True
                order = np.lexsort((fv, -ff))[:_MASS_KEEP]
                chunk_mass = {float(fv[i]): int(ff[i]) for i in order}
                self.mass_counts.update(chunk_mass)
                if len(self.mass_counts) > _MASS_KEEP:
                    self.mass_truncated = True
                    kept = sorted(self.mass_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:_MASS_KEEP]
                    self.mass_counts = Counter(dict(kept))

                # Exact candidate counts
                screen_vals, _ = _sorted_screen(self.single)
                if len(fv) < len(screen_vals):
                    screen_map = _screen(self.single)
                    for val, cnt in zip(fv, ff):
                        fval = float(val)
                        if fval in screen_map:
                            self.candidate_counts[fval] += int(cnt)
                else:
                    idxs = np.searchsorted(fv, screen_vals)
                    for idx, sval in zip(idxs, screen_vals):
                        if idx < len(fv) and fv[idx] == sval:
                            self.candidate_counts[float(sval)] += int(ff[idx])

                # Exact neighbor counts around candidate universe
                nb_targets = _neighbor_targets(self.single)
                if len(nb_targets):
                    idxs = np.searchsorted(fv, nb_targets)
                    for idx, nval in zip(idxs, nb_targets):
                        if idx < len(fv) and fv[idx] == nval:
                            self.neighbor_counts[float(nval)] += int(ff[idx])

        # Exact observed counts for Tier-A codes
        if self.tier_a_info is not None:
            object_counts: Counter | None = None
            for code in self.tier_a_info["codes"]:
                if isinstance(code, str) and code.startswith("."):
                    tag = code[1:]
                    cnt = text_values.get(tag, 0)
                    if cnt:
                        self.tier_a_code_counts[code] += cnt
                    continue
                if data.dtype.kind in "iuf" and len(values):
                    idx = bisect_left(values, code, key=np.generic.item)
                    if idx < len(values) and values[idx].item() == code:
                        self.tier_a_code_counts[code] += int(freq[idx])
                else:
                    if object_counts is None:
                        object_counts = Counter(
                            v.item() if isinstance(v, np.generic) else v for v in data
                        )
                    cnt = object_counts.get(code, 0)
                    if cnt:
                        self.tier_a_code_counts[code] += int(cnt)

    def resolved_storage_type(self) -> str:
        if self.is_csv:
            return "int64" if self.all_integral else "float64"
        return self.storage_type

    def resolved_storage_width(self) -> str:
        if self.is_csv:
            kind = "int64" if self.all_integral else "float64"
            return f"{kind} (csv)"
        return _format_storage_width(self.storage_type, self.display_format)

    def top_mass_points(self) -> list[dict[str, Any]]:
        if self.n_nonnull <= 0 or not self.mass_counts:
            return []
        ranked = sorted(self.mass_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        # Privacy guard: a high-cardinality unique-valued column (e.g., integer
        # household IDs where every observation has count == 1) has no mass
        # points; emitting singleton values would surface individual IDs.
        if self.n_nonnull >= _UNIQUE_ID_GUARD_MIN_N and ranked[0][1] == 1:
            return []
        return [
            {
                "value": _num_scalar(val),
                "count": int(cnt),
                "share": round(cnt / self.n_nonnull, 6),
            }
            for val, cnt in ranked[:MASS_POINTS]
        ]

    def neighbor_summary(self, code: float) -> dict[int | float, int]:
        out: dict[int | float, int] = {}
        ci = int(code) if float(code).is_integer() else None
        always = set()
        if ci is not None:
            always.update((ci - 1, ci + 1))
            if abs(ci) >= 90:
                sign = -1 if ci < 0 else 1
                p10 = sign * (10 ** len(str(abs(ci))))
                if p10 != ci and abs(abs(p10) - abs(ci)) <= 5:
                    always.add(p10)
        for nb in _neighbor_values_for(code):
            cnt = int(self.neighbor_counts.get(float(nb), 0))
            if cnt > 0 or nb in always:
                out[nb] = cnt
        return out


# ---------------------------------------------------------------------------
# Format detection and chunked readers
# ---------------------------------------------------------------------------

def _detected_format(path: Path, ext: str) -> str:
    try:
        with path.open("rb") as src:
            head = src.read(128)
    except OSError:
        return ext
    if lt._is_stata_dta(head):
        return ".dta"
    if lt._is_spss(head, path):
        return ".sav"
    if lt._is_sas_xport(head):
        return ".ssp"
    return ext


def _normalize_pyreadstat_labels(raw_labels: dict | None) -> dict[str, dict[Any, str]]:
    out: dict[str, dict[Any, str]] = {}
    for var, mapping in (raw_labels or {}).items():
        out[var] = {
            (("." + k) if isinstance(k, str) and len(k) == 1 else k): v
            for k, v in (mapping or {}).items()
        }
    return out


def _decode_stata_missing_tags(frame: pd.DataFrame, meta: Any) -> None:
    from pandas.io.stata import StataMissingValue

    for name, dtype in frame.dtypes.items():
        if dtype != object:
            continue
        if meta.readstat_variable_types.get(name) in ("string", "string_ref"):
            continue
        tags: set[str] = set()

        def _conv(val):
            if not isinstance(val, StataMissingValue):
                return val
            if val.string == ".":
                return float("nan")
            tags.add(val.string[1:])
            return val.string[1:]

        frame[name] = frame[name].map(_conv)
        if tags:
            meta.missing_user_values[name] = sorted(tags)


def _iter_legacy_stata(path: Path, release: int):
    from pandas.io.stata import StataReader

    with StataReader(
        path,
        convert_dates=False,
        convert_missing=True,
        preserve_dtypes=True,
        convert_categoricals=False,
    ) as reader:
        reader.variable_labels()
        names = list(reader._varlist)
        count = int(reader._nobs)
        if not names:
            raise _SkippedFile("no_columns")
        dtype = reader._setup_dtype()
        type_map = dict(zip("bhlfd", ("int8", "int16", "int32", "float", "double")))
        storage = {
            name: type_map.get(key, "string")
            for name, key in zip(names, reader._typlist)
        }
        fmtlist = getattr(reader, "_fmtlist", None) or []
        orig_types = {
            name: fmt for name, fmt in zip(names, fmtlist) if isinstance(fmt, str) and fmt
        }
        try:
            with StataReader(path, convert_dates=False, convert_categoricals=False) as lr:
                sets = lr.value_labels()
        except Exception:
            sets = {}
        assigned = {
            name: dict(sets[key])
            for name, key in zip(names, reader._lbllist)
            if key and key in sets
        }
        meta = SimpleNamespace(
            readstat_variable_types=storage,
            original_variable_types=orig_types,
            variable_storage_width={},
            missing_user_values={},
            missing_ranges={},
            variable_value_labels=assigned,
        )
        raw = None
        if count and release in (104, 105):
            raw = np.memmap(
                path, mode="r", dtype=dtype, offset=reader._data_location, shape=(count,)
            )
        step = max(1, _LEGACY_CHUNK_CELLS // max(1, len(names)))
        for start in range(0, max(1, count), step):
            nrows = min(step, count - start)
            frame = reader.read(nrows=nrows)
            _decode_stata_missing_tags(frame, meta)
            if raw is not None:
                for pos, name in enumerate(names):
                    if storage.get(name) == "double":
                        old = raw[dtype.names[pos]][start : start + nrows] == 2.0**333
                        if old.any():
                            frame.loc[old, name] = 2.0**333
            yield frame, meta, release


def _iter_readstat(path: Path, ext: str, *, legacy_encoding: bool):
    import pyreadstat

    if ext == ".dta":
        with path.open("rb") as src:
            head = src.read(128)
        release = lt._stata_release(head)
        if release is None or not lt._is_stata_dta(head):
            raise ValueError("not_stata")
        if release in (104, 105, 108):
            yield from _iter_legacy_stata(path, release)
            return
        fn = pyreadstat.read_dta
    elif ext in (".sav", ".zsav"):
        release = None
        fn = pyreadstat.read_sav
    elif ext == ".por":
        release = None
        fn = pyreadstat.read_por
    else:
        raise _SkippedFile("unsupported_format")

    options: dict[str, Any] = dict(
        user_missing=True,
        disable_datetime_conversion=True,
        apply_value_formats=False,
    )
    if legacy_encoding or (release is not None and release < 118):
        options["encoding"] = "latin1"

    _, meta = fn(str(path), metadataonly=True, **options)
    ncols = int(meta.number_columns or 0)
    nrows = meta.number_rows
    if not ncols:
        raise _SkippedFile("no_columns")

    def _read_block(**limits):
        if ext == ".dta":
            data, info = fn(str(path), output_format="dict", **options, **limits)
            return pd.DataFrame(data), info
        return fn(str(path), **options, **limits)

    if nrows is None or nrows <= 0:
        frame, info = _read_block()
        yield frame, info, release
        return

    step = max(1, _READSTAT_CHUNK_CELLS // ncols)
    for start in range(0, nrows, step):
        frame, info = _read_block(row_offset=start, row_limit=min(step, nrows - start))
        yield frame, info, release


def _sniff_delimiter(stream: io.TextIOBase, ext: str) -> str:
    if ext in (".tsv", ".tab"):
        return "\t"
    sample_lines: list[str] = []
    stream.seek(0)
    for _ in range(100):
        line = stream.readline()
        if not line:
            break
        if line.strip():
            sample_lines.append(line)
    stream.seek(0)
    if not sample_lines:
        raise _SkippedFile("empty_file")
    candidates = []
    for sep in (",", ";", "\t", "|"):
        try:
            widths = {len(row) for row in csv.reader(sample_lines, delimiter=sep) if row}
        except csv.Error:
            continue
        if len(widths) == 1 and next(iter(widths)) >= 1:
            candidates.append((next(iter(widths)), sep))
    multi = [sep for w, sep in candidates if w > 1]
    if len(multi) == 1:
        return multi[0]
    if multi:
        # Prefer comma, then tab, then semicolon, then pipe when multiple fit
        for pref in (",", "\t", ";", "|"):
            if pref in multi:
                return pref
    if candidates:
        return ","
    raise _SkippedFile("unknown_delimiter")


def _looks_like_header(row: list[str]) -> bool:
    if not row:
        return False
    non_empty = [cell.strip() for cell in row if cell.strip()]
    if not non_empty:
        return False
    # If every non-empty token parses as a finite number, row 1 is data.
    return any(math.isnan(_as_number(cell)) for cell in non_empty)


def _iter_delimited(path: Path, ext: str, *, legacy_encoding: bool):
    encoding = "latin-1" if legacy_encoding else "utf-8-sig"
    with path.open("r", encoding=encoding, newline="") as stream:
        sep = _sniff_delimiter(stream, ext)
        reader = csv.reader(stream, delimiter=sep)
        first = None
        for row in reader:
            if row:
                first = row
                break
        if first is None:
            raise _SkippedFile("empty_file")
        if any("\0" in cell for cell in first):
            raise _SkippedFile("binary_delimited")
        width = len(first)
        has_header = _looks_like_header(first)
        if has_header:
            raw_names = [cell.strip() or f"col_{i + 1}" for i, cell in enumerate(first)]
            # Deduplicate identical column headers deterministically
            seen: Counter[str] = Counter()
            columns = []
            for nm in raw_names:
                seen[nm] += 1
                columns.append(nm if seen[nm] == 1 else f"{nm}_{seen[nm]}")
            batch: list[list[str]] = []
        else:
            columns = [f"col_{i + 1}" for i in range(width)]
            batch = [first]

        chunk_limit = min(_DELIMITED_CHUNK_ROWS, max(1, 2_000_000 // max(1, width)))
        for row in reader:
            if not row:
                continue
            if any("\0" in cell for cell in row):
                raise _SkippedFile("binary_delimited")
            if len(row) != width:
                # Pad/trim ragged trailing cells gracefully rather than dropping whole file
                if len(row) < width:
                    row = row + [""] * (width - len(row))
                else:
                    row = row[:width]
            batch.append(row)
            if len(batch) >= chunk_limit:
                yield pd.DataFrame(batch, columns=columns, dtype=object), None, None
                batch = []
        if batch:
            yield pd.DataFrame(batch, columns=columns, dtype=object), None, None
        elif has_header:
            yield pd.DataFrame(columns=columns, dtype=object), None, None


def _iter_excel(path: Path, ext: str):
    if ext == ".xlsx":
        try:
            from openpyxl import load_workbook
        except ImportError as exc:
            raise _SkippedFile("missing_openpyxl") from exc
        with path.open("rb") as fh:
            wb = load_workbook(fh, read_only=True, data_only=True, keep_links=False)
            try:
                sheets = list(wb.worksheets)
                multi = len(sheets) > 1
                for sheet in sheets:
                    rows = [list(r) for r in sheet.iter_rows(values_only=True)]
                    if not rows:
                        continue
                    first = [("" if v is None else str(v)) for v in rows[0]]
                    if _looks_like_header(first) and len(rows) >= 1:
                        cols = [c.strip() or f"col_{i + 1}" for i, c in enumerate(first)]
                        data_rows = rows[1:]
                    else:
                        cols = [f"col_{i + 1}" for i in range(len(rows[0]))]
                        data_rows = rows
                    if multi:
                        cols = [f"{sheet.title}::{c}" for c in cols]
                    yield pd.DataFrame(data_rows, columns=cols, dtype=object), None, None
            finally:
                wb.close()
        return

    # .xls
    try:
        with pd.ExcelFile(path) as book:
            multi = len(book.sheet_names) > 1
            for sheet_name in book.sheet_names:
                frame = book.parse(sheet_name=sheet_name, header=None)
                if not frame.shape[1] or not len(frame):
                    continue
                first = [("" if pd.isna(v) else str(v)) for v in frame.iloc[0].tolist()]
                if _looks_like_header(first):
                    cols = [c.strip() or f"col_{i + 1}" for i, c in enumerate(first)]
                    body = frame.iloc[1:].reset_index(drop=True)
                else:
                    cols = [f"col_{i + 1}" for i in range(frame.shape[1])]
                    body = frame
                if multi:
                    cols = [f"{sheet_name}::{c}" for c in cols]
                body.columns = cols
                yield body, None, None
    except ImportError as exc:
        raise _SkippedFile("missing_xlrd") from exc


def _find_companion_dct(path: Path, logical_path: str | None) -> Path | None:
    stem_target = Path(logical_path).stem if logical_path else path.stem
    parent = path.parent
    if not parent.is_dir():
        return None
    for candidate in sorted(parent.iterdir()):
        if (
            candidate.is_file()
            and candidate.suffix.lower() == ".dct"
            and candidate.stem.casefold() == stem_target.casefold()
        ):
            return candidate
    return None


def _iter_dat(path: Path, dictionary: Path | None):
    if dictionary is None or not dictionary.is_file():
        raise _SkippedFile("no_dictionary")
    dct_text = dictionary.read_bytes().decode("latin-1")
    layout_spec = lt._parse_dct(dct_text)
    if layout_spec is None:
        raise _SkippedFile("unsupported_dictionary")
    names, colspecs = layout_spec
    raw = path.read_bytes()
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = raw.decode("latin-1")
    if "\0" in text:
        raise _SkippedFile("binary_dictionary_data")
    lines = [line.rstrip("\r\n") for line in io.StringIO(text, newline=None) if line.strip()]
    if not lines:
        yield pd.DataFrame(columns=names, dtype=object), None, None
        return
    layout = lt._detect_dat_layout(lines, names, colspecs)
    step = max(1, 2_000_000 // max(1, len(names)))
    if layout == "fixed":
        for start in range(0, len(lines), step):
            rows = [[line[a:b].strip() for a, b in colspecs] for line in lines[start : start + step]]
            yield pd.DataFrame(rows, columns=names, dtype=object), None, None
    elif layout in ("csv-header", "csv-noheader"):
        start_idx = 1 if layout == "csv-header" else 0
        for start in range(start_idx, len(lines), step):
            rows = [
                row[: len(names)] + [""] * max(0, len(names) - len(row))
                for row in csv.reader(lines[start : start + step])
                if row
            ]
            yield pd.DataFrame(rows, columns=names, dtype=object), None, None
    else:
        raise _SkippedFile("unsupported_dat_layout")


def _scan_one_file(
    physical_path: Path,
    rel_file: str,
    *,
    fmt: str | None = None,
    dictionary: Path | None = None,
) -> tuple[list[_ColumnAccum], str]:
    """Scan a single physical file and return ``(accumulators, detected_ext)``."""
    lower_name = rel_file.lower()
    if fmt is not None:
        ext = fmt.lower()
    elif lower_name.endswith(".dta.gz"):
        ext = ".dta.gz"
    else:
        ext = Path(rel_file).suffix.lower()

    if ext == ".dct":
        raise _SkippedFile("dictionary")
    if ext not in SUPPORTED_FORMATS:
        raise _SkippedFile("unsupported_format")

    if ext == ".dta.gz":
        with TemporaryDirectory(prefix="lsms-mc-scan-") as work:
            unpacked = Path(work) / "data.dta"
            with gzip.open(physical_path, "rb") as src, unpacked.open("wb") as dst:
                shutil.copyfileobj(src, dst, length=1024 * 1024)
            return _scan_one_file(unpacked, rel_file, fmt=".dta", dictionary=dictionary)

    detected = _detected_format(physical_path, ext)
    if detected not in SUPPORTED_FORMATS:
        raise _SkippedFile("unsupported_format")

    if detected == ".dat" and dictionary is None:
        dictionary = _find_companion_dct(physical_path, rel_file)

    def _run_chunks(legacy_encoding: bool) -> list[_ColumnAccum]:
        if detected in DICTIONARY_FORMATS:
            chunks = _iter_readstat(physical_path, detected, legacy_encoding=legacy_encoding)
            is_csv = False
        elif detected in DELIMITED_FORMATS:
            chunks = _iter_delimited(physical_path, detected, legacy_encoding=legacy_encoding)
            is_csv = True
        elif detected in EXCEL_FORMATS:
            chunks = _iter_excel(physical_path, detected)
            is_csv = False
        elif detected == ".dat":
            chunks = _iter_dat(physical_path, dictionary)
            is_csv = False
        else:
            raise _SkippedFile("unsupported_format")

        accums: dict[str, _ColumnAccum] = {}
        order: list[str] = []
        for frame, meta, release in chunks:
            norm_labels = (
                _normalize_pyreadstat_labels(getattr(meta, "variable_value_labels", None))
                if meta is not None
                else {}
            )
            storage_map = getattr(meta, "readstat_variable_types", None) or {}
            fmt_map = getattr(meta, "original_variable_types", None) or {}
            width_map = getattr(meta, "variable_storage_width", None) or {}
            tags_map = getattr(meta, "missing_user_values", None) or {}
            ranges_map = getattr(meta, "missing_ranges", None) or {}

            for pos, col in enumerate(frame.columns):
                var = str(col)
                if var not in accums:
                    series = frame.iloc[:, pos]
                    stype = storage_map.get(var) or str(series.dtype)
                    accums[var] = _ColumnAccum(
                        variable=var,
                        storage_type=stype,
                        display_format=fmt_map.get(var),
                        storage_bytes=width_map.get(var),
                        labels=norm_labels.get(var),
                        missing_tags=tags_map.get(var) or (),
                        missing_ranges=ranges_map.get(var) or (),
                        is_csv=is_csv,
                    )
                    order.append(var)
                accums[var].update(frame.iloc[:, pos], release=release)
        if not order:
            raise _SkippedFile("no_columns")
        return [accums[v] for v in order]

    import pyreadstat

    try:
        return _run_chunks(legacy_encoding=False), detected
    except (UnicodeDecodeError, pyreadstat.ReadstatError):
        if detected not in (DICTIONARY_FORMATS | DELIMITED_FORMATS):
            raise
        if detected == ".dta":
            with physical_path.open("rb") as src:
                release = lt._stata_release(src.read(128))
            if release is not None and release < 117:
                return _run_chunks_legacy_stata(physical_path, release), detected
        return _run_chunks(legacy_encoding=True), detected


def _run_chunks_legacy_stata(path: Path, release: int) -> list[_ColumnAccum]:
    accums: dict[str, _ColumnAccum] = {}
    order: list[str] = []
    for frame, meta, rel in _iter_legacy_stata(path, release):
        norm_labels = _normalize_pyreadstat_labels(getattr(meta, "variable_value_labels", None))
        storage_map = getattr(meta, "readstat_variable_types", None) or {}
        fmt_map = getattr(meta, "original_variable_types", None) or {}
        tags_map = getattr(meta, "missing_user_values", None) or {}
        for pos, col in enumerate(frame.columns):
            var = str(col)
            if var not in accums:
                accums[var] = _ColumnAccum(
                    variable=var,
                    storage_type=storage_map.get(var) or str(frame.iloc[:, pos].dtype),
                    display_format=fmt_map.get(var),
                    labels=norm_labels.get(var),
                    missing_tags=tags_map.get(var) or (),
                )
                order.append(var)
            accums[var].update(frame.iloc[:, pos], release=rel)
    if not order:
        raise _SkippedFile("no_columns")
    return [accums[v] for v in order]


# ---------------------------------------------------------------------------
# Existing country coverage lookup
# ---------------------------------------------------------------------------

def _existing_coverage(
    country: str, countries_dir: Path | None = None
) -> dict[tuple[str, str, Any], str]:
    """Map ``(rel_file, variable.casefold(), code_key) -> 'tier_a'|'tier_b'|'tier_c'``."""
    base = Path(countries_dir or countries_root()) / country / "_"
    covered: dict[tuple[str, str, Any], str] = {}
    tier_a_path = base / mc.GENERATED_FILE
    if tier_a_path.is_file():
        try:
            for (file, var), entry in mc.load_tier_a(tier_a_path).items():
                for code in entry.codes:
                    covered[(file, var.casefold(), mc._code_key(code))] = "tier_a"
        except mc.MissingCodeConfigError:
            pass
    curated_path = base / mc.CURATED_FILE
    if curated_path.is_file():
        try:
            for dec in mc.load_decisions(curated_path):
                label = "tier_b" if dec.tier == "B" else "tier_c"
                for code in dec.codes:
                    covered[(dec.file, dec.variable.casefold(), mc._code_key(code))] = label
        except mc.MissingCodeConfigError:
            pass
    return covered


def _lookup_coverage(
    covered: dict[tuple[str, str, Any], str],
    rel_file: str,
    variable: str,
    code_key: Any,
    token: str,
) -> str | None:
    var_cf = variable.casefold()
    hit = covered.get((rel_file, var_cf, code_key))
    if hit is not None:
        return hit
    for alias_code in _token_source_codes(token):
        hit = covered.get((rel_file, var_cf, alias_code))
        if hit is not None:
            return hit
    return None


# ---------------------------------------------------------------------------
# High-level scan & review artifact writer
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class ScanInput:
    """One file to scan: physical bytes on disk + logical path relative to country."""

    physical_path: Path
    rel_file: str
    fmt: str | None = None
    dictionary: Path | None = None


@dataclass(frozen=True)
class ScanResult:
    country: str
    wave: str
    subdir: str | None
    tier_a_entries: tuple[mc.TierAEntry, ...]
    suspects: tuple[dict[str, Any], ...]
    summary: dict[str, Any]
    review_dir: Path | None = None
    proposed_tier_a_path: Path | None = None
    suspect_candidates_path: Path | None = None
    summary_path: Path | None = None


def _rel_file_for(path: Path, country: str, wave: str, countries_dir: Path) -> str:
    country_dir = (countries_dir / country).resolve()
    try:
        return path.resolve().relative_to(country_dir).as_posix()
    except ValueError:
        return f"{wave}/Data/{path.name}"


def scan_files(
    country: str,
    wave: str,
    files: Sequence[Path | ScanInput],
    *,
    countries_dir: Path | None = None,
    subdir: str | None = None,
) -> ScanResult:
    """Scan ``files`` for Tier-A value labels and Tier-B/C ``[9]+[789]`` suspects."""
    cdir = Path(countries_dir) if countries_dir is not None else countries_root()
    covered = _existing_coverage(country, cdir)
    aliases = _round_number_aliases()

    normalized_inputs: list[ScanInput] = []
    for item in files:
        if isinstance(item, ScanInput):
            normalized_inputs.append(item)
        else:
            p = Path(item)
            normalized_inputs.append(
                ScanInput(physical_path=p, rel_file=_rel_file_for(p, country, wave, cdir))
            )
    normalized_inputs.sort(key=lambda s: s.rel_file)

    tier_a_entries: list[mc.TierAEntry] = []
    tier_a_by_file: dict[str, dict[str, Any]] = {}
    suspects: list[dict[str, Any]] = []
    skipped_files: list[dict[str, str]] = []
    unreadable_files: list[dict[str, str]] = []
    format_missing_totals: Counter[str] = Counter()
    files_scanned = 0

    for item in normalized_inputs:
        try:
            accums, _detected = _scan_one_file(
                item.physical_path,
                item.rel_file,
                fmt=item.fmt,
                dictionary=item.dictionary,
            )
        except _SkippedFile as skip:
            skipped_files.append({"file": item.rel_file, "reason": skip.reason})
            continue
        except Exception as exc:  # noqa: BLE001 -- one corrupt file must not abort scan
            unreadable_files.append({"file": item.rel_file, "error": type(exc).__name__})
            continue

        files_scanned += 1
        for acc in accums:
            format_missing_totals.update(acc.format_missing)

            # Tier A (value-label classified)
            tier_a_numeric_keys: set[Any] = set()
            if acc.tier_a_info is not None:
                entry = mc.TierAEntry(
                    file=item.rel_file,
                    variable=acc.variable,
                    role=acc.tier_a_info["role"],
                    labels=acc.tier_a_info["labels"],
                    codes=acc.tier_a_info["codes"],
                )
                tier_a_entries.append(entry)
                var_cells = sum(acc.tier_a_code_counts.values())
                frec = tier_a_by_file.setdefault(
                    item.rel_file,
                    {
                        "variables": 0,
                        "decode_variables": 0,
                        "keep_variables": 0,
                        "cells": 0,
                        "variable_cells": {},
                    },
                )
                frec["variables"] += 1
                if entry.role == "decode":
                    frec["decode_variables"] += 1
                else:
                    frec["keep_variables"] += 1
                frec["cells"] += int(var_cells)
                frec["variable_cells"][acc.variable] = int(var_cells)
                for code in entry.codes:
                    if not isinstance(code, str):
                        tier_a_numeric_keys.add(mc._code_key(code))

            # Tier B/C suspects ([9]+[789] candidates not already Tier-A labelled)
            if not acc.candidate_counts:
                continue
            screen = _screen(acc.single)
            labelled_keys = {
                mc._code_key(k) for k in acc.labels if not isinstance(k, str)
            }
            mass_points = acc.top_mass_points()
            storage_type = acc.resolved_storage_type()
            storage_width = acc.resolved_storage_width()
            label_set_size = len(acc.labels)

            for raw_val, cnt in sorted(acc.candidate_counts.items()):
                token = screen[raw_val]
                code_key = mc._code_key(raw_val)
                if code_key in tier_a_numeric_keys or any(
                    sc in tier_a_numeric_keys for sc in _token_source_codes(token)
                ):
                    continue

                cand_mass = float(abs(raw_val) * cnt)
                mass_share = (
                    round(cand_mass / acc.field_abs_sum, 6)
                    if acc.field_abs_sum > 0 and math.isfinite(acc.field_abs_sum)
                    else 0.0
                )
                has_label = (code_key in labelled_keys) or any(
                    sc in labelled_keys for sc in _token_source_codes(token)
                )
                is_f32_alias = _is_float32_alias(raw_val, token, acc.single)
                round_alias = aliases.get(token) if acc.single else None
                already = _lookup_coverage(covered, item.rel_file, acc.variable, code_key, token)

                rec: dict[str, Any] = {
                    "file": item.rel_file,
                    "variable": acc.variable,
                    "code": _num_scalar(raw_val),
                    "token": token,
                    "count": int(cnt),
                    "n_nonnull": int(acc.n_nonnull),
                    "n_rows": int(acc.n_rows),
                    "candidate_mass": round(cand_mass, 6),
                    "candidate_mass_share": mass_share,
                    "field_min": float(acc.field_min) if acc.field_min is not None else None,
                    "field_max": float(acc.field_max) if acc.field_max is not None else None,
                    "field_sum": round(float(acc.field_sum), 6),
                    "field_abs_sum": round(float(acc.field_abs_sum), 6),
                    "storage_type": storage_type,
                    "storage_width": storage_width,
                    "has_value_label": bool(has_label),
                    "label_set_size": int(label_set_size),
                    "is_float32_alias": bool(is_f32_alias),
                    "already_covered": already,
                    "top_mass_points": mass_points,
                    "neighbor_counts": acc.neighbor_summary(raw_val),
                }
                if round_alias is not None:
                    rec["round_number_alias"] = int(round_alias)
                suspects.append(rec)

    suspects.sort(
        key=lambda r: (
            -float(r["candidate_mass_share"]),
            -float(r["candidate_mass"]),
            -int(r["count"]),
            str(r["file"]),
            str(r["variable"]),
            float(r["code"]),
        )
    )

    tier_a_decode = sum(1 for e in tier_a_entries if e.role == "decode")
    tier_a_keep = sum(1 for e in tier_a_entries if e.role == "keep")
    tier_a_cells = sum(f["cells"] for f in tier_a_by_file.values())
    suspect_vars = len({(r["file"], r["variable"]) for r in suspects})
    suspect_cells = sum(int(r["count"]) for r in suspects)
    uncovered = sum(1 for r in suspects if r["already_covered"] is None)

    summary = {
        "schema": SCHEMA,
        "country": country,
        "wave": wave,
        "subdir": subdir,
        "files_total": len(normalized_inputs),
        "files_scanned": files_scanned,
        "files_skipped": len(skipped_files),
        "files_unreadable": len(unreadable_files),
        "tier_a": {
            "variables": len(tier_a_entries),
            "decode_variables": tier_a_decode,
            "keep_variables": tier_a_keep,
            "cells": int(tier_a_cells),
            "by_file": {k: tier_a_by_file[k] for k in sorted(tier_a_by_file)},
        },
        "suspects": {
            "candidates": len(suspects),
            "variables": suspect_vars,
            "cells": int(suspect_cells),
            "uncovered_candidates": uncovered,
            "top_mass_share": float(suspects[0]["candidate_mass_share"]) if suspects else 0.0,
        },
        "format_missing": {
            "stata_extended_tags": int(format_missing_totals.get("stata_extended_tags", 0)),
            "stata_legacy_missing": int(format_missing_totals.get("stata_legacy_missing", 0)),
            "spss_user_missing": int(format_missing_totals.get("spss_user_missing", 0)),
        },
        "skipped_files": skipped_files,
        "unreadable_files": unreadable_files,
    }

    return ScanResult(
        country=country,
        wave=wave,
        subdir=subdir,
        tier_a_entries=tuple(tier_a_entries),
        suspects=tuple(suspects),
        summary=summary,
    )


def review_dir_for(
    country: str,
    wave: str,
    *,
    subdir: str | None = None,
    base_dir: Path | None = None,
) -> Path:
    """Default review artifact directory under ``data_root()``."""
    root = Path(base_dir) if base_dir is not None else (data_root() / REVIEW_DIR_NAME)
    target = root / country / wave
    if subdir:
        target = target / subdir
    return target


def _write_text_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def write_review_artifacts(
    result: ScanResult,
    *,
    out_dir: Path | None = None,
    countries_dir: Path | None = None,
) -> ScanResult:
    """Write ``proposed_tier_a.yml``, ``suspect_candidates.yml``, and ``summary.json``.

    Refuses to write inside ``countries_root()`` (config tree is read-only at
    runtime; maintainers commit config explicitly).
    """
    target_dir = (
        Path(out_dir)
        if out_dir is not None
        else review_dir_for(result.country, result.wave, subdir=result.subdir)
    )
    croot = (Path(countries_dir) if countries_dir is not None else countries_root()).resolve()
    resolved = target_dir.resolve()
    if resolved == croot or croot in resolved.parents:
        raise ValueError(
            f"Refusing to write missing-code review artifacts inside countries_root() "
            f"({croot}): {target_dir}"
        )

    target_dir.mkdir(parents=True, exist_ok=True)

    # 1. proposed_tier_a.yml (exact missing_codes_tier_a.yml schema)
    ta = result.summary["tier_a"]
    header_lines = [
        f"PROPOSED Tier-A missing-value codes for {result.country}/{result.wave} (GH #2160).",
        "Review artifact only -- never auto-committed to countries/{C}/_/.",
        f"To regenerate and commit: python scripts/generate_missing_codes.py "
        f"--countries {result.country} --write-tree",
        f"Files scanned: {result.summary['files_scanned']}/{result.summary['files_total']}; "
        f"Tier-A variables: {ta['variables']} (decode={ta['decode_variables']}, "
        f"keep={ta['keep_variables']}); observed Tier-A cells: {ta['cells']}.",
    ]
    if result.summary["unreadable_files"]:
        header_lines.append("UNREADABLE FILES:")
        for u in result.summary["unreadable_files"]:
            header_lines.append(f"  {u['file']} ({u['error']})")
    if result.summary["skipped_files"]:
        header_lines.append("SKIPPED FILES:")
        for s in result.summary["skipped_files"]:
            header_lines.append(f"  {s['file']} ({s['reason']})")

    proposed_path = target_dir / "proposed_tier_a.yml"
    _write_text_atomic(
        proposed_path,
        mc.dump_tier_a(result.tier_a_entries, header="\n".join(header_lines)),
    )
    # Schema self-check: proposed file must parse cleanly through the library loader
    mc.load_tier_a(proposed_path)

    # 2. suspect_candidates.yml
    suspects_payload: dict[str, Any] = {
        "schema": SCHEMA,
        "country": result.country,
        "wave": result.wave,
        "subdir": result.subdir,
        "ranking": "candidate_mass_share",
        "candidates": list(result.suspects),
    }
    suspect_header = (
        f"# Tier-B/C [9]+[789] suspect candidates for {result.country}/{result.wave} (GH #2160).\n"
        "# Ranked by candidate_mass_share = (abs(code) * count) / sum(abs(col)).\n"
        "# Review only -- add adjudicated entries with evidence to countries/{C}/_/missing_codes.yml.\n"
    )
    suspects_path = target_dir / "suspect_candidates.yml"
    _write_text_atomic(
        suspects_path,
        suspect_header
        + yaml.safe_dump(suspects_payload, sort_keys=False, allow_unicode=True),
    )

    # 3. summary.json
    summary_path = target_dir / "summary.json"
    _write_text_atomic(
        summary_path,
        json.dumps(result.summary, indent=2, sort_keys=True, allow_nan=False) + "\n",
    )

    return ScanResult(
        country=result.country,
        wave=result.wave,
        subdir=result.subdir,
        tier_a_entries=result.tier_a_entries,
        suspects=result.suspects,
        summary=result.summary,
        review_dir=target_dir,
        proposed_tier_a_path=proposed_path,
        suspect_candidates_path=suspects_path,
        summary_path=summary_path,
    )


def scan_and_write_review(
    country: str,
    wave: str,
    files: Sequence[Path | ScanInput],
    *,
    countries_dir: Path | None = None,
    subdir: str | None = None,
    out_dir: Path | None = None,
) -> ScanResult:
    """Scan newly landed files and write review artifacts under ``data_root()``."""
    result = scan_files(
        country,
        wave,
        files,
        countries_dir=countries_dir,
        subdir=subdir,
    )
    return write_review_artifacts(result, out_dir=out_dir, countries_dir=countries_dir)


def format_scan_summary(result: ScanResult) -> str:
    """Concise human-readable summary naming artifact location and key counts."""
    s = result.summary
    ta = s["tier_a"]
    su = s["suspects"]
    where = f"{result.country}/{result.wave}" + (f" ({result.subdir})" if result.subdir else "")
    parts = [
        f"Missing-code pre-push scan ({where}): "
        f"scanned {s['files_scanned']}/{s['files_total']} file(s)",
    ]
    if s["files_skipped"] or s["files_unreadable"]:
        parts[0] += f" (skipped={s['files_skipped']}, unreadable={s['files_unreadable']})"
    parts.append(
        f"Tier-A: {ta['variables']} var(s) "
        f"(decode={ta['decode_variables']}, keep={ta['keep_variables']}), "
        f"{ta['cells']} cell(s)"
    )
    suspect_line = (
        f"Tier-B/C suspects: {su['candidates']} candidate(s) across "
        f"{su['variables']} var(s), {su['cells']} cell(s)"
    )
    if su["candidates"]:
        suspect_line += f" (uncovered={su['uncovered_candidates']}, top mass share={su['top_mass_share']:.4f})"
    parts.append(suspect_line)
    if result.review_dir is not None:
        parts.append(f"Review artifacts: {result.review_dir}")
    return "; ".join(parts)

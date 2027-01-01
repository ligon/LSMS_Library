"""Missing-value codes in survey inputs (GH #1983).

A survey file stores "don't know", "refused", "not applicable" and "missing"
as numbers (98, 9999, 99999999 ...) beside the real answers.  Summed or
divided, such a code contaminates every total and price it reaches.  This
module holds the vocabulary, the two configuration files that say which codes
are nonresponse, and the report that says what was decoded.

Three tiers (maintainer rulings on #1983, 2026-12-16/17):

* **Tier A** -- a code whose OWN value label is nonresponse.  No adjudication:
  the label is the evidence.  The label must be, as a whole and after removing
  an echo of its own code, a phrase on a closed list (:func:`tier_a_meanings`).
  Any code qualifies, not only codes in the native-field screen.
* **Tier B** -- a code with no such label that a human has adjudicated, with
  evidence (questionnaire, field maximum, storage width, mass point, an
  impossible value, an issue).  Curated in ``countries/{C}/_/missing_codes.yml``.
* **Tier C** -- suspect, not adjudicated: counted and flagged, never decoded.

**Numbers only** (ruling 2).  A tier-A code is decoded only where it would
reach a table as a NUMBER.  A "Refused" or "Don't know" category stays a
label.  The operational rule (coordinator, 2026-12-17, option (b)): a variable
is decoded only when EVERY value label it carries is tier A -- such a variable
is numeric by its own dictionary.  The verdict is frozen per (file, variable)
as ``role: decode | keep`` in the generated table
``countries/{C}/_/missing_codes_tier_a.yml``, which is written by
``scripts/generate_missing_codes.py`` and never edited by hand.

Both files are folded into ``Wave._input_hash`` BY NAME, and only where they
exist (:func:`config_hash_parts`), so a country without them keeps its hashes.

The report (:func:`missing_code_reports`, stamp key :data:`AUDIT_KEY`) follows
the date parser's carrier (``datetime_parse``): a process-local ledger, an
accessor, a parquet stamp replayed on warm reads, a warning for tier C only,
and its own strict lever ``LSMS_CODES_STRICT``.
"""
from __future__ import annotations

import json
import math
import os
import re
import warnings
from collections.abc import Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import lru_cache, wraps
from pathlib import Path
from typing import Any, Iterable

#: Meanings a nonresponse code may carry.  A compound label ("Don't know /
#: Refused") carries several.
MEANINGS = ('unknown', 'refusal', 'skip', 'missing')
TIERS = ('A', 'B', 'C')
ROLES = ('decode', 'keep')
EVIDENCE_KINDS = ('questionnaire', 'documentation', 'field-maximum', 'storage-width',
                  'mass-point', 'impossible', 'issue')
PAIR_POLICIES = ('keep', 'separate-amount')

#: Curated (tier B/C) decisions, per country, beside ``data_scheme.yml``.
CURATED_FILE = 'missing_codes.yml'
#: Generated tier-A table, per country.  Never edited by hand.
GENERATED_FILE = 'missing_codes_tier_a.yml'
#: Parquet schema-metadata key of the decode report.
AUDIT_KEY = b'lsms_missing_code_audit'

#: The residence-duration columns of ``household_roster`` (CLAUDE.md
#: "MonthsSpent / MonthsAway / WeeksAway").
RESIDENCE_COLUMNS = ('MonthsSpent', 'MonthsAway', 'WeeksAway')
#: The per-person mark: True where the person's residence answer was a
#: missing-value code decoded to NA.  Such a person counts as PRESENT in
#: ``household_characteristics``; a skipped question (a structural NA) does
#: not (maintainer ruling, 2026-12-18: a refusal is not a move-out).
RESIDENCE_MARK = 'ResidenceMissingCode'
#: Key in a decode mask's ``attrs``: per column, the positions (in the read's
#: row order) of cells decoded ONLY as ``skip`` ("not applicable").  Such a cell
#: is a question that was not put, so :func:`residence_mark` leaves it unmarked
#: (PR #2155 review, round 2, finding 1).
SKIP_ONLY_ATTR = 'skip_only'
SCHEMA = 1

_STRICT_ENV = 'LSMS_CODES_STRICT'


class MissingCodeConfigError(Exception):
    """A missing-code configuration entry is malformed or lacks evidence.

    Subclasses ``Exception`` and none of the builtins the derived-table paths
    used to catch, so a refusal is never read as a failed build (GH #1546).
    """


class MissingCodeError(Exception):
    """``LSMS_CODES_STRICT``: a suspect (tier C) code reached a read."""


class SuspectCodeWarning(UserWarning):
    """A suspect (tier C) code reached a read; it was counted, not decoded."""


class ValueLabelWarning(UserWarning):
    """On a read that converts value labels, a decision's stated
    ``value_labels`` text matched no cell while the column holds label text
    nothing explains: the stated text is probably wrong, and the two reads
    then disagree (PR #2155 review, round 2, finding 4)."""


# ---------------------------------------------------------------------------
# Tier A: the closed list
# ---------------------------------------------------------------------------

# A label may repeat its own code, e.g. "98. Ne sait pas", "9999. (Don´t know)",
# "Don't know (98)", "NSP - 99".  Strip only that echo and enclosing marks.
_CODE = r'[-+]?\d+(?:[.,]\d+)?'
_LEAD = re.compile(rf'^\s*(?:{_CODE})\s*(?:[.:)\]=\-–—]+\s*|\s+)')
_TRAIL = re.compile(rf'\s*(?:[-–—:=]\s*)?[(\[]?\s*{_CODE}\s*[)\]]?\s*$')
_WRAP = re.compile(r'^[\s(\[{"\'«“]+|[\s)\]}"\'»”.:;!?]+$')
_SEPARATORS = re.compile(r'\s*(?:/|\\|;|,|\bou\b|\bor\b|\bo\b|&|\+)\s*', re.I)

#: Whole phrases, per meaning.  A label qualifies only when ALL of it, after
#: normalisation, is one phrase or a separator-joined combination of phrases.
#: Bare ``na``/``nr``/``nv`` and "missing year" are deliberately absent: they
#: go to tier B (ruling, 2026-12-17).
TIER_A_PHRASES = {
    'unknown': [r"(?:i )?don'?t know", r"(?:i )?do(?:es)? not know", r"dk", r"unknown",
                r"not known", r"not sure", r"unsure", r"ne sai[st] pas", r"ne conna[iî]t pas",
                r"nsp", r"no s[eé]", r"no sabe", r"n[aã]o (?:sei|sabe)", r"inconnue?"],
    'refusal': [r"refus(?:ed|es|al|e|é|a)?(?: to (?:answer|respond|say))?",
                r"refuse de r[eé]pondre", r"declined(?: to answer)?", r"rechaz[oó]",
                r"se neg[oó]", r"recusa"],
    'skip': [r"not applicable", r"inapplicable", r"inap", r"n/a", r"n\.a\.?", r"sans objet",
             r"non applicable", r"non[- ]concern[eé]e?", r"no aplica", r"n[aã]o aplic[aá]vel",
             r"skip(?:ped)?"],
    'missing': [r"missing(?: (?:data|value))?", r"valeur manquante", r"manquante?",
                r"not stated", r"not reported", r"not specified", r"no answer", r"no response",
                r"non r[eé]ponse", r"non renseign[eé]e?", r"non d[eé]clar[eé]e?",
                r"sin respuesta", r"no responde"],
}
_A_TERMS = {kind: re.compile('(?:' + '|'.join(v) + ')', re.I)
            for kind, v in TIER_A_PHRASES.items()}
_INSTRUCTION = re.compile(
    r"\(?\s*(?:do not read(?: aloud)?|ne pas lire|n[aã]o ler|no leer)\s*\)?\s*:?", re.I)
_APOSTROPHES = re.compile(r"Â?´|[’`]")
_ECHO = re.compile(rf'^\s*({_CODE})(?!\w)|[(\[\s]({_CODE})\s*[)\]]?\s*$')


def _normalized(label: str) -> str:
    text = label.strip()
    for _ in range(2):
        text = _LEAD.sub('', text, count=1)
        text = _TRAIL.sub('', text, count=1)
        text = _WRAP.sub('', text)
    return text.strip()


def _echo_mismatch(label: str, code: Any) -> bool:
    """A label that repeats a number other than its own stored code."""
    m = _ECHO.search(label)
    if not m:
        return False
    try:
        echoed = float((m.group(1) or m.group(2)).replace(',', '.'))
        return not math.isclose(echoed, float(code), rel_tol=0, abs_tol=1e-6)
    except (TypeError, ValueError):
        return True


def tier_a_meanings(label: Any, code: Any = None) -> tuple[str, ...] | None:
    """The meanings of a tier-A label, or None when the label is not tier A.

    ``code`` is the stored code the label belongs to; a label that echoes a
    different number ("98. Don't know" on code 99) is refused.
    """
    if not isinstance(label, str):
        return None
    if code is not None and _echo_mismatch(label, code):
        return None
    text = _APOSTROPHES.sub("'", label)
    text = _INSTRUCTION.sub(' ', text)
    text = re.sub(r'(?<!\w)n\s*/\s*a(?!\w)', 'n.a.', text, flags=re.I)  # not a separator
    text = re.sub(r'\s+', ' ', _normalized(text)).strip(' /,;-–—')
    if not text:
        return None
    for kind, term in _A_TERMS.items():
        if term.fullmatch(text):
            return (kind,)
    kinds = []
    for part in _SEPARATORS.split(text):
        part = _WRAP.sub('', part).strip()
        if not part:
            continue
        kind = next((k for k, t in _A_TERMS.items() if t.fullmatch(part)), None)
        if kind is None:
            return None
        kinds.append(kind)
    return tuple(dict.fromkeys(kinds)) or None


def classify_dictionary(labels: dict[Any, Any]) -> dict[str, Any] | None:
    """Tier-A codes of one variable's value-label set, with its role.

    Returns None when no label is tier A.  Otherwise ``role`` is ``decode``
    when every label is tier A (rule (b)) and ``keep`` otherwise.  Stata
    missing tags (``'.a'`` ... ``'.z'``) are format-defined missing: listed,
    but they never make a variable ``decode`` on their own.
    """
    codes: dict[Any, tuple[str, ...]] = {}
    substantive = 0
    values = 0
    for code, label in labels.items():
        tag = _is_tag(code)
        if not tag:
            values += 1
        meanings = tier_a_meanings(label, None if tag else code)
        if meanings:
            codes[_code_key(code)] = meanings
        elif not tag:
            substantive += 1
    if not codes:
        return None
    role = 'decode' if substantive == 0 and values > 0 and any(
        not _is_tag(c) for c in codes) else 'keep'
    return dict(role=role, labels=len(labels), codes=codes)


def _is_tag(code: Any) -> bool:
    return isinstance(code, str) and re.fullmatch(r'\.?[a-z]', code.strip()) is not None


def _code_key(code: Any) -> Any:
    """A stable YAML key: int when integral, float otherwise, '.x' for a tag."""
    if _is_tag(code):
        return '.' + code.strip().lstrip('.')
    if isinstance(code, bool):
        return int(code)
    if isinstance(code, (int,)):
        return int(code)
    try:
        value = float(code)
    except (TypeError, ValueError):
        return str(code)
    if math.isfinite(value) and value.is_integer():
        return int(value)
    return value


# ---------------------------------------------------------------------------
# Reading a file's value labels (generator and acquisition hook)
# ---------------------------------------------------------------------------

def read_value_labels(path: str | os.PathLike,
                      fmt: str | None = None) -> dict[str, dict[Any, str]]:
    """``{variable: {code: label}}`` from a Stata or SPSS file's dictionary.

    Metadata only; no data are read.  ``fmt`` (``'.dta'``, ``'.sav'`` ...)
    overrides the suffix, for a content-addressed blob.  Stata missing tags
    come back as ``'.a'`` ... ``'.z'``.  Stata releases 104/105/108 go through
    pandas' reader, because ReadStat can leave their label assignments
    unresolved (the scanner's legacy route, ``bench/sentinel_audit``).  Other
    formats carry no dictionary and return {}.
    """
    import pyreadstat
    path = Path(path)
    ext = (fmt or path.suffix).lower()
    if ext == '.dta':
        from .local_tools import _stata_release
        with path.open('rb') as src:
            release = _stata_release(src.read(128))
        if release in (104, 105, 108):
            from pandas.io.stata import StataReader
            with StataReader(path, convert_categoricals=False) as reader:
                reader.variable_labels()  # opens the header
                names = reader._varlist
                sets = reader.value_labels()
                assigned = dict(zip(names, reader._lbllist))
            return {n: dict(sets[assigned[n]]) for n in names
                    if assigned.get(n) and assigned[n] in sets}
        reader = pyreadstat.read_dta
    elif ext in ('.sav', '.zsav'):
        reader = pyreadstat.read_sav
    elif ext == '.por':
        reader = pyreadstat.read_por
    else:
        return {}
    options = dict(metadataonly=True, user_missing=True)
    try:
        _, meta = reader(str(path), **options)
    except Exception:  # pyreadstat raises its own errors on an old encoding
        _, meta = reader(str(path), encoding='latin1', **options)
    out: dict[str, dict[Any, str]] = {}
    for variable, labels in (meta.variable_value_labels or {}).items():
        out[variable] = {(('.' + k) if isinstance(k, str) and len(k) == 1 else k): v
                         for k, v in labels.items()}
    return out


# ---------------------------------------------------------------------------
# The generated tier-A table
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class TierAEntry:
    file: str
    variable: str
    role: str
    labels: int
    codes: dict  # code -> tuple of meanings


def _meanings(value: Any, where: str) -> tuple[str, ...]:
    items = [value] if isinstance(value, str) else list(value or ())
    if not items:
        raise MissingCodeConfigError(f'{where}: no meaning')
    for item in items:
        if item not in MEANINGS:
            raise MissingCodeConfigError(
                f'{where}: meaning {item!r} is not one of {MEANINGS}')
    return tuple(dict.fromkeys(items))


def load_tier_a(path: str | os.PathLike) -> dict[tuple[str, str], TierAEntry]:
    """Read and validate a generated ``missing_codes_tier_a.yml``."""
    import yaml
    path = Path(path)
    raw = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
    if raw.get('schema') != SCHEMA:
        raise MissingCodeConfigError(f'{path}: schema {raw.get("schema")!r}, expected {SCHEMA}')
    out: dict[tuple[str, str], TierAEntry] = {}
    for file, variables in (raw.get('files') or {}).items():
        for variable, spec in (variables or {}).items():
            where = f'{path}: {file} {variable}'
            if not isinstance(spec, dict) or set(spec) - {'role', 'labels', 'codes'}:
                raise MissingCodeConfigError(f'{where}: expected role, labels, codes')
            if spec.get('role') not in ROLES:
                raise MissingCodeConfigError(f'{where}: role {spec.get("role")!r}')
            codes = spec.get('codes') or {}
            if not codes:
                raise MissingCodeConfigError(f'{where}: no codes')
            out[(file, variable)] = TierAEntry(
                file, variable, spec['role'], int(spec.get('labels') or 0),
                {_code_key(k): _meanings(v, where) for k, v in codes.items()})
    return out


def dump_tier_a(entries: Iterable[TierAEntry], header: str = '') -> str:
    """Serialise entries, one flow-style line per variable, sorted."""
    by_file: dict[str, list[TierAEntry]] = {}
    for e in entries:
        by_file.setdefault(e.file, []).append(e)
    lines = [f'# {line}'.rstrip() for line in header.splitlines()]
    lines += [f'schema: {SCHEMA}', 'files:']
    if not by_file:
        lines[-1] = 'files: {}'
    for file in sorted(by_file):
        lines.append(f'  {json.dumps(file, ensure_ascii=False)}:')
        for e in sorted(by_file[file], key=lambda e: e.variable):
            codes = ', '.join(
                f'{_yaml_key(c)}: {_yaml_meanings(m)}'
                for c, m in sorted(e.codes.items(), key=lambda kv: _sort_key(kv[0])))
            lines.append(f'    {json.dumps(e.variable, ensure_ascii=False)}: '
                         f'{{role: {e.role}, labels: {e.labels}, codes: {{{codes}}}}}')
    return '\n'.join(lines) + '\n'


def _yaml_key(code: Any) -> str:
    if isinstance(code, str):
        return json.dumps(code)
    return repr(code) if isinstance(code, float) else str(code)


def _yaml_meanings(m: tuple[str, ...]) -> str:
    return m[0] if len(m) == 1 else '[' + ', '.join(m) + ']'


def _sort_key(code: Any):
    return (1, code) if isinstance(code, str) else (0, float(code))


# ---------------------------------------------------------------------------
# Curated decisions (tier B / C)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Decision:
    file: str
    variable: str
    codes: tuple
    meanings: tuple[str, ...]
    tier: str
    evidence: tuple
    when: dict | None = None
    pair: dict | None = None      # documentation: the wave hook acts on it, not this module
    served: Any = None
    #: ``{code: label text, or None}``: what a code reads as on a read that
    #: converts value labels.  Needed only when the decision's variable
    #: carries a label that is not tier A (see :func:`decode`).
    value_labels: dict | None = None


_DECISION_KEYS = {'file', 'variable', 'codes', 'meaning', 'tier', 'evidence', 'when',
                  'pair', 'served', 'note', 'value_labels'}


def _decision_code(code: Any, where: str) -> Any:
    """A curated code: a finite number.  ``true`` is not 1, a string is not
    a code the decode can find (it matches numbers), and NaN matches nothing."""
    if isinstance(code, bool) or not isinstance(code, (int, float)) \
            or not math.isfinite(float(code)):
        raise MissingCodeConfigError(
            f'{where}: code {code!r} is not a finite number; a decision decodes numbers')
    return _code_key(code)


def load_decisions(path: str | os.PathLike) -> tuple[Decision, ...]:
    """Read and validate a curated ``missing_codes.yml``.

    Every entry needs evidence: a non-empty list of ``{kind, locator}`` with
    ``kind`` from :data:`EVIDENCE_KINDS`.  An entry without it is refused --
    an unevidenced "this is missing" is as unfalsifiable as an unevidenced
    "not asked" (CLAUDE.md, absent verdicts).
    """
    import yaml
    path = Path(path)
    raw = yaml.safe_load(path.read_text(encoding='utf-8')) or {}
    if not isinstance(raw, dict):
        raise MissingCodeConfigError(
            f'{path}: the top level must be a mapping with one key, decisions')
    if set(raw) - {'decisions'}:
        raise MissingCodeConfigError(f'{path}: unknown top-level keys {sorted(set(raw) - {"decisions"})}')
    entries = raw.get('decisions') or ()
    if not isinstance(entries, list):
        raise MissingCodeConfigError(f'{path}: decisions must be a list')
    out = []
    for i, entry in enumerate(entries):
        where = f'{path}: decision {i}'
        if not isinstance(entry, dict):
            raise MissingCodeConfigError(f'{where}: not a mapping')
        unknown = set(entry) - _DECISION_KEYS
        if unknown:
            raise MissingCodeConfigError(f'{where}: unknown keys {sorted(unknown)}')
        for key in ('file', 'variable', 'codes', 'meaning', 'tier'):
            if entry.get(key) in (None, '', []):
                raise MissingCodeConfigError(f'{where}: missing {key!r}')
        where = f'{path}: {entry["file"]} {entry["variable"]}'
        if entry['tier'] not in ('B', 'C'):
            raise MissingCodeConfigError(
                f'{where}: tier {entry["tier"]!r}; a curated decision is B or C '
                '(tier A is generated)')
        evidence = entry.get('evidence')
        if not evidence:
            raise MissingCodeConfigError(f'{where}: no evidence; a decision must cite it')
        if not isinstance(evidence, list):
            raise MissingCodeConfigError(f'{where}: evidence must be a list')
        for ev in evidence:
            if not isinstance(ev, dict) or ev.get('kind') not in EVIDENCE_KINDS \
                    or not ev.get('locator'):
                raise MissingCodeConfigError(
                    f'{where}: evidence {ev!r} needs kind in {EVIDENCE_KINDS} and a locator')
        codes = entry['codes'] if isinstance(entry['codes'], list) else [entry['codes']]
        codes = tuple(_decision_code(c, where) for c in codes)
        when = entry.get('when')
        if when is not None and (not isinstance(when, dict) or set(when) != {'variable', 'equals'}):
            raise MissingCodeConfigError(f'{where}: when needs exactly variable and equals')
        if when is not None:
            _decision_code(when['equals'], f'{where}: when')
        labels = entry.get('value_labels')
        if labels is not None:
            if not isinstance(labels, dict):
                raise MissingCodeConfigError(f'{where}: value_labels must map a code to its label')
            labels = {_decision_code(k, f'{where}: value_labels'): v for k, v in labels.items()}
            stray = set(labels) - set(codes)
            if stray:
                raise MissingCodeConfigError(
                    f'{where}: value_labels names {sorted(stray)}, not codes of this decision')
            bad = [v for v in labels.values() if v is not None and (not isinstance(v, str) or not v)]
            if bad:
                raise MissingCodeConfigError(
                    f'{where}: value_labels values are label texts, or null for no label')
        pair = entry.get('pair')
        if pair is not None and (not isinstance(pair, dict) or set(pair) != {'variable', 'policy'}
                                 or pair['policy'] not in PAIR_POLICIES):
            raise MissingCodeConfigError(
                f'{where}: pair needs variable and policy in {PAIR_POLICIES}')
        out.append(Decision(str(entry['file']), str(entry['variable']), codes,
                            _meanings(entry['meaning'], where), entry['tier'],
                            tuple(dict(ev) for ev in evidence), when, pair,
                            entry.get('served'), labels))
    return tuple(out)


# ---------------------------------------------------------------------------
# Hashing, by name
# ---------------------------------------------------------------------------

def config_hash_parts(country_dir: str | os.PathLike) -> list[str]:
    """Hash parts for ``Wave._input_hash``: one per missing-code file PRESENT.

    Absent files contribute nothing, so a country without them keeps every
    hash it had (measured: 0 of 456 table and 0 of 1,909 non-None wave hashes;
    one file in Nigeria moves all 21 Nigeria tables and 210 waves, nothing
    else -- .coder/ledger/1983-missing-codes-census/hash_probe_byname.json).
    """
    parts = []
    base = Path(country_dir) / '_'
    for name in (CURATED_FILE, GENERATED_FILE):
        p = base / name
        if p.is_file():
            from .local_tools import cached_file_hash  # as the neighbouring binp: parts
            parts.append(f'mcodes:{name}=' + (cached_file_hash(p) or 'none'))
    return parts


# ---------------------------------------------------------------------------
# The report: ledger, accessor, stamp, replay, strict lever
# ---------------------------------------------------------------------------

# Process-local LOG, not a build constant (cf. datetime_parse._DATETIME_LEDGER).
_MISSING_CODE_LEDGER: dict[tuple[str, str], list[dict[str, Any]]] = {}

_REPORT_KEYS = ('country', 'table', 'wave', 'file', 'variable', 'code', 'meanings',
                'tier', 'cells', 'site', 'served', 'label')


def codes_strict() -> bool:
    return os.environ.get(_STRICT_ENV, '').strip().lower() in {'1', 'true', 'yes'}


def _ledger_key(report: dict) -> tuple[str, str]:
    return (str(report.get('country') or '?'), str(report.get('table') or '?'))


def _format(report: dict) -> str:
    where = '/'.join(str(report[k]) for k in ('country', 'table', 'wave', 'file', 'variable')
                     if report.get(k))
    origin = ' (replayed from the parquet stamp)' if report.get('from_cache') else ''
    return (f'{where}: {report.get("cells")} cell(s) hold suspect code '
            f'{report.get("code")!r} (tier C, {"/".join(report.get("meanings") or ())}); '
            f'counted, not decoded{origin}.')


def _emit(report: dict) -> None:
    if report.get('tier') != 'C' or not int(report.get('cells') or 0):
        return
    msg = _format(report)
    if codes_strict():
        raise MissingCodeError(msg)
    warnings.warn(SuspectCodeWarning(msg), stacklevel=3)


def file_report(report: dict[str, Any], *, emit: bool = True) -> None:
    """File one decode (or count) and warn/raise for tier C."""
    report = {k: report.get(k) for k in _REPORT_KEYS} | (
        {'from_cache': True} if report.get('from_cache') else {})
    if isinstance(report.get('meanings'), str):
        report['meanings'] = (report['meanings'],)
    report['meanings'] = list(report.get('meanings') or ())
    bare = {k: v for k, v in report.items() if k != 'from_cache'}
    call = _CALL.get()
    for log in (_MISSING_CODE_LEDGER,) if call is None else (_MISSING_CODE_LEDGER, call):
        existing = log.setdefault(_ledger_key(report), [])
        if not any({k: v for k, v in r.items() if k != 'from_cache'} == bare
                   for r in existing):
            existing.append(report)
    if emit:
        _emit(report)


def missing_code_reports(country: str | None = None,
                         table: str | None = None) -> list[dict]:
    """Missing-code reports filed during this process (GH #1983).

    Twin of ``datetime_parse.datetime_reports`` and
    ``null_read_audit.null_read_reports``.  A report replayed from a parquet's
    stamp carries ``from_cache=True``.
    """
    out: list[dict] = []
    for (c, t), reports in _MISSING_CODE_LEDGER.items():
        if country is not None and c != country:
            continue
        if table is not None and t != table:
            continue
        out.extend(reports)
    return out


def has_reports(country: str, table: str) -> bool:
    """Whether the Country table call now running has filed any report for
    ``(country, table)``.  False outside a call: a frame's summary describes
    the reads of the call that served it, never what the process read
    earlier (GH #1983, coordinator decision 2026-12-18)."""
    call = _CALL.get()
    return call is not None and bool(call.get((country, table)))


def _clear_missing_code_reports() -> None:
    """Drop every filed report.  For tests only."""
    global _PENDING_OWNER
    _MISSING_CODE_LEDGER.clear()
    _PENDING.clear()
    _PENDING_OWNER = None


def encode_audit(reports: Iterable[dict]) -> bytes:
    """The parquet stamp value for ``reports`` (stable, sorted JSON)."""
    rows = [{k: r.get(k) for k in _REPORT_KEYS} for r in reports]
    rows.sort(key=lambda r: json.dumps(r, sort_keys=True, default=str))
    return json.dumps(rows, sort_keys=True, default=str).encode()


def decode_audit(value: bytes | str | None) -> list[dict]:
    if not value:
        return []
    try:
        rows = json.loads(value)
    except (TypeError, ValueError):
        return []
    return [r for r in rows if isinstance(r, dict)] if isinstance(rows, list) else []


def wave_folders(country) -> dict[str, str]:
    """``{wave: source folder}`` for a ``Country``: the ``all_waves`` argument
    of the replay and summary functions, so a report labelled with a folder
    (Nigeria's ``2010-11`` holds rounds ``2010Q3``/``2011Q1``; Tanzania's
    ``2008-15`` four waves) is kept exactly when a requested wave reads it."""
    folders = getattr(country, 'wave_folder_map', None) or {}
    return {str(w): str(folders.get(w, w)) for w in getattr(country, 'waves', None) or ()}


def _outside(r: dict, keep, all_waves) -> bool:
    """A report about a wave the request did not ask for.

    ``all_waves`` is the country's waves, or ``wave_folders(country)``.  With
    the mapping, a report labelled with a source folder is outside when no
    requested wave maps to that folder.  A label that is neither a wave nor a
    known folder is never filtered out.
    """
    w = r.get('wave')
    if keep is None or not w or str(w) in keep:
        return False
    if all_waves is None:
        return True
    w = str(w)
    if isinstance(all_waves, Mapping):
        if w in all_waves:
            return True
        if w in set(all_waves.values()):
            return w not in {all_waves.get(k, k) for k in keep}
        return False
    return w in {str(x) for x in all_waves}


def replay_missing_code_audit(reports: Iterable[dict], country: str, table: str,
                              wave: str | None = None, waves=None, all_waves=None) -> None:
    """Re-file and re-emit reports stamped into a parquet by its cold build.

    ``wave`` fills a report naming none; ``waves`` keeps only reports about
    those waves (or naming none, or naming a label outside ``all_waves``), as
    the date and grain replays do (GH #1512).
    """
    keep = None if waves is None else {str(w) for w in waves}
    for r in reports or ():
        r = dict(r)
        r['country'] = country
        r['table'] = table
        if wave is not None and not r.get('wave'):
            r['wave'] = wave
        if _outside(r, keep, all_waves):
            continue
        r['from_cache'] = True
        file_report(r)



# ---------------------------------------------------------------------------
# The decode (get_dataframe)
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _FileSpec:
    """Everything decided about one source file."""
    tier_a: tuple            # TierAEntry with role decode
    decisions: tuple         # curated Decision (tier B and C)
    keep: tuple = ()         # TierAEntry with role keep (read for when: in label mode)


def _stat_key(path: Path):
    try:
        st = path.stat()
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


@lru_cache(maxsize=256)
def _load_country(country_dir: str, generated_key, curated_key) -> dict[str, _FileSpec]:
    base = Path(country_dir) / '_'
    tier_a: dict[str, list] = {}
    keep: dict[str, list] = {}
    decisions: dict[str, list] = {}
    if generated_key is not None:
        for (file, _), entry in load_tier_a(base / GENERATED_FILE).items():
            (tier_a if entry.role == 'decode' else keep).setdefault(file, []).append(entry)
    if curated_key is not None:
        seen = set()
        for d in load_decisions(base / CURATED_FILE):
            for code in d.codes:
                key = (d.file, d.variable, code, json.dumps(d.when, sort_keys=True, default=str))
                if key in seen:
                    raise MissingCodeConfigError(
                        f'{base / CURATED_FILE}: {d.file} {d.variable} code {code} decided twice')
                seen.add(key)
            for entry in [*tier_a.get(d.file, ()), *keep.get(d.file, ())]:
                if entry.variable == d.variable and set(map(_code_key, entry.codes)) & set(map(_code_key, d.codes)):
                    raise MissingCodeConfigError(
                        f'{base / CURATED_FILE}: {d.file} {d.variable}: a labelled code is '
                        'tier A and lives in the generated table, never in the curated one')
            decisions.setdefault(d.file, []).append(d)
    return {f: _FileSpec(tuple(tier_a.get(f, ())), tuple(decisions.get(f, ())),
                         tuple(keep.get(f, ())))
            for f in set(tier_a) | set(decisions)}


def country_specs(country: str) -> dict[str, _FileSpec]:
    """``{file relative to the country dir: _FileSpec}`` for ``country``."""
    from .paths import countries_root
    cdir = Path(countries_root()) / country
    return _load_country(str(cdir), _stat_key(cdir / '_' / GENERATED_FILE),
                         _stat_key(cdir / '_' / CURATED_FILE))


def locate(fn: Any) -> tuple[str, str] | None:
    """``(country, file relative to the country dir)`` for a source path."""
    if not isinstance(fn, (str, os.PathLike)):
        return None
    from .paths import countries_root
    root = os.path.realpath(str(countries_root()))
    full = os.path.realpath(os.fspath(fn))
    if not full.startswith(root + os.sep):
        root = os.path.normpath(os.path.abspath(str(countries_root())))
        full = os.path.normpath(os.path.abspath(os.fspath(fn)))
        if not full.startswith(root + os.sep):
            return None
    parts = full[len(root) + 1:].split(os.sep)
    if len(parts) < 2:
        return None
    return parts[0], '/'.join(parts[1:])


def _column(df, variable: str):
    if variable in df.columns:
        return variable
    folded = variable.casefold()
    hits = [c for c in df.columns if isinstance(c, str) and c.casefold() == folded]
    return hits[0] if len(hits) == 1 else None


def _stored_as(codes, ftype, listed=()):
    """``{alternate: code}``: the value each code is stored as in a float type
    narrower than float64 (``ftype``), where that differs from the code.

    A float32 column cannot hold 99889988; it stores 99889984 (ruling 1 on
    #1983 counts a code's single-precision representation as the code).  An
    alternate is dropped when it is itself a listed code (Mali lists
    9999.900390625 beside 9999.9, so that code decodes those cells), and when
    two listed codes share it (99999998 and 99999999 are both 1e8 in float32,
    which is also an ordinary number): such a cell is left as stored.
    """
    import numpy as np
    listed = {float(c) for c in (*listed, *codes) if not isinstance(c, str)}
    shared: dict[float, set] = {}
    with np.errstate(over='ignore', invalid='ignore'):
        for c in listed:
            a = float(ftype(c))
            if math.isfinite(a) and a != c:
                shared.setdefault(a, set()).add(c)
    out = {}
    for c in codes:
        if isinstance(c, str):
            continue
        with np.errstate(over='ignore', invalid='ignore'):
            a = float(ftype(float(c)))
        if len(shared.get(a, ())) == 1 and a not in listed:
            out[a] = c
    return out


def _narrow_float(dtype):
    """The numpy scalar type of a float dtype narrower than float64, else None."""
    import numpy as np
    try:
        dt = np.dtype(getattr(dtype, 'numpy_dtype', dtype))
    except TypeError:
        return None
    return dt.type if dt.kind == 'f' and dt.itemsize < 8 else None


def _numeric_hits(series, codes, listed=()):
    """Cells holding one of ``codes`` as a number, in the precision stored.

    A cell of a float32 (or float16) column, or a float32 scalar in an object
    column (a label read replaces labelled codes and leaves the rest), also
    matches the code's value in that precision (:func:`_stored_as`).
    ``listed`` is every code of the entry, for the alternates' exclusions.
    """
    import numpy as np
    import pandas as pd
    if not codes:
        return pd.Series(False, index=series.index)
    values = [float(c) for c in codes if not isinstance(c, str)]
    if not values:
        return pd.Series(False, index=series.index)
    if isinstance(series.dtype, pd.CategoricalDtype):
        cats = pd.Series(series.cat.categories)
        hit_cats = set(cats[_numeric_hits(cats, codes, listed).to_numpy()])
        return series.isin(hit_cats).fillna(False).astype(bool)
    if series.dtype.kind in 'iuf':
        arr = series.to_numpy(dtype=float, na_value=np.nan)
        hit = np.isin(arr, values)
        narrow = _narrow_float(series.dtype)
        if narrow is not None:
            alts = list(_stored_as(codes, narrow, listed))
            if alts:
                hit = hit | np.isin(arr, alts)
        return pd.Series(hit, index=series.index)
    obj = series.astype(object)
    num = pd.to_numeric(obj.where(obj.map(lambda v: not isinstance(v, str))), errors='coerce')
    hit = num.isin(values).fillna(False).astype(bool)
    for narrow in (np.float32, np.float16):
        alts = list(_stored_as(codes, narrow, listed))
        if not alts:
            continue
        is_narrow = obj.map(lambda v, t=narrow: isinstance(v, t)).astype(bool)
        if is_narrow.any():
            hit = hit | (is_narrow & num.isin(alts).fillna(False).astype(bool))
    return hit


def _label_texts(series) -> list:
    """The label texts a column holds: its string values (a read that
    converts value labels writes them in place of the labelled codes)."""
    import pandas as pd
    if series.dtype.kind in 'iufb':
        return []
    values = series.cat.categories if isinstance(series.dtype, pd.CategoricalDtype) \
        else pd.unique(series.dropna().astype(object))
    return [v for v in values if isinstance(v, str)]


def _label_hits(series):
    """Cells holding a tier-A label text, with the label's meanings.

    Only used on a variable whose every label is tier A (role ``decode``),
    so a substituted label can only be nonresponse.
    """
    import pandas as pd
    if series.dtype.kind in 'iufb':
        return pd.Series(False, index=series.index), {}
    values = series.cat.categories if isinstance(series.dtype, pd.CategoricalDtype) \
        else pd.unique(series.dropna().astype(object))
    meanings = {v: tier_a_meanings(v) for v in values if isinstance(v, str)}
    meanings = {v: m for v, m in meanings.items() if m}
    if not meanings:
        return pd.Series(False, index=series.index), {}
    return series.isin(list(meanings)).fillna(False).astype(bool), meanings


def _when_hits(raw, spec, d, country, file):
    """Cells where a decision's ``when:`` companion holds its code.

    Read on the frame as given.  A companion read as value labels is matched
    through the generated table: its code must be tier A there, and the only
    code of the variable with that meaning, so the label text identifies it.
    """
    import pandas as pd
    wcol = _column(raw, d.when['variable'])
    if wcol is None:
        raise MissingCodeConfigError(
            f'{country}/{file}: when: variable {d.when["variable"]!r} is not in the file')
    s = raw[wcol]
    hits = _numeric_hits(s, [d.when['equals']])
    labelled = (isinstance(s.dtype, pd.CategoricalDtype)
                or (s.dtype == object and s.map(lambda v: isinstance(v, str)).any()))
    if not labelled:
        return hits
    entry = next((e for e in spec.keep + spec.tier_a if e.variable == d.when['variable']), None)
    meanings = None if entry is None else entry.codes.get(_code_key(d.when['equals']),
                                                          entry.codes.get(d.when['equals']))
    same = [] if meanings is None else [c for c, m in entry.codes.items() if set(m) == set(meanings)]
    if len(same) != 1:
        raise MissingCodeConfigError(
            f'{country}/{file}: when: {wcol} was read as value labels and code '
            f'{d.when["equals"]} cannot be identified by its label; read the file '
            'with convert_categoricals=False')
    text = s.astype(object).map(lambda v: isinstance(v, str) and tier_a_meanings(v) is not None
                                and set(tier_a_meanings(v)) == set(meanings))
    return hits | text.fillna(False).astype(bool)


def decode(frame, country: str, file: str, *, specs=None, copy: bool = True):
    """Decode one source frame.  Returns ``(frame, mask, reports)``.

    ``mask`` is an index-aligned boolean frame over the decoded columns
    (``None`` when nothing was decoded); its ``attrs[SKIP_ONLY_ATTR]`` names
    the cells decoded only as ``skip``.  ``reports`` are unfiled.  Tier A
    (role decode) and tier B cells become NA; tier C cells are counted only.
    A ``when:`` condition is evaluated on the frame as given, before any
    decode, so it reads the companion variable's code.
    """
    import numpy as np
    import pandas as pd
    spec = (country_specs(country) if specs is None else specs).get(file)
    if spec is None:
        return frame, None, []
    raw = frame
    masks: dict[str, Any] = {}
    answered: dict[str, Any] = {}  # cells decoded with a meaning other than skip
    served_hits: list = []        # (column, hit, served) for a decision serving a value
    reports = []

    def add(col, hit, report):
        n = int(hit.sum())
        if not n:
            return
        if report['tier'] != 'C':
            masks[col] = hit if col not in masks else (masks[col] | hit)
            meanings = set(report.get('meanings') or ())
            if not (meanings and meanings <= {'skip'}):
                answered[col] = hit if col not in answered else (answered[col] | hit)
            if report.get('served') is not None:
                served_hits.append((col, hit, report['served']))
        reports.append(dict(report, cells=n))

    for entry in spec.tier_a:
        col = _column(raw, entry.variable)
        if col is None:
            continue
        s = raw[col]
        numeric = {c: m for c, m in entry.codes.items() if not isinstance(c, str)}
        for code, meanings in numeric.items():
            add(col, _numeric_hits(s, [code], numeric),
                dict(country=country, file=file, variable=entry.variable, code=code,
                     meanings=list(meanings), tier='A', site='decode'))
        hit, labels = _label_hits(s)
        for text, meanings in labels.items():
            same = [c for c, m in numeric.items() if set(m) == set(meanings)]
            add(col, s.eq(text).fillna(False).astype(bool) & hit,
                dict(country=country, file=file, variable=entry.variable,
                     code=same[0] if len(same) == 1 else None,
                     meanings=list(meanings), tier='A', site='decode-label', label=text))
    for d in spec.decisions:
        col = _column(raw, d.variable)
        if col is None:
            # A decision that can find nothing is a configuration error, as a
            # wrong when: variable is (PR #2155 review, finding 2a).
            raise MissingCodeConfigError(
                f'{country}/{file}: decision variable {d.variable!r} is not in the file '
                f'(codes {list(d.codes)}); correct _/missing_codes.yml.  A caller that '
                "reads a column subset must read the decision's variable too")
        s = raw[col]
        cond = None if d.when is None else _when_hits(raw, spec, d, country, file)
        texts = _label_texts(s)
        labels = d.value_labels or {}
        for code in d.codes:
            hit = _numeric_hits(s, [code], d.codes)
            found = bool(hit.any())
            if texts and code not in labels and not hit.any() \
                    and any(tier_a_meanings(t) is None for t in texts):
                # Read as value labels: a labelled code is now its label text,
                # which the numeric match cannot see, so this read would serve
                # what the code-preserving read decodes (finding 2b).  The
                # decision must say what the code reads as; else refuse.
                raise MissingCodeConfigError(
                    f'{country}/{file}: {col} was read as value labels, holds label text '
                    f'that is not tier A, and holds code {code} nowhere as a number.  If '
                    f'{code} is labelled its cells are text now: state its label in the '
                    f'decision (value_labels: {{{code}: <label>}}, or null when it has '
                    'none), or read the file with convert_categoricals=False')
            report = dict(country=country, file=file, variable=d.variable, code=code,
                          meanings=list(d.meanings), tier=d.tier, served=d.served)
            if cond is not None:
                hit = hit & cond
            add(col, hit, dict(report, site='decode'))
            label = labels.get(code)
            if label is not None and texts:
                lhit = s.eq(label).fillna(False).astype(bool)
                found = found or bool(lhit.any())
                if cond is not None:
                    lhit = lhit & cond
                add(col, lhit, dict(report, site='decode-label', label=label))
                if not found:
                    _warn_unmatched_label(country, file, col, spec, code, label, texts)
    if not masks:
        return frame, None, reports
    out = frame.copy() if copy else frame
    for col, hit in masks.items():
        s = out[col]
        if any(c == col for c, _, _ in served_hits):
            s = s.astype(object).where(~hit, float('nan'))
            for c, h, value in served_hits:
                if c == col:
                    s = s.where(~h, value)
            out[col] = s
        elif isinstance(s.dtype, pd.CategoricalDtype):
            out[col] = s.where(~hit)
        elif s.dtype == object:
            # NaN, as the reader serves a format-defined missing cell here.
            out[col] = s.where(~hit, float('nan'))
        else:
            out[col] = s.mask(hit)
    mask = pd.DataFrame(masks, index=frame.index)
    skip_only = {}
    for col, hit in masks.items():
        only = hit if col not in answered else (hit & ~answered[col])
        where = np.flatnonzero(only.to_numpy(dtype=bool))
        if where.size:
            skip_only[col] = tuple(int(p) for p in where)
    if skip_only:
        mask.attrs[SKIP_ONLY_ATTR] = skip_only
    return out, mask, reports


def _warn_unmatched_label(country, file, col, spec, code, label, texts) -> None:
    """A stated label text that hits no cell, on a column holding label text
    that is neither tier A nor stated by a decision: name that text."""
    stated = {v for d in spec.decisions if d.variable.lower() == col.lower()
              for v in (d.value_labels or {}).values() if v is not None}
    other = sorted(t for t in texts if t not in stated and tier_a_meanings(t) is None)
    if not other:
        return
    shown = ', '.join(repr(t) for t in other[:10]) + (', ...' if len(other) > 10 else '')
    warnings.warn(ValueLabelWarning(
        f'{country}/{file}: {col} was read as value labels and holds code {code} nowhere, '
        f'as a number or as its stated label {label!r}.  It holds label text that nothing '
        f'explains: {shown}.  If one of these is the label of {code}, state it in '
        f'value_labels; until then this read serves it where the code-preserving read '
        'serves NA'), stacklevel=4)


def separate_amount(frame, *, quantity: str = 'Quantity', amount: str = 'Expenditure',
                    unit: str = 'u', value_unit: str = 'Value'):
    """``pair: separate-amount``: carry a bill whose quantity is missing on the
    currency unit, so it never enters a price built from another visit's
    quantity under the same reported unit.  A row with no stated unit is left
    for the ``Unknown`` path.  Applied at table grain, by the wave hook.
    """
    out = frame.copy()
    bill_only = out[quantity].isna() & out[amount].notna() & out[unit].notna()
    out.loc[bill_only, unit] = value_unit
    return out


# -- where a read's reports go ----------------------------------------------

#: (country, table) of the Country table call, or Wave build, being served.
_SCOPE: ContextVar = ContextVar('lsms_missing_code_scope', default=None)
#: The wave (``Wave.year``) being built, if any.
_WAVE: ContextVar = ContextVar('lsms_missing_code_wave', default=None)
#: Set inside :func:`native`: reads return the stored values.
_NATIVE: ContextVar = ContextVar('lsms_missing_code_native', default=False)
#: The reports filed during the OUTERMOST Country table call now running,
#: keyed like the ledger, ``{(country, table): [report, ...]}``.  Nested
#: table calls (a derived table's ``food_acquired``, the v-join's ``sample``)
#: share it.  ``attrs['missing_codes']`` summarises it, so a frame describes
#: the call that served it, not what the process read earlier (GH #1983).
_CALL: ContextVar = ContextVar('lsms_missing_code_call', default=None)


@contextmanager
def native():
    """Reads inside this block are native: no decode, no report.  For code
    that must see what the file stores (``derivation_inputs``)."""
    token = _NATIVE.set(True)
    try:
        yield
    finally:
        _NATIVE.reset(token)


@contextmanager
def decoded():
    """Reads inside this block are decoded again, inside a :func:`native` block.
    For an ``inputs`` callable whose inputs are SERVED rows: a table its read has
    to build is then built as any other read builds it."""
    token = _NATIVE.set(False)
    try:
        yield
    finally:
        _NATIVE.reset(token)
#: Set inside :func:`collect_masks`: the decode masks of the reads made there.
_MASKS: ContextVar = ContextVar('lsms_missing_code_masks', default=None)


@contextmanager
def collect_masks():
    """Collect the decode masks of the reads in this block.

    Yields a list; each read that decodes a cell appends its mask (an
    index-aligned boolean frame over the decoded columns, as :func:`decode`
    returns it), in the order the reads complete.  For a builder that must
    tell a decoded NA from one the file stores: ``df_data_grabber``'s
    residence mark (:func:`residence_mark`).  A script that reads a residence
    variable with ``get_dataframe`` can use it the same way.
    """
    masks: list = []
    token = _MASKS.set(masks)
    try:
        yield masks
    finally:
        _MASKS.reset(token)


def residence_sources(spec) -> list[str]:
    """The source variables a ``df_data_grabber`` myvar spec reads."""
    if isinstance(spec, str):
        return [spec]
    if isinstance(spec, (tuple, list)) and spec:
        src = spec[0]
        if isinstance(src, str):
            return [src]
        if isinstance(src, (list, tuple)):
            return [v for v in src if isinstance(v, str)]
    return []


def residence_mark(myvars: Mapping, mask):
    """The :data:`RESIDENCE_MARK` column for a frame built from one read.

    ``myvars`` maps target columns to their specs; ``mask`` is that read's
    decode mask (rows in the read's order) or ``None``.  Returns a boolean
    array, True where a residence target's source variable held a decoded
    code, or ``None`` when no such cell exists -- so the column is added only
    to a frame that has one, and every other frame is unchanged.

    A cell decoded only as ``skip`` ("not applicable") is not marked: it is a
    question that was not put, NA like a leaver's, and the person is not
    counted (the ruling covers refusals and don't-knows; PR #2155 review,
    round 2, finding 1).  A code whose meanings include anything besides
    ``skip`` is marked.
    """
    if mask is None:
        return None
    skip_only = mask.attrs.get(SKIP_ONLY_ATTR) or {}
    coded = None
    for target, spec in myvars.items():
        if target not in RESIDENCE_COLUMNS:
            continue
        for var in residence_sources(spec):
            if var in mask.columns:
                hit = mask[var].to_numpy(dtype=bool).copy()
                if skip_only.get(var):
                    hit[list(skip_only[var])] = False
                coded = hit if coded is None else (coded | hit)
    if coded is None or not coded.any():
        return None
    return coded


#: Reads made by a country or wave script (a ``make`` child): every parquet
#: the script then writes for that country carries them.
_PENDING: list[dict] = []
_PENDING_OWNER: tuple[Any, str | None] | None = None


def _sync_pending(*, bind: bool = False) -> None:
    """Keep ``_PENDING`` scoped to the ``__main__`` execution that recorded it (GH #2429)."""
    global _PENDING_OWNER
    import sys
    import weakref
    main = sys.modules.get('__main__')
    main_file = getattr(main, '__file__', None)
    norm = os.path.normpath(os.path.abspath(main_file)) if main_file else None
    if _PENDING_OWNER is not None:
        owner_ref, owner_file = _PENDING_OWNER
        if owner_ref() is not main or owner_file != norm:
            _PENDING.clear()
            _PENDING_OWNER = None
    if bind and _PENDING_OWNER is None:
        try:
            ref = weakref.ref(main) if main is not None else (lambda: None)
        except TypeError:
            ref = lambda m=main: m
        _PENDING_OWNER = (ref, norm)


def table_scope(country: str, table: str):
    """Decorate a generated ``Country`` table method: reads made while it is
    served are filed under ``(country, table)``, and the outermost such call
    collects the reports its frame's summary describes."""
    def wrap(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            _sync_pending()
            token = _SCOPE.set((country, table))
            call = _CALL.set({}) if _CALL.get() is None else None
            try:
                return fn(*args, **kwargs)
            finally:
                if call is not None:
                    _CALL.reset(call)
                _SCOPE.reset(token)
        return wrapper
    return wrap


def wave_scope(fn):
    """Decorate ``Wave.grab_data``: its reads are filed under
    ``(country, request)`` and labelled with the wave being built."""
    @wraps(fn)
    def wrapper(self, request, *args, **kwargs):
        country = getattr(getattr(self, 'country', None), 'name', None)
        if country is None:
            return fn(self, request, *args, **kwargs)
        t1 = _SCOPE.set((country, request))
        t2 = _WAVE.set(getattr(self, 'year', None))
        try:
            return fn(self, request, *args, **kwargs)
        finally:
            _WAVE.reset(t2)
            _SCOPE.reset(t1)
    return wrapper


def _wave_of(country: str, file: str):
    """The wave being built, else the source file's top folder."""
    wave = _WAVE.get()
    if wave is not None:
        return str(wave)
    return file.split('/', 1)[0] if '/' in file else None


def record(reports: Iterable[dict]) -> None:
    """File a read's reports.

    Inside a table call or a Wave build: under that table.  In a country or
    wave script: held, and stamped into every parquet the script writes for
    the country.  Otherwise (a direct ``get_dataframe`` call): under table
    ``None``.
    """
    scope = _SCOPE.get()
    script = None
    for r in reports:
        r = dict(r)
        if not r.get('wave'):
            r['wave'] = _wave_of(r['country'], r['file'])
        if scope is not None and scope[0] == r['country']:
            r['table'] = scope[1]
            file_report(r)
            continue
        if script is None:
            script = _in_country_script()
        if script:
            _sync_pending(bind=True)
            if r not in _PENDING:
                _PENDING.append(r)
            if r.get('tier') == 'C':
                _emit(r)
        else:
            r['table'] = None
            file_report(r)


def apply_on_read(df, fn):
    """``get_dataframe``'s hook: decode ``df`` read from ``fn``, file reports.

    Outside a table call (a wave or country script in a ``make`` child), a
    harmonized parquet's stamp is also picked up, so a script that builds
    from earlier parquets carries their reports into its own write.
    """
    if not hasattr(df, 'columns') or _NATIVE.get():
        return df
    where = locate(fn)
    if where is None:
        if _SCOPE.get() is None and str(fn).endswith('.parquet') and _in_country_script():
            _pick_up_stamp(fn)
        return df
    specs = country_specs(where[0])
    if where[1] not in specs:
        return df
    out, mask, reports = decode(df, where[0], where[1], specs=specs, copy=False)
    record(reports)
    sink = _MASKS.get()
    if sink is not None and mask is not None:
        sink.append(mask)
    return out


def _in_country_script() -> bool:
    """True in a process running a country or wave script (a ``make`` child)."""
    import sys
    main = getattr(sys.modules.get('__main__'), '__file__', None)
    if not main:
        return False
    from .paths import countries_root
    root = os.path.normpath(os.path.abspath(str(countries_root())))
    return os.path.normpath(os.path.abspath(main)).startswith(root + os.sep)


def _pick_up_stamp(fn) -> None:
    try:
        import pyarrow.parquet as pq
        md = pq.read_schema(str(fn)).metadata or {}
    except Exception:  # noqa: BLE001 -- metadata only; the read itself succeeded
        return
    for r in decode_audit(md.get(AUDIT_KEY)):
        if r.get('country') and r.get('file'):
            _sync_pending(bind=True)
            row = dict(r)
            if row not in _PENDING:
                _PENDING.append(row)


def audit_for_write(country: str, table: str, wave: str | None) -> list[dict]:
    """The stamp for a parquet being written for ``(country, table[, wave])``:
    the reports for the table (this wave's only, for a wave parquet) of the
    table call writing it, or of the process outside one, plus every pending
    read of the country made by this script execution, which this write claims."""
    _sync_pending()
    claimed = ([r for r in _PENDING if r.get('country') == country]
               if _SCOPE.get() is None and _in_country_script() else [])
    if claimed:
        for r in claimed:
            file_report(dict(r, table=table, wave=r.get('wave') if wave is None else wave),
                        emit=False)
    out = []
    seen = set()
    # Inside a table call, the reports of THAT call: a stamp describes the
    # build that wrote it, never an earlier call's reads in this process.
    # Outside one (a ``make`` child), the process log, which is this build's.
    call = _CALL.get()
    log = _MISSING_CODE_LEDGER if call is None else call
    for r in log.get((country, table), ()):
        if wave is None or r.get('wave') in (None, wave) or (
                claimed and any(_same_read(r, c) for c in claimed)):
            row = {k: r.get(k) for k in _REPORT_KEYS}
            key = json.dumps(row, sort_keys=True, default=str)
            if key not in seen:
                seen.add(key)
                out.append(row)
    return out


def _same_read(report: dict, read: dict) -> bool:
    return all(report.get(k) == read.get(k) for k in ('file', 'variable', 'code', 'tier', 'cells'))


def summary(country: str, table: str, waves=None, all_waves=None) -> dict | None:
    """``df.attrs['missing_codes']``: cells decoded, by tier and meaning.

    The cells counted are those of the SOURCE FILES READ for the table, in
    every decoded variable of each file -- not only the columns the table
    serves -- so a summary can be large where no served value changed.
    Within a Country table call, only the reports that call filed count.

    Each cell counts ONCE, keyed by ``(file, variable, code)``: a file read
    for two waves (one folder serving two rounds), or read once with value
    labels (site ``decode-label``) and once as codes (site ``decode``), files
    the same cells twice, and the larger report of a key stands for both.  A
    label report whose code is ambiguous (two codes of the variable share its
    meaning) keys on its label text instead, so if the same table also reads
    that file as codes, those cells are still counted twice.
    """
    keep = None if waves is None else {str(w) for w in waves}
    # Inside a Country table call: that call's reports only (its source reads
    # and the stamps its reads replayed).  Outside one (a direct call): the
    # process log.
    call = _CALL.get()
    log = _MISSING_CODE_LEDGER if call is None else call
    distinct: dict[tuple, dict] = {}
    for r in log.get((country, table), ()):
        if _outside(r, keep, all_waves):
            continue
        code = r.get('code')
        key = (r.get('file'), r.get('variable'), r.get('tier'),
               ('code', _code_key(code)) if code is not None
               else ('label', r.get('label'), tuple(sorted(r.get('meanings') or ()))))
        if int(r.get('cells') or 0) > int((distinct.get(key) or {}).get('cells') or 0) \
                or key not in distinct:
            distinct[key] = r
    by_tier: dict[str, int] = {}
    by_meaning: dict[str, int] = {}
    variables = set()
    for r in distinct.values():
        n = int(r.get('cells') or 0)
        by_tier[r['tier']] = by_tier.get(r['tier'], 0) + n
        key = '+'.join(r.get('meanings') or ())
        by_meaning[key] = by_meaning.get(key, 0) + n
        variables.add((r.get('file'), r.get('variable')))
    if not variables:
        return None
    return {country: {'scope': 'source files read', 'cells': sum(by_tier.values()),
                      'by_tier': by_tier, 'by_meaning': by_meaning,
                      'variables': len(variables)}}


ATTRS_KEY = 'missing_codes'


def merge_attrs(sources) -> dict:
    """Union of per-country summaries, for ``feature._ATTRS_CARRIERS``."""
    merged: dict = {}
    for attrs in sources:
        merged.update((attrs or {}).get(ATTRS_KEY) or {})
    return merged

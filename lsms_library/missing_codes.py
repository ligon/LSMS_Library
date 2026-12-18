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
from dataclasses import dataclass, field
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
    raw = yaml.safe_load(path.read_text()) or {}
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
    pair: dict | None = None
    served: Any = None


_DECISION_KEYS = {'file', 'variable', 'codes', 'meaning', 'tier', 'evidence', 'when',
                  'pair', 'served', 'note'}


def load_decisions(path: str | os.PathLike) -> tuple[Decision, ...]:
    """Read and validate a curated ``missing_codes.yml``.

    Every entry needs evidence: a non-empty list of ``{kind, locator}`` with
    ``kind`` from :data:`EVIDENCE_KINDS`.  An entry without it is refused --
    an unevidenced "this is missing" is as unfalsifiable as an unevidenced
    "not asked" (CLAUDE.md, absent verdicts).
    """
    import yaml
    path = Path(path)
    raw = yaml.safe_load(path.read_text()) or {}
    if set(raw) - {'decisions'}:
        raise MissingCodeConfigError(f'{path}: unknown top-level keys {sorted(set(raw) - {"decisions"})}')
    out = []
    for i, entry in enumerate(raw.get('decisions') or ()):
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
        when = entry.get('when')
        if when is not None and (not isinstance(when, dict) or set(when) != {'variable', 'equals'}):
            raise MissingCodeConfigError(f'{where}: when needs exactly variable and equals')
        pair = entry.get('pair')
        if pair is not None and (not isinstance(pair, dict) or set(pair) != {'variable', 'policy'}
                                 or pair['policy'] not in PAIR_POLICIES):
            raise MissingCodeConfigError(
                f'{where}: pair needs variable and policy in {PAIR_POLICIES}')
        out.append(Decision(str(entry['file']), str(entry['variable']),
                            tuple(_code_key(c) for c in codes),
                            _meanings(entry['meaning'], where), entry['tier'],
                            tuple(dict(ev) for ev in evidence), when, pair,
                            entry.get('served')))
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
                'tier', 'cells', 'site')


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


def file_report(report: dict[str, Any]) -> None:
    """File one decode (or count) and warn/raise for tier C."""
    report = {k: report.get(k) for k in _REPORT_KEYS} | (
        {'from_cache': True} if report.get('from_cache') else {})
    if isinstance(report.get('meanings'), str):
        report['meanings'] = (report['meanings'],)
    report['meanings'] = list(report.get('meanings') or ())
    existing = _MISSING_CODE_LEDGER.setdefault(_ledger_key(report), [])
    if report not in existing:
        existing.append(report)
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


def _clear_missing_code_reports() -> None:
    """Drop every filed report.  For tests only."""
    _MISSING_CODE_LEDGER.clear()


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


def replay_missing_code_audit(reports: Iterable[dict], country: str, table: str,
                              wave: str | None = None, waves=None) -> None:
    """Re-file and re-emit reports stamped into a parquet by its cold build.

    ``wave`` fills a report naming none; ``waves`` keeps only reports about
    those waves (or naming none), as the date and grain replays do (GH #1512).
    """
    keep = None if waves is None else {str(w) for w in waves}
    for r in reports:
        r = dict(r)
        r.setdefault('country', country)
        r.setdefault('table', table)
        if wave is not None and not r.get('wave'):
            r['wave'] = wave
        if keep is not None and r.get('wave') and str(r['wave']) not in keep:
            continue
        r['from_cache'] = True
        file_report(r)

"""Counts of possible nonresponse codes in native fields. Never edit responses."""
from __future__ import annotations

from bisect import bisect_left
from collections import Counter
from functools import lru_cache
import math
import re
from typing import Any

import numpy as np
import pandas as pd

# Label *hints*. Match whole words, not e.g. "DNA", "economic" or "different".
# Portuguese EHCVM forms in Guinea-Bissau (#2056). Accept the common
# precomposed, decomposed and unaccented spellings in both readers.
_NAO = r"n(?:ã|a\u0303?)o"
_HINTS = {
    "refusal": r"refus(?:e[ds]?|al|é|a)?|declined|rechaz[oó]|se neg[oó]|recusa",
    # Cambodia's s03q04 spells the apostrophe as a misdecoded acute accent (#2069).
    "unknown": (r"don(?:['’]|Â?´)?t know|do(?:es)? not know|unknown|dk|"
                r"ne sait pas|ne sais pas|nsp|no sabe|inconnu[e]?|"
                rf"{_NAO} (?:sei|sabe)"),
    "skip": (r"not applicable|inapplicable|sans objet|non applicable|no aplica|n/a|skip(?:ped)?|"
             rf"{_NAO} aplic(?:á|a\u0301?)vel"),
    "missing": (r"missing|not stated|not reported|not specified|no answer|no response|"
                r"manquant[e]?|non r[eé]ponse|non renseign[eé]e?|non d[eé]clar[eé]e?|sin respuesta|no responde"),
}
_TERMS = {kind: re.compile(r"(?<!\w)(?:" + text + r")(?!\w)", re.I)
          for kind, text in _HINTS.items()}
_OTHER_BLANKS = {"na", "null", "none", "nan", "nil", ".", "-", "--", "---", "?"}


def _hint(label, *, exact):
    if not isinstance(label, str):
        return None
    for kind, term in _TERMS.items():
        if (term.fullmatch if exact else term.search)(label.strip()):
            return kind
    return None


# Off by default: the inventory never serializes label text. The scan's
# --label-text option turns this on to measure a decoding rule for tier A
# (#1983). The text then goes to a separate private file, never into
# fields.jsonl, and only for screened codes or labels with a hint.
LABEL_TEXT = False


def _key(code):
    """A stable JSON key that keeps a string key distinct from a number."""
    return ('s:' if isinstance(code, str) else 'n:') + repr(code)


# Off by default, like LABEL_TEXT. The scan's --value-stats option turns it
# on (#1983 phase 2c): each numeric field's maximum, minimum, sum and its most
# frequent values ("mass points"). These are respondent values, so they go to
# a separate private values.jsonl, never into fields.jsonl.
VALUE_STATS = False
MASS_POINTS = 5
_MASS_KEEP = 50  # kept per chunk, so a merge across chunks is usually exact


def _value_stats(values, freq):
    """Statistics of the finite values, from the sorted unique values and counts."""
    finite = np.isfinite(values)
    v, f = values[finite].astype(float), freq[finite]
    if not len(v):
        return None
    order = np.lexsort((v, -f))[:_MASS_KEEP]
    return {'n': int(f.sum()), 'max': float(v.max()), 'min': float(v.min()),
            'sum': float(np.dot(v, f)), 'chunks': 1, 'truncated': bool(len(v) > _MASS_KEEP),
            'mass': [[float(v[i]), int(f[i])] for i in order]}


def merge_value_stats(a, b):
    """Combine two chunks' statistics. Mass points stay exact unless a chunk
    had more than ``_MASS_KEEP`` distinct values (then ``mass_exact`` is False)."""
    if a is None or b is None:
        return a or b
    mass = Counter({v: n for v, n in a['mass']})
    mass.update({v: n for v, n in b['mass']})
    kept = sorted(mass.items(), key=lambda kv: (-kv[1], kv[0]))[:_MASS_KEEP]
    return {'n': a['n'] + b['n'], 'max': max(a['max'], b['max']), 'min': min(a['min'], b['min']),
            'sum': a['sum'] + b['sum'], 'chunks': a['chunks'] + b['chunks'],
            'truncated': a['truncated'] or b['truncated'] or len(mass) > _MASS_KEEP,
            'mass': [[v, n] for v, n in kept]}


def final_value_stats(stats):
    """The private record: top ``MASS_POINTS`` with shares, and whether exact."""
    out = {k: stats[k] for k in ('n', 'max', 'min', 'sum', 'chunks')}
    out['mass_exact'] = stats['chunks'] == 1 or not stats['truncated']
    out['mass_points'] = [dict(value=v, n=n, share=round(n / stats['n'], 6))
                          for v, n in stats['mass'][:MASS_POINTS]]
    return out


def _label_record(code, token, label, hint, n):
    finite = isinstance(code, str) or math.isfinite(code)
    return {'code': code if finite else repr(code), 'token': token,
            'label': label if isinstance(label, str) else repr(label),
            'hint': hint, 'exact': _hint(label, exact=True), 'n': int(n)}


def _code_digits():
    """Digit strings of the screened codes, before any sign or decimal point.

    Runs of one digit (77, 888, 9999 ...) and, since the maintainer's ruling
    of 2026-12-17 on #1983, the pattern ``9+[789]``: 97, 98, 997, 998, 9997,
    9998 and longer. The token keeps its final digit, because a different
    final digit often marks a different kind of nonresponse.
    """
    for width in range(2, 13):
        for digit in '789':
            yield digit * width
        for last in '78':
            yield '9' * (width - 1) + last


@lru_cache(maxsize=2)
def _screen(single):
    """Short, explicit code vocabulary rounded once to the source precision."""
    # 7 and 8 are included because household surveys also use refusal and
    # don't-know codes. Short integers are common actual measurements.
    tokens = {str(n) for n in range(-9, 0)}
    for digits in _code_digits():
        width = len(digits)
        for dp in range(min(width, 5)):
            text = digits
            if dp:
                text = text[:-dp] + '.' + text[-dp:]
            tokens.update([text, '-' + text])
    dtype = np.float32 if single else np.float64
    # Some long digit strings coincide when stored in single precision.
    # The signal name joins them, e.g. 99999997, 99999998 and 99999999 are
    # all 1e8 there, so such a hit cannot tell which final digit was meant.
    # Integers below 2**24 stay exact: 9998 never shares a value with 9999.
    groups = {}
    for token in sorted(tokens):
        groups.setdefault(float(dtype(token)), []).append(token)
    # Some producers store a *promoted* float in a double. Both Mali EACI
    # passages do this for 9999.9. Flag that distinct representation on its
    # own, and never use a tolerance that would catch adjacent values.
    if not single:
        for token in sorted(tokens):
            if '.' not in token or len(token.lstrip('-')) > 8:
                continue
            promoted = float(np.float32(token))
            if promoted != float(token) and not promoted.is_integer():
                groups.setdefault(promoted, []).append('float32:' + token)
    return {v: '|'.join(tokens) for v, tokens in groups.items()}


@lru_cache(maxsize=1)
def _round_number_aliases():
    """Candidates whose single-precision representation is a signed power of ten."""
    # Use the fixed vocabulary, never values or label text from the file.
    return {'code:' + token: int(value) for value, token in _screen(True).items()
            if value.is_integer() and re.fullmatch(r'10+', str(abs(int(value))))}


def _positive_counts(values):
    return {key: int(count) for key, count in sorted(values.items()) if count}


def _numeric_signals(values, freq, single):
    """Exact equality only, even for a float32 code read into float64."""
    codes = _screen(single)
    if len(values) < len(codes):
        return {codes[v]: int(n) for v, n in zip(values, freq) if v in codes}
    indices = np.searchsorted(values, list(codes))
    return {name: int(freq[i]) for i, (v, name) in zip(indices, codes.items())
            if i < len(values) and values[i] == v}


def _metadata(meta, attr, name, default):
    return (getattr(meta, attr, None) or {}).get(name) or default


def _as_number(value):
    # Python's float parser round-trips the two neighbours of e.g. 999.99.
    # A faster approximate object conversion can collapse them onto the code.
    if isinstance(value, str) and '_' in value:
        return np.nan
    try:
        return float(value)
    except (ValueError, TypeError, OverflowError):
        return np.nan


def profile(column: pd.Series, meta: Any = None, *, release=None):
    """Inspect one physical column. Return no values outside a fixed vocabulary.

    Responses, labels and codes outside that vocabulary are never serialized.
    Several evidence types can count the same observation. Only null counts
    are disjoint from every other count.
    """
    name = column.name
    storage = _metadata(meta, 'readstat_variable_types', name, str(column.dtype))
    tags = set(_metadata(meta, 'missing_user_values', name, []))
    ranges = _metadata(meta, 'missing_ranges', name, [])
    labels = _metadata(meta, 'variable_value_labels', name, {})
    single = storage in ('float', 'float32')
    counts = Counter()
    missing = column.isna().to_numpy(dtype=bool)
    data = column.to_numpy()[~missing]
    text_values = {}
    if data.dtype.kind in 'iuf':
        numeric = data
    else:
        # Object columns can contain both tagged missings and numbers. Keep
        # string labels distinct from numbers until matching the dictionary.
        # Numeric text is common in delimited files and fixed-width imports.
        unique = column[~missing].value_counts(sort=False)
        text_values = {s: int(n) for s, n in unique.items() if isinstance(s, str) and n}
        numbers = np.fromiter(map(_as_number, data), dtype=float, count=len(data))
        numeric = numbers[~np.isnan(numbers)]
        for token, n in text_values.items():
            if token in tags:
                counts['tag:.' + token if re.fullmatch('[a-z]', token) else 'tag:other'] += n
                continue
            token = token.strip()
            if not token:
                counts['text:blank'] += n
            elif token.casefold() in _OTHER_BLANKS:
                counts['text:placeholder'] += n
            elif re.fullmatch(r'\.[a-z]', token, re.I):
                counts['text:possible-tag'] += n
            elif (hint := _hint(token, exact=True)):
                counts['text:' + hint] += n

    if len(numeric):
        values, freq = np.unique(numeric, return_counts=True)
        counts.update({'code:' + key: n for key, n in
                       _numeric_signals(values, freq, single).items()})
        if release in (104, 105) and storage == 'double':
            counts['stata:legacy-system-missing'] = np.count_nonzero(numeric == 2.0**333)
        counts['numeric:nonfinite'] = np.count_nonzero(~np.isfinite(numeric))
        stats = _value_stats(values, freq) if VALUE_STATS else None
    else:
        stats = None

    # Match against the original typed values. Never count strings as
    # labelled numbers, nor expose the free text of a label in the inventory.
    label_hints = Counter()
    labelled_codes = {}
    object_counts = None

    def observed(code):
        """Occurrences of exactly this stored dictionary key in the field."""
        nonlocal object_counts
        if isinstance(code, str):
            return text_values.get(code, 0)
        if data.dtype.kind in 'iuf' and len(data):
            # NumPy can narrow an integer dictionary key to float32 during
            # equality, including in an object array (#2082). Compare
            # Python scalars at the precision of each operand, and reuse
            # the sorted counts without a second large copy.
            i = bisect_left(values, code, key=np.generic.item)
            return int(freq[i]) if i < len(values) and values[i].item() == code else 0
        # The numeric screen also parsed text. Count the original typed
        # answers here, once per column.
        if object_counts is None:
            object_counts = Counter(
                v.item() if isinstance(v, np.generic) else v for v in data)
        return object_counts[code]

    private = {} if LABEL_TEXT else None
    for code, label in labels.items():
        hint = _hint(label, exact=False)
        if isinstance(code, np.generic):
            code = code.item()
        # The vocabulary already reflects source precision. Keep the
        # dictionary key exact even if no answer used it.
        token = None if isinstance(code, str) else _screen(single).get(code)
        n = observed(code) if hint or private is not None else 0
        if hint:
            label_hints[hint] += 1
            counts['label:' + hint] += n
            if token is not None:
                labelled_codes[token] = hint
        if private is not None and (hint or token is not None):
            private[_key(code)] = _label_record(code, token, label, hint, n)
    if ranges:
        matched = np.zeros(len(data), dtype=bool)
        for interval in ranges:
            lo, hi = interval['lo'], interval['hi']
            if isinstance(lo, str) or isinstance(hi, str):
                matched |= np.asarray([isinstance(v, str) and lo <= v <= hi for v in data])
            else:
                matched |= (data >= lo) & (data <= hi)
        counts['declared:user-missing'] = matched.sum()

    record = {
        'storage': storage,
        'rows': len(column),
        'nulls': int(missing.sum()),
        'numeric': len(numeric),
        'zeros': int(np.count_nonzero(numeric == 0)),
        'negative': int(np.count_nonzero(numeric < 0)),
        'label_hints': _positive_counts(label_hints),
        'labelled_codes': labelled_codes,
        'has_missing_ranges': bool(ranges),
        'signals': _positive_counts(counts),
    }
    if single:
        aliases = _round_number_aliases()
        matches = {key: aliases[key] for key in record['signals'] if key in aliases}
        if matches:
            record['round_number_aliases'] = matches
    if private:
        record['label_text'] = private
    if stats:
        record['value_stats'] = stats
    return record

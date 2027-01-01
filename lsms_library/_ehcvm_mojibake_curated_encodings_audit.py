"""Diagnostics for the EHCVM Original → Preferred lookups (#794, #926).

These operate on configuration, counts at one lookup boundary, or an existing
Country result. A raw label projection cannot establish served parity. It
doesn't reshape acquisitions, compose sizes, price purchases or join weights.
No reader, builder or display uses the hypothetical dictionary below.
"""
from __future__ import annotations

import re
from collections.abc import Mapping
from typing import NamedTuple

import numpy as np
import pandas as pd

from .country import _is_missing_label
from .local_tools import change_encoding


def historical_signature(value: object) -> bool:
    """The literal Ã or Â search used for the historical six-country count."""
    return isinstance(value, str) and ("Ã" in value or "Â" in value)


def reverse_once(value: object) -> object:
    """Test strict whole-string reversibility. Never guess missing bytes."""
    if isinstance(value, str):
        try:
            return change_encoding(value, "latin-1", "utf-8", errors="strict")
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
    return value


# The historical search misses e.g. Å__ and also finds ordinary words like
# Âne. Screen separately for byte pairs, controls and recorded loss markers.
# A spelling can match more than one rule (Senegal's spoon also has &nbsp;).
_MARKERS = re.compile(
    r"[\x80-\x9f\ufffd]|[ÃÂ][\x80-\xbf]|[ÅÃâ]__|&nbsp;|\\xa0|<(?:U\+)?00[89][0-9a-fA-F]>"
)


def review_signal(value: object) -> bool:
    """A reason to review a label, including partial damage and literal escapes."""
    return isinstance(value, str) and (
        bool(_MARKERS.search(value)) or reverse_once(value) != value
    )


def forward_lookup(table: pd.DataFrame) -> dict[str, str]:
    """Extract just the two named text columns used by these food lookups.

    Do not guess a column, coerce a code, or let to_dict hide a duplicate.
    Repeated *targets* are intentional. Preserve the order of the inputs.
    """
    if table.empty or not table.columns.is_unique:
        raise ValueError("Expected a nonempty table with unique column names")
    source, target = table["Original Label"], table["Preferred Label"]
    for column in (source, target):
        if any(not isinstance(x, str) or _is_missing_label(x) for x in column):
            raise ValueError(f"Invalid text in {column.name}")
    if not source.is_unique:
        raise ValueError("Duplicate Original Label")
    return dict(zip(source, target))


def paired_lookup(current: Mapping[str, str]) -> dict[str, str]:
    """Model replacing strictly reversible keys while retaining existing twins.

    Keep the remaining rows in place and append new spellings in source
    order. This particular ordering matters for reverse conflict reports.
    """
    changes = {}
    for key, target in current.items():
        decoded = reverse_once(key)
        if decoded == key:
            continue
        if decoded in current and current[decoded] != target:
            raise ValueError(f"Competing Preferred labels for {ascii(key)} and {ascii(decoded)}")
        changes[key] = decoded
    paired = {k: v for k, v in current.items() if k not in changes}
    for key, decoded in changes.items():
        paired[decoded] = current[key]
    return paired


class LookupChange(NamedTuple):
    lost_hits: int
    gained_hits: int
    changed_values: int


def lookup_change(counts: Mapping[object, int], current: Mapping, proposed: Mapping,
                  *, decode_input: bool) -> LookupChange:
    """Compare exact lookups on non-null input counts, before any fallback formatting.

    Pass the current dictionary with decode_input=True for reader-only,
    the paired dictionary with False for crosswalk-only and True for both.
    Matching a key and passing through an identical value are different events.
    """
    lost = gained = changed = 0
    for key, count in counts.items():
        candidate = reverse_once(key) if decode_input else key
        before, after = key in current, candidate in proposed
        if before and not after:
            lost += count
        if after and not before:
            gained += count
        if current.get(key, key) != proposed.get(candidate, candidate):
            changed += count
    return LookupChange(lost, gained, changed)


def flagged_rows(frame: pd.DataFrame, *, prices: bool = False) -> int:
    """Count the row-wise union over j, u and (for quotes) Description.

    Examine whole labels, including parenthesized qualifications. Missing
    axes, empty inputs and nulls are separate checks for the caller.
    """
    columns = [frame.index.get_level_values(level) for level in ("j", "u")]
    if prices:
        columns.append(pd.Index(frame["Description"]))
    flagged = np.zeros(len(frame), dtype=bool)
    for values in columns:
        flagged |= values.isin([v for v in values.unique() if review_signal(v)])
    return int(flagged.sum())

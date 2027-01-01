"""Derived values -- served numbers that are not survey answers.

GhanaLSS 1987-88 and 1988-89 ``food_acquired`` used to serve, on the
``s='produced'`` side, ``Y12B.VFOODCPD`` -- "How much would it cost to buy the
amount they ate each time?", the value of ONE EATING OCCASION -- as the row's
``Expenditure``, beside a purchased side whose value is a fortnight's recall.
Nothing in the frame distinguished the two.  Any commensurable number the
library serves there is a *construction* from four raw answers under a stated
assumption, and the census in ``SkunkWorks/derived_values.org`` found about
410 such sites across the corpus, a fifth of them disclosed nowhere a user
looks.

The precept is to respect the information in the original survey.  It is
satisfied only when all of the following hold (``SkunkWorks/derived_values.org``,
"The precept, and the two ways of failing it"):

1. the raw answers are retrievable exactly, by their original names, at the
   served grain -- :meth:`Country.derivation_inputs`;
2. the served row is labelled derived in a way that survives concatenation,
   caching and ``Feature()`` -- the ``Derivation`` COLUMN, carrying the
   registry key (``NA`` on a reported row; two keys on one row are joined
   with ``+`` in sorted order);
3. the derivation is a named, tested, reproducible function whose
   assumptions are stated with their evidence -- the registry,
   ``countries/<C>/_/derivations.yml``;
4. there is exactly ONE construction per parquet: a derivation function takes
   no options.  A user who wants the value under a different assumption
   re-derives it from (1).

Three carriers, because no single one does all three jobs: the column (row
prominence), the registry (the derivation as an evidenced object), and
``df.attrs['derivations']`` (a per-frame summary, attached in
``Country._finalize_result`` -- which is in ``_build_registry._EXCLUDED_CALLABLES``,
so it moves no cache hash).

The registry
------------
``countries/<C>/_/derivations.yml`` is a sibling of ``population.yml`` and
``recall.yml`` (a ``.yml`` sibling moves no cache hash; a block in
``data_scheme.yml`` would be read as a required column -- see
``country._SCHEME_NON_COLUMN_KEYS`` -- and would cold-rebuild the corpus).  Its
top level is a mapping from KEY to entry.  Framework-level derivations (an
empty country slot) live in ``lsms_library/derivations.yml`` beside the
canonical ``data_info.yml``.

Key format: ``country::table::name``, three slots, an EMPTY slot meaning
"all".  The wave is NOT in the key -- every served row already carries ``t``
-- so the wave scope lives in the entry (``waves: [...]`` or ``all``).  A rule
that genuinely differs by wave is a different derivation with a different
name.  A country file's entries must carry that country in the first slot; the
framework file's entries must carry an empty one.

A framework entry may name the countries that stamp it, ``countries: [...]``
(a list, possibly empty; refused in a country file).  Without the field the
entry applies to every country, as before.  With it, a country the list does
not name is not given the entry at all: :func:`records_for`, and so the
``attrs['derivations']`` summary, ``Country.derivations()`` and
``derivation_inputs``, do not list it.  That matters because the summary lists
a registered key the frame does not carry at ``rows: 0``, which reads as "no
row here is derived this way" -- false for a country that applies the same
operation and has not yet been made to stamp it (GH #2142 ruling U3: the
``plot_labor`` member-day sum is stamped country by country).  A country joins
the list in the change that stamps its rows.

``function`` and ``inputs`` are dotted callables, ``module:function``.  A
country module is spelled ``lsms_library.countries.<C>._.<module>`` and is
resolved BY PATH through :func:`paths.countries_root` (``countries/<C>/_/`` is
not an importable package), so ``LSMS_COUNTRIES_ROOT`` is honoured.  YAML plus
dotted callables rather than a decorator: a decorator registers only when the
module is imported, so a corpus listing would have to import every country
module (and executing their module-level data reads).  The YAML is readable
without importing anything.  A drift test keeps the two honest in both
directions.

The ``basis`` vocabulary is this file's OWN (:data:`BASES`): the recall
ladder's four evidence rungs, ``derived-from-data`` for a regularity measured
in the distributed file itself that no document states (an exact multiplier
written into one column, GH #1697), and ``modelling-choice``, for an
assumption no document can supply.  ``recall.BASIS_LADDER`` is deliberately
not reused -- its loader rejects anything outside its ladder, and a modelling
choice is not evidence and must not be laundered into one.  Naming it is the
point.  ``derived-from-data`` is not documentation either, as in
``sampling.py``: it says the file shows it, never that a producer says so.

The ORDER of :data:`BASES` is a ladder, strongest first, and it is what
:attr:`DerivationRecord.bases` reports in (ruling @ligon 2026-11-12, "Above
filename"): ``questionnaire`` > ``variable-label`` > ``config-comment`` >
``derived-from-data`` > ``filename`` > ``modelling-choice``.  A regularity
measured in the file ranks above a guess from a filename and below anything
a document or a maintainer states; so the recall ladder's four rungs are no
longer contiguous here.  An assumption carries one ``basis``: where a
document states part of a claim and the data show the rest (Cote d'Ivoire
2021-22's ``s07bq03a`` H and L rows), the record carries two assumptions,
one per basis, and the documentary one says only what the document says.

The loader refuses an entry missing ``rule``, ``function``, ``inputs``,
``raw_variables`` or ``assumptions``, or an assumption without a ``basis`` --
the ``PopulationRecord`` discipline: a record that cannot say what it did and
why is not a record.

``rows`` is either a selector mapping (``{s: produced}`` -- which served rows
carry the key) or the integer ``0``, which names a **deletion**: the derived
rows are dropped, so none survive to carry a key and the only disclosure is
the registry entry itself -- listed at ``rows: 0`` by
:func:`summary_for_frame`, with the ``inputs`` callable returning the dropped
rows.  A nonzero integer is refused: a served count is measured off the frame,
not declared.
"""
from __future__ import annotations

import ast
import importlib
import importlib.util
import inspect
import json
import sys
import warnings
import functools
from functools import lru_cache
from importlib.resources import files
from pathlib import Path
from typing import Any, Iterable, Mapping

import pandas as pd
import yaml

from .paths import countries_root
from .yaml_utils import UniqueKeySchemeLoader

__all__ = [
    "ATTRS_KEY", "COLUMN", "KEY_SEP", "BASES", "REQUIRED_FIELDS",
    "DerivationRecord", "parse_key", "format_key",
    "derivation_records", "framework_records", "records_for",
    "resolve_callable", "attach", "merge_attrs", "derivations_table",
    "derive_function_names",
]

#: ``df.attrs`` key holding ``{country: {key: {'rows', 'columns', 'in'}}}``.
ATTRS_KEY = "derivations"
#: The row-level column carrying the registry key (``NA`` on a reported row).
COLUMN = "Derivation"
#: Separator between the three key slots, and between two keys on one row.
KEY_SEP = "::"
MULTI_SEP = "+"

#: The basis vocabulary for an assumption, strongest first: the order is the
#: ladder ``DerivationRecord.bases`` reports in (ruling 2026-11-12, "Above
#: filename").  This module's OWN -- see the module docstring for why
#: ``recall.BASIS_LADDER`` is not reused.
BASES = (
    "questionnaire",     # the instrument or its manual states it
    "variable-label",    # a Stata variable label states it
    "config-comment",    # a maintainer asserted it in repo config or prose
    "derived-from-data", # measured in the distributed file itself; no document states it
    "filename",          # inferred from a source filename -- a GUESS
    "modelling-choice",  # no document supplies it; the library chose it
)

#: An entry without any of these is not a record.
REQUIRED_FIELDS = ("rule", "function", "inputs", "raw_variables", "assumptions")

#: Every field a record may carry, in declaration order.
_FIELDS = (
    "key", "country", "countries", "table", "name", "waves", "columns", "rows",
    "rule", "function", "inputs", "raw_variables", "assumptions",
    "validated_against", "contents", "since",
)


# ---------------------------------------------------------------------------
# keys
# ---------------------------------------------------------------------------

def parse_key(key: str) -> tuple[str, str, str]:
    """``'country::table::name'`` -> ``(country, table, name)``.

    Exactly three slots; ``country`` and ``table`` may be empty (meaning
    "all"); ``name`` may not.  Slots are stripped of whitespace.
    """
    if not isinstance(key, str):
        raise ValueError(f"derivation key must be a string, got {key!r}")
    parts = [p.strip() for p in key.split(KEY_SEP)]
    if len(parts) != 3:
        raise ValueError(
            f"derivation key {key!r} must have exactly three '{KEY_SEP}'-separated "
            f"slots, country{KEY_SEP}table{KEY_SEP}name (an empty slot means 'all')")
    country, table, name = parts
    if not name:
        raise ValueError(f"derivation key {key!r} has an empty name slot")
    if MULTI_SEP in key:
        raise ValueError(
            f"derivation key {key!r} may not contain '{MULTI_SEP}': it is the "
            f"separator between two keys on one row")
    return country, table, name


def format_key(country: str, table: str, name: str) -> str:
    return KEY_SEP.join((country or "", table or "", name))


def union_keys(values) -> Any:
    """Union the derivation keys of several rows into one ``'a+b'`` value.

    The reducer for :data:`COLUMN` on the ADDITIVE branch of a core grain
    collapse (GH #871).  When the served measures are a SUM of N input rows,
    the served row's provenance is the union of those rows' provenances: a
    single key would under-claim, and picking one of two distinct keys would be
    a silent choice.  ``MULTI_SEP`` is first-class for exactly this --
    :func:`parse_key` FORBIDS it inside a key so that it can separate two keys
    on one row, and :func:`_key_counts` already splits on it.

    Existing ``'a+b'`` values are split BEFORE the union, or ``'a+b'`` u ``'a'``
    would give ``'a+a+b'`` and ``_key_counts`` would double-count ``a``.  Parts
    are sorted so the value is deterministic, and an all-NA group yields
    ``pd.NA`` (an empty string would be a key nothing can parse).

    NOT used on the pure-SELECTION branch: there the served row is one observed
    row and must carry that row's own key (GH #871).
    """
    parts: set[str] = set()
    for value in values:
        if value is None or (not isinstance(value, str) and pd.isna(value)):
            continue
        for part in str(value).split(MULTI_SEP):
            part = part.strip()
            if part:
                parts.add(part)
    if not parts:
        return pd.NA
    return MULTI_SEP.join(sorted(parts))


def union_keys_by_group(values: "pd.Series", levels, out_index) -> "pd.Series":
    """:func:`union_keys` per group, without a Python call per group.

    The straightforward ``grouped[COLUMN].agg(union_keys)`` is a pure-Python
    groupby aggregation, and pandas ``deepcopy``s ``df.attrs`` once per group
    inside it (``core/generic.py:__finalize__``) -- measured on a 400k-row /
    200k-group frame with a populated ``attrs``: *12.4 s* for this one column
    even restricted to the non-null rows, and enough to push GhanaLSS
    ``food_acquired`` (5.26M rows, the corpus's largest built table) past a
    20-minute test timeout.

    Two observations make it nearly free instead:

    - ``Derivation`` is SPARSE -- null on every row no derivation touched -- so
      only the non-null rows can contribute to any union;
    - corpus-wide, no group carries two distinct keys
      (``slurm_logs/gh871_grain_census/``: ``derivation_conflicts`` is 0 in every
      censused cell).  Where that holds -- checked with a cython ``nunique`` and
      a vectorised ``str.contains`` -- the union of a group IS its single key, so
      it can be gathered with a hash-based first-occurrence mask.

    The Python path is kept for the case the check refuses, and is the same
    :func:`union_keys`; it just runs on the non-null subset.  Measured on the
    same frame: fast path *0.25 s*, and the two agree exactly.
    """
    if values.empty:
        return pd.Series(pd.NA, index=out_index, dtype=object)
    levels = list(levels)
    nn = values[values.notna()]
    surplus = [lvl for lvl in (nn.index.names or []) if lvl not in levels]
    if surplus and len(nn.index.names) > len(surplus):
        nn = nn.droplevel(surplus)
    if nn.empty:
        return pd.Series(pd.NA, index=out_index, dtype=object)

    as_str = nn.astype(str)
    one_key_per_group = (
        not bool(as_str.str.contains(MULTI_SEP, regex=False).any())
        and bool((nn.groupby(level=levels, observed=True).nunique() <= 1).all())
    )
    if one_key_per_group:
        key = nn.index
        first = ~key.duplicated(keep="first")
        result = pd.Series(pd.array(as_str.to_numpy()[first], dtype=object),
                           index=key[first])
    else:
        result = nn.groupby(level=levels, observed=True).agg(union_keys)

    result = result.reindex(out_index).astype(object)
    # ``reindex`` fills with ``nan``; ``union_keys`` returns ``pd.NA``.  Spell the
    # missing value one way so a caller cannot tell the two paths apart.
    return result.where(result.notna(), pd.NA)


def union_keys_by_group_read(values: "pd.Series", levels, out_index) -> "pd.Series":
    """:func:`union_keys_by_group` for the READ path, fast on joined values.

    Same result, value for value.  :func:`union_keys_by_group` falls back to a
    Python call per group as soon as ONE value in the frame is a joined
    ``'a+b'`` (GH #2793: 890 such rows in GhanaLSS ``food_acquired`` made the
    ``Feature`` collapse take 88 s where 0.7 s did before).  This one sends
    that case to :func:`_union_keys_by_group_split`.

    A separate function, and called from ``feature.py`` only, because
    :func:`union_keys_by_group` is in the closure of the build-time collapse
    (``country._normalize_dataframe_index``): editing it moves every build
    fingerprint and every cache hash in the corpus (measured 2027-01-01:
    59 of 59 and 640 of 640).  This function is in none.
    """
    if values.empty:
        return union_keys_by_group(values, levels, out_index)
    levels = list(levels)
    nn = values[values.notna()]
    surplus = [lvl for lvl in (nn.index.names or []) if lvl not in levels]
    if surplus and len(nn.index.names) > len(surplus):
        nn = nn.droplevel(surplus)
    if nn.empty:
        return union_keys_by_group(values, levels, out_index)
    as_str = nn.astype(str)
    if not bool(as_str.str.contains(MULTI_SEP, regex=False).any()):
        # No joined value: the build-path function decides, as before.
        return union_keys_by_group(values, levels, out_index)
    result = _union_keys_by_group_split(nn, as_str, levels)
    result = result.reindex(out_index).astype(object)
    return result.where(result.notna(), pd.NA)


def _union_keys_by_group_split(nn: "pd.Series", as_str: "pd.Series", levels) -> "pd.Series":
    """``nn.groupby(level=levels, observed=True).agg(union_keys)``, vectorised.

    For a frame where some value is already a joined ``'a+b'``.  Here the
    values are split
    and exploded to one row per (group, key), de-duplicated, and only the
    groups left with two or more distinct keys are joined in Python.  Same
    values as :func:`union_keys`: parts stripped, empty parts dropped, sorted,
    an all-empty group ``pd.NA``; a group with a missing index key is left
    out, as ``groupby`` leaves it out.
    """
    import numpy as np

    index = nn.index
    if isinstance(index, pd.MultiIndex):
        if list(index.names) != list(levels):
            index = index.reorder_levels(levels)
        keep = np.ones(len(index), dtype=bool)
        for codes in index.codes:
            keep &= np.asarray(codes) >= 0
    else:
        keep = ~np.asarray(index.isna())
    if not keep.all():
        index, as_str = index[keep], as_str[keep]
    group, uniques = pd.factorize(index)
    if isinstance(index, pd.MultiIndex):
        uniques.names = list(levels)
    else:
        uniques = pd.Index(uniques, name=levels[0])

    split = pd.Series(as_str.to_numpy(), dtype=object).str.split(MULTI_SEP, regex=False)
    counts = split.str.len().to_numpy()
    parts = split.explode().str.strip()
    long = pd.DataFrame({"g": np.repeat(group, counts), "k": parts.to_numpy()})
    long = long[long["k"] != ""].drop_duplicates()
    per_group = np.bincount(long["g"].to_numpy(), minlength=len(uniques))

    out = np.empty(len(uniques), dtype=object)
    out[:] = pd.NA
    g = long["g"].to_numpy()
    k = long["k"].to_numpy()
    single = per_group[g] == 1
    out[g[single]] = k[single]
    if not single.all():
        several = long[~single].sort_values(["g", "k"], kind="stable")
        gs = several["g"].to_numpy()
        ks = several["k"].to_numpy()
        starts = np.flatnonzero(np.r_[True, gs[1:] != gs[:-1]])
        ends = np.r_[starts[1:], len(gs)]
        for a, b in zip(starts, ends):
            out[gs[a]] = MULTI_SEP.join(sorted(ks[a:b]))
    return pd.Series(out, index=uniques, dtype=object)


# ---------------------------------------------------------------------------
# the record
# ---------------------------------------------------------------------------

class DerivationRecord(dict):
    """One registered derivation: what was done, to what, and why.

    An immutable ``dict`` subclass, for the reasons ``PopulationRecord`` gives:
    ``pandas.io.parquet`` serialises ``df.attrs`` with a bare ``json.dumps``,
    and pandas propagates ``attrs`` only when every input compares EQUAL, so
    the record must be JSON-serialisable and compare by value -- equal to the
    plain dict a parquet round-trips it back as.  Lists (``waves``,
    ``columns``, ``assumptions``) stay lists for that reason; ``__hash__``
    goes through ``json.dumps`` because a tuple of items would choke on them.
    Reading an absent optional field as an attribute returns ``None``.
    """

    _FIELDS = _FIELDS
    __slots__ = ()

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        data = dict(*args, **kwargs)
        unknown = sorted(set(data) - set(self._FIELDS))
        if unknown:
            raise TypeError(
                f"DerivationRecord got unexpected field(s) {unknown}; "
                f"known fields are {list(self._FIELDS)}")
        dict.__init__(self, {k: data[k] for k in self._FIELDS
                             if data.get(k) is not None})

    def __getattr__(self, name: str) -> Any:
        if name in self._FIELDS:
            return self.get(name)
        raise AttributeError(
            f"{type(self).__name__!r} object has no attribute {name!r}")

    def __repr__(self) -> str:
        inner = ", ".join(f"{k}={self[k]!r}" for k in self._FIELDS if k in self)
        return f"DerivationRecord({inner})"

    def _immutable(self, *args: Any, **kwargs: Any):
        raise TypeError(
            "DerivationRecord is immutable: it is returned from an lru_cached "
            "loader and rides on df.attrs, so a mutation would be visible to "
            "every other reader.  Build a new record, or take dict(record).")

    __setitem__ = _immutable
    __delitem__ = _immutable
    update = _immutable
    setdefault = _immutable
    pop = _immutable
    popitem = _immutable
    clear = _immutable
    __ior__ = _immutable

    def __hash__(self) -> int:                     # dict sets this to None
        return hash(json.dumps(self, sort_keys=True, default=str))

    def __reduce__(self):
        return (self.__class__, (dict(self),))

    @property
    def bases(self) -> tuple[str, ...]:
        """The distinct assumption bases present, in ladder order (:data:`BASES`,
        strongest first)."""
        present = {a.get("basis") for a in (self.get("assumptions") or [])}
        return tuple(b for b in BASES if b in present)

    def covers_wave(self, wave: str) -> bool:
        waves = self.get("waves", "all")
        return waves == "all" or str(wave) in {str(w) for w in waves}

    def applies_to(self, country: str) -> bool:
        """Whether *country* is given this entry: always for a country's own
        entry and for a framework entry with no ``countries`` field; otherwise
        only when the list names it."""
        countries = self.get("countries")
        return countries is None or str(country) in countries

    #: The record fields whose value NAMES a callable, as ``'module:function'``.
    _CALLABLE_FIELDS = ("function", "inputs")

    def resolve(self, field: str = "function"):
        """Return the callable that ``field`` names (default ``function``).

        The record STORES the name, not the function, and that is deliberate on
        three counts -- the first two are this class's reasons for being a
        ``dict`` subclass at all:

        1. the record rides on ``df.attrs``, which ``pandas.io.parquet``
           serialises with a bare ``json.dumps``; a callable there turns any
           user's ``df.to_parquet()`` on an API frame into a ``TypeError``;
        2. pandas propagates ``attrs`` only when every input compares EQUAL,
           and a callable compares by IDENTITY -- after a module reload the
           record would silently stop propagating, where a string never does;
        3. resolving eagerly would IMPORT every country module to build the
           records, and a country module runs data reads at import (which is
           why ``tests/test_derivations.py`` reads them with ``ast``).

        So resolution is lazy and stores nothing: the name stays greppable,
        serialisable and comparable by value, and this hands you the function.

        Raises ``KeyError`` if *field* is not one that names a callable, or if
        the record does not carry it; ``ValueError`` / ``AttributeError`` (from
        :func:`resolve_callable`) if the name is malformed or does not resolve.
        """
        if field not in self._CALLABLE_FIELDS:
            raise KeyError(
                f"{field!r} does not name a callable; "
                f"resolvable fields are {list(self._CALLABLE_FIELDS)}")
        spec = self.get(field)
        if spec is None:
            raise KeyError(f"{self.get('key')}: no {field!r} recorded")
        return resolve_callable(spec)

    @classmethod
    def from_config(cls, key: str, block: Mapping[str, Any],
                    file_country: str | None) -> "DerivationRecord":
        """Build from one YAML entry, refusing an incomplete one.

        ``file_country`` is the country whose ``_/derivations.yml`` the entry
        sits in, or ``None`` for the framework file; the key's country slot
        must agree with it.
        """
        country, table, name = parse_key(key)
        expected = file_country or ""
        if country != expected:
            where = (f"countries/{file_country}/_/derivations.yml" if file_country
                     else "lsms_library/derivations.yml (framework)")
            raise ValueError(
                f"{key}: key country slot {country!r} does not match the file it "
                f"sits in ({where} -> expected {expected!r})")
        if not isinstance(block, Mapping):
            raise ValueError(f"{key}: entry must be a mapping, got {type(block).__name__}")
        missing = [f for f in REQUIRED_FIELDS if not block.get(f)]
        if missing:
            raise ValueError(
                f"{key}: derivation record is missing {missing}.  A record that "
                f"cannot say what it did (rule, function), to what (inputs, "
                f"raw_variables) and why (assumptions) is not a record.")
        unknown = sorted(set(block) - set(_FIELDS) - {"key", "country", "table", "name"})
        if unknown:
            raise ValueError(f"{key}: unknown field(s) {unknown}; known: {list(_FIELDS)}")
        assumptions = block["assumptions"]
        if not isinstance(assumptions, list) or not assumptions:
            raise ValueError(f"{key}: assumptions must be a non-empty list")
        clean_assumptions = []
        for a in assumptions:
            if not isinstance(a, Mapping) or not a.get("text"):
                raise ValueError(f"{key}: each assumption needs a text: {a!r}")
            basis = a.get("basis")
            if not basis:
                raise ValueError(
                    f"{key}: assumption {a.get('text')!r} has no basis.  A basis "
                    f"is what stops a modelling choice being read as a fact.")
            if basis not in BASES:
                raise ValueError(f"{key}: basis {basis!r} is not one of {BASES}")
            clean_assumptions.append({k: a[k] for k in ("text", "basis", "evidence")
                                      if a.get(k) is not None})
        for spec_field in ("function", "inputs"):
            spec = block[spec_field]
            if not isinstance(spec, str) or ":" not in spec:
                raise ValueError(
                    f"{key}: {spec_field} must be a dotted 'module:function', got {spec!r}")
        raw = block["raw_variables"]
        if isinstance(raw, str):
            raw = [raw]
        if not isinstance(raw, list) or not raw:
            raise ValueError(f"{key}: raw_variables must be a non-empty list")
        waves = block.get("waves", "all")
        if waves != "all":
            if isinstance(waves, str):
                waves = [waves]
            if not isinstance(waves, list) or not waves:
                raise ValueError(f"{key}: waves must be a non-empty list or 'all'")
            waves = [str(w) for w in waves]
        columns = block.get("columns") or []
        if isinstance(columns, str):
            columns = [columns]
        countries = block.get("countries")
        if countries is not None:
            if file_country is not None:
                raise ValueError(
                    f"{key}: countries is a framework-entry field; an entry in "
                    f"countries/{file_country}/_/derivations.yml applies to "
                    f"{file_country} alone")
            if (not isinstance(countries, list)
                    or not all(isinstance(c, str) and c.strip() for c in countries)):
                raise ValueError(
                    f"{key}: countries must be a list of country names (it may "
                    f"be empty), got {countries!r}")
            countries = [c.strip() for c in countries]
            if len(set(countries)) != len(countries):
                raise ValueError(f"{key}: countries names a country twice: {countries!r}")
        rows = block.get("rows")
        if rows is not None:
            if isinstance(rows, bool) or not isinstance(rows, (int, Mapping)):
                raise ValueError(
                    f"{key}: rows must be a mapping selector "
                    f"(e.g. {{s: produced}}), the integer 0 (a DELETION: the "
                    f"derived rows are dropped, so none carry the key), or "
                    f"null, got {rows!r}")
            if isinstance(rows, int) and rows != 0:
                raise ValueError(
                    f"{key}: a numeric rows is only ever 0 (a DELETION -- the "
                    f"derived rows are dropped, so none carry the key); got "
                    f"{rows!r}.  A nonzero served count is measured off the "
                    f"frame, not declared.")
        return cls(
            key=key, country=country or None, countries=countries,
            table=table or None, name=name,
            waves=waves, columns=list(columns),
            rows=rows if isinstance(rows, int) else (dict(rows) if rows is not None else None),
            rule=str(block["rule"]).strip(), function=block["function"],
            inputs=block["inputs"], raw_variables=[str(r) for r in raw],
            assumptions=clean_assumptions,
            validated_against=block.get("validated_against"),
            contents=block.get("contents"),
            since=str(block["since"]) if block.get("since") is not None else None,
        )


# ---------------------------------------------------------------------------
# config loading
# ---------------------------------------------------------------------------

def derivations_yml_path(country: str) -> Path:
    """Resolved via ``countries_root()`` so ``LSMS_COUNTRIES_ROOT`` is honoured."""
    return Path(countries_root()) / country / "_" / "derivations.yml"


def framework_yml_path() -> Path:
    """The framework file, beside the canonical ``data_info.yml``."""
    return Path(str(files("lsms_library") / "derivations.yml"))


class _RegistryLoader(UniqueKeySchemeLoader):
    _duplicate_key_context = 'while constructing a derivation registry mapping'


def _load(path: Path, file_country: str | None) -> dict[str, DerivationRecord]:
    if not path.exists():
        return {}
    with path.open("r", encoding="utf-8") as handle:
        data = yaml.load(handle, Loader=_RegistryLoader) or {}
    if not isinstance(data, Mapping):
        raise ValueError(f"{path}: top level must be a mapping of key -> entry")
    out: dict[str, DerivationRecord] = {}
    for key, block in data.items():
        out[str(key)] = DerivationRecord.from_config(str(key), block, file_country)
    return out


@lru_cache(maxsize=None)
def derivation_records(country: str) -> dict[str, DerivationRecord]:
    """``{key: DerivationRecord}`` for one country; ``{}`` when it has none.

    Cached, so records are immutable.  Clear with
    ``derivation_records.cache_clear()`` after editing config in a session.
    A malformed file RAISES: that is a config bug someone must fix.
    """
    return _load(derivations_yml_path(country), country)


@lru_cache(maxsize=None)
def framework_records() -> dict[str, DerivationRecord]:
    """Entries of ``lsms_library/derivations.yml`` (empty country slot)."""
    return _load(framework_yml_path(), None)


def records_for(country: str, table: str | None = None
                ) -> dict[str, DerivationRecord]:
    """The country's records plus the framework's, optionally for one table.

    An entry with an empty table slot applies to every table.  A framework
    entry whose ``countries`` does not name *country* is left out
    (:meth:`DerivationRecord.applies_to`).
    """
    out = dict(derivation_records(country))
    out.update({k: r for k, r in framework_records().items() if r.applies_to(country)})
    if table is not None:
        out = {k: r for k, r in out.items() if r.table in (None, table)}
    return out


# ---------------------------------------------------------------------------
# dotted callables
# ---------------------------------------------------------------------------

_COUNTRY_MODULE_PREFIX = "lsms_library.countries."


def _load_module_by_path(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    mod = importlib.util.module_from_spec(spec)
    # Registered BEFORE exec, as importlib's recipe does, so the module is
    # findable by name afterwards (inspect / pickle / sys.modules lookups).
    sys.modules[name] = mod
    try:
        spec.loader.exec_module(mod)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return mod


@lru_cache(maxsize=None)
def _resolve_module(module: str):
    """``lsms_library.countries.<C>._.<mod>`` by PATH; anything else by import."""
    if module.startswith(_COUNTRY_MODULE_PREFIX):
        rest = module[len(_COUNTRY_MODULE_PREFIX):].split(".")
        # <C>._.<mod>  or  <C>.<wave>._.<mod>
        if len(rest) < 3 or rest[-2] != "_":
            raise ImportError(
                f"{module}: a country module is spelled "
                f"lsms_library.countries.<C>._.<module> (or <C>.<wave>._.<module>)")
        path = Path(countries_root()).joinpath(*rest[:-1]) / f"{rest[-1]}.py"
        if not path.exists():
            raise ImportError(f"{module}: {path} does not exist")
        return _load_module_by_path(path, "_derivations_" + "_".join(rest))
    return importlib.import_module(module)


def resolve_callable(spec: str):
    """``'module:function'`` -> the callable.  Raises if either half is missing."""
    if not isinstance(spec, str) or ":" not in spec:
        raise ValueError(f"expected 'module:function', got {spec!r}")
    module, _, fn_name = spec.partition(":")
    mod = _resolve_module(module.strip())
    fn = getattr(mod, fn_name.strip(), None)
    if fn is None or not callable(fn):
        raise AttributeError(f"{spec}: {module} has no callable {fn_name!r}")
    return fn


def derive_function_names(module_path: Path) -> list[str]:
    """Top-level ``def derive_*`` names in a source file, WITHOUT importing it.

    The reverse direction of the drift test: every such function in a country
    module must be registered.  ``ast`` rather than import, because a country
    module executes data reads at module level.
    """
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    return sorted(n.name for n in tree.body
                  if isinstance(n, ast.FunctionDef) and n.name.startswith("derive_"))


# ---------------------------------------------------------------------------
# attrs
# ---------------------------------------------------------------------------

def _key_counts(df: pd.DataFrame) -> dict[str, int]:
    """Rows per key in the ``Derivation`` column; a ``'a+b'`` value counts under each."""
    if COLUMN not in df.columns:
        return {}
    col = df[COLUMN]
    col = col[col.notna()].astype(str)
    if col.empty:
        return {}
    parts = col.str.split(MULTI_SEP, regex=False).explode().str.strip()
    parts = parts[parts != ""]
    return {str(k): int(v) for k, v in parts.value_counts().items()}


def summary_for_frame(df: pd.DataFrame, country: str, table: str | None
                      ) -> dict[str, dict[str, Any]]:
    """``{key: {'rows': n, 'columns': [...], 'in': table}}`` for one frame.

    Counts come from the frame's own ``Derivation`` column, so a frame sliced
    to one wave reports only what it carries.  A registered entry for this
    table that the frame does not carry is listed with ``rows: 0`` -- the
    design's deletion case ("a row that was dropped has nowhere to carry a
    key"), and an honest zero for a slice that excludes the derived waves.
    """
    counts = _key_counts(df)
    registry = records_for(country, table) if table else records_for(country)
    out: dict[str, dict[str, Any]] = {}
    for key, n in counts.items():
        rec = registry.get(key)
        out[key] = {"rows": n,
                    "columns": list(rec.columns) if rec is not None else [],
                    "in": table}
    for key, rec in registry.items():
        if key not in out:
            out[key] = {"rows": 0, "columns": list(rec.columns), "in": table}
    return out


def attach(df: pd.DataFrame, country: str, table: str | None) -> None:
    """Attach ``df.attrs['derivations'] = {country: summary}``.

    Never raises: a metadata annotation that can break a data call is worse
    than no annotation (the rule ``population.attach`` and ``recall.attach``
    follow).  Attaches nothing when there is nothing to say.
    """
    try:
        summary = summary_for_frame(df, country, table)
        if not summary:
            return
        existing = df.attrs.get(ATTRS_KEY)
        merged = dict(existing) if isinstance(existing, dict) else {}
        merged[country] = summary
        df.attrs[ATTRS_KEY] = merged
    except Exception as exc:                        # pragma: no cover - never fatal
        warnings.warn(f"{country}/{table}: could not attach the derivations "
                      f"summary ({type(exc).__name__}: {exc}); the data are unaffected.")


def merge_attrs(frames: Iterable[Any]) -> dict[str, dict[str, Any]]:
    """Union the ``derivations`` attrs of several frames, for ``Feature()`` assembly.

    ``attrs`` survive an operation only when every input agrees, so a
    cross-country ``concat`` always lands in the ``{}`` case; a re-attach is
    therefore load-bearing (``CLAUDE.md``, "Panel ID Transitive Chains").
    Wired from ``Feature.__call__`` since GH #873 -- the follow-on named in
    ``SkunkWorks/derived_values.org`` §"One level up", where the summary at
    the ``Feature()`` level is an ``attrs`` pointer downward.

    Each element may be a **frame** or the bare ``attrs`` **mapping** captured
    from one.  ``Feature`` captures the mapping before assembly (the frame
    itself is reshaped by ``_harmonize_country_frame`` on the way), so both
    shapes have to work.
    """
    out: dict[str, dict[str, Any]] = {}
    for f in frames:
        got = (getattr(f, "attrs", f) or {}).get(ATTRS_KEY)
        if isinstance(got, dict):
            for c, summ in got.items():
                out.setdefault(c, {}).update(summ)
    return out


# ---------------------------------------------------------------------------
# the corpus table
# ---------------------------------------------------------------------------

TABLE_COLUMNS = ["key", "country", "countries", "table", "name", "waves", "columns", "rows",
                 "bases", "n_assumptions", "validated_against", "since",
                 "function", "inputs"]


def derivations_table(country: str | list[str] | None = None) -> pd.DataFrame:
    """Every registered derivation, one row per key -- the coverage-matrix shape.

    Assembled from the packaged per-country ``_/derivations.yml`` files plus
    the framework file, so it works from an installed wheel.  A derivation the
    census found that is not in this table is a visible gap.  Asked for named
    countries, it lists their own entries and the framework entries whose
    ``countries`` names one of them; asked for none, every entry.
    """
    from .catalog import countries as _countries
    if country is None:
        names = list(_countries())
    elif isinstance(country, str):
        names = [country]
    else:
        names = list(country)
    recs: list[DerivationRecord] = []
    for name in names:
        recs.extend(derivation_records(name).values())
    if country is None:
        recs.extend(framework_records().values())
    else:
        # A framework entry scoped to named countries is listed with them.
        recs.extend(r for r in framework_records().values()
                    if r.countries is not None and any(n in r.countries for n in names))
    rows = []
    for r in recs:
        rows.append({
            "key": r.key, "country": r.country,
            "countries": (None if r.countries is None
                          else ", ".join(r.countries) or "none"),
            "table": r.table, "name": r.name,
            "waves": "all" if r.waves == "all" else ", ".join(r.waves),
            "columns": ", ".join(r.columns or []),
            # 0 names a deletion, and is falsy: it must not read as "no selector".
            "rows": json.dumps(r.rows) if r.rows or r.rows == 0 else None,
            "bases": "+".join(r.bases),
            "n_assumptions": len(r.assumptions or []),
            "validated_against": r.validated_against, "since": r.since,
            "function": r.function, "inputs": r.inputs,
        })
    df = pd.DataFrame(rows, columns=TABLE_COLUMNS)
    return df.set_index("key").sort_index()


def _missing_codes_native():
    from .missing_codes import native
    return native()


def call_inputs(record: DerivationRecord, wave: str | None = None,
                country: str | None = None) -> pd.DataFrame:
    """Run the entry's ``inputs`` callable and return the raw-input frame.

    A callable with a ``country`` parameter is a framework entry's dispatcher
    to each country's own reader (the ``plot_labor`` entries, GH #2142 /
    #2115): it is passed *country*, which ``Country.derivation_inputs``
    supplies, and refused without one.  A callable without one is called as
    before, so no existing entry changes.

    A callable with a ``wave`` parameter is called once per wave in the
    entry's scope (or the one ``wave`` given) and the frames concatenated;
    one without is called bare.  An entry scoped to all waves whose callable's
    ``wave`` has a default is called bare when no ``wave`` is given, and that
    call covers every wave (GH #2147 review: the purchase-gap entry).  The
    frame is at whatever grain the inputs have -- nothing requires one row
    per served row.
    """
    fn = resolve_callable(record.inputs)
    params = inspect.signature(fn).parameters
    if "country" in params:
        if country is None:
            raise ValueError(
                f"{record.key}: inputs callable reads one country's files; pass "
                f"country=..., or call Country(<name>).derivation_inputs(...)")
        if not record.applies_to(country):
            raise KeyError(f"{record.key} is not stamped in {country}")
        fn = functools.partial(fn, country=str(country))
    if "wave" in params:
        if wave is not None:
            waves = [str(wave)]
        elif (record.waves == "all"
              and params["wave"].default is not inspect.Parameter.empty):
            with _missing_codes_native():      # GH #1983, as below
                return fn()
        elif record.waves == "all":
            raise ValueError(
                f"{record.key}: inputs callable takes a wave but the entry is "
                f"scoped to all waves; pass wave=...")
        else:
            waves = list(record.waves)
        # GH #1983: inputs are the stored answers, missing-value codes included.
        with _missing_codes_native():
            frames = [fn(wave=w) for w in waves]
        return pd.concat(frames) if len(frames) > 1 else frames[0]
    with _missing_codes_native():
        return fn()

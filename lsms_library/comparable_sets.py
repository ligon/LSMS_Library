"""Report-only "part above whole" screens on curated comparable sets (ruling A5).

Ruling A5 (@ligon, 2026-12-20, ``DECISIONS.org``): one read-time screen beside
Site Q that names a served row whose PART exceeds its WHOLE.  It never alters
a value, it moves no cache hash, and it reports on Site Q's channels: the
ledger and :func:`~lsms_library.quantity_audit.quantity_reports`, each kind
under its own site and warning class, made fatal by ``LSMS_QUANTITY_STRICT``.

==================================  ================  =========================
kind (and site)                     table             part against whole
==================================  ================  =========================
``sale-above-harvest``              crop_production   ``Quantity_sold`` against
(GH #2140, #2139, #2144, #2146)                       ``Quantity``
``sale-value-above-harvest-value``  crop_production   ``Value_sold`` against
(GH #2112)                                            ``Value_harvested``
``purchase-above-use``              plot_inputs       ``Quantity_purchased``
(GH #2123, ruling U11)                                against ``Quantity``
==================================  ================  =========================

A part above its whole is not by itself an error.  A sale question can cover
a longer window than the harvest question (Nigeria W1/W2), a household can
sell from stocks or keep part of an input it bought, and either answer can be
mis-keyed.  The screen says which rows to look at; it does not say which
answer is wrong.

What is compared
----------------
Only the pairs a country DECLARES comparable.  The declaration is
``countries/{C}/_/comparable_sets.yml``, a sibling of ``population.yml``.  A
``.yml`` there is not a build input (``Wave._input_hash`` hashes ``_/`` files
by suffix, and ``.yml`` is not one of them), so editing it moves no hash.  Its
top-level keys are comparison KINDS (:data:`KINDS`); each holds a list of
SETS.  A set names the served waves, the unit labels, the condition labels
(or ``not-recorded``), the crops, the ``production_obs`` patterns (the module
or line the row came from; ``input_obs`` on ``plot_inputs``), whether a
positive sale or purchase value is required, and its evidence::

    sale-above-harvest:
      - name: ihs-g-i
        waves: ['2010-11', '2013-14']
        units: [Kilogramme, 50 kg Bag]        # or: all (label equality only)
        conditions: [shelled, unshelled]      # or: all / not-recorded
        crops: all                            # or a list of served labels
        obs: ['reported:G:\\d+']              # full-match regexes, or: all
        exclude_obs: ['reported:G:48']
        require_value: true
        evidence: >-
          Why these pairs are like with like, and what the country's
          CONTENTS.org says about them.

``exclude_units`` and ``exclude_conditions`` go with ``all``.  ``crops`` holds
labels of the kind's item axis: the crop, or the ``input`` of ``plot_inputs``.

For ``sale-above-harvest``, ``sized_units`` may supplement a list of
``units`` with labels that each cover several container sizes. This mapping
gives the production-unit codes for each such label in that wave, e.g.
``Sack/Bag: [11, 12, 13, 14]`` in Nigeria W1. Both ``harvest_unit_code``
and ``sold_unit_code`` must be present, agree and belong to the shared
label. A projection without either column still judges the ordinary list.

Two fields say what a kind does not serve, so that a file cannot leave it
unsaid:

- ``part_unit: same-as-whole`` is required where the table serves no unit for
  the part (``plot_inputs`` has one ``u``, ruling U5(i)).  It is the claim that
  the form asks the part in the whole's unit, and the set's evidence must
  support it.  It is refused where the table serves the part's own unit.
- ``units: not-applicable`` is required where both columns are amounts of
  money, and refused elsewhere.  Such a kind also takes ``conditions:
  not-recorded`` and ``require_value: false``, having no such columns.

A wave belongs to one set, or to several whose ``crops`` lists do not
overlap (fertilizer and pesticide have different units), so no row is judged
twice.
``understated_by_up_to`` (a number, in the set's unit) says that the served
sold quantity can fall short of the recorded one by up to that much (Ethiopia
2013-14 serves the kilograms of a kilos-and-grams answer).  A pair that the
shortfall could push above the harvest is counted ``indeterminate`` and is
not judged.  :func:`comparable_sets` refuses an unknown kind, field or value
(:class:`ComparableSetError`), so a typo fails loudly.  The error is an
``Exception`` and not a ``ValueError``: ``check_quantities`` lets it
propagate rather than reading it as "could not run".

What is counted
---------------
Every row of a wave that records a sale (a positive part or a positive value;
for the sale-value kind also a positive ``Quantity_sold``), or a purchase,
lands in exactly ONE bucket, tested in this order:

==========================  =================================================
``farm_level``              the row is ``plot_id='Farm-level'``: the sale
                            is held at household level, with no harvest
``outside_set``             no set declares the wave, or the crop or the
                            ``production_obs`` is outside its set
``no_whole``                no positive whole; for the sale-value kind also a
                            value on no positive harvest
``no_part``                 no positive part (a value-only sale); for the
                            purchase kind also a quantity whose ``Purchased``
                            answer is not yes
``unit_unrecorded``         either unit is missing or ``Unknown``
``unit_mismatch``           the two units or known sizes differ
``unit_outside_set``        same label, undeclared or lacking an admitted
                            pair of size codes
``condition_unrecorded``    either condition is missing or
                            ``unknown_condition`` (only where the set
                            compares conditions)
``condition_mismatch``      the two conditions differ
``condition_outside_set``   same condition, not one the set declares
``no_value``                the set requires a positive value, and the row
                            has none
``indeterminate``           a declared shortfall could put the sale above
                            the harvest
``checked``                 judged; ``above`` and ``above_twice`` are
                            subsets of it
==========================  =================================================

A sale is above the harvest when ``part > whole * (1 + 1e-6)``, and above
twice when ``part > 2 * whole * (1 + 1e-6)``, the issues' own definitions.
:func:`comparable_set_coverage` returns the per-wave counts.  A report (one
per wave that names a row) carries the same counts.  A wave that names no
row files no report, so the ledger and the warnings hold only rows to look
at.  A declared label or pattern that matches nothing in a wave the frame
holds would quietly empty the set, so :func:`unmatched_declarations` lists
them and the screen warns.

Adding a kind
-------------
A kind is one :class:`Kind`: a table, its part and whole columns, its item and
row axes, and its unit, condition and value columns, each of which may be
absent.  It also needs a site constant and a warning subclass in
``quantity_audit``.  :func:`screen_comparable_sets` runs each kind of a table in
its own guard, so one that cannot run does not silence another.

Cache
-----
Read path only.  The screen is reached from ``quantity_audit.check_quantities``,
which runs in ``Country._finalize_result``.  Both are in
``_build_registry._EXCLUDED_CALLABLES``, and so is every callable here, so no
fingerprint folds this module and an edit to it moves no hash.
"""
from __future__ import annotations

import math
import re
import warnings
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import yaml

from . import quantity_audit as Q
from .paths import countries_root

__all__ = [
    "REGISTRY_FILE", "KINDS", "BUCKETS", "TOLERANCE", "Kind", "ComparableSet",
    "ComparableSetError", "comparable_sets", "audit_comparable_sets",
    "screen_comparable_sets", "comparable_set_coverage", "unmatched_declarations",
]

#: The per-country file, under ``countries/<C>/_/``.
REGISTRY_FILE = "comparable_sets.yml"

#: The issues' tolerance: ``part > whole * (1 + TOLERANCE)`` is above.
TOLERANCE = 1e-6

#: The plot sentinel of a sale held at household level (GH #1457).
FARM_LEVEL = "Farm-level"

#: The partition, in the order a row is tested.  ``rows`` is their sum.
BUCKETS = (
    "farm_level", "outside_set", "no_whole", "no_part", "unit_unrecorded",
    "unit_mismatch", "unit_outside_set", "condition_unrecorded",
    "condition_mismatch", "condition_outside_set", "no_value", "indeterminate",
    "checked",
)

#: The reasons a row is ``outside_set``, in the order they are tested.
OUTSIDE_REASONS = ("wave", "crop", "obs")


class ComparableSetError(Exception):
    """A ``comparable_sets.yml`` the loader refuses.

    An ``Exception``, not a ``ValueError`` / ``KeyError`` / ``RuntimeError``:
    ``check_quantities`` re-raises it, so a malformed file fails the read
    instead of being reported as a screen that could not run.
    """


@dataclass(frozen=True)
class Kind:
    """One comparison: a part that should not exceed its whole, on one table."""
    site: str
    table: str
    part: str
    whole: str
    part_noun: str
    whole_noun: str
    warning: type
    #: The end of "screen could not run" and the caveat of a report.
    unrun: str
    caveat: str
    #: The unit columns.  ``whole_unit`` None: two amounts of money.
    #: ``part_unit`` None beside a whole unit: the part's unit is not served,
    #: and a set must declare ``part_unit: same-as-whole``.
    whole_unit: str | None = None
    part_unit: str | None = None
    #: The condition columns, both or neither.
    whole_condition: str | None = None
    part_condition: str | None = None
    #: What was paid for the part, for ``require_value``.
    value: str | None = None
    #: Another column whose positive entry records the event.
    event_column: str | None = None
    #: The whole counts only where this column is positive.
    whole_requires: str | None = None
    #: The part counts only where this yes/no column is True.
    part_requires: str | None = None
    #: The item axis ``crops`` names and the row axis ``obs`` names.
    item: str = "j"
    obs: str = "production_obs"
    event: str = "sale"
    #: Optional columns copied onto each offender where the frame has them.
    context: tuple[str, ...] = ()
    unit_unknown: tuple[str, ...] = ("Unknown",)
    condition_unknown: tuple[str, ...] = ("unknown_condition",)


#: The registered kinds; see "Adding a kind" above.
KINDS: dict[str, Kind] = {
    Q._SALE_ABOVE_HARVEST_SITE: Kind(
        site=Q._SALE_ABOVE_HARVEST_SITE, table="crop_production",
        part="Quantity_sold", whole="Quantity",
        part_unit="Unit_sold", whole_unit="u",
        part_condition="Condition_sold", whole_condition="condition",
        value="Value_sold", part_noun="sold", whole_noun="harvested",
        warning=Q.SaleAboveHarvestWarning,
        unrun="its sales are NOT known to stay within its harvests",
        caveat=("a sale question can cover a longer window than the harvest question, a "
                "household can sell from stocks, and either answer can be mis-keyed"),
        # Uganda's harvest status (A6 / GH #2153), where it is served (GH #2144).
        context=("harvest_status",)),
    # GH #2112.  Two amounts in the survey's currency, so no unit and no state.
    Q._SALE_VALUE_ABOVE_HARVEST_VALUE_SITE: Kind(
        site=Q._SALE_VALUE_ABOVE_HARVEST_VALUE_SITE, table="crop_production",
        part="Value_sold", whole="Value_harvested",
        event_column="Quantity_sold", whole_requires="Quantity",
        part_noun="sale value", whole_noun="estimated harvest value",
        warning=Q.SaleValueAboveHarvestValueWarning,
        unrun="its sale values are NOT known to stay within its harvest values",
        caveat=("the harvest value is the respondent's estimate, a sale question can cover "
                "a longer window than the harvest question, the crop sold can differ in "
                "quality or price from the rest, and either answer can be mis-keyed")),
    # GH #2123, ruling U11.  ``plot_inputs`` serves one ``u`` (ruling U5(i)).
    Q._PURCHASE_ABOVE_USE_SITE: Kind(
        site=Q._PURCHASE_ABOVE_USE_SITE, table="plot_inputs",
        part="Quantity_purchased", whole="Quantity", whole_unit="u",
        value="Value_purchased", part_requires="Purchased",
        item="input", obs="input_obs", event="purchase",
        part_noun="purchased", whole_noun="used",
        warning=Q.PurchaseAboveUseWarning,
        unrun="its purchases are NOT known to stay within its use",
        caveat=("a household can keep part of an input it bought or use it on another "
                "plot, and either answer can be mis-keyed")),
}

_FIELDS = frozenset({
    "name", "waves", "units", "exclude_units", "conditions", "exclude_conditions",
    "crops", "obs", "exclude_obs", "require_value", "understated_by_up_to",
    "part_unit", "sized_units", "evidence"})
_REQUIRED = ("name", "waves", "units", "conditions", "crops", "obs",
             "require_value", "evidence")
_ALL = "all"
_NOT_RECORDED = "not-recorded"
_NOT_APPLICABLE = "not-applicable"
_SAME_AS_WHOLE = "same-as-whole"


@dataclass(frozen=True)
class ComparableSet:
    """One declared comparable set (see the module docstring for the fields)."""
    kind: str
    name: str
    waves: tuple[str, ...]
    units: tuple[str, ...] | None          # None: all (label equality), or not-applicable
    exclude_units: tuple[str, ...]
    conditions: tuple[str, ...] | str      # a tuple, "all" or "not-recorded"
    exclude_conditions: tuple[str, ...]
    crops: tuple[str, ...] | None          # None: all
    obs: tuple[str, ...] | None            # None: all
    exclude_obs: tuple[str, ...]
    require_value: bool
    understated_by_up_to: float
    evidence: str
    sized_units: tuple[tuple[str, tuple[int, ...]], ...] = ()


def _labels_field(path, where, value, field, *, allow=(), sentinels=()):
    """A field holding ``all`` (or another keyword in *allow*) or a label list."""
    if isinstance(value, str) and value in allow:
        return value
    if (not isinstance(value, list) or not value
            or not all(isinstance(v, str) and v.strip() == v and v for v in value)):
        words = " or ".join(repr(a) for a in allow)
        raise ComparableSetError(
            f"{path}: {where}: {field} must be {words + ' or ' if words else ''}"
            f"a non-empty list of label strings (quote numbers), not {value!r}")
    if len(set(value)) != len(value):
        raise ComparableSetError(f"{path}: {where}: {field} lists a label twice: {value!r}")
    bad = [v for v in value if v in sentinels]
    if bad:
        raise ComparableSetError(
            f"{path}: {where}: {field} names {bad!r}, the missing-label sentinel, "
            f"which is never comparable")
    return tuple(value)


def _patterns(path, where, value, field):
    if value == _ALL and field == "obs":
        return None
    if (not isinstance(value, list) or not value
            or not all(isinstance(v, str) and v for v in value)):
        raise ComparableSetError(
            f"{path}: {where}: {field} must be {'all or ' if field == 'obs' else ''}"
            f"a non-empty list of regular expressions, not {value!r}")
    for v in value:
        try:
            re.compile(v)
        except re.error as exc:
            raise ComparableSetError(f"{path}: {where}: {field} {v!r} is not a "
                                     f"regular expression ({exc})") from None
    return tuple(value)


def _sized_units(path, where, entry, kind, units):
    """Labels requiring a second check on one shared production-unit card."""
    if "sized_units" not in entry:
        return ()
    if kind.site != Q._SALE_ABOVE_HARVEST_SITE or not isinstance(units, tuple):
        raise ComparableSetError(
            f"{path}: {where}: sized_units needs a sale-above-harvest set with a units list")
    sizes = entry["sized_units"]
    if not isinstance(sizes, dict) or not sizes:
        raise ComparableSetError(f"{path}: {where}: sized_units must map labels to code lists")
    labels = _labels_field(path, where, list(sizes), "sized_units", sentinels=kind.unit_unknown)
    used = set()
    for label in labels:
        codes = sizes[label]
        if label in units:
            raise ComparableSetError(
                f"{path}: {where}: sized_units label {label!r} is already in units")
        if (not isinstance(codes, list) or len(codes) < 2
                or not all(type(c) is int and c > 0 for c in codes)
                or len(set(codes)) != len(codes) or used.intersection(codes)):
            raise ComparableSetError(
                f"{path}: {where}: sized_units for {label!r} needs at least two distinct "
                "positive integer codes, each belonging to only one label")
        used.update(codes)
    return tuple((label, tuple(sizes[label])) for label in labels)


def _check_shape(path: Path, where: str, entry: dict[str, Any], kind: Kind) -> None:
    """Refuse a set that is silent, or wrong, about a column its kind lacks."""
    if kind.whole_unit is None:
        if entry["units"] != _NOT_APPLICABLE:
            raise ComparableSetError(
                f"{path}: {where}: units must be {_NOT_APPLICABLE!r}, not "
                f"{entry['units']!r}: {kind.part} and {kind.whole} are amounts of money")
        for field in ("exclude_units", "understated_by_up_to"):
            if field in entry:
                raise ComparableSetError(f"{path}: {where}: {field} needs a unit, and "
                                         f"this kind has none")
    elif entry["units"] == _NOT_APPLICABLE:
        raise ComparableSetError(f"{path}: {where}: units {_NOT_APPLICABLE!r} goes only "
                                 f"with a kind that compares amounts of money")
    if kind.whole_unit is not None and kind.part_unit is None:
        if entry.get("part_unit") != _SAME_AS_WHOLE:
            raise ComparableSetError(
                f"{path}: {where}: part_unit must be {_SAME_AS_WHOLE!r}: {kind.table} serves "
                f"no unit for {kind.part}, so the set must claim, with evidence, that it is "
                f"asked in the unit of {kind.whole}")
    elif "part_unit" in entry:
        raise ComparableSetError(f"{path}: {where}: part_unit goes only with a kind whose "
                                 f"part has a unit that is not served")
    if kind.whole_condition is None and entry["conditions"] != _NOT_RECORDED:
        raise ComparableSetError(f"{path}: {where}: conditions must be {_NOT_RECORDED!r}: "
                                 f"{kind.table} has no pair of conditions for this kind")
    if kind.value is None and entry["require_value"] is True:
        raise ComparableSetError(f"{path}: {where}: require_value must be false: this kind "
                                 f"has no separate value column")


def _parse_registry(data: Any, path: Path) -> tuple[ComparableSet, ...]:
    """Validate a loaded ``comparable_sets.yml``; refuse anything unknown."""
    if data is None:
        return ()
    if not isinstance(data, dict):
        raise ComparableSetError(f"{path}: the top level must be a mapping of "
                                 f"comparison kinds to lists of sets")
    unknown = sorted(str(k) for k in set(data) - set(KINDS))
    if unknown:
        raise ComparableSetError(f"{path}: unknown comparison kind(s) {unknown}; "
                                 f"registered: {sorted(KINDS)}")
    out: list[ComparableSet] = []
    for kind_name, entries in data.items():
        kind = KINDS[kind_name]
        if not isinstance(entries, list) or not entries:
            raise ComparableSetError(f"{path}: {kind_name} must be a non-empty list of sets")
        names: set[str] = set()
        wave_owners: dict[str, list[tuple[str, Any]]] = {}
        for entry in entries:
            if not isinstance(entry, dict):
                raise ComparableSetError(f"{path}: {kind_name} entry {entry!r} is not a mapping")
            extra = sorted(str(k) for k in set(entry) - _FIELDS)
            if extra:
                raise ComparableSetError(f"{path}: {kind_name} entry {entry.get('name')!r} "
                                         f"has unknown field(s) {extra}")
            missing = [f for f in _REQUIRED if f not in entry]
            if missing:
                raise ComparableSetError(f"{path}: {kind_name} entry {entry.get('name')!r} "
                                         f"lacks required field(s) {missing}")
            name = entry["name"]
            if not isinstance(name, str) or not name.strip() or name.strip() != name:
                raise ComparableSetError(f"{path}: {kind_name}: name must be a non-empty "
                                         f"string, not {name!r}")
            if name in names:
                raise ComparableSetError(f"{path}: {kind_name}: two sets are named {name!r}")
            names.add(name)
            where = f"{kind_name} set {name!r}"
            waves = _labels_field(path, where, entry["waves"], "waves")
            _check_shape(path, where, entry, kind)
            units = (_NOT_APPLICABLE if kind.whole_unit is None else
                     _labels_field(path, where, entry["units"], "units", allow=(_ALL,),
                                   sentinels=kind.unit_unknown))
            exclude_units = (_labels_field(path, where, entry["exclude_units"], "exclude_units")
                             if "exclude_units" in entry else ())
            if exclude_units and units != _ALL:
                raise ComparableSetError(f"{path}: {where}: exclude_units goes only with "
                                         f"units: all")
            conditions = _labels_field(path, where, entry["conditions"], "conditions",
                                       allow=(_ALL, _NOT_RECORDED),
                                       sentinels=kind.condition_unknown)
            exclude_conditions = (_labels_field(path, where, entry["exclude_conditions"],
                                                "exclude_conditions")
                                  if "exclude_conditions" in entry else ())
            if exclude_conditions and conditions != _ALL:
                raise ComparableSetError(f"{path}: {where}: exclude_conditions goes only "
                                         f"with conditions: all")
            crops = _labels_field(path, where, entry["crops"], "crops", allow=(_ALL,))
            for w in waves:
                for other, theirs in wave_owners.get(w, ()):
                    if _ALL in (crops, theirs) or set(crops) & set(theirs):
                        raise ComparableSetError(
                            f"{path}: {where}: wave {w!r} is also in set {other!r}; two sets "
                            f"share a wave only when both list their crops and no crop is "
                            f"in both, so no row is judged twice")
                wave_owners.setdefault(w, []).append((name, crops))
            obs = _patterns(path, where, entry["obs"], "obs")
            exclude_obs = (_patterns(path, where, entry["exclude_obs"], "exclude_obs")
                           if "exclude_obs" in entry else ())
            require_value = entry["require_value"]
            if not isinstance(require_value, bool):
                raise ComparableSetError(f"{path}: {where}: require_value must be true or "
                                         f"false, not {require_value!r}")
            short = entry.get("understated_by_up_to", 0.0)
            if (isinstance(short, bool) or not isinstance(short, (int, float))
                    or not math.isfinite(short) or short < 0):
                raise ComparableSetError(f"{path}: {where}: understated_by_up_to must be a "
                                         f"finite number >= 0, not {short!r}")
            evidence = entry["evidence"]
            if not isinstance(evidence, str) or not evidence.strip():
                raise ComparableSetError(f"{path}: {where} has no evidence; a comparable "
                                         f"set is a claim and must say how it was established")
            out.append(ComparableSet(
                kind=kind_name, name=name, waves=waves,
                units=None if units in (_ALL, _NOT_APPLICABLE) else units,
                exclude_units=exclude_units,
                sized_units=_sized_units(path, where, entry, kind, units),
                conditions=conditions, exclude_conditions=exclude_conditions,
                crops=None if crops == _ALL else crops, obs=obs, exclude_obs=exclude_obs,
                require_value=require_value, understated_by_up_to=float(short),
                evidence=evidence.strip()))
    return tuple(out)


@lru_cache(maxsize=None)
def _registry(country: str, root: str) -> tuple[ComparableSet, ...]:
    path = Path(root) / country / "_" / REGISTRY_FILE
    if not path.exists():
        return ()
    with open(path, encoding="utf-8") as fh:
        try:
            data = yaml.safe_load(fh)
        except yaml.YAMLError as exc:
            raise ComparableSetError(f"{path}: not valid YAML ({exc})") from None
    return _parse_registry(data, path)


def comparable_sets(country: str, kind: str | None = None) -> tuple[ComparableSet, ...]:
    """The sets *country* declares (of one *kind*, if given); ``()`` if none."""
    sets = _registry(str(country), str(countries_root()))
    return sets if kind is None else tuple(s for s in sets if s.kind == kind)


# ---------------------------------------------------------------------------
# Reading the frame
# ---------------------------------------------------------------------------

def _row_labels(df: pd.DataFrame, axis: str, pos: np.ndarray) -> np.ndarray | None:
    """Labels of *axis* at rows *pos* as ``str``, ``None`` where missing."""
    found = Q._axis(df, axis)
    if found is None:
        return None
    codes, cats = found
    sub = codes[pos]
    out = np.full(len(pos), None, dtype=object)
    ok = sub >= 0
    if ok.any():
        used = np.unique(sub[ok])
        names = np.array([None if _missing(cats[c]) else str(cats[c]) for c in used],
                         dtype=object)
        out[ok] = names[np.searchsorted(used, sub[ok])]
    return out


def _present(df: pd.DataFrame, axis: str, rows: np.ndarray) -> set[str]:
    """The distinct non-missing labels of *axis* on the rows where *rows*."""
    found = Q._axis(df, axis)
    if found is None:
        return set()
    codes, cats = found
    used = np.unique(codes[rows])
    return {str(cats[c]) for c in used if c >= 0 and not _missing(cats[c])}


def _missing(value: Any) -> bool:
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _column(df: pd.DataFrame, name: str, pos: np.ndarray) -> np.ndarray:
    if name not in df.columns:
        raise KeyError(f"column {name!r} is not in the frame")
    return Q._numeric(df[name])[pos]


def _matches(labels: np.ndarray, patterns: tuple[str, ...]) -> np.ndarray:
    """Whether each label fully matches any of *patterns* (missing: no)."""
    compiled = [re.compile(p) for p in patterns]
    cache: dict[str, bool] = {}
    out = np.zeros(len(labels), dtype=bool)
    for k, lab in enumerate(labels):
        if lab is None:
            continue
        hit = cache.get(lab)
        if hit is None:
            hit = cache[lab] = any(c.fullmatch(lab) for c in compiled)
        out[k] = hit
    return out


def _yes(answers: pd.Series) -> np.ndarray:
    """Where a yes/no column is True; missing and anything else is not yes."""
    return np.array([v is True or (isinstance(v, np.bool_) and bool(v))
                     for v in answers.to_numpy(dtype=object)], dtype=bool)


def _isin(labels: np.ndarray, allowed: tuple[str, ...]) -> np.ndarray:
    return pd.Series(labels, dtype=object).isin(allowed).to_numpy(dtype=bool)


@dataclass
class _Partition:
    pos: np.ndarray            # frame positions of the rows that record a sale or purchase
    wave: np.ndarray           # wave label per row
    bucket: np.ndarray         # index into BUCKETS per row
    outside: np.ndarray        # index into OUTSIDE_REASONS, -1 if not outside
    set_name: np.ndarray       # the set's name, or None
    part: np.ndarray
    whole: np.ndarray
    value: np.ndarray
    above: np.ndarray
    above_twice: np.ndarray
    labels: dict[str, np.ndarray | None]


def _partition(df: pd.DataFrame, kind: Kind, sets: tuple[ComparableSet, ...]) -> _Partition:
    """Assign every row recording a sale or purchase to one bucket (module docstring)."""
    for col in (kind.part, kind.whole, kind.value, kind.event_column, kind.whole_requires,
                kind.part_requires):
        if col is not None and col not in df.columns:
            raise KeyError(f"column {col!r} is not in the frame")
    part_all = Q._numeric(df[kind.part])
    event = part_all > 0
    for col in (kind.value, kind.event_column):
        if col is not None:
            event = event | (Q._numeric(df[col]) > 0)
    pos = np.flatnonzero(event)
    n = len(pos)
    part = part_all[pos]
    value = (np.full(n, np.nan) if kind.value is None else _column(df, kind.value, pos))
    whole = _column(df, kind.whole, pos)
    has_part = part > 0
    has_whole = whole > 0
    if kind.whole_requires is not None:
        has_whole &= _column(df, kind.whole_requires, pos) > 0
    if kind.part_requires is not None:
        has_part &= _yes(df[kind.part_requires].iloc[pos])
    wave = _row_labels(df, "t", pos)
    if wave is None:
        raise KeyError("the frame has no wave axis 't'")
    waves = {w for s in sets for w in s.waves}
    # Only the rows of a declared wave need their other labels (Uganda: two
    # waves of seven); the rest are farm_level or outside_set on t and plot.
    declared = np.flatnonzero(pd.Series(wave, dtype=object).isin(list(waves)).to_numpy())

    def labels_of(axis: str | None) -> np.ndarray | None:
        got = None if axis is None else _row_labels(df, axis, pos[declared])
        if got is None:
            return None
        full = np.full(n, None, dtype=object)
        full[declared] = got
        return full

    labels = {
        "t": wave,
        "plot": _row_labels(df, "plot", pos),
        "j": labels_of(kind.item),
        "obs": labels_of(kind.obs),
        "whole_unit": labels_of(kind.whole_unit),
        # None where the part's unit is not served; the unit test below then
        # rests on the set's ``part_unit: same-as-whole``.
        "part_unit": labels_of(kind.part_unit),
        "whole_condition": labels_of(kind.whole_condition),
        "part_condition": labels_of(kind.part_condition),
        "i": labels_of("i"),
    }
    nothing = np.full(n, None, dtype=object)
    j = labels["j"] if labels["j"] is not None else nothing
    set_of = np.empty(n, dtype=object)
    taken = np.zeros(n, dtype=bool)
    for s in sets:
        rows = _isin(wave, s.waves)
        # A wave shared by several sets: the item says which one (the loader
        # keeps their lists apart).  An item in none stays in the first, where
        # the crop test below puts it outside.
        mine = rows if s.crops is None else rows & _isin(j, s.crops)
        set_of[mine | (rows & ~taken)] = s
        taken |= rows
    set_name = np.empty(n, dtype=object)
    set_name[:] = [None if s is None else s.name for s in set_of]

    bucket = np.full(n, -1, dtype=np.int64)
    outside = np.full(n, -1, dtype=np.int64)

    def assign(mask: np.ndarray, name: str) -> None:
        free = mask & (bucket < 0)
        bucket[free] = BUCKETS.index(name)

    plot = labels["plot"] if labels["plot"] is not None else nothing
    assign(plot == FARM_LEVEL, "farm_level")

    # Scope: wave, then crop (or input), then the row the answer came from.
    in_set = np.array([s is not None for s in set_of], dtype=bool)
    out_reason = np.full(n, -1, dtype=np.int64)
    out_reason[~in_set] = OUTSIDE_REASONS.index("wave")
    crops_ok = np.ones(n, dtype=bool)
    obs_ok = np.ones(n, dtype=bool)
    obs = labels["obs"] if labels["obs"] is not None else nothing
    for s in sets:
        rows = set_name == s.name
        if not rows.any():
            continue
        if s.crops is not None:
            crops_ok[rows] = _isin(j[rows], s.crops)
        if s.obs is not None:
            obs_ok[rows] = _matches(obs[rows], s.obs)
        if s.exclude_obs:
            obs_ok[rows] &= ~_matches(obs[rows], s.exclude_obs)
    out_reason[in_set & ~crops_ok] = OUTSIDE_REASONS.index("crop")
    out_reason[in_set & crops_ok & ~obs_ok] = OUTSIDE_REASONS.index("obs")
    is_out = out_reason >= 0
    outside[is_out & (bucket < 0)] = out_reason[is_out & (bucket < 0)]
    assign(is_out, "outside_set")

    assign(~has_whole, "no_whole")
    assign(~has_part, "no_part")

    # Money has no unit to compare.  A part whose unit is not served is in the
    # whole's by the set's declaration (_check_shape), never by default.
    has_units = kind.whole_unit is not None
    wu = labels["whole_unit"] if labels["whole_unit"] is not None else nothing
    pu = (wu if has_units and kind.part_unit is None
          else labels["part_unit"] if labels["part_unit"] is not None else nothing)
    unit_missing = (pd.isna(pd.Series(wu, dtype=object)).to_numpy()
                    | pd.isna(pd.Series(pu, dtype=object)).to_numpy()
                    | _isin(wu, kind.unit_unknown) | _isin(pu, kind.unit_unknown))
    assign(has_units & unit_missing, "unit_unrecorded")
    same_unit = np.asarray(wu == pu, dtype=bool)
    assign(has_units & ~same_unit, "unit_mismatch")
    unit_ok = np.ones(n, dtype=bool)
    for s in sets:
        rows = set_name == s.name
        if not rows.any():
            continue
        if s.units is not None:
            unit_ok[rows] = _isin(wu[rows], s.units)
        if s.exclude_units:
            unit_ok[rows] &= ~_isin(wu[rows], s.exclude_units)
        # A folded label on its own never admits a pair. Match both codes
        # against this wave's list before comparing them (Nigeria, GH #2218).
        if s.sized_units and "harvest_unit_code" in df and "sold_unit_code" in df:
            harvest = _column(df, "harvest_unit_code", pos)
            sold = _column(df, "sold_unit_code", pos)
            for label, codes in s.sized_units:
                known = (rows & same_unit & (wu == label)
                         & np.isin(harvest, codes) & np.isin(sold, codes))
                assign(known & (harvest != sold), "unit_mismatch")
                unit_ok[known & (harvest == sold)] = True
    assign(~unit_ok, "unit_outside_set")

    wc = labels["whole_condition"] if labels["whole_condition"] is not None else nothing
    pc = labels["part_condition"] if labels["part_condition"] is not None else nothing
    cond_missing = (pd.isna(pd.Series(wc, dtype=object)).to_numpy()
                    | pd.isna(pd.Series(pc, dtype=object)).to_numpy()
                    | _isin(wc, kind.condition_unknown) | _isin(pc, kind.condition_unknown))
    same_cond = np.asarray(wc == pc, dtype=bool)
    compares = np.array([s is not None and s.conditions != _NOT_RECORDED for s in set_of],
                        dtype=bool)
    assign(compares & cond_missing, "condition_unrecorded")
    assign(compares & ~same_cond, "condition_mismatch")
    cond_ok = np.ones(n, dtype=bool)
    for s in sets:
        rows = set_name == s.name
        if not rows.any() or s.conditions == _NOT_RECORDED:
            continue
        if isinstance(s.conditions, tuple):
            cond_ok[rows] = _isin(wc[rows], s.conditions)
        if s.exclude_conditions:
            cond_ok[rows] &= ~_isin(wc[rows], s.exclude_conditions)
    assign(~cond_ok, "condition_outside_set")

    needs_value = np.array([s is not None and s.require_value for s in set_of], dtype=bool)
    assign(needs_value & ~(value > 0), "no_value")

    with np.errstate(invalid="ignore"):
        bound = whole * (1 + TOLERANCE)
        above = part > bound
        above_twice = part > 2 * bound
        short = np.array([0.0 if s is None else s.understated_by_up_to for s in set_of],
                         dtype="float64")
        indeterminate = ~above & (part + short > bound)
    assign(indeterminate, "indeterminate")
    assign(np.ones(n, dtype=bool), "checked")
    checked = bucket == BUCKETS.index("checked")
    return _Partition(pos=pos, wave=wave, bucket=bucket, outside=outside,
                      set_name=set_name, part=part, whole=whole, value=value,
                      above=above & checked, above_twice=above_twice & checked,
                      labels=labels)


def _counts(p: _Partition, rows: np.ndarray) -> dict[str, Any]:
    counts = {"rows": int(rows.sum())}
    for k, name in enumerate(BUCKETS):
        counts[name] = int((rows & (p.bucket == k)).sum())
    counts["above"] = int((rows & p.above).sum())
    counts["above_twice"] = int((rows & p.above_twice).sum())
    counts["outside_set_by"] = {r: int((rows & (p.outside == k)).sum())
                                for k, r in enumerate(OUTSIDE_REASONS)}
    return counts


def _set_names(sets: tuple[ComparableSet, ...], wave: str) -> str | None:
    """The name of the set declaring *wave*, or the names joined by `` + ``."""
    return " + ".join(s.name for s in sets if wave in s.waves) or None


def _sets_for(country: str, table: str, only: str | None = None
              ) -> list[tuple[Kind, tuple[ComparableSet, ...]]]:
    out = []
    for name, kind in KINDS.items():
        if kind.table != str(table) or only not in (None, name):
            continue
        sets = comparable_sets(country, name)
        if sets:
            out.append((kind, sets))
    return out


# ---------------------------------------------------------------------------
# Public entry points
# ---------------------------------------------------------------------------

def comparable_set_coverage(df: Any, *, country: str, table: str | None = None,
                            kind: str = Q._SALE_ABOVE_HARVEST_SITE) -> pd.DataFrame:
    """Per-wave counts of the partition (module docstring), for one *kind*.

    *table* defaults to the kind's own.  One row per wave holding a sale or
    purchase, index ``t``; columns ``set`` (the declaring set's name, several
    joined by `` + ``, or ``None``), ``rows``, every bucket in
    :data:`BUCKETS`, ``above``, ``above_twice`` and ``outside_set_<reason>``.
    Empty when *country* declares no set of *kind*.  Reads *df* only.
    """
    k = KINDS[kind]
    sets = comparable_sets(country, kind) if table is None or k.table == str(table) else ()
    cols = (["set", "rows", *BUCKETS, "above", "above_twice"]
            + [f"outside_set_{r}" for r in OUTSIDE_REASONS])
    if not sets:
        return pd.DataFrame(columns=cols, index=pd.Index([], name="t"))
    p = _partition(df, k, sets)
    records = []
    for w in sorted({str(x) for x in p.wave if x is not None}):
        c = _counts(p, p.wave == w)
        by = c.pop("outside_set_by")
        records.append({"t": w, "set": _set_names(sets, w), **c,
                        **{f"outside_set_{r}": by[r] for r in OUTSIDE_REASONS}})
    return pd.DataFrame.from_records(records, columns=["t", *cols]).set_index("t")


def unmatched_declarations(df: Any, *, country: str, table: str = "crop_production",
                           kind: str | None = None) -> list[dict[str, Any]]:
    """Declared labels and patterns that match NOTHING in a wave *df* holds.

    A typo in a unit, crop, condition or ``obs`` pattern would put every row
    of the wave in ``outside_set`` and name nothing, silently.  Each entry is
    ``{kind, set, wave, field, value}``.  Exclusions are not checked: a typo
    there widens the set, which shows.  *kind* restricts it to one kind.
    """
    out: list[dict[str, Any]] = []
    plans = _sets_for(country, table, kind)
    if not plans:
        return out
    t = Q._axis(df, "t")
    if t is None:
        return out
    codes, cats = t
    seen: dict[tuple[str, str], set[str]] = {}
    wave_code = {str(cats[c]): c for c in range(len(cats)) if not _missing(cats[c])}
    for k, sets in plans:
        axes = {"units": k.whole_unit, "sized_units": k.whole_unit,
                "conditions": k.whole_condition,
                "crops": k.item, "obs": k.obs}
        for s in sets:
            for w in s.waves:
                if w not in wave_code:
                    continue
                rows = codes == wave_code[w]
                if not rows.any():
                    continue
                for field, declared in (("units", s.units),
                                        ("sized_units", tuple(label for label, _ in s.sized_units)),
                                        ("crops", s.crops),
                                        ("obs", s.obs),
                                        ("conditions", s.conditions
                                         if isinstance(s.conditions, tuple) else None)):
                    if not declared:
                        continue
                    where = (axes[field], w)
                    if where not in seen:
                        seen[where] = _present(df, axes[field], rows)
                    present = seen[where]
                    for value in declared:
                        if field == "obs":
                            hit = any(re.fullmatch(value, x) for x in present)
                        else:
                            hit = value in present
                        if not hit:
                            out.append({"kind": k.site, "set": s.name, "wave": w,
                                        "field": field, "value": value})
    return out


def audit_comparable_sets(df: Any, *, country: str, table: str,
                          kind: str | None = None) -> list[dict[str, Any]]:
    """Name every judged pair whose part exceeds its whole: one report per wave.

    *kind* restricts it to one kind.
    REPORT ONLY: reads *df*, returns reports, never touches a value.  ``[]``
    for a table no kind screens, a country with no file, and a wave where
    nothing is named.  Warns (the kind's warning class) when a declaration
    matches nothing in a wave the frame holds; see
    :func:`unmatched_declarations`.
    """
    plans = _sets_for(country, table, kind)
    if not plans:
        return []
    reports: list[dict[str, Any]] = []
    unmatched = unmatched_declarations(df, country=country, table=table, kind=kind)
    for spec, sets in plans:
        stale = [u for u in unmatched if u["kind"] == spec.site]
        if stale:
            listed = "; ".join(f"set {u['set']!r} {u['wave']} {u['field']} {u['value']!r}"
                               for u in stale[:Q._MAX_NAMED])
            more = len(stale) - min(len(stale), Q._MAX_NAMED)
            warnings.warn(
                f"{country}/{table}: {len(stale)} declaration(s) in {REGISTRY_FILE} "
                f"match nothing in a wave this frame holds: {listed}"
                f"{f' (+{more} more)' if more else ''}. Those sets judge fewer pairs "
                f"than declared; fix the label or pattern.", spec.warning, stacklevel=3)
        p = _partition(df, spec, sets)
        context = [c for c in spec.context if c in df.columns]
        ctx = {c: df[c].to_numpy(dtype=object)[p.pos] for c in context}
        lab = p.labels
        for w in sorted({str(x) for x in p.wave[p.above] if x is not None}):
            rows = p.wave == w
            named = np.flatnonzero(rows & p.above)
            offenders = []
            for k in named:
                ratio = float(p.part[k] / p.whole[k])
                offender = {
                    "t": w,
                    "i": lab["i"][k] if lab["i"] is not None else None,
                    "plot": lab["plot"][k] if lab["plot"] is not None else None,
                    "j": lab["j"][k] if lab["j"] is not None else None,
                    "u": lab["whole_unit"][k] if lab["whole_unit"] is not None else None,
                    "condition": (lab["whole_condition"][k]
                                  if lab["whole_condition"] is not None else None),
                    spec.obs: lab["obs"][k] if lab["obs"] is not None else None,
                    "set": p.set_name[k],
                    "whole": float(p.whole[k]),
                    "value": float(p.part[k]),
                    "unit_part": lab["part_unit"][k] if lab["part_unit"] is not None else None,
                    "condition_part": (lab["part_condition"][k]
                                       if lab["part_condition"] is not None else None),
                    f"{spec.event}_value": (None if not np.isfinite(p.value[k])
                                            else float(p.value[k])),
                    "ratio": round(ratio, 4),
                    "above_twice": bool(p.above_twice[k]),
                    "row_position": int(p.pos[k]),
                }
                for c in context:
                    v = ctx[c][k]
                    offender[c] = None if _missing(v) else str(v)
                offenders.append(offender)
            offenders.sort(key=lambda o: (-o["ratio"], str(o["i"]), str(o["plot"])))
            counts = _counts(p, rows)
            reports.append({
                "site": spec.site,
                "country": str(country),
                "table": spec.table,
                "column": spec.part,
                "compared_to": spec.whole,
                "definition": (f"{spec.part} > {spec.whole} x (1 + {TOLERANCE:g}) on one "
                               f"row, "
                               + ("both in the same unit" if spec.whole_unit is not None
                                  else "both in the survey's currency")),
                "direction": "high",
                "wave": w,
                "set": _set_names(sets, w),
                "rows": counts["rows"],
                "n_judged": counts["checked"],
                "n_implausible": len(offenders),
                "n_above_twice": counts["above_twice"],
                "max_ratio": offenders[0]["ratio"],
                "tolerance": TOLERANCE,
                "counts": counts,
                "offenders": offenders,
            })
    return reports


def screen_comparable_sets(df: Any, *, country: str, table: str) -> list[dict[str, Any]]:
    """Every kind's reports for *table*, each kind in its own guard.

    What ``quantity_audit.check_quantities`` calls.  A kind that cannot run
    warns under its own class and leaves the other kinds' reports standing.  A
    refused ``comparable_sets.yml`` (:class:`ComparableSetError`) is raised.
    """
    reports: list[dict[str, Any]] = []
    for kind in KINDS.values():
        if kind.table != str(table):
            continue
        failure = None
        try:
            reports.extend(audit_comparable_sets(df, country=country, table=table,
                                                 kind=kind.site))
        except ComparableSetError:
            raise
        except Exception as exc:                                   # noqa: BLE001
            failure = Q._failure_text(exc)
        if failure:            # after the except block, as check_quantities does
            warnings.warn(
                f"{country}/{table}: {kind.site} screen could not run "
                f"({failure}). The table itself is unaffected, "
                f"but {kind.unrun}.", kind.warning, stacklevel=3)
    return reports


_UNCHECKED_WORDS = (
    ("farm_level", "held at Farm-level"),
    ("outside_set", "outside the declared set"),
    ("no_whole", "with no {whole}{quantity}{whole_needs}"),
    ("no_part", "with no {part}{quantity}{part_needs}"),
    ("unit_unrecorded", "with a unit unrecorded"),
    ("unit_mismatch", "in two different units"),
    ("unit_outside_set", "in a unit outside the set"),
    ("condition_unrecorded", "with a condition unrecorded"),
    ("condition_mismatch", "in two different conditions"),
    ("condition_outside_set", "in a condition outside the set"),
    ("no_value", "with no {event} value"),
    ("indeterminate", "that an unserved part of the {event} could put above"),
)


def format_report(report: dict[str, Any]) -> str:
    """The ``LSMS_QUANTITY_DETAIL=1`` text for a report of :func:`audit_comparable_sets`."""
    kind = KINDS[report["site"]]
    where = f"{report['country']}/{report['table']} {report['wave']}"
    offenders = report["offenders"]
    shown = offenders[:Q._MAX_NAMED]
    more = len(offenders) - len(shown)

    def one(o: dict[str, Any]) -> str:
        parts = [f"i={o['i']}"]
        if o.get("plot") is not None:
            parts.append(f"plot={o['plot']}")
        if o.get("j") is not None:
            parts.append(str(o["j"]))
        if o.get("condition") is not None:
            parts.append(f"condition={o['condition']}")
        unit = "" if o["u"] is None else f" {o['u']}"
        parts.append(f"{kind.part_noun} {o['value']:,.6g} against {kind.whole_noun} "
                     f"{o['whole']:,.6g}{unit} ({o['ratio']:,.3g}x)")
        for c in kind.context:
            if o.get(c) is not None:
                parts.append(f"{c}={o[c]}")
        return " ".join(parts)

    quantity = "" if kind.whole_unit is None else " quantity"
    whole_needs = f" (or no positive {kind.whole_requires})" if kind.whole_requires else ""
    part_needs = f" (or {kind.part_requires} not answered yes)" if kind.part_requires else ""
    basis = ("comparing two amounts in the survey's currency" if kind.whole_unit is None
             else "comparing like units only")
    c = report["counts"]
    unchecked = ", ".join(
        f"{c[key]:,} "
        + words.format(part=kind.part_noun, whole=kind.whole_noun, event=kind.event,
                       quantity=quantity, whole_needs=whole_needs, part_needs=part_needs)
        for key, words in _UNCHECKED_WORDS if c.get(key))
    return (
        f"{where}: {report['n_implausible']:,} of the {report['n_judged']:,} pairs this "
        f"screen can judge record more {kind.part_noun} than {kind.whole_noun} on the same "
        f"row ({report['n_above_twice']:,} more than twice), {basis} "
        f"(set {report['set']!r} in {REGISTRY_FILE}): "
        f"{'; '.join(one(o) for o in shown)}{f' (+{more} more)' if more else ''}. "
        f"Of the wave's {report['rows']:,} rows recording a {kind.event}, these could not be "
        f"judged: {unchecked or 'none'}. NOTHING HAS BEEN CHANGED -- every value is "
        f"returned as recorded. A flag, not a verdict: {kind.caveat}; "
        f"the country's CONTENTS.org says which applies. Use quantity_reports() to get "
        f"the rows programmatically, and "
        f"comparable_sets.comparable_set_coverage() for every wave's counts. Set "
        f"{Q._QUANTITY_STRICT_ENV}=1 to make this fatal."
    )

"""Serve as one the rows a crop relabel puts on one key (GH #1964, rulings 2026-12-21 and 2026-12-22).

``labels=X`` on ``crop_production`` or ``plot_inputs`` renames the crop level
(``crop`` or ``j``) through a column of the country's food label table.  Where
two source crops share a label in that column -- Nigeria's ``Maize`` and
``Maize (unshelled, on the cob)`` under ``Aggregate``, Uganda's ``Avocado`` and
``Pawpaw`` under ``Other Fruits`` -- the renamed frame holds two rows on one
key.  Left alone, ``Feature`` collapses such a key to one of its rows and
reports the loss (``GrainCollapseWarning``; under ``LSMS_GRAIN_STRICT=1`` the
country is dropped), or, where it changes no index level, serves the key twice.

The maintainer's rules (2026-12-21, amended 2026-12-22).  A *group* is two
or more rows of distinct source crops on one key: the served index, plus
``u`` where ``u`` is a column (the key ``Feature`` builds), so only rows with
the identical unit label meet; a placeholder (``other specify``,
``Unknown``) is a label like any other, as in core's ``food_acquired`` sum.

1. A group whose rows differ only in additive columns is summed: each
   additive column is the sum (``min_count=1``, so all-NA stays NA), every
   other column the shared value.  ``Derivation`` is the union of the rows'
   keys, plus ``::<table>::relabel-sum`` where some additive column summed two
   or more non-NA values.  ``Derivation`` itself is provenance, not a
   recorded value, so it is not compared.  A group whose rows agree in every
   column is summed too (ruling 2026-12-22, which retired the
   ``relabel-dedup`` keys of 2026-12-21): EthiopiaRHS's source files did not
   show such rows to be one record entered twice, and equal rows are about
   as common between crops that never share a label.  Its count is reported
   as ``summed_identical``.
2. A group whose rows differ in a non-additive column is left exactly as the
   relabel served it, a repeated index.  Every call that serves such a group
   of distinct source crops warns (:class:`LabelCollisionWarning`, ruling
   2026-12-21), naming the country, table and each wave with its number of
   groups; ``Feature`` then meets it with its own loud collapse where its
   index must align.
3. A group in which one source crop is on two or more rows beside another
   crop is left too, and warns the same way: the relabel put a crop on a key
   the first crop already repeated, and summing would also merge those
   repeated rows, which the relabel did not make.  It is counted as
   ``left_mixed``; a key repeated by one source crop only is
   ``left_one_source_crop`` and does not warn.

The additive columns are those declared ``additive: true`` under the table in
``lsms_library/data_info.yml``; ``Derivation`` (and a ``u`` column, part of the
key) is reconciled, every other column must agree.  So a unit factor,
``Unit_sold`` or a flag is never summed.  ``crop_production``'s ``Area_ha`` is
declared additive (ruling 2026-12-22): EthiopiaRHS's is each crop's share of
its plots.  "Agree" is the
reading ``country._audit_index_collapse`` uses: values compare as their string
form, so NA equals NA and a missing value against a recorded one is a
disagreement.  A key repeated by rows of ONE source crop was not made by the
relabel and is left alone.

The work runs here, on the read path, after the relabel: only the relabel
knows that two rows were distinct source crops.  Inside
``feature._collapse_duplicate_index`` they look like duplicates.  No
``@build_transform`` callable references this module, so it moves no cache
hash; the record and ledger below are metadata.
"""
from __future__ import annotations

import warnings
from functools import lru_cache
from importlib.resources import files
from typing import Any, Mapping

import numpy as np
import pandas as pd
import yaml

# Not `from . import derivations`: the package binds a public callable over
# that submodule name (`ll.derivations`), and `from package import name`
# prefers the package attribute.
from .derivations import ATTRS_KEY as _DERIVATIONS_KEY
from .derivations import COLUMN as _DERIVATION
from .derivations import attach as _attach_derivations
from .derivations import union_keys as _union_keys

#: The registry key of each table (``lsms_library/derivations.yml``).
RELABEL_SUM_KEYS: dict[str, str] = {
    "crop_production": "::crop_production::relabel-sum",
    "plot_inputs": "::plot_inputs::relabel-sum",
}

#: ``attrs`` key of the record, ``{country: {table: {...}}}`` on a Country
#: frame; carried through ``Feature()`` by ``feature._ATTRS_CARRIERS``.
ATTRS_KEY = "labels_collisions"

# Rows before the merge, of the groups that carry a key, from the latest call
# per ``(kind, country, table, labels, t)``: what ``derivation_inputs`` returns.
_RELABEL_ROWS: dict[tuple[str, str, str, str, str], pd.DataFrame] = {}

_N_EXAMPLES = 5


class LabelCollisionWarning(RuntimeWarning):
    """``labels=`` put rows of distinct source crops on one key, and they were
    left there (GH #1964, ruling 2026-12-21).

    The rows differ in a column that is not ``additive: true``, or one of the
    crops is on more rows than one, so they are not summed: the frame carries
    the key twice (or more), as the relabel served it.  Raised on every call
    that serves such a group, naming the country, table and each wave with
    its number of groups; the counts are in ``attrs['labels_collisions']``
    (``left_disagree`` and ``left_mixed``, and per
    wave under ``by_wave``), which ``Feature`` carries.

    Its own class, and a sibling of ``LabelPassThroughWarning`` and
    ``LabelAmbiguousWarning``, not a subclass: an unrenamed label, a label
    renamed by row order and two crops left on one key are three different
    answers, and a filter on one must not catch another.  It has no strict
    lever (the ruling says so); ``LSMS_LABELS_STRICT`` does not reach it.
    """


@lru_cache(maxsize=None)
def additive_columns(table: str) -> tuple[str, ...]:
    """Columns declared ``additive: true`` for *table* in ``data_info.yml``."""
    with open(files("lsms_library") / "data_info.yml", "r", encoding="utf-8") as f:
        info = yaml.safe_load(f) or {}
    cols = (info.get("Columns") or {}).get(table) or {}
    return tuple(c for c, meta in cols.items()
                 if isinstance(meta, dict) and meta.get("additive") is True)


def _requested(labels) -> str | None:
    """The label column a scalar ``labels=`` asks for, or ``None`` for a no-op."""
    if not isinstance(labels, str):
        return None
    labels = labels.removesuffix(" Label")
    return None if labels == "Preferred" else labels


def _spread(frame: pd.DataFrame, gid) -> np.ndarray:
    """Distinct values per group and column, NA counted as one value.

    ``astype(str)`` alone is not enough under pandas 3: the ``str`` dtype keeps
    a missing value missing, and ``nunique`` drops it by default, so a missing
    value beside a recorded one would read as agreement.
    """
    return frame.astype(str).groupby(gid).nunique(dropna=False).to_numpy()


def collision_groups(before: pd.DataFrame, after: pd.DataFrame, *, table: str,
                     level: str) -> dict[str, Any] | None:
    """The keys *after* repeats, and what each group's rows share.

    ``None`` when no key repeats.  Otherwise, over the ``pos`` rows on a
    repeated key, grouped ``gid`` (``0..n-1``): ``key`` (the key frame),
    ``size``, ``src`` (the source crop of each row, from *before*),
    ``distinct`` (every row a different source crop), the ``additive`` and
    ``must_agree`` columns, ``disagree`` (groups x must-agree columns),
    ``agrees``, and ``identical`` (the additive columns agree too: every
    column but ``Derivation``, and ``u``, which is part of the key).
    """
    names = list(after.index.names)
    key = after.index.to_frame(index=False)
    if "u" in after.columns and "u" not in names:
        key["u"] = after["u"].to_numpy()
    repeated = key.duplicated(keep=False).to_numpy()
    if not repeated.any():
        return None
    pos = np.flatnonzero(repeated)
    sub = after.iloc[pos]
    gid = (key.iloc[pos].groupby(list(key.columns), dropna=False, sort=False)
           .ngroup().to_numpy())
    size = np.bincount(gid)
    src = np.asarray(before.index.get_level_values(level), dtype=object)[pos]
    crops = pd.Series(src).astype(str).groupby(gid).nunique(dropna=False).to_numpy()
    distinct = crops == size
    # Two or more source crops, one of them on more rows than one: the relabel
    # put a crop on a key another crop already repeated.  Left, and warned.
    mixed = (crops >= 2) & ~distinct
    declared = set(additive_columns(table))
    additive = [c for c in after.columns
                if c in declared and pd.api.types.is_numeric_dtype(after[c])]
    reconciled = {_DERIVATION} | ({"u"} if "u" in key.columns else set())
    must_agree = [c for c in after.columns if c not in additive and c not in reconciled]
    if must_agree:
        disagree = _spread(sub[must_agree], gid) > 1
    else:
        disagree = np.zeros((len(size), 0), dtype=bool)
    agrees = ~disagree.any(axis=1)
    # Identical: the additive columns agree as well.  ``Derivation`` is
    # provenance, not a recorded value, and is unioned either way.
    identical = agrees.copy()
    if additive:
        identical &= ~(_spread(sub[additive], gid) > 1).any(axis=1)
    return {"key": key, "pos": pos, "gid": gid, "size": size, "src": src,
            "distinct": distinct, "mixed": mixed, "additive": additive,
            "must_agree": must_agree,
            "disagree": disagree, "agrees": agrees, "identical": identical}


def sum_relabel_collisions(before: pd.DataFrame, after: pd.DataFrame, *,
                           country: str, table: str, level: str,
                           labels) -> pd.DataFrame:
    """Serve as one the rows the relabel of *level* put on one key.

    *before* is the frame handed to ``Country._relabel_j`` and *after* the
    frame it returned (a rename: same rows, same order).  Returns *after*
    unchanged when *table* is out of scope, the labels are a no-op, or no key
    repeats; otherwise a frame with each summed group reduced to its first
    row, and ``attrs['labels_collisions']`` saying what was done.
    """
    sum_key = RELABEL_SUM_KEYS.get(table)
    requested = _requested(labels)
    if (sum_key is None or requested is None or not isinstance(after, pd.DataFrame)
            or len(after) < 2 or len(before) != len(after)
            or level not in (before.index.names or [])):
        return after
    g = collision_groups(before, after, table=table, level=level)
    if g is None:
        return after
    pos, gid, size, additive = g["pos"], g["gid"], g["size"], g["additive"]
    merged = g["distinct"] & g["agrees"]      # summed, identical groups included
    keyed = np.zeros(len(size), dtype=bool)   # two or more recorded values added
    first = ~pd.Series(gid).duplicated().to_numpy()

    out = after
    if merged.any():
        out = after.copy()
        in_sum = merged[gid]
        sum_pos, sum_gid = pos[in_sum], gid[in_sum]
        if additive and len(sum_pos):
            head, head_gid = sum_pos[first[in_sum]], sum_gid[first[in_sum]]
            block = after.iloc[sum_pos][additive]
            totals = block.groupby(sum_gid).sum(min_count=1)
            counts = block.notna().groupby(sum_gid).sum()
            keyed[counts.index.to_numpy()] = (counts.to_numpy() >= 2).any(axis=1)
            for col in additive:
                out.iloc[head, out.columns.get_loc(col)] = (
                    totals[col].reindex(head_gid).to_numpy())
        _stamp(out, after, pos, gid, first, merged, keyed, sum_key=sum_key)
        drop = np.zeros(len(after), dtype=bool)
        drop[pos[merged[gid] & ~first]] = True
        out = out[~drop]
        out.attrs = dict(after.attrs)
        _restate_derivations(out, country, table, after.attrs)
    _file_inputs("sum", before, after, pos, gid, merged & keyed, country=country,
                 table=table, labels=requested, level=level)
    record = dict(out.attrs.get(ATTRS_KEY) or {})
    record.setdefault(country, {})
    report = _report(g, merged, keyed, labels=requested, level=level)
    record[country] = {**record[country], table: report}
    out.attrs[ATTRS_KEY] = record
    _warn_left(report, country=country, table=table)
    return out


def _warn_left(report: dict[str, Any], *, country: str, table: str) -> None:
    """Warn when the frame serves a group of distinct source crops left on one key.

    Two kinds are left: rows of distinct source crops that differ in a column
    that is not additive (``left_disagree``), and a group in which one source
    crop is on more rows than one beside another crop (``left_mixed``: a key
    that crop already repeated, which the relabel did not make and the sum
    does not merge).  A key repeated by rows of one source crop only was not
    made by the relabel and does not warn.  No strict lever (ruling
    2026-12-21).
    """
    nd, nm = report["left_disagree"], report.get("left_mixed", 0)
    if not (nd or nm):
        return
    waves = ", ".join(f"{w}: {rec['left_disagree'] + rec.get('left_mixed', 0)}"
                      for w, rec in sorted(report["by_wave"].items())
                      if rec["left_disagree"] or rec.get("left_mixed", 0))
    columns = ", ".join(f"{c} ({k})" for c, k in report["left_columns"].items()) or "none"
    what = []
    if nd:
        what.append(f"{nd} group(s) of rows of distinct source crops share a key after "
                    f"the relabel of {report['level']!r} and differ in a column that "
                    f"is not additive")
    if nm:
        what.append(f"{nm} group(s) put a source crop on a key another crop's rows "
                    f"already repeated, so they are not summed")
    msg = (
        f"{country} {table}(labels={report['labels']!r}): {'; and '.join(what)}; "
        f"they are served as the relabel left them, on a repeated index "
        f"(groups by wave, {waves}; differing columns, groups: {columns}).  "
        f"Counted in result.attrs[{ATTRS_KEY!r}][{country!r}][{table!r}] "
        f"('left_disagree', 'left_mixed', and per wave under 'by_wave')."
    )
    warnings.warn(msg, LabelCollisionWarning, stacklevel=3)


def _stamp(out, after, pos, gid, first, merged, keyed, *, sum_key):
    """Write ``Derivation`` on the served row of each merged group."""
    col = _DERIVATION
    heads = pos[merged[gid] & first]
    head_gid = gid[merged[gid] & first]
    if col not in after.columns and not keyed[head_gid].any():
        return
    if col not in out.columns:
        out[col] = pd.array([pd.NA] * len(out), dtype="string")
    existing = (after[col].to_numpy(dtype=object)[pos] if col in after.columns
                else np.full(len(pos), pd.NA, dtype=object))
    served = []
    for grp in head_gid:
        parts = list(existing[gid == grp])
        if keyed[grp]:
            parts.append(sum_key)
        served.append(_union_keys(parts))
    out.iloc[heads, out.columns.get_loc(col)] = pd.array(served, dtype=out[col].dtype)


def _report(g, merged, keyed, *, labels, level) -> dict[str, Any]:
    key, pos, gid, size, src = g["key"], g["pos"], g["gid"], g["size"], g["src"]
    distinct, disagree, must_agree = g["distinct"], g["disagree"], g["must_agree"]
    mixed = g["mixed"]
    one = ~distinct & ~mixed
    identical = g["identical"]
    left = ~merged
    t = (key["t"].iloc[pos].astype(str).to_numpy() if "t" in key.columns
         else np.full(len(pos), "", dtype=object))
    first = ~pd.Series(gid).duplicated().to_numpy()
    group_t = np.empty(len(size), dtype=object)
    group_t[gid[first]] = t[first]
    by_wave: dict[str, dict[str, Any]] = {}
    for grp in range(len(size)):
        rec = by_wave.setdefault(str(group_t[grp]), {
            "summed": 0, "summed_identical": 0, "keyed_sum": 0, "rows_merged": 0,
            "left": 0, "rows_left": 0, "left_disagree": 0, "left_mixed": 0})
        if merged[grp]:
            rec["summed"] += 1
            rec["summed_identical"] += int(identical[grp])
            rec["keyed_sum"] += int(keyed[grp])
            rec["rows_merged"] += int(size[grp] - 1)
        else:
            rec["left"] += 1
            rec["rows_left"] += int(size[grp])
            rec["left_disagree"] += int(distinct[grp])
            rec["left_mixed"] += int(mixed[grp])
    left_columns: dict[str, int] = {}
    for j, col in enumerate(must_agree):
        n = int((disagree[:, j] & (distinct | mixed)).sum())
        if n:
            left_columns[col] = n
    examples = []
    for grp in np.flatnonzero(left)[:_N_EXAMPLES]:
        row = key.iloc[pos[np.flatnonzero(gid == grp)[0]]]
        examples.append({"key": {k: (None if pd.isna(v) else str(v)) for k, v in row.items()},
                         "source": sorted(str(s) for s in src[gid == grp]),
                         "columns": [c for j, c in enumerate(must_agree) if disagree[grp, j]],
                         "mixed": bool(mixed[grp]),
                         "one_source_crop": bool(one[grp])})
    return {
        "labels": labels, "level": level, "key": list(key.columns),
        "additive": list(g["additive"]),
        "groups": int(len(size)),
        "summed": int(merged.sum()),
        "summed_identical": int((merged & identical).sum()),
        "keyed_sum": int(keyed.sum()),
        "rows_merged": int((size[merged] - 1).sum()),
        "left": int(left.sum()), "rows_left": int(size[left].sum()),
        "left_disagree": int((left & distinct).sum()),
        "left_mixed": int((left & mixed).sum()),
        "left_one_source_crop": int(one.sum()),
        "left_columns": left_columns, "by_wave": by_wave, "left_examples": examples,
    }


def _file_inputs(kind, before, after, pos, gid, groups, *, country, table,
                 labels, level) -> None:
    """Record the rows, before the merge, of the *groups* that carry a key."""
    sel = pos[groups[gid]]
    frame = before.iloc[sel].reset_index()
    frame.insert(0, "country", country)
    frame.insert(1, "labels", labels)
    frame.insert(2, "label", np.asarray(after.index.get_level_values(level),
                                        dtype=object)[sel])
    frame.insert(3, "relabel_group", gid[groups[gid]])
    waves = (pd.unique(np.asarray(after.index.get_level_values("t"), dtype=object))
             if "t" in (after.index.names or []) else [""])
    for wave in waves:
        part = frame[frame["t"].astype(str) == str(wave)] if "t" in frame else frame
        _RELABEL_ROWS[(kind, country, table, labels, str(wave))] = part.reset_index(drop=True)


def _inputs(kind: str, table: str, wave=None) -> pd.DataFrame:
    frames = [f for (k, _, tab, _, w), f in sorted(_RELABEL_ROWS.items(),
                                                   key=lambda kv: kv[0])
              if k == kind and tab == table and (wave is None or str(w) == str(wave))]
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(
        columns=["country", "labels", "label", "relabel_group"])
    out.attrs["id_converted"] = True
    return out


def crop_production_inputs(wave=None) -> pd.DataFrame:
    """``inputs`` of ``::crop_production::relabel-sum``: the rows before the sum.

    One row per served ``crop_production`` row that a ``labels=`` call of this
    process summed into a keyed row, as the Country frame served it before the
    relabel (the source crop on the crop level, every column as recorded),
    plus ``country``, ``labels`` (the label column asked for), ``label`` (the
    label the rows share) and ``relabel_group`` (rows with the same value were
    summed into one, within a country, label column and wave).  The latest
    call that repeated a key replaces the rows of each wave it served, per
    country and label column.  Every country: filter on ``country``.  Empty
    before such a call.  Household ids are the served ones, already walked
    (``id_converted``).
    """
    return _inputs("sum", "crop_production", wave)


def plot_inputs_inputs(wave=None) -> pd.DataFrame:
    """``inputs`` of ``::plot_inputs::relabel-sum``, as :func:`crop_production_inputs`."""
    return _inputs("sum", "plot_inputs", wave)


def unlist_relabel_sum_entry(df: pd.DataFrame, country: str, table: str, prior) -> None:
    """Undo the derivations attach's ``rows: 0`` listing of the relabel entry.

    ``Country._finalize_result`` lists every registered entry for the table,
    so it would list these framework entries at ``rows: 0`` on every
    ``crop_production`` / ``plot_inputs`` frame, including every call without
    ``labels=``.  Drop each one no row carries; keep what else the summary
    says, or put *prior* back if nothing else is left (the GH #2147
    purchase-gap pattern).  The entries are stated by
    :func:`_restate_derivations` on a call that stamped a row.
    """
    keys = {RELABEL_SUM_KEYS.get(table)} - {None}
    record = df.attrs.get(_DERIVATIONS_KEY)
    summary = record.get(country) if isinstance(record, dict) else None
    if not keys or not isinstance(summary, dict):
        return
    idle = {k for k in keys if k in summary and not summary[k].get("rows")}
    if not idle:
        return
    rest = {k: v for k, v in summary.items() if k not in idle}
    if rest:
        merged = dict(record)
        merged[country] = rest
        df.attrs[_DERIVATIONS_KEY] = merged
    elif prior is None:
        df.attrs.pop(_DERIVATIONS_KEY, None)
    else:
        df.attrs[_DERIVATIONS_KEY] = prior


def _restate_derivations(out: pd.DataFrame, country: str, table: str, attrs) -> None:
    """Recount the derivations summary after the merge changed the rows."""
    prior = attrs.get(_DERIVATIONS_KEY) if isinstance(attrs, Mapping) else None
    _attach_derivations(out, country, table)
    unlist_relabel_sum_entry(out, country, table, prior)


def merge_attrs(sources) -> dict:
    """Union the ``labels_collisions`` records for ``Feature()``.

    Each Country record is already ``{country: {table: ...}}``, so the union
    is per country; ``Feature`` hands this the kept countries' ``attrs``.
    """
    merged: dict = {}
    for src in sources:
        attrs = getattr(src, "attrs", src) or {}
        per_country = attrs.get(ATTRS_KEY)
        if isinstance(per_country, Mapping):
            for country, tables in per_country.items():
                merged.setdefault(country, {}).update(tables)
    return merged

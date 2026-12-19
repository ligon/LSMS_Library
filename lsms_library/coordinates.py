"""An exact ``(0, 0)`` coordinate pair is MISSING, in every country (GH #1943).

Ruling (@ligon, 2026-12-10): a row whose ``Latitude == 0`` AND
``Longitude == 0`` is served with BOTH coordinates NA.  ``(0, 0)`` is a point in
the Gulf of Guinea, so it is never the location of a household, a cluster or a
plot in any survey this library serves.  The rule is the PAIR, never either
coordinate alone: the prime meridian crosses Ghana, Burkina Faso, Mali and Togo,
and the equator crosses Uganda, so a lone zero can be a real reading.

Found on Malawi 2019-20 (``cluster_features``): the IHS5 household geovariables
file gives all 144 households of 9 enumeration areas ``ea_lat_mod ==
ea_lon_mod == 0``, so those 9 clusters were served at ``(0, 0)``, and any
distance or spatial join on them was silently wrong.  Why the release carries
the zeros is not established; the rule does not depend on it.

WHERE, AND WHY THERE.  :func:`withhold_zero_pairs` is called from
``Country._finalize_result``, on every frame that carries both columns
(``cluster_features`` and ``plot_features`` today, script path and YAML path
alike, cold and warm).  It is a read-path rewrite like kinship expansion,
canonical spellings and the sampling-weight normalisation:

* the cached parquet keeps the released ``(0, 0)``, so ``pd.read_parquet`` on a
  cache file and the ``Country[wave].<table>()`` Wave API still show it;
* ``_finalize_result`` and every callable here are in
  ``_build_registry._EXCLUDED_CALLABLES`` (the ledger in
  ``_EXCLUDED_CONSTANTS``), so no cache hash depends on this module.

It runs after ``_finalize_result``'s ``dropna(how='all')``, so blanking a pair
never deletes a row.

DISCLOSURE, NOT A WARNING.  The rule is working as intended, so it does not
warn on every read.  It counts instead, per ``(country, table, wave)``:

* ``df.attrs['coordinates_withheld'] = {country: {'table', 'columns',
  'rows', 'waves': {wave: n}}}`` on the served frame, carried through
  ``Feature()``'s concat by ``feature._ATTRS_CARRIERS`` (see
  :func:`merge_attrs`).  Nothing is attached when nothing was withheld;
* :func:`zero_pair_reports`, the process ledger, the twin of
  ``null_read_reports()`` and ``datetime_reports()``;
* a ``logger.info`` line.

It is NOT a registered derivation (``lsms_library/derivations.yml``).  The
closest precedent IS registered: Burkina Faso's
``copied-grappe-gps-withheld`` (GH #1057) withholds GPS in this same table,
as an entry with ``rows: 0``, and so does Senegal's
``near-zero-quantity-withheld`` (GH #1519).  Both are editorial judgements
about values that look valid, made at BUILD time in a wave's ``mapping.py``.
This rule reads a missing-value code in the release and masks it at READ
time, in every country.  That is the sentinel class of the date parser
(GH #1045), which counts a sentinel and serves it missing without a registry
entry.  ``_finalize_result`` never writes the ``Derivation`` label, so a
registry entry here would carry no row key; if one is wanted, it is a
framework entry ``::cluster_features::zero-pair-coordinates-withheld`` with
``rows: 0``.
"""
from __future__ import annotations

import logging
from typing import Any, Iterable, Mapping

import pandas as pd

logger = logging.getLogger(__name__)

#: The canonical coordinate pair (``lsms_library/data_info.yml``).
COORDINATE_COLUMNS: tuple[str, str] = ("Latitude", "Longitude")

#: ``df.attrs`` key of the per-frame record.
ATTRS_KEY = "coordinates_withheld"

#: Wave label used when a frame has no ``t``.
NO_WAVE = "?"

# Process ledger: (country, table) -> distinct reports.  A ledger, not only
# ``attrs``, because ``attrs`` die across a disagreeing merge or concat (see
# CLAUDE.md, "Panel ID Transitive Chains and the attrs Flag").
_ZERO_PAIR_LEDGER: dict[tuple[str, str], list[dict[str, Any]]] = {}


def zero_pair_mask(df: Any) -> pd.Series | None:
    """Boolean mask of rows whose ``Latitude`` and ``Longitude`` are both 0.

    ``None`` when *df* is not a frame carrying exactly one column of each name.
    A missing coordinate is never part of a pair: ``(0, NA)`` is not ``(0, 0)``.
    """
    if not isinstance(df, pd.DataFrame):
        return None
    cols = list(df.columns)
    if any(cols.count(c) != 1 for c in COORDINATE_COLUMNS):
        return None
    lat = pd.to_numeric(df[COORDINATE_COLUMNS[0]], errors="coerce")
    lon = pd.to_numeric(df[COORDINATE_COLUMNS[1]], errors="coerce")
    both = (lat == 0) & (lon == 0)
    return both.fillna(False).astype(bool)


def _wave_counts(df: pd.DataFrame, mask: pd.Series) -> dict[str, int]:
    """``{wave: rows}`` of the masked rows, by ``t`` (index level or column)."""
    if "t" in (df.index.names or []):
        waves = df.index.get_level_values("t")
    elif "t" in df.columns:
        waves = df["t"]
    else:
        return {NO_WAVE: int(mask.sum())}
    labels = pd.Series(waves, index=mask.index).astype("string").fillna(NO_WAVE)
    counts = labels[mask.to_numpy()].value_counts(sort=False)
    return {str(w): int(n) for w, n in sorted(counts.items())}


def _record(report: dict[str, Any]) -> None:
    key = (str(report["country"]), str(report["table"]))
    existing = _ZERO_PAIR_LEDGER.setdefault(key, [])
    if report not in existing:
        existing.append(report)


def withhold_zero_pairs(df: Any, *, country: str, table: str | None) -> Any:
    """Serve an exact ``(0, 0)`` pair as NA in both columns, and count it.

    Returns *df* itself when it does not carry both columns or holds no such
    pair.  Otherwise returns a new frame with every other column, every row
    and the row order unchanged, both coordinates NA on the withheld rows
    (the columns keep their dtype), and the record in
    ``attrs['coordinates_withheld']``.
    """
    mask = zero_pair_mask(df)
    if mask is None or not mask.any():
        return df
    table = str(table or "?")
    waves = _wave_counts(df, mask)
    n = int(mask.sum())
    keep = ~mask.to_numpy()
    attrs = dict(df.attrs)
    out = df.assign(**{c: df[c].where(keep).array for c in COORDINATE_COLUMNS})
    out.attrs = attrs
    record = {"table": table, "columns": list(COORDINATE_COLUMNS),
              "rows": n, "waves": waves}
    existing = attrs.get(ATTRS_KEY)
    merged = dict(existing) if isinstance(existing, Mapping) else {}
    merged[country] = record
    out.attrs[ATTRS_KEY] = merged
    _record({"country": country, **record})
    logger.info("%s/%s: served %d exact (0, 0) coordinate pair(s) as NA "
                "(GH #1943), by wave %s", country, table, n, waves)
    return out


def zero_pair_reports(country: str | None = None,
                      table: str | None = None) -> list[dict[str, Any]]:
    """Withheld ``(0, 0)`` pairs filed in this process, one report per
    distinct read: ``{'country', 'table', 'columns', 'rows', 'waves'}``.

    Public read-only accessor, the twin of
    :func:`~lsms_library.null_read_audit.null_read_reports`.
    """
    out: list[dict[str, Any]] = []
    for (c, t), reports in _ZERO_PAIR_LEDGER.items():
        if country is not None and c != country:
            continue
        if table is not None and t != table:
            continue
        out.extend(dict(r) for r in reports)
    return out


def merge_attrs(frames: Iterable[Any]) -> dict[str, Any]:
    """Union of the ``coordinates_withheld`` records of *frames*, by country.

    Each item is a frame or an ``attrs``-like mapping.  The carrier
    ``feature._ATTRS_CARRIERS`` uses it to re-attach the record after
    ``Feature()``'s cross-country concat, which drops ``attrs`` that disagree.
    """
    merged: dict[str, Any] = {}
    for item in frames:
        attrs = getattr(item, "attrs", item)
        record = attrs.get(ATTRS_KEY) if isinstance(attrs, Mapping) else None
        if isinstance(record, Mapping):
            merged.update(record)
    return merged


def _clear_zero_pair_reports() -> None:
    """Test hook: empty the process ledger."""
    _ZERO_PAIR_LEDGER.clear()

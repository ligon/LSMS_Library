"""Pre-ruling prototype & held-data sizing audit for GH #2251 (G11 partial-sum disclosures).

READ-ONLY DIAGNOSTIC MODULE (unimported by any production ``lsms_library``
builder or public entry point, so no build fingerprint can reach it).

Ruling G11 (PR #2223, maintainer 2026-12-20) added ``_partial_plot_record`` in
:mod:`lsms_library.transformations` so :func:`~lsms_library.transformations.seed_kg`
and :func:`~lsms_library.transformations.nitrogen_kg` count and name in
``df.attrs`` the plots whose served total omits an in-scope line lacking
kilograms (refined by PR #2675 / GH #2449 to exclude acquisition-only
``Carrier_role`` rows).

GH #2251 extends that contract to 7 additional read-path reductions in
:mod:`lsms_library.transformations`:

1. ``harvest_kg``
2. ``yield_kg``
3. ``fertilizer_rate``
4. ``total_labor_days`` (and ``total_family_labor_days`` / ``total_hired_labor_days``)
5. ``farm_size``
6. ``gross_crop_revenue``
7. ``tlu``

This module provides:

- :data:`PARTIAL_SUM_ATTRS_SPEC`: proposed ``attrs`` key names, reason schemas,
  and pooled-country / ``Feature`` carrier contract for all 9 G11 reductions.
- :func:`partial_sum_record`: unified reusable helper generalising
  ``transformations._partial_plot_record``.  Given the reduction's own index it
  refuses a record whose served groups are not the reduction's.
- :func:`merge_partial_sum_records`: combines per-country flat records into the
  canonical country-prefixed record (for ``per_country`` / ``Feature`` carriers).
- Seven read-only auditors (:func:`audit_harvest_kg`, :func:`audit_yield_kg`,
  :func:`audit_fertilizer_rate`, :func:`audit_total_labor_days`,
  :func:`audit_farm_size`, :func:`audit_gross_crop_revenue`, :func:`audit_tlu`)
  that run each live reduction unchanged and RETURN a proposed G11 record beside
  it.  Nothing is attached to ``attrs``.
- :func:`probe_cache_hash_blast_radius`: which build closures reach the 7 target
  reductions (none today) or the helpers they share (``harvest_kg_factors`` in
  Ethiopia, for one).  It compares no two revisions' hashes.
- :func:`run_country_sizing_audit`: counts by wave from the ``Country`` tables.
  Senegal and Guinea-Bissau name no plot in ``plot_inputs``, so there six
  reductions are measured and the fertilizer rate is unavailable.

Ledger: ``.coder/ledger/2251-g11-partial-sum-disclosures.md``.
"""
from __future__ import annotations

import ast
import importlib
import warnings
from collections.abc import Mapping, Sequence
from typing import Any

import numpy as np
import pandas as pd

from . import _build_registry as _br
from . import transformations as T
from .paths import countries_root
from .sampling import _FrozenList

# ---------------------------------------------------------------------------
# Reason vocabularies & unified contract specification
# ---------------------------------------------------------------------------

HARVEST_OMISSION_REASONS: tuple[str, ...] = (
    'missing_quantity',
    'missing_unit',
    'currency_unit',
    'no_unit_factor',
)

YIELD_OMISSION_REASONS: tuple[str, ...] = (
    'missing_quantity',
    'missing_unit',
    'currency_unit',
    'no_unit_factor',
    'missing_crop',
    'missing_area',
    'nonpositive_area',
)

FERTILIZER_RATE_OMISSION_REASONS: tuple[str, ...] = (
    'refused_organic',
    'no_share',
    'missing_quantity',
    'missing_unit',
    'currency_unit',
    'no_unit_factor',
    'missing_area',
    'nonpositive_area',
)

LABOR_OMISSION_REASONS: tuple[str, ...] = (
    'missing_person_days',
)

FARM_SIZE_OMISSION_REASONS: tuple[str, ...] = (
    'missing_area',
    'nonpositive_area',
)

CROP_REVENUE_OMISSION_REASONS: tuple[str, ...] = (
    'missing_sale_value_qty_pos',
    'missing_sale_value_indicated',
)

TLU_OMISSION_REASONS: tuple[str, ...] = (
    'missing_headcount',
    'no_tlu_factor',
)

#: Proposed contract, before a ruling, covering both existing PR #2223
#: reductions (``seed_kg``, ``nitrogen_kg``) and all 7 GH #2251 targets.
PARTIAL_SUM_ATTRS_SPEC: dict[str, dict[str, Any]] = {
    'seed_kg': {
        'status': 'existing (PR #2223 + PR #2675)',
        'attrs_key': 'seed_partial_plots',
        'grain': ('t', 'i', 'plot_id'),
        'entity_prefix': 'plots',
        'nil_reasons': ('not_applied', 'zero_quantity'),
        'omission_reasons': ('missing_quantity', 'missing_unit', 'currency_unit', 'no_unit_factor'),
        'excluded_keys': ('acquisition_only',),
        'pooled_dispatch': '_plot_input_country_index',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
    'nitrogen_kg': {
        'status': 'existing (PR #2223 + PR #2675)',
        'attrs_key': 'nitrogen_partial_plots',
        'grain': ('t', 'i', 'plot_id'),
        'entity_prefix': 'plots',
        'nil_reasons': ('not_applied', 'zero_quantity', 'zero_share'),
        'omission_reasons': T.PARTIAL_INPUT_REASONS,
        'excluded_keys': ('acquisition_only',),
        'pooled_dispatch': '_plot_input_country_index',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
    'harvest_kg': {
        'status': 'proposed (GH #2251 #1)',
        'attrs_key': 'harvest_partial_plot_crops',
        'grain': ('t', 'i', 'plot_id', 'j'),
        'entity_prefix': 'groups',
        'nil_reasons': ('zero_quantity',),
        'omission_reasons': HARVEST_OMISSION_REASONS,
        'excluded_keys': ('unknown_plot',),
        'pooled_dispatch': '_country_index_for_transform',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
    'yield_kg': {
        'status': 'proposed (GH #2251 #2)',
        'attrs_key': 'yield_partial_plots',
        'grain': ('t', 'i', 'parcel|plot_id'),
        'entity_prefix': 'plots',
        'nil_reasons': ('zero_quantity', 'given_up'),
        'omission_reasons': YIELD_OMISSION_REASONS,
        'excluded_keys': ('unknown_plot', 'farm_level', 'unknown_area_plot'),
        'pooled_dispatch': '_country_index_for_transform',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_if_numerator_omitted_upper_bound_if_area_omitted',
    },
    'fertilizer_rate': {
        'status': 'proposed (GH #2251 #3 + GH #1696 item 2)',
        'attrs_key': 'fertilizer_partial_plots',
        'also_forwards': ('nitrogen_partial_plots',),
        'grain': ('t', 'i', 'parcel|plot_id'),
        'entity_prefix': 'plots',
        'nil_reasons': ('not_applied', 'zero_quantity', 'zero_share', 'given_up'),
        'omission_reasons': FERTILIZER_RATE_OMISSION_REASONS,
        'excluded_keys': ('acquisition_only', 'farm_level'),
        'pooled_dispatch': '_plot_input_country_index',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_if_numerator_omitted_upper_bound_if_area_omitted',
    },
    'total_labor_days': {
        'status': 'proposed (GH #2251 #4)',
        'attrs_key': 'labor_partial_households',
        'grain': ('t', 'i'),
        'entity_prefix': 'households',
        'nil_reasons': ('not_used',),
        'omission_reasons': LABOR_OMISSION_REASONS,
        'excluded_keys': (),
        'pooled_dispatch': 'per_country (recommend unify to _country_index_for_transform or merge_partial_sum_records)',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
    'farm_size': {
        'status': 'proposed (GH #2251 #5)',
        'attrs_key': 'farm_size_partial_households',
        'grain': ('t', 'i'),
        'entity_prefix': 'households',
        'nil_reasons': ('given_up',),
        'omission_reasons': FARM_SIZE_OMISSION_REASONS,
        'excluded_keys': (),
        'pooled_dispatch': 'per_country (recommend unify to _country_index_for_transform or merge_partial_sum_records)',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
    'gross_crop_revenue': {
        'status': 'proposed (GH #2251 #6)',
        'attrs_key': 'crop_revenue_partial_groups',
        'grain': ('t', 'i', '[j|crop]'),
        'entity_prefix': 'groups',
        'nil_reasons': ('not_sold',),
        'omission_reasons': CROP_REVENUE_OMISSION_REASONS,
        'excluded_keys': (),
        'pooled_dispatch': '_country_index_for_transform',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
    'tlu': {
        'status': 'proposed (GH #2251 #7)',
        'attrs_key': 'tlu_partial_households',
        'grain': ('t', 'i'),
        'entity_prefix': 'households',
        'nil_reasons': ('not_owned', 'zero_headcount'),
        'omission_reasons': TLU_OMISSION_REASONS,
        'excluded_keys': (),
        'pooled_dispatch': '_country_index_for_transform',
        'pooled_attrs_shape': 'unified_country_prefixed',
        'feature_carrier_needed': False,
        'bound_direction': 'lower_bound_on_sum',
    },
}


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _as_f64(series: pd.Series | np.ndarray) -> np.ndarray:
    """Coerce a Series or array to float64 with ``np.nan`` for missing values."""
    if isinstance(series, pd.Series):
        return pd.to_numeric(series, errors='coerce').to_numpy(dtype=float, na_value=np.nan)
    return pd.to_numeric(pd.Series(series), errors='coerce').to_numpy(dtype=float, na_value=np.nan)


def _as_bool_array(mask: Any, n: int) -> np.ndarray:
    """Normalise a scalar bool, Series, or array to a 1-D numpy bool array."""
    if mask is None:
        return np.zeros(n, dtype=bool)
    if isinstance(mask, (bool, np.bool_)):
        return np.full(n, bool(mask), dtype=bool)
    arr = pd.Series(mask).fillna(False).to_numpy(dtype=bool)
    if len(arr) != n:
        raise ValueError(f"Expected boolean mask of length {n}, got {len(arr)}")
    return arr


def _json_key(key: Any) -> list[Any]:
    """Convert a group key scalar or tuple to a JSON-safe list of plain scalars."""
    key_tuple = key if isinstance(key, tuple) else (key,)
    out: list[Any] = []
    for item in key_tuple:
        if isinstance(item, np.generic):
            out.append(item.item())
        elif pd.isna(item):
            out.append(None)
        else:
            out.append(item)
    return out


def _false_flag_mask(df: pd.DataFrame, col: str) -> np.ndarray:
    """Return a bool array marking rows where ``df[col]`` is explicitly False."""
    n = len(df)
    if col not in df.columns:
        return np.zeros(n, dtype=bool)
    raw = df[col]
    if pd.api.types.is_bool_dtype(raw.dtype) or isinstance(raw.dtype, pd.BooleanDtype):
        return raw.eq(False).fillna(False).to_numpy(dtype=bool)
    norm = raw.astype('string').str.strip().str.lower()
    return norm.isin(['false', '0', '0.0']).fillna(False).to_numpy(dtype=bool)


def _true_flag_mask(df: pd.DataFrame, col: str) -> np.ndarray:
    """Return a bool array marking rows where ``df[col]`` is explicitly True."""
    n = len(df)
    if col not in df.columns:
        return np.zeros(n, dtype=bool)
    raw = df[col]
    if pd.api.types.is_bool_dtype(raw.dtype) or isinstance(raw.dtype, pd.BooleanDtype):
        return raw.eq(True).fillna(False).to_numpy(dtype=bool)
    norm = raw.astype('string').str.strip().str.lower()
    return norm.isin(['true', '1', '1.0']).fillna(False).to_numpy(dtype=bool)


def _index_frame_with_levels(df: pd.DataFrame, levels: Sequence[str]) -> pd.DataFrame:
    """Extract grouping levels from index (or columns) into a fresh RangeIndex frame."""
    data = {}
    for lvl in levels:
        vals = T._level_or_column(df, lvl)
        if vals is None:
            raise ValueError(f"Level or column {lvl!r} not found in frame")
        data[lvl] = pd.Index(vals).to_numpy()
    return pd.DataFrame(data)


# ---------------------------------------------------------------------------
# Unified helper prototype: partial_sum_record
# ---------------------------------------------------------------------------

def partial_sum_record(
    index_frame: pd.DataFrame,
    group_by: Sequence[str],
    used: np.ndarray,
    *,
    scope: np.ndarray | None = None,
    nil_reasons: Mapping[str, np.ndarray] | None = None,
    omission_reasons: Mapping[str, np.ndarray] | None = None,
    excluded_counts: Mapping[str, int] | None = None,
    canonical_levels: Mapping[str, str] | None = None,
    entity_prefix: str = 'groups',
    household_levels: Sequence[str] | None = None,
    include_keys: bool = True,
    served_index: pd.Index | None = None,
) -> dict[str, Any]:
    """Build a G11 partial-sum disclosure record for any groupby-sum reduction.

    Generalises :func:`lsms_library.transformations._partial_plot_record` to
    arbitrary group grains (plot-crop, plot/parcel, household-crop, household).

    Waterfall partitioning (enforced internally so no line can be double-counted):
    1. Only lines with ``scope == True`` enter ``lines`` (out-of-scope lines are
       ignored; structurally excluded lines such as ``acquisition_only`` or
       ``unknown_plot`` are reported separately in ``lines_excluded``).
    2. In-scope lines with any null value in ``group_by`` enter ``lines_unkeyed``
       (matching ``groupby(dropna=True)``) and enter no group.
    3. Among keyed in-scope lines, ``used == True`` lines enter ``lines_used``.
    4. Among dropped keyed in-scope lines (``scope & keyed & ~used``), each
       ``nil_reasons`` predicate is applied in declared order; first match wins.
    5. Remaining dropped lines are omissions; each ``omission_reasons`` predicate
       is applied in declared order; first match wins. Any dropped line not
       matched by either ``nil_reasons`` or ``omission_reasons`` raises
       :class:`ValueError` (fail-loud invariant: no silent unclassified drop).

    Exact line-partition invariant:
    ``lines == lines_used + sum(lines_nil.values()) + sum(lines_omitted.values()) + lines_unkeyed``.

    Group classification (over all keyed in-scope groups):
    - ``complete``: ``served & ~omits`` (every dropped line, if any, was nil)
    - ``partial``: ``served & omits`` (served total omits >= 1 non-nil line)
    - ``none``: ``~served & omits`` (no used line; omitted >= 1 non-nil line)
    - ``nil_only``: ``~served & ~omits`` (every line was nil; legitimately absent)

    ``served`` is reconstructed from ``used``.  Pass the reduction's own index as
    ``served_index`` and a different set of groups raises :class:`ValueError`;
    leave it out and the record says ``served_keys='not_compared'``.
    """
    n = len(index_frame)
    group_by_list = list(group_by)
    if not group_by_list:
        raise ValueError("partial_sum_record requires at least one group_by level")
    missing_cols = [c for c in group_by_list if c not in index_frame.columns]
    if missing_cols:
        raise ValueError(f"partial_sum_record: missing group_by columns {missing_cols}")

    scope_arr = np.ones(n, dtype=bool) if scope is None else _as_bool_array(scope, n)
    used_arr = _as_bool_array(used, n)

    key_df = index_frame[group_by_list].reset_index(drop=True)
    keyed = np.asarray(key_df.notna().all(axis=1), dtype=bool) if n else np.zeros(0, dtype=bool)
    unkeyed = scope_arr & ~keyed
    in_scope_keyed = scope_arr & keyed
    used_keyed = in_scope_keyed & used_arr
    dropped = in_scope_keyed & ~used_arr

    # Waterfall nil reasons (mutually exclusive, order-preserving).
    nil_masks: dict[str, np.ndarray] = {}
    remaining = dropped.copy()
    for rname, rmask in (nil_reasons or {}).items():
        m = remaining & _as_bool_array(rmask, n)
        nil_masks[str(rname)] = m
        remaining = remaining & ~m

    # Waterfall omission reasons (mutually exclusive, order-preserving).
    omission_masks: dict[str, np.ndarray] = {}
    for rname, rmask in (omission_reasons or {}).items():
        m = remaining & _as_bool_array(rmask, n)
        omission_masks[str(rname)] = m
        remaining = remaining & ~m

    if remaining.any():
        raise ValueError(
            f"partial_sum_record: {int(remaining.sum())} dropped in-scope line(s) "
            "matched neither nil_reasons nor omission_reasons"
        )

    reason_names = list(omission_masks.keys())
    flag_cols: dict[str, Any] = {'_used': used_keyed}
    for rname in reason_names:
        flag_cols[rname] = omission_masks[rname]

    if in_scope_keyed.any():
        flags = pd.concat(
            [key_df.loc[in_scope_keyed].reset_index(drop=True),
             pd.DataFrame({k: v[in_scope_keyed] for k, v in flag_cols.items()})],
            axis=1,
        )
        groups = flags.groupby(group_by_list, dropna=True, sort=True).any()
    else:
        empty_idx = (
            pd.MultiIndex.from_tuples([], names=group_by_list)
            if len(group_by_list) > 1
            else pd.Index([], name=group_by_list[0])
        )
        groups = pd.DataFrame(
            {k: pd.Series([], dtype=bool) for k in flag_cols},
            index=empty_idx,
        )

    served = groups['_used'].to_numpy(dtype=bool) if len(groups) else np.zeros(0, dtype=bool)
    if served_index is not None:
        _refuse_unmatched_groups(groups.index[served], served_index)
    if reason_names and len(groups):
        omits = groups[reason_names].any(axis=1).to_numpy(dtype=bool)
    else:
        omits = np.zeros(len(groups), dtype=bool)

    complete = served & ~omits
    partial = served & omits
    none = ~served & omits
    nil_only = ~served & ~omits

    keys_df = groups.index.to_frame(index=False)
    if household_levels is None:
        hh_levels = [k for k in ('country', 't', 'i') if k in group_by_list]
    else:
        hh_levels = [k for k in household_levels if k in group_by_list]

    def _households(mask: np.ndarray) -> int:
        if not mask.any():
            return 0
        if not hh_levels:
            return int(mask.sum())
        return int(len(keys_df.loc[mask, hh_levels].drop_duplicates()))

    def _counts(at: np.ndarray) -> dict[str, int]:
        s_m = served & at
        c_m = complete & at
        p_m = partial & at
        z_m = none & at
        n_m = nil_only & at
        return {
            f'{entity_prefix}_total': int(at.sum()),
            f'{entity_prefix}_served': int(s_m.sum()),
            f'{entity_prefix}_complete': int(c_m.sum()),
            f'{entity_prefix}_partial': int(p_m.sum()),
            f'{entity_prefix}_none': int(z_m.sum()),
            f'{entity_prefix}_nil_only': int(n_m.sum()),
            'households_partial': _households(p_m),
            'households_none': _households(z_m),
        }

    canon_map = dict(canonical_levels or {})
    levels_out = [canon_map.get(k, k) for k in group_by_list]

    record: dict[str, Any] = {
        'levels': levels_out,
        'entity_prefix': entity_prefix,
        'served_keys': 'not_compared' if served_index is None else 'matched',
        'lines': int(scope_arr.sum()),
        'lines_used': int(used_keyed.sum()),
        'lines_nil': {k: int(v.sum()) for k, v in nil_masks.items()},
        'lines_omitted': {k: int(v.sum()) for k, v in omission_masks.items()},
        'lines_unkeyed': int(unkeyed.sum()),
        'lines_excluded': {str(k): int(v) for k, v in (excluded_counts or {}).items()},
        **_counts(np.ones(len(groups), dtype=bool)),
    }

    # Per-wave breakdown (nested {country: {t: ...}} when country level is present).
    cells = [k for k in ('country', 't') if k in group_by_list]
    by_wave: dict[str, Any] = {}
    if 't' in cells and len(groups):
        for cell, rows in keys_df.groupby(cells, sort=True).indices.items():
            cell_t = cell if isinstance(cell, tuple) else (cell,)
            at = np.zeros(len(groups), dtype=bool)
            at[rows] = True
            here = in_scope_keyed.copy()
            for col_name, val in zip(cells, cell_t):
                here = here & (key_df[col_name].to_numpy() == val)
            entry = {
                **_counts(at),
                'lines': int(here.sum()),
                'lines_used': int((used_keyed & here).sum()),
                'lines_nil': {k: int((v & here).sum()) for k, v in nil_masks.items()},
                'lines_omitted': {k: int((v & here).sum()) for k, v in omission_masks.items()},
            }
            if len(cell_t) == 2:
                by_wave.setdefault(str(cell_t[0]), {})[str(cell_t[1])] = entry
            else:
                by_wave[str(cell_t[0])] = entry
    record['by_wave'] = by_wave
    record['partial_reason_counts'] = {
        rname: int((partial & groups[rname].to_numpy(dtype=bool)).sum())
        for rname in reason_names
    }
    record['none_reason_counts'] = {
        rname: int((none & groups[rname].to_numpy(dtype=bool)).sum())
        for rname in reason_names
    }

    if include_keys:
        for bucket_name, mask in (('partial', partial), ('none', none)):
            record[bucket_name] = {
                rname: _FrozenList(
                    _FrozenList(_json_key(x))
                    for x in groups.index[mask & groups[rname].to_numpy(dtype=bool)]
                )
                for rname in reason_names
            }
    else:
        for bucket_name in ('partial', 'none'):
            record[bucket_name] = {rname: _FrozenList() for rname in reason_names}

    return record


def _refuse_unmatched_groups(ours: pd.Index, live: pd.Index) -> None:
    """Raise unless the reconstructed served groups are the live reduction's."""
    ours_set, live_set = set(ours.tolist()), set(live.tolist())
    if ours_set != live_set:
        raise ValueError(
            "the served groups reconstructed from the lines are not the reduction's: "
            f"{len(ours_set - live_set)} only here, {len(live_set - ours_set)} only in "
            "its output. The lines cannot be classified.")


def verify_partition_invariant(rec: Mapping[str, Any]) -> bool:
    """Whether *rec* adds up AND its served groups are the reduction's own.

    Balanced totals are arithmetic: a line put in the wrong class still adds up.
    So a record never compared with a live reduction (``served_keys`` is not
    ``'matched'``) does not pass.  What stays unchecked is the reason given to
    each omitted line.
    """
    if rec.get('served_keys') != 'matched':
        return False
    line_sum = (
        rec['lines_used']
        + sum(rec['lines_nil'].values())
        + sum(rec['lines_omitted'].values())
        + rec['lines_unkeyed']
    )
    if line_sum != rec['lines']:
        return False
    ep = rec['entity_prefix']
    if rec[f'{ep}_complete'] + rec[f'{ep}_partial'] != rec[f'{ep}_served']:
        return False
    unserved = rec[f'{ep}_none'] + rec.get(f'{ep}_unmatched', 0) + rec[f'{ep}_nil_only']
    return rec[f'{ep}_served'] + unserved == rec[f'{ep}_total']


def anonymize_partial_sum_record(rec: Mapping[str, Any]) -> dict[str, Any]:
    """Return a JSON-safe copy of *rec* with raw group key lists removed.

    Safe to persist in reports, logs, or test snapshots: preserves all scalar
    counts, reason tallies, and ``by_wave`` breakdowns while replacing raw
    ``partial`` / ``none`` key lists with ``partial_reason_counts`` /
    ``none_reason_counts`` (so zero household identifiers leak).
    """
    out = {k: v for k, v in rec.items() if k not in ('partial', 'none')}
    if 'partial_reason_counts' not in out and 'partial' in rec:
        out['partial_reason_counts'] = {
            rname: len(keys) for rname, keys in rec['partial'].items()
        }
    if 'none_reason_counts' not in out and 'none' in rec:
        out['none_reason_counts'] = {
            rname: len(keys) for rname, keys in rec['none'].items()
        }
    return out


def merge_partial_sum_records(
    per_country_records: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """Combine :func:`partial_sum_record` records, one per country, into one.

    For the reductions that run country by country (``total_labor_days``,
    ``farm_size``).  A ``transformations._partial_plot_record`` record, a ratio
    record, and records with different levels or reasons are refused: their
    counts would be dropped or added to something else.
    """
    if not per_country_records:
        return {}
    countries = sorted(per_country_records)
    first = per_country_records[countries[0]]

    def _shape(r: Mapping[str, Any]) -> tuple[Any, ...]:
        return (r.get('entity_prefix'),
                [lvl for lvl in r['levels'] if lvl != 'country'],
                sorted(r['lines_nil']), sorted(r['lines_omitted']))

    for c in countries:
        r = per_country_records[c]
        if (r.get('entity_prefix') is None or 'plots_partial_numerator' in r
                or _shape(r) != _shape(first)):
            raise ValueError(
                "merge_partial_sum_records combines records made by partial_sum_record "
                f"with one set of levels and reasons; {c!r} is not one of them")
    ep = first['entity_prefix']
    base_levels = [lvl for lvl in first['levels'] if lvl != 'country']
    nil_keys = list(first['lines_nil'].keys())
    om_keys = list(first['lines_omitted'].keys())
    ex_keys = sorted({k for r in per_country_records.values() for k in r.get('lines_excluded', {})})

    merged: dict[str, Any] = {
        'levels': ['country', *base_levels],
        'entity_prefix': ep,
        'served_keys': (
            'matched' if all(r['served_keys'] == 'matched' for r in per_country_records.values())
            else 'not_compared'),
        'lines': sum(r['lines'] for r in per_country_records.values()),
        'lines_used': sum(r['lines_used'] for r in per_country_records.values()),
        'lines_nil': {k: sum(r['lines_nil'].get(k, 0) for r in per_country_records.values()) for k in nil_keys},
        'lines_omitted': {k: sum(r['lines_omitted'].get(k, 0) for r in per_country_records.values()) for k in om_keys},
        'lines_unkeyed': sum(r['lines_unkeyed'] for r in per_country_records.values()),
        'lines_excluded': {
            k: sum(r.get('lines_excluded', {}).get(k, 0) for r in per_country_records.values())
            for k in ex_keys
        },
        f'{ep}_total': sum(r[f'{ep}_total'] for r in per_country_records.values()),
        f'{ep}_served': sum(r[f'{ep}_served'] for r in per_country_records.values()),
        f'{ep}_complete': sum(r[f'{ep}_complete'] for r in per_country_records.values()),
        f'{ep}_partial': sum(r[f'{ep}_partial'] for r in per_country_records.values()),
        f'{ep}_none': sum(r[f'{ep}_none'] for r in per_country_records.values()),
        f'{ep}_nil_only': sum(r[f'{ep}_nil_only'] for r in per_country_records.values()),
        'households_partial': sum(r['households_partial'] for r in per_country_records.values()),
        'households_none': sum(r['households_none'] for r in per_country_records.values()),
        'by_wave': {
            c: (dict(per_country_records[c]['by_wave'][c])
                if c in per_country_records[c]['by_wave'] and isinstance(per_country_records[c]['by_wave'][c], dict)
                else dict(per_country_records[c]['by_wave']))
            for c in countries
        },
    }
    for bucket in ('partial', 'none'):
        merged[f'{bucket}_reason_counts'] = {
            rname: sum(
                r.get(f'{bucket}_reason_counts', {}).get(rname, len(r.get(bucket, {}).get(rname, ())))
                for r in per_country_records.values()
            )
            for rname in om_keys
        }
        merged[bucket] = {}
        for rname in om_keys:
            items: list[_FrozenList] = []
            for c in countries:
                rec = per_country_records[c]
                has_c = 'country' in rec['levels']
                for key in rec.get(bucket, {}).get(rname, ()):
                    items.append(_FrozenList(key if has_c else [c, *key]))
            merged[bucket][rname] = _FrozenList(items)
    return merged


# ---------------------------------------------------------------------------
# Seven read-only reduction auditors (prototype implementations)
# ---------------------------------------------------------------------------

def audit_harvest_kg(
    crop_production: pd.DataFrame,
    *,
    volume_as_mass: bool = True,
    carry_native: bool = False,
    min_reports: int = T.SURVEY_MEDIAN_MIN_REPORTS,
    shipped_factors: pd.DataFrame | None = None,
    unit_kg: Mapping[str, Any] | None = None,
    price_implied: bool = False,
    include_keys: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run :func:`transformations.harvest_kg` unchanged and compute its G11 record."""
    res = T.harvest_kg(
        crop_production,
        volume_as_mass=volume_as_mass,
        carry_native=carry_native,
        min_reports=min_reports,
        shipped_factors=shipped_factors,
        unit_kg=unit_kg,
        price_implied=price_implied,
    )
    df = T._country_index_for_transform(crop_production.copy(), 'crop_production')
    qty = _as_f64(df['Quantity'])
    factors = T.harvest_kg_factors(
        df,
        volume_as_mass=volume_as_mass,
        min_reports=min_reports,
        shipped_factors=shipped_factors,
        unit_kg=unit_kg,
        price_implied=price_implied,
    )
    kg_per_unit = _as_f64(factors['kg_per_unit'])
    kg = qty * kg_per_unit
    survey = factors['KgFactorSource'].to_numpy() == 'survey_kg'
    if survey.any():
        skg = _as_f64(df['Quantity_kg'])
        kg = np.where(survey, skg, kg)
    if carry_native:
        kg = np.where(np.isnan(kg), qty, kg)

    plot_level = T._resolve_plot_level(df.index.names)
    crop_level = T._resolve_crop_level(df.index.names)
    unknown = (
        np.asarray(df.index.get_level_values(plot_level).astype('object') == T._PLOT_UNKNOWN, dtype=bool)
        if plot_level is not None else np.zeros(len(df), dtype=bool)
    )
    scope = ~unknown
    used = (~np.isnan(kg)) & (kg != 0)
    has_q = ~np.isnan(qty)
    zero_q = has_q & (qty == 0)
    sentinel = T._unit_sentinel_mask(df)
    currency = T._is_currency_denominated(T._level_or_column(df, 'u'))

    group_by = [n for n in ['t', 'i', plot_level, crop_level] if n is not None and n in df.index.names]
    if group_by and 'country' in df.index.names:
        group_by.insert(0, 'country')

    idx_df = _index_frame_with_levels(df, group_by)
    canon = {}
    if plot_level and plot_level != T._PLOT_CANONICAL:
        canon[plot_level] = T._PLOT_CANONICAL
    if crop_level and crop_level != T._CROP_CANONICAL:
        canon[crop_level] = T._CROP_CANONICAL

    rec = partial_sum_record(
        idx_df,
        group_by,
        used,
        scope=scope,
        nil_reasons={'zero_quantity': zero_q},
        omission_reasons={
            'missing_quantity': ~has_q,
            'missing_unit': has_q & sentinel,
            'currency_unit': has_q & ~sentinel & currency,
            'no_unit_factor': has_q & ~sentinel & ~currency,
        },
        excluded_counts={'unknown_plot': int(unknown.sum())},
        canonical_levels=canon,
        entity_prefix='groups',
        include_keys=include_keys,
        served_index=res.index,
    )
    return res, rec


def _project_land_key_for_yield(
    cp_df: pd.DataFrame,
    pf_df: pd.DataFrame,
    crop_production: pd.DataFrame,
    plot_features: pd.DataFrame,
    *,
    plot_level_cp: str,
    plot_level_pf: str,
    on: str,
) -> tuple[np.ndarray, np.ndarray]:
    """Mirror ``transformations.yield_kg``'s exact land-key projection."""
    crop_country = T._level_or_column(crop_production, 'country')
    base = [k for k in ['country', 't', 'i'] if k in cp_df.columns and k in pf_df.columns]
    land_country = T._one_country(crop_production)

    if on == 'parcel' and crop_country is not None:
        cp_land = np.array([
            str(p) if c in T._YIELD_LITERAL_LAND_COUNTRIES
            else T._parcel_from_crop_plot(p, i, country=c if 'i' in base else None)
            for p, i, c in zip(
                cp_df[plot_level_cp],
                cp_df['i'] if 'i' in cp_df.columns else [''] * len(cp_df),
                cp_df['country'],
            )
        ], dtype=object)
        pf_land = np.array([
            str(p) if c in T._YIELD_LITERAL_LAND_COUNTRIES
            else T._parcel_from_feature_plot(p)
            for p, c in zip(pf_df[plot_level_pf], pf_df['country'])
        ], dtype=object)
    elif (
        on == 'parcel'
        and isinstance(land_country, str)
        and land_country in T._YIELD_LITERAL_LAND_COUNTRIES
        and T._one_country(plot_features) == land_country
    ):
        cp_land = cp_df[plot_level_cp].astype(str).to_numpy(dtype=object)
        pf_land = pf_df[plot_level_pf].astype(str).to_numpy(dtype=object)
    elif on == 'parcel':
        native_country = crop_production.attrs.get('country')
        if not isinstance(native_country, str) or native_country != 'Uganda':
            native_country = None
        if native_country is not None:
            area_c = plot_features.attrs.get('country')
            if area_c is not None and (not isinstance(area_c, str) or area_c != 'Uganda'):
                native_country = None
        if 'i' not in base or any(
            'country' in frame.index.names or 'country' in frame.columns
            for frame in (crop_production, plot_features)
        ):
            native_country = None
        cp_land = np.array([
            T._parcel_from_crop_plot(p, i, country=native_country)
            for p, i in zip(
                cp_df[plot_level_cp],
                cp_df['i'] if 'i' in cp_df.columns else [''] * len(cp_df),
            )
        ], dtype=object)
        pf_land = pf_df[plot_level_pf].map(T._parcel_from_feature_plot).to_numpy(dtype=object)
    else:
        cp_land = cp_df[plot_level_cp].astype(str).to_numpy(dtype=object)
        pf_land = pf_df[plot_level_pf].astype(str).to_numpy(dtype=object)
    return cp_land, pf_land


def _ratio_land_record(
    num_keys: pd.DataFrame,
    num_used: np.ndarray,
    num_nil: Mapping[str, np.ndarray],
    num_omissions: Mapping[str, np.ndarray],
    den_keys: pd.DataFrame,
    den_used: np.ndarray,
    den_nil: Mapping[str, np.ndarray],
    den_omissions: Mapping[str, np.ndarray],
    *,
    group_by: list[str],
    land_level: str,
    excluded_counts: Mapping[str, int],
    served_index: pd.Index,
    include_keys: bool = True,
) -> dict[str, Any]:
    """Assemble a G11 record for a land-key ratio (``yield_kg``, ``fertilizer_rate``).

    Combines numerator lines (cropped/fertilized rows projected to ``_land``)
    and matching denominator rows (``plot_features`` rows on the same land keys).
    A land key is ``served`` iff it appears in ``served_index``; ``partial`` if
    also some line on it was omitted; ``none`` if not served and some line was
    omitted; ``unmatched`` if nothing was omitted and it has a usable numerator
    but no usable area row; ``nil_only`` otherwise.

    Raises :class:`ValueError` where the lines cannot explain the live index: a
    served key without a usable line on each side, or an unserved key with both.

    ``partial_numerator`` and ``partial_denominator`` overlap.  A key in the first
    only has a ratio that is too low, a key in the second only one that is too
    high; a key in both has no guaranteed bound.
    """
    n_num = len(num_keys)
    n_den = len(den_keys)
    num_keyed = np.asarray(num_keys[group_by].notna().all(axis=1), dtype=bool) if n_num else np.zeros(0, dtype=bool)
    num_unkeyed = int((~num_keyed).sum())

    # Scope denominator rows strictly to land keys that appear in the numerator universe
    # (fallow/unfertilized plots in plot_features are not ratio omissions).
    if num_keyed.any():
        active_land = pd.MultiIndex.from_frame(num_keys.loc[num_keyed, group_by].drop_duplicates())
    else:
        active_land = pd.MultiIndex.from_tuples([], names=group_by)

    den_keyed = np.asarray(den_keys[group_by].notna().all(axis=1), dtype=bool) if n_den else np.zeros(0, dtype=bool)
    if den_keyed.any() and len(active_land):
        den_mi = pd.MultiIndex.from_frame(den_keys.loc[den_keyed, group_by])
        den_in_universe = np.zeros(n_den, dtype=bool)
        den_in_universe[den_keyed] = den_mi.isin(active_land)
    else:
        den_in_universe = np.zeros(n_den, dtype=bool)


    # Concatenate numerator lines + in-universe denominator lines onto a unified key frame.
    nk_valid = num_keys.loc[num_keyed, group_by].reset_index(drop=True)
    dk_valid = den_keys.loc[den_in_universe, group_by].reset_index(drop=True)
    all_keys = pd.concat([nk_valid, dk_valid], ignore_index=True)

    # Build aligned boolean arrays for line-level counts and group-level flags.
    n_nv, n_dv = len(nk_valid), len(dk_valid)
    n_tot = n_nv + n_dv

    all_used = np.concatenate([
        num_used[num_keyed] if n_nv else np.zeros(0, dtype=bool),
        den_used[den_in_universe] if n_dv else np.zeros(0, dtype=bool),
    ])

    all_nil: dict[str, np.ndarray] = {}
    for k, arr in num_nil.items():
        all_nil[k] = np.concatenate([arr[num_keyed] if n_nv else np.zeros(0, dtype=bool), np.zeros(n_dv, dtype=bool)])
    for k, arr in den_nil.items():
        if k in all_nil:
            all_nil[k] = all_nil[k] | np.concatenate([np.zeros(n_nv, dtype=bool), arr[den_in_universe] if n_dv else np.zeros(0, dtype=bool)])
        else:
            all_nil[k] = np.concatenate([np.zeros(n_nv, dtype=bool), arr[den_in_universe] if n_dv else np.zeros(0, dtype=bool)])

    all_om: dict[str, np.ndarray] = {}
    for k, arr in num_omissions.items():
        all_om[k] = np.concatenate([arr[num_keyed] if n_nv else np.zeros(0, dtype=bool), np.zeros(n_dv, dtype=bool)])
    for k, arr in den_omissions.items():
        all_om[k] = np.concatenate([np.zeros(n_nv, dtype=bool), arr[den_in_universe] if n_dv else np.zeros(0, dtype=bool)])

    reason_names = list(all_om.keys())

    is_num = np.arange(n_tot) < n_nv
    side = {'_num_used': all_used & is_num, '_den_used': all_used & ~is_num}

    # Group to land key.
    if n_tot:
        flag_df = pd.concat([all_keys, pd.DataFrame({**all_om, **side})], axis=1)
        groups = flag_df.groupby(group_by, dropna=True, sort=True).any()
    else:
        empty_idx = (
            pd.MultiIndex.from_tuples([], names=group_by)
            if len(group_by) > 1
            else pd.Index([], name=group_by[0])
        )
        groups = pd.DataFrame(
            {k: pd.Series([], dtype=bool) for k in (*reason_names, *side)}, index=empty_idx)

    has_num = groups['_num_used'].to_numpy(dtype=bool)
    served = has_num & groups['_den_used'].to_numpy(dtype=bool)
    _refuse_unmatched_groups(groups.index[served], served_index)
    omits = groups[reason_names].any(axis=1).to_numpy(dtype=bool) if (reason_names and len(groups)) else np.zeros(len(groups), dtype=bool)

    complete = served & ~omits
    partial = served & omits
    none = ~served & omits
    unmatched = ~served & ~omits & has_num
    nil_only = ~served & ~omits & ~has_num

    # The two sides of a partial ratio; a key can be on both.
    num_reason_names = list(num_omissions.keys())
    den_reason_names = list(den_omissions.keys())
    partial_num = partial & (groups[num_reason_names].any(axis=1).to_numpy(dtype=bool) if (num_reason_names and len(groups)) else False)
    partial_den = partial & (groups[den_reason_names].any(axis=1).to_numpy(dtype=bool) if (den_reason_names and len(groups)) else False)

    keys_df = groups.index.to_frame(index=False)
    hh_levels = [k for k in ('country', 't', 'i') if k in group_by]

    def _hh(mask: np.ndarray) -> int:
        if not mask.any():
            return 0
        return int(len(keys_df.loc[mask, hh_levels].drop_duplicates()))

    def _counts(at: np.ndarray) -> dict[str, int]:
        return {
            'plots_total': int(at.sum()),
            'plots_served': int((served & at).sum()),
            'plots_complete': int((complete & at).sum()),
            'plots_partial': int((partial & at).sum()),
            'plots_partial_numerator': int((partial_num & at).sum()),
            'plots_partial_denominator': int((partial_den & at).sum()),
            'plots_none': int((none & at).sum()),
            'plots_unmatched': int((unmatched & at).sum()),
            'plots_nil_only': int((nil_only & at).sum()),
            'households_partial': _hh(partial & at),
            'households_none': _hh(none & at),
        }

    levels_out = [land_level if k == '_land' else k for k in group_by]

    rec: dict[str, Any] = {
        'levels': levels_out,
        'entity_prefix': 'plots',
        'served_keys': 'matched',
        'lines': int(n_tot + num_unkeyed),
        'lines_used': int(all_used.sum()),
        'lines_nil': {k: int(v.sum()) for k, v in all_nil.items()},
        'lines_omitted': {k: int(v.sum()) for k, v in all_om.items()},
        'lines_unkeyed': num_unkeyed,
        'lines_excluded': {str(k): int(v) for k, v in excluded_counts.items()},
        **_counts(np.ones(len(groups), dtype=bool)),
    }

    cells = [k for k in ('country', 't') if k in group_by]
    by_wave: dict[str, Any] = {}
    if 't' in cells and len(groups):
        for cell, rows in keys_df.groupby(cells, sort=True).indices.items():
            cell_t = cell if isinstance(cell, tuple) else (cell,)
            at = np.zeros(len(groups), dtype=bool)
            at[rows] = True
            here = np.ones(n_tot, dtype=bool)
            for col_name, val in zip(cells, cell_t):
                here = here & (all_keys[col_name].to_numpy() == val)
            entry = {
                **_counts(at),
                'lines': int(here.sum()),
                'lines_used': int((all_used & here).sum()),
                'lines_nil': {k: int((v & here).sum()) for k, v in all_nil.items()},
                'lines_omitted': {k: int((v & here).sum()) for k, v in all_om.items()},
            }
            if len(cell_t) == 2:
                by_wave.setdefault(str(cell_t[0]), {})[str(cell_t[1])] = entry
            else:
                by_wave[str(cell_t[0])] = entry
    rec['by_wave'] = by_wave
    rec['partial_reason_counts'] = {
        rname: int((partial & groups[rname].to_numpy(dtype=bool)).sum())
        for rname in reason_names
    }
    rec['none_reason_counts'] = {
        rname: int((none & groups[rname].to_numpy(dtype=bool)).sum())
        for rname in reason_names
    }

    if include_keys:
        for bname, mask in (('partial', partial), ('none', none)):
            rec[bname] = {
                rname: _FrozenList(
                    _FrozenList(_json_key(x))
                    for x in groups.index[mask & groups[rname].to_numpy(dtype=bool)]
                )
                for rname in reason_names
            }
    else:
        for bname in ('partial', 'none'):
            rec[bname] = {rname: _FrozenList() for rname in reason_names}

    return rec


def audit_yield_kg(
    crop_production: pd.DataFrame,
    plot_features: pd.DataFrame,
    *,
    area_col: str = 'Area',
    volume_as_mass: bool = True,
    on: str = 'parcel',
    min_reports: int = T.SURVEY_MEDIAN_MIN_REPORTS,
    shipped_factors: pd.DataFrame | None = None,
    unit_kg: Mapping[str, Any] | None = None,
    area_t: Mapping[str, str] | None = None,
    price_implied: bool = False,
    include_keys: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run :func:`transformations.yield_kg` unchanged and compute its G11 record."""
    res = T.yield_kg(
        crop_production,
        plot_features,
        area_col=area_col,
        volume_as_mass=volume_as_mass,
        on=on,
        min_reports=min_reports,
        shipped_factors=shipped_factors,
        unit_kg=unit_kg,
        area_t=area_t,
        price_implied=price_implied,
    )

    cp = T._country_index_for_transform(crop_production.copy(), 'crop_production')
    factors = T.harvest_kg_factors(
        cp,
        volume_as_mass=volume_as_mass,
        min_reports=min_reports,
        shipped_factors=shipped_factors,
        unit_kg=unit_kg,
        price_implied=price_implied,
    )
    qty = _as_f64(cp['Quantity'])
    kg = qty * _as_f64(factors['kg_per_unit'])
    survey = factors['KgFactorSource'].to_numpy() == 'survey_kg'
    if survey.any():
        kg = np.where(survey, _as_f64(cp['Quantity_kg']), kg)

    cp_reset = cp.reset_index()
    plot_level_cp = T._resolve_plot_level(cp_reset.columns)
    unknown_cp = np.asarray(cp_reset[plot_level_cp].astype('object') == T._PLOT_UNKNOWN, dtype=bool)
    farm_cp = np.asarray(cp_reset[plot_level_cp].astype('object') == T._PLOT_FARM_LEVEL, dtype=bool)
    excl_cp = unknown_cp | farm_cp

    sentinel = T._unit_sentinel_mask(cp)
    currency = T._is_currency_denominated(T._level_or_column(cp, 'u'))
    # harvest_kg sums by crop first, and that sum drops a line with no crop name.
    crop_level = T._resolve_crop_level(list(cp_reset.columns))
    no_crop = (cp_reset[crop_level].isna().to_numpy(dtype=bool) if crop_level is not None
               else np.zeros(len(cp_reset), dtype=bool))
    has_kg = (~np.isnan(kg)) & (kg != 0)
    used_cp = has_kg & ~no_crop
    dropped_cp = (~excl_cp) & ~has_kg
    has_q = ~np.isnan(qty)
    zero_q = dropped_cp & has_q & (qty == 0)
    rem_cp = dropped_cp & ~zero_q
    om_cp = {
        'missing_quantity': rem_cp & ~has_q,
        'missing_unit': rem_cp & has_q & sentinel,
        'currency_unit': rem_cp & has_q & ~sentinel & currency,
        'no_unit_factor': rem_cp & has_q & ~sentinel & ~currency,
        'missing_crop': (~excl_cp) & has_kg & no_crop,
    }

    pf = plot_features
    if 'country' in pf.index.names and 'country' in pf.columns:
        pf = pf.drop(columns='country')
    pf_reset = pf.reset_index()
    plot_level_pf = T._resolve_plot_level(pf_reset.columns)
    if area_t is not None:
        pf_reset = T._area_on_harvest_rounds(pf_reset, area_t)
    farm_pf = np.asarray(pf_reset[plot_level_pf].eq(T._PLOT_FARM_LEVEL), dtype=bool)
    unknown_pf = np.asarray(pf_reset[plot_level_pf].eq(T._PLOT_UNKNOWN), dtype=bool)
    excl_pf = farm_pf | unknown_pf

    cp_sub = cp_reset.loc[~excl_cp].reset_index(drop=True)
    pf_sub = pf_reset.loc[~excl_pf].reset_index(drop=True)
    cp_land, pf_land = _project_land_key_for_yield(
        cp_sub, pf_sub, crop_production, plot_features,
        plot_level_cp=plot_level_cp, plot_level_pf=plot_level_pf, on=on,
    )
    # A harvest line that names no plot joins no land; without this it reads 'nan'.
    cp_land = np.where(cp_sub[plot_level_cp].isna(), None, cp_land)
    cp_sub = cp_sub.assign(_land=cp_land)
    pf_sub = pf_sub.assign(_land=pf_land)

    base = [k for k in ['country', 't', 'i'] if k in cp_sub.columns and k in pf_sub.columns]
    group_by = base + ['_land']
    land_level = 'parcel' if on == 'parcel' else T._PLOT_CANONICAL

    area = _as_f64(pf_sub[area_col])
    used_pf = (~np.isnan(area)) & (area > 0) & np.isfinite(area)
    dropped_pf = ~used_pf
    pf_for_given_up = pf_sub.set_index(base + [plot_level_pf]) if base else pf_sub
    given_up = T._given_up(pf_for_given_up, base, plot_level_pf) if 'StillHeld' in pf_sub.columns else np.zeros(len(pf_sub), dtype=bool)
    nil_pf_given_up = dropped_pf & given_up
    rem_pf = dropped_pf & ~nil_pf_given_up
    om_pf = {
        'missing_area': rem_pf & np.isnan(area),
        'nonpositive_area': rem_pf & ~np.isnan(area),
    }

    keep_cp = ~excl_cp
    rec = _ratio_land_record(
        cp_sub[group_by],
        used_cp[keep_cp],
        {'zero_quantity': zero_q[keep_cp]},
        {k: v[keep_cp] for k, v in om_cp.items()},
        pf_sub[group_by],
        used_pf,
        {'given_up': nil_pf_given_up},
        om_pf,
        group_by=group_by,
        land_level=land_level,
        excluded_counts={
            'unknown_plot': int(unknown_cp.sum()),
            'farm_level': int(farm_cp.sum() + farm_pf.sum()),
            'unknown_area_plot': int(unknown_pf.sum()),
        },
        served_index=res.index,
        include_keys=include_keys,
    )
    return res, rec


def audit_fertilizer_rate(
    plot_inputs: pd.DataFrame,
    plot_features: pd.DataFrame,
    *,
    nutrient: str = 'N',
    area_col: str = 'Area',
    volume_as_mass: bool = True,
    on: str = 'parcel',
    include_keys: bool = True,
) -> tuple[pd.DataFrame | None, dict[str, Any]]:
    """Audit ``fertilizer_rate`` (both numerator forwarding and land-key projection).

    When ``plot_inputs`` lacks a ``plot_id`` level (e.g. household-grain EHCVM
    ``s16b`` in Senegal and Guinea-Bissau), ``transformations.fertilizer_rate``
    raises :class:`ValueError`.  The rate is then UNAVAILABLE, not measured:
    ``status='unavailable_no_plot_id'``, the live error is quoted, and nothing is
    said about what the rate drops.  Only the household-level
    :func:`transformations.nitrogen_kg` record is returned.

    When ``plot_id`` is present (including ``Feature('plot_inputs')`` frames
    with structural ``Farm-level`` or plot/parcel-grain frames), it runs
    ``transformations.fertilizer_rate`` unchanged and returns BOTH:
    - ``fertilizer_partial_plots``: land-key-projected G11 record covering
      plot-to-parcel numerator rollups and denominator partial areas;
    - ``numerator_nitrogen_partial_plots``: the verbatim upstream
      ``nitrogen_kg`` record (dropped by current ``fertilizer_rate``!).
    """
    content = (
        T._NITROGEN_CONTENT if nutrient == 'N'
        else {k: 1.0 for k in T._NITROGEN_CONTENT}
    )
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', T.NutrientCoverageWarning)
        num = T.nitrogen_kg(plot_inputs, nitrogen_content=content, volume_as_mass=volume_as_mass)
    upstream_rec = num.attrs['nitrogen_partial_plots']

    # Check if plot_inputs has a plot_id level at all.
    num_reset = num.reset_index()
    num_key = T._resolve_plot_level(num_reset.columns)

    with warnings.catch_warnings():
        warnings.simplefilter('ignore', T.NutrientCoverageWarning)
        try:
            res = T.fertilizer_rate(
                plot_inputs,
                plot_features,
                nutrient=nutrient,
                area_col=area_col,
                volume_as_mass=volume_as_mass,
                on=on,
            )
        except ValueError as exc:
            if num_key is not None:
                raise
            return None, {
                'status': 'unavailable_no_plot_id',
                'fertilizer_rate_error': f'{type(exc).__name__}: {exc}',
                'currently_dropped_by_fertilizer_rate': None,
                'numerator_nitrogen_partial_plots': upstream_rec,
                'fertilizer_partial_plots': None,
            }
    if num_key is None:
        raise ValueError(
            "fertilizer_rate served rows for inputs that name no plot; "
            "this audit cannot classify their lines")

    # Reconstruct line-level numerator classification aligned with nitrogen_kg.
    df = T._plot_input_country_index(plot_inputs.copy())
    acq_in_scope = 0
    if 'Carrier_role' in df.columns:
        role = df['Carrier_role']
        is_h = role.eq('reported_H_component').fillna(False).to_numpy(dtype=bool)
        is_acq = role.isin(T._ACQUISITION_ONLY_CARRIER_ROLES).fillna(False).to_numpy(dtype=bool)
        no_qty = pd.to_numeric(df['Quantity'], errors='coerce').isna().to_numpy(dtype=bool)
        drop_acq = is_h | (is_acq & no_qty)
        if drop_acq.any():
            acq_df = df.loc[drop_acq]
            acq_inp = (
                acq_df.index.get_level_values('input').astype(str)
                if 'input' in (acq_df.index.names or [])
                else acq_df['input'].astype(str)
            )
            acq_inp = acq_inp[~acq_inp.map(T.is_use_answer_label).to_numpy(dtype=bool)]
            if len(acq_inp):
                acq_share, acq_tally = T._nitrogen_shares(acq_inp, content)
                acq_in_scope = int(
                    acq_share.notna().sum()
                    + acq_tally['refused_organic_rows']
                    + sum(
                        cnt for k, cnt in acq_tally['unmatched_labels'].items()
                        if k not in acq_tally['refused_organic_labels']
                        and any(h in k.lower() for h in T._FERTILIZER_LABEL_HINTS)
                    )
                )
            df = df.loc[~drop_acq]

    inp = (
        df.index.get_level_values('input').astype(str)
        if 'input' in (df.index.names or [])
        else df['input'].astype(str)
    )
    answer = inp.map(T.is_use_answer_label).to_numpy(dtype=bool)
    if answer.any():
        df = df[~answer]
        inp = inp[~answer]

    n_share, tally = T._nitrogen_shares(inp, content)
    kg_per_unit = T._kg_factor_series_with_declared(df, volume_as_mass=volume_as_mass)
    qty = _as_f64(df['Quantity'])
    s = _as_f64(n_share)
    line_n_kg = qty * _as_f64(kg_per_unit) * s

    labels = inp.to_numpy(dtype=str)
    refused = sorted(tally['refused_organic_labels'])
    gaps = sorted(
        k for k in tally['unmatched_labels']
        if k not in tally['refused_organic_labels']
        and any(h in k.lower() for h in T._FERTILIZER_LABEL_HINTS)
    )
    unshared = np.isnan(s)
    r_refused = unshared & np.isin(labels, refused)
    r_noshare = unshared & np.isin(labels, gaps)
    in_scope = (~unshared) | r_refused | r_noshare

    df_reset = df.reset_index()
    plot_level_pi = T._resolve_plot_level(df_reset.columns)
    farm_pi = np.asarray(df_reset[plot_level_pi].astype('object') == T._PLOT_FARM_LEVEL, dtype=bool)
    farm_in_scope = int((in_scope & farm_pi).sum())
    keep_pi = in_scope & ~farm_pi

    used_pi = (~np.isnan(line_n_kg)) & (~unshared)
    dropped_pi = keep_pi & ~used_pi
    applied = T._level_or_column(df, 'Applied')
    nil_not_applied = dropped_pi & (
        np.asarray(pd.Series(applied, dtype=object).eq(False), dtype=bool)
        if applied is not None else False
    )
    nil_zero_q = dropped_pi & ~nil_not_applied & (qty == 0)
    nil_zero_s = dropped_pi & ~nil_not_applied & ~nil_zero_q & (s == 0)
    rem_pi = dropped_pi & ~nil_not_applied & ~nil_zero_q & ~nil_zero_s
    om_ref = rem_pi & r_refused
    om_ns = rem_pi & ~om_ref & r_noshare
    shared_rem = rem_pi & ~om_ref & ~om_ns
    has_q = ~np.isnan(qty)
    sentinel = T._unit_sentinel_mask(df)
    currency = T._is_currency_denominated(T._level_or_column(df, 'u'))
    om_pi = {
        'refused_organic': om_ref,
        'no_share': om_ns,
        'missing_quantity': shared_rem & ~has_q,
        'missing_unit': shared_rem & has_q & sentinel,
        'currency_unit': shared_rem & has_q & ~sentinel & currency,
        'no_unit_factor': shared_rem & has_q & ~sentinel & ~currency,
    }

    pf = plot_features
    if 'country' in pf.index.names and 'country' in pf.columns:
        pf = pf.drop(columns='country')
    pf_reset = pf.reset_index()
    plot_level_pf = T._resolve_plot_level(pf_reset.columns)
    farm_pf = np.asarray(pf_reset[plot_level_pf].astype('object') == T._PLOT_FARM_LEVEL, dtype=bool)

    pi_sub = df_reset.loc[keep_pi].reset_index(drop=True)
    pf_sub = pf_reset.loc[~farm_pf].reset_index(drop=True)

    input_country = T._level_or_column(plot_inputs, 'country')
    area_country = T._level_or_column(plot_features, 'country')
    if on == 'parcel':
        literal_countries = T._FERTILIZER_LITERAL_LAND_COUNTRIES
        native_c = plot_inputs.attrs.get('country')
        feat_c = plot_features.attrs.get('country')
        if not isinstance(native_c, str) or not isinstance(feat_c, str) or native_c != feat_c:
            native_c = None
        num_c = pi_sub['country'] if input_country is not None else [native_c] * len(pi_sub)
        area_c = pf_sub['country'] if area_country is not None else [native_c] * len(pf_sub)
        pi_land = [
            str(p) if c in literal_countries else T._parcel_from_crop_plot(p, i)
            for p, i, c in zip(
                pi_sub[plot_level_pi],
                pi_sub['i'] if 'i' in pi_sub.columns else [''] * len(pi_sub),
                num_c,
            )
        ]
        pf_land = [
            str(p) if c in literal_countries else T._parcel_from_feature_plot(p)
            for p, c in zip(pf_sub[plot_level_pf], area_c)
        ]
    else:
        pi_land = pi_sub[plot_level_pi].astype(str).tolist()
        pf_land = pf_sub[plot_level_pf].astype(str).tolist()

    pi_sub = pi_sub.assign(_land=pd.Series(pi_land, dtype=object))
    pf_sub = pf_sub.assign(_land=pd.Series(pf_land, dtype=object))

    base = [k for k in ['country', 't', 'i'] if k in pi_sub.columns and k in pf_sub.columns]
    group_by = base + ['_land']
    land_level = 'parcel' if on == 'parcel' else T._PLOT_CANONICAL

    area = _as_f64(pf_sub[area_col])
    used_pf = (~np.isnan(area)) & (area > 0) & np.isfinite(area)
    dropped_pf = ~used_pf
    pf_for_given_up = pf_sub.set_index(base + [plot_level_pf]) if base else pf_sub
    given_up = T._given_up(pf_for_given_up, base, plot_level_pf) if 'StillHeld' in pf_sub.columns else np.zeros(len(pf_sub), dtype=bool)
    nil_pf_given_up = dropped_pf & given_up
    rem_pf = dropped_pf & ~nil_pf_given_up
    om_pf = {
        'missing_area': rem_pf & np.isnan(area),
        'nonpositive_area': rem_pf & ~np.isnan(area),
    }

    projected_rec = _ratio_land_record(
        pi_sub[group_by],
        used_pi[keep_pi],
        {
            'not_applied': nil_not_applied[keep_pi],
            'zero_quantity': nil_zero_q[keep_pi],
            'zero_share': nil_zero_s[keep_pi],
        },
        {k: v[keep_pi] for k, v in om_pi.items()},
        pf_sub[group_by],
        used_pf,
        {'given_up': nil_pf_given_up},
        om_pf,
        group_by=group_by,
        land_level=land_level,
        excluded_counts={
            'acquisition_only': acq_in_scope,
            'farm_level': farm_in_scope,
        },
        served_index=res.index,
        include_keys=include_keys,
    )

    return res, {
        'status': 'projected_to_land_key',
        'currently_dropped_by_fertilizer_rate': 'nitrogen_partial_plots' not in res.attrs,
        'fertilizer_partial_plots': projected_rec,
        'numerator_nitrogen_partial_plots': upstream_rec,
    }


def audit_total_labor_days(
    plot_labor: pd.DataFrame,
    *,
    source: str | None = None,
    days_col: str = 'PersonDays',
    include_keys: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run ``total_labor_days`` (or family/hired sibling) and compute its G11 record.

    The public totals always sum ``PersonDays``, so another ``days_col`` is
    refused unless ``source`` names a source that has no public total.
    """
    if days_col != 'PersonDays' and source in (None, 'family', 'hired'):
        raise ValueError(f"the labor totals sum 'PersonDays', not {days_col!r}")
    if source is None:
        res = T.total_labor_days(plot_labor)
    elif source == 'family':
        res = T.total_family_labor_days(plot_labor)
    elif source == 'hired':
        res = T.total_hired_labor_days(plot_labor)
    else:
        s = T._labor_days_by_source(plot_labor, source=source, days_col=days_col)
        res = s.to_frame(f'Total_{source}_labor_days').sort_index()

    df = T._country_index_for_transform(plot_labor.copy(), 'plot_labor')
    if source is not None:
        if 'source' not in (df.index.names or []):
            raise ValueError("plot_labor must have a 'source' index level")
        df = df.xs(source, level='source', drop_level=True)

    days = _as_f64(df[days_col])
    used = ~np.isnan(days)
    # Gate-zero rows served with PersonDays == 0 are already non-NaN -> `used`.
    # An explicit `Used == False` row with missing PersonDays is nil, not omitted.
    not_used = _false_flag_mask(df, 'Used')

    group_by = [n for n in ['country', 't', 'i'] if n in (df.index.names or [])]
    idx_df = _index_frame_with_levels(df, group_by)
    rec = partial_sum_record(
        idx_df,
        group_by,
        used,
        nil_reasons={'not_used': not_used},
        omission_reasons={'missing_person_days': np.ones(len(df), dtype=bool)},
        entity_prefix='households',
        include_keys=include_keys,
        served_index=res.index,
    )
    return res, rec


def audit_farm_size(
    plot_features: pd.DataFrame,
    *,
    area_col: str = 'Area',
    include_keys: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run :func:`transformations.farm_size` unchanged and compute its G11 record.

    A served ``Farm-level`` area can already include the plots left blank: Uganda
    2018-19 carries the 2015-16 total of parcels whose own rows have none, "so the
    total is counted once" (its ``CONTENTS.org``).  Such a household is counted as
    partial, and again in ``households_partial_farm_level_unresolved``, because
    this audit cannot tell a total that already holds the area from one that does not.
    """
    res = T.farm_size(plot_features, area_col=area_col)
    df = T._country_index_for_transform(plot_features.copy(), 'plot_features')

    area = _as_f64(df[area_col])
    used = (~np.isnan(area)) & (area > 0)
    group_by = [n for n in ['country', 't', 'i'] if n in (df.index.names or [])]
    plot_level = T._resolve_plot_level(df.index.names)
    given_up = T._given_up(df, group_by, plot_level) if 'StillHeld' in df.columns else np.zeros(len(df), dtype=bool)

    idx_df = _index_frame_with_levels(df, group_by)
    rec = partial_sum_record(
        idx_df,
        group_by,
        used,
        nil_reasons={'given_up': given_up},
        omission_reasons={
            'missing_area': np.isnan(area),
            'nonpositive_area': ~np.isnan(area),
        },
        entity_prefix='households',
        include_keys=include_keys,
        served_index=res.index,
    )
    farm_level = (
        np.asarray(df.index.get_level_values(plot_level) == T._PLOT_FARM_LEVEL, dtype=bool)
        if plot_level is not None else np.zeros(len(df), dtype=bool))
    both = idx_df[group_by].assign(
        carried=farm_level & used, omitted=~used & ~given_up).groupby(group_by).any()
    rec['households_partial_farm_level_unresolved'] = int((both['carried'] & both['omitted']).sum())
    return res, rec


def audit_gross_crop_revenue(
    crop_production: pd.DataFrame,
    *,
    by: str | None = None,
    value_col: str = 'Value_sold',
    include_keys: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run :func:`transformations.gross_crop_revenue` unchanged and compute its G11 record."""
    res = T.gross_crop_revenue(crop_production, by=by, value_col=value_col)
    df = T._country_index_for_transform(crop_production.copy(), 'crop_production')

    n = len(df)
    vs = _as_f64(df[value_col])
    used = ~np.isnan(vs)

    qs = _as_f64(df['Quantity_sold']) if 'Quantity_sold' in df.columns else np.full(n, np.nan)
    qs_pos = (~np.isnan(qs)) & (qs > 0)
    sold_true = _true_flag_mask(df, 'Sold')
    sold_false = _false_flag_mask(df, 'Sold')
    unit_sold_present = (
        df['Unit_sold'].notna().to_numpy(dtype=bool)
        if 'Unit_sold' in df.columns else np.zeros(n, dtype=bool)
    )

    # Distinguishing genuinely unsold lines (`nil: not_sold`) from sales lacking Value_sold:
    # - Positive Quantity_sold without Value_sold -> `missing_sale_value_qty_pos`
    # - Indicated sale (`Sold == True` or non-NA `Unit_sold` when not `Sold == False`
    #   and not `Quantity_sold == 0`) without Value_sold -> `missing_sale_value_indicated`
    # - Everything else without Value_sold (`Sold == False`, `Quantity_sold == 0`,
    #   or all sale fields NA) -> `nil: not_sold`.
    qs_zero = (~np.isnan(qs)) & (qs == 0)
    indicated_sale = (~qs_pos) & (~sold_false) & (~qs_zero) & (sold_true | unit_sold_present)
    not_sold = (~qs_pos) & (~indicated_sale)

    names = list(df.index.names or [])
    group_by = [lvl for lvl in ['country', 't', 'i'] if lvl in names]
    crop_level = None
    if by is not None:
        crop_level = T._resolve_crop_level(names)
        if crop_level is not None:
            group_by = group_by + [crop_level]

    idx_df = _index_frame_with_levels(df, group_by)
    rec = partial_sum_record(
        idx_df,
        group_by,
        used,
        nil_reasons={'not_sold': not_sold},
        omission_reasons={
            'missing_sale_value_qty_pos': qs_pos,
            'missing_sale_value_indicated': indicated_sale,
        },
        entity_prefix='groups',
        include_keys=include_keys,
        served_index=res.index,
    )
    return res, rec


def audit_tlu(
    livestock: pd.DataFrame,
    *,
    tlu_factors: Mapping[str, float] | None = None,
    head_col: str = 'HeadCount',
    reason_order: str = 'headcount_first',
    include_keys: bool = True,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Run :func:`transformations.tlu` unchanged and compute its G11 record.

    Parameters
    ----------
    reason_order : {'headcount_first', 'factor_first'}, default 'headcount_first'
        Controls priority when a row lacks BOTH ``HeadCount`` and a species TLU
        factor (e.g. 3 ``Guinea Fowl`` rows in Guinea-Bissau 2018-19).
        ``'headcount_first'`` (recommended) makes ``lines_omitted['no_tlu_factor']``
        equal ``tlu_species_coverage``'s positive (+ negative) unsupported rows
        1-to-1; ``'factor_first'`` mirrors ``nitrogen_kg``'s share-first order.
    """
    if reason_order not in {'headcount_first', 'factor_first'}:
        raise ValueError(f"reason_order must be 'headcount_first' or 'factor_first', got {reason_order!r}")

    res = T.tlu(livestock, tlu_factors=tlu_factors, head_col=head_col)
    factors = T._TLU_FACTORS if tlu_factors is None else tlu_factors

    head_series = pd.to_numeric(livestock[head_col], errors='coerce')
    df = T._country_index_for_transform(livestock, 'tlu')
    head = head_series.to_numpy(dtype=float, na_value=np.nan)

    if 'animal' in (df.index.names or []):
        labels = df.index.get_level_values('animal').astype(str)
    elif 'animal' in df.columns:
        labels = df['animal'].astype(str)
    else:
        raise ValueError("livestock must have an 'animal' level or column")
    weight = pd.Series(labels.str.lower(), index=df.index).map(factors).to_numpy(dtype=float)

    used = (~np.isnan(head)) & (~np.isnan(weight))
    not_owned = _false_flag_mask(df, 'RaisedOrOwned')
    zero_head = (~np.isnan(head)) & (head == 0)

    if reason_order == 'headcount_first':
        omission_reasons = {
            'missing_headcount': np.isnan(head),
            'no_tlu_factor': np.isnan(weight),
        }
    else:
        omission_reasons = {
            'no_tlu_factor': np.isnan(weight),
            'missing_headcount': np.isnan(head),
        }

    group_by = [n for n in ['country', 't', 'i'] if n in (df.index.names or [])]
    idx_df = _index_frame_with_levels(df, group_by)
    rec = partial_sum_record(
        idx_df,
        group_by,
        used,
        nil_reasons={'not_owned': not_owned, 'zero_headcount': zero_head},
        omission_reasons=omission_reasons,
        entity_prefix='households',
        include_keys=include_keys,
        served_index=res.index,
    )
    return res, rec


# ---------------------------------------------------------------------------
# Which build closures reach the target reductions
# ---------------------------------------------------------------------------

TARGET_REDUCTION_QUALNAMES: tuple[str, ...] = (
    'lsms_library.transformations.harvest_kg',
    'lsms_library.transformations.yield_kg',
    'lsms_library.transformations.fertilizer_rate',
    'lsms_library.transformations.total_labor_days',
    'lsms_library.transformations._labor_days_by_source',
    'lsms_library.transformations.farm_size',
    'lsms_library.transformations.gross_crop_revenue',
    'lsms_library.transformations.tlu',
    'lsms_library.transformations._partial_plot_record',
    'lsms_library.transformations.nitrogen_kg',
    'lsms_library.transformations.seed_kg',
)

SHARED_HELPER_QUALNAMES: tuple[str, ...] = (
    'lsms_library.transformations.harvest_kg_factors',
    'lsms_library.transformations.food_quantities_from_acquired',
    'lsms_library.transformations._level_or_column',
    'lsms_library.transformations._as_float',
    'lsms_library.transformations._unit_sentinel_mask',
    'lsms_library.transformations._is_currency_denominated',
    'lsms_library.transformations._resolve_plot_level',
    'lsms_library.transformations._resolve_crop_level',
    'lsms_library.transformations._json_key',
)


def probe_cache_hash_blast_radius() -> dict[str, Any]:
    """Audit ``_BUILD_TRANSFORMS`` and ``framework_imports_fingerprint`` closures.

    Reports, for all registered countries, which ``_BUILD_TRANSFORMS`` entries and
    which countries' script imports reach this module, the 7 reductions, or the
    helpers they share.  Static reachability on one tree: no hash is computed.
    ``total_country_table_hashes`` and ``total_wave_input_hashes`` count declared
    scheme entries.
    """
    import lsms_library as ll

    bt_transformations_hits: dict[str, list[str]] = {}
    bt_audit_module_hits: list[str] = []
    bt_entry_count = 0
    for name, (fn, _tables) in _br._BUILD_TRANSFORMS.items():
        parts = _br._closure_parts(fn, set())
        assert len(parts) > 0, f"Empty closure for _BUILD_TRANSFORMS[{name!r}]"
        bt_entry_count += 1
        syms = [p.split('=', 1)[0] for p in parts]
        t_hits = [s for s in syms if s.startswith('lsms_library.transformations.')]
        if t_hits:
            bt_transformations_hits[name] = sorted(set(t_hits))
        if any('_partial_sum_disclosure_audit' in s for s in syms):
            bt_audit_module_hits.append(name)

    cr = countries_root()
    countries = sorted(ll.countries())
    total_table_hashes = 0
    total_wave_hashes = 0
    trans_by_country: dict[str, list[str]] = {}
    audit_module_in_countries: list[str] = []

    for cname in countries:
        c = ll.Country(cname)
        total_table_hashes += len(c.data_scheme)
        for wname in c.waves:
            total_wave_hashes += len(c[wname].data_scheme)
        py_files = tuple(str(p) for p in sorted((cr / cname).rglob('*.py')))
        seen: set[str] = set()
        parts: list[str] = []
        for path in py_files:
            try:
                with open(path, encoding='utf-8') as fh:
                    tree = ast.parse(fh.read())
            except (OSError, SyntaxError, UnicodeDecodeError, ValueError):
                continue
            targets: list[tuple[str, str]] = []
            aliases: dict[str, str] = {}
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and (node.module or '').startswith('lsms_library'):
                    for alias in node.names:
                        targets.append((node.module, alias.name))
                elif isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.startswith('lsms_library'):
                            aliases[alias.asname or alias.name] = alias.name
            if aliases:
                for node in ast.walk(tree):
                    if (
                        isinstance(node, ast.Attribute)
                        and isinstance(node.value, ast.Name)
                        and node.value.id in aliases
                    ):
                        targets.append((aliases[node.value.id], node.attr))
            for modname, attr in sorted(set(targets)):
                try:
                    obj = getattr(importlib.import_module(modname), attr, None)
                except Exception:
                    obj = None
                if _br._is_build_callable(obj):
                    parts += _br._closure_parts(obj, seen)
        syms = sorted({p.split('=', 1)[0] for p in parts})
        t_syms = [s for s in syms if s.startswith('lsms_library.transformations.')]
        if t_syms:
            trans_by_country[cname] = t_syms
        if any('_partial_sum_disclosure_audit' in s for s in syms):
            audit_module_in_countries.append(cname)

    target_owners = {
        sym: sorted(c for c, v in trans_by_country.items() if sym in v)
        for sym in TARGET_REDUCTION_QUALNAMES
    }
    helper_owners = {
        sym: sorted(c for c, v in trans_by_country.items() if sym in v)
        for sym in SHARED_HELPER_QUALNAMES
    }

    return {
        'registered_countries': len(countries),
        'total_country_table_hashes': total_table_hashes,
        'total_wave_input_hashes': total_wave_hashes,
        'build_transforms_entries': bt_entry_count,
        'build_transforms_transformations_hits': bt_transformations_hits,
        'build_transforms_audit_module_hits': bt_audit_module_hits,
        'framework_imports_audit_module_countries': audit_module_in_countries,
        'countries_with_any_transformations_closure': sorted(trans_by_country),
        'distinct_transformations_symbols_in_closures': len({s for v in trans_by_country.values() for s in v}),
        'target_reduction_closure_owners': target_owners,
        'shared_helper_closure_owners': helper_owners,
        'zero_blast_radius_for_all_7_targets': all(not owners for owners in target_owners.values()) and not bt_transformations_hits,
    }


# ---------------------------------------------------------------------------
# Counts from the Country tables
# ---------------------------------------------------------------------------

def run_country_sizing_audit(
    countries: Sequence[str] = ('Senegal', 'Guinea-Bissau'),
) -> dict[str, dict[str, Any]]:
    """Run the reduction auditors on *countries* and return counts by wave.

    ``fertilizer_rate`` has ``served_rows`` None where the rate is unavailable.
    """
    import lsms_library as ll

    results: dict[str, dict[str, Any]] = {}
    for cname in countries:
        c = ll.Country(cname)
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            cp = c.crop_production()
            pf = c.plot_features()
            pi = c.plot_inputs()
            pl = c.plot_labor()
            lv = c.livestock()

            hk_df, hk_rec = audit_harvest_kg(cp, include_keys=False)
            yk_parcel_df, yk_parcel_rec = audit_yield_kg(cp, pf, on='parcel', include_keys=False)
            yk_plot_df, yk_plot_rec = audit_yield_kg(cp, pf, on='plot', include_keys=False)
            fr_df, fr_rec = audit_fertilizer_rate(pi, pf, include_keys=False)
            tld_df, tld_rec = audit_total_labor_days(pl, include_keys=False)
            fs_df, fs_rec = audit_farm_size(pf, include_keys=False)
            gcr_hh_df, gcr_hh_rec = audit_gross_crop_revenue(cp, by=None, include_keys=False)
            gcr_crop_df, gcr_crop_rec = audit_gross_crop_revenue(cp, by='j', include_keys=False)
            tlu_hf_df, tlu_hf_rec = audit_tlu(lv, reason_order='headcount_first', include_keys=False)
            _, tlu_ff_rec = audit_tlu(lv, reason_order='factor_first', include_keys=False)

        for rec in (hk_rec, yk_parcel_rec, yk_plot_rec, tld_rec, fs_rec, gcr_hh_rec,
                    gcr_crop_rec, tlu_hf_rec, tlu_ff_rec):
            if not verify_partition_invariant(rec):
                raise AssertionError(f"{cname}: a record on {rec['levels']} does not reconcile")

        results[cname] = {
            'harvest_kg': {
                'served_rows': len(hk_df),
                'record': anonymize_partial_sum_record(hk_rec),
            },
            'yield_kg_parcel': {
                'served_rows': len(yk_parcel_df),
                'record': anonymize_partial_sum_record(yk_parcel_rec),
            },
            'yield_kg_plot': {
                'served_rows': len(yk_plot_df),
                'record': anonymize_partial_sum_record(yk_plot_rec),
            },
            'fertilizer_rate': {
                'status': fr_rec['status'],
                'served_rows': None if fr_df is None else len(fr_df),
                'currently_dropped_by_fertilizer_rate': fr_rec['currently_dropped_by_fertilizer_rate'],
                'numerator_nitrogen_partial_plots': anonymize_partial_sum_record(
                    fr_rec['numerator_nitrogen_partial_plots']
                ),
                'fertilizer_partial_plots': (
                    None if fr_rec['fertilizer_partial_plots'] is None
                    else anonymize_partial_sum_record(fr_rec['fertilizer_partial_plots'])
                ),
            },
            'total_labor_days': {
                'served_rows': len(tld_df),
                'record': anonymize_partial_sum_record(tld_rec),
            },
            'farm_size': {
                'served_rows': len(fs_df),
                'record': anonymize_partial_sum_record(fs_rec),
            },
            'gross_crop_revenue_hh': {
                'served_rows': len(gcr_hh_df),
                'record': anonymize_partial_sum_record(gcr_hh_rec),
            },
            'gross_crop_revenue_by_j': {
                'served_rows': len(gcr_crop_df),
                'record': anonymize_partial_sum_record(gcr_crop_rec),
            },
            'tlu_headcount_first': {
                'served_rows': len(tlu_hf_df),
                'record': anonymize_partial_sum_record(tlu_hf_rec),
            },
            'tlu_factor_first': {
                'served_rows': len(tlu_hf_df),
                'record': anonymize_partial_sum_record(tlu_ff_rec),
            },
        }
    return results

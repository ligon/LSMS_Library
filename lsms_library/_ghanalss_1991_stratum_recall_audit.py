"""GH #1083 pre-ruling diagnostic and period= conversion simulation for
GhanaLSS 1991-92 (GLSS3) stratum-varying food recall windows.

Read-only, opt-in audit module.  Unimported by ``Country``, ``Wave``,
``Feature``, ``recall``, ``transformations``, or any ``GhanaLSS`` builder so
zero cache hashes move prior to maintainer ruling.

Empirical scope (GhanaLSS 1991-92 / GLSS3):
  1. Stratum & cover-page coverage across ``S0A.DTA``, ``S0B.DTA``,
     ``S9B.DTA``, ``S8H.DTA``, ``POV_GH.DTA``, and ``sample(waves=['1991-92'])``.
  2. Measured ``S0B.DTA`` visit counts, step-by-step gaps, and elapsed spans
     (``visit_last - visit_1``) vs the nominal protocol (urban 11 visits /
     10 asks x 3 d = 30 d; rural 8 visits / 7 asks x 2 d = 14 d).
  3. Visit-slot audit on ``S9B.DTA`` (``s9bq1..s9bq10`` = visits 2..11) and
     ``S8H.DTA`` (``s8hq3..s8hq12`` = visits 2..11), including the 11 clusters
     (110 households) coded ``loc2 = 1`` ("Urban") in ``POV_GH.DTA`` that were
     fielded on the 8-visit / 14-day rural schedule.
  4. Annualization benchmark against ``EXP10.DTA`` (purchased food),
     ``EXP7.DTA`` (own-produced food), and ``POV_GH.DTA`` (``expfoodc``,
     ``impfoodc``), verifying GSS's exact fixed nominal factors (``365/27``
     urban 11-visit vs ``365/12`` rural 8-visit on ``q2..q10``; constant
     ``expfoodc / sum(EXP10)`` ratios ``0.94442886`` vs ``0.91781230``) and
     ruling out household-actual elapsed-day scaling.
  5. End-to-end ``period=`` conversion simulation (``day``, ``week``,
     ``month``, ``year``) carrying per-row ``RecallDays`` through the ``visit``
     collapse in ``food_expenditures`` and ``food_quantities`` under both
     Rule A (``sample.Rural`` / ``POV_GH.loc2``) and Rule B (GSS field-protocol
     cluster schedule), plus a framework design-options matrix for maintainer
     ruling.

All outputs are aggregate counts, quantiles, and cluster-level summaries; no
real household identifiers are returned or embedded.
"""
from __future__ import annotations

from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from lsms_library import transformations as T
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.recall import (
    PERIOD_ATTRS_KEY,
    PERIOD_TABLES,
    period_days,
    period_refusal,
    to_period,
)

WAVE: str = '1991-92'
COUNTRY: str = 'GhanaLSS'

#: Nominal GLSS3 food-recall protocol (G3Intman.pdf §1.9, pp. 7, 42-43).
URBAN_RECALL_DAYS: float = 3.0
URBAN_N_ASKS: int = 10
URBAN_PROTOCOL_DAYS: float = URBAN_RECALL_DAYS * URBAN_N_ASKS   # 30.0 d (11 visits)

RURAL_RECALL_DAYS: float = 2.0
RURAL_N_ASKS: int = 7
RURAL_PROTOCOL_DAYS: float = RURAL_RECALL_DAYS * RURAL_N_ASKS   # 14.0 d (8 visits)

#: Unadjusted urban / rural exposure ratio when visits are summed raw.
EXPOSURE_DISTORTION_RATIO: float = URBAN_PROTOCOL_DAYS / RURAL_PROTOCOL_DAYS  # 30/14

#: Exact GSS EXP10.DTA annualization factors on q2..q10 (dropping first ask q1).
GSS_EXP10_URBAN_FACTOR: float = 365.0 / 27.0
GSS_EXP10_RURAL_FACTOR: float = 365.0 / 12.0

#: Exact GSS EXP7.DTA per-month annualization factors on s8hq4..s8hq12 * s8hq14.
GSS_EXP7_URBAN_MONTH_FACTOR: float = (365.0 / 27.0) / 12.0
GSS_EXP7_RURAL_MONTH_FACTOR: float = (365.0 / 12.0) / 12.0

#: Exact constant ratios POV_GH.expfoodc / sum(EXP10.foodexp) by field schedule.
GSS_EXPFOODC_URBAN_ADJ: float = 0.94442886
GSS_EXPFOODC_RURAL_ADJ: float = 0.91781230

#: Stata large-float missing-value sentinel threshold used in GLSS3 DTA files.
SENTINEL_THRESHOLD: float = 1e90


# ---------------------------------------------------------------------------
# Household-ID & date parsing helpers (sanctioned, pure)
# ---------------------------------------------------------------------------

def make_hhid(df: pd.DataFrame) -> pd.Series:
    """Build canonical GLSS3 household id ``clust + zero-padded nh``."""
    return pd.Series(
        [format_id(c) + format_id(h, zeropadding=2)
         for c, h in zip(df['clust'], df['nh'])],
        index=df.index,
        dtype='string',
    )


def _clean_numeric(series: pd.Series) -> pd.Series:
    """Coerce to numeric and null out GLSS3 large-float (>1e90) sentinels."""
    vals = pd.to_numeric(series, errors='coerce')
    return vals.where(vals < SENTINEL_THRESHOLD, np.nan)


def parse_glss3_date_triplet(
    df: pd.DataFrame, dcol: str, mcol: str, ycol: str
) -> pd.Series:
    """Parse GLSS3 ``(day, month, 2-digit year)`` columns into timestamps."""
    d = pd.to_numeric(df[dcol], errors='coerce')
    m = pd.to_numeric(df[mcol], errors='coerce')
    y = pd.to_numeric(df[ycol], errors='coerce')
    ok = d.between(1, 31) & m.between(1, 12) & y.between(85, 99)
    y4 = y.where(~ok, y + 1900)
    return pd.to_datetime(
        pd.DataFrame({
            'year': y4.where(ok),
            'month': m.where(ok),
            'day': d.where(ok),
        }),
        errors='coerce',
    )


# ---------------------------------------------------------------------------
# Per-row RecallDays stamping, visit-collapse propagation & period= simulation
# ---------------------------------------------------------------------------

def stamp_recall_days(
    food_acquired: pd.DataFrame,
    exposure_by_hh: Mapping[Any, float],
    *,
    column: str = 'RecallDays',
    require_complete: bool = True,
) -> pd.DataFrame:
    """Attach per-row ``RecallDays`` onto a ``food_acquired``-shaped frame.

    ``exposure_by_hh`` maps household id ``i`` (as ``str``) to declared total
    exposure in days (e.g. ``30.0`` urban, ``14.0`` rural).  Does not mutate
    the input frame.
    """
    if 'i' not in (food_acquired.index.names or ()):
        raise ValueError(
            "food_acquired must carry an 'i' index level to stamp RecallDays; "
            f"got index levels {list(food_acquired.index.names)}"
        )
    out = food_acquired.copy()
    norm_map = {str(k): float(v) for k, v in exposure_by_hh.items()}
    hh = out.index.get_level_values('i').astype('string')
    stamped = hh.map(norm_map).to_numpy(dtype=float)
    if require_complete and np.isnan(stamped).any():
        n_miss = int(np.isnan(stamped).sum())
        n_hh_miss = int(pd.Index(hh[np.isnan(stamped)]).nunique())
        raise ValueError(
            f"RecallDays stamping missing exposure for {n_hh_miss} household(s) "
            f"({n_miss} row(s))."
        )
    out[column] = stamped
    out.attrs = dict(food_acquired.attrs)
    return out


def validate_single_valued_recall_days(
    df: pd.DataFrame,
    *,
    column: str = 'RecallDays',
) -> pd.Series:
    """Verify ``column`` is finite, strictly positive, and unique per ``(t, i)``.

    Returns a Series indexed by ``(t, i)`` (or ``i`` when ``t`` is absent)
    holding each household's unique declared exposure in days.  Raises
    ``ValueError`` loudly if any row has null/non-positive exposure or if any
    household carries conflicting exposure values across visits/items/sources.
    """
    if column not in df.columns:
        raise ValueError(f"Missing required exposure column {column!r}")
    idx_names = list(df.index.names or ())
    key_levels = [lvl for lvl in ('t', 'i') if lvl in idx_names]
    if 'i' not in key_levels:
        raise ValueError(
            f"Frame must carry an 'i' index level to validate {column!r}; "
            f"got {idx_names}"
        )

    vals = pd.to_numeric(df[column], errors='coerce')
    bad_mask = (~np.isfinite(vals)) | (vals <= 0)
    if bad_mask.any():
        raise ValueError(
            f"{column!r} has {int(bad_mask.sum())} null, non-finite, or "
            "non-positive value(s); every row must carry a positive exposure."
        )

    frame = pd.DataFrame({
        lvl: df.index.get_level_values(lvl).astype('string')
        for lvl in key_levels
    })
    frame[column] = vals.to_numpy(dtype=float)
    grouped = frame.groupby(key_levels, sort=False, observed=True)[column]
    nuniq = grouped.nunique(dropna=False)
    conflicts = nuniq[nuniq > 1]
    if not conflicts.empty:
        raise ValueError(
            f"Conflicting {column!r} values within {len(conflicts)} "
            f"household(s) across {key_levels}; per-household exposure must "
            "be single-valued before collapsing visits."
        )
    return grouped.first()


def collapse_visit_with_recall_days(
    food_acquired: pd.DataFrame,
    *,
    target: str = 'food_expenditures',
    basis: str = 'purchased',
    units: str = 'units',
    recall_col: str = 'RecallDays',
    unit_kg: Any = None,
    no_kg: Any = None,
) -> pd.DataFrame:
    """Derive ``food_expenditures`` or ``food_quantities`` while carrying
    validated per-household ``RecallDays`` across the ``visit`` collapse.

    Reuses ``transformations.food_expenditures_from_acquired`` /
    ``food_quantities_from_acquired`` directly (ledger §5).
    """
    if target not in PERIOD_TABLES:
        raise TypeError(period_refusal(target))
    hh_exposure = validate_single_valued_recall_days(
        food_acquired, column=recall_col
    )

    fa_core = food_acquired.drop(columns=[recall_col])
    fa_core.attrs = dict(food_acquired.attrs)
    if target == 'food_expenditures':
        derived = T.food_expenditures_from_acquired(fa_core, basis=basis)
    else:
        derived = T.food_quantities_from_acquired(
            fa_core, units=units, unit_kg=unit_kg, no_kg=no_kg
        )

    key_levels = list(hh_exposure.index.names)
    if len(key_levels) == 1:
        lookup_keys = derived.index.get_level_values(key_levels[0]).astype('string')
        mapped = lookup_keys.map(hh_exposure).to_numpy(dtype=float)
    else:
        key_index = pd.MultiIndex.from_arrays(
            [derived.index.get_level_values(lvl).astype('string')
             for lvl in key_levels],
            names=key_levels,
        )
        mapped = hh_exposure.reindex(key_index).to_numpy(dtype=float)
    if np.isnan(mapped).any():
        raise ValueError(
            f"Internal alignment error: {int(np.isnan(mapped).sum())} derived "
            f"row(s) lost their {recall_col!r} exposure during collapse."
        )
    out = derived.copy()
    out[recall_col] = mapped
    out.attrs = dict(derived.attrs)
    return out


def rescale_row_recall_to_period(
    df: pd.DataFrame,
    period: str,
    *,
    table: str = 'food_expenditures',
    recall_col: str = 'RecallDays',
    country: str = COUNTRY,
    drop_recall_col: bool = False,
) -> pd.DataFrame:
    """Prototype row-level ``period=`` rescaling using a ``RecallDays`` column.

    Mirrors :func:`lsms_library.recall.to_period` for waves with
    ``within_wave_variation='stratum'``:
      * validates ``period`` via :func:`lsms_library.recall.period_days`;
      * refuses non-flow tables (e.g. ``food_prices``, ``food_acquired``) via
        :func:`lsms_library.recall.period_refusal`;
      * validates finite, positive, single-valued ``RecallDays`` per ``(t, i)``;
      * scales the table's flow column by ``target_days / RecallDays``;
      * writes a plain JSON-serializable ``attrs['period'][country]`` record.
    """
    target_days = period_days(period)
    if table not in PERIOD_TABLES:
        raise TypeError(period_refusal(table))
    cols = [c for c in PERIOD_TABLES[table] if c in df.columns]
    if not cols:
        raise ValueError(
            f"{country}: {table}(period={period!r}) found none of the flow "
            f"columns {list(PERIOD_TABLES[table])} to rescale; got "
            f"{list(df.columns)}"
        )
    validate_single_valued_recall_days(df, column=recall_col)

    col = cols[0]
    exposures = pd.to_numeric(df[recall_col], errors='coerce').to_numpy(dtype=float)
    factors = target_days / exposures

    out = df.copy()
    out[col] = out[col].to_numpy(dtype=float) * factors
    if drop_recall_col:
        out = out.drop(columns=[recall_col])
    out.attrs = dict(df.attrs)

    # Summarize per wave x exposure value into plain JSON-serializable dicts.
    idx_names = list(df.index.names or ())
    if 't' in idx_names:
        waves = df.index.get_level_values('t').astype('string')
    else:
        waves = pd.Index([WAVE] * len(df), dtype='string')
    hh = df.index.get_level_values('i').astype('string')
    summary_df = pd.DataFrame({
        't': waves,
        'i': hh,
        'exposure_days': exposures,
    })
    wave_meta: dict[str, Any] = {}
    for w, wg in summary_df.groupby('t', sort=True):
        exp_entries: dict[str, dict[str, Any]] = {}
        for exp_val, eg in wg.groupby('exposure_days', sort=True):
            key = f'{float(exp_val):g}d'
            exp_entries[key] = {
                'exposure_days': float(exp_val),
                'factor': float(target_days / float(exp_val)),
                'rows': int(len(eg)),
                'households': int(eg['i'].nunique()),
            }
        wave_meta[str(w)] = {
            'mode': 'per_row_recall_days',
            'recall_column': recall_col,
            'exposures': exp_entries,
        }

    existing = out.attrs.get(PERIOD_ATTRS_KEY)
    merged = dict(existing) if isinstance(existing, dict) else {}
    merged[country] = {
        'period': period,
        'period_days': float(target_days),
        'columns': list(cols),
        'waves': wave_meta,
    }
    out.attrs[PERIOD_ATTRS_KEY] = merged
    return out


# ---------------------------------------------------------------------------
# Pure diagnostic functions (exercised on both synthetic & held 1991-92 data)
# ---------------------------------------------------------------------------

def audit_stratum_coverage(
    s0a: pd.DataFrame,
    s0b: pd.DataFrame,
    s9b: pd.DataFrame,
    s8h: pd.DataFrame,
    pov: pd.DataFrame,
    sample_df: pd.DataFrame | None = None,
) -> dict[str, Any]:
    """Verify household/cluster coverage and stratum coding across GLSS3 files."""
    frames = {
        'S0A': s0a,
        'S0B': s0b,
        'S9B': s9b,
        'S8H': s8h,
        'POV_GH': pov,
    }
    hh_sets: dict[str, set[str]] = {}
    file_counts: dict[str, dict[str, int]] = {}
    for name, df in frames.items():
        ids = make_hhid(df)
        hh_sets[name] = set(ids.astype(str))
        file_counts[name] = {
            'rows': int(len(df)),
            'households': int(ids.nunique()),
            'clusters': int(df['clust'].nunique()),
        }

    pov_ids = make_hhid(pov)
    pov_work = pd.DataFrame({
        'i': pov_ids.astype(str),
        'clust': pov['clust'],
        'loc2': pd.to_numeric(pov['loc2'], errors='coerce'),
    })
    hh_stratum_nuniq = pov_work.groupby('i')['loc2'].nunique(dropna=False)
    clust_stratum_nuniq = pov_work.groupby('clust')['loc2'].nunique(dropna=False)
    pov_clust_map = pov_work.groupby('clust')['loc2'].first().to_dict()

    loc2_counts = {
        'Urban': int((pov_work['loc2'] == 1.0).sum()),
        'Rural': int((pov_work['loc2'] == 2.0).sum()),
        'Null': int(pov_work['loc2'].isna().sum()),
    }

    non_pov_ids = hh_sets['S0A'] - hh_sets['POV_GH']
    s0a_ids = make_hhid(s0a).astype(str)
    s0a_non_pov = s0a.loc[s0a_ids.isin(non_pov_ids)].copy()
    non_pov_clust_loc = s0a_non_pov['clust'].map(pov_clust_map)

    sample_summary: dict[str, Any] | None = None
    if sample_df is not None:
        smp_ids = set(sample_df.index.get_level_values('i').astype(str))
        rural_vc = sample_df['Rural'].astype('string').value_counts(dropna=False)
        sample_summary = {
            'rows': int(len(sample_df)),
            'households': int(len(smp_ids)),
            'matches_pov_gh_exactly': smp_ids == hh_sets['POV_GH'],
            'rural_counts': {str(k): int(v) for k, v in rural_vc.items()},
        }

    return {
        'file_counts': file_counts,
        'pov_gh_loc2_counts': loc2_counts,
        'pov_gh_mixed_loc2_households': int((hh_stratum_nuniq > 1).sum()),
        'pov_gh_mixed_loc2_clusters': int((clust_stratum_nuniq > 1).sum()),
        's9b_households_missing_pov_gh': int(len(hh_sets['S9B'] - hh_sets['POV_GH'])),
        's8h_households_missing_pov_gh': int(len(hh_sets['S8H'] - hh_sets['POV_GH'])),
        's9b_households_missing_s0a': int(len(hh_sets['S9B'] - hh_sets['S0A'])),
        's8h_households_missing_s0a': int(len(hh_sets['S8H'] - hh_sets['S0A'])),
        'pov_gh_households_missing_s0a': int(len(hh_sets['POV_GH'] - hh_sets['S0A'])),
        'pov_gh_households_missing_s0b': int(len(hh_sets['POV_GH'] - hh_sets['S0B'])),
        's0b_households_missing_pov_gh': int(len(hh_sets['S0B'] - hh_sets['POV_GH'])),
        's0a_missing_pov_gh_total': int(len(non_pov_ids)),
        's0a_missing_pov_gh_in_pov_clusters': int(non_pov_clust_loc.notna().sum()),
        's0a_missing_pov_gh_in_absent_clusters': int(non_pov_clust_loc.isna().sum()),
        's0a_missing_pov_gh_absent_cluster_count': int(
            s0a_non_pov.loc[non_pov_clust_loc.isna(), 'clust'].nunique()
        ),
        's0a_has_locality_column': bool(
            set(s0a.columns) & {'loc2', 'loc3', 'loc5', 'ez', 'urbrur', 'region'}
        ),
        'sample_summary': sample_summary,
    }


def _summarize_span(series: pd.Series, nominal_days: float) -> dict[str, Any]:
    clean = series.dropna()
    if clean.empty:
        return {'n': 0}
    qs = clean.quantile([0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95]).to_dict()
    exact_n = int((clean == nominal_days).sum())
    return {
        'n': int(len(clean)),
        'nominal_days': float(nominal_days),
        'exact_nominal_n': exact_n,
        'exact_nominal_pct': round(100.0 * exact_n / len(clean), 2),
        'mean': round(float(clean.mean()), 3),
        'sd': round(float(clean.std(ddof=1)), 3) if len(clean) > 1 else 0.0,
        'min': float(clean.min()),
        'p05': float(qs[0.05]),
        'p10': float(qs[0.10]),
        'p25': float(qs[0.25]),
        'median': float(qs[0.50]),
        'p75': float(qs[0.75]),
        'p90': float(qs[0.90]),
        'p95': float(qs[0.95]),
        'max': float(clean.max()),
    }


def audit_s0b_visit_schedule(
    s0a: pd.DataFrame,
    s0b: pd.DataFrame,
    pov: pd.DataFrame,
) -> tuple[dict[str, Any], dict[float, bool]]:
    """Audit ``S0B.DTA`` visit counts, step gaps, elapsed spans, and the
    cluster-level 11-visit vs 8-visit field protocol schedule.

    Note: The 2 blank-``S0B`` ``loc2=1`` clusters (20 households) classified
    under ``any_v9_11 == False`` are independently verified as rural-schedule
    clusters by their 10-HH rural workload take (vs 15-HH urban multiples on
    all 89 11-visit clusters) and 20/20 ``POV_GH``/``EXP10`` rural
    annualization concordance.

    Returns ``(summary_dict, cluster_is_11visit_map)``.
    """
    s0b_i = make_hhid(s0b).astype(str)
    pov_i = make_hhid(pov).astype(str)
    s0a_i = make_hhid(s0a).astype(str)

    date_cols = {
        f'v{k}': parse_glss3_date_triplet(s0b, f'vd{k}', f'vm{k}', f'vy{k}')
        for k in range(1, 12)
    }
    vcols = [f'v{k}' for k in range(1, 12)]
    s0b_d = pd.concat(
        [pd.DataFrame({'i': s0b_i, 'clust': s0b['clust']}),
         pd.DataFrame(date_cols, index=s0b.index)],
        axis=1,
    )
    s0b_d['n_valid_visits'] = s0b_d[vcols].notna().sum(axis=1)
    s0b_d['has_v9_11'] = s0b_d[['v9', 'v10', 'v11']].notna().any(axis=1)
    s0b_d['v_first'] = s0b_d[vcols].bfill(axis=1).iloc[:, 0]
    s0b_d['v_last'] = s0b_d[vcols].ffill(axis=1).iloc[:, -1]
    s0b_d['span_days'] = (s0b_d['v_last'] - s0b_d['v_first']).dt.days

    pov_meta = pd.DataFrame({
        'i': pov_i,
        'clust_pov': pov['clust'],
        'loc2': pd.to_numeric(pov['loc2'], errors='coerce'),
    })
    merged = pov_meta.merge(
        s0b_d.drop(columns=['clust']), on='i', how='left'
    )
    merged['stratum'] = merged['loc2'].map({1.0: 'Urban', 2.0: 'Rural'})
    merged['n_valid_visits'] = merged['n_valid_visits'].fillna(0).astype(int)
    merged['has_v9_11'] = merged['has_v9_11'].fillna(False).astype(bool)

    clust_tbl = merged.groupby('clust_pov').agg(
        n_hh=('i', 'size'),
        loc2=('loc2', 'first'),
        any_v9_11=('has_v9_11', 'any'),
        n_v9_11=('has_v9_11', 'sum'),
        n_zero_s0b=('n_valid_visits', lambda x: int((x == 0).sum())),
        n_8v=('n_valid_visits', lambda x: int((x == 8).sum())),
        median_span=('span_days', 'median'),
    )
    cluster_is_11visit: dict[float, bool] = {
        float(cl): bool(flag)
        for cl, flag in clust_tbl['any_v9_11'].items()
    }
    merged['cluster_11visit'] = merged['clust_pov'].map(cluster_is_11visit)

    urb_8v_clust = clust_tbl[(clust_tbl['loc2'] == 1.0) & (~clust_tbl['any_v9_11'])]
    urb_11v_clust = clust_tbl[(clust_tbl['loc2'] == 1.0) & (clust_tbl['any_v9_11'])]
    rur_clust = clust_tbl[clust_tbl['loc2'] == 2.0]

    # Step-by-step median gaps by loc2 stratum
    step_gaps: dict[str, dict[str, dict[str, Any]]] = {}
    for st in ('Urban', 'Rural'):
        g = merged[merged['stratum'] == st]
        step_gaps[st] = {}
        for k in range(2, 12):
            diff = (g[f'v{k}'] - g[f'v{k - 1}']).dt.days.dropna()
            if not diff.empty:
                step_gaps[st][f'{k - 1}->{k}'] = {
                    'n': int(len(diff)),
                    'median_days': float(diff.median()),
                    'mean_days': round(float(diff.mean()), 3),
                }

    # S0A intake date vs S0B v1
    s0a_d1 = pd.DataFrame({
        'i': s0a_i,
        's0a_v1': parse_glss3_date_triplet(s0a, 'dd', 'mm', 'yy'),
    })
    d1_cmp = s0a_d1.merge(s0b_d[['i', 'v1']], on='i', how='inner')
    both_ok = d1_cmp['s0a_v1'].notna() & d1_cmp['v1'].notna()
    d1_diff = (d1_cmp.loc[both_ok, 'v1'] - d1_cmp.loc[both_ok, 's0a_v1']).dt.days

    visit_count_dist: dict[str, dict[int, int]] = {}
    for st in ('Urban', 'Rural'):
        vc = merged.loc[merged['stratum'] == st, 'n_valid_visits'].value_counts().sort_index()
        visit_count_dist[st] = {int(k): int(v) for k, v in vc.items()}

    summary = {
        'clusters_by_stratum_and_schedule': {
            'urban_11visit_clusters': int(len(urb_11v_clust)),
            'urban_11visit_households': int(urb_11v_clust['n_hh'].sum()),
            'urban_8visit_anomaly_clusters': int(len(urb_8v_clust)),
            'urban_8visit_anomaly_households': int(urb_8v_clust['n_hh'].sum()),
            'urban_8visit_anomaly_all_take_10': bool(
                (urb_8v_clust['n_hh'] == 10).all()
            ) if len(urb_8v_clust) else True,
            'urban_8visit_anomaly_with_s0b_dates_clusters': int(
                (urb_8v_clust['n_8v'] > 0).sum()
            ),
            'urban_8visit_anomaly_blank_s0b_clusters': int(
                (urb_8v_clust['n_zero_s0b'] == urb_8v_clust['n_hh']).sum()
            ),
            'rural_clusters': int(len(rur_clust)),
            'rural_households': int(rur_clust['n_hh'].sum()),
            'rural_clusters_with_any_v9_11': int(rur_clust['any_v9_11'].sum()),
        },
        'rural_households_with_s0b_v9_11': int(
            merged.loc[merged['stratum'] == 'Rural', 'has_v9_11'].sum()
        ),
        'urban_households_stopping_at_le_8_visits_nonzero': int(
            ((merged['stratum'] == 'Urban')
             & (~merged['has_v9_11'])
             & (merged['n_valid_visits'] > 0)).sum()
        ),
        'urban_households_with_exact_8_visits': int(
            ((merged['stratum'] == 'Urban') & (merged['n_valid_visits'] == 8)).sum()
        ),
        's0b_zero_valid_dates': {
            'Urban': int(((merged['stratum'] == 'Urban') & (merged['n_valid_visits'] == 0)).sum()),
            'Rural': int(((merged['stratum'] == 'Rural') & (merged['n_valid_visits'] == 0)).sum()),
        },
        'visit_count_distribution': visit_count_dist,
        'elapsed_span': {
            'Urban_all': _summarize_span(
                merged.loc[merged['stratum'] == 'Urban', 'span_days'],
                URBAN_PROTOCOL_DAYS,
            ),
            'Urban_11visit_clusters': _summarize_span(
                merged.loc[(merged['stratum'] == 'Urban') & (merged['cluster_11visit']), 'span_days'],
                URBAN_PROTOCOL_DAYS,
            ),
            'Urban_8visit_anomaly_clusters': _summarize_span(
                merged.loc[(merged['stratum'] == 'Urban') & (~merged['cluster_11visit']), 'span_days'],
                RURAL_PROTOCOL_DAYS,
            ),
            'Rural_all': _summarize_span(
                merged.loc[merged['stratum'] == 'Rural', 'span_days'],
                RURAL_PROTOCOL_DAYS,
            ),
        },
        'step_gaps': step_gaps,
        's0a_vs_s0b_v1': {
            'both_valid': int(both_ok.sum()),
            'exact_match': int((d1_diff == 0).sum()),
            'diff_nonzero': int((d1_diff != 0).sum()),
        },
    }
    return summary, cluster_is_11visit


def audit_visit_slots(
    s9b: pd.DataFrame,
    s8h: pd.DataFrame,
    pov: pd.DataFrame,
    cluster_is_11visit: Mapping[float, bool],
) -> dict[str, Any]:
    """Audit ``S9B`` (``s9bq1..s9bq10``) and ``S8H`` (``s8hq3..s8hq12``) visit
    slot occupancy by ``loc2`` stratum and field-protocol cluster schedule.
    """
    pov_map = pd.DataFrame({
        'i': make_hhid(pov).astype(str),
        'loc2': pd.to_numeric(pov['loc2'], errors='coerce'),
        'cluster_11visit': pov['clust'].astype(float).map(cluster_is_11visit).fillna(False),
    })

    def _assign_group(df: pd.DataFrame) -> pd.Series:
        return pd.Series(
            np.where(
                df['loc2'] == 2.0,
                'Rural',
                np.where(df['cluster_11visit'], 'Urban_11visit', 'Urban_8visit_anomaly'),
            ),
            index=df.index,
        )

    # S9B: s9bq1..s9bq10 correspond to visits 2..11 (q8..q10 = visits 9..11)
    s9b_w = pd.DataFrame({'i': make_hhid(s9b).astype(str)}, index=s9b.index)
    for k in range(1, 11):
        s9b_w[f's9bq{k}'] = _clean_numeric(s9b[f's9bq{k}'])
    s9b_w = s9b_w.merge(pov_map, on='i', how='left')
    s9b_w['group'] = _assign_group(s9b_w)

    s9b_out: dict[str, Any] = {}
    for label, mask in (
        ('Urban_all', s9b_w['loc2'] == 1.0),
        ('Urban_11visit', s9b_w['group'] == 'Urban_11visit'),
        ('Urban_8visit_anomaly', s9b_w['group'] == 'Urban_8visit_anomaly'),
        ('Rural', s9b_w['loc2'] == 2.0),
    ):
        sub = s9b_w.loc[mask]
        pos_q8_10 = (sub['s9bq8'] > 0) | (sub['s9bq9'] > 0) | (sub['s9bq10'] > 0)
        total_exp = float(sub[[f's9bq{k}' for k in range(1, 11)]].fillna(0.0).sum().sum())
        late_exp = float(sub[['s9bq8', 's9bq9', 's9bq10']].fillna(0.0).sum().sum())
        s9b_out[label] = {
            'rows': int(len(sub)),
            'households': int(sub['i'].nunique()),
            'positive_rows_by_q': {
                f's9bq{k}': int((sub[f's9bq{k}'] > 0).sum()) for k in range(1, 11)
            },
            'positive_hh_by_q': {
                f's9bq{k}': int(sub.loc[sub[f's9bq{k}'] > 0, 'i'].nunique())
                for k in range(1, 11)
            },
            'q8_to_q10_positive_rows': int(pos_q8_10.sum()),
            'q8_to_q10_positive_households': int(sub.loc[pos_q8_10, 'i'].nunique()),
            'q8_to_q10_share_of_expenditure_pct': round(
                100.0 * late_exp / total_exp, 6
            ) if total_exp > 0 else 0.0,
        }

    # S8H: s8hq3..s8hq12 correspond to visits 2..11 (q10..q12 = visits 9..11)
    s8h_w = pd.DataFrame({'i': make_hhid(s8h).astype(str)}, index=s8h.index)
    for k in range(3, 13):
        s8h_w[f's8hq{k}'] = _clean_numeric(s8h[f's8hq{k}'])
    s8h_w = s8h_w.merge(pov_map, on='i', how='left')
    s8h_w['group'] = _assign_group(s8h_w)

    s8h_out: dict[str, Any] = {}
    for label, mask in (
        ('Urban_all', s8h_w['loc2'] == 1.0),
        ('Urban_11visit', s8h_w['group'] == 'Urban_11visit'),
        ('Urban_8visit_anomaly', s8h_w['group'] == 'Urban_8visit_anomaly'),
        ('Rural', s8h_w['loc2'] == 2.0),
    ):
        sub = s8h_w.loc[mask]
        pos_v9_11 = (sub['s8hq10'] > 0) | (sub['s8hq11'] > 0) | (sub['s8hq12'] > 0)
        s8h_out[label] = {
            'rows': int(len(sub)),
            'households': int(sub['i'].nunique()),
            'positive_rows_by_q': {
                f's8hq{k}': int((sub[f's8hq{k}'] > 0).sum()) for k in range(3, 13)
            },
            'positive_hh_by_q': {
                f's8hq{k}': int(sub.loc[sub[f's8hq{k}'] > 0, 'i'].nunique())
                for k in range(3, 13)
            },
            'v9_to_v11_positive_rows': int(pos_v9_11.sum()),
            'v9_to_v11_positive_households': int(sub.loc[pos_v9_11, 'i'].nunique()),
        }

    return {'S9B': s9b_out, 'S8H': s8h_out}


def audit_pov_gh_annualization(
    s9b: pd.DataFrame,
    s8h: pd.DataFrame,
    pov: pd.DataFrame,
    exp10: pd.DataFrame,
    exp7: pd.DataFrame,
    s0b: pd.DataFrame,
    cluster_is_11visit: Mapping[float, bool],
) -> dict[str, Any]:
    """Benchmark GLSS3 ``S9B`` / ``S8H`` against ``EXP10.DTA``, ``EXP7.DTA``,
    and ``POV_GH.DTA`` (``expfoodc`` / ``impfoodc``) to recover GSS's exact
    annualization factors and test nominal vs household-actual elapsed-day
    scaling.
    """
    pov_w = pd.DataFrame({
        'i': make_hhid(pov).astype(str),
        'clust': pov['clust'].astype(float),
        'loc2': pd.to_numeric(pov['loc2'], errors='coerce'),
        'expfoodc': pd.to_numeric(pov['expfoodc'], errors='coerce'),
        'impfoodc': pd.to_numeric(pov['impfoodc'], errors='coerce'),
    })
    pov_w['cluster_11visit'] = pov_w['clust'].map(cluster_is_11visit).fillna(False)
    pov_w['group'] = np.where(
        pov_w['loc2'] == 2.0,
        'Rural',
        np.where(pov_w['cluster_11visit'], 'Urban_11visit', 'Urban_8visit_anomaly'),
    )

    # S9B sums (restricting to EXP10 food codes for exact EXP10 reconciliation)
    s9b_w = pd.DataFrame({
        'i': make_hhid(s9b).astype(str),
        'fdexpcd': pd.to_numeric(s9b['fdexpcd'], errors='coerce'),
    }, index=s9b.index)
    for k in range(1, 11):
        s9b_w[f's9bq{k}'] = _clean_numeric(s9b[f's9bq{k}']).fillna(0.0)
    s9b_w['sum_1_10'] = s9b_w[[f's9bq{k}' for k in range(1, 11)]].sum(axis=1)
    s9b_w['sum_2_10'] = s9b_w[[f's9bq{k}' for k in range(2, 11)]].sum(axis=1)

    exp10_codes = set(pd.to_numeric(exp10['fdexpcd'], errors='coerce').dropna().unique())
    s9b_food = s9b_w[s9b_w['fdexpcd'].isin(exp10_codes)]
    hh_s9b = s9b_food.groupby('i')[['sum_1_10', 'sum_2_10']].sum()

    exp10_w = pd.DataFrame({
        'i': make_hhid(exp10).astype(str),
        'foodexp': pd.to_numeric(exp10['foodexp'], errors='coerce'),
    })
    hh_exp10 = exp10_w.groupby('i')['foodexp'].sum().rename('exp10_sum')

    # S8H vs EXP7 item-level factor check
    s8h_p = _clean_numeric(s8h['s8hq14'])
    s8h_q2_10 = sum(
        _clean_numeric(s8h[f's8hq{k}']).fillna(0.0) for k in range(4, 13)
    )
    s8h_q1_10 = s8h_q2_10 + _clean_numeric(s8h['s8hq3']).fillna(0.0)
    s8h_w = pd.DataFrame({
        'i': make_hhid(s8h).astype(str),
        'homagrcd': pd.to_numeric(s8h['homagrcd'], errors='coerce'),
        'val_1_10': s8h_q1_10 * s8h_p,
        'val_2_10': s8h_q2_10 * s8h_p,
    })
    exp7_w = pd.DataFrame({
        'i': make_hhid(exp7).astype(str),
        'homagrcd': pd.to_numeric(exp7['homagrcd'], errors='coerce'),
        'months': pd.to_numeric(exp7['months'], errors='coerce'),
        'hp': pd.to_numeric(exp7['hp'], errors='coerce'),
    })
    e7_m = s8h_w.merge(exp7_w, on=['i', 'homagrcd'], how='inner').merge(
        pov_w[['i', 'group']], on='i', how='inner'
    )
    hh_s8h = s8h_w.groupby('i')['val_1_10'].sum().rename('s8h_val_1_10')

    # S0B elapsed span for nominal-vs-actual test
    v_df = pd.DataFrame({
        f'v{k}': parse_glss3_date_triplet(s0b, f'vd{k}', f'vm{k}', f'vy{k}')
        for k in range(1, 12)
    }, index=s0b.index)
    vcols = [f'v{k}' for k in range(1, 12)]
    s0b_span = pd.DataFrame({
        'i': make_hhid(s0b).astype(str),
        'span_days': (v_df[vcols].ffill(axis=1).iloc[:, -1]
                      - v_df[vcols].bfill(axis=1).iloc[:, 0]).dt.days,
    })

    m = (pov_w
         .merge(hh_s9b, on='i', how='left')
         .merge(hh_exp10, on='i', how='left')
         .merge(hh_s8h, on='i', how='left')
         .merge(s0b_span, on='i', how='left'))

    by_group: dict[str, Any] = {}
    for grp in ('Urban_11visit', 'Urban_8visit_anomaly', 'Rural'):
        g = m[m['group'] == grp]
        pos = g[(g['sum_1_10'] > 0) & (g['expfoodc'] > 0)]
        pos2 = g[(g['sum_2_10'] > 0) & (g['exp10_sum'] > 0)]
        r_ef_s1 = pos['expfoodc'] / pos['sum_1_10']
        r_ef_s2 = pos2['expfoodc'] / pos2['sum_2_10']
        r_e10_s2 = pos2['exp10_sum'] / pos2['sum_2_10']
        r_ef_e10 = pos2['expfoodc'] / pos2['exp10_sum']

        exact_urban_e10 = int(((r_e10_s2 - GSS_EXP10_URBAN_FACTOR).abs() < 1e-4).sum())
        exact_rural_e10 = int(((r_e10_s2 - GSS_EXP10_RURAL_FACTOR).abs() < 1e-4).sum())
        exact_urban_adj = int(((r_ef_e10 - GSS_EXPFOODC_URBAN_ADJ).abs() < 1e-5).sum())
        exact_rural_adj = int(((r_ef_e10 - GSS_EXPFOODC_RURAL_ADJ).abs() < 1e-5).sum())

        # EXP7 check
        e7_g = e7_m[(e7_m['group'] == grp) & (e7_m['val_2_10'] > 0)
                    & (e7_m['hp'] > 0) & (e7_m['months'] > 0)]
        r_e7 = e7_g['hp'] / (e7_g['val_2_10'] * e7_g['months'])
        exact_urban_e7 = int(((r_e7 - GSS_EXP7_URBAN_MONTH_FACTOR).abs() < 1e-3).sum())
        exact_rural_e7 = int(((r_e7 - GSS_EXP7_RURAL_MONTH_FACTOR).abs() < 1e-3).sum())

        # Own-produce aggregate ratio
        p8 = g[(g['s8h_val_1_10'] > 0) & (g['impfoodc'] > 0)]
        r_imp = (p8['impfoodc'] / p8['s8h_val_1_10']) if len(p8) else pd.Series(dtype=float)

        by_group[grp] = {
            'households_total': int(len(g)),
            'households_pos_s9b': int(len(pos)),
            'households_pos_q2_10_and_exp10': int(len(pos2)),
            'expfoodc_over_s9b_q1_10_median': round(float(r_ef_s1.median()), 4) if len(r_ef_s1) else None,
            'expfoodc_over_s9b_q1_10_p25': round(float(r_ef_s1.quantile(0.25)), 4) if len(r_ef_s1) else None,
            'expfoodc_over_s9b_q1_10_p75': round(float(r_ef_s1.quantile(0.75)), 4) if len(r_ef_s1) else None,
            'expfoodc_over_s9b_q2_10_median': round(float(r_ef_s2.median()), 4) if len(r_ef_s2) else None,
            'exp10_over_s9b_q2_10_exact_365_27': exact_urban_e10,
            'exp10_over_s9b_q2_10_exact_365_12': exact_rural_e10,
            'expfoodc_over_exp10_median': round(float(r_ef_e10.median()), 8) if len(r_ef_e10) else None,
            'expfoodc_over_exp10_min': round(float(r_ef_e10.min()), 8) if len(r_ef_e10) else None,
            'expfoodc_over_exp10_max': round(float(r_ef_e10.max()), 8) if len(r_ef_e10) else None,
            'expfoodc_over_exp10_exact_urban_adj': exact_urban_adj,
            'expfoodc_over_exp10_exact_rural_adj': exact_rural_adj,
            'exp7_item_rows': int(len(e7_g)),
            'exp7_exact_urban_month_factor': exact_urban_e7,
            'exp7_exact_rural_month_factor': exact_rural_e7,
            'impfoodc_over_s8h_q1_10_n': int(len(p8)),
            'impfoodc_over_s8h_q1_10_median': round(float(r_imp.median()), 4) if len(r_imp) else None,
        }

    # Nominal vs household-actual elapsed-span test
    nominal_vs_actual: dict[str, Any] = {}
    for grp, nom in (('Urban_11visit', URBAN_PROTOCOL_DAYS), ('Rural', RURAL_PROTOCOL_DAYS)):
        g = m[(m['group'] == grp) & (m['sum_1_10'] > 0) & (m['expfoodc'] > 0)
              & m['span_days'].between(5, 45)].copy()
        g['ratio'] = g['expfoodc'] / g['sum_1_10']
        g['bucket'] = np.where(
            g['span_days'] == nom, 'exact_nominal',
            np.where(g['span_days'] < nom, 'lt_nominal', 'gt_nominal'),
        )
        buckets: dict[str, dict[str, Any]] = {}
        for bname, bg in g.groupby('bucket'):
            buckets[str(bname)] = {
                'n': int(len(bg)),
                'median_span': float(bg['span_days'].median()),
                'median_expfoodc_over_s9b': round(float(bg['ratio'].median()), 4),
                'implied_365_over_span': round(float((365.0 / bg['span_days']).median()), 4),
            }
        nominal_vs_actual[grp] = buckets

    return {
        'by_group': by_group,
        'nominal_vs_actual_span': nominal_vs_actual,
    }


def simulate_period_conversion(
    food_acquired: pd.DataFrame,
    sample_df: pd.DataFrame,
    cluster_is_11visit: Mapping[float, bool],
    *,
    periods: Sequence[str] = ('day', 'week', 'month', 'year'),
    include_kgs: bool = False,
    unit_kg: Any = None,
    no_kg: Any = None,
) -> dict[str, Any]:
    """Run end-to-end ``period=`` conversion simulation on ``food_acquired``
    under Rule A (``sample.Rural`` / ``POV_GH.loc2``) and Rule B (field-protocol
    cluster schedule: 11-visit clusters = 30 d, 8-visit clusters = 14 d).
    """
    smp = sample_df.reset_index()
    rural_map: dict[str, str] = dict(zip(smp['i'].astype(str), smp['Rural'].astype(str)))
    v_map: dict[str, float] = {
        str(hh): float(cl) for hh, cl in zip(smp['i'], smp['v'])
    }
    group_map: dict[str, str] = {}
    for hh, rur in rural_map.items():
        if rur == 'Rural':
            group_map[hh] = 'Rural'
        else:
            is_11 = bool(cluster_is_11visit.get(v_map[hh], True))
            group_map[hh] = 'Urban_11visit' if is_11 else 'Urban_8visit_anomaly'

    rule_maps = {
        'rule_a_loc2': {
            hh: (URBAN_PROTOCOL_DAYS if rur == 'Urban' else RURAL_PROTOCOL_DAYS)
            for hh, rur in rural_map.items()
        },
        'rule_b_cluster_schedule': {
            hh: (URBAN_PROTOCOL_DAYS if grp == 'Urban_11visit' else RURAL_PROTOCOL_DAYS)
            for hh, grp in group_map.items()
        },
    }

    s_vals = food_acquired.index.get_level_values('s').astype(str)
    fa_summary = {
        'rows': int(len(food_acquired)),
        'households': int(food_acquired.index.get_level_values('i').nunique()),
        'purchased_rows': int((s_vals == 'purchased').sum()),
        'produced_rows': int((s_vals == 'produced').sum()),
        'produced_quantity_notna_rows': int(
            ((s_vals == 'produced') & food_acquired['Quantity'].notna()).sum()
        ),
        'produced_price_only_padding_rows': int(
            ((s_vals == 'produced') & food_acquired['Quantity'].isna()).sum()
        ),
    }

    results: dict[str, Any] = {'food_acquired': fa_summary, 'rules': {}}

    for rule_name, exp_map in rule_maps.items():
        stamped = stamp_recall_days(food_acquired, exp_map, require_complete=True)
        # Single-valuedness across visit collapse verified inside collapse helper.
        fe_base = collapse_visit_with_recall_days(
            stamped, target='food_expenditures', basis='purchased'
        )
        fq_u_base = collapse_visit_with_recall_days(
            stamped, target='food_quantities', units='units'
        )

        # Summarize food_expenditures across periods
        fe_hh_raw = fe_base.groupby(level='i')['Expenditure'].sum().to_frame('raw')
        fe_hh_raw['Rural'] = fe_hh_raw.index.astype(str).map(rural_map)
        fe_hh_raw['group'] = fe_hh_raw.index.astype(str).map(group_map)

        fe_periods: dict[str, Any] = {}
        for p in periods:
            scaled = rescale_row_recall_to_period(
                fe_base, p, table='food_expenditures'
            )
            hh_p = scaled.groupby(level='i')['Expenditure'].sum()
            comb = fe_hh_raw.assign(scaled=hh_p)
            by_rural = comb.groupby('Rural').agg(
                households=('scaled', 'size'),
                raw_mean=('raw', 'mean'),
                raw_median=('raw', 'median'),
                raw_total=('raw', 'sum'),
                scaled_mean=('scaled', 'mean'),
                scaled_median=('scaled', 'median'),
                scaled_total=('scaled', 'sum'),
            )
            by_grp = comb.groupby('group').agg(
                households=('scaled', 'size'),
                raw_mean=('raw', 'mean'),
                raw_median=('raw', 'median'),
                raw_total=('raw', 'sum'),
                scaled_mean=('scaled', 'mean'),
                scaled_median=('scaled', 'median'),
                scaled_total=('scaled', 'sum'),
            )
            ur_raw_mean = (
                float(by_rural.loc['Urban', 'raw_mean'] / by_rural.loc['Rural', 'raw_mean'])
                if {'Urban', 'Rural'} <= set(by_rural.index) else None
            )
            ur_scaled_mean = (
                float(by_rural.loc['Urban', 'scaled_mean'] / by_rural.loc['Rural', 'scaled_mean'])
                if {'Urban', 'Rural'} <= set(by_rural.index) else None
            )
            ur_raw_med = (
                float(by_rural.loc['Urban', 'raw_median'] / by_rural.loc['Rural', 'raw_median'])
                if {'Urban', 'Rural'} <= set(by_rural.index) else None
            )
            ur_scaled_med = (
                float(by_rural.loc['Urban', 'scaled_median'] / by_rural.loc['Rural', 'scaled_median'])
                if {'Urban', 'Rural'} <= set(by_rural.index) else None
            )
            fe_periods[p] = {
                'by_rural': {
                    str(k): {c: round(float(v), 4) if c != 'households' else int(v)
                             for c, v in row.items()}
                    for k, row in by_rural.to_dict(orient='index').items()
                },
                'by_group': {
                    str(k): {c: round(float(v), 4) if c != 'households' else int(v)
                             for c, v in row.items()}
                    for k, row in by_grp.to_dict(orient='index').items()
                },
                'urban_rural_mean_ratio_raw': round(ur_raw_mean, 6) if ur_raw_mean is not None else None,
                'urban_rural_mean_ratio_scaled': round(ur_scaled_mean, 6) if ur_scaled_mean is not None else None,
                'mean_ratio_correction_factor': (
                    round(ur_raw_mean / ur_scaled_mean, 6)
                    if ur_raw_mean and ur_scaled_mean else None
                ),
                'urban_rural_median_ratio_raw': round(ur_raw_med, 6) if ur_raw_med is not None else None,
                'urban_rural_median_ratio_scaled': round(ur_scaled_med, 6) if ur_scaled_med is not None else None,
                'attrs_period': scaled.attrs[PERIOD_ATTRS_KEY][COUNTRY],
            }

        # Summarize food_quantities(units='units') for period='week'
        fq_u_wk = rescale_row_recall_to_period(
            fq_u_base, 'week', table='food_quantities'
        )
        fq_u_summary: dict[str, Any] = {
            'rows': int(len(fq_u_base)),
            'households': int(fq_u_base.index.get_level_values('i').nunique()),
            'purchased_value_rows': int(
                (fq_u_base.index.get_level_values('s').astype(str) == 'purchased').sum()
            ),
            'produced_unit_rows': int(
                (fq_u_base.index.get_level_values('s').astype(str) == 'produced').sum()
            ),
            'week_attrs_period': fq_u_wk.attrs[PERIOD_ATTRS_KEY][COUNTRY],
        }

        fq_kg_summary: dict[str, Any] | None = None
        if include_kgs:
            fq_k_base = collapse_visit_with_recall_days(
                stamped, target='food_quantities', units='kgs',
                unit_kg=unit_kg, no_kg=no_kg,
            )
            fq_k_wk = rescale_row_recall_to_period(
                fq_k_base, 'week', table='food_quantities'
            )
            kg_mask = fq_k_base.index.get_level_values('u').astype(str) == 'kg'
            kg_raw = fq_k_base.loc[kg_mask].groupby(level='i')['Quantity'].sum()
            kg_wk = fq_k_wk.loc[kg_mask].groupby(level='i')['Quantity'].sum()
            kg_df = pd.DataFrame({
                'raw': kg_raw,
                'week': kg_wk,
                'Rural': kg_raw.index.astype(str).map(rural_map),
            })
            kg_by_r = kg_df.groupby('Rural').agg(
                households=('raw', 'size'),
                raw_kg_mean=('raw', 'mean'),
                raw_kg_median=('raw', 'median'),
                raw_kg_total=('raw', 'sum'),
                week_kg_mean=('week', 'mean'),
                week_kg_median=('week', 'median'),
                week_kg_total=('week', 'sum'),
            )
            ur_kg_raw = (
                float(kg_by_r.loc['Urban', 'raw_kg_mean'] / kg_by_r.loc['Rural', 'raw_kg_mean'])
                if {'Urban', 'Rural'} <= set(kg_by_r.index) else None
            )
            ur_kg_wk = (
                float(kg_by_r.loc['Urban', 'week_kg_mean'] / kg_by_r.loc['Rural', 'week_kg_mean'])
                if {'Urban', 'Rural'} <= set(kg_by_r.index) else None
            )
            fq_kg_summary = {
                'kg_rows': int(kg_mask.sum()),
                'by_rural': {
                    str(k): {c: round(float(v), 4) if c != 'households' else int(v)
                             for c, v in row.items()}
                    for k, row in kg_by_r.to_dict(orient='index').items()
                },
                'urban_rural_mean_kg_ratio_raw': round(ur_kg_raw, 6) if ur_kg_raw is not None else None,
                'urban_rural_mean_kg_ratio_week': round(ur_kg_wk, 6) if ur_kg_wk is not None else None,
                'mean_kg_ratio_correction_factor': (
                    round(ur_kg_raw / ur_kg_wk, 6) if ur_kg_raw and ur_kg_wk else None
                ),
            }

        results['rules'][rule_name] = {
            'food_expenditures': {
                'rows': int(len(fe_base)),
                'households': int(fe_base.index.get_level_values('i').nunique()),
                'periods': fe_periods,
            },
            'food_quantities_units': fq_u_summary,
            'food_quantities_kgs_single_wave': fq_kg_summary,
        }

    return results


def design_options_matrix() -> list[dict[str, Any]]:
    """Structured framework interface comparison for maintainer ruling on #1083."""
    return [
        {
            'option': 'A_RecallDays_column',
            'summary': (
                'Stamp numeric optional column RecallDays (and optionally Asks) '
                'on food_acquired, propagate single-valued per (t, i) across '
                'visit collapse in food_expenditures/food_quantities, and let '
                'recall.to_period divide by RecallDays when present.'
            ),
            'handles_11_urban_8visit_clusters': True,
            'moves_ghanalss_1991_cache_hash': True,
            'moves_other_countries_cache_hash': False,
            'schema_alignment': 'Matches food_own_gift_7d.RecallDays; direct numeric arithmetic with no string parsing.',
            'recommended': True,
        },
        {
            'option': 'B_RecallWindow_string',
            'summary': (
                'Stamp canonical string column RecallWindow (e.g. "30 days" / '
                '"14 days") on food_acquired, propagate across visit collapse, '
                'and parse string windows to days inside recall.to_period.'
            ),
            'handles_11_urban_8visit_clusters': True,
            'moves_ghanalss_1991_cache_hash': True,
            'moves_other_countries_cache_hash': False,
            'schema_alignment': 'Matches food_consumed / food_away / nonfood_expenditures string vocabulary, but introduces string-to-day parser coupling and obscures (recall_days, n_asks) decomposition.',
            'recommended': False,
        },
        {
            'option': 'C_recall_yml_stratum_map',
            'summary': (
                'Declare stratum_exposures in GhanaLSS/_/recall.yml keyed on '
                'sample.Rural (Urban: 3d x 10, Rural: 2d x 7) and join '
                'sample.Rural at API time inside Country/Feature to_period.'
            ),
            'handles_11_urban_8visit_clusters': False,
            'moves_ghanalss_1991_cache_hash': False,
            'moves_other_countries_cache_hash': False,
            'schema_alignment': (
                'Zero parquet hash movement, but empirically BROKEN on GLSS3 '
                'because 11 loc2=1 Urban clusters (110 hh) were fielded and '
                'annualized on the 14-day rural schedule (-53.33% bias under '
                'sample.Rural lookup); also couples period= to sample() read.'
            ),
            'recommended': False,
        },
    ]


# ---------------------------------------------------------------------------
# Held-data loader & full audit runner (strictly single-wave 1991-92)
# ---------------------------------------------------------------------------

def load_held_1991_inputs() -> dict[str, Any]:
    """Load sanctioned ``GhanaLSS/1991-92`` raw DTA files and single-wave
    ``Wave('1991-92')`` tables without reading any non-1991-92 wave.
    """
    from lsms_library import Country

    data_dir = countries_root() / COUNTRY / WAVE / 'Data'
    raw = {
        key: get_dataframe(str(data_dir / fn), convert_categoricals=False)
        for key, fn in (
            ('s0a', 'S0A.DTA'),
            ('s0b', 'S0B.DTA'),
            ('s9b', 'S9B.DTA'),
            ('s8h', 'S8H.DTA'),
            ('pov', 'POV_GH.DTA'),
            ('exp10', 'EXP10.DTA'),
            ('exp7', 'EXP7.DTA'),
        )
    }
    gh = Country(COUNTRY, preload_panel_ids=False)
    wave = gh[WAVE]
    raw['sample'] = wave.sample()
    raw['food_acquired'] = wave.food_acquired()
    raw['unit_kg'] = gh._unit_kg_factors()
    raw['no_kg'] = gh._no_kg_factor_cells()
    return raw


def run_held_audit(*, include_kgs: bool = True) -> dict[str, Any]:
    """Execute the full GH #1083 pre-ruling diagnostic on held 1991-92 data."""
    from lsms_library.errors import PeriodUnavailableError

    inp = load_held_1991_inputs()
    coverage = audit_stratum_coverage(
        inp['s0a'], inp['s0b'], inp['s9b'], inp['s8h'], inp['pov'],
        sample_df=inp['sample'],
    )
    s0b_summary, cluster_11v = audit_s0b_visit_schedule(
        inp['s0a'], inp['s0b'], inp['pov']
    )
    visit_slots = audit_visit_slots(
        inp['s9b'], inp['s8h'], inp['pov'], cluster_11v
    )
    pov_benchmark = audit_pov_gh_annualization(
        inp['s9b'], inp['s8h'], inp['pov'],
        inp['exp10'], inp['exp7'], inp['s0b'], cluster_11v,
    )
    simulation = simulate_period_conversion(
        inp['food_acquired'], inp['sample'], cluster_11v,
        include_kgs=include_kgs, unit_kg=inp['unit_kg'], no_kg=inp['no_kg'],
    )

    # Confirm current development behavior: PeriodUnavailableError on 1991-92
    fe_current = T.food_expenditures_from_acquired(inp['food_acquired'], basis='purchased')
    current_refusal: dict[str, Any] = {}
    try:
        to_period(fe_current, COUNTRY, 'week', table='food_expenditures')
    except PeriodUnavailableError as exc:
        current_refusal = {
            'error_type': type(exc).__name__,
            'country': exc.country,
            'table': exc.table,
            'period': exc.period,
            'unavailable': dict(exc.unavailable),
            'convertible': dict(exc.convertible),
        }

    return {
        'country': COUNTRY,
        'wave': WAVE,
        'coverage': coverage,
        's0b_schedule': s0b_summary,
        'visit_slots': visit_slots,
        'pov_gh_benchmark': pov_benchmark,
        'simulation': simulation,
        'current_period_refusal': current_refusal,
        'design_options': design_options_matrix(),
    }

"""GH #2485 audit: Senegal 2021-22 ``plot_inputs`` ``"Sac Gros"`` (``s16bq03b == 2``).

The 2021-22 adapter calls the two frame classifiers below. The cross-country
reads and counterfactuals remain diagnostic only. The current scenario uses
the served units. The before_2485_units scenario restores the earlier use
units while preserving the prior #2214 corrections.

Ledger: ``.coder/ledger/2485-senegal-2021-sac-gros-audit.md``.
"""
from __future__ import annotations

from collections.abc import Iterable, Sequence

import numpy as np
import pandas as pd

from . import s16b_corrections, transformations
from .local_tools import get_dataframe
from .paths import countries_root


ORGANIC_CODES = frozenset({1, 2})
MINERAL_FERTILIZER_CODES = frozenset({3, 4, 5, 6})
PHYTOSANITARY_CODES = frozenset({7, 8, 9, 10})
LOW_RATE_SEED_CODES = frozenset({11, 12, 17, 18, *range(21, 37)})
MEDIUM_RATE_SEED_CODES = frozenset({13, 15, 16})
HIGH_RATE_SEED_CODES = frozenset({14, 19, 20})

S16A_FERT_LETTER = {3: 'a', 4: 'b', 5: 'c', 6: 'd'}
S16A_PHYTO_LETTER = {7: 'a', 8: 'b', 9: 'c', 10: 'd'}

SACK_PRICE_MEDIAN_MULTIPLE = 20.0
SACK_PRICE_MIN_FCFA = 5000.0
SACK_KG_NOMINAL = 50.0
MIN_PER_INPUT_PRICE_OBS = 5

#: Agronomic upper-bound plausibility thresholds (kg / ha of total farm area).
#: Because ``farm_area_ha`` is total household cultivated area across all plots,
#: ``q / farm_area_ha`` is a lower bound on the crop-specific rate, so an upper-
#: bound violation under 50-kg sacks (``50 * q / farm_area_ha > hi``) rules out
#: 50-kg sacks cleanly even on multi-crop farms.
RATE_UPPER_KG_HA = {
    'mineral_fertilizer': 600.0,
    'seed_low': 50.0,
    'seed_medium': 100.0,
    'seed_high': 350.0,
    'phytosanitary': 30.0,
}

EHCVM_S16B_SOURCES: tuple[tuple[str, str, str], ...] = (
    ('Senegal', '2018-19', 'Senegal/2018-19/Data/s16b_me_sen2018.dta'),
    ('Senegal', '2021-22', 'Senegal/2021-22/Data/s16b_me_sen2021.dta'),
    ('Benin', '2021-22', 'Benin/2021-22/Data/s16b_me_ben2021.dta'),
    ('Burkina_Faso', '2021-22 (Panel)', 'Burkina_Faso/2021-22/Data/Panel/s16b_me_bfa2021.dta'),
    ('Burkina_Faso', '2021-22 (Cross_Section)',
     'Burkina_Faso/2021-22/Data/Cross_Section/s16b_me_bfa2021.dta'),
    ('CotedIvoire', '2021-22', 'CotedIvoire/2021-22/Data/s16b_me_civ2021.dta'),
    ('Mali', '2021-22', 'Mali/2021-22/Data/s16b_me_mli2021.dta'),
    ('Niger', '2021-22', 'Niger/2021-22/Data/s16b_me_ner2021.dta'),
    ('Togo', '2021-22', 'Togo/2021-22/Data/s16b_me_tgo2021.dta'),
)

DEFAULT_SCENARIOS: tuple[str, ...] = (
    'current',
    'before_2485_units',
    'likely_kg_amb_unchanged',
    'likely_kg_amb_na',
    'likely_kg_plus_15_sack_priced',
    'likely_kg_plus_16_sack_priced',
    'likely_kg_plus_all_likely_sacks_50kg',
)


def input_group(code: int) -> str:
    """Map a Senegal 2021-22 ``s16bq01`` code onto its four-way input class."""
    c = int(code)
    if c in ORGANIC_CODES:
        return 'organic'
    if c in MINERAL_FERTILIZER_CODES:
        return 'mineral_fertilizer'
    if c in PHYTOSANITARY_CODES:
        return 'phytosanitary'
    return 'seed'


def _seed_rate_ceiling(code: int) -> float:
    c = int(code)
    if c in LOW_RATE_SEED_CODES:
        return RATE_UPPER_KG_HA['seed_low']
    if c in MEDIUM_RATE_SEED_CODES:
        return RATE_UPPER_KG_HA['seed_medium']
    return RATE_UPPER_KG_HA['seed_high']


def compute_farm_area_ha(s16a: pd.DataFrame) -> pd.Series:
    """Household total cultivated area in hectares from ``s16a``.

    The #2485 rate screen uses positive ``s16aq47``, else the farmer
    estimate ``s16aq09a`` in hectares or square metres (``s16aq09b``).
    The public plot table additionally checks the measurement flag,
    parcel identity and plausible area. Indexed by ``(grappe, menage)``.
    """
    if s16a is None or s16a.empty:
        idx = pd.MultiIndex.from_arrays([[], []], names=['grappe', 'menage'])
        return pd.Series(dtype='float64', index=idx, name='farm_area_ha')
    q09a = pd.to_numeric(s16a['s16aq09a'], errors='coerce') if 's16aq09a' in s16a else pd.Series(np.nan, index=s16a.index)
    q09b = pd.to_numeric(s16a['s16aq09b'], errors='coerce') if 's16aq09b' in s16a else pd.Series(np.nan, index=s16a.index)
    q47 = pd.to_numeric(s16a['s16aq47'], errors='coerce') if 's16aq47' in s16a else pd.Series(np.nan, index=s16a.index)
    est = np.where(q09b == 1, q09a, np.where(q09b == 2, q09a / 10000.0, np.nan))
    area = np.where(q47.notna() & (q47 > 0), q47, est)
    work = pd.DataFrame({
        'grappe': s16a['grappe'].to_numpy(),
        'menage': s16a['menage'].to_numpy(),
        'area_ha': area,
    })
    return work.groupby(['grappe', 'menage'])['area_ha'].sum(min_count=1).rename('farm_area_ha')


def compute_kg_purchase_medians(
    s16b: pd.DataFrame,
    *,
    min_obs: int | None = None,
) -> tuple[dict[int, float], dict[str, float]]:
    """Wave median FCFA/kg purchase prices over applied ``s16bq09b == 2`` rows."""
    if min_obs is None:
        # The build registry follows names read in the function body.
        min_obs = MIN_PER_INPUT_PRICE_OBS
    applied = s16b[
        (s16b['s16bq02'] == 1)
        & (s16b['s16bq08'] == 1)
        & (s16b['s16bq09b'] == 2)
        & (pd.to_numeric(s16b['s16bq09a'], errors='coerce') > 0)
        & (pd.to_numeric(s16b['s16bq09c'], errors='coerce') > 0)
    ].copy()
    if applied.empty:
        return {}, {}
    up = pd.to_numeric(applied['s16bq09c'], errors='coerce') / pd.to_numeric(applied['s16bq09a'], errors='coerce')
    applied = applied.assign(_up=up, _grp=applied['s16bq01'].astype(int).map(input_group))
    by_code = applied.groupby(applied['s16bq01'].astype(int))['_up'].agg(['count', 'median'])
    code_meds = {int(c): float(row['median']) for c, row in by_code.iterrows() if int(row['count']) >= min_obs}
    grp_meds = {str(g): float(val) for g, val in applied.groupby('_grp')['_up'].median().items()}
    return code_meds, grp_meds


def _aggregate_s16a_fertilizer(s16a: pd.DataFrame) -> pd.DataFrame:
    """Aggregate ``s16aq29{a..d}1/2`` parcel mineral fertilizer per ``(grappe, menage, s16bq01)``."""
    cols = ['has_other', 'all_kg', 'all_sac', 'sum_kg', 'sum_sac', 'sum_as_kg', 'n_plots']
    empty_idx = pd.MultiIndex.from_arrays([[], [], []], names=['grappe', 'menage', 's16bq01'])
    if s16a is None or s16a.empty:
        return pd.DataFrame(columns=cols, index=empty_idx)
    parts = []
    for code, letter in S16A_FERT_LETTER.items():
        qc, uc = f's16aq29{letter}1', f's16aq29{letter}2'
        if qc not in s16a.columns or uc not in s16a.columns:
            continue
        q = pd.to_numeric(s16a[qc], errors='coerce')
        mask = q > 0
        if not mask.any():
            continue
        parts.append(pd.DataFrame({
            'grappe': s16a.loc[mask, 'grappe'].to_numpy(),
            'menage': s16a.loc[mask, 'menage'].to_numpy(),
            's16bq01': code,
            'pq': q.loc[mask].to_numpy(dtype=float),
            'pu': pd.to_numeric(s16a.loc[mask, uc], errors='coerce').to_numpy(dtype=float),
        }))
    if not parts:
        return pd.DataFrame(columns=cols, index=empty_idx)
    df = pd.concat(parts, ignore_index=True)
    df['is_other'] = (df['pu'] == 4) | df['pu'].isna()
    df['is_kg'] = df['pu'] == 1
    df['is_sac'] = df['pu'] == 3
    df['q_kg'] = np.where(df['pu'] == 1, df['pq'], 0.0)
    df['q_sac'] = np.where(df['pu'] == 3, df['pq'], 0.0)
    df['q_as_kg'] = np.where(
        df['pu'] == 1, df['pq'],
        np.where(df['pu'] == 3, SACK_KG_NOMINAL * df['pq'],
                 np.where(df['pu'] == 2, 1000.0 * df['pq'], 0.0)),
    )
    agg = df.groupby(['grappe', 'menage', 's16bq01']).agg(
        has_other=('is_other', 'any'),
        all_kg=('is_kg', 'all'),
        all_sac=('is_sac', 'all'),
        sum_kg=('q_kg', 'sum'),
        sum_sac=('q_sac', 'sum'),
        sum_as_kg=('q_as_kg', 'sum'),
        n_plots=('pq', 'size'),
    )
    return agg[cols]


def _aggregate_s16a_organic(s16a: pd.DataFrame) -> pd.DataFrame:
    cols = ['o_all_kg', 'o_all_sg', 'o_sum']
    empty_idx = pd.MultiIndex.from_arrays([[], []], names=['grappe', 'menage'])
    if s16a is None or s16a.empty or 's16aq24a' not in s16a.columns or 's16aq24b' not in s16a.columns:
        return pd.DataFrame(columns=cols, index=empty_idx)
    q = pd.to_numeric(s16a['s16aq24a'], errors='coerce')
    mask = q > 0
    if not mask.any():
        return pd.DataFrame(columns=cols, index=empty_idx)
    df = pd.DataFrame({
        'grappe': s16a.loc[mask, 'grappe'].to_numpy(),
        'menage': s16a.loc[mask, 'menage'].to_numpy(),
        'pq': q.loc[mask].to_numpy(dtype=float),
        'pu': pd.to_numeric(s16a.loc[mask, 's16aq24b'], errors='coerce').to_numpy(dtype=float),
    })
    df['is_kg'] = df['pu'] == 1
    df['is_sg'] = df['pu'] == 2
    return df.groupby(['grappe', 'menage']).agg(
        o_all_kg=('is_kg', 'all'),
        o_all_sg=('is_sg', 'all'),
        o_sum=('pq', 'sum'),
    )[cols]


def _aggregate_s16a_phyto(s16a: pd.DataFrame) -> pd.DataFrame:
    cols = ['p_all_kg', 'p_sum']
    empty_idx = pd.MultiIndex.from_arrays([[], [], []], names=['grappe', 'menage', 's16bq01'])
    if s16a is None or s16a.empty:
        return pd.DataFrame(columns=cols, index=empty_idx)
    parts = []
    for code, letter in S16A_PHYTO_LETTER.items():
        qc, uc = f's16aq31{letter}1', f's16aq31{letter}2'
        if qc not in s16a.columns or uc not in s16a.columns:
            continue
        q = pd.to_numeric(s16a[qc], errors='coerce')
        mask = q > 0
        if not mask.any():
            continue
        parts.append(pd.DataFrame({
            'grappe': s16a.loc[mask, 'grappe'].to_numpy(),
            'menage': s16a.loc[mask, 'menage'].to_numpy(),
            's16bq01': code,
            'pq': q.loc[mask].to_numpy(dtype=float),
            'pu': pd.to_numeric(s16a.loc[mask, uc], errors='coerce').to_numpy(dtype=float),
        }))
    if not parts:
        return pd.DataFrame(columns=cols, index=empty_idx)
    df = pd.concat(parts, ignore_index=True)
    df['is_kg'] = df['pu'] == 2
    return df.groupby(['grappe', 'menage', 's16bq01']).agg(
        p_all_kg=('is_kg', 'all'),
        p_sum=('pq', 'sum'),
    )[cols]


def _default_gh2214_senegal_2021_records() -> tuple[frozenset[int], frozenset[int]]:
    """Return ``(purchase_in_50kg_sacks_records, use_records)`` from GH #2214."""
    _, groups = s16b_corrections.REVIEWED[('Senegal', '2021-22')]
    purch = frozenset(
        rec for key, recs in groups.items() if key[0] == 'purchase-in-50kg-sacks' for rec in recs
    )
    use = frozenset(
        rec for key, recs in groups.items() if key[0].startswith('use-') for rec in recs
    )
    return purch, use


def find_sack_priced_mineral_purchases(
    s16b: pd.DataFrame,
    s16a: pd.DataFrame | None = None,
    *,
    reviewed_purchase_records: Iterable[int] | None = None,
    median_multiple: float = SACK_PRICE_MEDIAN_MULTIPLE,
) -> pd.DataFrame:
    """Identify applied mineral-fertilizer kg purchases priced like 50 kg sacks.

    Screens applied mineral-fertilizer lines (``s16bq01 in {3, 4, 5, 6}``,
    ``s16bq02 == 1``) bought in ``Kilogramme`` (``s16bq08 == 1``,
    ``s16bq09b == 2``, positive ``s16bq09a`` and ``s16bq09c``) whose implied
    unit price ``s16bq09c / s16bq09a`` is at least ``median_multiple`` (default
    20x) times the input's wave median per-kg price.
    """
    if reviewed_purchase_records is None:
        reviewed_set, _ = _default_gh2214_senegal_2021_records()
    else:
        reviewed_set = frozenset(int(r) for r in reviewed_purchase_records)

    code_meds, grp_meds = compute_kg_purchase_medians(s16b)
    work = s16b.reset_index(drop=True).copy()
    work['record_1based'] = np.arange(1, len(work) + 1, dtype=int)

    q_b = pd.to_numeric(work['s16bq09a'], errors='coerce')
    val = pd.to_numeric(work['s16bq09c'], errors='coerce')
    mask = (
        (work['s16bq02'] == 1)
        & work['s16bq01'].isin(MINERAL_FERTILIZER_CODES)
        & (work['s16bq08'] == 1)
        & (work['s16bq09b'] == 2)
        & (q_b > 0)
        & (val > 0)
    )
    sub = work.loc[mask].copy()
    if sub.empty:
        return pd.DataFrame(columns=[
            'record_1based', 'grappe', 'menage', 'vague', 's16bq01',
            's16bq03a', 's16bq03b', 's16bq09a', 's16bq09b', 's16bq09c',
            'unit_price', 'input_median', 'price_ratio', 'strictly_above_20x',
            'on_sac_gros_use', 'in_gh2214_reviewed', 's16a_all_sac',
            's16a_all_kg', 's16a_sum_sac', 's16a_sum_kg', 'q_used_eq_q_bought',
            'q_used_x50_of_bought', 'evidence_class',
        ])

    sub['unit_price'] = pd.to_numeric(sub['s16bq09c']) / pd.to_numeric(sub['s16bq09a'])
    sub['input_median'] = sub['s16bq01'].astype(int).map(
        lambda c: code_meds.get(c, grp_meds.get('mineral_fertilizer', np.nan))
    )
    sub['price_ratio'] = sub['unit_price'] / sub['input_median']
    sub = sub.loc[sub['price_ratio'] >= median_multiple].copy()

    f_agg = _aggregate_s16a_fertilizer(s16a)
    f_all_sac, f_all_kg, f_sum_sac, f_sum_kg = [], [], [], []
    for r in sub.itertuples(index=False):
        key = (r.grappe, r.menage, int(r.s16bq01))
        if key in f_agg.index:
            fa = f_agg.loc[key]
            f_all_sac.append(bool(fa['all_sac']))
            f_all_kg.append(bool(fa['all_kg']))
            f_sum_sac.append(float(fa['sum_sac']))
            f_sum_kg.append(float(fa['sum_kg']))
        else:
            f_all_sac.append(False)
            f_all_kg.append(False)
            f_sum_sac.append(0.0)
            f_sum_kg.append(0.0)

    sub['strictly_above_20x'] = sub['price_ratio'] > median_multiple
    sub['on_sac_gros_use'] = sub['s16bq03b'].eq(2)
    sub['in_gh2214_reviewed'] = sub['record_1based'].isin(reviewed_set)
    sub['s16a_all_sac'] = f_all_sac
    sub['s16a_all_kg'] = f_all_kg
    sub['s16a_sum_sac'] = f_sum_sac
    sub['s16a_sum_kg'] = f_sum_kg
    q_u = pd.to_numeric(sub['s16bq03a'], errors='coerce')
    q_b_sub = pd.to_numeric(sub['s16bq09a'], errors='coerce')
    sub['q_used_eq_q_bought'] = np.isclose(q_u, q_b_sub, rtol=1e-9).astype(bool)
    sub['q_used_x50_of_bought'] = np.isclose(q_u, SACK_KG_NOMINAL * q_b_sub, rtol=1e-9).astype(bool)

    ev = []
    for r in sub.itertuples(index=False):
        if r.in_gh2214_reviewed:
            ev.append('gh2214_already_corrected')
        elif r.s16a_all_sac and r.s16a_sum_sac > 0:
            ev.append('uncorrected_s16a_sacks')
        elif r.s16a_all_kg and r.s16a_sum_kg > 0:
            ev.append('uncorrected_s16a_kg_conflict')
        else:
            ev.append('uncorrected_s16a_other_or_missing')
    sub['evidence_class'] = ev

    keep = [
        'record_1based', 'grappe', 'menage', 'vague', 's16bq01',
        's16bq03a', 's16bq03b', 's16bq09a', 's16bq09b', 's16bq09c',
        'unit_price', 'input_median', 'price_ratio', 'strictly_above_20x',
        'on_sac_gros_use', 'in_gh2214_reviewed', 's16a_all_sac',
        's16a_all_kg', 's16a_sum_sac', 's16a_sum_kg', 'q_used_eq_q_bought',
        'q_used_x50_of_bought', 'evidence_class',
    ]
    return sub[keep].sort_values(['unit_price', 'record_1based'], ascending=[False, True]).reset_index(drop=True)


def classify_sac_gros_lines(
    s16b: pd.DataFrame,
    s16a: pd.DataFrame | None = None,
    *,
    reviewed_use_records: Iterable[int] | None = None,
) -> pd.DataFrame:
    """Apply the pre-stated deterministic classification rule to ``s16bq03b == 2`` lines.

    Scope: applied rows (``s16bq02 == 1``) with ``s16bq03b == 2`` and positive
    ``s16bq03a > 0`` (5,452 rows in the released Senegal 2021-22 file; 35
    additional ``s16bq03b == 2`` rows carry missing ``s16bq03a``).

    Decision rule (``vague`` is deliberately excluded so ``vague`` serves as an
    independent validation axis):
      Tier 1 (Acquisition corroboration, ``vote_acq``):
        - Purchased in ``Kilogramme`` (``s16bq08 == 1``, ``s16bq09b == 2``,
          ``s16bq09a > 0``):
          * If sack-priced (``unit_price >= 20 * ref_median`` and ``>= 5,000`` FCFA):
            ``0.5 <= q_used / q_bought <= 2.0`` -> ``sack``;
            ``25 <= q_used / q_bought <= 100`` -> ``kg``.
          * Else (normal kg-priced or payment missing):
            ``20 <= q_bought / q_used <= 120`` -> ``sack``;
            ``q_used == q_bought`` -> ``kg``;
            ``q_used < q_bought`` and ``q_bought / q_used <= 10`` -> ``kg``;
            ``q_used > q_bought`` and ``q_used / q_bought <= 5`` -> ``kg``.
        - Else if gifted in ``Kilogramme`` (``s16bq05 == 1``, ``s16bq07b == 2``,
          ``s16bq07a > 0``):
            ``20 <= q_gift / q_used <= 120`` -> ``sack``;
            ``q_used == q_gift`` -> ``kg``.
      Tier 2 (Parcel-level ``s16a`` corroboration, ``vote_plot``):
        - Mineral fertilizer (3–6) vs ``s16aq29{a..d}1/2`` (no ``Autre``):
          ``sum_as_kg = sum_kg + 50 * sum_sac + 1000 * sum_tonne``.
          ``0.5 <= q_used / sum_as_kg <= 2.0`` -> ``kg``;
          else ``all_sac`` and ``0.5 <= q_used / sum_sac <= 2.0`` -> ``sack``;
          else ``all_kg`` and ``0.5 <= 50 * q_used / sum_as_kg <= 2.0`` -> ``sack``.
        - Organic (1–2) vs ``s16aq24a/b``:
          ``all_kg`` and ``0.5 <= q_used / o_sum <= 2.0`` -> ``kg``;
          ``all_sg`` and ``0.5 <= q_used / o_sum <= 2.0`` -> ``sack``.
        - Phytosanitary (7–10) vs ``s16aq31{a..d}1/2``:
          ``all_kg`` and ``0.5 <= q_used / p_sum <= 2.0`` -> ``kg``.
      Combine Tiers 1 & 2:
        - Both non-null and agree -> ``likely_kilograms`` / ``likely_sacks``.
        - Both non-null and conflict -> ``open_ambiguous`` (never overridden).
        - Exactly one non-null -> follow that direct vote.
      Tier 3 (Agronomic application rate, ONLY when both direct votes are None):
        - Let ``r_kg = q_used / farm_area_ha``, ``r_sack = 50 * q_used / farm_area_ha``.
        - Missing / non-positive ``farm_area_ha`` -> ``open_ambiguous``.
        - Mineral fertilizer: ``10 <= r_kg <= 600`` and ``r_sack > 600`` -> ``likely_kilograms``;
          ``q_used <= 15`` and ``r_kg < 5`` and ``10 <= r_sack <= 600`` -> ``likely_sacks``;
          else ``open_ambiguous``.
        - Seeds: upper-bound impossibility only (``farm_area_ha`` is total
          farm area across all crops, so a low ``r_kg`` on a secondary crop is
          not evidence of sacks): ``r_kg <= hi`` and ``r_sack > hi``
          (``hi = 50 / 100 / 350`` kg/ha for low / medium / high seed-rate
          crops) -> ``likely_kilograms``; else ``open_ambiguous``.
        - Phytosanitary: ``r_kg <= 30`` and ``r_sack > 30`` -> ``likely_kilograms``;
          else ``open_ambiguous``.
        - Organic manure: uncorroborated rows stay ``open_ambiguous`` (manure
          application rates span orders of magnitude in kg/ha).
    """
    if reviewed_use_records is None:
        _, use_reviewed = _default_gh2214_senegal_2021_records()
    else:
        use_reviewed = frozenset(int(r) for r in reviewed_use_records)

    code_meds, grp_meds = compute_kg_purchase_medians(s16b)
    hh_area = compute_farm_area_ha(s16a)
    f_agg = _aggregate_s16a_fertilizer(s16a)
    o_agg = _aggregate_s16a_organic(s16a)
    p_agg = _aggregate_s16a_phyto(s16a)

    work = s16b.reset_index(drop=True).copy()
    work['record_1based'] = np.arange(1, len(work) + 1, dtype=int)
    q_used_num = pd.to_numeric(work['s16bq03a'], errors='coerce')
    sg = work.loc[(work['s16bq02'] == 1) & (work['s16bq03b'] == 2) & (q_used_num > 0)].copy()

    rows = []
    for r in sg.itertuples(index=False):
        q = float(r.s16bq03a)
        code = int(r.s16bq01)
        grp = input_group(code)
        ref_med = code_meds.get(code, grp_meds.get(grp, np.nan))
        ha = float(hh_area.get((r.grappe, r.menage), np.nan))
        r_kg = (q / ha) if (np.isfinite(ha) and ha > 0) else np.nan
        r_50 = (SACK_KG_NOMINAL * q / ha) if (np.isfinite(ha) and ha > 0) else np.nan

        # Tier 1: purchase / gift corroboration
        vote_acq = None
        acq_reason = None
        unit_price = np.nan
        sack_priced = False
        q_bought = getattr(r, 's16bq09a', np.nan)
        u_bought = getattr(r, 's16bq09b', np.nan)
        v_bought = getattr(r, 's16bq09c', np.nan)
        if getattr(r, 's16bq08', np.nan) == 1 and u_bought == 2 and pd.notna(q_bought) and float(q_bought) > 0:
            qb = float(q_bought)
            if pd.notna(v_bought) and float(v_bought) > 0:
                unit_price = float(v_bought) / qb
                if np.isfinite(ref_med) and ref_med > 0:
                    sack_priced = (unit_price >= SACK_PRICE_MEDIAN_MULTIPLE * ref_med) and (unit_price >= SACK_PRICE_MIN_FCFA)
            if sack_priced:
                if 0.5 <= q / qb <= 2.0:
                    vote_acq, acq_reason = 'sack', 'sack_priced_purchase_match'
                elif 25.0 <= q / qb <= 100.0:
                    vote_acq, acq_reason = 'kg', 'sack_priced_purchase_x50_used'
            else:
                ratio_bu = qb / q
                if 20.0 <= ratio_bu <= 120.0:
                    vote_acq, acq_reason = 'sack', 'kg_purchase_sack_multiple'
                elif np.isclose(q, qb, rtol=1e-9):
                    vote_acq, acq_reason = 'kg', 'kg_purchase_exact_match'
                elif q < qb and ratio_bu <= 10.0:
                    vote_acq, acq_reason = 'kg', 'kg_purchase_partial_use'
                elif q > qb and (q / qb) <= 5.0:
                    vote_acq, acq_reason = 'kg', 'kg_purchase_supplemented'
        elif (
            getattr(r, 's16bq05', np.nan) == 1
            and getattr(r, 's16bq07b', np.nan) == 2
            and pd.notna(getattr(r, 's16bq07a', np.nan))
            and float(r.s16bq07a) > 0
        ):
            qg = float(r.s16bq07a)
            ratio_gu = qg / q
            if 20.0 <= ratio_gu <= 120.0:
                vote_acq, acq_reason = 'sack', 'kg_gift_sack_multiple'
            elif np.isclose(q, qg, rtol=1e-9):
                vote_acq, acq_reason = 'kg', 'kg_gift_exact_match'

        # Tier 2: parcel-level s16a corroboration
        vote_plot = None
        plot_reason = None
        if grp == 'mineral_fertilizer' and (r.grappe, r.menage, code) in f_agg.index:
            fa = f_agg.loc[(r.grappe, r.menage, code)]
            if not bool(fa['has_other']) and float(fa['sum_as_kg']) > 0:
                if 0.5 <= q / float(fa['sum_as_kg']) <= 2.0:
                    vote_plot, plot_reason = 'kg', 's16a_fert_kg_match'
                elif bool(fa['all_sac']) and float(fa['sum_sac']) > 0 and 0.5 <= q / float(fa['sum_sac']) <= 2.0:
                    vote_plot, plot_reason = 'sack', 's16a_fert_sac_match'
                elif bool(fa['all_kg']) and 0.5 <= (SACK_KG_NOMINAL * q) / float(fa['sum_as_kg']) <= 2.0:
                    vote_plot, plot_reason = 'sack', 's16a_fert_50x_kg_match'
        elif grp == 'organic' and (r.grappe, r.menage) in o_agg.index:
            oa = o_agg.loc[(r.grappe, r.menage)]
            if float(oa['o_sum']) > 0 and 0.5 <= q / float(oa['o_sum']) <= 2.0:
                if bool(oa['o_all_kg']):
                    vote_plot, plot_reason = 'kg', 's16a_org_kg_match'
                elif bool(oa['o_all_sg']):
                    vote_plot, plot_reason = 'sack', 's16a_org_sg_match'
        elif grp == 'phytosanitary' and (r.grappe, r.menage, code) in p_agg.index:
            pa = p_agg.loc[(r.grappe, r.menage, code)]
            if bool(pa['p_all_kg']) and float(pa['p_sum']) > 0 and 0.5 <= q / float(pa['p_sum']) <= 2.0:
                vote_plot, plot_reason = 'kg', 's16a_phyto_kg_match'

        # Combine direct votes, then fall back to Tier 3 agronomic rate
        if vote_acq is not None and vote_plot is not None:
            if vote_acq == vote_plot:
                cls = 'likely_kilograms' if vote_acq == 'kg' else 'likely_sacks'
                reason = f'direct_agree:{acq_reason}+{plot_reason}'
            else:
                cls = 'open_ambiguous'
                reason = f'direct_conflict:{acq_reason}_vs_{plot_reason}'
        elif vote_acq is not None:
            cls = 'likely_kilograms' if vote_acq == 'kg' else 'likely_sacks'
            reason = f'direct_acq:{acq_reason}'
        elif vote_plot is not None:
            cls = 'likely_kilograms' if vote_plot == 'kg' else 'likely_sacks'
            reason = f'direct_plot:{plot_reason}'
        else:
            if not np.isfinite(r_kg):
                cls, reason = 'open_ambiguous', 'rate_no_area'
            elif grp == 'mineral_fertilizer':
                hi = RATE_UPPER_KG_HA['mineral_fertilizer']
                if 10.0 <= r_kg <= hi and r_50 > hi:
                    cls, reason = 'likely_kilograms', 'rate_fert_kg'
                elif q <= 15.0 and r_kg < 5.0 and 10.0 <= r_50 <= hi:
                    cls, reason = 'likely_sacks', 'rate_fert_sack'
                else:
                    cls, reason = 'open_ambiguous', 'rate_fert_ambiguous'
            elif grp == 'seed':
                hi = _seed_rate_ceiling(code)
                if r_kg <= hi and r_50 > hi:
                    cls, reason = 'likely_kilograms', 'rate_seed_kg'
                else:
                    cls, reason = 'open_ambiguous', 'rate_seed_ambiguous'
            elif grp == 'phytosanitary':
                hi = RATE_UPPER_KG_HA['phytosanitary']
                if r_kg <= hi and r_50 > hi:
                    cls, reason = 'likely_kilograms', 'rate_phyto_kg'
                else:
                    cls, reason = 'open_ambiguous', 'rate_phyto_ambiguous'
            else:
                cls, reason = 'open_ambiguous', 'organic_uncorroborated'

        rows.append({
            'record_1based': int(r.record_1based),
            'grappe': r.grappe,
            'menage': r.menage,
            'vague': getattr(r, 'vague', np.nan),
            's16bq01': code,
            'input_group': grp,
            's16bq03a': q,
            's16bq08': getattr(r, 's16bq08', np.nan),
            's16bq09a': q_bought,
            's16bq09b': u_bought,
            's16bq09c': v_bought,
            'unit_price': unit_price,
            'ref_median_price': ref_med,
            'is_sack_priced_purchase': bool(sack_priced),
            'farm_area_ha': ha,
            'rate_kg_ha': r_kg,
            'rate_50kg_ha': r_50,
            'vote_acq': vote_acq,
            'acq_reason': acq_reason,
            'vote_plot': vote_plot,
            'plot_reason': plot_reason,
            'classification': cls,
            'reason': reason,
            'in_gh2214_use_reviewed': int(r.record_1based) in use_reviewed,
        })

    return pd.DataFrame(rows)


def audit_ehcvm_unit_code_2_from_frames(
    country: str,
    wave: str,
    codes: pd.DataFrame,
    labels: pd.DataFrame,
) -> dict[str, object]:
    """Audit ``s16bq03b`` vs ``s16bq09b`` code-1/code-2 labels and counts for one release."""
    def _label_map(col: str) -> dict[int, str]:
        if col not in codes.columns or col not in labels.columns:
            return {}
        pairs = pd.DataFrame({
            'c': pd.to_numeric(codes[col], errors='coerce'),
            'l': labels[col].astype('string'),
        }).dropna().drop_duplicates().sort_values('c')
        return {int(r.c): str(r.l).strip() for r in pairs.itertuples(index=False)}

    u03 = _label_map('s16bq03b')
    u09 = _label_map('s16bq09b')

    applied = codes.loc[codes['s16bq02'] == 1]
    q03a = pd.to_numeric(applied['s16bq03a'], errors='coerce')
    q03b = pd.to_numeric(applied['s16bq03b'], errors='coerce')
    q09a = pd.to_numeric(applied['s16bq09a'], errors='coerce') if 's16bq09a' in applied else pd.Series(np.nan, index=applied.index)
    q09b = pd.to_numeric(applied['s16bq09b'], errors='coerce') if 's16bq09b' in applied else pd.Series(np.nan, index=applied.index)

    both2 = applied.loc[(q03b == 2) & (q03a > 0) & (q09b == 2) & (q09a > 0)]
    b_q03 = pd.to_numeric(both2['s16bq03a'], errors='coerce')
    b_q09 = pd.to_numeric(both2['s16bq09a'], errors='coerce')
    n_both2 = int(len(both2))
    n_eq = int(np.isclose(b_q03, b_q09, rtol=1e-9).sum()) if n_both2 else 0
    n_x50 = int(np.isclose(b_q03 * SACK_KG_NOMINAL, b_q09, rtol=1e-9).sum()) if n_both2 else 0

    def _is_kg(text: str) -> bool:
        low = text.lower()
        return low in {'kg', 'kilogramme', 'kilogram', 'quilograma'}

    def _is_gram(text: str) -> bool:
        low = text.lower()
        return low in {'g', 'gramme', 'gram', 'grama'}

    u03_1, u03_2 = u03.get(1, ''), u03.get(2, '')
    u09_1, u09_2 = u09.get(1, ''), u09.get(2, '')
    has_shift = (_is_kg(u03_1) and not _is_kg(u03_2)) and (_is_gram(u09_1) and _is_kg(u09_2))

    return {
        'country': country,
        'wave': wave,
        'n_raw': int(len(codes)),
        'n_applied': int(len(applied)),
        's16bq03b_code1': u03_1,
        's16bq03b_code2': u03_2,
        's16bq09b_code1': u09_1,
        's16bq09b_code2': u09_2,
        'has_numbering_shift': bool(has_shift),
        'used_code1': int((q03b == 1).sum()),
        'used_code2_all': int((q03b == 2).sum()),
        'used_code2_pos': int(((q03b == 2) & (q03a > 0)).sum()),
        'bought_code1': int((q09b == 1).sum()),
        'bought_code2': int((q09b == 2).sum()),
        'both_code2_pos': n_both2,
        'q_used_eq_q_bought': n_eq,
        'q_used_x50_eq_q_bought': n_x50,
        'eq_share': (n_eq / n_both2) if n_both2 else np.nan,
        'x50_share': (n_x50 / n_both2) if n_both2 else np.nan,
    }


def audit_ehcvm_unit_code_2(
    sources: Sequence[tuple[str, str, str]] = EHCVM_S16B_SOURCES,
) -> pd.DataFrame:
    """Run the cross-wave / cross-country EHCVM ``s16bq03b`` vs ``s16bq09b`` code-2 audit."""
    root = countries_root()
    records = []
    for country, wave, rel in sources:
        path = str(root / rel)
        codes = get_dataframe(path, convert_categoricals=False)
        labels = get_dataframe(path, convert_categoricals=True)
        records.append(audit_ehcvm_unit_code_2_from_frames(country, wave, codes, labels))
    return pd.DataFrame(records)


def apply_classification_scenario(
    plot_inputs: pd.DataFrame,
    classified: pd.DataFrame,
    *,
    scenario: str,
    sack_priced: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Return a counterfactual copy of Senegal 2021-22 ``plot_inputs`` under *scenario*.

    Never mutates *plot_inputs*.  Scenarios:
      - ``'current'``: unchanged served table, in which sacks carry a stated
        weight and some seed lines are 'Kg' since the rulings of 2026-12-31.
        The other scenarios first put those rows back to the card's unit.
      - ``'before_2485_units'``: restore only the use units changed by #2485
        for the historical mass comparison. Keep earlier #2214 corrections.
        As in other scenarios the source frame's provenance is retained.
      - ``'likely_kg_amb_unchanged'``: ``likely_kilograms`` ``Sac Gros`` rows -> ``u = 'Kg'``;
        ``likely_sacks`` and ``open_ambiguous`` stay ``u = 'Sac Gros'``.
      - ``'likely_kg_amb_na'``: same, except ``open_ambiguous`` ``Sac Gros`` rows set
        ``Quantity = NA`` (testing partial-plot accounting vs unchanged).
      - ``'likely_kg_plus_15_sack_priced'``: ``likely_kg_amb_unchanged`` plus the 15
        uncorrected sack-priced mineral-fertilizer kg purchases on ``s16bq03b == 2``
        (``Quantity_purchased * 50`` and, where ``Quantity == s16bq09a``, ``Quantity * 50``
        with ``u = 'Kg'``).
      - ``'likely_kg_plus_16_sack_priced'``: same including the 16th uncorrected
        ``ratio >= 20`` mineral-fertilizer purchase (record 48725 on ``s16bq03b == 3``).
      - ``'likely_kg_plus_all_likely_sacks_50kg'``: ``likely_kilograms`` -> ``'Kg'`` and
        all ``likely_sacks`` ``Sac Gros`` rows -> ``Quantity * 50`` with ``u = 'Kg'``.
    """
    if scenario not in DEFAULT_SCENARIOS:
        raise ValueError(f'unknown scenario {scenario!r}; expected one of {DEFAULT_SCENARIOS}')

    idx_names = list(plot_inputs.index.names)
    df = plot_inputs.reset_index().copy()
    if scenario == 'current':
        out = df.set_index(idx_names)
        out.attrs = dict(plot_inputs.attrs)
        return out

    # Later rulings of 2026-12-31 give sacks a stated weight ('Sac (N kg)' on
    # a line the card records as a sack) and read some seed lines as 'Kg' on
    # Section 16C or the planted area. Every scenario but 'current' starts
    # from the use card.
    if 'u_native' in df:
        native = df['u_native'].astype('string')
        ruled = (df['u'].astype('string').str.startswith('Sac (')
                 & native.isin(['Sac Gros', 'Sac moyen', 'Sac Petit'])).fillna(False)
        if 'Derivation' in df:
            ruled |= df['Derivation'].astype('string').str.contains(
                '::plot_inputs::seed-read-as-kilogram-by-', regex=False).fillna(False)
        df.loc[ruled, 'u'] = native[ruled]

    cls_map = dict(zip(
        zip(classified['grappe'], classified['menage'], classified['s16bq01']),
        classified['classification'],
    ))
    keys = list(zip(df['grappe'], df['menage'], df['s16bq01']))
    cls = pd.Series([cls_map.get(k) for k in keys], index=df.index)
    is_sg = df['u'].astype('string').eq('Sac Gros').fillna(False)

    if scenario == 'before_2485_units':
        if 'u_native' in df:
            # Two likely kg already carried their #2214 correction.
            prior = classified.loc[classified['in_gh2214_use_reviewed']]
            reviewed = set(zip(prior['grappe'], prior['menage'], prior['s16bq01']))
            changed = (df['u_native'].eq('Sac Gros') & cls.eq('likely_kilograms')
                       & ~pd.Series([key in reviewed for key in keys], index=df.index))
            df.loc[changed, 'u'] = 'Sac Gros'
    else:
        df.loc[is_sg & cls.eq('likely_kilograms'), 'u'] = 'Kg'

    if scenario == 'likely_kg_amb_na':
        df.loc[is_sg & cls.eq('open_ambiguous'), 'Quantity'] = np.nan
    elif scenario in ('likely_kg_plus_15_sack_priced', 'likely_kg_plus_16_sack_priced'):
        if sack_priced is None:
            raise ValueError(f'scenario {scenario!r} requires sack_priced DataFrame')
        uncorr = sack_priced.loc[~sack_priced['in_gh2214_reviewed']]
        if scenario == 'likely_kg_plus_15_sack_priced':
            uncorr = uncorr.loc[uncorr['on_sac_gros_use']]
        sp_keys = set(zip(uncorr['grappe'], uncorr['menage'], uncorr['s16bq01']))
        for idx, k in enumerate(keys):
            if k not in sp_keys:
                continue
            qp = pd.to_numeric(df.at[idx, 'Quantity_purchased'], errors='coerce')
            if pd.notna(qp):
                df.at[idx, 'Quantity_purchased'] = float(qp) * SACK_KG_NOMINAL
            q_val = pd.to_numeric(df.at[idx, 'Quantity'], errors='coerce')
            qb_raw = pd.to_numeric(df.at[idx, 's16bq09a'], errors='coerce')
            if pd.notna(q_val) and pd.notna(qb_raw) and np.isclose(float(q_val), float(qb_raw), rtol=1e-9):
                df.at[idx, 'Quantity'] = float(q_val) * SACK_KG_NOMINAL
                df.at[idx, 'u'] = 'Kg'
    elif scenario == 'likely_kg_plus_all_likely_sacks_50kg':
        m_sack = is_sg & cls.eq('likely_sacks') & pd.to_numeric(df['Quantity'], errors='coerce').notna()
        df.loc[m_sack, 'Quantity'] = pd.to_numeric(df.loc[m_sack, 'Quantity'], errors='coerce') * SACK_KG_NOMINAL
        df.loc[m_sack, 'u'] = 'Kg'

    out = df.set_index(idx_names)
    out.attrs = dict(plot_inputs.attrs)
    return out


def summarize_seed_and_nitrogen_impact(
    plot_inputs: pd.DataFrame,
    plot_features: pd.DataFrame,
    classified: pd.DataFrame,
    *,
    sack_priced: pd.DataFrame | None = None,
    scenarios: Sequence[str] = DEFAULT_SCENARIOS,
) -> pd.DataFrame:
    """Compute exact ``seed_kg`` and ``nitrogen_kg`` metrics across scenarios."""
    hh_area = plot_features.groupby(level=['t', 'i'])['Area'].sum(min_count=1).rename('farm_area_ha')
    rows = []
    for scenario in scenarios:
        cf = apply_classification_scenario(
            plot_inputs, classified, scenario=scenario, sack_priced=sack_priced
        )
        for metric, fn, col in (
            ('seed_kg', transformations.seed_kg, 'Seed_kg'),
            ('nitrogen_kg', transformations.nitrogen_kg, 'Nitrogen_kg'),
        ):
            res = fn(cf)
            pos = res.loc[res[col] > 0]
            merged = pos.reset_index().merge(hh_area.reset_index(), on=['t', 'i'], how='left')
            rate = merged[col] / merged['farm_area_ha'].replace(0, np.nan)
            partial_attr = 'seed_partial_plots' if metric == 'seed_kg' else 'nitrogen_partial_plots'
            partial_info = res.attrs.get(partial_attr, {})
            omitted = partial_info.get('lines_omitted', {})
            rows.append({
                'scenario': scenario,
                'metric': metric,
                'n_hh': int(len(res)),
                'n_hh_positive': int(len(pos)),
                'total_kg': float(res[col].sum()) if len(res) else 0.0,
                'median_kg': float(pos[col].median()) if len(pos) else np.nan,
                'p90_kg': float(pos[col].quantile(0.90)) if len(pos) else np.nan,
                'n_hh_with_area': int(rate.notna().sum()),
                'median_kg_ha': float(rate.median()) if rate.notna().any() else np.nan,
                'p90_kg_ha': float(rate.quantile(0.90)) if rate.notna().any() else np.nan,
                'plots_partial': int(partial_info.get('plots_partial', 0)),
                'plots_none': int(partial_info.get('plots_none', 0)),
                'omitted_no_unit_factor': int(omitted.get('no_unit_factor', 0)),
                'omitted_missing_quantity': int(omitted.get('missing_quantity', 0)),
            })
    return pd.DataFrame(rows)


def run_senegal_2021_audit(*, include_cross_country: bool = True) -> dict[str, object]:
    """Audit Senegal 2021-22, optionally comparing the other EHCVM releases."""
    import lsms_library as ll

    root = countries_root()
    s16b = get_dataframe(str(root / 'Senegal/2021-22/Data/s16b_me_sen2021.dta'), convert_categoricals=False)
    s16a = get_dataframe(str(root / 'Senegal/2021-22/Data/s16a_me_sen2021.dta'), convert_categoricals=False)

    classified = classify_sac_gros_lines(s16b, s16a)
    sack_priced = find_sack_priced_mineral_purchases(s16b, s16a)
    ehcvm_code2 = audit_ehcvm_unit_code_2() if include_cross_country else None

    sen = ll.Country('Senegal')
    pi21 = sen.plot_inputs(waves=['2021-22'])
    pf21 = sen.plot_features(waves=['2021-22'])
    impact = summarize_seed_and_nitrogen_impact(pi21, pf21, classified, sack_priced=sack_priced)

    app = s16b.loc[s16b['s16bq02'] == 1]
    sg_all = app.loc[app['s16bq03b'] == 2]
    u_served = pd.Series(pi21.index.get_level_values('u'), dtype='string')
    q_served = pd.to_numeric(pi21['Quantity'], errors='coerce').to_numpy(dtype=float)
    counts = {
        'raw_applied_rows': int(len(app)),
        'raw_sac_gros_all': int(len(sg_all)),
        'raw_sac_gros_positive': int((pd.to_numeric(sg_all['s16bq03a'], errors='coerce') > 0).sum()),
        'raw_sac_gros_missing_qty': int(pd.to_numeric(sg_all['s16bq03a'], errors='coerce').isna().sum()),
        'served_sac_gros_all': int(u_served.eq('Sac Gros').fillna(False).sum()),
        'served_sac_gros_positive': int(
            (u_served.eq('Sac Gros').fillna(False).to_numpy(dtype=bool) & (q_served > 0)).sum()
        ),
        'mineral_sac_gros_positive': int((classified['input_group'] == 'mineral_fertilizer').sum()),
        'sack_priced_mineral_ge20_total': int(len(sack_priced)),
        'sack_priced_mineral_gh2214': int(sack_priced['in_gh2214_reviewed'].sum()),
        'sack_priced_mineral_uncorrected_ge20': int((~sack_priced['in_gh2214_reviewed']).sum()),
        'sack_priced_mineral_uncorrected_sac_gros': int(
            (~sack_priced['in_gh2214_reviewed'] & sack_priced['on_sac_gros_use']).sum()
        ),
        'sack_priced_mineral_uncorrected_gt20': int(
            (~sack_priced['in_gh2214_reviewed'] & sack_priced['strictly_above_20x']).sum()
        ),
    }

    return {
        'counts': counts,
        'classified': classified,
        'summary_by_group': pd.crosstab(classified['input_group'], classified['classification'], margins=True),
        'summary_by_vague': pd.crosstab([classified['input_group'], classified['vague']], classified['classification'], margins=True),
        'sack_priced_mineral': sack_priced,
        'ehcvm_code2': ehcvm_code2,
        'impact': impact,
    }

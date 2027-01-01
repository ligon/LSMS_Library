"""GH #1482 pre-ruling audit: EHCVM ``Tonne``-coded ``plot_inputs`` re-measurement
and Mali-ML6-style household-report evidence-rule simulation.

Covers:
  - Item 1: ``Burkina_Faso`` (``2018-19``, ``2021-22`` Panel, and raw unserved
    ``2021-22`` Cross_Section; both ``s16b`` household ``Farm-level`` rows and
    ``s16a`` parcel rows).
  - Item 2: Non-ISA EHCVM cells (``CotedIvoire``, ``Benin``, ``Senegal``,
    ``Togo`` across ``2018-19``/``2018`` and ``2021-22``), reconciling the
    GH #1445 pre-GH #2214 baseline figures against current ``development`` and
    adding ``2021-22`` re-measurements plus CFA unit-value and dose triage.

Standalone, read-only diagnostic module.  It is intentionally NOT imported by
any framework module, country module, wave script, or ``_BUILD_TRANSFORMS``
entry, so it is expected to move no cache hash and it changes no served value.

What it can and cannot say.  It counts ``Tonne`` rows and shows how a
HYPOTHETICAL rule modelled on Mali 2017-18's ruling (which covers Mali only)
would sort them.  It does not establish that any row is miscoded or genuine:

- a missing price, reference price, area or kilogram dose reference gives the
  verdict ``indeterminate``, never ``confirmed_tonne`` and never ``kept``;
- two reports are compared only when every contributing unit is recorded and
  states the same thing (``unit_key``): blank units, catch-all units, mixed
  sack sizes and a repeated ``s16b`` line leave the pair uncompared;
- the price bands and the pooled ``p99`` dose are heuristics, and a farm area
  sums only the parcels whose area is recorded.

Ledger: ``.coder/ledger/1482-tonne-plot-inputs-burkina-nonisa.md``.
"""
from __future__ import annotations

import json
import re
import warnings
from collections.abc import Callable, Sequence
from typing import Any

import numpy as np
import pandas as pd

from . import quantity_audit, s16b_corrections, transformations
from .local_tools import get_dataframe
from .paths import countries_root


INORGANIC_CODES = frozenset({3, 4, 5, 6})
ORGANIC_CODES = frozenset({1, 2})
PHYTOSANITARY_CODES = frozenset({7, 8, 9, 10})

S16A_FERT_LETTER: dict[int, str] = {3: 'a', 4: 'b', 5: 'c', 6: 'd'}
S16A_PHYTO_LETTER: dict[int, str] = {7: 'a', 8: 'b', 9: 'c', 10: 'd'}

#: Nominal nitrogen shares matching ``transformations._NITROGEN_CONTENT`` for
#: EHCVM ``s16bq01`` inorganic fertilizer codes 3–6.
INORGANIC_N_SHARE: dict[int, float] = {
    3: 0.46,  # Urea
    4: 0.00,  # Phosphate
    5: 0.17,  # NPK / Formule unique
    6: 0.18,  # DAP / DAP et autres engrais inorganiques
}

#: Canonical served ``input`` labels corresponding to EHCVM inorganic codes 3–6.
CODE_TO_SERVED_INPUTS: dict[int, tuple[str, ...]] = {
    3: ('Urea',),
    4: ('Phosphate',),
    5: ('NPK',),
    6: ('DAP', 'DAP et autres engrais inorganiques'),
}

DEFAULT_TONNE_PRICE_RATIO_MIN = 200.0
DEFAULT_SACK_PRICE_RATIO_MIN = 15.0

#: All 11 EHCVM country-wave cells covered by GH #1482 Items 1 & 2.
#: Each tuple is ``(country, wave, s16b_rel, s16a_rel, is_served)``.
EHCVM_AUDIT_CELLS: tuple[tuple[str, str, str, str, bool], ...] = (
    ('Burkina_Faso', '2018-19', 'Burkina_Faso/2018-19/Data/s16b_me_bfa2018.dta',
     'Burkina_Faso/2018-19/Data/s16a_me_bfa2018.dta', True),
    ('Burkina_Faso', '2021-22', 'Burkina_Faso/2021-22/Data/Panel/s16b_me_bfa2021.dta',
     'Burkina_Faso/2021-22/Data/Panel/s16a_me_bfa2021.dta', True),
    ('Burkina_Faso', '2021-22_CS', 'Burkina_Faso/2021-22/Data/Cross_Section/s16b_me_bfa2021.dta',
     'Burkina_Faso/2021-22/Data/Cross_Section/s16a_me_bfa2021.dta', False),
    ('CotedIvoire', '2018-19', 'CotedIvoire/2018-19/Data/Menage/s16b_me_CIV2018.dta',
     'CotedIvoire/2018-19/Data/Menage/s16a_me_CIV2018.dta', True),
    ('CotedIvoire', '2021-22', 'CotedIvoire/2021-22/Data/s16b_me_civ2021.dta',
     'CotedIvoire/2021-22/Data/s16a_me_civ2021.dta', True),
    ('Benin', '2018-19', 'Benin/2018-19/Data/s16b_me_ben2018.dta',
     'Benin/2018-19/Data/s16a_me_ben2018.dta', True),
    ('Benin', '2021-22', 'Benin/2021-22/Data/s16b_me_ben2021.dta',
     'Benin/2021-22/Data/s16a_me_ben2021.dta', True),
    ('Senegal', '2018-19', 'Senegal/2018-19/Data/s16b_me_sen2018.dta',
     'Senegal/2018-19/Data/s16a_me_sen2018.dta', True),
    ('Senegal', '2021-22', 'Senegal/2021-22/Data/s16b_me_sen2021.dta',
     'Senegal/2021-22/Data/s16a_me_sen2021.dta', True),
    ('Togo', '2018', 'Togo/2018/Data1/s16b_me_tgo2018.dta',
     'Togo/2018/Data1/s16a_me_tgo2018.dta', True),
    ('Togo', '2021-22', 'Togo/2021-22/Data/s16b_me_tgo2021.dta',
     'Togo/2021-22/Data/s16a_me_tgo2021.dta', True),
)

COUNTERFACTUAL_MODES: tuple[str, ...] = (
    'current',
    'reunite_only',
    'ml6_price_gated',
    'ml6_strict',
    'ml6_unprotected_dose',
)


def input_group(code: Any) -> str:
    """Map an EHCVM ``s16bq01`` code onto its four-way input class."""
    c = int(code)
    if c in ORGANIC_CODES:
        return 'organic'
    if c in INORGANIC_CODES:
        return 'inorganic'
    if c in PHYTOSANITARY_CODES:
        return 'phytosanitary'
    return 'seed'


def normalize_unit_label(val: Any) -> str:
    """Normalize an EHCVM unit label for cross-section comparison.

    Preserves sack-size distinctions (e.g. ``Sac``, ``Sac(50kg)``,
    ``Sac (50 kg)``, ``Sac(100kg)``, ``Sac Gros``) while canonicalizing
    metric/common labels (``Tonne``, ``Kg``, ``Gramme``, ``Litre``,
    ``Charrette``).
    """
    if pd.isna(val):
        return ''
    s = str(val).strip()
    if not s:
        return ''
    low = re.sub(r'^\d+\s*[.\-]\s*', '', s.lower())  # a leading menu code
    if low in {'tonne', 'tonnes'}:
        return 'Tonne'
    if low in {'kg', 'kilogramme', 'kilogram', 'quilograma'} or low.startswith('kilo'):
        return 'Kg'
    if low.startswith('gram') or low == 'g':
        return 'Gramme'
    if low.startswith('litre') or low in {'l', 'litres'}:
        return 'Litre'
    if 'charret' in low:
        return 'Charrette'
    return s


def unit_key(unit: str) -> str:
    """Comparison key of a normalized unit: case and spacing only.

    ``Sac (50 kg)`` and ``Sac(50kg)`` agree; ``Sac`` and ``Sac(50kg)`` do not.
    A blank or catch-all unit has no key (``''``) and matches nothing, itself
    included.
    """
    low = re.sub(r'\s+', '', str(unit).lower())
    return '' if low.startswith(('autre', 'outro')) else low


def _key_series(frame: pd.DataFrame, col: str) -> pd.Series:
    """Preserve string synthetic keys (e.g. ``'syn_hh_01'``) or normalize numeric keys."""
    s = frame[col]
    if pd.api.types.is_numeric_dtype(s.dtype):
        num = pd.to_numeric(s, errors='coerce')
        if num.dropna().apply(lambda x: float(x).is_integer()).all():
            return num.astype('Int64')
        return num
    return s.astype('string')


def _parcel_area_array(s16a_codes: pd.DataFrame, s16a_labels: pd.DataFrame | None) -> np.ndarray:
    """Parcel area in hectares, modelled on the EHCVM ``plot_features_for_wave``.

    Not compared with the served areas, and the country scripts differ in
    detail.  Applies three of their rules:
      1. Filter ``s16aq02.notna() & s16aq03.notna()`` when those columns are
         present so non-farming placeholder rows contribute ``NaN``.
      2. Prefer GPS area ``s16aq47`` only where ``s16aq45 == 1`` (defaulting to
         ``1`` only when ``s16aq45`` is absent in synthetic fixtures) and
         ``s16aq47`` is present; otherwise use farmer estimate ``s16aq09a``
         converted via ``s16aq09b`` (``1 = ha``, ``2 = m^2``).
      3. Apply GH #327's ``(area > 0) & (area <= 1000.0)`` hectare plausibility
         clamp so non-positive or square-meter ``s16aq47 > 1000`` values become
         ``NaN`` rather than being treated as hectares.
    """
    n = len(s16a_codes)
    valid_parcel = np.ones(n, dtype=bool)
    if 's16aq02' in s16a_codes.columns:
        valid_parcel &= s16a_codes['s16aq02'].notna().to_numpy(dtype=bool)
    if 's16aq03' in s16a_codes.columns:
        valid_parcel &= s16a_codes['s16aq03'].notna().to_numpy(dtype=bool)

    q09a = (pd.to_numeric(s16a_codes['s16aq09a'], errors='coerce').to_numpy(dtype=float)
            if 's16aq09a' in s16a_codes.columns else np.full(n, np.nan))
    c09b = (pd.to_numeric(s16a_codes['s16aq09b'], errors='coerce').to_numpy(dtype=float)
            if 's16aq09b' in s16a_codes.columns else np.full(n, np.nan))
    q47 = (pd.to_numeric(s16a_codes['s16aq47'], errors='coerce').to_numpy(dtype=float)
           if 's16aq47' in s16a_codes.columns else np.full(n, np.nan))
    if 's16aq45' in s16a_codes.columns:
        gps_measured = pd.to_numeric(s16a_codes['s16aq45'], errors='coerce').to_numpy(dtype=float) == 1
    else:
        gps_measured = np.ones(n, dtype=bool)

    est = np.full(n, np.nan, dtype=float)
    if s16a_labels is not None and 's16aq09b' in s16a_labels.columns:
        u09b = s16a_labels['s16aq09b'].astype('string').str.strip().str.lower().fillna('')
        is_ha = u09b.str.contains('hect', regex=False).to_numpy(dtype=bool)
        is_m2 = (
            u09b.str.contains('carr', regex=False)
            | u09b.str.contains('m2', regex=False)
            | u09b.str.contains('m²', regex=False)
        ).to_numpy(dtype=bool)
        est = np.where(is_ha, q09a, np.where(is_m2, q09a / 10000.0, np.nan))
    est = np.where(np.isnan(est), np.where(c09b == 1, q09a, np.where(c09b == 2, q09a / 10000.0, np.nan)), est)

    use_gps = gps_measured & np.isfinite(q47)
    area = np.where(use_gps, q47, est)
    plausible = valid_parcel & np.isfinite(area) & (area > 0.0) & (area <= 1000.0)
    return np.where(plausible, area, np.nan)


def compute_farm_area_ha(
    s16a_codes: pd.DataFrame,
    s16a_labels: pd.DataFrame | None = None,
) -> pd.Series:
    """Household total cultivated area in hectares from ``s16a``, indexed by ``(grappe, menage)``."""
    if s16a_codes is None or s16a_codes.empty:
        idx = pd.MultiIndex.from_arrays([[], []], names=['grappe', 'menage'])
        return pd.Series(dtype='float64', index=idx, name='farm_area_ha')
    area = _parcel_area_array(s16a_codes, s16a_labels)
    work = pd.DataFrame({
        'grappe': _key_series(s16a_codes, 'grappe').to_numpy(),
        'menage': _key_series(s16a_codes, 'menage').to_numpy(),
        'area_ha': area,
    })
    return work.groupby(['grappe', 'menage'])['area_ha'].sum(min_count=1).rename('farm_area_ha')


def compute_parcel_area_ha(
    s16a_codes: pd.DataFrame,
    s16a_labels: pd.DataFrame | None = None,
) -> pd.Series:
    """Parcel area in hectares aligned to ``s16a_codes.index``."""
    if s16a_codes is None or s16a_codes.empty:
        return pd.Series(dtype='float64', name='parcel_area_ha')
    return pd.Series(_parcel_area_array(s16a_codes, s16a_labels), index=s16a_codes.index, name='parcel_area_ha')


def aggregate_s16a_inputs(
    s16a_codes: pd.DataFrame,
    s16a_labels: pd.DataFrame,
) -> pd.DataFrame:
    """Aggregate positive ``s16a`` parcel applications per ``(grappe, menage, code)``.

    Covers inorganic fertilizers (``s16aq29{a..d}1/2`` -> codes 3–6),
    and phytosanitary products (``s16aq31{a..d}1/2`` -> codes 7–10).  The
    parcel manure question (``s16aq24a/b``) does not say which of the two
    organic codes it is about, so it is compared with neither.

    ``p_unit`` is the group's unit when every contributing line records one and
    they agree by :func:`unit_key`; otherwise it is blank and the sum is not a
    quantity of anything.
    """
    empty_idx = pd.MultiIndex.from_arrays([[], [], []], names=['grappe', 'menage', 'code'])
    if s16a_codes is None or s16a_codes.empty:
        return pd.DataFrame(columns=['p_sum', 'p_unit', 'p_n'], index=empty_idx)

    g_all = _key_series(s16a_codes, 'grappe')
    m_all = _key_series(s16a_codes, 'menage')
    parts: list[pd.DataFrame] = []

    for mapping, prefix in ((S16A_FERT_LETTER, 's16aq29'), (S16A_PHYTO_LETTER, 's16aq31')):
        for code, letter in mapping.items():
            qc, uc = f'{prefix}{letter}1', f'{prefix}{letter}2'
            if qc not in s16a_codes.columns or uc not in s16a_labels.columns:
                continue
            q = pd.to_numeric(s16a_codes[qc], errors='coerce')
            mask = q > 0
            if not mask.any():
                continue
            parts.append(pd.DataFrame({
                'grappe': g_all.loc[mask].to_numpy(),
                'menage': m_all.loc[mask].to_numpy(),
                'code': code,
                'pq': q.loc[mask].to_numpy(dtype=float),
                'pu': s16a_labels.loc[mask, uc].map(normalize_unit_label).to_numpy(),
            }))

    if not parts:
        return pd.DataFrame(columns=['p_sum', 'p_unit', 'p_n'], index=empty_idx)
    df = pd.concat(parts, ignore_index=True)
    return df.groupby(['grappe', 'menage', 'code']).agg(
        p_sum=('pq', 'sum'),
        p_unit=('pu', lambda s: s.iloc[0] if (len({unit_key(x) for x in s}) == 1
                                              and unit_key(s.iloc[0])) else ''),
        p_n=('pq', 'size'),
    )


def compute_kg_purchase_median_cfa(
    s16b_codes: pd.DataFrame,
    s16b_labels: pd.DataFrame,
    *,
    inorganic_only: bool = True,
) -> tuple[float, int]:
    """Wave median CFA/kg from applied ``s16bq09b == Kg`` purchases."""
    app = pd.to_numeric(s16b_codes['s16bq02'], errors='coerce') == 1
    codes = pd.to_numeric(s16b_codes['s16bq01'], errors='coerce')
    p_flag = pd.to_numeric(s16b_codes['s16bq08'], errors='coerce') == 1
    qp = pd.to_numeric(s16b_codes['s16bq09a'], errors='coerce')
    vp = pd.to_numeric(s16b_codes['s16bq09c'], errors='coerce')
    up = s16b_labels['s16bq09b'].map(normalize_unit_label)
    mask = app & p_flag & up.eq('Kg') & (qp > 0) & (vp > 0)
    if inorganic_only:
        mask = mask & codes.isin(INORGANIC_CODES)
    if not mask.any():
        return float('nan'), 0
    ratios = (vp.loc[mask] / qp.loc[mask]).dropna()
    return float(ratios.median()), int(len(ratios))


def _dose_verdict(dose: float, threshold: float) -> tuple[str, str]:
    """Verdict of the dose step; a missing side is ``indeterminate``."""
    if not np.isfinite(dose):
        return 'indeterminate', 'no_area'
    if not np.isfinite(threshold):
        return 'indeterminate', 'no_kg_dose_reference'
    if dose > threshold:
        return 'withheld', 'dose_exceeds_p99_kg'
    return 'kept', 'dose_within_p99_kg'


def classify_s16b_tonne_rows(
    s16b_codes: pd.DataFrame,
    s16b_labels: pd.DataFrame,
    s16a_codes: pd.DataFrame | None = None,
    s16a_labels: pd.DataFrame | None = None,
    *,
    scope: str = 'inorganic',
    price_gate_tonne_anchor: bool = True,
    tonne_price_ratio_min: float = DEFAULT_TONNE_PRICE_RATIO_MIN,
    sack_price_ratio_min: float = DEFAULT_SACK_PRICE_RATIO_MIN,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Apply an ML6-style household-own-report + ``p99(Kg dose)`` triage rule to ``s16b`` ``Tonne`` rows.

    Parameters
    ----------
    scope : {'inorganic', 'all'}
        ``'inorganic'`` restricts classification and the ``p99(Kg dose)``
        reference to inorganic fertilizers (codes 3–6); ``'all'`` classifies
        all positive ``Tonne`` rows using each input group's own ``p99(Kg dose)``.
    price_gate_tonne_anchor : bool, default True
        When True, a ``Tonne`` purchase anchor shields a row from Step 2 dose
        withholding ONLY if its implied purchase unit-value
        ``s16bq09c / s16bq09a`` is at least ``tonne_price_ratio_min`` times the
        wave median CFA/kg (a tonne-like price).  When False, any exact
        ``Tonne`` anchor shields the row (strict Mali ML6 quantity identity).

    Under the price gate the price read is that of the purchase that MATCHES
    the reported amount.  A ``Tonne`` repeated in a gift or parcel report, or a
    matching purchase with no usable price, is ``indeterminate``.
    """
    if scope not in {'inorganic', 'all'}:
        raise ValueError(f'scope must be "inorganic" or "all", got {scope!r}')

    hh_area = compute_farm_area_ha(s16a_codes, s16a_labels) if s16a_codes is not None else pd.Series(dtype='float64')
    p_agg = (aggregate_s16a_inputs(s16a_codes, s16a_labels)
             if (s16a_codes is not None and s16a_labels is not None) else pd.DataFrame())
    med_cfa_kg, med_cfa_kg_n = compute_kg_purchase_median_cfa(
        s16b_codes, s16b_labels, inorganic_only=(scope == 'inorganic')
    )

    app = pd.to_numeric(s16b_codes['s16bq02'], errors='coerce') == 1
    work = pd.DataFrame({
        'record_1based': np.arange(1, len(s16b_codes) + 1, dtype=int),
        'grappe': _key_series(s16b_codes, 'grappe').to_numpy(),
        'menage': _key_series(s16b_codes, 'menage').to_numpy(),
        'code': pd.to_numeric(s16b_codes['s16bq01'], errors='coerce').astype('Int64').to_numpy(),
        'q': pd.to_numeric(s16b_codes['s16bq03a'], errors='coerce').to_numpy(dtype=float),
        'u': s16b_labels['s16bq03b'].map(normalize_unit_label).to_numpy(),
        'g_flag': (pd.to_numeric(s16b_codes['s16bq05'], errors='coerce') == 1).to_numpy(dtype=bool)
                  if 's16bq05' in s16b_codes.columns else np.zeros(len(s16b_codes), dtype=bool),
        'qg': pd.to_numeric(s16b_codes['s16bq07a'], errors='coerce').to_numpy(dtype=float)
              if 's16bq07a' in s16b_codes.columns else np.full(len(s16b_codes), np.nan),
        'ug': s16b_labels['s16bq07b'].map(normalize_unit_label).to_numpy()
              if 's16bq07b' in s16b_labels.columns else np.full(len(s16b_codes), ''),
        'p_flag': (pd.to_numeric(s16b_codes['s16bq08'], errors='coerce') == 1).to_numpy(dtype=bool)
                  if 's16bq08' in s16b_codes.columns else np.zeros(len(s16b_codes), dtype=bool),
        'qp': pd.to_numeric(s16b_codes['s16bq09a'], errors='coerce').to_numpy(dtype=float)
              if 's16bq09a' in s16b_codes.columns else np.full(len(s16b_codes), np.nan),
        'up': s16b_labels['s16bq09b'].map(normalize_unit_label).to_numpy()
              if 's16bq09b' in s16b_labels.columns else np.full(len(s16b_codes), ''),
        'vp': pd.to_numeric(s16b_codes['s16bq09c'], errors='coerce').to_numpy(dtype=float)
              if 's16bq09c' in s16b_codes.columns else np.full(len(s16b_codes), np.nan),
    }).loc[app.to_numpy()].copy()

    work['input_group'] = [input_group(c) if pd.notna(c) else 'unknown' for c in work['code']]
    work['farm_area_ha'] = [
        float(hh_area.get((g, m), np.nan)) if not hh_area.empty else np.nan
        for g, m in zip(work['grappe'], work['menage'])
    ]

    if scope == 'inorganic':
        work = work.loc[work['code'].isin(INORGANIC_CODES)].copy()

    # Compute wave p99(Kg dose) per input_group (for 'inorganic', one pooled threshold)
    p99_by_group: dict[str, tuple[int, float, float]] = {}
    kg_base = work.loc[work['u'].eq('Kg') & (work['q'] > 0) & (work['farm_area_ha'] > 0)]
    for grp, gsub in kg_base.groupby('input_group'):
        doses = gsub['q'] / gsub['farm_area_ha']
        p99_by_group[str(grp)] = (int(len(doses)), float(doses.median()), float(doses.quantile(0.99)))

    tonne = work.loc[work['u'].eq('Tonne') & (work['q'] > 0)].copy()

    rows: list[dict[str, Any]] = []
    for r in tonne.itertuples(index=False):
        code_int = int(r.code)
        anchors: list[tuple[str, str]] = []
        if r.p_flag and np.isfinite(r.qp) and r.qp > 0 and unit_key(r.up) and np.isclose(r.q, r.qp, rtol=0, atol=1e-6):
            anchors.append(('purchase', str(r.up)))
        if r.g_flag and np.isfinite(r.qg) and r.qg > 0 and unit_key(r.ug) and np.isclose(r.q, r.qg, rtol=0, atol=1e-6):
            anchors.append(('gift', str(r.ug)))
        pkey = (r.grappe, r.menage, code_int)
        if not p_agg.empty and pkey in p_agg.index:
            pa = p_agg.loc[pkey]
            if pa['p_unit'] and np.isclose(r.q, float(pa['p_sum']), rtol=0, atol=1e-6):
                anchors.append(('s16a', str(pa['p_unit'])))

        # keyed by spelling-insensitive unit; keep the first label seen
        non_tonne_units = {}
        for _, u in anchors:
            if u != 'Tonne':
                non_tonne_units.setdefault(unit_key(u), u)
        has_tonne_anchor = any(u == 'Tonne' for _, u in anchors)
        tonne_purchase_matches = ('purchase', 'Tonne') in anchors

        cfa_per_unit = (float(r.vp) / float(r.qp)) if (r.p_flag and np.isfinite(r.qp) and r.qp > 0 and np.isfinite(r.vp) and r.vp > 0) else np.nan
        price_ratio = (cfa_per_unit / med_cfa_kg) if (np.isfinite(cfa_per_unit) and np.isfinite(med_cfa_kg) and med_cfa_kg > 0) else np.nan
        if not np.isfinite(cfa_per_unit):
            price_band = 'no_price'
        elif not np.isfinite(price_ratio):
            price_band = 'no_reference'
        elif price_ratio >= tonne_price_ratio_min:
            price_band = 'tonne_priced'
        elif price_ratio >= sack_price_ratio_min:
            price_band = 'sack_priced'
        else:
            price_band = 'kg_priced'

        ha = float(r.farm_area_ha)
        dose = (float(r.q) * 1000.0 / ha) if (np.isfinite(ha) and ha > 0) else np.nan
        kg_n, _, thr = p99_by_group.get(str(r.input_group), (0, np.nan, np.nan))

        target_unit: str | None = None
        if len(non_tonne_units) == 1 and not has_tonne_anchor:
            verdict = 'reunited'
            target_unit = next(iter(non_tonne_units.values()))
            reason = 'exact_own_report_unit'
        else:
            tonne_only = has_tonne_anchor and not non_tonne_units
            if tonne_only and not price_gate_tonne_anchor:
                verdict, reason = 'confirmed_tonne', 'tonne_anchor_repeated'
            elif tonne_only and tonne_purchase_matches and price_band == 'tonne_priced':
                verdict, reason = 'confirmed_tonne', 'tonne_anchor_price_confirmed'
            elif tonne_only and tonne_purchase_matches and price_band in {'no_price', 'no_reference'}:
                verdict, reason = 'indeterminate', f'tonne_anchor_{price_band}'
            elif tonne_only and not tonne_purchase_matches:
                verdict, reason = 'indeterminate', 'tonne_anchor_unpriced_report'
            else:
                verdict, reason = _dose_verdict(dose, thr)

        rows.append({
            'record_1based': int(r.record_1based),
            'grappe': r.grappe,
            'menage': r.menage,
            'code': code_int,
            'input_group': str(r.input_group),
            'q': float(r.q),
            'p_flag': bool(r.p_flag),
            'qp': float(r.qp) if np.isfinite(r.qp) else np.nan,
            'up': str(r.up),
            'vp': float(r.vp) if np.isfinite(r.vp) else np.nan,
            'cfa_per_unit': cfa_per_unit,
            'price_ratio_to_kg_med': price_ratio,
            'price_band': price_band,
            'farm_area_ha': ha,
            'dose_kg_ha': dose,
            'p99_kg_dose': thr,
            'kg_dose_n': kg_n,
            'anchor_sources': ';'.join(f'{src}:{u}' for src, u in anchors),
            'has_tonne_anchor': bool(has_tonne_anchor),
            'target_unit': target_unit,
            'verdict': verdict,
            'reason': reason,
        })

    cols = [
        'record_1based', 'grappe', 'menage', 'code', 'input_group', 'q',
        'p_flag', 'qp', 'up', 'vp', 'cfa_per_unit', 'price_ratio_to_kg_med',
        'price_band', 'farm_area_ha', 'dose_kg_ha', 'p99_kg_dose', 'kg_dose_n',
        'anchor_sources', 'has_tonne_anchor', 'target_unit', 'verdict', 'reason',
    ]
    out = pd.DataFrame(rows, columns=cols)

    doses = out['dose_kg_ha'].dropna()
    up_tonne = out.loc[out['up'].eq('Tonne')]
    inorg_ref = p99_by_group.get('inorganic', (0, np.nan, np.nan))
    summary: dict[str, Any] = {
        'scope': scope,
        'price_gate_tonne_anchor': bool(price_gate_tonne_anchor),
        'n_tonne_pos': int(len(out)),
        'kg_dose_n': int(inorg_ref[0]),
        'kg_dose_median': float(inorg_ref[1]),
        'kg_dose_p99': float(inorg_ref[2]),
        'p99_by_group': p99_by_group,
        'med_cfa_per_kg': med_cfa_kg,
        'med_cfa_per_kg_n': med_cfa_kg_n,
        'n_reunited': int(out['verdict'].eq('reunited').sum()),
        'reunited_units': out.loc[out['verdict'].eq('reunited'), 'target_unit'].value_counts().to_dict(),
        'n_confirmed_tonne': int(out['verdict'].eq('confirmed_tonne').sum()),
        'n_withheld': int(out['verdict'].eq('withheld').sum()),
        'n_kept': int(out['verdict'].eq('kept').sum()),
        'n_indeterminate': int(out['verdict'].eq('indeterminate').sum()),
        'indeterminate_reasons': out.loc[out['verdict'].eq('indeterminate'), 'reason'].value_counts().to_dict(),
        'n_up_tonne': int(len(up_tonne)),
        'up_tonne_price_bands': up_tonne['price_band'].value_counts().to_dict(),
        'up_tonne_median_cfa': float(up_tonne['cfa_per_unit'].median()) if up_tonne['cfa_per_unit'].notna().any() else float('nan'),
        'tonne_dose_min': float(doses.min()) if len(doses) else float('nan'),
        'tonne_dose_p50': float(doses.median()) if len(doses) else float('nan'),
        'tonne_dose_p90': float(doses.quantile(0.90)) if len(doses) else float('nan'),
        'tonne_dose_max': float(doses.max()) if len(doses) else float('nan'),
    }
    return out, summary


def classify_s16a_parcel_tonne_rows(
    s16a_codes: pd.DataFrame,
    s16a_labels: pd.DataFrame,
    s16b_codes: pd.DataFrame,
    s16b_labels: pd.DataFrame,
    *,
    price_gate_tonne_anchor: bool = True,
    tonne_price_ratio_min: float = DEFAULT_TONNE_PRICE_RATIO_MIN,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Apply the Mali-ML6 (``A6 c``) parcel-level rule to EHCVM ``s16a`` ``Tonne`` rows.

    Compares each household x inorganic fertilizer's positive ``s16a`` parcel
    amounts (``s16aq29{a..d}1/2``) against the household's own ``s16b`` used
    (``s16bq03a/b``) or purchased (``s16bq09a/b``) report, then applies the
    wave's parcel-level ``p99(Kg dose)`` withholding threshold to unsettled
    ``Tonne`` parcel rows.

    The household amount is comparable with a parcel sum only if the household
    has ONE applied ``s16b`` line for the product and every parcel line is
    either ``Tonne`` or in the household's unit.  Nothing requires the two
    reports to be equal (Burkina Faso ``CONTENTS.org``), so equality is
    evidence and inequality is not.
    """
    area = compute_parcel_area_ha(s16a_codes, s16a_labels)
    med_cfa_kg, _ = compute_kg_purchase_median_cfa(s16b_codes, s16b_labels, inorganic_only=True)

    # Build household x input s16b anchor table (inorganic applied rows only)
    app = (
        (pd.to_numeric(s16b_codes['s16bq02'], errors='coerce') == 1)
        & pd.to_numeric(s16b_codes['s16bq01'], errors='coerce').isin(INORGANIC_CODES)
    )
    b_g = _key_series(s16b_codes, 'grappe')
    b_m = _key_series(s16b_codes, 'menage')
    b_anchors: dict[tuple[Any, Any, int], dict[str, Any]] = {}
    repeated: set[tuple[Any, Any, int]] = set()
    for idx in s16b_codes.index[app]:
        code_v = int(pd.to_numeric(s16b_codes.at[idx, 's16bq01'], errors='coerce'))
        key = (b_g.at[idx], b_m.at[idx], code_v)
        if key in b_anchors:
            repeated.add(key)
        q03 = pd.to_numeric(s16b_codes.at[idx, 's16bq03a'], errors='coerce')
        u03 = normalize_unit_label(s16b_labels.at[idx, 's16bq03b'])
        p_ok = pd.to_numeric(s16b_codes.at[idx, 's16bq08'], errors='coerce') == 1 if 's16bq08' in s16b_codes.columns else False
        q09 = pd.to_numeric(s16b_codes.at[idx, 's16bq09a'], errors='coerce') if p_ok and 's16bq09a' in s16b_codes.columns else np.nan
        u09 = normalize_unit_label(s16b_labels.at[idx, 's16bq09b']) if p_ok and 's16bq09b' in s16b_labels.columns else ''
        v09 = pd.to_numeric(s16b_codes.at[idx, 's16bq09c'], errors='coerce') if p_ok and 's16bq09c' in s16b_codes.columns else np.nan
        b_anchors[key] = dict(q03=float(q03) if pd.notna(q03) else np.nan, u03=u03,
                              q09=float(q09) if pd.notna(q09) else np.nan, u09=u09,
                              v09=float(v09) if pd.notna(v09) else np.nan)

    for key in repeated:
        del b_anchors[key]

    # Extract all positive s16a inorganic parcel rows
    a_g = _key_series(s16a_codes, 'grappe')
    a_m = _key_series(s16a_codes, 'menage')
    f_col = _key_series(s16a_codes, 's16aq02') if 's16aq02' in s16a_codes.columns else pd.Series(pd.NA, index=s16a_codes.index)
    p_col = _key_series(s16a_codes, 's16aq03') if 's16aq03' in s16a_codes.columns else pd.Series(pd.NA, index=s16a_codes.index)

    recs: list[dict[str, Any]] = []
    for code, let in S16A_FERT_LETTER.items():
        qc, uc = f's16aq29{let}1', f's16aq29{let}2'
        if qc not in s16a_codes.columns or uc not in s16a_labels.columns:
            continue
        q = pd.to_numeric(s16a_codes[qc], errors='coerce')
        mask = q > 0
        for idx in s16a_codes.index[mask]:
            u_norm = normalize_unit_label(s16a_labels.at[idx, uc])
            fv, pv = f_col.at[idx], p_col.at[idx]
            plot_id = f'{fv}_{pv}' if (pd.notna(fv) and pd.notna(pv)) else f'rec_{int(idx) + 1}'
            recs.append({
                'record_1based': int(idx) + 1,
                'grappe': a_g.at[idx],
                'menage': a_m.at[idx],
                'plot_id': plot_id,
                'code': code,
                'q': float(q.at[idx]),
                'u': u_norm,
                'parcel_area_ha': float(area.at[idx]) if pd.notna(area.at[idx]) else np.nan,
            })

    rdf = pd.DataFrame(recs)
    if rdf.empty:
        return rdf, {'n_tonne_pos': 0, 'kg_dose_n': 0, 'kg_dose_p99': float('nan'),
                     'n_reunited': 0, 'n_confirmed_tonne': 0, 'n_withheld': 0, 'n_kept': 0,
                     'n_indeterminate': 0}

    kg_rows = rdf.loc[rdf['u'].eq('Kg') & (rdf['q'] > 0) & (rdf['parcel_area_ha'] > 0)]
    kg_doses = kg_rows['q'] / kg_rows['parcel_area_ha']
    p99 = float(kg_doses.quantile(0.99)) if len(kg_doses) else float('nan')

    groups = {k: (float(g['q'].sum()), {unit_key(u) for u in g['u']})
              for k, g in rdf.groupby(['grappe', 'menage', 'code'])}

    tonne = rdf.loc[rdf['u'].eq('Tonne')].copy()
    out_rows: list[dict[str, Any]] = []
    for r in tonne.itertuples(index=False):
        key = (r.grappe, r.menage, int(r.code))
        total, keys = groups[key]
        anc = b_anchors.get(key)

        def _match_anchor(aq: float, au: str) -> str | None:
            if not (np.isfinite(aq) and aq > 0 and unit_key(au)):
                return None
            if keys <= {'tonne', unit_key(au)} and np.isclose(total, aq, rtol=0, atol=1e-6):
                return au
            return None

        used_hit = _match_anchor(anc['q03'], anc['u03']) if anc else None
        bought_hit = _match_anchor(anc['q09'], anc['u09']) if anc else None
        agree = (used_hit is None) or (bought_hit is None) or (unit_key(used_hit) == unit_key(bought_hit))
        anchor_u = (used_hit or bought_hit) if agree else None

        # Unit value of the household's own purchase, whether or not it matches
        s16b_u03 = anc['u03'] if anc else ''
        s16b_q03 = anc['q03'] if anc else np.nan
        s16b_uv = (anc['v09'] / anc['q09']) if (anc and np.isfinite(anc['v09']) and anc['v09'] > 0 and np.isfinite(anc['q09']) and anc['q09'] > 0) else np.nan
        s16b_tonne_priced = bool(
            anc and anc['u09'] == 'Tonne' and np.isfinite(s16b_uv) and np.isfinite(med_cfa_kg)
            and med_cfa_kg > 0 and (s16b_uv / med_cfa_kg) >= tonne_price_ratio_min
        )

        dose = (r.q * 1000.0 / r.parcel_area_ha) if (np.isfinite(r.parcel_area_ha) and r.parcel_area_ha > 0) else np.nan
        target_unit: str | None = None
        if anchor_u is not None and anchor_u != 'Tonne':
            verdict = 'reunited'
            target_unit = anchor_u
            reason = 'exact_s16b_sum_match'
        elif anchor_u == 'Tonne' and not price_gate_tonne_anchor:
            verdict, reason = 'confirmed_tonne', 's16b_tonne_exact_match'
        elif anchor_u == 'Tonne' and bought_hit is None:
            verdict, reason = 'indeterminate', 'tonne_match_unpriced_report'
        elif anchor_u == 'Tonne' and s16b_tonne_priced:
            verdict, reason = 'confirmed_tonne', 's16b_tonne_exact_match_priced'
        elif anchor_u == 'Tonne' and not (np.isfinite(s16b_uv) and np.isfinite(med_cfa_kg)):
            verdict, reason = 'indeterminate', 'tonne_match_no_price_or_reference'
        else:
            verdict, reason = _dose_verdict(dose, p99)

        out_rows.append({
            'record_1based': int(r.record_1based),
            'grappe': r.grappe,
            'menage': r.menage,
            'plot_id': r.plot_id,
            'code': int(r.code),
            'q': float(r.q),
            'parcel_area_ha': float(r.parcel_area_ha),
            'dose_kg_ha': dose,
            'p99_kg_dose': p99,
            's16b_q03': s16b_q03,
            's16b_u03': s16b_u03,
            's16b_tonne_priced': s16b_tonne_priced,
            'target_unit': target_unit,
            'verdict': verdict,
            'reason': reason,
        })

    out = pd.DataFrame(out_rows)
    summary = {
        'n_tonne_pos': int(len(out)),
        'kg_dose_n': int(len(kg_doses)),
        'kg_dose_median': float(kg_doses.median()) if len(kg_doses) else float('nan'),
        'kg_dose_p99': p99,
        'n_reunited': int(out['verdict'].eq('reunited').sum()) if len(out) else 0,
        'reunited_units': out.loc[out['verdict'].eq('reunited'), 'target_unit'].value_counts().to_dict() if len(out) else {},
        'n_confirmed_tonne': int(out['verdict'].eq('confirmed_tonne').sum()) if len(out) else 0,
        'n_withheld': int(out['verdict'].eq('withheld').sum()) if len(out) else 0,
        'n_kept': int(out['verdict'].eq('kept').sum()) if len(out) else 0,
        'n_indeterminate': int(out['verdict'].eq('indeterminate').sum()) if len(out) else 0,
        'indeterminate_reasons': (out.loc[out['verdict'].eq('indeterminate'), 'reason'].value_counts().to_dict()
                                  if len(out) else {}),
    }
    return out, summary


def summarize_site_q_on_tonne(
    df: pd.DataFrame,
    *,
    country: str,
    wave: str,
    column: str = 'Quantity',
) -> dict[str, Any]:
    """Run production Site Q on *df* and count the ``Tonne`` rows it names.

    It reports the outcome beside pooled descriptive statistics.  It does not
    say WHY a row is not named: the screen judges each row against its own
    reference cell on a ladder this function does not trace, so
    ``tonne_max_over_p90`` is not the ratio it used.  Silence clears nothing.
    """
    reports = quantity_audit.audit_quantities(df, column, country=country, table='plot_inputs')
    tonne_flagged = 0
    total_flagged = 0
    for rep in reports:
        if rep.get('wave') not in (None, wave):
            continue
        offs = rep.get('offenders', [])
        total_flagged += len(offs)
        tonne_flagged += sum(1 for o in offs if normalize_unit_label(o.get('u')) == 'Tonne')

    flat = df.reset_index()
    if 't' in flat.columns:
        flat = flat.loc[flat['t'].astype('string').eq(wave)]
    u_norm = flat['u'].map(normalize_unit_label) if 'u' in flat.columns else pd.Series('', index=flat.index)
    q = pd.to_numeric(flat[column], errors='coerce') if column in flat.columns else pd.Series(np.nan, index=flat.index)
    pos_t = q.loc[u_norm.eq('Tonne') & (q > 0)]
    n_pos = int(len(pos_t))
    p90 = float(pos_t.quantile(0.90)) if n_pos else float('nan')
    q_max = float(pos_t.max()) if n_pos else float('nan')
    max_ratio = float(q_max / p90) if (np.isfinite(q_max) and np.isfinite(p90) and p90 > 0) else float('nan')

    if n_pos == 0:
        outcome = 'no_tonne_rows'
    else:
        outcome = 'flagged' if tonne_flagged else 'not_flagged'

    return {
        'country': country,
        'wave': wave,
        'column': column,
        'tonne_n_pos': n_pos,
        'tonne_p90': p90,
        'tonne_max': q_max,
        'tonne_max_over_p90': max_ratio,
        'site_q_total_flagged': total_flagged,
        'site_q_tonne_flagged': tonne_flagged,
        'outcome': outcome,
    }


def _updated_id_map(country: str, wave: str) -> dict[str, str]:
    path = countries_root() / country / '_' / 'updated_ids.json'
    if not path.exists():
        return {}
    data = json.loads(path.read_text(encoding='utf-8'))
    if wave in data and isinstance(data[wave], dict):
        return {str(k): str(v) for k, v in data[wave].items()}
    if all(isinstance(v, str) for v in data.values()):
        return {str(k): str(v) for k, v in data.items()}
    return {}


def make_served_id_resolver(country: str, wave: str) -> Callable[[Any, Any], str]:
    """Return ``(grappe, menage) -> served_i`` matching ``plot_inputs``."""
    umap = _updated_id_map(country, wave)

    def _resolve(grappe: Any, menage: Any) -> str:
        nid = s16b_corrections._native_id(country, wave, grappe, menage)
        return umap.get(nid, nid)

    return _resolve


def apply_s16b_ml6_counterfactual(
    served_wave_pi: pd.DataFrame,
    classified_s16b: pd.DataFrame,
    *,
    mode: str,
    id_resolver: Callable[[Any, Any], str],
    farm_level_only: bool = True,
) -> pd.DataFrame:
    """Return a non-mutated counterfactual copy of *served_wave_pi* under *mode*.

    Modes:
      - ``'current'``: unchanged copy.
      - ``'reunite_only'``: switch ``u`` to ``target_unit`` on ``reunited`` rows.
      - ``'ml6_price_gated'``: switch ``u`` on ``reunited``; set ``Quantity=NaN``
        on rows with ``verdict == 'withheld'`` (expects ``classified_s16b`` built
        with ``price_gate_tonne_anchor=True``).
      - ``'ml6_strict'``: switch ``u`` on ``reunited``; set ``Quantity=NaN`` on
        rows with ``verdict == 'withheld'`` (un-gated Tonne anchor).
      - ``'ml6_unprotected_dose'``: switch ``u`` on ``reunited``; set
        ``Quantity=NaN`` on ALL non-reunited rows whose ``dose_kg_ha > p99_kg_dose``.
    """
    if mode not in COUNTERFACTUAL_MODES:
        raise ValueError(f'unknown mode {mode!r}; expected one of {COUNTERFACTUAL_MODES}')

    idx_names = list(served_wave_pi.index.names)
    df = served_wave_pi.reset_index().copy()
    if mode == 'current' or classified_s16b.empty:
        out = df.set_index(idx_names)
        out.attrs = dict(served_wave_pi.attrs)
        return out

    has_plot = 'plot_id' in df.columns
    is_hh = df['plot_id'].astype('string').eq('Farm-level') if (has_plot and farm_level_only) else pd.Series(True, index=df.index)
    is_tonne = df['u'].astype('string').map(normalize_unit_label).eq('Tonne')
    i_str = df['i'].astype('string')
    inp_str = df['input'].astype('string')
    q_num = pd.to_numeric(df['Quantity'], errors='coerce')

    # Convert u to object/string before editing so categoricals don't reject new labels
    u_col = df['u'].astype('string')

    for r in classified_s16b.itertuples(index=False):
        action = None
        new_u = None
        if r.verdict == 'reunited':
            action = 'reunite'
            new_u = str(r.target_unit)
        elif mode in {'ml6_price_gated', 'ml6_strict'} and r.verdict == 'withheld':
            action = 'withhold'
        elif mode == 'ml6_unprotected_dose' and r.verdict != 'reunited':
            if np.isfinite(r.dose_kg_ha) and np.isfinite(r.p99_kg_dose) and r.dose_kg_ha > r.p99_kg_dose:
                action = 'withhold'
        if action is None:
            continue

        target_i = id_resolver(r.grappe, r.menage)
        valid_inputs = CODE_TO_SERVED_INPUTS.get(int(r.code), ())
        hit = np.flatnonzero(
            is_hh.to_numpy()
            & is_tonne.to_numpy()
            & i_str.eq(target_i).to_numpy()
            & inp_str.isin(valid_inputs).to_numpy()
            & np.isclose(q_num.to_numpy(dtype=float, na_value=np.nan), float(r.q), rtol=0, atol=1e-6)
        )
        if len(hit) != 1:
            raise ValueError(
                f'Counterfactual row alignment expected 1 served Tonne row for code={r.code}, '
                f'q={r.q}, found {len(hit)}'
            )
        pos = int(hit[0])
        if action == 'reunite':
            u_col.iat[pos] = new_u
        else:
            df.iat[pos, df.columns.get_loc('Quantity')] = np.nan

    df['u'] = u_col
    out = df.set_index(idx_names)
    out.attrs = dict(served_wave_pi.attrs)
    return out


def apply_s16a_ml6_counterfactual(
    served_wave_pi: pd.DataFrame,
    classified_s16a: pd.DataFrame,
    *,
    mode: str,
    id_resolver: Callable[[Any, Any], str],
) -> pd.DataFrame:
    """Return a non-mutated counterfactual copy of parcel rows (``plot_id != 'Farm-level'``)."""
    if mode not in COUNTERFACTUAL_MODES:
        raise ValueError(f'unknown mode {mode!r}; expected one of {COUNTERFACTUAL_MODES}')

    idx_names = list(served_wave_pi.index.names)
    df = served_wave_pi.reset_index().copy()
    if mode == 'current' or classified_s16a.empty or 'plot_id' not in df.columns:
        out = df.set_index(idx_names)
        out.attrs = dict(served_wave_pi.attrs)
        return out

    is_parcel = ~df['plot_id'].astype('string').eq('Farm-level')
    is_tonne = df['u'].astype('string').map(normalize_unit_label).eq('Tonne')
    i_str = df['i'].astype('string')
    pid_str = df['plot_id'].astype('string')
    inp_str = df['input'].astype('string')
    q_num = pd.to_numeric(df['Quantity'], errors='coerce')
    u_col = df['u'].astype('string')

    for r in classified_s16a.itertuples(index=False):
        action = None
        new_u = None
        if r.verdict == 'reunited':
            action = 'reunite'
            new_u = str(r.target_unit)
        elif mode in {'ml6_price_gated', 'ml6_strict'} and r.verdict == 'withheld':
            action = 'withhold'
        elif mode == 'ml6_unprotected_dose' and r.verdict != 'reunited':
            if np.isfinite(r.dose_kg_ha) and np.isfinite(r.p99_kg_dose) and r.dose_kg_ha > r.p99_kg_dose:
                action = 'withhold'
        if action is None:
            continue

        target_i = id_resolver(r.grappe, r.menage)
        valid_inputs = CODE_TO_SERVED_INPUTS.get(int(r.code), ())
        hit = np.flatnonzero(
            is_parcel.to_numpy()
            & is_tonne.to_numpy()
            & i_str.eq(target_i).to_numpy()
            & pid_str.eq(str(r.plot_id)).to_numpy()
            & inp_str.isin(valid_inputs).to_numpy()
            & np.isclose(q_num.to_numpy(dtype=float, na_value=np.nan), float(r.q), rtol=0, atol=1e-6)
        )
        if len(hit) != 1:
            raise ValueError(
                f'Parcel counterfactual alignment expected 1 served Tonne row for plot={r.plot_id}, '
                f'code={r.code}, q={r.q}, found {len(hit)}'
            )
        pos = int(hit[0])
        if action == 'reunite':
            u_col.iat[pos] = new_u
        else:
            df.iat[pos, df.columns.get_loc('Quantity')] = np.nan

    df['u'] = u_col
    out = df.set_index(idx_names)
    out.attrs = dict(served_wave_pi.attrs)
    return out


def _nitrogen_totals(pi_frame: pd.DataFrame) -> tuple[float, float, int]:
    """Return ``(total_nitrogen_kg, tonne_nitrogen_kg, n_positive_units)``.

    Totals cover the rows ``nitrogen_kg`` can convert.  A row in a unit with no
    known mass (a bare ``Sac``) is absent from them, which is not zero nitrogen.
    """
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        n_all = transformations.nitrogen_kg(pi_frame)
        tot = float(n_all['Nitrogen_kg'].sum()) if len(n_all) else 0.0
        n_pos = int((n_all['Nitrogen_kg'] > 0).sum()) if len(n_all) else 0
        u_vals = (pi_frame.index.get_level_values('u')
                  if 'u' in pi_frame.index.names else pi_frame['u'])
        t_mask = pd.Series(u_vals, index=pi_frame.index).map(normalize_unit_label).eq('Tonne')
        if t_mask.any():
            n_t = transformations.nitrogen_kg(pi_frame.loc[t_mask])
            t_tot = float(n_t['Nitrogen_kg'].sum()) if len(n_t) else 0.0
        else:
            t_tot = 0.0
    return tot, t_tot, n_pos


def summarize_nitrogen_impact(
    served_wave_pi: pd.DataFrame,
    classified_price_gated: pd.DataFrame,
    classified_strict: pd.DataFrame,
    *,
    id_resolver: Callable[[Any, Any], str],
    grain: str = 'household',
) -> pd.DataFrame:
    """Compute exact ``nitrogen_kg`` totals across all five counterfactual modes."""
    if grain not in {'household', 'parcel'}:
        raise ValueError(f'grain must be "household" or "parcel", got {grain!r}')

    if 'plot_id' in served_wave_pi.index.names:
        is_fl = served_wave_pi.index.get_level_values('plot_id') == 'Farm-level'
        base_frame = served_wave_pi.loc[is_fl] if grain == 'household' else served_wave_pi.loc[~is_fl]
    else:
        base_frame = served_wave_pi

    rows: list[dict[str, Any]] = []
    base_tot = None
    for mode in COUNTERFACTUAL_MODES:
        cls_df = classified_strict if mode == 'ml6_strict' else classified_price_gated
        if grain == 'household':
            cf = apply_s16b_ml6_counterfactual(base_frame, cls_df, mode=mode, id_resolver=id_resolver)
        else:
            cf = apply_s16a_ml6_counterfactual(base_frame, cls_df, mode=mode, id_resolver=id_resolver)
        tot, t_tot, n_pos = _nitrogen_totals(cf)
        if mode == 'current':
            base_tot = tot
        delta = tot - (base_tot or 0.0)
        pct_change = (100.0 * delta / base_tot) if base_tot else float('nan')
        tonne_share = (100.0 * t_tot / tot) if tot else float('nan')
        rows.append({
            'grain': grain,
            'mode': mode,
            'nitrogen_kg_total': tot,
            'nitrogen_kg_tonne': t_tot,
            'tonne_share_pct': tonne_share,
            'delta_kg_vs_current': delta,
            'pct_change_vs_current': pct_change,
            'n_positive_units': n_pos,
        })
    return pd.DataFrame(rows)


def _raw_s16b_inorganic_nitrogen_kg(
    s16b_codes: pd.DataFrame,
    s16b_labels: pd.DataFrame,
) -> dict[str, Any]:
    """Compute inorganic ``Tonne`` counts and ``nitrogen_kg`` on a raw ``s16b`` frame."""
    app = pd.to_numeric(s16b_codes['s16bq02'], errors='coerce') == 1
    codes = pd.to_numeric(s16b_codes['s16bq01'], errors='coerce')
    inorg = app & codes.isin(INORGANIC_CODES)
    sub_q = pd.to_numeric(s16b_codes.loc[inorg, 's16bq03a'], errors='coerce')
    sub_u = s16b_labels.loc[inorg, 's16bq03b'].map(normalize_unit_label)
    sub_c = codes.loc[inorg].astype(int)
    n_share = sub_c.map(INORGANIC_N_SHARE).to_numpy(dtype=float)

    u_low = sub_u.str.lower()
    fac = u_low.map({'tonne': 1000.0, 'kg': 1.0, 'gramme': 0.001, 'litre': 1.0}).astype(float)
    stated = pd.to_numeric(u_low.str.extract(r'(?<![\d.,])(25|50|100)\s*kg', expand=False), errors='coerce')
    fac = fac.where(fac.notna(), stated).to_numpy(dtype=float)
    pos_q = sub_q.where(sub_q > 0).to_numpy(dtype=float)
    nkg = pos_q * fac * n_share
    n_no_mass = int((np.isfinite(pos_q) & ~np.isfinite(fac) & (n_share > 0)).sum())
    t_mask = sub_u.eq('Tonne').to_numpy() & (sub_q.to_numpy(dtype=float) > 0)
    all_u = s16b_labels.loc[app, 's16bq03b'].map(normalize_unit_label)
    all_q = pd.to_numeric(s16b_codes.loc[app, 's16bq03a'], errors='coerce')
    n_tonne_all = int((all_u.eq('Tonne') & (all_q > 0)).sum())
    # Sums over the convertible lines; the others are counted, not added as 0.
    tot = float(pd.Series(nkg).sum(min_count=1))
    t_tot = float(pd.Series(nkg[t_mask]).sum(min_count=1)) if t_mask.any() else 0.0
    return {
        'raw_tonne_all_pos': n_tonne_all,
        'raw_tonne_inorg_pos': int(t_mask.sum()),
        'raw_nitrogen_kg_total': tot,
        'raw_nitrogen_kg_tonne': t_tot,
        'raw_tonne_share_pct': (100.0 * t_tot / tot) if tot > 0 else float('nan'),
        'raw_n_lines_without_mass': n_no_mass,
    }


def _gh2214_tonne_use_summary(
    country: str,
    wave: str,
    bc_decoded: pd.DataFrame,
    bl_decoded: pd.DataFrame,
) -> dict[str, Any]:
    """Count GH #2214 reviewed USE operations whose filed ``s16bq03b`` was ``Tonne``."""
    if (country, wave) not in s16b_corrections.REVIEWED:
        return {'gh2214_tonne_use_total': 0, 'gh2214_tonne_use_inorg': 0, 'gh2214_tonne_ops': {}}
    corr = s16b_corrections.corrections(country, wave, bc_decoded)
    use_corr = corr.loc[corr['operation'].str.startswith('use-')]
    if use_corr.empty:
        return {'gh2214_tonne_use_total': 0, 'gh2214_tonne_use_inorg': 0, 'gh2214_tonne_ops': {}}
    positions = s16b_corrections._locate(bc_decoded, use_corr, f'{country} {wave}')
    ops: list[str] = []
    inorg_count = 0
    for row_c, pos in zip(use_corr.itertuples(index=False), positions):
        if normalize_unit_label(bl_decoded['s16bq03b'].iloc[pos]) == 'Tonne':
            ops.append(str(row_c.operation))
            if int(row_c.s16bq01) in INORGANIC_CODES:
                inorg_count += 1
    return {
        'gh2214_tonne_use_total': len(ops),
        'gh2214_tonne_use_inorg': inorg_count,
        'gh2214_tonne_ops': pd.Series(ops, dtype='string').value_counts().to_dict() if ops else {},
    }


def _load_served_plot_inputs_for_country(country: str, waves: Sequence[str]) -> dict[str, pd.DataFrame]:
    """Served ``plot_inputs`` per wave, from one ``Country`` call.

    A failure of that call raises.  It used to fall back to the ``Wave`` route,
    which would have reported a refusal as a differently keyed result.
    """
    import lsms_library as ll

    full = ll.Country(country).plot_inputs()
    return {w: full.xs(w, level='t', drop_level=False) for w in waves}


def run_full_audit() -> dict[str, Any]:
    """Run the complete GH #1482 re-measurement & ML6 simulation across all 11 EHCVM cells.

    Not memoized: the result depends on the data and configuration roots, so a
    caller that needs it twice keeps it (the tests use a module fixture).

    Note on ``post2214_s16b_all_tonne_pos`` vs ``served_hh_tonne_all_pos``:
    ``post2214_s16b_all_tonne_pos`` counts positive ``Tonne`` rows directly on
    the post-GH #2214 ``s16b`` frame (before wave-script organic-98 masking
    from GH #2343 or core key-collision deduplication, such as the +2
    non-inorganic ``Tonne`` rows on duplicated keys of the 38 damaged
    households in ``CotedIvoire 2021-22``), so it can exceed
    ``served_hh_tonne_all_pos`` by +1/+2 on non-inorganic rows.
    """
    root = countries_root()
    served_by_country: dict[str, dict[str, pd.DataFrame]] = {}
    served_waves_by_country: dict[str, list[str]] = {}
    for country, wave, _, _, is_served in EHCVM_AUDIT_CELLS:
        if is_served:
            served_waves_by_country.setdefault(country, []).append(wave)

    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        for country, waves in served_waves_by_country.items():
            served_by_country[country] = _load_served_plot_inputs_for_country(country, waves)

    reconciliation_rows: list[dict[str, Any]] = []
    ml6_s16b_summary_rows: list[dict[str, Any]] = []
    ml6_s16a_summary_rows: list[dict[str, Any]] = []
    site_q_rows: list[dict[str, Any]] = []
    nitrogen_impact_frames: list[pd.DataFrame] = []
    cell_details: dict[tuple[str, str], dict[str, Any]] = {}

    for country, wave, b_rel, a_rel, is_served in EHCVM_AUDIT_CELLS:
        b_path = str(root / b_rel)
        a_path = str(root / a_rel)

        # Native pre-#2214 / pre-missing-code read for exact #1445 reconciliation
        bc_nat = get_dataframe(b_path, convert_categoricals=False, missing_codes=False)
        bl_nat = get_dataframe(b_path, convert_categoricals=True, missing_codes=False)
        nat_stats = _raw_s16b_inorganic_nitrogen_kg(bc_nat, bl_nat)

        # Decoded raw read (before GH #2214) + post-GH #2214 read
        bc_raw = get_dataframe(b_path, convert_categoricals=False)
        bl_raw = get_dataframe(b_path, convert_categoricals=True)
        ac = get_dataframe(a_path, convert_categoricals=False)
        al = get_dataframe(a_path, convert_categoricals=True)

        gh2214_info = _gh2214_tonne_use_summary(country, wave, bc_raw, bl_raw) if is_served else {
            'gh2214_tonne_use_total': 0, 'gh2214_tonne_use_inorg': 0, 'gh2214_tonne_ops': {}
        }

        if is_served and (country, wave) in s16b_corrections.REVIEWED:
            bc_post, bl_post, _ = s16b_corrections.correct_s16b(bc_raw, bl_raw, country=country, wave=wave)
        else:
            bc_post, bl_post = bc_raw, bl_raw

        # ML6 classification on post-#2214 s16b (inorganic: both price-gated & strict)
        cls_pg, sum_pg = classify_s16b_tonne_rows(bc_post, bl_post, ac, al, scope='inorganic', price_gate_tonne_anchor=True)
        cls_st, sum_st = classify_s16b_tonne_rows(bc_post, bl_post, ac, al, scope='inorganic', price_gate_tonne_anchor=False)
        cls_all_pg, sum_all_pg = classify_s16b_tonne_rows(bc_post, bl_post, ac, al, scope='all', price_gate_tonne_anchor=True)

        # Also pre-#2214 classification for Burkina_Faso 2018-19 (direct #1482 reconciliation)
        pre_details = None
        if (country, wave) == ('Burkina_Faso', '2018-19'):
            pre_pg, pre_sum_pg = classify_s16b_tonne_rows(bc_raw, bl_raw, ac, al, scope='inorganic', price_gate_tonne_anchor=True)
            pre_all_pg, pre_sum_all_pg = classify_s16b_tonne_rows(bc_raw, bl_raw, ac, al, scope='all', price_gate_tonne_anchor=True)
            # Site Q on the raw pre-#2214 amounts
            app_raw = pd.to_numeric(bc_raw['s16bq02'], errors='coerce') == 1
            raw_sq_frame = pd.DataFrame({
                't': wave,
                'i': [f'syn_raw_{k}' for k in range(int(app_raw.sum()))],
                'input': bl_raw.loc[app_raw, 's16bq01'].astype('string').to_numpy(),
                'crop': '(not crop-specific)',
                'u': bl_raw.loc[app_raw, 's16bq03b'].astype('string').to_numpy(),
                'Quantity': pd.to_numeric(bc_raw.loc[app_raw, 's16bq03a'], errors='coerce').to_numpy(dtype=float),
            })
            raw_site_q = summarize_site_q_on_tonne(raw_sq_frame, country=country, wave=wave)
            pre_details = {
                'inorg_classified': pre_pg,
                'inorg_summary': pre_sum_pg,
                'all_classified': pre_all_pg,
                'all_summary': pre_sum_all_pg,
                'raw_site_q': raw_site_q,
            }

        # ML6 parcel-level classification on s16a
        cls_s16a_pg, sum_s16a_pg = classify_s16a_parcel_tonne_rows(ac, al, bc_post, bl_post, price_gate_tonne_anchor=True)
        cls_s16a_st, sum_s16a_st = classify_s16a_parcel_tonne_rows(ac, al, bc_post, bl_post, price_gate_tonne_anchor=False)
        ml6_s16a_summary_rows.append({'country': country, 'wave': wave, 'is_served': is_served, **sum_s16a_pg})

        # Served plot_inputs stats, Site Q, and counterfactual nitrogen_kg
        served_tot = served_tonne = float('nan')
        served_tonne_share = float('nan')
        # NaN where the grain is not served; 0 would read as "none found"
        served_tonne_all_pos = served_tonne_inorg_pos = float('nan')
        served_parcel_tonne_pos = float('nan')
        served_parcel_n_tot = served_parcel_n_tonne = float('nan')

        if is_served:
            wpi = served_by_country[country][wave]
            site_q_rows.append(summarize_site_q_on_tonne(wpi, country=country, wave=wave))

            flat = wpi.reset_index()
            has_plot = 'plot_id' in flat.columns
            flat_hh = flat.loc[flat['plot_id'].eq('Farm-level')] if has_plot else flat
            u_hh = flat_hh['u'].map(normalize_unit_label)
            q_hh = pd.to_numeric(flat_hh['Quantity'], errors='coerce')
            t_hh = flat_hh.loc[u_hh.eq('Tonne') & (q_hh > 0)]
            served_tonne_all_pos = int(len(t_hh))
            inorg_names = {nm for vals in CODE_TO_SERVED_INPUTS.values() for nm in vals}
            served_tonne_inorg_pos = int(t_hh['input'].astype('string').isin(inorg_names).sum())

            id_res = make_served_id_resolver(country, wave)
            hh_imp = summarize_nitrogen_impact(wpi, cls_pg, cls_st, id_resolver=id_res, grain='household')
            hh_imp.insert(0, 'wave', wave)
            hh_imp.insert(0, 'country', country)
            nitrogen_impact_frames.append(hh_imp)

            cur_hh = hh_imp.loc[hh_imp['mode'].eq('current')].iloc[0]
            served_tot = float(cur_hh['nitrogen_kg_total'])
            served_tonne = float(cur_hh['nitrogen_kg_tonne'])
            served_tonne_share = float(cur_hh['tonne_share_pct'])

            if has_plot:
                flat_par = flat.loc[~flat['plot_id'].eq('Farm-level')]
                u_par = flat_par['u'].map(normalize_unit_label)
                q_par = pd.to_numeric(flat_par['Quantity'], errors='coerce')
                served_parcel_tonne_pos = int((u_par.eq('Tonne') & (q_par > 0)).sum())
                par_imp = summarize_nitrogen_impact(wpi, cls_s16a_pg, cls_s16a_st, id_resolver=id_res, grain='parcel')
                par_imp.insert(0, 'wave', wave)
                par_imp.insert(0, 'country', country)
                nitrogen_impact_frames.append(par_imp)
                cur_par = par_imp.loc[par_imp['mode'].eq('current')].iloc[0]
                served_parcel_n_tot = float(cur_par['nitrogen_kg_total'])
                served_parcel_n_tonne = float(cur_par['nitrogen_kg_tonne'])

        reconciliation_rows.append({
            'country': country,
            'wave': wave,
            'is_served': is_served,
            **nat_stats,
            **gh2214_info,
            'served_hh_tonne_all_pos': served_tonne_all_pos,
            'served_hh_tonne_inorg_pos': served_tonne_inorg_pos,
            'served_hh_nitrogen_kg_total': served_tot,
            'served_hh_nitrogen_kg_tonne': served_tonne,
            'served_hh_tonne_share_pct': served_tonne_share,
            's16a_raw_tonne_inorg_pos': int(sum_s16a_pg['n_tonne_pos']),
            'served_parcel_tonne_pos': served_parcel_tonne_pos,
            'served_parcel_nitrogen_kg_total': served_parcel_n_tot,
            'served_parcel_nitrogen_kg_tonne': served_parcel_n_tonne,
        })

        ml6_s16b_summary_rows.append({
            'country': country,
            'wave': wave,
            'is_served': is_served,
            'post2214_s16b_all_tonne_pos': int(sum_all_pg['n_tonne_pos']),
            'all_reunited': int(sum_all_pg['n_reunited']),
            'all_confirmed_tonne': int(sum_all_pg['n_confirmed_tonne']),
            'all_withheld': int(sum_all_pg['n_withheld']),
            'all_kept': int(sum_all_pg['n_kept']),
            'all_indeterminate': int(sum_all_pg['n_indeterminate']),
            'inorg_tonne_pos': int(sum_pg['n_tonne_pos']),
            'inorg_kg_dose_n': int(sum_pg['kg_dose_n']),
            'inorg_kg_dose_median': float(sum_pg['kg_dose_median']),
            'inorg_kg_dose_p99': float(sum_pg['kg_dose_p99']),
            'inorg_med_cfa_per_kg': float(sum_pg['med_cfa_per_kg']),
            'inorg_reunited': int(sum_pg['n_reunited']),
            'inorg_reunited_units': sum_pg['reunited_units'],
            'inorg_confirmed_tonne_pg': int(sum_pg['n_confirmed_tonne']),
            'inorg_withheld_pg': int(sum_pg['n_withheld']),
            'inorg_kept_pg': int(sum_pg['n_kept']),
            'inorg_indeterminate_pg': int(sum_pg['n_indeterminate']),
            'inorg_confirmed_tonne_strict': int(sum_st['n_confirmed_tonne']),
            'inorg_withheld_strict': int(sum_st['n_withheld']),
            'inorg_kept_strict': int(sum_st['n_kept']),
            'inorg_indeterminate_strict': int(sum_st['n_indeterminate']),
            'inorg_up_tonne_n': int(sum_pg['n_up_tonne']),
            'inorg_up_tonne_price_bands': sum_pg['up_tonne_price_bands'],
            'inorg_up_tonne_median_cfa': float(sum_pg['up_tonne_median_cfa']),
            'inorg_tonne_dose_p50': float(sum_pg['tonne_dose_p50']),
            'inorg_tonne_dose_p90': float(sum_pg['tonne_dose_p90']),
            'inorg_tonne_dose_max': float(sum_pg['tonne_dose_max']),
        })

        cell_details[(country, wave)] = {
            's16b_inorg_pg': cls_pg,
            's16b_inorg_pg_summary': sum_pg,
            's16b_inorg_strict': cls_st,
            's16b_inorg_strict_summary': sum_st,
            's16b_all_pg': cls_all_pg,
            's16b_all_pg_summary': sum_all_pg,
            's16a_inorg_pg': cls_s16a_pg,
            's16a_inorg_pg_summary': sum_s16a_pg,
            'pre_gh2214': pre_details,
        }

    return {
        'reconciliation': pd.DataFrame(reconciliation_rows),
        'ml6_s16b_summary': pd.DataFrame(ml6_s16b_summary_rows),
        'ml6_s16a_summary': pd.DataFrame(ml6_s16a_summary_rows),
        'site_q': pd.DataFrame(site_q_rows),
        'nitrogen_impact': pd.concat(nitrogen_impact_frames, ignore_index=True),
        'cell_details': cell_details,
    }

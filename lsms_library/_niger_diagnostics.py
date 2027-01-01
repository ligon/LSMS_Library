"""Opt-in review diagnostics for Niger survey audits (GH #2636, GH #2592).

These helpers are read-only and never alter default served tables, native
codes, quantities, prices, parcel assignments, or shares.

Part A (GH #2636) — ECVMA 2014–15 CS07 full-tiya cereal sub-100g review:
  - ``screen_full_tiya_cereal_grams`` / ``flag_sub_100g_full_tiya_cereals``
  - ``full_tiya_cereal_lookup`` (median within variety, then across varieties
    at each ``(t, v, food, visit)``, using the reviewed metric evidence)
  - ``compare_full_tiya_withholding`` (quantifies removed/changed cells and
    largest absolute log price-per-kg shift when withholding sub-100g slots)
  - ``inspect_cs07_neighbor_slots`` (examines all three shared-unit slots on
    the raw CS07 file(s) for each flagged row)

Part B (GH #2592) — EHCVM 2021–22 Section 16C vs 16A plot-link audit:
  - ``niger_2021_s16c_plot_checks_from_raw`` (reuses
    ``lsms_library.ehcvm_plantings._plot_checks`` and
    ``_niger_2021_plot_checks`` directly; no formula reinvention)
  - ``niger_2021_plot_link_flags`` (computes the 5 plot-link uncertainty
    indicators at ``(t, i, plot_id)`` grain, or attaches them opt-in to a
    copy of ``crop_production`` via 1:1 ``production_obs == SourceObservation``)
  - ``reconcile_niger_2021_s16d_sales`` (verifies conservation of all 1,818
    household-crop sales totalling 104,959,545 FCFA after the #824 exact-
    duplicate drop)
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd

from lsms_library import ehcvm_plantings
from lsms_library.countries.Niger._.niger import (
    CS07_TIYA_BOWL, CS07_TIYA_CEREALS, CS07_TIYA_KG, CS07_TIYA_WITHHELD,
)
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root

# ---------------------------------------------------------------------------
# Part A — GH #2636: ECVMA 2014–15 CS07 full-tiya cereal gram review
# ---------------------------------------------------------------------------

#: Five CS07 full-tiya varieties of maize, millet, and sorghum, mapped to their
#: canonical Preferred Label food name (``harmonize_food``).
FULL_TIYA_CEREAL_VARIETIES: dict[str, str] = CS07_TIYA_CEREALS.copy()

#: Review-only gram screen threshold from GH #2636 (never mutates served data).
DEFAULT_SUB_GRAM_THRESHOLD: float = 100.0

#: CS07 quantity/price missing-code sentinels (GH #1088).
_CS07_PRICE_SENTINELS = (9999.0, 99999.0)
_CS07_QTY_SENTINELS = (9999.0, 99999.0, 9999.9, float(np.float32(9999.9)))

_CS07_RAW_SOURCES = {
    '2011-12': (
        ('NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p1.dta', 1, False,
         (('cs07q03', 'cs07q04', 'cs07q05'),
          ('cs07q06', 'cs07q07', 'cs07q08'),
          ('cs07q09', 'cs07q10', 'cs07q11'))),
        ('NER_2011_ECVMA_v01_M_Stata8/ecvmacoms07_p2.dta', 2, False,
         (('cs07q03', 'cs07q04', 'cs07q05'),
          ('cs07q06', 'cs07q07', 'cs07q08'),
          ('cs07q09', 'cs07q10', 'cs07q11'))),
    ),
    '2014-15': (
        ('NER_2014_ECVMA-II_v02_M_STATA8/comprixcs07.dta', 1, True,
         (('cs07q04', 'cs07q05', 'cs07q03'),
          ('cs07q06', 'cs07q07', 'cs07q03'),
          ('cs07q08', 'cs07q09', 'cs07q03'))),
        ('NER_2014_ECVMA-II_v02_M_STATA8/COMPRIXC07P2.dta', 2, True,
         (('cs07q04', 'cs07q05', 'cs07q03'),
          ('cs07q06', 'cs07q07', 'cs07q03'),
          ('cs07q08', 'cs07q09', 'cs07q03'))),
    ),
}


def _normalize_community_prices(frame: pd.DataFrame, *, waves=None) -> pd.DataFrame:
    """Normalize Niger alone. A bare wave string names one wave."""
    df = frame.reset_index().copy()
    if 'country' in df and not df['country'].eq('Niger').fillna(False).all():
        raise ValueError('Pass Niger community prices alone to the CS07 diagnostics.')
    required = {'v', 'u', 'variety', 'visit', 'Price', 'Quantity'}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f'community_prices frame missing columns: {sorted(missing)}')
    if 't' not in df.columns:
        df['t'] = '2014-15'
    if 'obs' not in df.columns:
        df['obs'] = pd.Series(range(1, len(df) + 1), index=df.index, dtype='Int64')
    if waves is not None:
        wave_set = {waves} if isinstance(waves, str) else {str(w) for w in waves}
        df = df[df['t'].astype(str).isin(wave_set)].copy()
    df['t'] = df['t'].astype('string')
    df['v'] = df['v'].astype('string')
    df['u'] = df['u'].astype('string')
    df['variety'] = df['variety'].astype('string').str.strip()
    df['visit'] = pd.to_numeric(df['visit'], errors='coerce').astype('Int64')
    df['Price'] = pd.to_numeric(df['Price'], errors='coerce').astype('Float64')
    df['Quantity'] = pd.to_numeric(df['Quantity'], errors='coerce').astype('Float64')
    _validate_tiya_basis(df.loc[df['t'].eq('2014-15')])
    return df


def _tiya_review(df, *keys):
    """A small reading alone is never evidence of review."""
    if 'Derivation' not in df:
        return pd.Series(False, index=df.index)
    return (df['t'].eq('2014-15') & df['Derivation'].isin(keys)).fillna(False)


def _validate_tiya_basis(df):
    """Accept historical data and complete reviewed rows, including native replays.

    Losing the tag on a restored bowl or withheld quantity would turn it
    back into grams. Losing the recorded basis would hide it on the screen.
    The #2335 corrections use a different key and carry no #2636 evidence.
    """
    kg = _tiya_review(df, CS07_TIYA_KG)
    bowl = _tiya_review(df, CS07_TIYA_BOWL)
    withheld = _tiya_review(df, CS07_TIYA_WITHHELD)
    unit = kg | bowl
    message = 'Keep the #2636 Derivation and its matching u_native or Quantity_native.'
    for column, expected in (('u_native', unit), ('Quantity_native', withheld)):
        if column not in df:
            if expected.any():
                raise ValueError(message)
        elif not df[column].notna().eq(expected).all():
            raise ValueError(message)
    if not (unit | withheld).any():
        return
    # The screen restores Gramme and the recorded quantity. Both it and
    # the served table must retain the original evidence on the same rows.
    food = df['variety'].map(FULL_TIYA_CEREAL_VARIETIES)
    if unit.any():
        valid = (df['u_native'].eq('Gramme') & df['visit'].eq(2) & (
            (kg & df['u'].isin(['Kg', 'Gramme']) & df['Quantity'].eq(3)
             & food.isin(['Mil', 'Sorgho']))
            | (bowl & df['u'].isin(['Tiya', 'Gramme']) & df['Quantity'].eq(1)
               & food.eq('Maïs en grain'))
        ))
        if not valid.loc[unit].fillna(False).all():
            raise ValueError(message)
    if withheld.any():
        recorded = pd.to_numeric(df['Quantity_native'], errors='coerce')
        valid = (df['visit'].eq(1) & food.eq('Mil') & df['u'].eq('Gramme')
                 & recorded.gt(0) & recorded.lt(DEFAULT_SUB_GRAM_THRESHOLD)
                 & (df['Quantity'].isna() | df['Quantity'].eq(recorded)))
        if not valid.loc[withheld].fillna(False).all():
            raise ValueError(message)


def screen_full_tiya_cereal_grams(
    community_prices: pd.DataFrame,
    *,
    threshold_g: float = DEFAULT_SUB_GRAM_THRESHOLD,
    waves=('2014-15',),
) -> pd.DataFrame:
    """Screen the original positive gram-coded quotes without mutating data.

    Restore the recorded basis for #2636. These readings and their implied
    prices reproduce the native diagnostic only. Use ``full_tiya_cereal_lookup``
    for prices based on reviewed weights. Pass Niger alone and retain
    ``Derivation``, ``u_native`` and ``Quantity_native`` where populated.

    Returns one row per positive ``(Price > 0, Quantity > 0)`` ``Gramme``
    observation among the five full-tiya maize/millet/sorghum varieties
    (``7013, 7014, 7022, 7053, 7054``), annotated with:

    - ``food``: canonical cereal food name;
    - ``mass_kg`` and ``price_per_kg``: native gram reading in kg and XOF/kg;
    - ``sub_threshold_gram``: ``True`` when ``Quantity < threshold_g`` (review
      flag only);
    - ``sibling_slots_n`` / ``sibling_max_g``: count and max gram weight across
      all positive gram slots at ``(t, v, variety, visit)``. This historical
      comparison pools questionnaires where #2335 retained two forms.
      Use ``inspect_cs07_neighbor_slots`` for the other slots on one row.
    - ``same_site_cereal_median_g``: median gram weight across full-tiya cereal
      slots with ``Quantity >= threshold_g`` in the same ``(t, v, visit)``.
    """
    if not np.isfinite(threshold_g) or threshold_g <= 0:
        raise ValueError('threshold_g must be finite and positive')
    df = _normalize_community_prices(community_prices, waves=waves)
    unit = _tiya_review(df, CS07_TIYA_KG, CS07_TIYA_BOWL)
    withheld = _tiya_review(df, CS07_TIYA_WITHHELD)
    if unit.any():
        df.loc[unit, 'u'] = df.loc[unit, 'u_native']
    if withheld.any():
        df.loc[withheld, 'Quantity'] = df.loc[withheld, 'Quantity_native']
    return _screen_tiya_grams(df, threshold_g)


def _screen_tiya_grams(df, threshold_g):
    keep = (
        df['v'].notna()
        & df['v'].astype('string').str.strip().ne('')
        & df['variety'].isin(FULL_TIYA_CEREAL_VARIETIES)
        & df['u'].eq('Gramme')
        & df['Price'].gt(0)
        & np.isfinite(df['Price'].astype(float))
        & df['Quantity'].gt(0)
        & np.isfinite(df['Quantity'].astype(float))
    ).fillna(False)
    out = df.loc[keep].copy()
    if out.empty:
        for col, dtype in (
            ('food', 'string'), ('mass_kg', 'Float64'), ('price_per_kg', 'Float64'),
            ('sub_threshold_gram', 'boolean'), ('sibling_slots_n', 'Int64'),
            ('sibling_max_g', 'Float64'), ('same_site_cereal_median_g', 'Float64'),
        ):
            out[col] = pd.Series(dtype=dtype)
        return out

    out['food'] = out['variety'].map(FULL_TIYA_CEREAL_VARIETIES).astype('string')
    out['mass_kg'] = (out['Quantity'] / 1000.0).astype('Float64')
    out['price_per_kg'] = (out['Price'] / out['mass_kg']).astype('Float64')
    out['sub_threshold_gram'] = out['Quantity'].lt(threshold_g).astype('boolean')

    rec_key = ['t', 'v', 'variety', 'visit']
    rec_g = out.groupby(rec_key, sort=False)['Quantity']
    out['sibling_slots_n'] = rec_g.transform('size').astype('Int64')
    out['sibling_max_g'] = rec_g.transform('max').astype('Float64')

    site_key = ['t', 'v', 'visit']
    peer_qty = out['Quantity'].where(~out['sub_threshold_gram'])
    out['same_site_cereal_median_g'] = (
        peer_qty.groupby([out[k] for k in site_key], sort=False)
                .transform('median')
                .astype('Float64')
    )
    return out.reset_index(drop=True)


def flag_sub_100g_full_tiya_cereals(
    community_prices: pd.DataFrame,
    *,
    threshold_g: float = DEFAULT_SUB_GRAM_THRESHOLD,
    waves=('2014-15',),
) -> pd.DataFrame:
    """Return only the flagged sub-threshold full-tiya cereal gram readings."""
    screened = screen_full_tiya_cereal_grams(
        community_prices, threshold_g=threshold_g, waves=waves
    )
    return screened.loc[screened['sub_threshold_gram'].fillna(False)].reset_index(drop=True)


def full_tiya_cereal_lookup(
    community_prices: pd.DataFrame,
    *,
    min_quantity_g: float | None = None,
    waves=('2014-15',),
    exclude_visits=None,
) -> pd.DataFrame:
    """Rebuild full-tiya cereal medians within variety, then across varieties.

    Include ordinary positive gram readings and the reviewed kilograms.
    A bowl without a weight and a quote with an unresolved weight cannot
    contribute a price per kg. The optional threshold applies to the
    effective mass in grams. Use ``compare_full_tiya_withholding`` to
    reproduce the comparison on the original readings. Pass Niger alone.
    Keep the review keys and original basis on served or screened rows.
    A frame stripped of all review evidence looks like historical data.

    Returns a DataFrame indexed by ``(t, v, food, visit)`` with columns
    ``mass_kg``, ``Price``, ``price_per_kg``, ``log_price_per_kg``,
    ``n_varieties``, and ``n_slots``.
    """
    df = _normalize_community_prices(community_prices, waves=waves)
    # Normalize only kilograms authorized by the decision. Ordinary Kg
    # quotes were never in this gram-based lookup, even for the same cereal.
    # The native diagnostic also carries these keys. Never reintroduce
    # an unweighed bowl when passing that frame to the lookup.
    df = df.loc[~_tiya_review(df, CS07_TIYA_BOWL, CS07_TIYA_WITHHELD)].copy()
    kg = _tiya_review(df, CS07_TIYA_KG)
    df.loc[kg, 'Quantity'] *= 1000
    df.loc[kg, 'u'] = 'Gramme'
    screened = _screen_tiya_grams(df, DEFAULT_SUB_GRAM_THRESHOLD)
    if min_quantity_g is not None:
        if not np.isfinite(min_quantity_g) or min_quantity_g <= 0:
            raise ValueError('min_quantity_g must be finite and positive when supplied')
        low = screened['Quantity'].lt(min_quantity_g)
        if exclude_visits is not None:
            low = low & screened['visit'].isin(exclude_visits)
        screened = screened.loc[~low].copy()
    return _tiya_medians(screened)


def _tiya_medians(screened):
    index_cols = ['t', 'v', 'food', 'visit']
    if screened.empty:
        empty = pd.DataFrame(
            columns=index_cols + ['mass_kg', 'Price', 'price_per_kg',
                                  'log_price_per_kg', 'n_varieties', 'n_slots']
        )
        return empty.set_index(index_cols)

    # Step 1: median within each (site, food, visit, variety).
    by_var = (
        screened.groupby(index_cols + ['variety'], sort=False, as_index=False)
        .agg(
            mass_kg=('mass_kg', 'median'),
            Price=('Price', 'median'),
            price_per_kg=('price_per_kg', 'median'),
            n_slots=('Quantity', 'size'),
        )
    )
    # Step 2: median across varieties at each (site, food, visit).
    by_cell = (
        by_var.groupby(index_cols, sort=False, as_index=False)
        .agg(
            mass_kg=('mass_kg', 'median'),
            Price=('Price', 'median'),
            price_per_kg=('price_per_kg', 'median'),
            n_varieties=('variety', 'nunique'),
            n_slots=('n_slots', 'sum'),
        )
    )
    by_cell['log_price_per_kg'] = np.log(by_cell['price_per_kg'].astype(float))
    return by_cell.set_index(index_cols).sort_index()


def compare_full_tiya_withholding(
    community_prices: pd.DataFrame,
    *,
    threshold_g: float = DEFAULT_SUB_GRAM_THRESHOLD,
    visits=None,
    waves=('2014-15',),
) -> dict:
    """Compare native full-tiya lookup against withholding sub-threshold slots.

    Setting ``visits=(2,)`` reproduces the visit-2 diagnostic in GH #2636
    (4 removed cells, 2 surviving changed cells, max |dlog(price/kg)| ~ 7.40).
    """
    screened = screen_full_tiya_cereal_grams(
        community_prices, threshold_g=threshold_g, waves=waves
    )
    flagged_mask = screened['sub_threshold_gram'].fillna(False)
    if visits is not None:
        flagged_mask = flagged_mask & screened['visit'].isin(visits)

    baseline = _tiya_medians(screened)
    withheld = _tiya_medians(screened.loc[~flagged_mask])
    removed_idx = baseline.index.difference(withheld.index)
    common_idx = baseline.index.intersection(withheld.index)

    b_c = baseline.loc[common_idx]
    w_c = withheld.loc[common_idx]
    d_mass = (b_c['mass_kg'].astype(float) - w_c['mass_kg'].astype(float)).abs()
    d_price = (b_c['Price'].astype(float) - w_c['Price'].astype(float)).abs()
    d_ppk = (b_c['price_per_kg'].astype(float) - w_c['price_per_kg'].astype(float)).abs()
    abs_dlog = (b_c['log_price_per_kg'].astype(float) - w_c['log_price_per_kg'].astype(float)).abs()

    moved = (d_mass > 1e-12) | (d_price > 1e-12) | (d_ppk > 1e-12)
    changed_cells = pd.DataFrame({
        'mass_kg_before': b_c.loc[moved, 'mass_kg'],
        'mass_kg_after': w_c.loc[moved, 'mass_kg'],
        'Price_before': b_c.loc[moved, 'Price'],
        'Price_after': w_c.loc[moved, 'Price'],
        'price_per_kg_before': b_c.loc[moved, 'price_per_kg'],
        'price_per_kg_after': w_c.loc[moved, 'price_per_kg'],
        'abs_dlog_price_per_kg': abs_dlog.loc[moved],
    })

    return {
        'flagged_slots': int(flagged_mask.sum()),
        'baseline_cells': baseline,
        'withheld_cells': withheld,
        'removed_cells': baseline.loc[removed_idx],
        'changed_cells': changed_cells,
        'max_abs_dlog_price_per_kg': float(abs_dlog.max()) if len(abs_dlog) else 0.0,
    }


def inspect_cs07_neighbor_slots(
    wave: str = '2014-15',
    *,
    threshold_g: float = DEFAULT_SUB_GRAM_THRESHOLD,
) -> pd.DataFrame:
    """Inspect all three raw CS07 slots on each sub-threshold cereal gram row.

    Reads the wave's raw CS07 file(s) via ``get_dataframe`` (sanctioned IO)
    without exposing household IDs (CS07 is a cluster-level market price grid).
    Returns one row per sub-threshold positive gram slot with all three slot
    pairs ``(slot1_price, slot1_qty, ..., slot3_qty)`` and whether any sibling
    slot on the same row carries a gram-scale reading ``>= threshold_g``.
    """
    if not np.isfinite(threshold_g) or threshold_g <= 0:
        raise ValueError('threshold_g must be finite and positive')
    if wave not in _CS07_RAW_SOURCES:
        raise ValueError(f'Unsupported CS07 wave {wave!r}; choose from {sorted(_CS07_RAW_SOURCES)}')
    base = countries_root() / 'Niger' / wave / 'Data'
    int_varieties = {int(k) for k in FULL_TIYA_CEREAL_VARIETIES}
    records = []
    for rel, visit, shared_unit, triples in _CS07_RAW_SOURCES[wave]:
        codes = get_dataframe(base / rel, convert_categoricals=False, missing_codes=False)
        codes = codes.rename(columns=str.lower).reset_index(drop=True)
        # Drop exact wide-row duplicates (same lossless step as _community_price_slots).
        keep = ~codes.duplicated(keep='first')
        codes = codes.loc[keep].reset_index(drop=True)
        sub = codes[codes['cs07q02'].isin(int_varieties)].copy()
        if sub.empty:
            continue
        labels = None
        if not shared_unit:
            labels = get_dataframe(base / rel, convert_categoricals=True, missing_codes=False)
            labels = labels.rename(columns=str.lower).reset_index(drop=True)
            labels = labels.loc[keep].reset_index(drop=True)

        for slot_num, (pcol, qcol, ucol) in enumerate(triples, start=1):
            price = pd.to_numeric(sub[pcol], errors='coerce')
            qty = pd.to_numeric(sub[qcol], errors='coerce')
            if shared_unit:
                is_gram = pd.to_numeric(sub[ucol], errors='coerce').eq(2)
            else:
                is_gram = labels.loc[sub.index, ucol].astype('string').str.strip().str.lower().eq('gramme')
            pos = (
                is_gram
                & price.gt(0) & (~price.isin(_CS07_PRICE_SENTINELS))
                & qty.gt(0) & (~qty.isin(_CS07_QTY_SENTINELS))
                & qty.lt(threshold_g)
            ).fillna(False)
            for idx, row in sub.loc[pos].iterrows():
                slot_vals = {}
                sibling_qtys = []
                for k, (pc, qc, _) in enumerate(triples, start=1):
                    pv = pd.to_numeric(row[pc], errors='coerce')
                    qv = pd.to_numeric(row[qc], errors='coerce')
                    slot_vals[f'slot{k}_price'] = np.nan if pd.isna(pv) else float(pv)
                    slot_vals[f'slot{k}_qty'] = np.nan if pd.isna(qv) else float(qv)
                    if k != slot_num and pd.notna(qv) and qv > 0 and qv not in _CS07_QTY_SENTINELS:
                        sibling_qtys.append(float(qv))
                var_str = str(int(row['cs07q02']))
                records.append({
                    't': wave,
                    'v': format_id(row['grappe']),
                    'visit': int(visit),
                    'variety': var_str,
                    'food': FULL_TIYA_CEREAL_VARIETIES[var_str],
                    'slot': int(slot_num),
                    'unit_code': int(row[ucol]) if shared_unit and pd.notna(row[ucol]) else pd.NA,
                    'Price': float(row[pcol]),
                    'Quantity': float(row[qcol]),
                    'has_gram_scale_sibling': any(q >= threshold_g for q in sibling_qtys),
                    'n_positive_sibling_slots': len(sibling_qtys),
                    **slot_vals,
                })
    cols = [
        't', 'v', 'visit', 'variety', 'food', 'slot', 'unit_code', 'Price', 'Quantity',
        'has_gram_scale_sibling', 'n_positive_sibling_slots',
        'slot1_price', 'slot1_qty', 'slot2_price', 'slot2_qty', 'slot3_price', 'slot3_qty',
    ]
    if not records:
        return pd.DataFrame(columns=cols)
    return pd.DataFrame(records)[cols].sort_values(
        ['visit', 'variety', 'slot', 'Quantity', 'Price'], kind='stable'
    ).reset_index(drop=True)


# ---------------------------------------------------------------------------
# Part B — GH #2592: EHCVM 2021–22 Section 16C vs 16A plot-link audit
# ---------------------------------------------------------------------------

#: The five per-plot uncertainty flags plus household/match indicators.
PLOT_LINK_FLAG_COLUMNS: tuple[str, ...] = (
    'FieldworkGroup',
    'MatchedTo16A',
    'CropCountMismatch',
    'PrincipalCropAbsent',
    'Either16ADiscrepancy',
    'RepeatedCropCode',
    'BothStandTypes',
    'SharesOver100',
    'PartialShares',
    'AnyFiveChecks',
    'HouseholdPlotConflict',
)


def _format_ehcvm_i(grappe: pd.Series, menage: pd.Series) -> pd.Series:
    """Format Niger EHCVM household ID ('E_' + grappe + '0' + 2-digit menage)."""
    g = grappe.map(format_id).astype('string')
    m = menage.map(lambda x: format_id(x, zeropadding=2)).astype('string')
    out = ('E_' + g + '0' + m).astype('string')
    return out.where(g.notna() & m.notna(), pd.NA)


def niger_2021_s16c_plot_checks_from_raw(
    s16a_codes: pd.DataFrame,
    s16c_codes: pd.DataFrame,
    *,
    source_obs: pd.Series | None = None,
    household_ids: pd.Series | None = None,
    wave: str = '2021-22',
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Compute Niger 2021–22 16C-vs-16A plot-link uncertainty flags.

    Reuses ``lsms_library.ehcvm_plantings`` (``uncoded_16c``, ``parcel_ids``,
    ``_plot_checks``, and ``_niger_2021_plot_checks``) directly so every flag
    matches ``Country('Niger').plantings()`` identically without reinventing
    any formula or mutating any source code, share, or parcel assignment.

    Returns ``(lines_df, plots_df)``:
      - ``lines_df``: one row per coded 16C line (preserving original
        ``source_pos`` captured before filtering, ``SourceObservation`` when
        provided, ``t``, ``i``, ``plot_id``, ``CropCode``, and all check flags);
      - ``plots_df``: one row per distinct ``(t, i, plot_id)`` key with
        ``n_lines`` and all plot-link indicators.
    """
    a = s16a_codes.rename(columns=str.lower).copy()
    c = s16c_codes.rename(columns=str.lower).reset_index(drop=True).copy()
    c['source_pos'] = np.arange(len(c), dtype='int64')
    if source_obs is not None:
        if len(source_obs) != len(c):
            raise ValueError('source_obs length must match unfiltered s16c_codes')
        c['SourceObservation'] = pd.Series(source_obs, dtype='string').reset_index(drop=True)

    keep = ~ehcvm_plantings.uncoded_16c(c)
    rows = c.loc[keep].copy()

    if household_ids is not None:
        if len(household_ids) != len(c):
            raise ValueError('household_ids length must match unfiltered s16c_codes')
        hh_series = pd.Series(household_ids, dtype='string').reset_index(drop=True).loc[keep]
    else:
        hh_series = _format_ehcvm_i(rows['grappe'], rows['menage'])

    hh = ['grappe', 'menage']
    gate = a[hh + ['s16aq00']].drop_duplicates().set_index(hh)
    if not gate.index.is_unique:
        raise ValueError('Conflicting household screens on the 16A roster')

    frame = pd.DataFrame(index=rows.index)
    frame['t'] = pd.Series(wave, index=rows.index, dtype='string')
    frame['i'] = hh_series.astype('string')
    frame['plot_id'] = ehcvm_plantings.parcel_ids(rows['s16cq02'], rows['s16cq03'])
    frame['source_pos'] = rows['source_pos'].astype('int64')
    if 'SourceObservation' in rows.columns:
        frame['SourceObservation'] = rows['SourceObservation'].astype('string')
    frame['FieldworkGroup'] = pd.to_numeric(rows['vague'], errors='coerce').astype('Int64')
    frame['CropCode'] = pd.to_numeric(rows['s16cq04'], errors='coerce').astype('Int64')
    frame['StandCode'] = pd.to_numeric(rows['s16cq07'], errors='coerce').astype('Int64')
    frame['intercropped'] = frame['StandCode'].map({1: False, 2: True}).astype('boolean')
    frame['percent_planted'] = pd.to_numeric(rows['s16cq08'], errors='coerce').astype('Float64')
    frame['PlantingScreenCode'] = (
        rows[hh].join(gate, on=hh, validate='many_to_one')['s16aq00'].astype('Int64')
    )
    frame['PlantingScreen'] = frame['PlantingScreenCode'].map({1: True, 2: False}).astype('boolean')

    # Reuse the exact GH #2575 check implementations from ehcvm_plantings.
    ehcvm_plantings._plot_checks(frame)
    ehcvm_plantings._niger_2021_plot_checks(frame, rows, a)

    key_c = hh + ['s16cq02', 's16cq03']
    a_keys = (
        a.rename(columns={'s16aq02': 's16cq02', 's16aq03': 's16cq03'})
         .dropna(subset=key_c)
         .set_index(key_c)
    )
    if not a_keys.index.is_unique:
        raise ValueError('Duplicate (grappe, menage, field, parcel) keys in 16A')
    matched = pd.MultiIndex.from_frame(rows[key_c]).isin(a_keys.index)
    frame['MatchedTo16A'] = pd.Series(matched, index=rows.index, dtype='boolean')

    frame['Either16ADiscrepancy'] = (
        frame['CropCountMismatch'] | frame['PrincipalCropAbsent']
    ).astype('boolean')
    within = (
        frame['RepeatedCropCode'].fillna(False)
        | frame['BothStandTypes'].fillna(False)
        | frame['SharesOver100'].fillna(False)
    )
    # AnyFiveChecks evaluates all 5 indicators on matched keys (NA where 16A
    # match is absent and no within-16C discrepancy already fired).
    any_five = (
        within | frame['CropCountMismatch'] | frame['PrincipalCropAbsent']
    ).astype('boolean')
    frame['AnyFiveChecks'] = any_five

    lines_df = frame.reset_index(drop=True)

    # Aggregate to one row per distinct (t, i, plot_id) key.
    # Every flag above is constant within (t, i, plot_id) by construction.
    plot_cols = ['t', 'i', 'plot_id', *PLOT_LINK_FLAG_COLUMNS]
    plot_sizes = (
        lines_df.groupby(['t', 'i', 'plot_id'], sort=False, dropna=False)
                .size()
                .rename('n_lines')
    )
    plots_df = (
        lines_df[plot_cols]
        .drop_duplicates(subset=['t', 'i', 'plot_id'])
        .set_index(['t', 'i', 'plot_id'])
        .join(plot_sizes, validate='one_to_one')
    )
    return lines_df, plots_df


def _niger_2021_panel_id_map() -> dict[str, str]:
    """Load Niger 2021-22 Wave->Country household ID walk from updated_ids.json."""
    path = countries_root() / 'Niger' / '_' / 'updated_ids.json'
    if not path.is_file():
        return {}
    raw = json.loads(path.read_text(encoding='utf-8')).get('2021-22') or {}
    return {str(k): str(v) for k, v in raw.items() if str(k) != str(v)}


def niger_2021_plot_link_flags(
    *,
    crop_production: pd.DataFrame | None = None,
    include_lines: bool = False,
    walk_panel_ids: bool = True,
):
    """Load held Niger 2021–22 16A/16C data and return opt-in plot-link flags.

    - Default (``crop_production=None``): returns the ``(t, i, plot_id)``
      DataFrame of plot-link indicators (or ``(lines_df, plots_df)`` when
      ``include_lines=True``). By default ``walk_panel_ids=True`` applies
      ``Niger/_/updated_ids.json`` (``'2021-22'``) so ``i`` matches
      ``Country('Niger')`` directly; pass ``walk_panel_ids=False`` for raw
      Wave-level ``E_<grappe>0<menage>`` IDs.
    - When ``crop_production`` is passed: attaches the opt-in indicator columns
      onto a **copy** of ``crop_production`` via exact 1:1 join on
      ``production_obs == SourceObservation`` for 2021–22 plot rows.
      ``Farm-level`` sale rows and non-2021–22 rows keep ``NA`` for all
      indicators; all original index levels, quantities, and sales remain
      unmodified.
    """
    base = countries_root() / 'Niger' / '2021-22' / 'Data'
    s16c_codes, _ = ehcvm_plantings.read_roster(base / 's16c_me_ner2021.dta')
    s16a_codes = get_dataframe(
        base / 's16a_me_ner2021.dta', convert_categoricals=False, missing_codes=False
    )
    raw_c = s16c_codes.rename(columns=str.lower)
    hh_ids = _format_ehcvm_i(raw_c['grappe'], raw_c['menage'])
    if walk_panel_ids:
        id_map = _niger_2021_panel_id_map()
        if id_map:
            hh_ids = hh_ids.replace(id_map).astype('string')
    lines_df, plots_df = niger_2021_s16c_plot_checks_from_raw(
        s16a_codes,
        s16c_codes,
        source_obs=s16c_codes['SourceObservation'],
        household_ids=hh_ids,
        wave='2021-22',
    )
    if crop_production is None:
        return (lines_df, plots_df) if include_lines else plots_df

    out = crop_production.copy()
    if 'production_obs' not in out.index.names:
        raise ValueError('crop_production must have production_obs in its index')
    obs = out.index.get_level_values('production_obs').astype('string')
    is_2021 = (
        np.asarray(out.index.get_level_values('t').astype('string') == '2021-22', dtype=bool)
        if 't' in out.index.names
        else np.ones(len(out), dtype=bool)
    )
    is_farm = (
        np.asarray(out.index.get_level_values('plot_id').astype('string') == 'Farm-level', dtype=bool)
        if 'plot_id' in out.index.names
        else np.zeros(len(out), dtype=bool)
    )
    lookup = lines_df.set_index('SourceObservation')[list(PLOT_LINK_FLAG_COLUMNS)]
    if not lookup.index.is_unique:
        raise ValueError('SourceObservation must be unique on 2021-22 16C lines')

    attach_mask = is_2021 & ~is_farm
    aligned = lookup.reindex(obs)
    for col in PLOT_LINK_FLAG_COLUMNS:
        vals = aligned[col].reset_index(drop=True)
        vals = vals.where(attach_mask, pd.NA)
        out[col] = vals.to_numpy()
        out[col] = out[col].astype(lookup[col].dtype)
    return out


def reconcile_niger_2021_s16d_sales(
    crop_production: pd.DataFrame,
    s16d_codes: pd.DataFrame | None = None,
) -> dict:
    """Verify household-crop sale conservation between s16d and crop_production.

    Applies the established GH #824 exact-duplicate drop
    (``s16d.duplicated(keep='first')``) and compares total sale count and
    total FCFA against served ``crop_production['Value_sold']`` for 2021–22.
    """
    if s16d_codes is None:
        base = countries_root() / 'Niger' / '2021-22' / 'Data'
        s16d_codes = get_dataframe(
            base / 's16d_me_ner2021.dta', convert_categoricals=False, missing_codes=False
        )
    dedup = s16d_codes.loc[~s16d_codes.duplicated(keep='first')].copy()
    raw_val = pd.to_numeric(dedup['s16dq06'], errors='coerce')
    n_sales_s16d = int(raw_val.notna().sum())
    total_fcfa_s16d = float(raw_val.sum())

    cp = crop_production
    if 't' in cp.index.names:
        cp = cp.loc[cp.index.get_level_values('t').astype(str) == '2021-22']
    is_farm = cp.index.get_level_values('plot_id').astype(str) == 'Farm-level'
    served_val = pd.to_numeric(cp['Value_sold'], errors='coerce')
    n_sales_served = int(served_val.notna().sum())
    total_fcfa_served = float(served_val.sum())
    n_farm_sales = int(served_val.loc[is_farm].notna().sum())
    farm_fcfa = float(served_val.loc[is_farm].sum())
    n_plot_sales = int(served_val.loc[~is_farm].notna().sum())
    plot_fcfa = float(served_val.loc[~is_farm].sum())

    return {
        'n_raw_s16d': int(len(s16d_codes)),
        'n_dedup_s16d': int(len(dedup)),
        'n_sales_s16d': n_sales_s16d,
        'total_fcfa_s16d': total_fcfa_s16d,
        'n_sales_served': n_sales_served,
        'total_fcfa_served': total_fcfa_served,
        'n_plot_row_sales': n_plot_sales,
        'plot_row_fcfa': plot_fcfa,
        'n_farm_level_sales': n_farm_sales,
        'farm_level_fcfa': farm_fcfa,
        'reconciles': (
            n_sales_s16d == n_sales_served
            and abs(total_fcfa_s16d - total_fcfa_served) < 1e-6
        ),
    }

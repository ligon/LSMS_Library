"""Wave-level formatting helpers for Ethiopia 2011-12.

Falls back to ``age_in_months // 12`` when ``hh_s1q04_a`` (years) is
missing.  All cleanup logic lives in ``../../_/_age_helpers.py``;
see there for why this isn't a wrapper around ``age_handler``.

GH #178.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd

import lsms_library.local_tools as _tools

_HELPERS = Path(__file__).resolve().parent.parent.parent / "_" / "_age_helpers.py"
_spec = importlib.util.spec_from_file_location("_ethiopia_age_helpers", _HELPERS)
_mod = importlib.util.module_from_spec(_spec)
_tools._exec_declared_source_module(_spec, _mod)


def Age(value):
    return _mod.age_components(value)


def household_roster(df):
    return _mod.run_household_roster(df)


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'total_cons_ann': ('total', 'household', 'year', 'nominal', None),
        'food_cons_ann': ('food', 'household', 'year', 'nominal', None),
        'nonfood_cons_ann': ('nonfood', 'household', 'year', 'nominal', None),
        'educ_cons_ann': ('education', 'household', 'year', 'nominal', None),
    },
    'household_size': 'hh_size',
}

_CONSUMPTION_EVIDENCE = {
    'total_cons_ann': {
        'Period': ('variable-label', 'Total annual household consumption'),
        'Basis, Prices': ('derived-from-data',
             'nom_totcons_aeq = total_cons_ann / adulteq exactly, and its label'
             ' is "Nominal annual consumption per adult equivalent", so '
             'total_cons_ann is the nominal household total'),
    },
    'food_cons_ann': {
        'Component, Period': ('variable-label', 'annual value of food consumption (selected items)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' exactly'),
    },
    'nonfood_cons_ann': {
        'Component, Period': ('variable-label',
             'annual expenditure on nonfood items (selected items)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' exactly'),
    },
    'educ_cons_ann': {
        'Component, Period': ('variable-label',
             'annual expenditure on education (including assistance)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' exactly'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)


# Only W1 records both purchases and use on the same field and crop
# (ledger 2432 §§2–4). Keep this inference out of the holder-level join.
SEED_GRAMS_KEY = 'Ethiopia::plot_inputs::seed-purchase-grams-tenfold'
_SEED_ANSWERS = [
    'pp_s5q03', 'pp_s5q05_a', 'pp_s5q05_b',
    'pp_s5q13', 'pp_s5q14_a', 'pp_s5q14_b',
    'pp_s5q17', 'pp_s5q18_a', 'pp_s5q18_b', 'pp_s5q19_a', 'pp_s5q19_b',
]


def derive_seed_purchase_grams_tenfold(seeds):
    """Inferred kg purchased on corroborated lines only, missing elsewhere.

    Require purchase Yes and explicit No to both free and previous-season
    seed. Only the grams change. Both positive gram answers must agree after
    scaling, with matching kg (a blank beside positive grams counts as zero).
    """
    from lsms_library.derivations import resolve_callable

    bought, used = seeds['pp_s5q05_b'], seeds['pp_s5q19_b']
    other = seeds[['pp_s5q14_a', 'pp_s5q14_b', 'pp_s5q18_a', 'pp_s5q18_b']]
    kg = seeds['pp_s5q05_a']
    match = (seeds['pp_s5q03'].eq(1) & seeds['pp_s5q13'].eq(2) & seeds['pp_s5q17'].eq(2)
             & ~other.gt(0).any(axis=1)
             & bought.between(1, 99) & bought.mod(1).eq(0) & used.eq(bought * 10)
             & kg.fillna(0).eq(seeds['pp_s5q19_a'].fillna(0)))
    combine = resolve_callable('lsms_library.countries.Ethiopia._.ethiopia:derive_kilos_plus_grams')
    return combine(kg, bought * 10).set_axis(seeds.index).where(match.fillna(False))


def _seed_purchase_lines(seeds):
    """Joinable inputs for the reviewed field-crop lines, with native blanks intact."""
    from lsms_library.derivations import resolve_callable

    country = 'lsms_library.countries.Ethiopia._.ethiopia:'
    plot_id = resolve_callable(country + '_plot_id_from')
    crop_map = resolve_callable(country + '_eth_crop_label_map_for_wave')('2011-12')
    corrected = derive_seed_purchase_grams_tenfold(seeds)
    crop = seeds['crop_code'].map(crop_map)
    take = corrected.notna() & crop.notna()
    fields = ['holder_id', 'parcel_id', 'field_id']
    index = pd.MultiIndex.from_arrays(
        [['2011-12'] * len(seeds), seeds['household_id'].map(_tools.format_id),
         plot_id(seeds, {k: k for k in fields}), ['Seed'] * len(seeds), crop],
        names=['t', 'i', 'plot_id', 'input', 'j'])
    lines = seeds.loc[take, ['household_id', *fields, 'crop_code', *_SEED_ANSWERS]].copy()
    lines['Quantity_purchased'] = corrected[take]
    lines.index = index[take]
    blank = lines[['pp_s5q05_a', 'pp_s5q19_a']].isna().any(axis=1)
    # Reject a native collision even if only one of the two lines matched.
    if len(lines) != 960 or blank.sum() != 85 or index.duplicated(keep=False)[take].any():
        raise RuntimeError(f'{SEED_GRAMS_KEY} expected 960 distinct purchases, 85 with a blank kg box')
    return lines.sort_index()


def apply_seed_purchase_grams(frame, seeds):
    """Stamp after plot_inputs_for_wave has selected one row per field and crop."""
    lines = _seed_purchase_lines(seeds)
    targets = frame.reindex(lines.index)
    original = lines['pp_s5q05_a'].fillna(0) + lines['pp_s5q05_b'] * 0.001
    if not (targets['Purchased'].fillna(False).all() and targets['Derivation'].isna().all()
            and targets['Quantity_purchased'].eq(original).fillna(False).all()
            and targets['Quantity'].sub(lines['Quantity_purchased']).abs().lt(1e-10).fillna(False).all()):
        raise RuntimeError(f'{SEED_GRAMS_KEY} could not match the reviewed purchases to seed use')
    frame.loc[lines.index, 'Quantity_purchased'] = lines['Quantity_purchased']
    frame.loc[lines.index, 'Derivation'] = SEED_GRAMS_KEY
    return frame


def inputs_seed_purchase_grams_tenfold(wave='2011-12'):
    """Original section 5 gates and quantity parts beside the inferred purchase."""
    if wave != '2011-12':
        raise ValueError(f'{SEED_GRAMS_KEY} applies only to 2011-12')
    path = Path(__file__).resolve().parents[1] / 'Data' / 'sect5_pp_w1.dta'
    return _seed_purchase_lines(_tools.get_dataframe(path, convert_categoricals=False,
                                                     missing_codes=False))

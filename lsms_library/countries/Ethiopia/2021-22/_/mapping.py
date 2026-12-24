"""Wave-level formatting functions for Ethiopia 2021-22 (W5).

The ``food_security`` function is picked up by name as the ``df_edit``
hook for the ``food_security`` request (see ``Wave.column_mapping`` /
``get_formatting_functions``).  It runs on the DataFrame after the 8
FIES item columns have been mapped to True/False/NaN, and it:

  1. coerces the 8 items to pandas nullable ``boolean`` dtype, and
  2. adds ``FIES_score`` = count of True across the 8 items (NaN only
     when all 8 items are NaN).
"""

import pandas as pd

FIES_ITEMS = [
    "Worried", "HealthyDiet", "FewFoods", "SkippedMeal",
    "AteLess", "RanOut", "Hungry", "WholeDay",
]


def food_security(df):
    """Coerce FIES items to nullable boolean and add FIES_score."""
    df = df.copy()

    items = [c for c in FIES_ITEMS if c in df.columns]
    for c in items:
        df[c] = df[c].astype("boolean")

    # Count of affirmative responses; NaN treated as not-counted for the
    # sum, but rows where every item is NaN get a NaN score (question not
    # administered / unit non-response), not a spurious 0.
    score = df[items].sum(axis=1, skipna=True)
    all_na = df[items].isna().all(axis=1)
    score = score.where(~all_na, other=pd.NA)
    df["FIES_score"] = score.astype("Int64")

    return df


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
        'fafh_cons_ann': ('food away from home', 'household', 'year', 'nominal', None),
        'utilities_cons_ann': ('utilities', 'household', 'year', 'nominal', None),
        'spat_totcons_aeq': ('total', 'per adult equivalent', 'year', 'spatially adjusted', None),
    },
    'household_size': 'hh_size',
}

_CONSUMPTION_EVIDENCE = {
    'total_cons_ann': {
        'Period': ('variable-label', 'Total annual consumption'),
        'Basis, Prices': ('derived-from-data',
             'nom_totcons_aeq = total_cons_ann / adulteq exactly, and its label'
             ' is "Nominal annual consumption per adult equivalent", so '
             'total_cons_ann is the nominal household total'),
    },
    'food_cons_ann': {
        'Component, Period': ('variable-label', 'annual value of food consumption (selected items)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'nonfood_cons_ann': {
        'Component, Period': ('variable-label',
             'annual expenditure on nonfood items (selected items)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'educ_cons_ann': {
        'Component, Period': ('variable-label',
             'annual expenditure on education (including assistance)'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'fafh_cons_ann': {
        'Component, Period': ('variable-label', 'annual expenditure on food away from home'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'utilities_cons_ann': {
        'Component, Period': ('variable-label', 'annual expenditure on utilities'),
        'Basis, Prices': ('derived-from-data',
             'total_cons_ann = food_cons_ann + nonfood_cons_ann + educ_cons_ann'
             ' + fafh_cons_ann + utilities_cons_ann exactly'),
    },
    'spat_totcons_aeq': {
        'Basis, Period, Prices': ('variable-label',
             'Annual consumption per AEQ, spatially adjusted (food prices only)'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)

# Formatting Functions for Nigeria GHS-Panel 2012-13 (W2)
#
# Every callable defined or imported here becomes a formatting function for
# BOTH W2 quarters (2012Q3, 2013Q1); keep this module to the table hooks below
# (including `individual_education`, `shocks`, `private_transfers` and `food_consumed`).
import os
import re
import sys

import pandas as pd

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', '..', '_'))

#: The W2 post-planting quarter, the only rows the hook below touches.
_PP_QUARTER = '2012Q3'
_NUMERIC_CODE = re.compile(r'\s*[-+]?\d+(\.\d+)?\s*')


def _unlabelled_code(x):
    """True for a raw numeric code: a number, or a string that is only one.

    With convert_categoricals=True a LABELLED answer arrives as its label
    text; a code the file's value labels do not define arrives as the bare
    number (4.0).  A label that harmonize_education does not map is still
    text, and is not touched.
    """
    if isinstance(x, bool) or x is None or x is pd.NA:
        return False
    if isinstance(x, (int, float)):
        return x == x                       # NaN is missing, not a code
    if isinstance(x, str):
        return bool(_NUMERIC_CODE.fullmatch(x))
    try:
        return bool(pd.notna(x)) and float(x) == float(x)
    except (TypeError, ValueError):
        return False


def individual_education(df):
    """W2 post-planting education: an unlabelled code is 'Unknown'.

    Ruling @ligon 2026-11-13 ("Serve 'Unknown'", red team delta D4).
    sect2_plantingw2 s2q8 holds three answers (codes 4, 19, 20, one member
    each) that its own value labels do not define; they are served as the
    canonical sentinel 'Unknown' instead of "4.0" / "19.0" / "20.0".  Only
    the 2012Q3 rows; a labelled answer harmonize_education does not map still
    passes through as recorded (GH #1292), and the post-harvest rows are
    untouched.  See Nigeria/_/CONTENTS.org (GH #1713).
    """
    col = 'Educational Attainment'
    if col not in df.columns or 't' not in df.index.names:
        return df
    pp = (df.index.get_level_values('t').astype(str) == _PP_QUARTER)
    values = df[col].astype(object)
    hit = pp & values.map(_unlabelled_code).to_numpy(dtype=bool)
    if hit.any():
        df = df.copy()
        df[col] = values.where(~hit, 'Unknown')
    return df


def private_transfers(df):
    """Section 6 receipt questions (GH #2276)."""
    from nigeria_transfers import private_transfers as rule
    return rule(df)


def shocks(df):
    """W2 shocks: one row per experienced shock (GH #1917).

    The occurrence rule and the S15Q4 rank map live in
    ``Nigeria/_/nigeria_shocks.py``; imported here, not at module level, so
    that they do not become W2 formatting functions.
    """
    from nigeria_shocks import experienced_shocks
    return experienced_shocks(df, '2012-13')


def food_consumed(df):
    """Food eaten in seven days at both visits, by source (issue 2352).

    The rule lives in ``Nigeria/_/nigeria_food_consumed.py``; imported here, not at
    module level, for the reason given on ``shocks``.
    """
    from nigeria_food_consumed import food_consumed as rule
    return rule(df)


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'totcons': ('total', 'per capita', 'year', None, None),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'totcons': {
        'Basis, Period': ('annualisation-check',
             'Ruling S4. The item columns sum to totcons. Separately, for '
             'kerosene and firewood, item times hhsize matches the reported '
             '30-day spending times 365/30 to 0.1% in over 97.5% of cases '
             'with positive amounts in both files, at each visit.'),
        'Prices': ('not-stated',
             'no label or document says whether the amounts are deflated. '
             'Kerosene and firewood are not; the food items were not checked. '
             'The held file is a CSV and has no labels'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)


def labor(df):
    """Section 3 jobs for both interviews (GH #2275)."""
    from nigeria_employee_pay import labor as rule
    return rule(df)

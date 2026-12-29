# Formatting Functions for Nigeria GHS-Panel 2023-24 (W5)
import os
import sys

import pandas as pd

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                             '..', '..', '_'))
from nigeria import _C8_DERIVATION_KEY, _C8_DROP_DERIVATION_KEY, _c8_raw_inputs

# GH #834 derivation/deletion callables, registered in
# Nigeria/_/derivations.yml against THIS module (a wave-scoped
# `lsms_library.countries.Nigeria.<wave>._.mapping` path, not the country
# module).  The shared logic stays in Nigeria/_/nigeria.py; these wrappers
# only resolve the wave and call it.  NOTE (measured 2026-09-13): this does
# NOT shrink the cache blast radius to `community_prices` -- `Wave._input_hash`
# hashes every `.py` in a wave's `_/` dir (the `binp:` loop) into EVERY table
# that wave builds, and the country `_table_cache_hash` folds every wave in,
# so editing any of these files still re-warms all 24 Nigeria tables.  The
# wave-scope placement keeps the registry path off the country module on
# principle (AGENTS.md), but the per-table saving the Togo precedent implies
# is NOT realised by the current hasher.
_DERIVATION_KEY = _C8_DERIVATION_KEY
_DROP_KEY = _C8_DROP_DERIVATION_KEY


def _folder(wave):
    """Resolve a folder ('2023-24') or PH-quarter ('2024Q1') spelling to the
    wave folder."""
    from nigeria import Waves, wave_folder_map
    return wave if wave in Waves else wave_folder_map[wave]


# The two visits share a physical producer. See the W4 decision in GH #881.
W5_LAST_PURCHASE_KEY = 'Nigeria::food_acquired::w5-last-purchase-30d'
W5_FOOD = {
    '2023Q3': ('../Data/Post Planting Wave 5/Household/sect6b_plantingw5.dta', 's6bq'),
    '2024Q1': ('../Data/Post Harvest Wave 5/Household/sect5b_harvestw5.dta', 's5bq'),
}
_W5_RAW = ('6', '7a', '7b', '7b_os', '7c', '7_cvn', '8',
           '3', '4', '5', '2a', '2b', '2b_os', '2c', '2_cvn')


def derive_w5_metric_quantity(quantity, unit, factor):
    """The survey equivalent, withheld for conflicting direct metrics."""
    from nigeria import w5_metric_check

    _, held = w5_metric_check(quantity, unit, factor)
    return (quantity * factor).mask(held)


def derive_w5_last_purchase_30d(quantity, expenditure, quantity_kg):
    """Identity. The derivation records the event window without prorating."""
    return pd.DataFrame({'Quantity': quantity, 'Expenditure': expenditure,
                         'Quantity_kg': quantity_kg})


def stamp_w5_last_purchase_window(frame):
    """Identify the purchase event after collapsing duplicate acquisition keys."""
    from nigeria import W5_METRIC_CONFLICT_KEY
    from lsms_library.derivations import union_keys

    out = frame.copy()
    t = out.index.get_level_values('t')
    s = out.index.get_level_values('s')
    stamp = out.get('Derivation', pd.Series(pd.NA, index=out.index)).astype('string')
    conflict = stamp.eq(W5_METRIC_CONFLICT_KEY).fillna(False)
    if (stamp.notna() & ~conflict).any():
        raise ValueError('W5 food_acquired already carries another Derivation')
    purchased = t.isin(W5_FOOD) & (s == 'purchased')
    stamp.loc[purchased] = W5_LAST_PURCHASE_KEY
    stamp.loc[purchased & conflict] = union_keys([W5_LAST_PURCHASE_KEY, W5_METRIC_CONFLICT_KEY])
    out['Derivation'] = stamp
    return out


def _w5_sources():
    from lsms_library.local_tools import get_dataframe

    for t, (path, p) in W5_FOOD.items():
        source = os.path.join(os.path.dirname(os.path.abspath(__file__)), path)
        yield t, p, get_dataframe(source, convert_categoricals=False)


def w5_metric_conflicts():
    """Count explicit metric conflicts on all positive Q2 and Q7 answers.

    Read the native files even with a warm table. Q2 may describe only
    consumption from stock and never contribute an acquisition (GH #2019).
    """
    from nigeria import w5_metric_check

    reports = []
    for t, p, df in _w5_sources():
        for block in ('2', '7'):
            prefix = p + block
            checked, held = w5_metric_check(df[prefix + 'a'], df[prefix + 'b'],
                                             df[prefix + '_cvn'])
            reports.append((t, prefix, int(checked.sum()), int(held.sum())))
    return pd.DataFrame(reports, columns=['t', 'question', 'checked', 'conflicts'])


def _w5_inputs(wave, *, conflicts_only):
    if _folder(wave) != '2023-24':
        raise ValueError('W5 food derivations require a 2023-24 visit')
    import nigeria
    from lsms_library.transformations import U_UNKNOWN

    pieces = []
    roles = [('purchased', '7a', '7')]
    if conflicts_only:
        roles.extend([('produced', '4', '2'), ('inkind', '5', '2')])
    for t, p, df in _w5_sources():
        cols = ['hhid', 'item_cd'] + [p + k for k in _W5_RAW]
        items, units = nigeria.harmonized_food_labels(t), nigeria.food_unit_labels(t)
        for role, quantity, block in roles:
            prefix = p + block
            _, held = nigeria.w5_metric_check(df[p + quantity], df[prefix + 'b'],
                                              df[prefix + '_cvn'])
            active = held if conflicts_only else (df[p + '7a'].gt(0) | df[p + '8'].gt(0))
            raw = df.loc[active, cols].copy()
            unit = nigeria.w5_food_unit(raw[prefix + 'b'], raw[prefix + 'c'],
                                        raw[prefix + 'b_os'], units)
            unit = unit.mask(held.loc[active], U_UNKNOWN)
            raw.index = pd.MultiIndex.from_arrays(
                [[t] * len(raw), raw.hhid.astype(int).astype(str),
                 raw.item_cd.replace(items).values, unit,
                 [role] * len(raw)], names=['t', 'i', 'j', 'u', 's'])
            pieces.append(raw)
    return pd.concat(pieces).sort_index()


def inputs_food_acquired_w5_last_purchase(wave='2023-24'):
    """Original purchase and consumption answers on each W5 purchase key."""
    return _w5_inputs(wave, conflicts_only=False)


def inputs_food_acquired_w5_metric_conflict(wave='2023-24'):
    """Recover the reported unit and factor on withheld W5 measurements."""
    return _w5_inputs(wave, conflicts_only=True)


def derive_c8_metric_package_unit_price(price, size_quantity):
    """Per-unit price of a C8 row whose recorded price is of a PACKAGE.

    Section C8 prices "a quantity of ONE (1) [ITEM]" in a stated unit and
    size; where the coded size (c8aq2_c: '24. 75 CL'; the c8aq2_a quantity
    and c8aq2_cvn kg/l factor agree with the code) states a metric quantity
    the reported Naira figure is the price of that package, so the per-unit
    price is ``price / size_quantity`` with ``size_quantity`` in the base
    metric unit (g or cl).  Vectorised; NaN where the size quantity is
    missing or not positive (those rows are dropped by the caller, never
    served).
    """
    p = pd.to_numeric(pd.Series(price), errors='coerce')
    q = pd.to_numeric(pd.Series(size_quantity), errors='coerce')
    return (p / q.where(q > 0)).to_numpy()


def inputs_community_prices(wave='2023-24'):
    """The registry `inputs` callable: raw C8 rows for the derived cells.

    Raw surveyed fields -- cluster id, item, unit label, size label, size
    quantity, reported price -- one row per W5 C8 record whose coded size
    (c8aq2_c) names a metric quantity (exactly the rows whose served Price
    this derivation divides).
    """
    return _c8_raw_inputs(_folder(wave), keep='derived')


def inputs_c8_unrecorded_size_drop(wave):
    """The deletion entry's `inputs` callable: the DROPPED W5 rows.

    One row per W5 C8 record whose unit is metric (g / cl / Kg / l) but
    whose coded size c8aq2_c is blank and not '99. ONE SIZE ONLY': the 133
    rows on '2. GRAMS (G)' and the 49 on '4. CENTLITRES (CL)' -- the only W5
    metric-unit rows with no recorded size.  (The 49 were served as 'l'
    until GH #587 corrected the decoder's 'CENTLITRES' typo.  W5's 937 Kg +
    455 l rows with a blank size are SERVED under
    the base unit: a blank size beside KILOGRAMS reads as one kilogram; the
    c8aq2_a quantity and c8aq2_cvn factor agree.)  A dropped row has
    nowhere to carry a Derivation key, so the registry entry carries
    `rows: 0` and these are its inputs.
    """
    return _c8_raw_inputs(_folder(wave), keep='dropped')


# ---------------------------------------------------------------------------
# shocks (GH #1917): post-harvest Section 12
# ---------------------------------------------------------------------------

#: s12q3 "When did the most recent [SHOCK] affect your household?", value
#: label s15aq3 of sect12_harvestw5.dta (the form prints 2022...0, 2023...1).
#: The served Year is the label's calendar year, never the code.
SHOCK_YEAR = {'0. 2022': 2022, '1. 2023': 2023, '2. 2024': 2024}


def private_transfers(df):
    """Sections 1E and 11 receipt questions (GH #2276)."""
    from nigeria_transfers import private_transfers as rule
    return rule(df)


def shocks(df):
    """W5 shocks: Year and the two effects decoded, then the GH #1917 rule.

    ``Year`` comes from the s12q3 label through ``SHOCK_YEAR`` (an unknown
    label raises); ``AffectedIncome`` / ``AffectedAssets`` are s12q4a / s12q4b,
    YES / NO as True / False.  The rule (``Nigeria/_/nigeria_shocks.py``) is
    imported here, not at module level, so that it is not a W5 formatting
    function.
    """
    from nigeria_shocks import SCREEN, NigeriaShocksError, decode, experienced_shocks
    out = df.copy()
    if 'Year' in out.columns:
        years = []
        for v in out['Year'].astype(object):
            if v is None or (not isinstance(v, str) and pd.isna(v)):
                years.append(pd.NA)
            elif str(v).strip() in SHOCK_YEAR:
                years.append(SHOCK_YEAR[str(v).strip()])
            else:
                raise NigeriaShocksError(
                    f'Nigeria 2023-24 shocks: unrecognised s12q3 year {v!r} (GH #1917)')
        out['Year'] = pd.array(years, dtype='Int64')
    for col in ('AffectedIncome', 'AffectedAssets'):
        if col in out.columns:
            out[col] = pd.array([decode(v, SCREEN, col, '2023-24')
                                 for v in out[col].astype(object)], dtype='boolean')
    return experienced_shocks(out, '2023-24')


# --- consumption (GH #2212 stage 2) --------------------------------------
# The producer's own household consumption aggregates, served as released.
# Each series: (Component, Basis, Period, Prices, PriceBase).  Where each
# convention comes from is in _CONSUMPTION_EVIDENCE; tests/
# test_consumption_stage2.py checks the identities on the file.  The numbers the
# checks gave are in ../../_/CONTENTS.org.
from lsms_library.consumption import melt_aggregates as _melt_aggregates  # noqa: E402

_CONSUMPTION = {
    'series': {
        'totcons_adj': ('total', 'per capita', 'year', 'spatially and temporally adjusted', '2023'),
    },
    'household_size': 'hhsize',
}

_CONSUMPTION_EVIDENCE = {
    'totcons_adj': {
        'Basis, Period, PriceBase': ('variable-label',
             'Total cons exp, annual, pc, 2023 prices, spatio-temporal '
             'adjustment within surve[y; cut at 80 characters]'),
        'Prices': ('variable-label',
             'the same label; reg_def_mean is the "Spatial price deflator, '
             'average of two visits"'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)


def labor(df):
    """Section 4A main jobs in the two visits (GH #2275)."""
    from nigeria_employee_pay import labor as rule
    return rule(df)


def food_consumed(df):
    """Food eaten in seven days, by source (issue 2352).

    The rule lives in ``Nigeria/_/nigeria_food_consumed.py``; imported here, not at
    module level, for the reason given on ``shocks``.
    """
    from nigeria_food_consumed import food_consumed as rule
    return rule(df)

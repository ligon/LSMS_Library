# Formatting Functions for Nigeria GHS-Panel 2015-16 (W3)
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
    """Resolve a folder ('2015-16') or PH-quarter ('2016Q1') spelling to the
    wave folder."""
    from nigeria import Waves, wave_folder_map
    return wave if wave in Waves else wave_folder_map[wave]


def derive_c8_metric_package_unit_price(price, size_quantity):
    """Per-unit price of a C8 row whose recorded price is of a PACKAGE.

    W3's size is the FREE-TEXT c8q2b, blank on 13,767 of the 13,768
    metric-unit rows; the handful stating a quantity ('300gram', 'one 75cl
    bottle', 'one 450g tin') parse to a package size, so the reported Naira
    figure is the price of that package and the per-unit price is
    ``price / size_quantity`` in the base metric unit (g or cl).  The rest
    are DROPPED (see `Nigeria::community_prices::c8-unrecorded-size-drop`).
    Vectorised; NaN where the size quantity is missing or not positive
    (those rows are dropped by the caller, never served).
    """
    p = pd.to_numeric(pd.Series(price), errors='coerce')
    q = pd.to_numeric(pd.Series(size_quantity), errors='coerce')
    return (p / q.where(q > 0)).to_numpy()


def inputs_community_prices(wave='2015-16'):
    """The registry `inputs` callable: raw C8 rows for the derived cells.

    Raw surveyed fields -- cluster id, item, unit label, size text, parsed
    size quantity, reported price -- one row per W3 C8 record whose free-text
    size stated a metric quantity (exactly the rows whose served Price this
    derivation divides).
    """
    return _c8_raw_inputs(_folder(wave), keep='derived')


def inputs_c8_unrecorded_size_drop(wave):
    """The deletion entry's `inputs` callable: the DROPPED W3 rows.

    One row per W3 C8 record whose unit is g / cl but whose free-text size
    c8q2b records no quantity: 13,767 of the 13,768 g/cl rows (the 13,768th
    parses '50cl' and is derived, not dropped).  The 2,597 Kg and 836 l rows
    with the same blank field were in this set until GH #587 (2026-11-13);
    they price per kilogram / per litre and are served.  A price of an unrecorded package is not
    a per-unit price, so the build drops these rather than serving them
    mis-scaled (~189x/~42x measured); a dropped row has nowhere to carry a
    Derivation key, so the registry entry carries `rows: 0` and these are
    its inputs.
    """
    return _c8_raw_inputs(_folder(wave), keep='dropped')


def inputs_c8_household_numbering(wave='2015-16'):
    """The registry `inputs` callable for `w3-c8-household-numbering` (GH #2176).

    One row per priced C8 record whose served `u` is not the container the price file
    prints: the recorded number ``c8q2``, its printed label, the household numbering's
    label and the price, indexed by the served (t, v, j, u, variety, obs).
    """
    import nigeria as ng
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    folder = _folder(wave)
    foods, pieces = ng._crop_labels_from_anywhere(), []
    for sp in ng._C8_SOURCE[folder]:
        fn = str(countries_root() / 'Nigeria' / folder / sp['fn'])
        raw = get_dataframe(fn, convert_categoricals=False)
        label = get_dataframe(fn)[sp['unit']].astype('string')
        code = pd.to_numeric(raw[sp['unit']], errors='coerce')
        out = pd.DataFrame({
            't': ng.PH_QUARTER[folder],
            'v': raw.apply(lambda r: ng.cluster_id(r['state'], r['lga'], r['ea']), axis=1),
            'j': pd.to_numeric(raw[sp['item']], errors='coerce').astype('Int64')
                   .map(foods).astype('string'),
            'u': ng.derive_c8_household_unit(code),
            'variety': ng.C8_NO_VARIETY, 'obs': int(sp['obs']),
            'item_cd': raw[sp['item']], 'c8q2': code, 'c8q2_label': label,
            'household_label': code.map(ng.W3_PH_HOUSEHOLD_UNIT_CARD).astype('string'),
            'c8q3': pd.to_numeric(raw[sp['price']], errors='coerce')})
        printed = label.map(ng._canon_community_unit).astype('string')
        keep = (out[['v', 'j', 'u']].notna().all(axis=1) & printed.notna()
                & printed.ne(out['u']) & out['c8q3'].gt(0)).fillna(False)
        pieces.append(out[keep])
    return pd.concat(pieces).set_index(['t', 'v', 'j', 'u', 'variety', 'obs']).sort_index()


def private_transfers(df):
    """Section 6 receipt questions (GH #2276)."""
    from nigeria_transfers import private_transfers as rule
    return rule(df)


def shocks(df):
    """W3 shocks: one row per experienced shock (GH #1917).

    The occurrence rule and the s15aq4 rank map live in
    ``Nigeria/_/nigeria_shocks.py`` (on sys.path above); imported here, not
    at module level, so that they do not become W3 formatting functions.
    """
    from nigeria_shocks import experienced_shocks
    return experienced_shocks(df, '2015-16')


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
             'Kerosene and firewood are not; the food items were not checked'),
    },
}


def consumption(df):
    """The wave's released consumption aggregates, one row per household and series."""
    return _melt_aggregates(df, **_CONSUMPTION)


def food_consumed(df):
    """Food eaten in seven days, by source (issue 2352).

    The rule lives in ``Nigeria/_/nigeria_food_consumed.py``; imported here, not at
    module level, for the reason given on ``shocks``.
    """
    from nigeria_food_consumed import food_consumed as rule
    return rule(df)


def labor(df):
    """Section 3 jobs for both interviews (GH #2275)."""
    from nigeria_employee_pay import labor as rule
    return rule(df)

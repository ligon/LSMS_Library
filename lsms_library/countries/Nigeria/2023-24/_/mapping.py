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

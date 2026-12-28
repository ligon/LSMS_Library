# Formatting Functions for Nigeria GHS-Panel 2010-11 (W1)
#
# GH #1035 (rulings @ligon 2026-10-18, amended 2026-10-19): the W1
# post-harvest food module's sized unit codes 11-95 come from the agriculture
# production-unit card, and the card states each container's size
# ('Sack/Bag: Small (20 kg)').  The stated weight is served -- through the
# `survey_kg` rung, as `Quantity_kg` -- ONLY where the row records a FRACTION
# of the container (0 < Quantity < 1).  A quantity of one or more containers
# reads as a count of a local unit (red team r1: those rows price at a median
# 0.032x the item's own Kg-row price at the card weight), so it keeps the
# price-ratio inference it always had, under its weightless `u` label.
#
# Registered as `Nigeria::food_acquired::w1-card-weight` in
# Nigeria/_/derivations.yml against THIS module.  Placed at wave scope rather
# than in Nigeria/_/nigeria.py for locality only: `Wave._input_hash` hashes
# every `.py` in a wave's `_/` dir into every table that wave builds, and the
# country hash folds every wave, so an edit here re-warms all of Nigeria
# either way (CLAUDE.md "Derived Values"; the 2018-19 mapping.py measured it).
#
# This module is also loaded by `Wave.formatting_functions` for every
# 2010-11 YAML build, so it must stay import-cheap (no data reads at import)
# and must not define a callable named after a 2010-11 table or column --
# except a deliberate table hook. For example, `assets` (GH #1730)
# moved here from the former wave module `2010-11.py` so that a single module
# defines it (`Wave.formatting_functions` merges the two in set order).
import contextlib
import os
import sys

import numpy as np
import pandas as pd

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.append(os.path.join(_HERE, '..', '..', '_'))

CARD_WEIGHT_DERIVATION = 'Nigeria::food_acquired::w1-card-weight'

#: The post-harvest (2011Q1) food module, exactly as `food_acquired.py` reads
#: it: each acquisition source's own quantity and unit (GH #591).
W1_PH_ROUND = '2011Q1'
W1_PH_FOOD_FILE = '../Data/sect10b_harvestw1.csv'
W1_PH_SOURCES = {
    'purchased': {'quantity': 's10bq3a', 'unit': 's10bq3b'},
    'produced':  {'quantity': 's10bq5a', 'unit': 's10bq5b'},
    'inkind':    {'quantity': 's10bq6a', 'unit': 's10bq6b'},
}
W1_PH_EXPENDITURE = 's10bq4'

#: Survey-stated MASS of each sized container code, kilograms.  Transcribed
#: from sect10b_harvestw1.dta, value-label set SP10BQ2B (shared by
#: s10bq2b/3b/5b/6b): '11 Sack/Bag: Small (20 kg)' ... '83 Pick-up Van: Big
#: (2,500 kg)'.  The three Bundle labels are truncated at Stata's 60
#: characters ('...: Small (1', '...: Medium (', '...: Big (40'); their 15 / 25
#: / 40 kg are from the survey's own 2010-11/Data/w1agnsconversion.csv
#: (nscode 61/62/63, one value for every crop), which carries the label
#: weight for every other code here too.  Every weight is at least 3 kg, so
#: the `0 < Quantity < 1` rule can never select a row whose quantity equals
#: its card weight (a kg figure keyed into the quantity field; 165 rows).
W1_PH_CARD_KG = {
    11: 20.0, 12: 50.0, 13: 100.0, 14: 120.0,          # Sack/Bag
    21: 15.0, 22: 30.0, 23: 50.0, 24: 75.0,            # Basket
    31: 10.0, 32: 25.0, 33: 40.0, 34: 75.0,            # Basin
    41: 5.0, 42: 8.0, 43: 15.0,                        # Bunch (plantain / FFB)
    51: 3.0, 52: 5.0, 53: 8.0,                         # Tuber of yam
    61: 15.0, 62: 25.0, 63: 40.0,                      # Bundle
    71: 60.0, 72: 85.0, 73: 110.0, 74: 150.0,          # Wheelbarrow
    81: 1500.0, 82: 2000.0, 83: 2500.0,                # Pick-up van
}

#: The jerry can / keg / rubber of palm oil codes state a VOLUME ('Small(10
#: Lt.)' ... 'Drum (200 Lt.)').  Recorded, and deliberately NOT served as
#: kilograms: a `Quantity_kg` built from litres would assert 1 l = 1 kg as a
#: SURVEY figure, which `volume_as_mass=False` cannot decline and which would
#: carry the density assumption into the price-per-kg baseline that
#: `transformations._BASELINE_UNIT_CONVERSION` keeps volumes out of.
W1_PH_CARD_LITRES = {91: 10.0, 92: 20.0, 93: 25.0, 94: 50.0, 95: 200.0}


def derive_w1_card_weight_kg(quantity, card_kg):
    """Kilograms of a W1-PH row recorded as a FRACTION of a sized container.

    ``Quantity_kg = Quantity x card_kg`` where ``0 < Quantity < 1`` and the
    row's unit is a sized container with a stated mass; NaN otherwise --
    including every row of one or more containers, which keeps the
    price-ratio inference (GH #1035 amended ruling).  Vectorised over the
    served rows (``Quantity`` after the build's duplicate-key collapse).
    """
    q = pd.to_numeric(pd.Series(quantity), errors='coerce').to_numpy(dtype=float)
    k = pd.to_numeric(pd.Series(card_kg), errors='coerce').to_numpy(dtype=float)
    take = (q > 0) & (q < 1) & np.isfinite(k) & (k > 0)
    return np.where(take, q * k, np.nan)


def _card_kg_by_label():
    """``{served 2011Q1 u label: card kg}`` -- through the same per-round
    decode the build uses (`nigeria.food_unit_labels`), so a relabelled
    ``2010-11`` column is followed rather than silently missed."""
    from nigeria import food_unit_labels
    labels = food_unit_labels(W1_PH_ROUND)
    return {labels[c]: kg for c, kg in W1_PH_CARD_KG.items()}


def stamp_w1_card_weight(harvest):
    """``Quantity_kg`` and ``Derivation`` on the built 2011Q1 frame.

    Applied to the frame `nigeria.food_acquired_for_wave` returns, i.e.
    AFTER its duplicate-key collapse, so the rule reads the served
    ``Quantity`` and the stamp cannot ride a row a collapse later discards.
    Rows the rule does not select keep ``Quantity_kg`` NA and ``Derivation``
    NA.
    """
    if 'Quantity_kg' in harvest.columns:
        raise ValueError('W1-PH food_acquired already carries Quantity_kg')
    out = harvest.copy()
    t = np.asarray(out.index.get_level_values('t').astype(str))
    u = pd.Series(out.index.get_level_values('u').astype(str))
    card = u.map(_card_kg_by_label()).to_numpy(dtype=float)
    card = np.where(t == W1_PH_ROUND, card, np.nan)
    kg = derive_w1_card_weight_kg(out['Quantity'], card)
    out['Quantity_kg'] = kg
    derivation = pd.Series(pd.NA, index=out.index, dtype='string')
    derivation[np.isfinite(kg)] = CARD_WEIGHT_DERIVATION
    out['Derivation'] = derivation
    return out


#: GH #1730: the per-unit roster's unit number (sect5b_plantingw1
#: `item_number`, 1..n within a household x asset), read by `data_info.yml`'s
#: `df_detail` only so that `assets` can count and order a key's units.
ASSET_UNIT = '_item_number'


def assets(df):
    """W1 assets: per-unit rows for the canonical collapse (GH #1730).

    Ruling @ligon 2026-12-01.  `data_info.yml` left-merges the per-unit roster
    sect5b_plantingw1 onto the household x asset grid sect5_plantingw1, so a
    grid key with detail arrives as one row per unit (`Quantity` repeated from
    the grid) and a grid-only key as one row with no unit.  Core's (t, i, j)
    collapse (`country._normalize_dataframe_index`) then treats W1 as it
    treats W2: it SUMS `Value` (`feature._ADDITIVE_MEASURE_COLUMNS`) and
    SELECTS the most complete row for `Quantity` and `Age`, which is the
    first unit that reports an age.  Age is reported, not averaged.

    This hook reduces nothing.  It

    * orders each key's units by unit number, so that "first" means unit
      number rather than file order (the two agree on the held file, as
      `item_seq` and file order agree in W2);
    * blanks `Value` on every unit of a key that is not EXACT-COUNT and FULLY
      PRICED -- the roster's units for the key number exactly the grid's
      `Quantity`, and each has a recorded resale amount (zero is recorded).
      The collapse sums a blanked key to NA (`min_count=1`), so `Value` is the
      sum of the complete reported unit amounts on the exact-count keys and
      missing on the others; excess units are not trimmed and missing
      amounts are not filled.  `Age` is not restricted: W2's rule serves it
      on keys whose counts differ too;
    * drops the unit number, which must be neither served nor audited.

    The resale amount (`s5q4`, labelled "if you wanted to sell one of this
    today, how much would you...") is hypothetical, not an observed sale.
    """
    if ASSET_UNIT not in df.columns:
        return df
    levels = list(df.index.names)
    out = (df.set_index(ASSET_UNIT, append=True)
             .sort_index(level=[*levels, ASSET_UNIT], sort_remaining=False)
             .reset_index(ASSET_UNIT))
    counts = out.groupby(level=levels, sort=False)[[ASSET_UNIT, 'Value']].transform('count')
    n_units = counts[ASSET_UNIT].to_numpy(dtype=float, na_value=np.nan)
    n_priced = counts['Value'].to_numpy(dtype=float, na_value=np.nan)
    grid = out['Quantity'].to_numpy(dtype=float, na_value=np.nan)
    out['Value'] = out['Value'].where((n_units == grid) & (n_priced == n_units))
    return out.drop(columns=ASSET_UNIT)


def private_transfers(df):
    """Section 6 receipt questions (GH #2276)."""
    from nigeria_transfers import private_transfers as rule
    return rule(df)


def shocks(df):
    """W1 shocks: one row per experienced shock (GH #1917).

    The occurrence rule lives in ``Nigeria/_/nigeria_shocks.py`` (on sys.path
    above); it is imported here, not at module level, so that it does not
    become a W1 formatting function.  W1's ``Rank`` is read from its three
    export columns by ``w1_rank``: served where they hold one distinct labelled
    value, NA elsewhere (ruling 2026-12-11, item 3; see ``data_info.yml``).  A
    row whose recorded rank is withheld carries
    ``Nigeria::shocks::w1-rank-withheld`` in ``Derivation`` (coordinator call
    2026-12-11; ``Nigeria/_/derivations.yml``).
    """
    from nigeria_shocks import experienced_shocks, w1_rank, w1_rank_withheld
    return experienced_shocks(df, '2010-11', rank=w1_rank(df, '2010-11'),
                              derivation=w1_rank_withheld(df, '2010-11'))


#: The W1 shocks file (post-harvest Section 15A), as data_info.yml reads it.
W1_SHOCKS_FILE = 'Post Harvest Wave 1/Household/sect15a_harvestw1.dta'

#: The raw variables of W1's one rank question, in export order.
W1_RANK_VARIABLES = ['s15aq4a', 's15aq4b', 's15aq4c']


def inputs_shocks_w1_rank_withheld(wave='2010-11'):
    """Registry `inputs` of ``Nigeria::shocks::w1-rank-withheld``.

    Re-reads the W1 shocks file through the wave's own column mapping (so
    ``t``, ``i`` and ``Shock`` are formatted as served) and returns, at
    ``(t, i, Shock)``, the rows the hook stamps -- a rank recorded and ``Rank``
    withheld -- with the ORIGINAL variables ``s15aq4a`` / ``s15aq4b`` /
    ``s15aq4c`` as the file's own labels (a code without a label arrives as a
    bare number).  ``i`` is the survey's ``hhid``; ``Country.derivation_inputs``
    re-keys it through ``updated_ids`` as the served table is.
    """
    if wave != '2010-11':
        raise ValueError(f'Nigeria::shocks::w1-rank-withheld is a 2010-11 derivation, not {wave!r}')
    from nigeria_shocks import w1_rank_withheld

    from lsms_library.country import Country
    from lsms_library.local_tools import df_data_grabber

    wave_obj = Country('Nigeria')[W1_PH_ROUND]
    spec = dict(wave_obj.resources['shocks'])
    spec['myvars'] = {name: name for name in W1_RANK_VARIABLES}
    mapping = wave_obj.column_mapping('shocks', spec)
    mapping.pop('df_edit', None)
    (filename, cols), = mapping.items()
    if filename != W1_SHOCKS_FILE:
        raise ValueError(f'W1 shocks reads {filename!r}, not {W1_SHOCKS_FILE!r}')
    raw = df_data_grabber(str(wave_obj.file_path / 'Data' / filename),
                          cols['idxvars'], **cols['myvars'])
    rank_cells = raw.rename(columns={name: f'_fu_rank_{k}'
                                     for k, name in enumerate(W1_RANK_VARIABLES, 1)})
    keyed = pd.Series(w1_rank_withheld(rank_cells, wave), index=raw.index).notna()
    return raw.loc[keyed.to_numpy(), W1_RANK_VARIABLES].sort_index()


def inputs_food_acquired_w1_card_weight(wave='2010-11'):
    """The registry `inputs` callable: raw sect10b_harvestw1 answers.

    One row per DERIVED served row, indexed ``(t, i, j, u, s)`` exactly as
    the served table is -- ``i`` and ``j`` decoded as the build decodes
    them (``j`` through ``harmonized_food_labels(W1_PH_ROUND)``, the same
    quarter-specific food decode as the served row, GH #1144), ``u``
    through the per-round unit decode -- with the source row's ORIGINAL
    variables as columns: ``hhid``, ``item_cd``, ``s10bq3a`` / ``s10bq3b`` /
    ``s10bq4`` (purchases), ``s10bq5a`` / ``s10bq5b`` (own production),
    ``s10bq6a`` / ``s10bq6b`` (gifts).  The source row repeats once per
    derived source.  The card weight itself is ``W1_PH_CARD_KG`` above.
    """
    if wave != '2010-11':
        raise ValueError(f'{CARD_WEIGHT_DERIVATION} is a 2010-11 derivation, not {wave!r}')
    import nigeria
    from lsms_library.local_tools import format_id, get_dataframe

    raw_vars = ['hhid', 'item_cd', 's10bq3a', 's10bq3b', W1_PH_EXPENDITURE,
                's10bq5a', 's10bq5b', 's10bq6a', 's10bq6b']
    # Match the build's cwd (make) for its relative raw-source path.
    # Both served rows and raw input keys use the same food quarter.
    with contextlib.chdir(_HERE):
        served = stamp_w1_card_weight(nigeria.food_acquired_for_wave(
            W1_PH_FOOD_FILE, W1_PH_ROUND, sources=W1_PH_SOURCES,
            expenditure=W1_PH_EXPENDITURE))
        food_labels = nigeria.harmonized_food_labels(W1_PH_ROUND)
        df = get_dataframe(W1_PH_FOOD_FILE)
    derived = served.index[served['Derivation'].notna()]
    unit_codes = nigeria.food_unit_labels(W1_PH_ROUND)

    i = df['hhid'].astype(int).astype(str)
    j = df['item_cd'].replace(food_labels)
    pieces = []
    for s, spec in W1_PH_SOURCES.items():
        u = df[spec['unit']].map(unit_codes)
        u = u.where(u.notna(), df[spec['unit']].map(format_id))
        idx = pd.MultiIndex.from_arrays(
            [np.full(len(df), W1_PH_ROUND), i.values, j.values, u.values,
             np.full(len(df), s)], names=['t', 'i', 'j', 'u', 's'])
        piece = df[raw_vars].copy()
        piece.index = idx
        pieces.append(piece[idx.isin(derived)])
    return pd.concat(pieces).sort_index()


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

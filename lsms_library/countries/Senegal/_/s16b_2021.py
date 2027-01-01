"""Senegal own2021 household s16b transport and guarded public projection.

Ledger: 1483-senegal-own2021-adapter §§2–6. Literal cards below are from the
released zero-record own header (SHA256 883e269e...48c80f7), managed source
cc408db6055a1a78506e30260c73f9c3 / 5,044,514B. No providers or top-level IO.
Keep raw answers separately from the applied-input projection. In particular,
used code1 is Kg, whereas gift/purchase code1 is Gramme. No2018 behavior,
parcel allocation, nutrient grade, factor or monetary derivation is changed.
"""
from copy import deepcopy

import numpy as np
import pandas as pd


SOURCE = '../Data/s16b_me_sen2021.dta'
SOURCE_MD5 = 'cc408db6055a1a78506e30260c73f9c3'
HEADER_SHA256 = '883e269e3ee2a47c473ad347efc10ff648fb2599650277d634019e36b48c80f7'
RAW_FIELDS = (
    'grappe', 'menage', 'vague', 's16bq01', 's16bq02', 's16bq03a',
    's16bq03b', 's16bq03b_autre', 's16bq04', 's16bq04_autre', 's16bq05',
    's16bq06', 's16bq06_autre', 's16bq07a', 's16bq07b', 's16bq08',
    's16bq09a', 's16bq09b', 's16bq09c',
)
INPUT_CARD = dict(enumerate((
    "Engrais organiques - déchets d'animaux",
    'Engrais organiques - Ordures ménagères',
    'Engrais inorganiques - Urée', 'Engrais inorganiques - Phosphates',
    'Engrais inorganiques - NPK/Formule unique',
    'DAP et autres engrais inorganiques',
    'Produits phytosanitaires - Pesticides',
    'Produits phytosanitaires - Herbicides',
    'Produits phytosanitaires - Fongicides', 'Autres produits phytosanitaires',
    'Semences de petit mil', 'Semences de sorgho', 'Semences de maïs',
    'Semences de riz', "Semences d'autres céréales", 'Semences de coton',
    'Semences de césame', 'Semences de haricots/niébé', "Semences d'arachide",
    'Plants/boutures de tubercules', "Plants d'hévéa, de teck",
    "Semences d'ognon", 'Semences de Carotte', "Semences d'aubergine",
    'Semences de Combo', 'Semences de Piment', 'Semences de Pastéque',
    'Semences de poivron', 'Semences de courge/courgette', 'Semences de fonio',
    'Semences de Oseille/bissap', 'Semences de Tomate', 'Semences de chou',
    'Semences de Conconbre', 'Semences de Laitue/Salade', 'Autre semences',
), 1))
# Separate dictionaries even where two cards happen to have the same words.
USED_UNITS = {1: 'Kg', 2: 'Sac Gros', 3: 'Sac moyen', 4: 'Sac Petit',
              5: 'Charrette asine', 6: 'Charrette bovine', 7: 'Seau',
              8: 'Panier', 9: 'Camion benne', 10: 'Autre (à spécifier)'}
GIFT_UNITS = {1: 'Gramme', 2: 'Kilogramme', 3: 'Tonne', 4: 'Litre', 5: 'Charrettée'}
PURCHASE_UNITS = {1: 'Gramme', 2: 'Kilogramme', 3: 'Tonne', 4: 'Litre', 5: 'Charrettée'}
CARDS = {'s16bq01': INPUT_CARD, 's16bq02': {1: True, 2: False},
         's16bq03b': USED_UNITS, 's16bq05': {1: True, 2: False},
         's16bq07b': GIFT_UNITS, 's16bq08': {1: True, 2: False},
         's16bq09b': PURCHASE_UNITS}
ALIASES = {'s16bq01': 'Input_native', 's16bq02': 'Used', 's16bq03b': 'u',
           's16bq05': 'Received_as_gift', 's16bq07b': 'Unit_received_as_gift',
           's16bq08': 'Purchased', 's16bq09b': 'Unit_purchased'}
# s16bq09c, the CFA paid for the quantity bought, is also served as Value_purchased
# (GH #2214, as recorded); the raw column stays in the transport beside it.
AMOUNTS = {'s16bq03a': 'Quantity', 's16bq07a': 'Quantity_received_as_gift',
           's16bq09a': 'Quantity_purchased', 's16bq09c': 'Value_purchased'}
INDEX = ['t', 'i', 'input', 'crop', 'u']
# Exact OWN planting-material descriptions with no established Preferred crop
# correspondence. Keep the full recorded category, including compounds and
# the singular "Autre semences"; these are valid identities, not missing keys.
NATIVE_SEED_CROPS = frozenset((
    "Plants d'hévéa, de teck", "Semences d'ognon", 'Semences de Carotte',
    "Semences d'aubergine", 'Semences de Combo', 'Semences de Piment',
    'Semences de Pastéque', 'Semences de poivron', 'Semences de courge/courgette',
    'Semences de fonio', 'Semences de Oseille/bissap', 'Semences de Tomate',
    'Semences de chou', 'Semences de Conconbre', 'Semences de Laitue/Salade',
    'Autre semences',
))


class S16b2021Error(Exception):
    """Refuse unsupported public identity or loss before the wave write."""


def s16b_use_classes(raw):
    """Partition own q02 without treating an amount as application evidence."""
    use = raw['s16bq02']
    return pd.DataFrame({
        'yes': use.eq(1).fillna(False).astype(bool),
        'no': use.eq(2).fillna(False).astype(bool),
        'unanswered': use.isna(),
        'unlisted': (use.notna() & ~use.isin([1, 2])).astype(bool),
    }, index=raw.index)


def s16b_rows(raw):
    """Lossless all-row transport, with independent own-card role aliases.

    Original columns, index, order, dtypes, masks and typed attrs are retained;
    selecting the original columns in order is the exact inverse. Missing or
    repeated native keys do not destroy this transport. Public key validation
    belongs after application selection (ledger §4; Mali1483 ordering repair).
    """
    if not raw.columns.is_unique:
        raise S16b2021Error('source column names must be unique')
    missing = set(RAW_FIELDS) - set(raw.columns)
    if missing:
        raise S16b2021Error('missing own source columns: ' + ', '.join(sorted(missing)))
    reserved = set(ALIASES.values()) | set(AMOUNTS.values()) | set(INDEX)
    reserved.update(('input_code_native', 'u_native', 'Purchase_sack_price_unresolved'))
    reserved |= {alias + '_unlisted' for alias in ALIASES.values()}
    if set(raw.columns) & reserved:
        raise S16b2021Error('source columns collide with adapter aliases')
    for name in ('grappe', 'menage') + tuple(CARDS) + tuple(AMOUNTS):
        if (not pd.api.types.is_numeric_dtype(raw[name].dtype)
                or pd.api.types.is_bool_dtype(raw[name].dtype)):
            raise S16b2021Error('expected numeric native field: ' + name)
    out = raw.copy(deep=True)
    for name, alias in AMOUNTS.items():
        out[alias] = out[name].copy()
    for name, alias in ALIASES.items():
        card = CARDS[name]
        dtype = 'boolean' if name in ('s16bq02', 's16bq05', 's16bq08') else 'string'
        out[alias] = out[name].map(card).astype(dtype)
        # 'boolean', not bool: 2018-19 has no such column, and a bool column joined to a round
        # without it becomes a mixed object, which the cache stores as the text 'False'.
        out[alias + '_unlisted'] = (out[name].notna() & ~out[name].isin(card)).astype('boolean')
    out.attrs = deepcopy(raw.attrs)
    return out


def s16b_plot_inputs(raw, *, household_id, input_map, seed_crop_map, unit_map):
    """Project explicit own q02=1 onto the existing household public grain.

    Reuse exact existing OWN label correspondences, retaining uncurated seed
    descriptions literally, including compound and unspecified categories.
    Missing used units use the existing Unknown sentinel; the raw answer stays
    missing. Never infer a crop, reduce collisions, fill an amount/flag, or
    promote the full DAP catch-all to a pure fertilizer.
    """
    selected = raw['s16bq02'].eq(1).fillna(False).to_numpy(dtype=bool)
    out = s16b_rows(raw).loc[selected].reset_index(drop=True)
    if raw.attrs.get('id_converted'):
        raise S16b2021Error('expected native source before household ID walk')
    native = out[['grappe', 'menage', 's16bq01']]
    for name in native:
        valid = native[name].gt(0) & native[name].mod(1).eq(0)
        if not valid.fillna(False).all():
            raise S16b2021Error('selected native keys require nonmissing positive integers')
    if native.duplicated().any():
        raise S16b2021Error('duplicate selected native household/input identity')
    unlisted = [alias + '_unlisted' for alias in ALIASES.values()]
    if out[unlisted].any(axis=None):
        raise S16b2021Error('unlisted selected input/unit/acquisition code')
    ids = [household_id(pd.Series(pair, dtype=object))
           for pair in out[['grappe', 'menage']].itertuples(index=False, name=None)]
    if any(not isinstance(value, str) or not value or not value.isdecimal() for value in ids):
        raise S16b2021Error('own household formatter must return bare decimal IDs')
    out['i'] = pd.Series(ids, dtype='string')
    # Verify household injectivity independently of input slot or payload.
    households = set(out[['grappe', 'menage']].itertuples(index=False, name=None))
    if len(set(ids)) != len(households):
        raise S16b2021Error('distinct native households collide after formatting')
    out['t'] = pd.Series('2021-22', index=out.index, dtype='string')
    out['input'] = out['Input_native'].map(input_map).astype('string')
    out['crop'] = out['Input_native'].map(seed_crop_map).astype('string')
    native_seed = out['Input_native'].isin(NATIVE_SEED_CROPS)
    out.loc[native_seed, 'input'] = 'Seed'
    out.loc[native_seed, 'crop'] = out.loc[native_seed, 'Input_native']
    out['input_code_native'] = out['s16bq01'].astype('Int64')
    catchall = out['s16bq01'].eq(6)
    out.loc[catchall, 'input'] = out.loc[catchall, 'Input_native']
    seeds = out['input'].eq('Seed')
    if out['input'].isna().any() or out.loc[seeds, 'crop'].isna().any():
        raise S16b2021Error('existing own input/crop correspondence unavailable')
    out.loc[~seeds, 'crop'] = '(not crop-specific)'
    # Only exact labels from each independent unit card enter the old u map.
    for name in ('u', 'Unit_received_as_gift', 'Unit_purchased'):
        out[name] = out[name].map(
            lambda label: unit_map.get(label, label) if pd.notna(label) else pd.NA
        ).astype('string')
    out['u'] = out['u'].fillna('Unknown')
    if out[INDEX].isna().any(axis=None):
        raise S16b2021Error('missing declared key after own mapping')
    out = out.set_index(INDEX)
    if not out.index.is_unique:
        raise S16b2021Error('distinct selected inputs collide on declared keys')
    out.attrs = deepcopy(raw.attrs)
    return out


# #2485. Pin both decisions by source position and the native keys of every
# classified line in one digest. A release with the same counts but different
# members needs review. Position itself is never evidence for the classifier.
_DECISION_DIGEST = 'e2ad69e5db135e36ee1670dfe1b7f3fd72417b055768f72dbbbec91482d51e88'
_USE_KEY = 'Senegal::plot_inputs::sac-gros-read-as-kilogram'
_PRICE_KEY = 'Senegal::plot_inputs::sack-priced-purchase'
_NATIVE = ['grappe', 'menage', 's16bq01']
# #2485, second ruling of 2026-12-31. Section 16B input codes of mineral
# fertiliser in both waves: 3 urea, 4 phosphates, 5 NPK, 6 DAP and other
# inorganic fertiliser. The codes are the classifier's mineral group.
MINERAL_FERTILISER_CODES = (3, 4, 5, 6)
SACK_50KG_KEY = 'Senegal::plot_inputs::fertiliser-sack-stated-50kg'
SACK_50KG_UNIT = 'Sac (50 kg)'
# #2485, guard ruling of 2026-12-31 ("Accepted").  A sack answer of mineral
# fertiliser that the household's own evidence reads as kilograms is not
# stated at 50 kg.  It keeps the card's unit and no weight, and carries this
# key, so the lines are countable.  Two rules, each on thresholds the #2485
# classifier already uses (none fitted here):
#   purchase: the same input was bought in Kg, in the same number as the
#       sacks used, at a kilogram price (not sack-priced by the classifier's
#       screen: 20 times the input's median and 5,000 FCFA a unit).  This is
#       the classifier's kg_purchase_exact_match, which 2018-19 never ran.
#   rate (2021-22 only): the line is a likely sack on the parcel card or the
#       rate alone (no purchase or gift vote) and at 50 kg a sack exceeds the
#       classifier's ceiling of 600 kg of product per hectare of farm.  In
#       2021-22 code 2 is a kilogram on most lines, so the sack reading is
#       itself inferred; in 2018-19 the card says Sac, and the rate rule is
#       not applied there.
SACK_PROBABLE_KG_KEY = 'Senegal::plot_inputs::fertiliser-sack-probable-kilograms'


def _sac_gros_decisions(raw, parcels, crops=None):
    """Classify the decoded file before the individual #2214 corrections.

    With ``crops`` (Section 16C) the decisions of the sack ruling are added.
    """
    from hashlib import sha256
    from lsms_library._senegal_2021_sac_gros_audit import (
        classify_sac_gros_lines, find_sack_priced_mineral_purchases,
    )

    uses = classify_sac_gros_lines(raw, parcels)
    prices = find_sack_priced_mineral_purchases(raw, parcels)
    marks = pd.Series(0, index=pd.RangeIndex(1, len(raw) + 1), dtype='uint8')

    def positions(rows):
        records = pd.Index(rows['record_1based'])
        if (not records.is_unique or not records.isin(marks.index).all()
                or not pd.MultiIndex.from_frame(rows[_NATIVE]).equals(
                    pd.MultiIndex.from_frame(raw.iloc[records - 1][_NATIVE]))):
            raise S16b2021Error('16B decision does not match its source record')
        return records

    if not uses.empty:
        classes = uses['classification'].map(
            {'likely_kilograms': 1, 'likely_sacks': 2, 'open_ambiguous': 3})
        if classes.isna().any():
            raise S16b2021Error('unknown 16B unit classification')
        marks.loc[positions(uses)] = classes.to_numpy(dtype='uint8')
    if not prices.empty:
        unresolved = prices.loc[~prices['in_gh2214_reviewed']]
        marks.loc[positions(unresolved)] += 4
    digest = sha256(marks.to_numpy().tobytes())
    digest.update(raw.loc[marks.to_numpy() != 0, _NATIVE].to_numpy(dtype='<i8').tobytes())
    if digest.hexdigest() != _DECISION_DIGEST:
        raise S16b2021Error('Senegal 2021-22: review the changed 16B decisions under #2485')

    selected = raw['s16bq02'].eq(1).fillna(False).to_numpy(dtype=bool)
    decisions = raw.loc[selected, _NATIVE + ['s16bq03b']].set_index(_NATIVE)
    decisions['kg'] = (marks.to_numpy()[selected] % 4 == 1)
    decisions['unresolved'] = (marks.to_numpy()[selected] >= 4)
    # Likely sacks of mineral fertiliser. Seed, organic and phytosanitary
    # likely sacks and every ambiguous line stay outside.
    decisions['sack50'] = (marks.to_numpy()[selected] % 4 == 2) & (
        decisions.index.get_level_values('s16bq01').isin(MINERAL_FERTILISER_CODES))
    # Guard ruling: a mineral likely sack that is probably kilograms is not
    # stated.  Outside the digest, which pins the classifier's classes.
    doubt = pd.Series(False, index=marks.index)
    if not uses.empty:
        doubt.loc[positions(uses)] = sack_rate_doubt(uses)
    decisions['sack_doubt'] = decisions['sack50'] & doubt.to_numpy()[selected]
    decisions['sack50'] &= ~decisions['sack_doubt']
    if crops is not None:
        ruled, weight, flags = _input_sack_decisions(raw, parcels, crops, uses, positions)
        for number, name in enumerate(_SACK_DECISIONS, start=1):
            decisions[name] = ruled.to_numpy()[selected] == number
        decisions['sack_kg'] = weight.to_numpy()[selected]
        for name, flag in flags.items():
            decisions[name] = flag.to_numpy()[selected]
        # Guard ruling of 2027-01-01: a medium or small sack that is probably
        # kilograms is not stated either.  Outside the digest, like the guard
        # on large sacks.
        carded = decisions['medium50'] | decisions['small25']
        by_purchase, by_rate = card_sack_doubt(raw, parcels)
        decisions['card_sack_doubt_purchase'] = carded & by_purchase[selected]
        decisions['card_sack_doubt'] = carded & (by_purchase | by_rate)[selected]
        decisions['medium50'] &= ~decisions['card_sack_doubt']
        decisions['small25'] &= ~decisions['card_sack_doubt']
    return decisions


def card_sack_doubt(raw, parcels):
    """The guard's two rules on the filed 16B lines, for the card's sacks.

    Two masks over every row of ``raw``.  The purchase rule
    (:func:`kilogram_priced_equal_purchase`, on the applied lines as filed).
    The rate rule: no purchase and no gift of the input, and at the stated
    weight (50 kg on code 3, 25 on code 4; 50 elsewhere) more than the
    classifier's ceiling of product per hectare of farm.  The
    caller restricts them to the lines it would otherwise state.
    """
    from lsms_library._senegal_2021_sac_gros_audit import RATE_UPPER_KG_HA, compute_farm_area_ha

    applied = raw['s16bq02'].eq(1).fillna(False).to_numpy(dtype=bool)
    used = pd.to_numeric(raw['s16bq03a'], errors='coerce')
    bought = pd.to_numeric(raw['s16bq09a'], errors='coerce')
    given = pd.to_numeric(raw['s16bq07a'], errors='coerce')
    lines = pd.DataFrame({
        'Quantity': used, 'Quantity_purchased': bought,
        'Value_purchased': pd.to_numeric(raw['s16bq09c'], errors='coerce'),
        'Unit_purchased': raw['s16bq09b'].map({2: 'Kg'}).astype('string'),
    }).loc[applied]
    by_purchase = np.zeros(len(raw), dtype=bool)
    by_purchase[applied] = kilogram_priced_equal_purchase(lines, raw.loc[applied, 's16bq01'])
    farm = compute_farm_area_ha(parcels).reindex(
        pd.MultiIndex.from_frame(raw[['grappe', 'menage']])).to_numpy(dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        weight = np.where(raw['s16bq03b'].eq(4).fillna(False).to_numpy(dtype=bool), 25.0, 50.0)
        rate = weight * used.to_numpy(dtype=float) / farm
    silent = ~(bought.gt(0).fillna(False) | given.gt(0).fillna(False)).to_numpy(dtype=bool)
    by_rate = applied & silent & (farm > 0) & (rate > RATE_UPPER_KG_HA['mineral_fertilizer'])
    return by_purchase, by_rate


def sack_rate_doubt(uses):
    """The rate rule of the guard, on the classifier's own columns.

    A mineral likely sack with no purchase or gift vote whose rate at 50 kg a
    sack is above the classifier's ceiling for mineral fertiliser.  A frame
    without the vote and rate columns has no such evidence.
    """
    from lsms_library._senegal_2021_sac_gros_audit import RATE_UPPER_KG_HA

    if not {'vote_acq', 'rate_50kg_ha', 'classification'} <= set(uses.columns):
        return np.zeros(len(uses), dtype=bool)
    rate = pd.to_numeric(uses['rate_50kg_ha'], errors='coerce')
    return (uses['classification'].eq('likely_sacks')
            & uses['s16bq01'].isin(MINERAL_FERTILISER_CODES)
            & uses['vote_acq'].isna()
            & rate.gt(RATE_UPPER_KG_HA['mineral_fertilizer']).fillna(False)).to_numpy(dtype=bool)


def kilogram_priced_equal_purchase(frame, input_codes):
    """The purchase rule of the guard, on served input lines.

    True where the line bought the input in ``Kg``, in the same number as the
    quantity used, and paid a kilogram price: below the classifier's sack
    screen (20 times the input's median price per kilogram, and 5,000 FCFA a
    unit).  The median is over this frame's paid ``Kg`` purchases of the same
    input code, and an input with fewer than the classifier's minimum of
    purchases has none, so the rule is silent on it.
    """
    from lsms_library._senegal_2021_sac_gros_audit import (
        MIN_PER_INPUT_PRICE_OBS, SACK_PRICE_MEDIAN_MULTIPLE, SACK_PRICE_MIN_FCFA,
    )

    codes = pd.Series(input_codes).reset_index(drop=True)
    if len(codes) != len(frame):
        raise S16b2021Error('input codes do not match the input lines')
    used = pd.to_numeric(frame['Quantity'].reset_index(drop=True), errors='coerce')
    bought = pd.to_numeric(frame['Quantity_purchased'].reset_index(drop=True), errors='coerce')
    paid = pd.to_numeric(frame['Value_purchased'].reset_index(drop=True), errors='coerce')
    in_kg = frame['Unit_purchased'].reset_index(drop=True).astype('string').eq('Kg').fillna(False)
    priced = in_kg & bought.gt(0).fillna(False) & paid.gt(0).fillna(False)
    price = (paid / bought).where(priced)
    stats = price.groupby(codes).agg(['count', 'median'])
    median = codes.map(stats['median'].where(stats['count'] >= MIN_PER_INPUT_PRICE_OBS))
    sack_priced = (price >= SACK_PRICE_MEDIAN_MULTIPLE * median) & (price >= SACK_PRICE_MIN_FCFA)
    return (priced & median.notna() & bought.eq(used).fillna(False)
            & ~sack_priced.fillna(False)).to_numpy(dtype=bool)


def _with_key(derivation, mask, key):
    """Add a registry key to the marked rows, beside any key already there."""
    from lsms_library.derivations import union_keys

    out = derivation.astype('string').copy()
    if mask.any():
        out.iloc[mask] = [union_keys((value, key)) for value in out.iloc[mask]]
    return out


def mineral_fertiliser_sacks(input_codes, units, quantities, *, recorded_unit):
    """Lines of mineral fertiliser with a positive quantity in ``recorded_unit``.

    The 2018-19 scope of the 50 kg ruling: the card states ``Sac``. In 2021-22
    the #2485 classifier decides which ``Sac Gros`` lines are sacks.
    """
    codes = pd.Series(input_codes).reset_index(drop=True)
    unit = pd.Series(units, dtype='string').reset_index(drop=True)
    amount = pd.to_numeric(pd.Series(quantities).reset_index(drop=True), errors='coerce')
    return (codes.isin(MINERAL_FERTILISER_CODES) & unit.eq(recorded_unit).fillna(False)
            & amount.gt(0).fillna(False)).to_numpy(dtype=bool)


def derive_sack_probable_kilograms(frame, selected, *, recorded_unit):
    """Flag sacks of mineral fertiliser that are probably kilograms (#2485).

    ``selected`` is a boolean array over the rows of ``frame``.  Each selected
    row serves ``recorded_unit`` with a positive ``Quantity``.  Nothing is
    changed but ``Derivation``, which gains the registry key: the unit stays
    the card's, so the line has no weight, and the quantity stays the answer.
    Such a line must not then be stated at 50 kg.
    """
    selected = pd.Series(selected).to_numpy(dtype=bool)
    if len(selected) != len(frame):
        raise S16b2021Error('probable-kilogram selection does not match the input lines')
    out = frame.copy()
    derivation = (out['Derivation'].astype('string').copy() if 'Derivation' in out
                  else pd.Series(pd.NA, index=out.index, dtype='string'))
    units = out.index.get_level_values('u')
    chosen = derivation.iloc[selected]
    if (not (units[selected] == recorded_unit).all()
            or not out['Quantity'].iloc[selected].gt(0).fillna(False).all()
            or chosen.str.contains(SACK_50KG_KEY, regex=False).fillna(False).any()
            or chosen.str.contains(SACK_PROBABLE_KG_KEY, regex=False).fillna(False).any()):
        raise S16b2021Error('probable-kilogram decision conflicts with the served use')
    out['Derivation'] = _with_key(derivation, selected, SACK_PROBABLE_KG_KEY).array
    return out


def derive_fertiliser_sack_50kg(frame, selected, *, recorded_unit):
    """State 50 kg for the selected sacks of mineral fertiliser (#2485).

    ``selected`` is a boolean array over the rows of ``frame``. Each selected
    row must serve ``recorded_unit``, a positive ``Quantity`` and no earlier
    use correction. Its ``u`` becomes ``Sac (50 kg)`` and it carries the
    registry key. ``Quantity`` stays the recorded count of sacks, and the
    purchase and gift columns keep their own units. One weight is served and
    there is no option: 100 kg would double the mass.
    """
    selected = pd.Series(selected).to_numpy(dtype=bool)
    if len(selected) != len(frame):
        raise S16b2021Error('50 kg sack selection does not match the input lines')
    out = frame.copy()
    derivation = (out['Derivation'].astype('string').copy() if 'Derivation' in out
                  else pd.Series(pd.NA, index=out.index, dtype='string'))
    units = out.index.get_level_values('u')
    chosen = derivation.iloc[selected]
    if (not (units[selected] == recorded_unit).all()
            or not out['Quantity'].iloc[selected].gt(0).fillna(False).all()
            or chosen.str.contains('::plot_inputs::use-', regex=False).fillna(False).any()
            or chosen.str.contains(SACK_PROBABLE_KG_KEY, regex=False).fillna(False).any()
            or chosen.str.contains(SACK_50KG_KEY, regex=False).fillna(False).any()):
        raise S16b2021Error('50 kg sack decision conflicts with the served use')
    out['Derivation'] = _with_key(derivation, selected, SACK_50KG_KEY).array
    out.index = pd.MultiIndex.from_arrays(
        [units.where(~selected, SACK_50KG_UNIT) if name == 'u'
         else out.index.get_level_values(name) for name in out.index.names],
        names=out.index.names)
    if not out.index.is_unique:
        raise S16b2021Error('50 kg sack label would merge distinct input lines')
    return out


def derive_sac_gros(frame, raw, parcels, crops=None):
    """Keep the original use label, apply the ruled kg class and flag purchases.

    Match the applied projection by native household and input. Two of the
    likely kilograms already have #2214 corrections. Keep both histories.
    Likely sacks of mineral fertiliser are then stated at 50 kg.  With
    ``crops`` (Section 16C) the other sacks of the ruling are decided too.
    """
    decisions = _sac_gros_decisions(raw, parcels, crops)
    native = pd.MultiIndex.from_frame(frame[_NATIVE])
    if (not native.is_unique or not decisions.index.is_unique
            or len(native) != len(decisions) or not native.isin(decisions.index).all()):
        raise S16b2021Error('16B decisions and applied input keys disagree')
    aligned = decisions.reindex(native)
    if not aligned['s16bq03b'].reset_index(drop=True).astype('Int64').equals(
            frame['s16bq03b'].reset_index(drop=True).astype('Int64')):
        raise S16b2021Error('16B use unit lost its original code')
    out = frame.copy()
    out['u_native'] = aligned['s16bq03b'].map(USED_UNITS).astype('string').array
    kg = aligned['kg'].to_numpy()
    suspect = aligned['unresolved'].to_numpy()
    out['Purchase_sack_price_unresolved'] = pd.array(suspect, dtype='boolean')
    units = out.index.get_level_values('u')
    if not out['u_native'].iloc[kg].eq('Sac Gros').fillna(False).all() or not (
            units[kg].isin(['Sac Gros', 'Kg']).all()):
        raise S16b2021Error('16B kilogram decision conflicts with prior unit')
    if not out.loc[suspect, 'Unit_purchased'].eq('Kg').fillna(False).all():
        raise S16b2021Error('16B purchase decision conflicts with prior unit')

    derivation = out['Derivation']
    for mask, key in ((kg, _USE_KEY), (suspect, _PRICE_KEY)):
        derivation = _with_key(derivation, mask, key)
    out['Derivation'] = derivation.array
    out.index = pd.MultiIndex.from_arrays(
        [units.where(~kg, 'Kg') if name == 'u' else out.index.get_level_values(name)
         for name in out.index.names], names=out.index.names)
    if not out.index.is_unique:
        raise S16b2021Error('16B use unit change would merge distinct input lines')
    sack = aligned['sack50'].to_numpy()
    doubt = aligned['sack_doubt'].to_numpy()
    if ((sack | doubt) & kg).any() or (sack & doubt).any() or not (
            out['u_native'].iloc[sack | doubt].eq('Sac Gros').fillna(False).all()):
        raise S16b2021Error('16B 50 kg sack decision conflicts with the use card')
    out = derive_sack_probable_kilograms(out, doubt, recorded_unit='Sac Gros')
    out = derive_fertiliser_sack_50kg(out, sack, recorded_unit='Sac Gros')
    return out if crops is None else _apply_sack_ruling(out, aligned)


# ---------------------------------------------------------------------------
# #2485 / #2848, ruling of 2026-12-31 on the other input sacks of 2021-22.
#
#   1. Mineral fertiliser in the ten-unit card's medium sack is 50 kg and in
#      its small sack 25 kg.  Codes 3 and 4 are those sacks only in visit
#      round 2: in round 1 the screen was the five-unit card, where 3 is a
#      tonne and 4 a litre.  So the round decides which card a code 3 or 4
#      belongs to.  (The classifier of code 2 leaves the round out because
#      there code 2 is a kilogram on both cards' lines within round 2.)
#   2. Seed on use code 2 that the classifier does not call kilograms: where
#      Section 16C records the seed applied to the household's parcels of the
#      crop (s16cq10a, in grams or kilograms), its kilograms decide.  About as
#      many kilograms as the 16B number: the number is kilograms.  25 to 200
#      times as many: the number is sacks, and a sack weighs the line's own
#      16C kilograms per sack.
#   3. Seed lines 16C does not settle: the crop's planted area classifies
#      kilograms against sacks.  A line called a sack this way has no ruled
#      weight and stays unweighed, under a key of its own.
#   4. The 16 groundnut seed lines the classifier calls likely sacks: kilograms
#      bought per sack say 100 kg, the price estimate 56 kg.  The mean, 78 kg,
#      is served (since ruling b below: on the one line 16C does not cover).
#
# Rulings of 2027-01-01 (#2485) on the questions the first build left open:
#   a. The guard covers medium and small sacks: a line that is probably
#      kilograms by the guard's own rules is left unstated and flagged.
#   b. Groundnut: where 16C records the household's seed kilograms, rule 2
#      serves them; the 78 kg mean is for a line 16C does not cover.
#   c. Rule 2 also weighs seed in medium and small sacks (round 2).  A line
#      read as kilograms keeps serving the 16B number.  16C kilograms outside
#      both bands decide nothing: the line stays unweighed, and flagged.
#
# Every path has its own registry key.  Quantity is never changed; u_native
# keeps the card's label.
# ---------------------------------------------------------------------------
MEDIUM_SACK_50KG_KEY = 'Senegal::plot_inputs::fertiliser-medium-sack-stated-50kg'
SMALL_SACK_25KG_KEY = 'Senegal::plot_inputs::fertiliser-small-sack-stated-25kg'
SACK_25KG_UNIT = 'Sac (25 kg)'
SEED_16C_KG_KEY = 'Senegal::plot_inputs::seed-read-as-kilogram-by-16c'
SEED_16C_SACK_KEY = 'Senegal::plot_inputs::seed-sack-weighed-by-16c'
# Flags only (the registry is the point): a 16C kilogram line whose kilograms
# exceed the classifier's seed ceiling on the farm area (unit settled, size
# not), and a line whose 16C kilograms fit neither reading.
SEED_16C_OVERSIZE_KEY = 'Senegal::plot_inputs::seed-16c-kilograms-above-rate-ceiling'
SEED_16C_NEITHER_KEY = 'Senegal::plot_inputs::seed-16c-fits-neither-reading'
SEED_AREA_KG_KEY = 'Senegal::plot_inputs::seed-read-as-kilogram-by-planted-area'
SEED_AREA_SACK_KEY = 'Senegal::plot_inputs::seed-sack-by-planted-area-unweighed'
GROUNDNUT_SACK_KEY = 'Senegal::plot_inputs::groundnut-seed-sack-mean-78kg'
GROUNDNUT_SACK_UNIT = 'Sac (78 kg)'
GROUNDNUT_SEED_CODE = 19
# Kilograms bought per sack used (10 of 16 lines at exactly 100) and the
# Capeau-Dercon price equivalent (55.9 kg; 95% interval 39.7 to 78.7; n=16).
GROUNDNUT_SACK_SOURCES_KG = (100.0, 56.0)
# The visit round whose screen showed the ten-unit card's codes 3 to 10.
SACK_CARD_VAGUE = 2
# Section 16B seed code -> Section 16C crop codes (s16cq04) of the same crop.
# One crop each, matched by name on the two value-label tables.  15 (other
# cereals), 20 (tuber cuttings, not kilograms of seed), 21 and 36 (other
# seed) name no single 16C crop and have no 16C evidence here.
SEED_CROPS_16C = {
    11: (1,), 12: (2,), 13: (4,), 14: (3,), 16: (43,), 17: (13,), 18: (8,), 19: (10,),
    22: (33,), 23: (30,), 24: (32,), 25: (11,), 26: (24,),
    27: (26,), 28: (17,), 29: (35,), 30: (7,), 31: (12,), 32: (29,), 33: (28,), 34: (34,), 35: (27,),
}
# 16C kilograms over the 16B number: this band reads the number as kilograms,
SEED_16C_KG_RATIO = (0.5, 2.0)
# and this one as sacks (the classifier's 0.5-2 match, and 25 to 200 kg a sack).
SEED_16C_SACK_RATIO = (25.0, 200.0)
# Seed per hectare of the crop's planted area, kg: about the 5th to the 90th
# percentile of the survey's own 16C rates on pure stands (study of
# 2026-12-31 on #2848).  Crops without a band have no planted-area test.
SEED_RATE_BAND_KG_HA = {
    11: (1.0, 15.0), 12: (2.0, 25.0), 13: (5.0, 60.0), 14: (20.0, 250.0),
    16: (5.0, 60.0), 17: (1.0, 15.0), 18: (3.0, 60.0), 19: (20.0, 250.0),
}
# Sack sizes the planted-area test tries against the band.
SEED_SACK_SIZES_KG = (50.0, 100.0)
# Membership of the seven decisions below, by source position, native key and
# served weight.  A release with other members needs review.
_SACK_DECISION_DIGEST = 'f8715f7271dd3767437512106308fd3cb142df6c48d3e85847b2bf43d5b83e27'
_UNIT_DECISION_KEYS = (
    SACK_50KG_KEY, SACK_PROBABLE_KG_KEY, MEDIUM_SACK_50KG_KEY, SMALL_SACK_25KG_KEY,
    SEED_16C_KG_KEY, SEED_16C_SACK_KEY, SEED_AREA_KG_KEY, SEED_AREA_SACK_KEY, GROUNDNUT_SACK_KEY)
_SACK_DECISIONS = ('medium50', 'small25', 'seed16c_kg', 'seed16c_sack',
                   'seedarea_kg', 'seedarea_sack', 'groundnut78',
                   'seed16c_sack_medium', 'seed16c_sack_small')
# The card label each 16C-weighed sack decision starts from.
_SEED_16C_SACK_UNITS = {'seed16c_sack': 'Sac Gros', 'seed16c_sack_medium': 'Sac moyen',
                        'seed16c_sack_small': 'Sac Petit'}


def sack_unit(kilograms):
    """The sized label of a sack: ``Sac (50 kg)``, ``Sac (37.5 kg)``.

    Two decimals.  The transforms read the kilograms off the label.
    """
    return f'Sac ({round(float(kilograms), 2):g} kg)'


def seed_evidence_16c(crops, parcels):
    """Section 16C by household and 16B seed code: seed kilograms, planted area.

    ``kg16c`` sums ``s16cq10a`` over the household's parcels of the crop, in
    kilograms (unit 1 is grams, 2 kilograms; any other unit, which includes
    the code 9999, is no answer).  ``rows_without_kg`` counts the parcels of
    the crop with no answer.  ``planted_ha`` sums the parcel area (positive
    GPS ``s16aq47``, else the farmer's estimate, as the #2485 rate screen
    does) times the crop's share of the parcel: 1 on a pure stand,
    ``s16cq08`` percent on a mixed one.
    """
    code_of = {crop: seed for seed, group in SEED_CROPS_16C.items() for crop in group}
    rows = crops[['grappe', 'menage', 's16cq02', 's16cq03', 's16cq04', 's16cq07',
                  's16cq08', 's16cq10a', 's16cq10b']].copy()
    rows['s16bq01'] = rows['s16cq04'].map(code_of)
    rows = rows.loc[rows['s16bq01'].notna()]
    amount = pd.to_numeric(rows['s16cq10a'], errors='coerce')
    unit = pd.to_numeric(rows['s16cq10b'], errors='coerce')
    amount = amount.where(amount.ne(9999))       # the file's own no-answer code
    rows['kg'] = (amount / 1000.0).where(unit.eq(1), amount.where(unit.eq(2)))
    gps = pd.to_numeric(parcels['s16aq47'], errors='coerce')
    said = pd.to_numeric(parcels['s16aq09a'], errors='coerce')
    said_unit = pd.to_numeric(parcels['s16aq09b'], errors='coerce')
    estimate = said.where(said_unit.eq(1), (said / 10000.0).where(said_unit.eq(2)))
    area = gps.where(gps.gt(0), estimate)
    plots = pd.DataFrame({'grappe': parcels['grappe'], 'menage': parcels['menage'],
                          's16cq02': parcels['s16aq02'], 's16cq03': parcels['s16aq03'],
                          'area': area.where(area.gt(0))})
    keys = ['grappe', 'menage', 's16cq02', 's16cq03']
    if plots.duplicated(keys).any():
        raise S16b2021Error('16A repeats a parcel; planted area is not defined')
    rows = rows.merge(plots, on=keys, how='left')
    share = pd.to_numeric(rows['s16cq08'], errors='coerce')
    share = (share / 100.0).where(share.gt(0))
    rows['planted'] = rows['area'] * share.where(rows['s16cq07'].eq(2), 1.0)
    rows['no_kg'] = rows['kg'].isna()
    grouped = rows.groupby(['grappe', 'menage', 's16bq01'])
    out = pd.DataFrame({
        'kg16c': grouped['kg'].sum(min_count=1),
        'rows_without_kg': grouped['no_kg'].sum(),
        'planted_ha': grouped['planted'].sum(min_count=1),
    })
    out.index = out.index.set_levels(out.index.levels[2].astype('int64'), level=2)
    return out


def classify_seed_sack_lines(uses, evidence):
    """Decide the seed lines on use code 2 that are not likely kilograms.

    ``uses`` is the #2485 classifier's frame; ``evidence`` is
    :func:`seed_evidence_16c`.  Returns a frame aligned with ``uses``:
    ``decision`` (one of the seed names in ``_SACK_DECISIONS``, or NA) and
    ``sack_kg`` (the weight of a sack on a ``seed16c_sack`` line).

    Order.  16C decides a likely sack or an ambiguous line where its
    kilograms are in one of the two ratio bands (a sack needs every parcel of
    the crop answered).  A groundnut likely sack for which 16C records no
    kilograms takes the ruled mean.  The planted-area test runs only on
    ambiguous lines for which 16C records no kilograms: kilograms where the number per
    hectare is inside the crop's band and no sack size is, a sack where the
    reverse holds.

    Two flags, which change nothing served: ``oversize`` marks a line 16C
    reads as kilograms whose kilograms per hectare of farm exceed the
    classifier's own seed ceiling, and ``neither`` a likely sack or ambiguous
    line whose 16C kilograms are in neither band (or in the sack band with a
    parcel of the crop unanswered).
    """
    from lsms_library._senegal_2021_sac_gros_audit import _seed_rate_ceiling

    out = pd.DataFrame({'decision': pd.Series(pd.NA, index=uses.index, dtype='string'),
                        'sack_kg': np.nan, 'oversize': False, 'neither': False},
                       index=uses.index)
    if uses.empty:
        return out
    codes = uses['s16bq01'].astype('int64')
    seed = uses['input_group'].eq('seed').to_numpy()
    sacks = uses['classification'].eq('likely_sacks').to_numpy() & seed
    ambiguous = uses['classification'].eq('open_ambiguous').to_numpy() & seed
    keys = pd.MultiIndex.from_arrays([uses['grappe'], uses['menage'], codes])
    found = evidence.reindex(keys)
    amount = pd.to_numeric(uses['s16bq03a'], errors='coerce').to_numpy(dtype=float)
    kg16c = found['kg16c'].to_numpy(dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        ratio = kg16c / amount
        rate = amount / found['planted_ha'].to_numpy(dtype=float)
    open_ = sacks | ambiguous
    answered = np.isfinite(ratio) & (kg16c > 0)
    groundnut = sacks & codes.eq(GROUNDNUT_SEED_CODE).to_numpy() & ~answered
    is_kg = open_ & answered & (ratio >= SEED_16C_KG_RATIO[0]) & (ratio <= SEED_16C_KG_RATIO[1])
    is_sack = (open_ & answered & (ratio >= SEED_16C_SACK_RATIO[0])
               & (ratio <= SEED_16C_SACK_RATIO[1])
               & (found['rows_without_kg'].to_numpy(dtype=float) == 0))
    low = codes.map(lambda code: SEED_RATE_BAND_KG_HA.get(code, (np.nan, np.nan))[0]).to_numpy()
    high = codes.map(lambda code: SEED_RATE_BAND_KG_HA.get(code, (np.nan, np.nan))[1]).to_numpy()
    # Ruling of 2027-01-01: 16C kilograms outside both bands decide nothing and
    # the line stays unweighed, so the planted area is asked only where 16C
    # records no kilograms for the crop.
    tested = ambiguous & ~answered & np.isfinite(rate) & np.isfinite(low)

    def inside(weight):
        return (weight * rate >= low) & (weight * rate <= high)

    as_sack = np.zeros(len(uses), dtype=bool)
    for size in SEED_SACK_SIZES_KG:
        as_sack |= inside(size)
    area_kg = tested & inside(1.0) & ~as_sack
    area_sack = tested & ~inside(1.0) & as_sack
    for name, mask in (('groundnut78', groundnut), ('seed16c_kg', is_kg),
                       ('seed16c_sack', is_sack), ('seedarea_kg', area_kg),
                       ('seedarea_sack', area_sack)):
        out.loc[mask, 'decision'] = name
    out.loc[is_sack, 'sack_kg'] = np.round(ratio[is_sack], 2)
    ceiling = codes.map(_seed_rate_ceiling).to_numpy(dtype=float)
    farm = pd.to_numeric(uses['farm_area_ha'], errors='coerce').to_numpy(dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        per_ha = amount / farm              # a farm of no area is above any ceiling
    out['oversize'] = is_kg & (per_ha > ceiling)
    out['neither'] = open_ & answered & ~is_kg & ~is_sack
    return out


def classify_seed_card_sacks(raw, evidence):
    """Seed in the card's medium and small sacks that Section 16C weighs.

    Over every row of ``raw``: the weight of a sack, ``kg16c`` over the 16B
    number, where the line is an applied seed use of round 2 on code 3 or 4
    with a positive number, every parcel of the crop answers 16C, and the
    ratio is in the sack band.  NaN elsewhere.  The kilogram band is not
    read here: in round 2 the screen said sack.
    """
    amount = pd.to_numeric(raw['s16bq03a'], errors='coerce')
    code = pd.to_numeric(raw['s16bq01'], errors='coerce')
    scope = (raw['s16bq02'].eq(1) & raw['vague'].eq(SACK_CARD_VAGUE) & amount.gt(0)
             & raw['s16bq03b'].isin([3, 4]) & code.isin(list(SEED_CROPS_16C))
             ).fillna(False).to_numpy(dtype=bool)
    keys = pd.MultiIndex.from_arrays([raw['grappe'], raw['menage'],
                                      code.where(scope, -1).astype('int64')])
    found = evidence.reindex(keys)
    kg16c = found['kg16c'].to_numpy(dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        ratio = kg16c / amount.to_numpy(dtype=float)
    sack = (scope & np.isfinite(ratio) & (kg16c > 0)
            & (ratio >= SEED_16C_SACK_RATIO[0]) & (ratio <= SEED_16C_SACK_RATIO[1])
            & (found['rows_without_kg'].to_numpy(dtype=float) == 0))
    return pd.Series(np.where(sack, np.round(ratio, 2), np.nan), index=raw.index)


def _input_sack_decisions(raw, parcels, crops, uses, positions):
    """The decisions of the sack ruling, by source record (1-based), and its flags."""
    from hashlib import sha256

    marks = pd.Series(0, index=pd.RangeIndex(1, len(raw) + 1), dtype='uint8')
    weight = pd.Series(np.nan, index=marks.index)
    amount = pd.to_numeric(raw['s16bq03a'], errors='coerce')
    card = (raw['s16bq02'].eq(1) & raw['vague'].eq(SACK_CARD_VAGUE) & amount.gt(0)
            & raw['s16bq01'].isin(MINERAL_FERTILISER_CODES)).fillna(False).to_numpy(dtype=bool)
    marks.iloc[card & raw['s16bq03b'].eq(3).fillna(False).to_numpy(dtype=bool)] = 1
    marks.iloc[card & raw['s16bq03b'].eq(4).fillna(False).to_numpy(dtype=bool)] = 2
    evidence = seed_evidence_16c(crops, parcels)
    carded = classify_seed_card_sacks(raw, evidence).to_numpy(dtype=float)
    for code, name in ((3, 'seed16c_sack_medium'), (4, 'seed16c_sack_small')):
        rows = np.isfinite(carded) & raw['s16bq03b'].eq(code).fillna(False).to_numpy(dtype=bool)
        marks.iloc[rows] = _SACK_DECISIONS.index(name) + 1
        weight.iloc[rows] = carded[rows]
    flags = {name: pd.Series(False, index=marks.index)
             for name in ('seed16c_oversize', 'seed16c_neither')}
    if not uses.empty:
        seed = classify_seed_sack_lines(uses, evidence)
        decided = seed['decision'].notna().to_numpy()
        records = positions(uses)[decided]
        marks.loc[records] = seed.loc[decided, 'decision'].map(
            {name: n + 1 for n, name in enumerate(_SACK_DECISIONS)}).to_numpy(dtype='uint8')
        weight.loc[records] = seed.loc[decided, 'sack_kg'].to_numpy()
        flags['seed16c_oversize'].loc[positions(uses)] = seed['oversize'].to_numpy()
        flags['seed16c_neither'].loc[positions(uses)] = seed['neither'].to_numpy()
    digest = sha256(marks.to_numpy().tobytes())
    chosen = marks.to_numpy() != 0
    digest.update(raw.loc[chosen, _NATIVE].to_numpy(dtype='<i8').tobytes())
    digest.update(np.nan_to_num(np.round(weight.to_numpy()[chosen] * 100)).astype('<i8').tobytes())
    if digest.hexdigest() != _SACK_DECISION_DIGEST:
        raise S16b2021Error('Senegal 2021-22: review the changed 16B sack decisions under #2485 '
                            f'(digest {digest.hexdigest()})')
    return marks, weight, flags


def _serve_unit(frame, selected, *, recorded_unit, unit, key, what):
    """Serve ``unit`` on the selected rows, which must serve ``recorded_unit``.

    ``unit`` is one label or one per selected row; ``None`` keeps the unit and
    only adds the key.  Each selected row needs a positive ``Quantity``, no
    earlier use correction and no earlier decision of this ruling.
    """
    selected = pd.Series(selected).to_numpy(dtype=bool)
    if len(selected) != len(frame):
        raise S16b2021Error(f'{what} selection does not match the input lines')
    out = frame.copy()
    derivation = (out['Derivation'].astype('string').copy() if 'Derivation' in out
                  else pd.Series(pd.NA, index=out.index, dtype='string'))
    units = out.index.get_level_values('u')
    chosen = derivation.iloc[selected]
    taken = chosen.str.contains('::plot_inputs::use-', regex=False).fillna(False)
    for other in _UNIT_DECISION_KEYS:
        taken |= chosen.str.contains(other, regex=False).fillna(False)
    if (not (units[selected] == recorded_unit).all()
            or not out['Quantity'].iloc[selected].gt(0).fillna(False).all() or taken.any()):
        raise S16b2021Error(f'{what} decision conflicts with the served use')
    out['Derivation'] = _with_key(derivation, selected, key).array
    if unit is not None:
        served = np.asarray(units, dtype=object).copy()
        served[selected] = unit
        out.index = pd.MultiIndex.from_arrays(
            [served if name == 'u' else out.index.get_level_values(name)
             for name in out.index.names], names=out.index.names)
        if not out.index.is_unique:
            raise S16b2021Error(f'{what} label would merge distinct input lines')
    return out


def derive_fertiliser_medium_sack_50kg(frame, selected):
    """State 50 kg for mineral fertiliser in the ten-unit card's ``Sac moyen``."""
    return _serve_unit(frame, selected, recorded_unit='Sac moyen', unit=SACK_50KG_UNIT,
                       key=MEDIUM_SACK_50KG_KEY, what='medium sack')


def derive_fertiliser_small_sack_25kg(frame, selected):
    """State 25 kg for mineral fertiliser in the ten-unit card's ``Sac Petit``."""
    selected = pd.Series(selected).to_numpy(dtype=bool)
    if len(selected) != len(frame):
        raise S16b2021Error('small sack selection does not match the input lines')
    # Written as a unit-column write so that the unit-sentinel sweep
    # (tests/test_962_unit_sentinel.py) sees the minted label.
    units = frame.index.get_level_values('u')
    units = units.where(~selected, SACK_25KG_UNIT)
    return _serve_unit(frame, selected, recorded_unit='Sac Petit', unit=units[selected],
                       key=SMALL_SACK_25KG_KEY, what='small sack')


def derive_seed_16c_kilograms(frame, selected):
    """Read a seed use on code 2 as kilograms where Section 16C says kilograms."""
    return _serve_unit(frame, selected, recorded_unit='Sac Gros', unit='Kg',
                       key=SEED_16C_KG_KEY, what='16C seed kilogram')


def derive_seed_sack_weighed_by_16c(frame, selected, sack_kg, *, recorded_unit='Sac Gros'):
    """Weigh a seed sack by the line's own Section 16C kilograms per sack.

    ``sack_kg`` holds one weight per selected row, in row order.
    ``recorded_unit`` is the card label the rows serve: ``Sac Gros``, or the
    ten-unit card's ``Sac moyen`` or ``Sac Petit``.
    """
    if recorded_unit not in _SEED_16C_SACK_UNITS.values():
        raise S16b2021Error('16C seed sack on a unit that is not a sack')
    selected = pd.Series(selected).to_numpy(dtype=bool)
    weights = np.asarray(sack_kg, dtype=float)
    if len(weights) != int(selected.sum()) or not (np.isfinite(weights) & (weights > 0)).all():
        raise S16b2021Error('16C seed sack selection does not match its weights')
    return _serve_unit(frame, selected, recorded_unit=recorded_unit,
                       unit=[sack_unit(weight) for weight in weights],
                       key=SEED_16C_SACK_KEY, what='16C seed sack')


def derive_seed_planted_area_kilograms(frame, selected):
    """Read a seed use on code 2 as kilograms where only that fits the planted area."""
    return _serve_unit(frame, selected, recorded_unit='Sac Gros', unit='Kg',
                       key=SEED_AREA_KG_KEY, what='planted-area seed kilogram')


def derive_seed_planted_area_sacks(frame, selected):
    """Flag a seed use that the planted area reads as sacks.  No weight is served."""
    return _serve_unit(frame, selected, recorded_unit='Sac Gros', unit=None,
                       key=SEED_AREA_SACK_KEY, what='planted-area seed sack')


def derive_groundnut_seed_sack_78kg(frame, selected):
    """Serve the mean of the two estimates, 78 kg, for a groundnut seed sack."""
    if sack_unit(sum(GROUNDNUT_SACK_SOURCES_KG) / 2) != GROUNDNUT_SACK_UNIT:
        raise S16b2021Error('groundnut seed sack label is not the mean of its two sources')
    selected = pd.Series(selected).to_numpy(dtype=bool)
    if len(selected) != len(frame):
        raise S16b2021Error('groundnut seed sack selection does not match the input lines')
    # A unit-column write, for the unit-sentinel sweep.
    units = frame.index.get_level_values('u')
    units = units.where(~selected, GROUNDNUT_SACK_UNIT)
    return _serve_unit(frame, selected, recorded_unit='Sac Gros', unit=units[selected],
                       key=GROUNDNUT_SACK_KEY, what='groundnut seed sack')


def _flag(frame, selected, key, *, needs, what):
    """Add ``key`` to the selected rows, each of which must carry ``needs`` (or none)."""
    selected = pd.Series(selected).to_numpy(dtype=bool)
    if len(selected) != len(frame):
        raise S16b2021Error(f'{what} selection does not match the input lines')
    out = frame.copy()
    derivation = out['Derivation'].astype('string')
    chosen = derivation.iloc[selected]
    if chosen.str.contains(key, regex=False).fillna(False).any() or (
            needs is not None and not chosen.str.contains(needs, regex=False).fillna(False).all()):
        raise S16b2021Error(f'{what} flag conflicts with the served use')
    out['Derivation'] = _with_key(derivation, selected, key).array
    return out


def derive_seed_16c_kilograms_above_ceiling(frame, selected):
    """Flag a 16C kilogram line above the seed ceiling.  Nothing served changes."""
    return _flag(frame, selected, SEED_16C_OVERSIZE_KEY, needs=SEED_16C_KG_KEY,
                 what='oversize 16C kilogram')


def derive_seed_16c_fits_neither(frame, selected):
    """Flag a seed line whose 16C kilograms fit neither reading.  Nothing served changes.

    The unit stays the card's and the line has no weight.
    """
    if not frame['u_native'].iloc[pd.Series(selected).to_numpy(dtype=bool)].eq(
            'Sac Gros').fillna(False).all():
        raise S16b2021Error('16C neither-reading flag off use code 2')
    chosen = pd.Series(selected).to_numpy(dtype=bool)
    if len(chosen) == len(frame) and (
            frame.index.get_level_values('u')[chosen] != 'Sac Gros').any():
        raise S16b2021Error('16C neither-reading line was given a weight')
    return _flag(frame, selected, SEED_16C_NEITHER_KEY, needs=None,
                 what='16C neither-reading')


def _apply_sack_ruling(out, aligned):
    """Apply the decisions of the sack ruling to the served 2021-22 lines."""
    def pick(name):
        return aligned[name].to_numpy(dtype=bool)

    # The guard on medium and small sacks.  The filed answers decided it;
    # the served lines (after #2214) must give the same lines.
    doubt = pick('card_sack_doubt')
    carded = doubt | pick('medium50') | pick('small25')
    if not np.array_equal(kilogram_priced_equal_purchase(out, out['s16bq01']) & carded,
                          pick('card_sack_doubt_purchase')):
        raise S16b2021Error('16B sack guard differs between filed and served purchases')
    medium = out['u_native'].eq('Sac moyen').fillna(False).to_numpy(dtype=bool)
    out = derive_sack_probable_kilograms(out, doubt & medium, recorded_unit='Sac moyen')
    out = derive_sack_probable_kilograms(out, doubt & ~medium, recorded_unit='Sac Petit')
    out = derive_fertiliser_medium_sack_50kg(out, pick('medium50'))
    out = derive_fertiliser_small_sack_25kg(out, pick('small25'))
    out = derive_groundnut_seed_sack_78kg(out, pick('groundnut78'))
    out = derive_seed_16c_kilograms(out, pick('seed16c_kg'))
    out = derive_seed_16c_kilograms_above_ceiling(out, pick('seed16c_oversize'))
    for name, recorded in _SEED_16C_SACK_UNITS.items():
        weighed = pick(name)
        out = derive_seed_sack_weighed_by_16c(
            out, weighed, aligned['sack_kg'].to_numpy()[weighed], recorded_unit=recorded)
    out = derive_seed_planted_area_kilograms(out, pick('seedarea_kg'))
    out = derive_seed_planted_area_sacks(out, pick('seedarea_sack'))
    return derive_seed_16c_fits_neither(out, pick('seed16c_neither'))

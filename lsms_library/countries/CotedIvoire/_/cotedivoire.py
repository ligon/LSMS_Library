# Formatting Functions for CotedIvoire
import numpy as np
import pandas as pd
import lsms_library.local_tools as tools


def i(value):
    '''
    Formatting household id: concatenate grappe + zero-padded menage.
    Compound key [grappe, menage] -> string like "1001001".
    '''
    return tools.format_id(value.iloc[0]) + tools.format_id(value.iloc[1], zeropadding=3)


# GH #1562: the 2018-19 shocks hook and its coping labels moved to
# 2018-19/_/mapping.py, so an edit to them re-warms that wave alone, not every
# CotedIvoire table (this module is in every table's input hash).  2021-22 has
# its own hook.


def interview_date(df):
    """Melt EHCVM per-visit interview start/end timestamps onto a `visit`
    index. q23/q24/q25 a/b = visit 1/2/3 start/end -> int_start/int_end[_v2/_v3].
    Delegates to local_tools.melt_visit_intervals -> 'Interview start' /
    'Interview end'; collapsing `visit` with `first` reproduces the legacy
    single-date table."""
    return tools.melt_visit_intervals(df)


# GH #2214 (maintainer rulings 2026-12-24: "Yes, go on the 16 payments", and for 2021-22 grappe
# 1062 menage 10 "correct it"; 2021-22 grappe 1021 menage 11 by a ruling relayed by the
# coordinator the same day): seventeen s16b purchase lines whose filed amounts are corrected, by
# two operations, each a registered derivation (_/derivations.yml).  A PINNED LIST, not a rule:
# the ruling names these lines, and the searches that found them (inorganic fertilizer bought by
# the kilogram, 100 kg or more, at 20-90 times the median price per kilogram; for 1021/11, a
# Sac(50kg) price 20 or more times the median) are not the reason for any of them; a rule
# would move with the medians and pick up a line nobody ruled on (Mali
# 2018-19 grappe 414 menage 4 meets it and is not an inflated payment).  Each pin carries the
# filed answers it must still find, so an edited source file raises rather than correcting
# another line.  CONTENTS.org, 2026-12-24 entry; .coder/ledger/sweep-ehcvm-payments-20261223.md.
HERBICIDE_PURCHASE_KEY = 'CotedIvoire::plot_inputs::herbicide-purchase-thousandfold'
SACK_PRICE_PAYMENT_KEY = 'CotedIvoire::plot_inputs::fertilizer-payment-at-sack-price'

#: (grappe, menage, s16bq01, s16bq09a, s16bq09b, s16bq09c), as filed, by wave.  Quantity bought
#: and payment divided by 1,000: 140,000 litres for 280,000,000 CFA is 2,000 a litre, and the
#: quantity used on the line is 140,000 grams.
HERBICIDE_PURCHASES = {
    '2018-19': (
        (761, 3, 8, 140000.0, 4, 280000000.0),      # herbicide, Litre
    ),
}

#: The same fields.  Payment divided by 50: kilograms paid at a 50 kg sack's price.  A pin may
#: append (s16bq03a, s16bq03b), the quantity used and its unit, which must then hold as filed too.
SACK_PRICE_PAYMENTS = {
    '2018-19': (
        (761, 3, 3, 500.0, 2, 8500000.0),         # urea, Kilogramme
        (1037, 2, 5, 1000.0, 2, 13450000.0),      # NPK
        (1037, 2, 3, 300.0, 2, 3615000.0),        # urea
        (789, 1, 3, 325.0, 2, 4306250.0),         # urea
        (789, 1, 5, 300.0, 2, 5340000.0),         # NPK
        (785, 2, 3, 516.0, 2, 6900000.0),         # urea
        (785, 2, 5, 152.0, 2, 2280000.0),         # NPK
        (1049, 9, 3, 1450.0, 2, 18850000.0),      # urea
        (1049, 9, 5, 1200.0, 2, 16500000.0),      # NPK
        (1037, 1, 3, 300.0, 2, 3615000.0),        # urea
        (1037, 1, 5, 1000.0, 2, 13450000.0),      # NPK
    ),
    '2021-22': (
        (620, 10, 5, 500.0, 2, 8500000.0),        # NPK, Kilogramme
        (1016, 6, 5, 1250.0, 2, 31250000.0),      # NPK
        (1031, 10, 3, 350.0, 2, 6650000.0),       # urea
        # Ruled separately ("correct it"): 125 kg on 22 ha is 6 kg a hectare, and 125 sacks
        # would be 284; the household's cocoa harvest sold for CFA 488,125.
        (1062, 10, 3, 125.0, 2, 1500000.0),       # urea
        # Ruled with the quantity stated twice: 10 Sac(50kg) bought (s16bq09b 8) and 500
        # Kilogramme used (s16bq03b 2) agree, so 7,500,000 is 750,000 a sack (median 16,500).
        (1021, 11, 5, 10.0, 8, 7500000.0, 500.0, 2),   # NPK
    ),
}


class PurchaseCorrectionError(Exception):
    """A pinned purchase line is not in the file as filed.  An ``Exception``, so no build
    handler reads it as a missing table (GH #1546)."""


def _pinned_lines(codes, pins, wave, key):
    """Positional mask, one value per row of ``codes`` (the applied s16b rows, stored codes),
    of the ``pins``; raises unless each names exactly one line holding its filed purchase, and
    its filed quantity used where the pin carries one."""
    if any(len(pin) not in (6, 8) for pin in pins):
        raise PurchaseCorrectionError(f'{key} {wave}: a pin has 6 or 8 fields')
    mask = np.zeros(len(codes), dtype=bool)
    used = ('s16bq03a', 's16bq03b') if any(len(pin) == 8 for pin in pins) else ()
    num = {c: pd.to_numeric(codes[c], errors='coerce').to_numpy(dtype=float)
           for c in ('grappe', 'menage', 's16bq01', 's16bq08', 's16bq09a', 's16bq09b', 's16bq09c')
           + used}
    for pin in pins:
        grappe, menage, code, quantity, unit, paid = pin[:6]
        hit = (num['grappe'] == grappe) & (num['menage'] == menage) & (num['s16bq01'] == code)
        if hit.sum() != 1:
            raise PurchaseCorrectionError(
                f'{key} {wave}: grappe {grappe} menage {menage} s16bq01 {code} is on '
                f'{int(hit.sum())} applied lines, not 1')
        filed = tuple(float(num[c][hit][0]) for c in ('s16bq08', 's16bq09a', 's16bq09b', 's16bq09c'))
        if filed != (1.0, float(quantity), float(unit), float(paid)):
            raise PurchaseCorrectionError(
                f'{key} {wave}: grappe {grappe} menage {menage} s16bq01 {code} holds '
                f'(s16bq08, s16bq09a, s16bq09b, s16bq09c) = {filed}, not '
                f'{(1.0, float(quantity), float(unit), float(paid))}; the file has changed')
        if len(pin) == 8:
            filed = tuple(float(num[c][hit][0]) for c in used)
            if filed != (float(pin[6]), float(pin[7])):
                raise PurchaseCorrectionError(
                    f'{key} {wave}: grappe {grappe} menage {menage} s16bq01 {code} holds '
                    f'(s16bq03a, s16bq03b) = {filed}, not {(float(pin[6]), float(pin[7]))}; '
                    f'the file has changed')
        if (mask & hit).any():
            # 1037/1 and 1037/2 file identical urea and NPK lines: a mistyped household
            # would find the other one's line and leave its own uncorrected.
            raise PurchaseCorrectionError(
                f'{key} {wave}: grappe {grappe} menage {menage} s16bq01 {code} is pinned twice')
        mask |= hit
    return mask


def _corrected(frame, mask, divisors, key):
    """``frame`` with the ``divisors``' columns divided on the ``mask`` rows and ``key`` in
    their ``Derivation``.  Raises where a masked row is on a repeated index key, whose
    served row core would choose."""
    mask = np.asarray(mask, dtype=bool)
    if mask.shape != (len(frame),):
        raise PurchaseCorrectionError(f'{key}: the mask must hold one value per row of the frame')
    if isinstance(frame.index, pd.MultiIndex) and (frame.index.duplicated(keep=False) & mask).any():
        raise PurchaseCorrectionError(f'{key}: a corrected line is on a repeated key')
    from lsms_library.derivations import COLUMN, union_keys
    out = frame.copy()
    for column, divisor in divisors.items():
        values = out[column]   # its dtype is kept: the scripts' own tails set it
        out[column] = values.mask(mask, values / divisor)
    if COLUMN in out.columns:
        derivation = out[COLUMN].astype('string')
    else:
        derivation = pd.Series(pd.NA, index=out.index, dtype='string')
    derivation = derivation.to_numpy(dtype=object)
    derivation[mask] = [union_keys((value, key)) for value in derivation[mask]]
    out[COLUMN] = pd.array(derivation, dtype='string')
    return out


def derive_herbicide_purchase_thousandfold(frame, codes, wave):
    """GH #2214: Quantity_purchased and Value_purchased divided by 1,000 on the pinned lines
    (HERBICIDE_PURCHASES).  ``frame`` and ``codes`` are row for row the applied s16b lines."""
    mask = _pinned_lines(codes, HERBICIDE_PURCHASES.get(wave, ()), wave, HERBICIDE_PURCHASE_KEY)
    return _corrected(frame, mask, {'Quantity_purchased': 1000, 'Value_purchased': 1000},
                      HERBICIDE_PURCHASE_KEY)


def derive_fertilizer_payment_at_sack_price(frame, codes, wave):
    """GH #2214: Value_purchased divided by 50 on the pinned lines (SACK_PRICE_PAYMENTS)."""
    mask = _pinned_lines(codes, SACK_PRICE_PAYMENTS.get(wave, ()), wave, SACK_PRICE_PAYMENT_KEY)
    return _corrected(frame, mask, {'Value_purchased': 50}, SACK_PRICE_PAYMENT_KEY)


_S16B = {'2018-19': 'Data/Menage/s16b_me_CIV2018.dta', '2021-22': 'Data/s16b_me_civ2021.dta'}


def _purchase_correction_inputs(wave, pins, key):
    """The filed s16b answers of the ``pins``, at the served (t, i, input, crop, u)."""
    from pathlib import Path

    from lsms_library.ehcvm import served_unit_labels
    from lsms_library.paths import countries_root
    here = Path(countries_root()) / 'CotedIvoire'
    path = str(here / wave / _S16B[wave])
    codes = tools.get_dataframe(path, convert_categoricals=False, missing_codes=False)
    labels = tools.get_dataframe(path, convert_categoricals=True, missing_codes=False)
    applied = (pd.to_numeric(codes['s16bq02'], errors='coerce') == 1).to_numpy()
    codes, labels = codes[applied], labels[applied]
    mask = _pinned_lines(codes, pins, wave, key)
    codes, labels = codes[mask], labels[mask]

    def table(name):
        return tools.get_categorical_mapping(
            tablename=name, idxvars='Original Label', dirs=[str(here / wave / '_'), str(here / '_')],
            **{'Preferred Label': 'Preferred Label'})

    # As each wave's plot_inputs.py labels its rows (2018-19 maps the labels as read through the
    # country `u` table; 2021-22 strips them), then `u` as the API serves it, which is what
    # _finalize_result makes of 2018-19's labels.
    if wave == '2018-19':
        label = labels['s16bq01'].astype('string')
        units = table('u')
        unit = labels['s16bq03b'].astype('string').map(
            lambda x: units.get(x, x) if pd.notna(x) else pd.NA)
        prefix = ''
    else:
        label = labels['s16bq01'].astype('string').str.strip()
        unit = labels['s16bq03b'].astype('string').str.strip()
        prefix = 'E2_'
    known = unit.dropna().unique()
    u = unit.map(dict(zip(known, served_unit_labels('CotedIvoire', known))))
    ids = [prefix + tools.format_id(g) + tools.format_id(m, zeropadding=3)
           for g, m in zip(codes['grappe'], codes['menage'])]
    inputs = table('harmonize_input')
    crop = label.map(table('harmonize_seed_crop')).fillna('(not crop-specific)')
    keep = ['grappe', 'menage', 's16bq01', 's16bq03a', 's16bq03b', 's16bq08',
            's16bq09a', 's16bq09b', 's16bq09c']
    out = codes[keep].copy()
    out.index = pd.MultiIndex.from_arrays(
        [[wave] * len(out), ids, label.map(lambda x: inputs.get(x, x)).to_numpy(),
         crop.to_numpy(), u.fillna('Unknown').to_numpy()],
        names=['t', 'i', 'input', 'crop', 'u'])
    return out


def inputs_herbicide_purchase_thousandfold(wave='2018-19'):
    '''Registry `inputs`: the corrected herbicide purchase, as filed.'''
    return _purchase_correction_inputs(wave, HERBICIDE_PURCHASES.get(wave, ()),
                                       HERBICIDE_PURCHASE_KEY)


def inputs_fertilizer_payment_at_sack_price(wave):
    '''Registry `inputs`: the corrected fertilizer payments, as filed.'''
    return _purchase_correction_inputs(wave, SACK_PRICE_PAYMENTS.get(wave, ()),
                                       SACK_PRICE_PAYMENT_KEY)


def plot_labor_inputs(wave=None):
    """``inputs`` of the ``::plot_labor::`` entries for Cote d'Ivoire (GH #2142):
    ``lsms_library.labor_days.ehcvm_labor_inputs`` for each built wave."""
    from lsms_library.labor_days import ehcvm_labor_inputs
    if wave is not None and str(wave) != '2018-19':
        raise KeyError(f"Cote d'Ivoire plot_labor is built for 2018-19 only, not {wave!r}")
    return ehcvm_labor_inputs('CotedIvoire/2018-19/Data/Menage/s16a_me_CIV2018.dta', '2018-19', i)

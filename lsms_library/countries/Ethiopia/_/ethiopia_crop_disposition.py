"""Ethiopia ESS sections 11 and 12 (CROP DISPOSITION) as ``crop_disposition`` (GH #2125).

One row per section 11 or section 12 line (household x holder x crop) and per use the
wave's form asks of it (rulings @ligon 2026-12-21; design note ``SkunkWorks/crop_disposition.org``;
shared code ``lsms_library/crop_disposition.py``).  The country ``mapping.py`` binds
:func:`crop_disposition` as the df_edit hook of every wave's ``crop_disposition``
block; it reads the wave's ``sect11_ph`` file, and in W1-W3 its ``sect12_ph`` file,
itself and ignores the grabbed frame beyond its ``t``.

What each wave's section 11 asks (post-harvest questionnaires, each wave's ``Documentation/``):

| use                | W1 2011-12  | W2 2013-14   | W3 2015-16   | W4/W5         |
|--------------------+-------------+--------------+--------------+---------------|
| sold (gate Q1/Q7)  | Q3 kg + g   | Q3 kg + g    | Q3 qty, unit | Q11 qty, unit |
| consumed           | not asked   | Q10a         | Q10a         | Q18           |
| given              | Q10 kg + g  | Q10          | Q10          | not asked     |
| input_repayment    | Q11 kg + g  | Q11          | Q11          | not asked     |
| paid_in_kind       | not asked   | not asked    | not asked    | Q19           |
| animal_feed        | Q12 kg + g  | Q12          | Q12          | not asked     |
| processed_for_sale | Q13 kg + g  | not asked    | not asked    | not asked     |
| seed               | Q14 kg + g  | Q14          | Q14          | not asked     |
| other              | not asked   | not asked    | not asked    | Q20           |
| lost               | Q15 kg+g, % | Q15, %       | Q15, %       | Q21, %        |
| stored (gate Q17/Q23) | Q19 kg + g | Q19 kg + g | Q19 qty, unit | Q25 qty, unit |

- ``given`` is W1-W3 Q10, "given out as gifts or reimbursements for land, labour?
  EXCLUDE REIMBURSEMENTS FOR INPUTS": one token, in-kind payments included (ruling
  2026-12-21).  ``input_repayment`` is Q11, the inputs-on-credit reimbursements.
- W4/W5 regroup: Q19 is in-kind reimbursement for land, labour OR inputs, with no
  gifts (``paid_in_kind``); Q20 is "other purposes (such as animal feed, seed, as
  gift, etc.)" (``other``).  Neither is re-cut into the W1-W3 tokens.
- ``use_timing`` says what the question covers.  W2 and W3 ask what "was (or will be)"
  given out (Q10, Q11) and "was used, or will be used" for consumption (Q10a) and feed
  (Q12): ``realised-or-planned``.  Seed (Q14, "was saved"), loss (Q15, "was lost"), the
  sale and the stock are ``realised`` there too, and so is every amount of W1 and W4/W5.
- W1 asks every amount in kilos plus grams, W2 the sale and the stock: ``Quantity``
  is KILOS + GRAMS / 1000 with ``u = 'Kg'`` (``u_source = 'instrument'``), by
  ``ethiopia.derive_kilos_plus_grams``, crop_production's own function (#1959 ruling
  A3; ruling Q3 (b), 2026-12-21: both tables at once): a blank KILOS beside positive
  GRAMS is a sub-kilo quantity, both blank stay blank.  ``Quantity_g`` keeps the
  recorded GRAMS, already inside ``Quantity``: never add the two.  A row whose
  ``Quantity`` read its grams carries :data:`KEY_KILOS_PLUS_GRAMS`.
- W2's other uses record quantity, unit and the enumerator's kilograms
  (``Quantity_kg``).  A 0 there is not a weight unless the quantity is a recorded 0
  too: beside a positive or a blank quantity it is NA (#1711's reading of a sale's
  kilograms, extended by the coordinator's reading of ruling Q1, 2026-12-21), keyed
  :data:`KEY_KGS_ZERO_WITHHELD` (:func:`derive_kgs_zero_withheld`).  A positive
  "Kgs." is served as recorded, on a ``blank`` row too.
- Only the sale and the stock are gated; every other question records a zero.
- A loss can be recorded as a quantity or as a percentage (``Percent``).
- ``Value`` is the sale's Birr: W1 BIRR + BIRR DECIMAL / 100 (``ph_s11q04_a`` /
  ``_b``) by ``ethiopia.derive_birr_plus_decimal``, keyed
  :data:`KEY_BIRR_PLUS_DECIMAL` where the decimal was read; a blank BIRR stays blank.
- The frame diagnostics :func:`lsms_library.crop_disposition.assemble` writes into
  ``attrs`` (``records``, ``records_answering``, ``stray_units_behind_gate_no``, and
  here ``repeated_lines``) are per wave, and are LOST when the framework concatenates
  the five waves (pandas keeps ``attrs`` only where every input agrees).  A one-wave
  build (:func:`build`) carries them.

Shares (rulings @ligon 2026-12-21 and 2026-12-23)
-------------------------------------------------
A question that asks what PROPORTION went to a use has rows of its own, under use names
of their own (:data:`lsms_library.crop_disposition_uses.SHARE_USES`, ``share_*``).
``Percent`` is the answer as recorded, ``percent_of`` what it is a share of, ``use_timing`` what
it covers, and every amount column is NA: a share is no quantity and no kilogram, and
nothing may add or value it as one.

- W1-W3 Q22 (section 11) and Q19 (section 12), "What proportion of your crop product
  have you used for": ``percent_of = 'production'``; W2 and W3 add "(or will you use)".
- W4/W5 Q27, of the quantity now in storage, "What proportion will you use for":
  ``percent_of = 'stock'``, ``use_timing = 'planned'``.  Its reimbursements box is
  ``share_paid_in_kind`` and its "other use (seed, gift, animal feed etc.)" box
  ``share_other``, as Q19 and Q20 are for the amounts.
- The sale box of W2 and W3 is "raw or as by-product", in both sections.
- The letter of a box means different uses in different waves and sections, so each is
  listed by its label.  The "Total" box is a check, not a use: it has no row.
- A line gets share rows where it answers at least one; a box it leaves blank is
  ``blank``.  A few W4/W5 lines that report no stock have shares of it all the same
  (23 in 2018-19, 37 in 2021-22); they are served as recorded.

A loss recorded as a percentage stays on its ``lost`` row, with ``percent_of`` beside it.

Section 12 (W1-W3: tree, fruit, vegetable and root crops)
---------------------------------------------------------
The same crops' own module, one line per household, holder and crop:

| use                  | W1             | W2              | W3               |
|----------------------+----------------+-----------------+------------------|
| sold (gate Q6)       | Q7 KG, Q8 Birr | Q7 KG, Q8 Birr  | Q7 qty, unit, Q8 |
| consumed             | not asked      | Q10a            | Q10a             |
| lost (gate Q10)      | Q12, tenths    | Q12, %          | Q12, %           |
| stored (gate Q14)    | Q15 KG         | Q15 KG          | Q15 qty, unit    |
| shares of production | Q19            | Q19             | Q19              |

- A loss is asked only as a share, so a "Yes" has ``Percent`` and no ``Quantity``.  W1's
  form prints "out of 100 %", but the released variable is "Out of 10 units ... how many
  were lost?", the enumerator manual says "0 - 10 units" and no answer is above 10:
  ``Percent`` is ten times the answer (:func:`derive_loss_tenths`, keyed).
- The value of the lost crop (Q13) is not served: ``Value`` is what a sale earned.
- Section 12 asks about "the last completed production period", or the last 12 months,
  where section 11 asks about the season (only Q10a, ``consumed``, names the season).
  The rows of the other questions carry :data:`KEY_SECT12_PERIOD`, the sibling of
  crop_production's ``sect12-sale-period``.
- A holder's crop can be on a line of each section.  Both are served, told apart by
  ``production_obs``; nothing says whether they repeat one answer.

Keys: ``i`` the wave's household id (W2/W3 ``household_id2``), ``j`` the crop through
the wave's crop table (a code the table lacks passes as the code, a blank code is
``unknown_crop``), ``production_obs`` ``reported:s11:<holder>:<code>`` -- the
coordinate ``crop_production`` gives a Farm-level section 11 sale -- or
``reported:s12:<holder>:<code>``, its Farm-level section 12 coordinate, with
``:<line>`` appended where (household, holder, code) repeats: the wave's line id
(W4/W5 ``harvestedcrop_id``, W3 ``obs``) where it tells the repeats apart, else
``#<k>``, the line's order among its repeats in the file (W2 always; W3's ``obs``
repeats within a key).
"""
from pathlib import Path

import numpy as np
import pandas as pd

import lsms_library.crop_disposition as _cd
from lsms_library.crop_disposition_uses import (PERCENT_OF_PRODUCTION, PERCENT_OF_STOCK,
                                                TIMING_BOTH, TIMING_PLANNED, TIMING_REALISED)


class EthiopiaCropDispositionError(Exception):
    """A section 11 or 12 file does not have the shape this module reads (GH #2125)."""


_KG = 'Kg'

#: The sibling of ``Ethiopia::crop_production::kilos-plus-grams`` (same function): a
#: row whose ``Quantity`` read its GRAMS box (W1 every use, W2 sale and stock).
KEY_KILOS_PLUS_GRAMS = 'Ethiopia::crop_disposition::kilos-plus-grams'
#: The sibling of ``Ethiopia::crop_production::birr-plus-decimal``: a W1 sold row
#: whose ``Value`` read its BIRR DECIMAL.
KEY_BIRR_PLUS_DECIMAL = 'Ethiopia::crop_disposition::birr-plus-decimal'
#: A W2 "Kgs." 0 served NA: beside a positive or a blank quantity it is no weight.
KEY_KGS_ZERO_WITHHELD = 'Ethiopia::crop_disposition::kgs-zero-withheld'
#: A section 12 answer about the last completed production period or 12 months, not the
#: season: the sibling of ``Ethiopia::crop_production::sect12-sale-period``.
KEY_SECT12_PERIOD = 'Ethiopia::crop_disposition::sect12-period'
#: A W1 section 12 loss, answered in tenths and served as a percentage.
KEY_LOSS_TENTHS = 'Ethiopia::crop_disposition::sect12-loss-tenths'


def _u(use, stem, qty, *, unit=None, kg=None, g=None, pct=None, gate=None, value=None,
       other=None, value_decimal=None, use_timing=TIMING_REALISED, tenths=False):
    return dict(use=use, stem=stem, qty=qty, unit=unit, kg=kg, g=g, pct=pct, gate=gate,
                value=value, other=other, value_decimal=value_decimal, use_timing=use_timing,
                tenths=tenths)


def _kg_g(use, stem, *, pct=None, gate=None, value=None, value_decimal=None):
    """A W1-style kilo + gram question: ``<stem>_a`` kilos, ``<stem>_b`` grams."""
    return _u(use, stem, f'{stem}_a', g=f'{stem}_b', pct=pct, gate=gate, value=value,
              value_decimal=value_decimal)


def _w23(use, stem, *, kg=False, pct=False, use_timing=TIMING_REALISED):
    return _u(use, stem, f'{stem}_1', unit=f'{stem}_2', kg=f'{stem}_3' if kg else None,
              pct=f'{stem}_4' if pct else None, use_timing=use_timing)


def _planned(use, stem, *, kg=False):
    """A W2 / W3 question worded "was (or will be)" (or "was used, or will be used")."""
    return _w23(use, stem, kg=kg, use_timing=TIMING_BOTH)


def _w45(use, stem, *, pct=False):
    return _u(use, stem, f'{stem}a1', unit=f'{stem}a2', other=f'{stem}a2_os',
              pct=f'{stem}a3' if pct else None)


def _shares(percent_of, use_timing, **boxes):
    """The proportion question of one form: ``share_<use>`` -> the box's variable."""
    return dict(percent_of=percent_of, use_timing=use_timing,
                uses=tuple((f'share_{use}', col) for use, col in boxes.items()))


def _s11q22(use_timing, *, paid_in_kind, animal_feed, seed, sold):
    stem = 'ph_s11q22_'
    return _shares(PERCENT_OF_PRODUCTION, use_timing, consumed=f'{stem}a', seed=stem + seed,
                   sold=stem + sold, paid_in_kind=stem + paid_in_kind,
                   animal_feed=stem + animal_feed, other=f'{stem}f')


_W1_LETTERS = dict(seed='b', sold='c', paid_in_kind='d', animal_feed='e')
_W23_LETTERS = dict(paid_in_kind='b', animal_feed='c', seed='d', sold='e')

WAVES = {
    '2011-12': dict(
        file='sect11_ph_w1.dta', hh='household_id', code='crop_code', yes='Yes', no='No',
        line=None,
        uses=(_kg_g('sold', 'ph_s11q03', gate='ph_s11q01', value='ph_s11q04_a',
                    value_decimal='ph_s11q04_b'),
              _kg_g('given', 'ph_s11q10'),
              _kg_g('input_repayment', 'ph_s11q11'),
              _kg_g('animal_feed', 'ph_s11q12'),
              _kg_g('processed_for_sale', 'ph_s11q13'),
              _kg_g('seed', 'ph_s11q14'),
              _kg_g('lost', 'ph_s11q15', pct='ph_s11q15_c'),
              _kg_g('stored', 'ph_s11q19', gate='ph_s11q17')),
        shares=_s11q22(TIMING_REALISED, **_W1_LETTERS)),
    '2013-14': dict(
        file='sect11_ph_w2.dta', hh='household_id2', code='crop_code', yes='Yes', no='No',
        line=None,
        uses=(_kg_g('sold', 'ph_s11q03', gate='ph_s11q01', value='ph_s11q04'),
              _planned('consumed', 'ph_s11q10a', kg=True),
              _planned('given', 'ph_s11q10', kg=True),
              _planned('input_repayment', 'ph_s11q11', kg=True),
              _planned('animal_feed', 'ph_s11q12', kg=True),
              _w23('seed', 'ph_s11q14', kg=True),
              _w23('lost', 'ph_s11q15', kg=True, pct=True),
              _kg_g('stored', 'ph_s11q19', gate='ph_s11q17')),
        shares=_s11q22(TIMING_BOTH, **_W23_LETTERS)),
    '2015-16': dict(
        file='sect11_ph_w3.dta', hh='household_id2', code='crop_code', yes='Yes', no='No',
        line='obs',
        uses=(_u('sold', 'ph_s11q03', 'ph_s11q03_a', unit='ph_s11q03_b', gate='ph_s11q01',
                 value='ph_s11q04'),
              _planned('consumed', 'ph_s11q10a'),
              _planned('given', 'ph_s11q10'),
              _planned('input_repayment', 'ph_s11q11'),
              _planned('animal_feed', 'ph_s11q12'),
              _w23('seed', 'ph_s11q14'),
              _w23('lost', 'ph_s11q15', pct=True),
              _u('stored', 'ph_s11q19', 'ph_s11q19_a', unit='ph_s11q19_b', gate='ph_s11q17')),
        shares=_s11q22(TIMING_BOTH, **_W23_LETTERS)),
}
for _w, _code in (('2018-19', 's11q01'), ('2021-22', 's11q01b')):
    WAVES[_w] = dict(
        file=f'sect11_ph_w{4 if _w == "2018-19" else 5}.dta', hh='household_id', code=_code,
        yes='1. YES', no='2. NO', line='harvestedcrop_id',
        uses=(_u('sold', 's11q11', 's11q11a', unit='s11q11b', other='s11q11b_os',
                 gate='s11q07', value='s11q12'),
              _w45('consumed', 's11q18'),
              _w45('paid_in_kind', 's11q19'),
              _w45('other', 's11q20'),
              _w45('lost', 's11q21', pct=True),
              _u('stored', 's11q25', 's11q25', unit='s11q25a', other='s11q25a_os',
                 gate='s11q23')),
        shares=_shares(PERCENT_OF_STOCK, TIMING_PLANNED, sold='s11q27a', consumed='s11q27b',
                       paid_in_kind='s11q27c', other='s11q27d'))


def _s12q19(use_timing, *, last, **letters):
    stem = 'ph_s12q19_'
    return _shares(PERCENT_OF_PRODUCTION, use_timing, consumed=f'{stem}a',
                   **{use: stem + letter for use, letter in letters.items()},
                   other=stem + last)


#: Section 12 (W1-W3), in :data:`WAVES`'s own shape.  ``qty=None``: asked only as a share.
SECTION12 = {
    '2011-12': dict(
        file='sect12_ph_w1.dta', hh='household_id', code='crop_code', yes='Yes', no='No',
        line=None,
        uses=(_u('sold', 'ph_s12q07', 'ph_s12q07', gate='ph_s12q06', value='ph_s12q08'),
              _u('lost', 'ph_s12q12', None, pct='ph_s12q12', gate='ph_s12q10', tenths=True),
              _u('stored', 'ph_s12q15', 'ph_s12q15', gate='ph_s12q14')),
        shares=_s12q19(TIMING_REALISED, last='f', **_W1_LETTERS)),
    '2013-14': dict(
        file='sect12_ph_w2.dta', hh='household_id2', code='crop_code', yes='Yes', no='No',
        line=None,
        uses=(_u('sold', 'ph_s12q07', 'ph_s12q07', gate='ph_s12q06', value='ph_s12q08'),
              _planned('consumed', 'ph_s12q10a', kg=True),
              _u('lost', 'ph_s12q12', None, pct='ph_s12q12', gate='ph_s12q10'),
              _u('stored', 'ph_s12q15', 'ph_s12q15', gate='ph_s12q14')),
        shares=_s12q19(TIMING_BOTH, last='g', paid_in_kind='b', animal_feed='c', seed='e',
                       sold='f')),
    '2015-16': dict(
        file='sect12_ph_w3.dta', hh='household_id2', code='crop_code', yes='Yes', no='No',
        line='obs',
        uses=(_u('sold', 'ph_s12q07', 'ph_s12q07', unit='ph_s12q0b', gate='ph_s12q06',
                 value='ph_s12q08'),
              _planned('consumed', 'ph_s12q10a'),
              _u('lost', 'ph_s12q12', None, pct='ph_s12q12', gate='ph_s12q10'),
              _u('stored', 'ph_s12q15', 'ph_s12q15a', unit='ph_s12q15b', gate='ph_s12q14')),
        shares=_s12q19(TIMING_BOTH, last='g', paid_in_kind='b', animal_feed='c', seed='e',
                       sold='f')),
}

#: Each section's spec by wave, and the prefix of its ``production_obs``.
SECTIONS = {11: (WAVES, 'reported:s11:'), 12: (SECTION12, 'reported:s12:')}

INDEX = ['t', 'i', 'j', 'production_obs', 'use']
UNKNOWN_CROP = 'unknown_crop'


def _ethiopia():
    from lsms_library import local_tools as tools
    return tools.get_formatting_functions(Path(__file__).with_name('ethiopia.py'),
                                          '_ethiopia_crop_disposition_helpers')


def _as_floats(series):
    return pd.to_numeric(series, errors='coerce').astype('float64').to_numpy()


def _floats(frame, col):
    if col is None:
        return None
    return _as_floats(frame[col])


def _native(lab, col, other):
    """The unit label as recorded, with the "Other (Specify)" text appended."""
    s = lab[col].astype('string').str.strip()
    if other and other in lab.columns:
        o = lab[other].astype('string').str.strip()
        o = o.where(o.notna() & o.ne(''))
        s = s.where(o.isna(), s.fillna('') + ': ' + o)
    return s


def _keys(t, spec, lab, num, helpers, section=11):
    from lsms_library.local_tools import format_id
    hh = num[spec['hh']].apply(format_id).astype('string')
    holder = num['holder_id'].apply(format_id).astype('string')
    if hh.isna().any() or holder.isna().any():
        raise EthiopiaCropDispositionError(f'Ethiopia {t} section {section}: a line with no '
                                           f'household or holder id')
    code = pd.to_numeric(num[spec['code']], errors='coerce').astype('Int64')
    crop_map = helpers['_eth_crop_label_map_for_wave'](t)
    label = code.map(lambda c: crop_map.get(int(c)) if pd.notna(c) else None).astype('string')
    j = label.where(label.notna(), code.astype('string')).fillna(UNKNOWN_CROP)
    token = code.astype('string').fillna('unknown')
    obs = SECTIONS[section][1] + holder + ':' + token
    repeated = pd.DataFrame({'hh': hh, 'obs': obs}).duplicated(keep=False).to_numpy()
    if repeated.any():
        # The wave's line id where it tells the repeats apart, else '#<k>', the
        # line's order among its repeats in the file.
        order = '#' + (pd.Series(1, index=num.index).groupby([hh, obs]).cumsum()
                       .astype('string'))
        suffix = order
        if spec['line']:
            line = num[spec['line']].apply(format_id).astype('string')
            clash = (pd.DataFrame({'hh': hh, 'obs': obs + ':' + line.fillna('')})
                     .duplicated(keep=False) | line.isna())
            suffix = line.where(~clash, order)
        obs = obs.where(~repeated, obs + ':' + suffix)
    return pd.DataFrame({'t': t, 'i': hh.to_numpy(), 'j': j.to_numpy(),
                         'production_obs': obs.to_numpy()}), int(repeated.sum())


def derive_kgs_zero_withheld(quantity, kgs):
    """The enumerator's "Kgs." of a W2 use (section 11, and section 12's consumption), a 0 that is no weight NA
    (GH #2015 round 2; the coordinator's reading of ruling Q1, 2026-12-21).

    W2 records each non-sale use as a quantity, a unit and "Kgs." (``<stem>_3``).  A
    "Kgs." of 0 beside a positive quantity, or beside none, does not say the amount
    weighed nothing: it is served NA, as crop_production serves a 0 beside a sale
    (#1711, ``Quantity_sold_kg``).  A 0 beside a recorded 0 is served as recorded, and
    so is every positive "Kgs.", a blank row's included.  Returns ``(served float64
    ndarray, withheld bool ndarray)``, positional.  No options, by rule.
    """
    q = pd.to_numeric(pd.Series(np.asarray(quantity, dtype=object)),
                      errors='coerce').to_numpy(dtype='float64')
    k = pd.to_numeric(pd.Series(np.asarray(kgs, dtype=object)),
                      errors='coerce').to_numpy(dtype='float64')
    withheld = (k == 0) & ~(q == 0)
    return np.where(withheld, np.nan, k), withheld


def derive_loss_tenths(tenths):
    """The share lost of a W1 section 12 crop, in percent: ten times ``ph_s12q12``.

    The released variable asks "Out of 10 units of [Fruit/Root Crop] how many were lost?"
    and the enumerator manual says "in number 0 - 10 units"; the 510 answers run from 0 to
    10, in halves among others, and none is above 10.  The printed English form says "out
    of 100 %", as W2's and W3's do, whose answers reach 100 and 95.  A blank stays blank.
    Returns a float64 ndarray, positional.  No options, by rule.
    """
    return 10.0 * _as_floats(pd.Series(np.asarray(tenths, dtype=object)))


def derive_sect12_period(answer):
    """A section 12 answer as served beside section 11's: the identity.

    What is derived is the period, not the number.  Section 12 asks about the crop of the
    "last completed production period", or of the last 12 months where a crop has no
    particular period (Q2, Q3), and section 11 about this season's harvest; both are rows
    of one table.  Returns *answer* unchanged.  No options, by rule.
    """
    return answer


def _keys_on(n, flags):
    """One registry key string per row: the keys of ``flags`` (``(key, mask)``) that
    are on, joined by :func:`lsms_library.derivations.union_keys`; NA where none is."""
    from lsms_library.derivations import union_keys
    on = [(key, np.asarray(mask, dtype=bool)) for key, mask in flags]
    return pd.array([union_keys([k for k, m in on if m[r]]) if any(m[r] for _, m in on)
                     else None for r in range(n)], dtype='string')


def _answers(spec, lab, num, helpers):
    clean = helpers['_clean_unit_label']
    yes_no = lambda col: _cd.yes_no(lab[col], spec['yes'], spec['no'])
    out = []
    n = len(num)
    for u in spec['uses']:
        q = _floats(num, u['qty'])
        g = _floats(num, u['g'])
        flags = []
        if g is not None:
            # Ruling Q3 (b): crop_production's own function, so both tables add alike.
            q = _as_floats(helpers['derive_kilos_plus_grams'](num[u['qty']], num[u['g']]))
            flags.append((KEY_KILOS_PLUS_GRAMS, np.nan_to_num(g) > 0))
        value = _floats(num, u['value'])
        if u.get('value_decimal'):
            decimal = _floats(num, u['value_decimal'])
            flags.append((KEY_BIRR_PLUS_DECIMAL, ~np.isnan(value) & (np.nan_to_num(decimal) > 0)))
            value = _as_floats(
                helpers['derive_birr_plus_decimal'](num[u['value']], num[u['value_decimal']]))
        percent = _floats(num, u['pct'])
        if u['tenths']:
            flags.append((KEY_LOSS_TENTHS, ~np.isnan(percent)))
            percent = derive_loss_tenths(num[u['pct']])
        kg = _floats(num, u['kg'])
        if kg is not None:
            kg, withheld = derive_kgs_zero_withheld(_floats(num, u['qty']), kg)
            flags.append((KEY_KGS_ZERO_WITHHELD, withheld))
        if u['unit']:
            native = _native(lab, u['unit'], u['other'])
            unit = clean(lab[u['unit']].astype('string')).to_numpy()
            unit_source = _cd.U_RECORDED
        elif q is None:
            # Asked only as a share (section 12's loss): no amount, so no unit.
            unit = np.full(n, None, dtype=object)
            native = pd.Series(unit, dtype='string')
            unit_source = None
        else:
            # The question fixes kilos (W1; W2's sale and stock; section 12 in both).
            recorded = ~np.isnan(q) | (~np.isnan(g) if g is not None else False)
            unit = np.where(recorded, _KG, None)
            native = pd.Series(np.where(recorded, 'Kilo', None), dtype='string')
            unit_source = _cd.U_INSTRUMENT
        out.append(_cd.UseAnswers(
            use=u['use'], source_variable=u['stem'], quantity=q,
            gate=yes_no(u['gate']) if u['gate'] else None,
            unit=unit, unit_native=native.to_numpy(), unit_source=unit_source,
            quantity_kg=kg, quantity_g=g,
            value=value, percent=percent,
            derivation=_keys_on(n, flags) if flags else None))
    return out


def _read(t, n_rows=None, section=11):
    """``(spec, lab, num)`` of wave ``t``'s section 11 (or 12) file, read with and without value
    labels, row for row, on a RangeIndex."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    waves = SECTIONS[section][0]
    if t not in waves:
        raise EthiopiaCropDispositionError(f'Ethiopia crop_disposition: no section {section} '
                                           f'reading for wave {t!r}')
    spec = waves[t]
    path = str(countries_root() / 'Ethiopia' / t / 'Data' / spec['file'])
    num = get_dataframe(path, convert_categoricals=False)
    lab = get_dataframe(path, convert_categoricals=True)
    if len(num) != len(lab):
        raise EthiopiaCropDispositionError(f'Ethiopia {t}: labelled and numeric reads differ')
    if n_rows is not None and n_rows != len(num):
        raise EthiopiaCropDispositionError(f'Ethiopia {t} crop_disposition: section 11 read '
                                           f'{len(num)} rows, the YAML block {n_rows}')
    return spec, lab.reset_index(drop=True), num.reset_index(drop=True)


def _amount_rows(spec, lab, num, keys, helpers):
    """The rows of the quantity questions: :func:`lsms_library.crop_disposition.assemble`'s
    frame with ``percent_of`` beside each ``Percent`` (a loss) and each use's ``use_timing``."""
    df = _cd.assemble(keys, _answers(spec, lab, num, helpers), INDEX)
    use = df.index.get_level_values('use')
    df['percent_of'] = pd.array(np.where(df['Percent'].notna(), PERCENT_OF_PRODUCTION, None),
                           dtype='string')
    df['use_timing'] = pd.array(use.map({u['use']: u['use_timing'] for u in spec['uses']}),
                            dtype='string')
    return df


def _share_rows(spec, num, keys, like):
    """The rows of the proportion question, on the columns and dtypes of *like*.

    One row per line that answers some box and per box: ``Percent`` as recorded, or
    ``blank``.  Every amount column is NA, by construction."""
    shares = spec['shares']
    boxes = {use: _floats(num, col) for use, col in shares['uses']}
    answering = ~np.isnan(np.column_stack(list(boxes.values()))).all(axis=1)
    parts = []
    for use, col in shares['uses']:
        percent = boxes[use][answering]
        part = keys.loc[answering, [k for k in INDEX if k != 'use']].reset_index(drop=True)
        parts.append(part.assign(
            use=use, Percent=percent, source_variable=col,
            Response=np.where(np.isnan(percent), _cd.BLANK, _cd.REPORTED)))
    df = pd.concat(parts, ignore_index=True)
    df['use'] = df['use'].astype('string')
    df = df.assign(percent_of=shares['percent_of'],
                   use_timing=shares['use_timing']).set_index(INDEX)
    if df.index.duplicated().any():
        raise EthiopiaCropDispositionError('Ethiopia crop_disposition: a (record, share) twice')
    return df.reindex(columns=like.columns).astype(like.dtypes.to_dict())


def _section_rows(t, section, helpers, n_rows=None):
    """Every row of one section: ``(frame, repeated lines)``."""
    spec, lab, num = _read(t, n_rows, section)
    keys, n_repeated = _keys(t, spec, lab, num, helpers, section)
    amounts = _amount_rows(spec, lab, num, keys, helpers)
    df = pd.concat([amounts, _share_rows(spec, num, keys, amounts)])
    if section == 12:
        for col in ('Quantity', 'Value', 'Percent'):
            df[col] = derive_sect12_period(df[col])
        # Q10a, consumption, asks about the current season.
        served = (df[['Quantity', 'Value', 'Percent']].notna().any(axis=1).to_numpy()
                  & (df.index.get_level_values('use') != 'consumed'))
        from lsms_library.derivations import union_keys
        df['Derivation'] = pd.array(
            [union_keys([k for k in (KEY_SECT12_PERIOD if on else None, d) if pd.notna(k)])
             if on or pd.notna(d) else None for on, d in zip(served, df['Derivation'])],
            dtype='string')
    df.attrs = dict(amounts.attrs)
    return df, n_repeated


def build(t, n_rows=None):
    """The ``crop_disposition`` frame of wave ``t``, indexed :data:`INDEX`.

    ``n_rows``, where given, is the row count of the YAML read of the section 11 file:
    the hook checks it read the file the block declares, row for row.  ``attrs`` holds
    section 11's diagnostics, and section 12's under ``section_12``."""
    helpers = _ethiopia()
    df, n_repeated = _section_rows(t, 11, helpers, n_rows)
    attrs = {**df.attrs, 'repeated_lines': n_repeated}
    if t in SECTION12:
        s12, n12 = _section_rows(t, 12, helpers)
        attrs['section_12'] = {**s12.attrs, 'repeated_lines': n12}
        df = pd.concat([df, s12])
    df.attrs = attrs
    return df


def _inputs(t, columns, used, section=11):
    """Registry ``inputs``: the section 11 (or 12) lines where ``used(spec, num)`` is True, under
    their own variable names, at this table's record keys ``(t, i, j, production_obs)``
    (raw household ids; the framework walks them), so they join every use row of the
    record.  Re-reads the source; nothing is cached."""
    spec, lab, num = _read(t, section=section)
    keys, _ = _keys(t, spec, lab, num, _ethiopia(), section)
    mask = np.asarray(used(spec, num), dtype=bool)
    cols = ['holder_id', spec['code']] + [c for c in columns(spec) if c in num.columns]
    out = num.loc[mask, cols].copy()
    out.index = pd.MultiIndex.from_frame(keys.loc[mask, ['t', 'i', 'j', 'production_obs']])
    return out


def _kg_g_uses(spec):
    return [u for u in spec['uses'] if u['g']]


def inputs_kilos_plus_grams(wave):
    """Registry ``inputs`` of :data:`KEY_KILOS_PLUS_GRAMS`: every W1 / W2 section 11
    line with a positive GRAMS box in a kilo + gram use, with each such use's KILOS and
    GRAMS (``<stem>_a`` / ``_b``)."""
    if wave not in ('2011-12', '2013-14'):
        raise ValueError(f'{KEY_KILOS_PLUS_GRAMS} is on 2011-12 and 2013-14, not {wave!r}')
    return _inputs(
        wave, lambda spec: [c for u in _kg_g_uses(spec) for c in (u['qty'], u['g'])],
        lambda spec, num: np.column_stack(
            [np.nan_to_num(_floats(num, u['g'])) > 0 for u in _kg_g_uses(spec)]).any(axis=1))


def inputs_birr_plus_decimal(wave):
    """Registry ``inputs`` of :data:`KEY_BIRR_PLUS_DECIMAL`: every W1 section 11 line
    whose BIRR is recorded and whose BIRR DECIMAL is positive."""
    if wave != '2011-12':
        raise ValueError(f'{KEY_BIRR_PLUS_DECIMAL} is on 2011-12, not {wave!r}')
    return _inputs(
        wave, lambda spec: ['ph_s11q01', 'ph_s11q04_a', 'ph_s11q04_b'],
        lambda spec, num: (~np.isnan(_floats(num, 'ph_s11q04_a'))
                           & (np.nan_to_num(_floats(num, 'ph_s11q04_b')) > 0)))


def _kgs_uses(spec):
    return [u for u in spec['uses'] if u['kg']]


def inputs_kgs_zero_withheld(wave):
    """Registry ``inputs`` of :data:`KEY_KGS_ZERO_WITHHELD`: every W2 section 11 or 12 line
    with a "Kgs." 0 beside a positive or a blank quantity in some use, with each use's
    quantity, unit and "Kgs." (``<stem>_1`` / ``_2`` / ``_3``)."""
    if wave != '2013-14':
        raise ValueError(f'{KEY_KGS_ZERO_WITHHELD} is on 2013-14, not {wave!r}')
    return pd.concat([_inputs(
        wave, lambda spec: [c for u in _kgs_uses(spec) for c in (u['qty'], u['unit'], u['kg'])],
        lambda spec, num: np.column_stack(
            [derive_kgs_zero_withheld(_floats(num, u['qty']), _floats(num, u['kg']))[1]
             for u in _kgs_uses(spec)]).any(axis=1), section) for section in (11, 12)])


#: Section 12's production period (Q2: Ethiopian-calendar year and month, begin and end).
_Q2 = ['ph_s12q02_a', 'ph_s12q02_b', 'ph_s12q02_c', 'ph_s12q02_d']


def _s12_columns(spec):
    """The section 12 answers behind the rows :data:`KEY_SECT12_PERIOD` is on."""
    uses = [u for u in spec['uses'] if u['use'] != 'consumed']
    return ([c for u in uses for c in (u['gate'], u['qty'], u['unit'], u['value'], u['pct']) if c]
            + [col for _, col in spec['shares']['uses']])


def inputs_sect12_period(wave):
    """Registry ``inputs`` of :data:`KEY_SECT12_PERIOD`: every section 12 line that
    answers a question other than consumption (a "No" is an answer), with its production
    period (Q2) and those answers."""
    if wave not in SECTION12:
        raise ValueError(f'{KEY_SECT12_PERIOD} is on {sorted(SECTION12)}, not {wave!r}')

    def answered(spec, num):
        amounts = [u for u in spec['uses'] if u['use'] != 'consumed']
        cols = [c for u in amounts for c in (u['qty'], u['value'], u['pct']) if c]
        cols += [col for _, col in spec['shares']['uses']]
        no = [_floats(num, u['gate']) == 2 for u in amounts]
        return (num[cols].notna().any(axis=1).to_numpy() | np.column_stack(no).any(axis=1))
    return _inputs(wave, lambda spec: _Q2 + _s12_columns(spec), answered, 12)


def inputs_loss_tenths(wave):
    """Registry ``inputs`` of :data:`KEY_LOSS_TENTHS`: every W1 section 12 line that says
    how many of 10 units were lost."""
    if wave != '2011-12':
        raise ValueError(f'{KEY_LOSS_TENTHS} is on 2011-12, not {wave!r}')
    return _inputs(wave, lambda spec: ['ph_s12q10', 'ph_s12q12'],
                   lambda spec, num: num['ph_s12q12'].notna(), 12)


def crop_disposition(df):
    """df_edit hook: the wave's section 11 and 12 uses (the grabbed frame gives ``t``)."""
    t = df.index.get_level_values('t') if 't' in df.index.names else df['t']
    waves = sorted(set(pd.Series(t).astype(str)))
    if len(waves) != 1:
        raise EthiopiaCropDispositionError(f'Ethiopia crop_disposition: one wave per '
                                           f'frame, got {waves}')
    return build(waves[0], n_rows=len(df))

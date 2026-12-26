"""plot_inputs, Tanzania 2019-20 and 2020-21: both seasons, and what the household paid
for each input (GH #2395, #2097).

The long rains are asked in AG_SEC_3A (per plot) and 4A (seed, per plot and crop), the
short rains in 3B and 4B with the same questions.  ``modern_plot_inputs`` builds each
season by itself with ``plot_inputs_for_wave`` and puts ``season`` in the key, so
nothing is ever added across seasons.

The payment is asked on the same line as the use.  So every payment has its own row in
that table, and ``with_payments`` adds it there as ``Value_purchased`` (shillings, as
recorded except for twelve payments inferred to be in thousands, :data:`IN_THOUSANDS`).

A separate module because ``tanzania.py`` is held by the whole-file digests of
``tests/tanzania_crop_marker_oracle.py``.  The price is that the lines are
paired back to the rows by their keys.  A payment above 0 with no row or on an
input not marked as used, any payment with two rows, and a negative one are
errors, never a silent drop or a silent sum.
"""
import hashlib
import json
import re
import sys
from pathlib import Path

import pandas as pd

from lsms_library.local_tools import format_id, get_categorical_mapping, get_dataframe
from lsms_library.paths import countries_root

# derivations.yml loads this module by its path, where a wave script's sys.path entry is
# not there.  As `_hh_crop_sales.py`.
_COUNTRY = str(Path(__file__).resolve().parent)
if _COUNTRY not in sys.path:
    sys.path.insert(0, _COUNTRY)
from tanzania import _CROP_MODULES, _yn_true, plot_inputs_for_wave

LONG, SHORT = 'long rains', 'short rains'
INDEX = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'season', 'input_obs']
KEYS = ['i', 'plot_id', 'input', 'input_obs']
PLOT_LEVEL = 'unresolved_observation'

#: Registry key of a payment served times 1,000.
THOUSANDFOLD = 'Tanzania::plot_inputs::payment-thousandfold'

# Eleven long-rains payments (2026-12-24) and one short-rains payment
# (2026-12-26) are inferred to be in thousands of shillings (GH #2395).
# Each pair identifies a household in the source
# file and a reviewed answer within it. The second digest binds the
# original key, question, input, quantity, units and payment. It never
# matches a remapped panel id or a similar price on a different plot.
IN_THOUSANDS = {('2019-20', LONG): (('223dc8a624aa2809d16007a01cdbc55d5b8ddac29b1e73455a2cc7818f58eab5',
              '1285f55e771dfe5b807a44dee06f84031dfe5b963599eed3cb0c7c1ea90e645e'),
             ('9059b99fe4a9d1a72046e832f42b4e380264aa52847666237abc6a495bae0ee4',
              '7e3ad96bdc3118bd66630c54734501f69c548c2cf3c7c286d3dba773d5003c81'),
             ('9f5be821db621ffb70c4b48cb6eaa38e111825d5639907c8893a8c6e70a8d298',
              '9bb0b496caf018c53d4498db069046199bedab91f5172a7b1a2969e42750e874'),
             ('ae43e0744719f57071e39011a75763cd1f86e8b04398ccbd4d00694cd450125e',
              'f2484fe176bc21d405559102edbc6594c6b631dcc42417cfe77e74493322b83d'),
             ('eb0549cf5ef5bf00a1dd76709377f290955f4429a4118fb2cd2bbf388b71bc6a',
              'dedee43419f7fa397bcd8c9906968ae248e524b2bd3d818fda9e2b86d3e14d2b')),
 ('2020-21', LONG): (('6a81f0d0be319b5a638836e5443ba24657ff1bc6e5f5029be43066163a20d8be',
              '5beddeda23d2ebf0e3fa4dd9e2c0b623d65f5e7f2e04a1617ac73e4fb6d94300'),
             ('acb2862a24d29d4692ab42378a72d827b4a4027cbeeb3abcd8fd641e937e9af1',
              '46b81a75fa5829990159dd270effa46a7fdbd548cec87190b47e52d5ecb961ed'),
             ('acb2862a24d29d4692ab42378a72d827b4a4027cbeeb3abcd8fd641e937e9af1',
              '61dd54aef1d4dcdf8239ab36f143cc71b78465a585f7d29ed739e15171b2cddd'),
             ('d39f179a97c58598c74f195340bbe752e8ba2fbe4ff079509748e2ec5957277c',
              'a17e40f323937f137c708d5e382ab6fc62a7504995cfb6fb193554e9d0564252'),
             ('eb2d81bb96d985386c9d8d3796269b540315f70d485d3470945ee0b9d38c4539',
              '9ec4bddee518c4cecec0dd99f5d14494652633393d8b2f19d31b9092935a6a8f'),
             ('fc0705084750aeefc37e9862a4e22121737be202ee0a5a07a2796d6f634b2a87',
              'f7ce4c8e56ba00796edbd66d6b98e68f2527135a2e23807c1a611c6690d38909')),
 ('2020-21', SHORT): (('9aceea37073edadd27957dc365db919994c5c87741616b7616852a39f65b71d0',
              '7afd64afa6ed8d1327e6ce902fef6993e213f29b4250fa69450099f5aeebcefb'),)}


# AG_SEC_3A, "What was the total value of ... purchased? (TSH)", per plot:
# (used?, payment, input).  A fertilizer is named by its product code, ag3a_48 / ag3a_55.
_PLOT_PAYMENTS = (('ag3a_41', 'ag3a_45', 'Organic Fertilizer'),
                  ('ag3a_47', 'ag3a_51', 'ag3a_48'),
                  ('ag3a_54', 'ag3a_58', 'ag3a_55'),
                  ('ag3a_60', 'ag3a_63', 'Herbicide'),
                  ('ag3a_65a', 'ag3a_65c', 'Pesticide'))


def fertilizer_products():
    """The numbered products in the NPS agriculture forms."""
    # derivation_inputs can run outside a wave folder. Read the same
    # Tanzania table in both entry points, as tanzania_nps_plots does.
    # A module constant holding this path makes the build fingerprint
    # depend on the checkout. Resolve it here, alongside the lookup.
    directory = str(Path(__file__).resolve().parent)
    labels = get_categorical_mapping(tablename='harmonize_input', idxvars='Code',
                                     dirs=[directory], **{'Preferred Label': 'Preferred Label'})
    return {int(k): str(v).strip() for k, v in labels.items()
            if str(k).strip().isdigit() and pd.notna(v) and str(v).strip() not in ('', '---')}


def payment_lines(sec3a, sec4a, colmap):
    """One line per recorded payment: ``KEYS`` + ``question`` + ``Value_purchased`` + ``used``.

    A recorded 0 is a line (nothing was paid); a blank is not (the question was
    not reached or not answered).  ``used`` is the plot's own answer on that
    input or fertilizer slot; every seed line is a use.
    """
    def lines(raw, column, name, obs, used=True):
        out = pd.DataFrame({
            'i': raw[colmap['hhid']].map(format_id),
            'plot_id': raw[colmap['plot']].map(format_id),
            'input': name, 'input_obs': obs, 'question': column,
            'used': pd.Series(used, index=raw.index, dtype=bool),
            'position': range(len(raw)),
            'Value_purchased': pd.to_numeric(raw[column], errors='coerce').astype('Float64')})
        return out.dropna(subset=['Value_purchased'])

    products = fertilizer_products()
    pieces = []
    for used, paid, name in _PLOT_PAYMENTS:
        if name.startswith('ag3a_'):
            name = (pd.to_numeric(sec3a[name], errors='coerce').astype('Int64')
                    .map(products).astype('string').fillna('Other Fertilizer'))
        pieces.append(lines(sec3a, paid, name, PLOT_LEVEL,
                            _yn_true(sec3a[used]).fillna(False)))
    # ag4a_12 is asked only where some of the seed used was bought.
    crop = pd.to_numeric(sec4a[colmap['crop']], errors='coerce').astype('Int64')
    pieces.append(lines(sec4a, 'ag4a_12', 'Seed',
                        f"reported:{_CROP_MODULES['seasonal']}:" + crop.astype('string')))
    return pd.concat(pieces, ignore_index=True)


def _fingerprint(*values):
    return hashlib.sha256(json.dumps(values, ensure_ascii=True, separators=(',', ':')).encode()).hexdigest()


def _answer_fields(question, colmap):
    if question == 'ag4a_12':
        return [colmap['crop'], 'ag4a_08', 'ag4a_10_1', 'ag4a_10_2', 'ag4a_10c_1', 'ag4a_10c_2', question]
    if question == 'ag3a_51':
        return ['ag3a_47', 'ag3a_48', 'ag3a_49', question]
    if question == 'ag3a_58':
        return ['ag3a_54', 'ag3a_55', 'ag3a_56', question]
    raise ValueError('unreviewed payment question')


def _original_field(field, season):
    """Restore the released question name after the short-rains rename."""
    return re.sub(r'^ag([34])a_', r'ag\1b_', field) if season == SHORT else field


def _answer_digest(t, row, sec3a, sec4a, colmap, season):
    section = sec4a if row.question == 'ag4a_12' else sec3a
    raw = section.iloc[row.position]
    fields = _answer_fields(row.question, colmap)
    values = [None if pd.isna(raw[name]) else float(raw[name]) for name in fields]
    return _fingerprint(t, row.i, row.plot_id, row.input, row.input_obs,
                        _original_field(row.question, season), values)


def derive_payment_thousandfold(lines, t, sec3a, sec4a, colmap, season=LONG):
    """Amounts and correction marks for one season, under the common A names.

    Require the original answer exactly once for every reviewed household
    present. Read both sections, so a seed purchase is checked even if
    that plot is absent from the fertilizer section.
    """
    reviewed = IN_THOUSANDS.get((t, season), ())
    corrected = pd.Series(False, index=lines.index)
    if not reviewed:
        return lines['Value_purchased'], corrected
    households = pd.concat([df[colmap['hhid']] for df in (sec3a, sec4a)], ignore_index=True)
    identifiers = {_fingerprint(t, i): i for i in households.dropna().map(format_id).unique()}
    for household, answer in reviewed:
        if household not in identifiers:
            continue
        same = lines['i'].eq(identifiers[household])
        eligible = lines['question'].isin(['ag3a_51', 'ag3a_58', 'ag4a_12'])
        matches = [row.Index for row in lines[same & eligible].itertuples()
                   if _answer_digest(t, row, sec3a, sec4a, colmap, season) == answer]
        if len(matches) != 1:
            raise ValueError(f'plot_inputs {t}: found {len(matches)} matching answers for a reviewed '
                             f'{season.replace(" ", "-")} payment, expected exactly one')
        # A conflicting copy can leave exactly one matching digest.
        # Compare source slots before the within-season sum.
        record = lines.loc[matches[0]]
        repeat = (same & lines.plot_id.eq(record.plot_id) & lines.question.eq(record.question)
                  & lines.input_obs.eq(record.input_obs))
        if repeat.sum() != 1:
            raise ValueError(f'plot_inputs {t}, {season}: repeated reviewed payment slot')
        corrected.loc[matches[0]] = True
    paid = lines['Value_purchased']
    return paid.mask(corrected, paid * 1000), corrected


def with_payments(table, t, sec3a, sec4a, colmap, season=LONG):
    """``table`` (from ``plot_inputs_for_wave``) with ``Value_purchased`` and ``Derivation``.

    When table is None, build it after checking the source answers. A changed
    gate can remove the last input before the answer check would run.
    Two payments share a row only where the table has already added their
    amounts: the same product named as first and second fertilizer on one plot
    (ruling @ligon 2026-10-23, GH #637).  Those payments are added too.
    """
    lines = payment_lines(sec3a, sec4a, colmap)
    lines['Value_purchased'], corrected = derive_payment_thousandfold(
        lines, t, sec3a, sec4a, colmap, season)
    for wrong, what in ((lines['Value_purchased'].lt(0), 'are negative'),
                        (lines['Value_purchased'].gt(0) & ~lines['used'],
                         'are on an input not marked as used')):
        if wrong.any():
            raise ValueError(f'plot_inputs {t}, {season}: {int(wrong.sum())} payments {what}')
    if table is None:
        table = plot_inputs_for_wave(t, sec3a, sec4a, colmap)
    marked = pd.MultiIndex.from_frame(lines.loc[corrected, KEYS].astype('string'))
    # A 0 says nothing where the input or slot was not used, or has no row.
    lines = lines[lines['used']]
    paid = lines.groupby(KEYS, dropna=False)['Value_purchased'].sum()
    rows = pd.MultiIndex.from_frame(table.index.to_frame(index=False)[KEYS].astype('string'))
    if rows[rows.isin(paid.index)].duplicated().any():
        raise ValueError(f'plot_inputs {t}, {season}: a payment matches more than one row')
    lost = paid.index[~paid.index.isin(rows) & paid.gt(0).to_numpy(dtype=bool)]
    if len(lost):
        raise ValueError(f'plot_inputs {t}, {season}: {len(lost)} payments have no row')
    out = table.copy()
    out['Value_purchased'] = paid.reindex(rows).array
    out['Derivation'] = pd.Series(THOUSANDFOLD, index=out.index, dtype='string').where(rows.isin(marked))
    return out


def _as_long_rains(section):
    """A short-rains section under the names of the long rains (``ag3b_41`` as ``ag3a_41``).

    The two seasons ask the input questions with the same numbers and the same answer
    codes (compared variable by variable in both releases, 2026-12-24).
    """
    return section.rename(columns=lambda c: re.sub(r'^ag([34])b_', r'ag\1a_', c))


def modern_plot_inputs(t, long, short, colmap):
    """``plot_inputs`` of 2019-20 or 2020-21, one season after the other.

    ``long`` is (AG_SEC_3A, AG_SEC_4A) and ``short`` is (AG_SEC_3B, AG_SEC_4B).  Seed rows
    name their own section in ``input_obs``: ``reported:4A:<crop>`` or ``reported:4B:<crop>``,
    as in ``crop_production``.
    """
    seasons = []
    for season, sections in ((LONG, long), (SHORT, [_as_long_rains(x) for x in short])):
        table = with_payments(None, t, *sections, colmap, season)
        table = table.reset_index().assign(season=season)
        if season == SHORT:
            table['input_obs'] = table['input_obs'].str.replace(r'^reported:4A:', 'reported:4B:', regex=True)
        # Later questionnaires have no direct voucher receipt question.
        # A reason for choosing the product is a different answer.
        cat = {'2019-20': '3885', '2020-21': '5639'}[t]
        letter = 'A' if season == LONG else 'B'
        if t == '2020-21':
            letter = letter.lower()
        name = _FILES[t][0]
        table['SourceMember'] = table['input'].eq('Seed').map({
            False: f'{cat}/{name.format("3" + letter)}',
            True: f'{cat}/{name.format("4" + letter)}',
        }).astype('string')
        table['season_year'] = pd.Series(pd.NA, index=table.index, dtype='Int64')
        table['VoucherReceipt'] = pd.Series('unasked', index=table.index, dtype='string')
        for slot in ('VoucherReceipt1', 'VoucherReceipt2'):
            table[slot] = pd.Series(pd.NA, index=table.index, dtype='string')
        seasons.append(table.set_index(INDEX))
    return pd.concat(seasons)


_FILES = {'2019-20': ('AG_SEC_{}.dta', 'sdd_hhid', 'plotnum'),
          '2020-21': ('ag_sec_{}.dta', 'y5_hhid', 'plot_id')}


def inputs_payment_thousandfold(wave):
    """The released lines behind :data:`THOUSANDFOLD`: the payment as recorded beside the kind or
    crop and the amount, at (t, i, plot_id, input, season, input_obs).  Nothing is cached."""
    if wave not in _FILES:
        raise ValueError(f'payment-thousandfold is {sorted(_FILES)}, not {wave!r}')
    name, hhid, plot = _FILES[wave]
    colmap = dict(hhid=hhid, plot=plot, crop='cropid')
    pieces = []
    for season, suffix in ((LONG, 'A'), (SHORT, 'B')):
        reviewed = IN_THOUSANDS.get((wave, season))
        if not reviewed:
            continue
        sections = (f'3{suffix}', f'4{suffix}')
        released = [get_dataframe(str(countries_root() / 'Tanzania' / wave / 'Data' / name.format(
            section if wave == '2019-20' else section.lower())), convert_categoricals=False)
                    for section in sections]
        a, b = released if season == LONG else map(_as_long_rains, released)
        lines = payment_lines(a, b, colmap)
        _, marked = derive_payment_thousandfold(lines, wave, a, b, colmap, season)
        if int(marked.sum()) != len(reviewed):
            raise ValueError(f'plot_inputs {wave}, {season}: missing a reviewed payment in the released inputs')
        for row in lines[marked].itertuples():
            raw = released[1 if row.question == 'ag4a_12' else 0]
            fields = [_original_field(field, season) for field in _answer_fields(row.question, colmap)]
            pieces.append(raw.iloc[[row.position]][[hhid, plot, *fields]].assign(
                t=wave, i=row.i, plot_id=row.plot_id, input=row.input, season=season, input_obs=row.input_obs))
    return pd.concat(pieces).set_index(['t', 'i', 'plot_id', 'input', 'season', 'input_obs'])

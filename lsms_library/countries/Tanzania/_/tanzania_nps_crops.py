"""Tanzania ``crop_production`` with a ``season`` level (GH #2097, stage 2).

The index is ``(t, i, plot_id, j, season, production_obs)``.  Rulings carried
out here (maintainer, 2026-12-22; ledger
``.coder/ledger/sweep-tanzania-nps-crop-20261222.md``):

- D1 / S2-Q1: the season comes from the section, never from label text
  (#2107).  4A and 5A are ``long rains``, 4B and 5B ``short rains``, and the
  12-month tree-crop sections 6A, 6B, 7A and 7B are ``annual``.
- S2-Q2: 2019-20 and 2020-21 gain their 4B and 5B records as short-rains rows
  (:func:`modern_crop_production`).  Their other rows are what
  ``tanzania.crop_production_for_wave`` and ``_hh_crop_sales`` serve, with the
  new level and ``SourceMember``.
- D2-D3: the four original rounds come from the original releases (WB 76,
  1050, 2252, 2862, and the Extended sample 3455), read by
  :func:`build_round_crop_production`.  ``SourceMember`` names the catalogue
  and member of the harvest record, and of an attached sale.
- D4: a ``(household, plot, section, crop code)`` that the release repeats
  keeps every record, each with ``/row:<n>`` (zero-based release order) after
  its ``production_obs``.  A repeated sale record keeps its own row too.
- D5: a sale record attaches to a harvest row only where its crop code has
  exactly one record in the harvest section it asks about (5A -> 4A, 5B -> 4B,
  7A -> 6A, 7B -> 6B) and the sale is not repeated.  Any other sale goes on a
  ``Farm-level`` row (#1457).  Nothing is split, summed or dropped.
- D6 / S2-Q4: end-month codes with no calendar meaning are masked before the
  date parser sees them, and counted: 0 ("harvest not yet complete") in 4A and
  4B of every wave, and in 6A/6B 0 in rounds 1-2 and 99 in rounds 3-4.
- D7: the two round-3 household keys the UPD corrected are served under the
  corrected key, keyed :data:`HHID_CORRECTION`.
- D9: values as recorded.  A "did not harvest" answer (4A/4B) makes the
  quantity 0 kg, as in the modern waves (#637).  The original 6A/6B forms ask
  no such question; their recorded 0 kg is served as 0.
- D14: a record with no crop code is counted and dropped.
- S2-Q6: a household outside the round's UPD cover is withheld and counted,
  as in ``plot_features``.
- S2-Q7 (ruled (a), 2026-12-22): round 1's short-rains sale kilograms.  On
  the 76 records :func:`r1_short_rains_hundredfold` names, ``Quantity_sold``
  is the recorded kilograms divided by 100
  (:func:`derive_r1_short_sale_kg_hundredfold`, key :data:`R1_SHORT_SALE`).
  This reverses #2201's "never divide by 100" note.  The build stops unless
  the rule names exactly those 76 (61 on a plot row, 15 on Farm-level rows).
  The 11 served sales the rule does not reach (9 above their harvest, 2 with
  no positive short-rains harvest of the crop) are served as recorded and
  named in the build report.
- ``season_year`` (GH #2284, ruling 2026-12-23): on short-rains rows (4B and
  5B) of rounds 1-4, the year the household recorded, as in ``plot_features``;
  NA on every other row (``tanzania_nps_plots.season_years``).

Not served (D12, S2-Q5): planting year, production-period years (#2119),
area harvested and planted share (#2117), value of harvest, losses, storage.
"""
from collections import Counter
from numbers import Real
from typing import NamedTuple
import warnings

import pandas as pd

from lsms_library.derivations import MULTI_SEP, union_keys
from lsms_library.countries.Tanzania._.tanzania_nps_plots import (
    COVER, LONG, SHORT, SOURCES, _ambiguous, _cover_keys, _missing, _plot_text, _read,
    _text_key, add_season_year, derive_corrected_y3_hhid, read_season_years, script_path,
    year_manifest)

ANNUAL = 'annual'
FARM_LEVEL = 'Farm-level'
UNIT = 'kg'
INDEX = ('t', 'i', 'plot_id', 'j', 'season', 'production_obs')
COLUMNS = ('Quantity', 'u', 'Quantity_sold', 'Value_sold', 'harvest_month', 'intercropped',
           'perennial', 'Derivation', 'Unit_sold', 'SourceMember', 'season_year')
_DTYPES = dict(Quantity='Float64', u='string', Quantity_sold='Float64', Value_sold='Float64',
               harvest_month='Int64', intercropped='boolean', perennial='boolean',
               Derivation='string', Unit_sold='string', SourceMember='string',
               season_year='Int64')
#: The #1457 attachment (``_hh_crop_sales``), widened to the original
#: releases and the short rains: a sale served on its crop's one harvest record.
HH_CROP_SALE = 'Tanzania::crop_production::hh-crop-sale-single-row'
#: A round-3 row served under the UPD's corrected household key (D7).
HHID_CORRECTION = 'Tanzania::crop_production::y3-hhid-upd-correction'
#: Round 1's short-rains sold kilograms divided by 100 (S2-Q7 (a)).
R1_SHORT_SALE = 'Tanzania::crop_production::r1-short-sale-kg-hundredfold'
#: The record set the S2-Q7 rule names in the pinned round-1 release: all,
#: on a plot row, on a Farm-level row.  A different count stops the build.
R1_SHORT_SALE_NAMED = (76, 61, 15)

#: Section -> season (D1, S2-Q1).  A sale section takes the season of the
#: harvest section it asks about.
SEASON = {'4A': LONG, '4B': SHORT, '6A': ANNUAL, '6B': ANNUAL,
          '5A': LONG, '5B': SHORT, '7A': ANNUAL, '7B': ANNUAL}
HARVEST_OF = {'5A': '4A', '5B': '4B', '7A': '6A', '7B': '6B'}
HARVEST_SECTIONS = ('4A', '4B', '6A', '6B')
SALE_SECTIONS = ('5A', '5B', '7A', '7B')


class Harvest(NamedTuple):
    qty: str
    month: str
    intercrop: str
    harvested: str = None  # "did you harvest?" (2 = no); 6A/6B of rounds 1-4 ask none
    month_codes: tuple = (0,)  # end-month codes masked before parsing (D6, S2-Q4)
    value: str = None  # estimated value of the harvest: a rule operand only (S2-Q7)


class Sale(NamedTuple):
    qty: str
    value: str
    sold: str = None  # "did you sell?": a rule operand only (S2-Q7)
    buyers: tuple = ()  # buyer kilograms: counted for #2201, not served


def _round_columns(rnd):
    """Section -> Harvest/Sale column names for original round ``rnd`` (1-4)."""
    out = {}
    for x in ('a', 'b'):
        X = x.upper()
        if rnd == 1:
            out['4' + X] = Harvest(f's4{x}q15', f's4{x}q11_2', f's4{x}q6', f's4{x}q1',
                                   value=f's4{x}q16')
            out['6' + X] = Harvest(f's6{x}q8', f's6{x}q7_mthend', f's6{x}q5', month_codes=(0,))
            out['5' + X] = Sale(f's5{x}q2', f's5{x}q3', f's5{x}q1', (f's5{x}q5', f's5{x}q7'))
            out['7' + X] = Sale(f's7{x}q3', f's7{x}q4')
        elif rnd == 2:
            out['4' + X] = Harvest(f'ag4{x}_15', f'ag4{x}_11_2', f'ag4{x}_04', f'ag4{x}_06')
            out['6' + X] = Harvest(f'ag6{x}_08', f'ag6{x}_07_4', f'ag6{x}_05', month_codes=(0,))
            out['5' + X] = Sale(f'ag5{x}_02', f'ag5{x}_03')
            out['7' + X] = Sale(f'ag7{x}_03', f'ag7{x}_04')
        else:
            out['4' + X] = Harvest(f'ag4{x}_28', f'ag4{x}_24_2', f'ag4{x}_04', f'ag4{x}_19')
            out['6' + X] = Harvest(f'ag6{x}_09', f'ag6{x}_07_4', f'ag6{x}_05', month_codes=(99,))
            out['5' + X] = Sale(f'ag5{x}_02', f'ag5{x}_03')
            out['7' + X] = Sale(f'ag7{x}_03', f'ag7{x}_04')
    return out


class Member(NamedTuple):
    path: str  # relative to the folder's Data/
    md5: str

    @property
    def name(self):
        return self.path.rsplit('/', 1)[-1]


_EXT = 'TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11'
# Members and checksums: examples/tanzania_nps/members.tsv (PR #2127).
_MEMBERS = {
    (1, 76): ('NPS-R1/SEC_{}.dta', {
        '4A': 'f1066d07c6b37870888093e5e3bbe263', '4B': 'e5a816d1f5d289924bb42eccdcf4bdc2',
        '6A': '557e57763af62d5fbdd277b2fb2419fe', '6B': '573d45523b92cb0a35f2fe0760634dd3',
        '5A': '3574668460b7cec2a056cccde80ae272', '5B': '9fbc65d65086c52021379f29bfeb53a7',
        '7A': '41e0d4bda53bc1e0d9965541a9a13303', '7B': '9d27c3135a181983a06f438fe9ff6516'}),
    (2, 1050): ('NPS-R2/AG_SEC{}.dta', {
        '4A': 'e9e517a8bdba0047ef3ca283919a3c30', '4B': '5b5165f1e55706892dfd81ee02f6a8f4',
        '6A': '9d4adb5a78b57a5492094d5e94c68173', '6B': '734f99a90ef8020c19e685cb0c6bd478',
        '5A': 'bc4317c918de402ed33107c02aa8d163', '5B': '60bd571a9cd976c6c766ed0430a47354',
        '7A': '48cf1d21645904e9bcf956b72ede5a98', '7B': '2234444b5feb532882dd3085d10b9c62'}),
    (3, 2252): ('NPS-R3/AG_SEC_{}.dta', {
        '4A': 'ec81031d54266147142f165d4662c580', '4B': 'cf3967c50e73320f69a9908ef7dbea15',
        '6A': '8c93a47dad286140bcd2c25b006f915b', '6B': '5a4c3a762df9da5818e77e08609b28af',
        '5A': '1fce9e8718ad9f9e5250f15bd766242a', '5B': '768f67f99da00fc92986fbbcae702b05',
        '7A': 'd53ff048f206b50cfc0ae72f12c72a1d', '7B': '09724d2dea8abf2218335cb32305c22a'}),
    (4, 2862): ('NPS-R4/ag_sec_{}.dta', {
        '4A': 'e4cbf21d32adf84862c3c322b8e6ee71', '4B': '91e53c8b9ac402990a3d1f724c5ba16f',
        '6A': '5a9d8dab6053a6b9d6d0ac5a17ae0ee7', '6B': '21666d7cd21cdaf4dc9cd694cbb25cd1',
        '5A': 'bf496e032ef16b7a0f2ce1c03f6cc827', '5B': 'a6a020264b00cf63059f50099edae44f',
        '7A': 'be98bbf4e4be221eefcfdae806e766ff', '7B': '825f7d951356cb747683b506ffced5d5'}),
    (4, 3455): (f'{_EXT}/ag_sec_{{}}.DTA', {
        '4A': '679d7547739c1087bb97d34402afb015', '4B': '98fbc8ac453a47edb22613310db5287c',
        '6A': '7c113f5b9645ae144f922505b2ef5892', '6B': 'd16976905d846c8741ee9cc0f64cf80c',
        '5A': 'b6b228b9a8785ef542f130bd3d76cced', '5B': '55b4009c0ccc17fcfa251bf47728a426',
        '7A': '5aa098ba5049299ce9b5a4c9fd429859', '7B': 'e2f0b9ca874c8bbebf70b0e797c2f269'}),
}
SECTIONS = HARVEST_SECTIONS + SALE_SECTIONS


def members(source):
    """Section -> :class:`Member` of one original-release source (a stage-1 ``RoundSource``)."""
    pattern, md5 = _MEMBERS[(source.round, source.catalog)]
    lower = source.round == 4
    return {s: Member(pattern.format(s.lower() if lower else s), md5[s]) for s in SECTIONS}


# --- codes ---------------------------------------------------------------------

def crop_labels(*, config_dir=None):
    """Read preferred crop labels from this module's directory or a supplied config.

    Blank labels are NA, as in ``tanzania._crop_labels``.
    """
    from pathlib import Path
    from lsms_library.local_tools import get_categorical_mapping

    if config_dir is None:
        config_dir = Path(__file__).parent
    raw = get_categorical_mapping(tablename='harmonize_crop', idxvars='Code',
                                  dirs=[str(config_dir)],
                                  **{'Preferred Label': 'Preferred Label'})
    return {int(k): (pd.NA if pd.isna(v) or str(v).strip() in ('', '---') else str(v).strip())
            for k, v in raw.items()}


def _num(series):
    return pd.to_numeric(series, errors='coerce')


def _crop_code(series):
    """The crop code as Int64; a fractional code fails the cast, loudly, and so
    does a recorded code that is not a number."""
    codes = _num(series)
    text = series.astype('string').str.strip()
    bad = codes.isna() & series.notna() & text.ne('').fillna(False)
    if bad.any():
        raise ValueError(f'crop code not a number: {sorted(set(series[bad]))[:5]}')
    return codes.astype('Int64')


def _is_sale(frame):
    """A sale is a record with a positive sold quantity or a positive value (#1457)."""
    return (frame['Quantity_sold'].astype('float64').gt(0)
            | frame['Value_sold'].astype('float64').gt(0))


# --- keys ----------------------------------------------------------------------

def key_records(frame, source, cover_keys, ambiguous=frozenset(), plot=True):
    """Key an original-release member's records, in release order.

    Returns ``(rows, report)``: ``rows`` keeps the kept records' native columns
    and adds ``i``, ``plot_id`` (harvest members), ``_code`` and ``_corrected``.
    A record with no crop code is counted and dropped (D14), as are one with no
    plot key (a household line), a malformed key, a household outside the
    round's UPD cover (S2-Q6) and one the committed ID map would merge with
    another.  Round-3 keys are corrected first (D7).
    """
    report = Counter(rows=len(frame))
    codes = _crop_code(frame['zaocode'])
    plots = frame[source.plot_key] if plot else [None] * len(frame)
    keep, hh, pl, corrected = [], [], [], []
    for pos, (h, p, c) in enumerate(zip(frame[source.household_key], plots, codes)):
        if pd.isna(c):
            report['no_crop_code'] += 1
            continue
        if plot and _missing(p):
            report['no_plot_key'] += 1
            continue
        h_text = h if _text_key(h) else None
        p_text = _plot_text(p) if plot else ''
        if h_text is None or p_text is None:
            report['malformed_key'] += 1
            continue
        fixed = derive_corrected_y3_hhid(h_text) if source.round == 3 else h_text
        if fixed not in cover_keys:
            report['not_in_cover'] += 1
            continue
        if fixed in ambiguous:
            report['ambiguous_household'] += 1
            continue
        if fixed != h_text:
            report['corrected_y3_key'] += 1
        hh.append(fixed)
        pl.append(p_text)
        keep.append(pos)
        corrected.append(fixed != h_text)
    rows = frame.iloc[keep].copy()
    rows['i'] = hh
    if plot:
        rows['plot_id'] = pl
    rows['_code'] = pd.array(codes.iloc[keep], dtype='Int64')
    rows['_corrected'] = corrected
    report['kept'] = len(rows)
    return rows.reset_index(drop=True), dict(report)


def key_modern(frame, hhid, crop, plot=None):
    """Key a modern member: ``format_id`` keys, as ``crop_production_for_wave``.
    A record with no crop code is counted and dropped."""
    from lsms_library.local_tools import format_id

    codes = _crop_code(frame[crop])
    keep = codes.notna().to_numpy()
    rows = frame[keep].copy()
    rows['i'] = rows[hhid].apply(format_id).to_numpy()
    if plot is not None:
        rows['plot_id'] = rows[plot].apply(format_id).to_numpy()
    rows['_code'] = pd.array(codes[keep], dtype='Int64')
    rows['_corrected'] = False
    report = {'rows': len(frame), 'no_crop_code': int((~keep).sum()), 'kept': len(rows)}
    return rows.reset_index(drop=True), report


# --- one section ---------------------------------------------------------------

def harvest_rows(rows, section, cols, t, member):
    """One harvest section's keyed records -> rows, and the section's counts.

    ``Quantity`` is the recorded kilograms, 0 where the record answers "did
    not harvest" (2); ``u`` is ``kg`` wherever there is a quantity.  The end
    month's codes in ``cols.month_codes`` are masked before parsing (D6,
    S2-Q4), so they reach no date report.  The month is parsed by
    ``tanzania._months_to_int``, the one Tanzania crop-month call the GH #1045
    scope test admits; it takes no folder, so a round's date report names its
    logical wave as its folder.
    """
    from lsms_library.countries.Tanzania._.tanzania import _months_to_int

    qty = _num(rows[cols.qty]).astype('Float64')
    report = {}
    if cols.harvested is not None:
        no = _num(rows[cols.harvested]).eq(2).fillna(False).to_numpy(dtype=bool)
        report['did_not_harvest'] = int(no.sum())
        report['did_not_harvest_kg_recorded'] = int((no & qty.notna().to_numpy(dtype=bool)).sum())
        qty = qty.mask(no, 0.0)
    month = _num(rows[cols.month]).astype('Int64')
    masked = month.isin(cols.month_codes).fillna(False).to_numpy(dtype=bool)
    report['month_masked'] = {str(c): int((month == c).fillna(False).sum()) for c in cols.month_codes}
    report['month_masked_with_kg'] = int((masked & qty.gt(0).fillna(False).to_numpy(dtype=bool)).sum())
    month = month.mask(masked)
    parsed = pd.array(_months_to_int(month, wave=t, module=section, column=cols.month),
                      dtype='Int64')
    out = pd.DataFrame({
        'i': rows['i'].to_numpy(), 'plot_id': rows['plot_id'].to_numpy(),
        '_code': pd.array(rows['_code'], dtype='Int64'), '_section': section,
        '_corrected': rows['_corrected'].to_numpy(dtype=bool),
        'Quantity': qty.to_numpy(),
        'harvest_month': parsed,
        'intercropped': _num(rows[cols.intercrop]).map({1: True, 2: False}).astype('boolean').to_numpy(),
        'perennial': section.startswith('6'),
        'SourceMember': member,
    })
    out['Quantity'] = out['Quantity'].astype('Float64')
    out['u'] = pd.Series(UNIT, index=out.index, dtype='string').where(out['Quantity'].notna())
    report['served'] = len(out)
    report['kg_positive'] = int(out['Quantity'].gt(0).fillna(False).sum())
    return out, report


def sale_records(rows, section, cols, member):
    """One sale section's keyed records, one row each, in release order."""
    out = pd.DataFrame({
        'i': rows['i'].to_numpy(), '_code': pd.array(rows['_code'], dtype='Int64'),
        '_sale_section': section, '_corrected': rows['_corrected'].to_numpy(dtype=bool),
        'Quantity_sold': _num(rows[cols.qty]).astype('Float64').to_numpy(),
        'Value_sold': _num(rows[cols.value]).astype('Float64').to_numpy(),
        '_sale_member': member,
    })
    out['Quantity_sold'] = out['Quantity_sold'].astype('Float64')
    out['Value_sold'] = out['Value_sold'].astype('Float64')
    out['_named'] = False
    return out


def _token(section, code):
    return 'reported:' + section + ':' + code.astype('string')


def _suffix(token, keys):
    """Suffix EVERY occurrence of a repeated key with ``/row:<n>`` (D4)."""
    n = token.groupby(keys).transform('size')
    nth = token.groupby(keys).cumcount().astype('string')
    return token.where(n.eq(1), token + '/row:' + nth).astype('string')


def sale_attachment(harvest, sales):
    """D5: which sale records attach to a harvest record.

    ``harvest`` holds ``i``, ``_section`` and ``_code`` per harvest record;
    ``sales`` holds ``i``, ``_sale_section``, ``_section`` (the harvest section
    it asks about) and ``_code`` per sale record.  A record attaches where its
    code has exactly one record in that harvest section and the household
    records the code once in the sale section.  Returns ``(records, attach)``:
    the harvest records of each sale's code, and the boolean array.
    """
    records = harvest.groupby(['i', '_section', '_code']).size().rename('_records')
    n = sales[['i', '_section', '_code']].join(records, on=['i', '_section', '_code'])['_records']
    n = n.fillna(0).astype(int)
    repeats = sales['_code'].groupby([sales['i'], sales['_sale_section'], sales['_code']]).transform('size')
    return n, (n.eq(1) & repeats.eq(1)).to_numpy(dtype=bool)


def assemble(t, harvest, sales, labels):
    """Harvest rows and sale records of one wave -> served rows and counts.

    ``harvest``: frames from :func:`harvest_rows`; ``sales``: frames from
    :func:`sale_records`, already through the S2-Q7 switch.  Applies D4 and D5.
    """
    h = pd.concat(harvest, ignore_index=True)
    h['production_obs'] = _suffix(_token(h['_section'], h['_code']),
                                  [h['i'], h['plot_id'], h['_section'], h['_code']])
    s = pd.concat(sales, ignore_index=True)
    s['_section'] = s['_sale_section'].map(HARVEST_OF)
    s['_records'], attach = sale_attachment(h, s)
    is_sale = _is_sale(s).fillna(False).to_numpy(dtype=bool)

    attached = s.loc[attach, ['i', '_section', '_code', 'Quantity_sold', 'Value_sold',
                              '_sale_member', '_corrected', '_named']].rename(
        columns={'_corrected': '_sale_corrected'})
    attached['_keyed'] = is_sale[attach]
    h = h.merge(attached, on=['i', '_section', '_code'], how='left', validate='many_to_one')
    h['_keyed'] = h['_keyed'].astype('boolean').fillna(False).to_numpy(dtype=bool)
    h['_named'] = h['_named'].astype('boolean').fillna(False).to_numpy(dtype=bool)
    h['_corrected'] = h['_corrected'] | h['_sale_corrected'].astype('boolean').fillna(False).to_numpy(dtype=bool)
    served = (h['Quantity_sold'].notna() | h['Value_sold'].notna()).to_numpy(dtype=bool)
    h['SourceMember'] = h['SourceMember'].astype('string')
    h.loc[served, 'SourceMember'] = (h.loc[served, 'SourceMember'] + MULTI_SEP
                                     + h.loc[served, '_sale_member'].astype('string'))
    h['Derivation'] = pd.Series(pd.NA, index=h.index, dtype='string')
    h.loc[h['_keyed'].to_numpy(dtype=bool), 'Derivation'] = HH_CROP_SALE

    farm = s[~attach & is_sale].copy()
    farm['production_obs'] = _suffix(_token(farm['_sale_section'], farm['_code']),
                                     [farm['i'], farm['_sale_section'], farm['_code']])
    farm['plot_id'] = FARM_LEVEL
    farm['Quantity'] = pd.Series(pd.NA, index=farm.index, dtype='Float64')
    farm['u'] = pd.Series(pd.NA, index=farm.index, dtype='string')
    farm['harvest_month'] = pd.Series(pd.NA, index=farm.index, dtype='Int64')
    farm['intercropped'] = pd.Series(pd.NA, index=farm.index, dtype='boolean')
    farm['perennial'] = farm['_sale_section'].str.startswith('7')
    farm['SourceMember'] = farm['_sale_member'].astype('string')
    farm['Derivation'] = pd.Series(pd.NA, index=farm.index, dtype='string')
    farm['_section'] = farm['_sale_section']

    cols = ['i', 'plot_id', '_code', '_section', 'production_obs', '_corrected', '_named'] + [
        c for c in COLUMNS if c not in ('Unit_sold', 'season_year')]
    out = pd.concat([h[cols], farm[cols]], ignore_index=True)
    fixed = out['_corrected'].astype(bool).to_numpy()
    out.loc[fixed, 'Derivation'] = pd.array(
        [union_keys((d, HHID_CORRECTION)) for d in out.loc[fixed, 'Derivation']], dtype='string')
    named = out['_named'].astype(bool).to_numpy()
    out.loc[named, 'Derivation'] = pd.array(
        [union_keys((d, R1_SHORT_SALE)) for d in out.loc[named, 'Derivation']], dtype='string')
    out['Unit_sold'] = pd.Series(pd.NA, index=out.index, dtype='string').mask(
        out['Quantity_sold'].astype('float64').gt(0).to_numpy(dtype=bool), UNIT)
    code = out['_code'].astype('Int64')
    label = code.map(labels).astype('string')
    out['j'] = label.where(label.notna(), 'crop_' + code.astype('string'))
    out['season'] = out['_section'].map(SEASON)
    out['t'] = t
    out['season_year'] = pd.NA  # add_season_year fills the original rounds
    on_plot = (out['plot_id'] != FARM_LEVEL).to_numpy(dtype=bool)
    report = {
        'rows': len(out), 'harvest_rows': len(h), 'farm_level_rows': len(farm),
        'repeated_harvest_rows': int(h['production_obs'].str.contains('/row:').sum()),
        'repeated_sale_rows': int(farm['production_obs'].str.contains('/row:').sum()),
        'sales': int(is_sale.sum()), 'sales_attached': int((attach & is_sale).sum()),
        'sales_farm_level': len(farm),
        'records_attached_without_sale': int((attach & ~is_sale).sum()),
        'records_unattached_without_sale': int((~attach & ~is_sale).sum()),
        'sales_without_harvest_record': int((s['_records'].eq(0).to_numpy() & is_sale).sum()),
        'rows_under_corrected_key': int(fixed.sum()),
        's2q7_named_on_plot_rows': int((named & on_plot).sum()),
        's2q7_named_farm_level': int((named & ~on_plot).sum()),
        'by_section': {k: int(v) for k, v in out['_section'].value_counts().sort_index().items()},
    }
    # Conservation: each sale record is on exactly one row, unchanged.
    on_row = out[_is_sale(out).fillna(False).to_numpy(dtype=bool)]

    def same(a, b):
        return abs(float(a) - float(b)) <= 1e-9 * max(1.0, abs(float(b)))

    if (len(on_row) != int(is_sale.sum())
            or not same(on_row['Value_sold'].sum(), s.loc[is_sale, 'Value_sold'].sum())
            or not same(on_row['Quantity_sold'].sum(), s.loc[is_sale, 'Quantity_sold'].sum())):
        raise ValueError(f'crop_production {t}: a sale moved or doubled')
    out = out.set_index(list(INDEX))
    if not out.index.is_unique:
        raise ValueError(f'crop_production {t}: a native coordinate repeats')
    return out.loc[:, list(COLUMNS)].astype(_DTYPES), report


# --- S2-Q7 (a): round 1's short-rains sale kilograms ------------------------------

def r1_short_rains_hundredfold(sales, harvest, cols_4b, cols_5b):
    """The round-1 5B sale records the S2-Q7 record rule names, and #2201's counts.

    ``sales``: the keyed 5B records (native columns kept); ``harvest``: the
    keyed 4B records.  A sale (answered Yes, positive kg and value) is named
    when its kilograms exceed the household's harvest of the crop in the short
    rains, its kilograms / 100 do not, and its price at kilograms / 100 lies
    within 0.5-2 times the household's own harvest value per kilogram.  The
    harvest is the sum over the household's 4B records of the crop answered
    "harvested" with positive kilograms (``s4bq15``; value ``s4bq16``).
    Returns ``(named, report)``, ``named`` a boolean array over ``sales``.
    """
    did = _num(harvest[cols_4b.harvested]).eq(1).fillna(False)
    kg = _num(harvest[cols_4b.qty])
    ok = (did & kg.gt(0).fillna(False)).to_numpy(dtype=bool)
    h = pd.DataFrame({'i': harvest['i'], '_code': harvest['_code'],
                      'hq': kg, 'hval': _num(harvest[cols_4b.value])})[ok]
    h = h.groupby(['i', '_code']).agg(hq=('hq', 'sum'), hval=('hval', 'sum'))
    import numpy as np

    def floats(series):
        return pd.to_numeric(series, errors='coerce').astype('float64').to_numpy()

    q, v = floats(sales[cols_5b.qty]), floats(sales[cols_5b.value])
    with np.errstate(all='ignore'):
        sold = (floats(sales[cols_5b.sold]) == 1) & (q > 0) & (v > 0)
        joined = pd.DataFrame({'i': sales['i'], '_code': sales['_code']}).join(h, on=['i', '_code'])
        hq, hval = floats(joined['hq']), floats(joined['hval'])
        matched = sold & ~np.isnan(hq)
        ratio = (v / (q / 100)) / (hval / hq)
        above = matched & (q > hq)
        named = above & (q / 100 <= hq) & (ratio >= 0.5) & (ratio <= 2)
        buyers = sum(np.nan_to_num(floats(sales[b])) for b in cols_5b.buyers)
        hundred = sold & (np.abs(buyers / q / 100 - 1) < 0.01)
    report = {'sales': int(sold.sum()), 'with_harvest': int(matched.sum()),
              'above_harvest': int(above.sum()), 'named': int(named.sum()),
              'buyer_kg_hundred_times_total': int(hundred.sum())}
    # The sales the rule does not reach (S2-Q7 (a)): served as recorded, named.
    for name, mask in (('above_harvest_not_named', above & ~named),
                       ('without_harvest', sold & ~matched)):
        report[name] = int(mask.sum())
        report[name + '_records'] = [
            {'i': str(i), 'crop': int(c), 'kg': float(k), 'value': float(x),
             'harvest_kg': None if np.isnan(y) else float(y)}
            for i, c, k, x, y in zip(sales['i'][mask], sales['_code'][mask], q[mask], v[mask], hq[mask])]
    return named, report


def derive_r1_short_sale_kg_hundredfold(quantity_sold, named):
    """``Quantity_sold`` of round 1's short-rains (5B) sale records: the
    recorded kilograms, divided by 100 on the records ``named`` marks
    (:func:`r1_short_rains_hundredfold`; ruling S2-Q7 (a), 2026-12-22).  Rows
    so served carry :data:`R1_SHORT_SALE`.  Every other record is as recorded.
    """
    named = pd.array(named, dtype='boolean').fillna(False).to_numpy(dtype=bool)
    out = pd.array(quantity_sold, dtype='Float64')
    out[named] = out[named] / 100
    return out


# --- the original releases: 2008-15/_/crop_production.py ------------------------

class CropProductionBridgeWarning(UserWarning):
    """Records of an original-release crop member were withheld."""


def _round_columns_needed(source, section, cols):
    keys = (source.household_key,) + ((source.plot_key,) if section in HARVEST_SECTIONS else ())
    fields = tuple(f for f in cols if isinstance(f, str)) + tuple(
        b for f in cols if isinstance(f, tuple) for b in f if isinstance(b, str))
    return keys + ('zaocode',) + fields


def key_round(source, frames, cover_keys, ambiguous=frozenset()):
    """Key every section of one original-release round (and sample).

    ``frames`` maps a section (4A ... 7B) to its member's records as read.
    Returns ``(keyed, report)``, both by section.
    """
    cols = _round_columns(source.round)
    keyed, report = {}, {}
    for section in SECTIONS:
        raw = frames[section]
        keyed[section], report[section] = key_records(raw, source, cover_keys, ambiguous,
                                                      plot=section in HARVEST_SECTIONS)
        # D14: an uncoded record that answers a field this table reads.
        uncoded = _crop_code(raw['zaocode']).isna().to_numpy(dtype=bool)
        fields = [f for f in cols[section] if isinstance(f, str)]
        answered = raw[fields].notna().any(axis=1).to_numpy(dtype=bool)
        kg = _num(raw[cols[section].qty]).notna().to_numpy(dtype=bool)
        report[section]['no_crop_code_answered'] = int((uncoded & answered).sum())
        report[section]['no_crop_code_with_kg'] = int((uncoded & kg).sum())
    return keyed, report


def round_crop_production(source, frames, cover_keys, labels, ambiguous=frozenset()):
    """Every row of one original-release round (and sample) and its counts.

    ``frames`` maps a section (4A ... 7B) to its member's records as read.
    """
    cols = _round_columns(source.round)
    member = members(source)
    keyed, sections = key_round(source, frames, cover_keys, ambiguous)
    report = {'sections': sections}
    harvest = []
    for section in HARVEST_SECTIONS:
        rows, rep = harvest_rows(keyed[section], section, cols[section], source.wave,
                                 f'{source.catalog}/{member[section].name}')
        report['sections'][section].update(rep)
        harvest.append(rows)
    sales = []
    for section in SALE_SECTIONS:
        records = sale_records(keyed[section], section, cols[section],
                               f'{source.catalog}/{member[section].name}')
        if source.round == 1 and section == '5B':
            named, rep = r1_short_rains_hundredfold(keyed['5B'], keyed['4B'], cols['4B'], cols['5B'])
            records['_named'] = named
            records['Quantity_sold'] = derive_r1_short_sale_kg_hundredfold(
                records['Quantity_sold'], named)
            report['s2q7'] = rep
        sales.append(records)
    out, rep = assemble(source.wave, harvest, sales, labels)
    report.update(rep)
    if source.round == 1:
        # S2-Q7 (a), as Uganda's #829 guard: the rule must still name the 76
        # records of the pinned release (61 on a plot row, 15 on Farm-level
        # rows), so a re-release at the right scale stops the build.
        got = (report['s2q7']['named'], report['s2q7_named_on_plot_rows'],
               report['s2q7_named_farm_level'])
        if got != R1_SHORT_SALE_NAMED:
            raise ValueError(f'crop_production 2008-09: the S2-Q7 rule names {got}, '
                             f'not {R1_SHORT_SALE_NAMED}; the /100 correction no longer fits')
    return out, report


def build_round_crop_production(data_members, cover_member, year_answer_members):
    """Read and build every original-release round, R1-R4 with Extended.

    ``data_members`` are the members as the wave script names them, relative
    to ``2008-15/Data/``; they must equal the sealed manifest before any IO,
    as ``year_answer_members`` must equal ``year_manifest()``.
    Returns raw household keys; the framework walks them once.
    """
    from lsms_library.country import Country

    expected = tuple(script_path(s, m) for s in SOURCES for m in members(s).values())
    if (tuple(data_members) != expected or cover_member != COVER.path
            or tuple(year_answer_members) != year_manifest()):
        raise ValueError('Tanzania/crop_production: script sources do not match the sealed manifest')
    country = Country('Tanzania', preload_panel_ids=False)
    cover = country['2008-09'].sources.read(f'Data/{COVER.path}', columns=('round', 'r_hhid'),
                                            checksum=COVER.md5)
    updated_ids = country.updated_ids
    if updated_ids is None:
        raise RuntimeError('Tanzania/crop_production: missing committed household ID map')
    labels = crop_labels()
    pieces, reports = [], {}
    for source in SOURCES:
        frames, cover_keys, ambiguous = _round_frames(source, country, cover, updated_ids)
        frame, report = round_crop_production(source, frames, cover_keys, labels, ambiguous)
        frame, report['season_year'] = add_season_year(frame, read_season_years(source, country))
        withheld = {s: {r: n for r, n in v.items()
                        if r in ('malformed_key', 'not_in_cover', 'ambiguous_household') and n}
                    for s, v in report['sections'].items()}
        withheld = {s: v for s, v in withheld.items() if v}
        if withheld:
            warnings.warn(f'{source.wave} (WB {source.catalog}): crop records withheld {withheld}',
                          CropProductionBridgeWarning, stacklevel=2)
        reports[f'{source.wave}/{source.catalog}'] = report
        pieces.append(frame)
    out = pd.concat(pieces)
    if not out.index.is_unique:
        raise ValueError('Tanzania/crop_production: duplicate keys across samples')
    out.attrs['crop_production_report'] = reports
    return out


def _round_frames(source, country, cover, updated_ids):
    """Read one source's eight members; the cover keys and ambiguous households."""
    from lsms_library.country import Wave

    wave = (country[source.wave] if source.folder == '2008-15'
            else Wave(source.wave, source.folder, country))
    cover_keys = _cover_keys(cover, source.round)
    ambiguous = _ambiguous(cover_keys, updated_ids.get(source.wave, {}))
    cols = _round_columns(source.round)
    frames = {s: _read(wave, m, _round_columns_needed(source, s, cols[s]))
              for s, m in members(source).items()}
    return frames, cover_keys, ambiguous


def _original_sources(wave):
    from lsms_library.country import Country

    sources = [s for s in SOURCES if s.wave == wave]
    if not sources:
        raise ValueError(f'no original-release crop source for {wave!r}')
    country = Country('Tanzania', preload_panel_ids=False)
    cover = country['2008-09'].sources.read(f'Data/{COVER.path}', columns=('round', 'r_hhid'),
                                            checksum=COVER.md5)
    return sources, country, cover, country.updated_ids or {}


def _attached_sales(t, harvest, sales):
    """The sale records :func:`sale_attachment` serves on a harvest row, at
    ``(t, i, production_obs)`` with ``production_obs`` the harvest row's token.

    ``harvest``: ``{section: keyed records}``; ``sales``: ``{sale section:
    (keyed records, raw columns, Sale, member)}``.
    """
    h = pd.concat([pd.DataFrame({'i': rows['i'], '_section': sec, '_code': rows['_code']})
                   for sec, rows in harvest.items()], ignore_index=True)
    pieces = []
    for sec, (rows, raw, cols, member) in sales.items():
        frame = rows[list(raw)].copy()
        frame['i'] = rows['i']
        frame['t'] = t
        frame['section'] = sec
        frame['member'] = member
        frame['_sale_section'] = sec
        frame['_section'] = HARVEST_OF[sec]
        frame['_code'] = rows['_code']
        frame['Quantity_sold'] = _num(rows[cols.qty]).astype('Float64')
        frame['Value_sold'] = _num(rows[cols.value]).astype('Float64')
        _, attach = sale_attachment(h, frame)
        keep = attach & _is_sale(frame).fillna(False).to_numpy(dtype=bool)
        frame = frame[keep]
        frame['production_obs'] = _token(frame['_section'], frame['_code']).astype('string')
        pieces.append(frame.drop(columns=['_sale_section', '_section', '_code',
                                          'Quantity_sold', 'Value_sold']))
    return pd.concat(pieces, ignore_index=True).set_index(['t', 'i', 'production_obs'])


_MODERN = {'2019-20': ('sdd_hhid', 'plotnum', 'AG_SEC_{}.dta', str.upper, 3885),
           '2020-21': ('y5_hhid', 'plot_id', 'ag_sec_{}.dta', str.lower, 5639)}


def inputs_hh_crop_sale_single_row(wave):
    """The raw sale records behind one wave's keyed rows, at ``(t, i,
    production_obs)`` keyed to join the served harvest row.  2019-20 and
    2020-21 long rains and tree crops as ``_hh_crop_sales`` reads them, plus
    the short rains (5B); the original releases from their own members, under
    their own variable names.  Re-reads the sources; nothing is cached."""
    if wave in _MODERN:
        from lsms_library.local_tools import get_dataframe
        from lsms_library.paths import countries_root
        from pathlib import Path
        from lsms_library.countries.Tanzania._ import _hh_crop_sales

        hhid, plot, name, case, _catalog = _MODERN[wave]
        data = Path(countries_root()) / 'Tanzania' / wave / 'Data'
        s4b = get_dataframe(str(data / name.format(case('4B'))), convert_categoricals=False)
        s5b = get_dataframe(str(data / name.format(case('5B'))), convert_categoricals=False)
        h4b, _ = key_modern(s4b, hhid, 'cropid', plot)
        r5b, _ = key_modern(s5b, hhid, 'cropid')
        raw = (hhid, 'cropid', 'ag5b_02', 'ag5b_03')
        short = _attached_sales(wave, {'4B': h4b},
                                {'5B': (r5b, raw, Sale('ag5b_02', 'ag5b_03'), name.format(case('5B')))})
        return pd.concat([_hh_crop_sales.inputs_hh_crop_sale_single_row(wave), short])
    sources, country, cover, updated_ids = _original_sources(wave)
    pieces = []
    for source in sources:
        frames, cover_keys, ambiguous = _round_frames(source, country, cover, updated_ids)
        keyed, _ = key_round(source, frames, cover_keys, ambiguous)
        cols = _round_columns(source.round)
        member = members(source)
        sales = {}
        for sec in SALE_SECTIONS:
            sales[sec] = (keyed[sec], (source.household_key, 'zaocode', cols[sec].qty, cols[sec].value),
                          cols[sec], f'{source.catalog}/{member[sec].name}')
        pieces.append(_attached_sales(wave, {s: keyed[s] for s in HARVEST_SECTIONS}, sales))
    return pd.concat(pieces)


def inputs_r1_short_sale_kg_hundredfold():
    """The 76 round-1 short-rains sale records the S2-Q7 rule names, as
    recorded (``s5bq2`` kilograms, ``s5bq3`` value), beside the household's
    short-rains harvest of the crop the rule compares them with (``s4bq15``
    kilograms and ``s4bq16`` value, summed over its 4B records answered
    harvested with positive kilograms).  At ``(t, i, production_obs)``, keyed
    to the served row: the crop's 4B row where the sale is on it, else its
    Farm-level row.  Re-reads the sources; nothing is cached."""
    sources, country, cover, updated_ids = _original_sources('2008-09')
    (source,) = sources
    frames, cover_keys, ambiguous = _round_frames(source, country, cover, updated_ids)
    keyed, _ = key_round(source, frames, cover_keys, ambiguous)
    cols = _round_columns(1)
    sales, harvest = keyed['5B'], keyed['4B']
    named, _ = r1_short_rains_hundredfold(sales, harvest, cols['4B'], cols['5B'])
    h = pd.DataFrame({'i': harvest['i'], '_section': '4B', '_code': harvest['_code']})
    s = pd.DataFrame({'i': sales['i'], '_sale_section': '5B', '_section': '4B',
                      '_code': sales['_code']})
    _, attach = sale_attachment(h, s)
    token = _token(s['_section'].where(attach, '5B'), s['_code'])
    farm = _suffix(_token(s['_sale_section'], s['_code']), [s['i'], s['_sale_section'], s['_code']])
    s['production_obs'] = token.where(attach, farm)
    did = _num(harvest['s4bq1']).eq(1).fillna(False) & _num(harvest['s4bq15']).gt(0).fillna(False)
    totals = (pd.DataFrame({'i': harvest['i'], '_code': harvest['_code'],
                            's4bq15': _num(harvest['s4bq15']), 's4bq16': _num(harvest['s4bq16'])})[did]
              .groupby(['i', '_code'])[['s4bq15', 's4bq16']].sum())
    out = sales.loc[named, [source.household_key, 'zaocode', 's5bq1', 's5bq2', 's5bq3']].copy()
    out['t'] = source.wave
    out['i'] = sales.loc[named, 'i']
    out['production_obs'] = s.loc[named, 'production_obs']
    out['_code'] = sales.loc[named, '_code']
    out = out.join(totals.rename(columns={'s4bq15': 's4bq15_sum', 's4bq16': 's4bq16_sum'}),
                   on=['i', '_code'])
    return out.drop(columns='_code').set_index(['t', 'i', 'production_obs'])


def inputs_y3_hhid_correction():
    """Round 3's served crop rows under a corrected household key (D7), at the
    served index, with the recorded ``y3_hhid`` beside ``i``.  Rebuilds round 3
    from its members; nothing is cached."""
    from lsms_library.countries.Tanzania._.tanzania_nps_plots import Y3_HHID_CORRECTIONS

    sources, country, cover, updated_ids = _original_sources('2012-13')
    (source,) = sources
    frames, cover_keys, ambiguous = _round_frames(source, country, cover, updated_ids)
    out, _ = round_crop_production(source, frames, cover_keys, crop_labels(), ambiguous)
    out = out[out['Derivation'].str.contains(HHID_CORRECTION, regex=False).fillna(False)]
    inverse = {v: k for k, v in Y3_HHID_CORRECTIONS.items()}
    out = out.loc[:, ['SourceMember']].copy()
    out['y3_hhid'] = [inverse[i] for i in out.index.get_level_values('i')]
    return out


# --- the modern waves: 2019-20 and 2020-21 --------------------------------------

#: Harvest section -> member stem, as the modern wave scripts read them.
_MODERN_SECTION = {'4A': '4A', '6A': '6A', '6B': '6B', '5A': '5A', '7A': '7A', '7B': '7B'}


def _modern_section(token):
    """The section of a ``production_obs`` token served before stage 2."""
    return token.str.slice(9, 11)


def modern_crop_production(df, t, catalog, s4b, s5b, colmap, member_names, labels=None):
    """2019-20 or 2020-21: the served rows with ``season`` and ``SourceMember``,
    plus the short rains (S2-Q2).

    ``df`` is what ``_hh_crop_sales.derive_hh_crop_sale_attachment`` returned
    (index ``(t, i, plot_id, j, production_obs)``); its rows keep their values
    and gain the level: ``long rains`` for 4A and 5A, ``annual`` for 6A, 6B, 7A
    and 7B.  ``SourceMember`` names the harvest member, and the sale member
    where a sale value is served.  ``s4b`` and ``s5b`` are the short-rains
    harvest and sale members, read with ``colmap`` (keys ``hhid``, ``plot``,
    ``crop``, ``qty``, ``harvested``, ``month``, ``intercrop``, ``sold_qty``,
    ``sold_value``); ``member_names`` maps a section to its file name.
    Returns ``(frame, report)``.
    """
    labels = crop_labels() if labels is None else labels
    flat = df.reset_index()
    section = _modern_section(flat['production_obs'].astype('string'))
    if not section.isin(list(_MODERN_SECTION)).all():
        raise ValueError(f'crop_production {t}: a served token names no known section')
    flat['season'] = section.map(SEASON).astype('string')
    harvest_member = section.map(lambda s: f'{catalog}/{member_names[s]}').astype('string')
    sale_member = section.map(lambda s: f'{catalog}/{member_names[_SALE_OF[s]]}'
                              if s in _SALE_OF else f'{catalog}/{member_names[s]}').astype('string')
    farm = (flat['plot_id'] == FARM_LEVEL).to_numpy(dtype=bool)
    served = (flat['Quantity_sold'].notna() | flat['Value_sold'].notna()).to_numpy(dtype=bool)
    member = harvest_member.where(~farm, sale_member)
    flat['SourceMember'] = member.where(~(served & ~farm), harvest_member + MULTI_SEP + sale_member)
    for column in COLUMNS:
        if column not in flat:
            flat[column] = pd.NA
    long = flat.set_index(list(INDEX)).loc[:, list(COLUMNS)].astype(_DTYPES)

    harvest_cols = Harvest(colmap['qty'], colmap['month'], colmap['intercrop'], colmap['harvested'])
    rows, h_rep = key_modern(s4b, colmap['hhid'], colmap['crop'], colmap['plot'])
    rows4b, rep = harvest_rows(rows, '4B', harvest_cols, t, f'{catalog}/{member_names["4B"]}')
    h_rep.update(rep)
    records, s_rep = key_modern(s5b, colmap['hhid'], colmap['crop'])
    sales5b = sale_records(records, '5B', Sale(colmap['sold_qty'], colmap['sold_value']),
                           f'{catalog}/{member_names["5B"]}')
    short, a_rep = assemble(t, [rows4b], [sales5b], labels)
    out = pd.concat([long, short])
    if not out.index.is_unique:
        raise ValueError(f'crop_production {t}: duplicate keys')
    return out, {'4B': h_rep, '5B': s_rep, 'short': a_rep, 'long_rows': len(long)}


#: A harvest section's sale section.
_SALE_OF = {v: k for k, v in HARVEST_OF.items()}

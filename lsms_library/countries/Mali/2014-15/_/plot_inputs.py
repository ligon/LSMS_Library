"""Build plot_inputs (item-level ag inputs) for Mali EACI 2014-15.

GAP 2 (parity loop).  One row per (t, i, plot, input[, crop]).

Sources (post-harvest passage 2; cultivation passage 1):
  - EACIS1E_p2.dta   seed roster, keyed (grappe, menage, field, parcel, crop)
  - EACIS2C_p2.dta   plot-fertilizer / pesticide roster (one row per plot,
                     with separate Urea/DAP/NPK/other-inorganic and
                     manure/compost/other-organic and pesticide/fungicide/
                     herbicide/other-phytosanitary slots)
  - EACIS2D_p2.dta   household input-purchase roster (type, qty, unit, value;
                     NO plot grain; no seed) -> Purchased / Quantity_purchased /
                     Unit_purchased / Value_purchased on ONE plot_id='Farm-level'
                     row per (i, input) (GH #2214, ruling 2026-12-22)

plot = "{field}_{parcel}" (s1eq01_s1eq02 for seed; s2cq01_s2cq02 for
fertilizer) — the SAME plot id as crop_production / plot_features.

Reported item-level answers include Applied, Improved, quantities,
units, purchase status and spending. Seed mass, nitrogen mass and
fertilizer totals are separate transformations over these rows.

Variable map traced from MLI_EACI1.do (WB harmonised input section):
  seed: crop=s1eq03b improved=s1eq04 qty=s1eq05a unit=s1eq05b
        spent on it=s1eq06 -> Value_purchased, on the row of that seed (1E.06,
        "Combien avez vous dépensez pour l'achat des semences?", GH #2482).
        Neither "did you buy" nor the quantity bought is asked, so Purchased and
        Quantity_purchased stay NA.  s1eq05a is the seed USED: the payment over
        it is no price.  (The WB code assumes all seed was bought,
        seeds_amount_purchased_kg = seed_kg.)
  inorganic fert: flag=s2cq21; Urea qty/unit=s2cq25a/b, DAP=s2cq25c/d,
        NPK=s2cq25e/f, other=s2cq25g/h
  organic fert: manure flag=s2cq04 acq=s2cq07 qty/unit=s2cq08a/b;
        compost flag=s2cq09 acq=s2cq13 qty/unit=s2cq14a/b;
        other-org flag=s2cq15 acq=s2cq19 qty/unit=s2cq20a/b
  pesticide: flag=s2cq26; pesticide qty/unit=s2cq29a/b, fungicide=s2cq29c/d,
        herbicide=s2cq29e/f, other=s2cq29g/h
  Purchased (organic): acquisition mode == 'Achat'; 'Manquant' -> NA.
  household gifts (s2d): received?=s2dq05 qty=s2dq07a unit=s2dq07b value=s2dq07c
  household purchases (s2d): type=s2dq01 used?=s2dq02 bought?=s2dq08
        qty=s2dq09a unit=s2dq09b value=s2dq09c.  s2dq02 is "A utilisé
        [INTRANT]" and s2dq08 "A acheté certains intrants"; Purchased reads
        s2dq08 (GH #2214 review, ruling @ligon 2026-12-22).  It read s2dq02, so
        a copied True meant "used" and a False "not used".  Until ruling (c)
        (2026-12-22) the s2d answer and quantity were copied onto plot rows.

Missing answers (maintainer's rule for the round, 2026-12-24, GH #2482; quoted in
Mali/_/CONTENTS.org): a number code or 'Manquant' makes only that answer missing,
and the line stays.  `_recorded_answer` keeps such a line's row, which
plot_inputs_finalize would drop when nothing else is recorded on it.
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library import missing_codes
from lsms_library.local_tools import get_dataframe, to_parquet
from mali import (FARM_LEVEL, S2D_ACQUISITION_ROLE, _input_labels, _unit_labels,
                  eaci14_i as mali_i, eaci_farm_gifts, plot_inputs_finalize)

WAVE = '2014-15'


def _hhid(df):
    return df.apply(lambda r: mali_i(pd.Series([r['grappe'], r['menage']])), axis=1)


def _plot(df, fcol, pcol):
    f = df[fcol].astype('Int64').astype('string')
    p = df[pcol].astype('Int64').astype('string')
    return (f + '_' + p).where(f.notna() & p.notna(), pd.NA)


def _yes(series):
    """'Oui'/'Non' (or NA) -> nullable bool."""
    s = series.astype('string').str.strip()
    out = s.map({'Oui': True, 'Non': False})
    return out.astype('boolean')


def _read(fn):
    """The file, and a function saying on which lines a variable held a missing code.

    get_dataframe decodes the codes of the amounts read here (tier B, 9,999.9 and its
    kin; Mali/_/missing_codes.yml).  The line is still served, with that amount NA, so a
    decoded cell must be told from a blank one.
    """
    with missing_codes.collect_masks() as masks:
        df = get_dataframe(fn).copy()

    def coded(variable):
        hit = pd.Series(False, index=df.index)
        for mask in masks:
            if variable in mask.columns:
                hit |= mask[variable]
        return hit

    return df, coded


pieces = []

# --- seeds (s1e): per plot-crop ---
s1e, _s1e_coded = _read('../Data/EACIS1E_p2.dta')
s1e['i'] = _hhid(s1e)
# improved: WB recode s1eq04 (2/5 -> improved, 1=Locales -> not improved).
improved_raw = s1e['s1eq04'].astype('string').str.strip()
improved = pd.Series(pd.NA, index=s1e.index, dtype='boolean')
improved = improved.mask(improved_raw.eq('Locales').fillna(False), False)
improved = improved.mask(improved_raw.str.startswith('Améliorées').fillna(False), True)
# The seed roster records the uncultivated plot even though it has no
# variety, quantity or payment. A blank variety says nothing about seed type.
uncultivated = s1e['s1eq03b'].astype('string').str.strip().eq('Non-Exploitée').fillna(False)
seed = pd.DataFrame({
    't': WAVE,
    'i': s1e['i'],
    'plot_id': _plot(s1e, 's1eq01', 's1eq02'),
    'input': 'seed',
    'crop': s1e['s1eq03b'],
    'u': s1e['s1eq05b'],
    'Quantity': pd.to_numeric(s1e['s1eq05a'], errors='coerce'),
    'Purchased': pd.NA,            # s1e asks what was spent, not whether it was bought
    'Quantity_purchased': pd.NA,   # nor how much; s1eq05a is what was used
    'Value_purchased': pd.to_numeric(s1e['s1eq06'], errors='coerce'),   # 0 stays 0
    'Improved': improved,
    '_recorded_answer': (_s1e_coded('s1eq05a') | _s1e_coded('s1eq06')
                         | (uncultivated & improved_raw.isna())),
})
pieces.append(seed)

# --- plot fertilizer / pesticide (s2c): one row per used input slot ---
s2c, _s2c_coded = _read('../Data/EACIS2C_p2.dta')
s2c['i'] = _hhid(s2c)
s2c['plot_id'] = _plot(s2c, 's2cq01', 's2cq02')


def _fert_slot(code, qty_col, unit_col, purchased=None):
    """Build a (plot, input) fertilizer/pesticide slot frame."""
    return pd.DataFrame({
        't': WAVE,
        'i': s2c['i'],
        'plot_id': s2c['plot_id'],
        'input': code,
        'crop': pd.NA,             # fertilizer/pesticide applied at plot grain
        'u': s2c[unit_col] if unit_col else pd.NA,
        'Quantity': pd.to_numeric(s2c[qty_col], errors='coerce'),
        'Purchased': purchased if purchased is not None
                     else pd.Series(pd.NA, index=s2c.index, dtype='boolean'),
        'Quantity_purchased': pd.NA,
        'Improved': pd.NA,
        '_recorded_answer': _s2c_coded(qty_col),
    })


# inorganic: Urea / DAP / NPK / other-inorganic (purchase signal -> s2d below)
pieces.append(_fert_slot('urea', 's2cq25a', 's2cq25b'))
pieces.append(_fert_slot('dap', 's2cq25c', 's2cq25d'))
pieces.append(_fert_slot('npk', 's2cq25e', 's2cq25f'))
pieces.append(_fert_slot('other_inorganic', 's2cq25g', 's2cq25h'))

# organic: manure / compost / other-organic, with Purchased from acq mode.
# 'Manquant' is no answer, so NA, never "not bought" (GH #2482).  It stays NA where s2d
# says the household bought the input: s2d does not say on which plot the purchase was
# used, and its answer stands on the household's Farm-level row.
def _bought_for_plot(col):
    answer = s2c[col].astype('string').str.strip()
    return answer.eq('Achat').mask(answer.eq('Manquant').fillna(False)).astype('boolean')


pieces.append(_fert_slot('manure', 's2cq08a', 's2cq08b',
                         purchased=_bought_for_plot('s2cq07')))
pieces.append(_fert_slot('compost', 's2cq14a', 's2cq14b',
                         purchased=_bought_for_plot('s2cq13')))
pieces.append(_fert_slot('other_organic', 's2cq20a', 's2cq20b',
                         purchased=_bought_for_plot('s2cq19')))

# phytosanitary: pesticide / fungicide / herbicide / other
pieces.append(_fert_slot('pesticide', 's2cq29a', 's2cq29b'))
pieces.append(_fert_slot('fungicide', 's2cq29c', 's2cq29d'))
pieces.append(_fert_slot('herbicide', 's2cq29e', 's2cq29f'))
pieces.append(_fert_slot('other_phytosanitary', 's2cq29g', 's2cq29h'))

# --- plot-level GROUP use answers (s2cq21 / s2cq26) ---
# The instrument asks "used inorganic fertilizer on this plot?" and "used
# phytosanitary products on this plot?" once per plot, then a quantity per
# TYPE.  A type row with Quantity 0 is, almost always, that type not used
# inside a "yes" for its group, so the group answer itself is served on its
# own row, yes AND no (GH #1118). In this round 'Manquant' also has a
# row, with Applied missing (GH #2482). A blank question has no row.
# Keep each reported type quantity independently, including zeroes.
# No quantity, no unit (u -> Unknown in plot_inputs_finalize), no crop
# (crop -> CROP_NA there), no purchase (s2d is keyed on type codes, and is
# served on its own Farm-level rows).
def _use_slot(code, flag_col):
    return pd.DataFrame({
        't': WAVE,
        'i': s2c['i'],
        'plot_id': s2c['plot_id'],
        'input': code,
        'crop': pd.NA,
        'u': pd.NA,
        'Quantity': pd.NA,
        'Purchased': pd.Series(pd.NA, index=s2c.index, dtype='boolean'),
        'Quantity_purchased': pd.NA,
        'Improved': pd.NA,
        'Applied': _yes(s2c[flag_col]),
        '_recorded_answer': s2c[flag_col].astype('string').str.strip().eq('Manquant').fillna(False),
    })


pieces.append(_use_slot('inorganic_fertilizer', 's2cq21'))
pieces.append(_use_slot('phytosanitary', 's2cq26'))

# --- household input purchases (s2d): qty / unit / value per type; HOUSEHOLD grain ---
s2d, coded_gift = _read('../Data/EACIS2D_p2.dta')
s2d['i'] = _hhid(s2d)
# Map the (truncated) s2dq01 fertilizer-type label -> harmonize_input Code.
# Both Complexes end at the same 25th character. Neither the respondent
# nor the order of the lines distinguishes them (GH #2286).
_S2D_TYPE = {
    'Engrais inorganiques - Ur': 'urea',
    'Engrais inorganiques - DA': 'dap',
    'Engrais inorganiques - NP': 'npk',
    'Engrais inorganiques - Co': 'complexe',
    'Engrais inorganiques - PN': 'other_inorganic',
    'Engrais inorganiques - KC': 'other_inorganic',
    'Engrais inorganiques - Ni': 'other_inorganic',
    'Autres engrais inorganiqu': 'other_inorganic',
    'Engrais organiques - Fumu': 'manure',
    'Engrais organiques - Comp': 'compost',
    'Engrais organiques - Sabu': 'other_organic',
}
s2d['input'] = s2d['s2dq01'].astype('string').str.strip().map(_S2D_TYPE)
# The PURCHASE question, s2dq08 ("A acheté certains intrants"), not the USE
# question s2dq02 (ruling @ligon 2026-12-22, GH #2214).  'Manquant' -> NA.
bought = _yes(s2d['s2dq08'])
purch = s2d[s2d['input'].notna()].copy()
purch['bought'] = bought.loc[purch.index]
# Missing-value codes are blanked on each s2d LINE, before the sum (ruling @ligon
# 2026-12-22, GH #2214 option (c)).  The two 'Co' lines now sum separately
# from PN, KC, Ni and 'Autres'. Before #2286 all six were pooled. A pair-level
# mask let two 9,999 lines through as 19,998 and 9,999 + 150 as 10,149. get_dataframe
# decodes them, line by line, as tier-B decisions in Mali/_/missing_codes.yml
# (ruling 2, 2026-12-22).  On the fertilizer lines read here: 9,999 in the
# quantity s2dq09a (71 lines; 99, 999 and 99,999 occur on none), and 99,999 (2)
# and 999,999 (50) in the value s2dq09c, every one on a line whose answer is
# 'Manquant', whose quantity is 9,999, or beside a quantity it cannot have paid
# for (999,999 FCFA for 10 kg of manure).  s2dq09c's 999,998 (1 line: 10 carts of
# manure, bought) is decoded too, as EACIS3B_p2.dta's s3bq14 999,998 is (GH #2161;
# round-3 review of PR #2260, R1).  So nothing is masked here.
purch['qty'] = pd.to_numeric(purch['s2dq09a'], errors='coerce')
purch['value'] = pd.to_numeric(purch['s2dq09c'], errors='coerce')
# The unit in the plot rows' spellings, through Mali's own u table (the table the
# plot u is read through): 'Kilogramme' -> 'Kg'; 'Charretée', 'Gramme', 'Litre',
# 'Tonne' as they are (ruling 3, @ligon 2026-12-22).  'Manquant' -> NA.  A label
# the table does not hold would read NA too, so it is refused.
_unit = purch['s2dq09b'].astype('string').str.strip()
purch['unit'] = _unit_labels(_unit)
_unmapped = (_unit.notna() & ~_unit.isin(['Manquant', ''])
             & purch['unit'].isna()).to_numpy(dtype=bool)
assert not _unmapped.any(), \
    f"s2dq09b labels outside Mali's u table: {sorted(set(_unit[_unmapped]))}"
# collapse to (i, input): any purchase -> True; sum reported purchased qty.
def _purchase_totals(purch):
    # GH #905: use the grouped result only for float64 singleton keys.
    # Repeated keys keep the original scalar sum in native source order.
    keys = ['i', 'input']
    if str(purch['qty'].dtype) != 'float64':
        return purch.groupby(keys, as_index=False).agg(
            Purchased=('bought', 'max'),
            Quantity_purchased=('qty', lambda s: s.sum(min_count=1)),
        )
    grouped = purch.groupby(keys)
    quantity = grouped['qty'].sum(min_count=1)
    repeated = purch.duplicated(keys, keep=False)
    if repeated.any():
        exact = (purch.loc[repeated].groupby(keys)['qty']
                 .agg(lambda s: s.sum(min_count=1)))
        quantity.loc[exact.index] = exact
    hh = grouped['bought'].max().rename('Purchased').to_frame()
    hh['Quantity_purchased'] = quantity
    return hh.reset_index()


hh_purch = _purchase_totals(purch)
# A pair whose lines all leave s2dq08 unanswered (no Oui, no Non) but record a
# POSITIVE quantity bought is served as bought: 3 pairs. A recorded 0 with
# no answer stays NA (20 pairs after #2286, ruling 2026-12-22, GH #2214).
_unanswered = hh_purch['Purchased'].isna().to_numpy(dtype=bool)
_positive = (pd.to_numeric(hh_purch['Quantity_purchased'], errors='coerce')
             .gt(0).fillna(False).to_numpy(dtype=bool))
hh_purch.loc[_unanswered & _positive, 'Purchased'] = True
# The amount paid, summed per (i, input) as the quantity is (min_count=1: an
# all-blank group stays NA).  Beside _purchase_totals, not in it (GH #905 pins it).
paid = (purch.groupby(['i', 'input'])['value'].sum(min_count=1)
        .rename('Value_purchased').reset_index())
hh_purch = hh_purch.merge(paid, on=['i', 'input'], how='left', validate='one_to_one')
# The purchase unit: the one label every line carrying an amount gives; NA where
# they disagree or give none. Keep the sum of the reported amounts in either case.
_amount = purch[purch['qty'].notna()]
_pair_unit = _amount.groupby(['i', 'input'])['unit'].agg(
    lambda u: u.iloc[0] if u.notna().all() and u.nunique() == 1 else pd.NA)
hh_purch = hh_purch.merge(_pair_unit.rename('Unit_purchased').reset_index(),
                          on=['i', 'input'], how='left', validate='one_to_one')

df = pd.concat(pieces, ignore_index=True)
assert not df['plot_id'].astype('string').eq(FARM_LEVEL).any(), \
    f'an EAC-I plot key spells {FARM_LEVEL!r}'
# GH #2214, ruling (c) (@ligon 2026-12-22): the s2d purchase is HOUSEHOLD grain,
# so it is served once, on its own plot_id='Farm-level' row per (i, input), the
# 2017-18 design (ruling P8, bcdff3b0f), and never copied onto plot rows.  Until
# then it was merged onto the plot rows of the type (from 2026-12-22 only those
# recording a positive quantity), so a sum over plots counted one purchase once
# per plot, and a purchase whose plots all recorded 0 was served nowhere.  A plot
# row keeps what was asked about the plot: its application, and an organic row
# its own acquisition answer ('Achat').  The Farm-level row carries no application
# (Quantity NA), and is kept by the finalizer's content rule where something was
# bought or a quantity recorded.
#
# A recorded "did not buy" (s2dq08 Non, and no Oui, on the type's lines) is kept
# too, on its Farm-level row with Purchased False, where the household applied
# that input on some plot: a plot row recording a POSITIVE quantity, net of the
# finalizer's quantity sentinels -- the 2017-18 rule (rulings 2026-12-21 /
# 2026-12-22).  A plot row whose amount was a code counts too (GH #2482, 2026-12-24):
# 3 manure pairs hang on one, and all three answer s2cq04, "used manure on this
# plot", Oui.
_plot_q = pd.to_numeric(df['Quantity'], errors='coerce')
_applied = df.loc[_plot_q.gt(0) & ~_plot_q.isin([99, 999, 9999, 99999]), ['i', 'input']]
# Only coded quantities of types asked in s2d count here. The retention
# markers for a group question or an uncultivated seed line imply no use.
_coded = df.loc[df['input'].isin(_S2D_TYPE.values())
                & df['_recorded_answer'].astype('boolean').fillna(False), ['i', 'input']]
_applied = pd.MultiIndex.from_frame(pd.concat([_applied, _coded]).drop_duplicates())
_did_not_buy = hh_purch['Purchased'].astype('boolean').eq(False).fillna(False)
_applied_somewhere = pd.MultiIndex.from_frame(hh_purch[['i', 'input']]).isin(_applied)
# A line whose purchase answer is 'Manquant' stays as well (GH #2482): the household used
# the input (s2dq02 Oui on all 61 such lines), and whether it bought any is not known.
_no_answer = pd.MultiIndex.from_frame(hh_purch[['i', 'input']]).isin(
    pd.MultiIndex.from_frame(purch.loc[
        purch['s2dq08'].astype('string').str.strip().eq('Manquant').fillna(False),
        ['i', 'input']]))
farm = pd.DataFrame({
    't': WAVE,
    'i': hh_purch['i'],
    'plot_id': FARM_LEVEL,
    'input': hh_purch['input'],
    'crop': pd.NA,
    'u': pd.NA,
    'Quantity': pd.NA,
    'Purchased': hh_purch['Purchased'].astype('boolean'),
    'Quantity_purchased': hh_purch['Quantity_purchased'],
    'Value_purchased': hh_purch['Value_purchased'],
    'Improved': pd.NA,
    'Carrier_role': S2D_ACQUISITION_ROLE,
    '_recorded_answer': (_did_not_buy & _applied_somewhere).to_numpy() | _no_answer,
})
# Q2D.01 truncates three crop-protection types to the same text. Keep the
# general label for gifts. Leave the fertilizer purchase projection intact.
s2d['input'] = s2d['input'].fillna(s2d['s2dq01'].astype('string').str.strip().map({
    'Produits phytosanitaires': 'phytosanitary_gifts',
    'Autres produits phytosani': 'other_phytosanitary',
}))
farm = eaci_farm_gifts(farm, s2d, WAVE, coded=coded_gift('s2dq07a') | coded_gift('s2dq07c'))
df = pd.concat([df, farm], ignore_index=True)

df = plot_inputs_finalize(df)

# Unit_purchased (Mali data_scheme.yml, optional) on the Farm-level rows only,
# attached after the finalizer, which does not carry it.
_units = pd.DataFrame({'i': hh_purch['i'].astype(str),
                       'input': _input_labels(hh_purch['input']).astype(str),
                       'Unit_purchased': hh_purch['Unit_purchased']})
_keys = df.index.to_frame(index=False)
_on_farm = _keys['plot_id'].eq(FARM_LEVEL).to_numpy()
_unit = _keys[['i', 'input']].astype(str).merge(
    _units, on=['i', 'input'], how='left', validate='many_to_one')['Unit_purchased']
df['Unit_purchased'] = _unit.where(_on_farm).astype('string').to_numpy()

assert len(df) > 0, "plot_inputs 2014-15 produced no rows"
assert df.index.is_unique, "Non-unique (t,i,plot,input,crop) in plot_inputs 2014-15"

to_parquet(df, 'plot_inputs.parquet')

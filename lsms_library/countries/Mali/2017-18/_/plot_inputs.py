"""Build plot_inputs (item-level ag inputs) for Mali EACI 2017-18.

GAP 2 (parity loop).  One row per (t, i, plot, input[, crop]).

Sources (cultivation passage 1; post-harvest passage 2):
  - eaci17_s11cp1.dta  seed/cultivation roster, keyed
                       (grappe, exploitation, field, parcel, crop)
  - eaci17_s07dp2.dta  plot-fertilizer / pesticide roster (one row per plot,
                       Urea/DAP/NPK/other-inorganic + manure/compost/other-
                       organic + pesticide/fungicide/herbicide/other slots)
  - eaci17_s07bp2.dta  household input-purchase roster (type, qty, value;
                       NO plot grain) -> Purchased / Quantity_purchased /
                       Value_purchased on ONE plot_id='Farm-level' row per
                       (i, input) (GH #2214, ruling P8 2026-12-21)
  - eaci17_s07c1p2.dta, eaci17_s11bp1.dta  parcel rosters (passage 2, 1):
                       parcel area for the GH #1482 dose rule only

i = (grappe, exploitation) — the 2017-18 household key.
plot = "{field}_{parcel}" (s11cq01_s11cq02 for seed; s7dq01_s7dq02 for
fertilizer) — the SAME plot id as crop_production / plot_features.

REPORTED item-level columns only — Quantity / u / Purchased /
Quantity_purchased / Improved / crop.  NO seed_kg / nitrogen_kg / any-use
flags / fertilizer totals.

Variable map traced from MLI_EACI2.do (WB harmonised input section):
  seed: crop=s11cq03 improved=s11cq10 qty=s11cq11a unit=s11cq11b
        paid?=s11cq12 amount=s11cq13  (purchase IS asked here; the amount is
        Value_purchased, GH #2214)
  inorganic fert: flag=s7dq22; Urea qty/unit=s7dq26a1/a2, DAP=s7dq26b1/b2,
        NPK=s7dq26c1/c2, other=s7dq26d1/d2
  organic fert: manure flag=s7dq05 acq=s7dq08 qty/unit=s7dq09a/b;
        compost flag=s7dq10 acq=s7dq14 qty/unit=s7dq15a/b;
        other-org flag=s7dq16 acq=s7dq20 qty/unit=s7dq21a/b
  pesticide: flag=s7dq27; pesticide qty/unit=s7dq30a1/a2, fungicide=
        s7dq30b1/b2, herbicide=s7dq30c1/c2, other=s7dq30d1/d2
  gifts (s7b): received?=s7bq05 qty=s7bq07a unit=s7bq07b
  purchases (s7b): type=s7bq01 used?=s7bq02 bought?=s7bq08 qty=s7bq09a
        unit=s7bq09b value=s7bq09c.  s7bq02 is
        "Avez vous utilisé ..." and s7bq08 "Avez-vous acheté ..."; s7bq03a-
        s7bq09c are asked only after s7bq02 Oui.  Purchased reads s7bq08 (GH
        #2214 review, ruling @ligon 2026-12-22); it read s7bq02 from 8d6aa0feb
        until then.  Unit_purchased is s7bq09b through Mali's u table, the one
        unit every amount line of the pair gives, NA where they disagree (GH
        #2299, 2014-15's rule).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from mali import (CROP_NA, FARM_LEVEL, _input_labels, _unit_labels, eaci17_i as mali_i, eaci_farm_gifts,
                  plot_inputs_finalize)
from mapping import _CROP_NA, _apply_tonne_code_rules

WAVE = '2017-18'


def _hhid(df):
    return df.apply(lambda r: mali_i(pd.Series([r['grappe'], r['exploitation']])),
                    axis=1)


def _plot(df, fcol, pcol):
    f = df[fcol].astype('Int64').astype('string')
    p = df[pcol].astype('Int64').astype('string')
    return (f + '_' + p).where(f.notna() & p.notna(), pd.NA)


def _yes(series):
    s = series.astype('string').str.strip()
    return s.map({'Oui': True, 'Non': False}).astype('boolean')


pieces = []

# --- seeds (s11c): per plot-crop; purchase IS asked (s11cq12/s11cq13) ---
s11c = get_dataframe('../Data/eaci17_s11cp1.dta').copy()
s11c['i'] = _hhid(s11c)
improved_raw = s11c['s11cq10'].astype('string').str.strip()
improved = pd.Series(pd.NA, index=s11c.index, dtype='boolean')
improved = improved.mask(improved_raw.eq('Locales'), False)
improved = improved.mask(improved_raw.str.startswith('Améliorées').fillna(False), True)
paid = _yes(s11c['s11cq12'])
seed = pd.DataFrame({
    't': WAVE,
    'i': s11c['i'],
    'plot_id': _plot(s11c, 's11cq01', 's11cq02'),
    'input': 'seed',
    'crop': s11c['s11cq03'],
    'u': s11c['s11cq11b'],
    'Quantity': pd.to_numeric(s11c['s11cq11a'], errors='coerce'),
    'Purchased': paid,
    # s11cq13 is the AMOUNT PAID (value, CFA), not a quantity — so not
    # Quantity_purchased (a kg/native-unit quantity), which stays NA: the seed
    # module asks no purchased quantity.  It is Value_purchased (GH #2214, ruling
    # U11 2026-12-21, Uganda's column), as recorded: monetary, and no row is
    # served for it (mali.plot_inputs_finalize).
    'Quantity_purchased': pd.NA,
    'Value_purchased': pd.to_numeric(s11c['s11cq13'], errors='coerce'),
    'Improved': improved,
})
pieces.append(seed)

# --- plot fertilizer / pesticide (s7d): one row per used input slot ---
s7d = get_dataframe('../Data/eaci17_s07dp2.dta').copy()
s7d['i'] = _hhid(s7d)
s7d['plot_id'] = _plot(s7d, 's7dq01', 's7dq02')


def _fert_slot(code, qty_col, unit_col, purchased=None):
    return pd.DataFrame({
        't': WAVE,
        'i': s7d['i'],
        'plot_id': s7d['plot_id'],
        'input': code,
        'crop': pd.NA,
        'u': s7d[unit_col] if unit_col else pd.NA,
        'Quantity': pd.to_numeric(s7d[qty_col], errors='coerce'),
        'Purchased': purchased if purchased is not None
                     else pd.Series(pd.NA, index=s7d.index, dtype='boolean'),
        'Quantity_purchased': pd.NA,
        'Improved': pd.NA,
    })


pieces.append(_fert_slot('urea', 's7dq26a1', 's7dq26a2'))
pieces.append(_fert_slot('dap', 's7dq26b1', 's7dq26b2'))
pieces.append(_fert_slot('npk', 's7dq26c1', 's7dq26c2'))
pieces.append(_fert_slot('other_inorganic', 's7dq26d1', 's7dq26d2'))

_achat = lambda c: s7d[c].astype('string').str.strip().eq('Achat')
manure_p = pd.Series(pd.NA, index=s7d.index, dtype='boolean').mask(
    s7d['s7dq08'].notna(), _achat('s7dq08'))
compost_p = pd.Series(pd.NA, index=s7d.index, dtype='boolean').mask(
    s7d['s7dq14'].notna(), _achat('s7dq14'))
otherorg_p = pd.Series(pd.NA, index=s7d.index, dtype='boolean').mask(
    s7d['s7dq20'].notna(), _achat('s7dq20'))
pieces.append(_fert_slot('manure', 's7dq09a', 's7dq09b', purchased=manure_p))
pieces.append(_fert_slot('compost', 's7dq15a', 's7dq15b', purchased=compost_p))
pieces.append(_fert_slot('other_organic', 's7dq21a', 's7dq21b', purchased=otherorg_p))

pieces.append(_fert_slot('pesticide', 's7dq30a1', 's7dq30a2'))
pieces.append(_fert_slot('fungicide', 's7dq30b1', 's7dq30b2'))
pieces.append(_fert_slot('herbicide', 's7dq30c1', 's7dq30c2'))
pieces.append(_fert_slot('other_phytosanitary', 's7dq30d1', 's7dq30d2'))

# --- plot-level GROUP use answers (s7dq22 / s7dq27) ---
# The instrument asks "used inorganic fertilizer on this plot?" and "used
# phytosanitary products on this plot?" once per plot, then a quantity per
# TYPE.  A type row with Quantity 0 is, almost always, that type not used
# inside a "yes" for its group, so the group answer itself is served on its
# own row, yes AND no (maintainer decision on GH #1118, 2026-10-22).  Not
# always: a 'Manquant' answer drops (below), so a type row under it -- zero
# OR positive -- has no answer row (2014-15 only; counts in Mali CONTENTS.org).
# No quantity, no unit (u -> Unknown in plot_inputs_finalize), no crop
# (crop -> CROP_NA there), no purchase join (the s2d/s7b join is keyed on
# type codes).  A missing answer carries no content and drops.
def _use_slot(code, flag_col):
    return pd.DataFrame({
        't': WAVE,
        'i': s7d['i'],
        'plot_id': s7d['plot_id'],
        'input': code,
        'crop': pd.NA,
        'u': pd.NA,
        'Quantity': pd.NA,
        'Purchased': pd.Series(pd.NA, index=s7d.index, dtype='boolean'),
        'Quantity_purchased': pd.NA,
        'Improved': pd.NA,
        'Applied': _yes(s7d[flag_col]),
    })


pieces.append(_use_slot('inorganic_fertilizer', 's7dq22'))
pieces.append(_use_slot('phytosanitary', 's7dq27'))

# --- household input purchases (s7b): qty per type; HOUSEHOLD grain ---
s7b = get_dataframe('../Data/eaci17_s07bp2.dta').copy()
s7b['i'] = _hhid(s7b)


def _s7b_type(label):
    s = str(label)
    if 'Urée' in s:
        return 'urea'
    if 'DAP' in s:
        return 'dap'
    if 'NPK' in s:
        return 'npk'
    if s.startswith('Engrais inorganiques') or s.startswith('Autres engrais inorganiques'):
        return 'other_inorganic'
    if 'Fumure' in s:
        return 'manure'
    if 'Compost' in s:
        return 'compost'
    if s.startswith('Engrais organiques'):
        return 'other_organic'
    if 'Pesticides' in s:
        return 'pesticide'
    if 'Fongicides' in s:
        return 'fungicide'
    if 'Herbicides' in s:
        return 'herbicide'
    if 'phytosanitaires' in s:
        return 'other_phytosanitary'
    return pd.NA


s7b['input'] = s7b['s7bq01'].astype('string').map(_s7b_type)
purch = s7b[s7b['input'].notna()].copy()
# The PURCHASE question, s7bq08 ("Avez-vous acheté certains des intrants de ce
# type?"), not the USE question s7bq02 (ruling @ligon 2026-12-22, GH #2214).
purch['bought'] = _yes(purch['s7bq08']).loc[purch.index]
purch['qty'] = pd.to_numeric(purch['s7bq09a'], errors='coerce')
purch['value'] = pd.to_numeric(purch['s7bq09c'], errors='coerce')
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
# The amount paid, summed per (i, input) as the quantity is (min_count=1: an
# all-blank group stays NA).  Beside _purchase_totals, not in it (GH #905 pins it).
paid = (purch.groupby(['i', 'input'])['value'].sum(min_count=1)
        .rename('Value_purchased').reset_index())
hh_purch = hh_purch.merge(paid, on=['i', 'input'], how='left', validate='one_to_one')
# The purchase unit (GH #2299), through Mali's u table as 2014-15's s2dq09b is: the
# s7bq09b card is Gramme, Kilogramme, Tonne, Litre, Sac, Sachet, Charette asine,
# Charette bovine, Bidon, Boite, Autre, and the table holds every label (Kilogramme
# -> Kg, the carts -> Cart (donkey) / Cart (ox), Boite -> Boite).  A label the table
# does not hold would read NA, so it is refused.  A pair takes the one unit every
# line carrying an amount gives, NA where they disagree or give none: other_inorganic
# pools six s7b types, and 5 pairs record them in two units (a Complexe in
# Kilogramme beside one in Sac or in carts).  Their quantity is still the sum of the
# lines, as recorded.
_unit = purch['s7bq09b'].astype('string').str.strip()
purch['unit'] = _unit_labels(_unit)
_unmapped = (_unit.notna() & _unit.ne('') & purch['unit'].isna()).to_numpy(dtype=bool)
assert not _unmapped.any(), \
    f"s7bq09b labels outside Mali's u table: {sorted(set(_unit[_unmapped]))}"
_amount = purch[purch['qty'].notna()]
_pair_unit = _amount.groupby(['i', 'input'])['unit'].agg(
    lambda u: u.iloc[0] if u.notna().all() and u.nunique() == 1 else pd.NA)
hh_purch = hh_purch.merge(_pair_unit.rename('Unit_purchased').reset_index(),
                          on=['i', 'input'], how='left', validate='one_to_one')

df = pd.concat(pieces, ignore_index=True)
assert not df['plot_id'].astype('string').eq(FARM_LEVEL).any(), \
    f'an EAC-I plot key spells {FARM_LEVEL!r}'
# GH #2214, ruling P8 (@ligon 2026-12-21): the s7b purchase is HOUSEHOLD grain,
# so it is served once, on its own plot_id='Farm-level' row per (i, input), the
# EHCVM s16b convention (GH #1483), and never copied onto plot rows.  Until then
# it was merged onto every plot row that applied the input, so a sum over plots
# counted one purchase once per plot.  A plot row keeps what was asked about
# the plot: its application, and the plot's own paid-for / acquisition answers
# (seed s11cq12, organic 'Achat').  The Farm-level row carries no application
# (Quantity NA; u Unknown), its purchase unit in Unit_purchased, and is
# kept by the finalizer's content rule where something was bought or a
# quantity recorded.
#
# Rulings @ligon 2026-12-21 / 2026-12-22: a recorded "did not buy" (s7bq08 Non,
# and no Oui, on the type's lines; asked only of a type the household used) is
# kept too, on its Farm-level row with Purchased False, where the household
# applied that input on some plot: a plot row recording a POSITIVE quantity,
# net of the finalizer's quantity sentinels.  A recorded 0 is not an
# application (ruling 2026-12-22).  A quantity GH #1482 withholds counts: it is
# withheld after this point (_apply_tonne_code_rules, below), from a recorded
# positive amount whose unit code reads as an implausible tonnage, so the
# application was recorded and only its amount is not served.
_plot_q = pd.to_numeric(df['Quantity'], errors='coerce')
_applied = df.loc[_plot_q.gt(0) & ~_plot_q.isin([99, 999, 9999, 99999]), ['i', 'input']]
_applied = pd.MultiIndex.from_frame(_applied.drop_duplicates())
_did_not_buy = hh_purch['Purchased'].astype('boolean').eq(False).fillna(False)
_applied_somewhere = pd.MultiIndex.from_frame(hh_purch[['i', 'input']]).isin(_applied)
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
    '_recorded_answer': (_did_not_buy & _applied_somewhere).to_numpy(),
})
farm = eaci_farm_gifts(farm, s7b, WAVE)
df = pd.concat([df, farm], ignore_index=True)

df = plot_inputs_finalize(df)

# GH #1482 (Mali half), ruling @ligon 2026-12-11 "A6 c", on the Tonne-coded
# Q7D.26 answers (mapping.py): one whose household x product reconciles
# exactly to the household's own 7B.03 / 7B.09 report is served in that
# report's unit, value unchanged (Mali::plot_inputs::tonne-code-reunited); of
# the rest, one whose dose read as tonnes exceeds the p99 of this wave's
# Kilogramme-coded doses is served with Quantity NA
# (Mali::plot_inputs::tonne-code-withheld).  Parcel areas from the passage-2
# roster, the passage-1 roster where it has none.  On the finalised frame: the
# rules name served rows, after the collapse and the labels, and a Quantity
# withheld before the finalizer would drop its row.
assert _CROP_NA == CROP_NA, (_CROP_NA, CROP_NA)
served_unit = dict(zip(['kg', 'sac'],
                       _unit_labels(pd.Series(['Kilogramme', 'Sac'])).tolist()))
s7c1 = get_dataframe('../Data/eaci17_s07c1p2.dta')
s11b = get_dataframe('../Data/eaci17_s11bp1.dta')
df = _apply_tonne_code_rules(df, s7d, s7b, s7c1, s11b, served_unit)

# Unit_purchased (GH #2299) on the Farm-level rows only, attached after the
# finalizer and the tonne-code rules, neither of which carries it (as 2014-15).
_units = pd.DataFrame({'i': hh_purch['i'].astype(str),
                       'input': _input_labels(hh_purch['input']).astype(str),
                       'Unit_purchased': hh_purch['Unit_purchased']})
_keys = df.index.to_frame(index=False)
_on_farm = _keys['plot_id'].eq(FARM_LEVEL).to_numpy()
_unit = _keys[['i', 'input']].astype(str).merge(
    _units, on=['i', 'input'], how='left', validate='many_to_one')['Unit_purchased']
df['Unit_purchased'] = _unit.where(_on_farm).astype('string').to_numpy()

assert len(df) > 0, "plot_inputs 2017-18 produced no rows"
assert df.index.is_unique, "Non-unique (t,i,plot,input,crop) in plot_inputs 2017-18"

to_parquet(df, 'plot_inputs.parquet')

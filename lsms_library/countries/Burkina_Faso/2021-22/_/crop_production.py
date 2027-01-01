"""Build crop_production for Burkina Faso EHCVM 2021-22 (GH #1436, #824, #1437, #1722).

The panel component only (WB 6224).  The cross-section's (6277) s16c / s16d are held
since 2026-12-11 but not read: they carry 9999 in fields this builder serves (GH #1276,
R34; Burkina_Faso/_/CONTENTS.org).  The instrument splits the module 2018-19 kept together:

  s16c_me_bfa2021.dta  one row per (field, parcel, crop), plus 1,118 rows of households
                       with no field.  Harvest s16cq16a, unit s16cq16b, state s16cq16d.
                       No line number, and (household, field, parcel, crop) repeats on
                       two pairs of DISTINCT lines (different roster text, intercrop
                       answer, area share and seed), so the line is production_obs, the
                       constructed `row:<source_fingerprint>:<n>` (Niger 2021-22's rule,
                       GH #1360; ruling @ligon 2026-11-13, "Add production_obs").
  s16d_me_bfa2021.dta  one record per (household, crop), no plot.  A SALE is a record
                       with a positive s16dq05a or s16dq06: 1,548, every one answering
                       s16dq04 'Oui'.  No exact repeats.

THE HARVEST (GH #1437).  s16cq11 'Oui' on 7,663 of the 8,476 crop rows, and on those rows
s16cq12 to s16cq16d -- the whole block after the question -- are blank, 0 of 7,663.  The
printed form routes Oui to 16C.16 (_/CONTENTS.org, 2026-11-09).  So, as for Mali, Benin and
Cote d'Ivoire 2021-22 (ruling @ligon 2026-11-13, "Extend Mali's rule"): where every s16c
line of a household's crop is finished, none records a quantity, and the s16d
dispositions (consumed, given, sold, in stock) share one unit, their sum is the harvest,
keyed Burkina_Faso::crop_production::harvest-from-dispositions, on the single line or on
the crop's one Farm-level row.  A crop whose dispositions span units stays NA.  A recorded
Quantity (179 rows, all unfinished) is served as recorded, keyed harvest-to-date: it is a
PARTIAL harvest, a median half of the plot still to harvest, and is no yield.

SALES take option (d) (GH #824, @ligon 2026-11-03, ruled for Mali 2021-22).  A sale goes
on the household's single s16c line of the crop, keyed
Burkina_Faso::crop_production::hh-crop-sale-single-row; otherwise on ONE row with plot_id
= 'Farm-level', u = 'Unknown', and no key.  No sale is split, summed or dropped.  The
match is by CROP CODE, not label: the two files label one crop list differently (see
mapping.py, "THE IDENTITY OF A CROP IS ITS CODE"), and by label 332 sales would be
sent to Farm-level for want of a line.  The crop LABEL is written last, from the one
code table: codes 3, 8, 9 and 27 are served in s16d's and 2018-19's spelling (Riz Paddy,
Niébé, Voandzou, Laitue: mapping.CROP_DISPLAY_ALIASES, GH #1723, ruling @ligon
2026-11-25), a display alias that touches no code, join, quantity or key.  The sale's state s16dq05d is Condition_sold, by
the 2018-19 fold (GH #1528), with the answer in condition_sold_native.

Units: every unit field is decoded by code as one UML list (codes 1-7 are labelled alike in
all five fields; that a bare code above 7 is one unit across fields is assumed, not shown)
and served through the read-path `u` table (mapping._served_units), so u, Unit_sold and
the dispositions share one vocabulary.  A missing harvest unit is `Unknown`, a missing
sold unit NA.  condition is s16cq16d through harmonize_crop_condition_ehcvm1 (the same
five codes as 2018-19's s16cq12c), the answer as recorded in condition_native (GH #1436).
intercropped is s16cq07.
harvest_month has no source in either file and stays NA, as in 2018-19.

THE SURVEY'S KILOGRAMS (GH #1722, ruling @ligon 2026-12-01, "serve both kilogram fields").
Quantity_kg is s16cq16c, "Estimation Quantite totale UML en kg", the line's TOTAL, on the
108 lines that state more than 0 kg (a 0 beside a positive s16cq16a, 8 lines, is no answer
and NA), keyed Burkina_Faso::crop_production::survey-kg-estimate.  All 108 are unfinished
lines with a recorded Quantity, so each also carries harvest-to-date: the kilograms cover
what Quantity covers, the part harvested so far, and harvest_kg reads them first
(survey_kg).  A derived harvest has no recorded kg.  Quantity_sold_kg is s16dq05c, the sale's
kilograms, a literal TOTAL and never a factor (KgFactor_sold is not served), riding with
the sale on its single line or its Farm-level row, keyed ::sold-kg-estimate: 1,533 of the
1,548 sales, the 4 answers of the module's code and the 11 zeros on a sale (a sale of
nothing is no answer) being NA.  Nothing reads it by default: median_price_valuation takes
it only as an explicit kg_qty.  In 2018-19 the name s16cq16c is the SOLD product's state,
so none of this reaches that wave's builder.

GH #1963 fills missing kilogram totals for unit code 3 after the recorded totals
above have been placed and checked. The 2014 EMC crop median applies separately
to a harvest (including a total from dispositions) and a sale.

THE s16d CODE (ruling @ligon 2026-12-01 on GH #1722, "Mask 9999 throughout s16d"; Niger's
treatment).  Every s16d quantity is read NA on 9999 (mapping.S16D_CODES): Quantity_sold on
3 sales, which stay sales by their value, and the kilograms above.  A household-crop with a
disposition coded 9999 (18 records) gets no harvest-from-dispositions total: a sum missing
a part is not the harvest.  That removes 3 totals, each on a single line, which keeps its
row with no Quantity and u = 'Unknown' (mapping._dispositions).

A STOCK ANSWERED YES WITH NO AMOUNT (ruling @ligon 2026-12-21 on GH #2202).  16D.12 = Oui
with 16D.13a blank (8 records) is a part the household said it holds and did not size, so
it is withheld as a 9999 is: 3 totals that would have summed past it (each on a single
line) keep the row as recorded, no Quantity and its own unit, and carry
Burkina_Faso::crop_production::blank-stock-total-withheld
(mapping.derive_blank_stock_total_withheld).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.derivations import union_keys
from lsms_library.ehcvm import (crop_condition_codes, crop_condition_labels,
                                derive_hh_crop_harvest_total, derive_hh_crop_sale_attachment,
                                hh_crop_records, is_crop_sale, stamp_harvest_to_date)
from lsms_library.local_tools import get_categorical_mapping, get_dataframe, to_parquet
from burkina_faso import (add_emc_plate_kg, add_harvest_container_kg,
                          check_harvest_container_codes, check_plate_codes, i as country_i)
from mapping import (CROP_CODES_FROM_TEXT, CROP_OBS_NA, FARM_LEVEL, KEY_BLANK_STOCK_WITHHELD,
                     KEY_CROP_FROM_TEXT, KEY_HARVEST_DISPOSITIONS, KEY_HARVEST_TO_DATE,
                     KEY_HH_CROP_SALE, KEY_SOLD_KG, KEY_SURVEY_KG, _blank_stock_pairs,
                     _crop_household_ids, _crop_plot_ids, _crop_row_observations,
                     _crop_tables, _dispositions, _s16d_quantity, _served_units,
                     derive_blank_stock_total_withheld, derive_sold_kg_estimate,
                     derive_survey_kg_estimate)

T = '2021-22'
UNIT_NA = 'Unknown'
CONDITION_NA = 'unknown_condition'
SOURCE = '../Data/Panel/s16c_me_bfa2021.dta'
INDEX = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']


def _same(a, b):
    """Equal totals, up to the order floating-point sums were taken in."""
    return abs(float(a) - float(b)) <= 1e-9 * max(1.0, abs(float(b)))


def _fold_table():
    """harmonize_crop_condition_ehcvm1, strictly: the same five codes and labels as 2018-19."""
    table = get_categorical_mapping(tablename='harmonize_crop_condition_ehcvm1', idxvars='Code',
                                    **{'Preferred Label': 'Preferred Label'})
    table = {int(code): token for code, token in table.items()}
    assert sorted(table) == [1, 2, 3, 4, 5], f'harmonize_crop_condition_ehcvm1: {table}'
    return table


def _conditions(codes, field):
    """A state answer by code through the fold table.  A code outside it is refused,
    not served as the sentinel; a blank stays NA here."""
    table = _fold_table()
    num = pd.to_numeric(codes, errors='coerce')
    outside = num.notna() & ~num.isin(list(table))
    assert not outside.any(), f'{field}: {int(outside.sum())} code(s) outside the table'
    return crop_condition_codes(num, table)


def _stamp(frame, mask, key):
    out = frame.copy()
    derivation = out['Derivation'].astype('string').copy()
    derivation[mask] = pd.array([union_keys((value, key)) for value in derivation[mask]],
                                dtype='string')
    out['Derivation'] = derivation
    return out


src = get_dataframe(SOURCE, convert_categoricals=True)
codes = get_dataframe(SOURCE, convert_categoricals=False)
rec = get_dataframe('../Data/Panel/s16d_me_bfa2021.dta', convert_categoricals=True)
rec_codes = get_dataframe('../Data/Panel/s16d_me_bfa2021.dta', convert_categoricals=False)
RAW_VALUE_SOLD = pd.to_numeric(rec_codes['s16dq06'], errors='coerce').sum()

crop_table, unit_table = _crop_tables(src, codes, rec, rec_codes)
# One code table serves the harvest, the sale and all four dispositions.
unit_codes = pd.Series(list(unit_table))
served_units = _served_units(unit_codes, unit_table)
check_plate_codes(unit_codes, served_units)
check_harvest_container_codes(unit_codes, served_units)
# The zero-based row of the held release, taken before any filter (GH #1360).
observations = _crop_row_observations(len(codes), SOURCE, script_path=__file__)
observations.index = codes.index

keep = codes['s16cq04'].notna().to_numpy()
src, codes, observations = src[keep], codes[keep], observations[keep]
assert not codes[['s16cq02', 's16cq03']].isna().any(axis=None), 'a crop row with no plot'
hh = _crop_household_ids(codes)
assert (hh == pd.Series([country_i(pd.Series([g, m])) for g, m in
                         zip(codes['grappe'], codes['menage'])], index=codes.index)).all(), \
    'crop_production 2021-22: the household id drifted from burkina_faso.i'
harvest = pd.DataFrame({
    'i': hh.to_numpy(),
    'plot_id': _crop_plot_ids(codes).astype(str).to_numpy(),
    'production_obs': observations.to_numpy(),
    # The crop CODE while sales and totals are attached; replaced by its label below.
    'crop': pd.to_numeric(codes['s16cq04']).astype('int64').astype('string').to_numpy(),
    'u': _served_units(codes['s16cq16b'], unit_table).to_numpy(),
    'Quantity': pd.to_numeric(codes['s16cq16a'], errors='coerce').to_numpy(),
    # The line's kilograms, a TOTAL and not a factor per unit (GH #1722).
    'Quantity_kg': derive_survey_kg_estimate(codes['s16cq16c'], codes['s16cq16a']).to_numpy(),
    'intercropped': src['s16cq07'].astype('string').str.strip().map(
        {'Association de cultures': True, 'Pure': False}).astype('boolean').to_numpy(),
    'finished': src['s16cq11'].astype('string').to_numpy(),
    'condition': _conditions(codes['s16cq16d'], 's16cq16d').fillna(CONDITION_NA).to_numpy(),
    'condition_native': crop_condition_labels(src['s16cq16d']).to_numpy(),
})

rec_codes = hh_crop_records(rec_codes)
rec_codes = rec_codes[rec_codes['s16dq01'].notna()]
rec = rec.loc[rec_codes.index]
is_sale = is_crop_sale(_s16d_quantity(rec_codes['s16dq05a']), rec_codes['s16dq06']).to_numpy()
sold, sold_codes = rec[is_sale], rec_codes[is_sale]
sales = pd.DataFrame({
    'i': _crop_household_ids(sold_codes).to_numpy(),
    'crop': pd.to_numeric(sold_codes['s16dq01']).astype('int64').astype('string').to_numpy(),
    'Quantity_sold': _s16d_quantity(sold_codes['s16dq05a']).to_numpy(),
    'Unit_sold': _served_units(sold_codes['s16dq05b'], unit_table).to_numpy(),
    'Value_sold': pd.to_numeric(sold_codes['s16dq06'], errors='coerce').to_numpy(),
})
# The sale's own state (GH #1528) and kilograms (GH #1722, a TOTAL), carried on whichever
# row the sale lands on.
sale_state = pd.DataFrame({
    'i': sales['i'].to_numpy(), 'crop': sales['crop'].to_numpy(),
    'Condition_sold': _conditions(sold_codes['s16dq05d'], 's16dq05d').to_numpy(),
    'condition_sold_native': crop_condition_labels(sold['s16dq05d']).to_numpy(),
    'Quantity_sold_kg': derive_sold_kg_estimate(sold_codes['s16dq05c'], sold_codes['s16dq05a'],
                                                sold_codes['s16dq06']).to_numpy(),
})
lines = harvest.groupby(['i', 'crop']).size()
assert sales.set_index(['i', 'crop']).index.isin(lines.index).all(), \
    'crop_production 2021-22: a sale with no s16c line of its crop code'

df = derive_hh_crop_sale_attachment(harvest, sales, KEY_HH_CROP_SALE)
carries = (df['Quantity_sold'].notna() | df['Value_sold'].notna()).to_numpy()
df = df.merge(sale_state, on=['i', 'crop'], how='left', validate='many_to_one')
for col in ('Condition_sold', 'condition_sold_native'):
    df[col] = df[col].astype('string').where(carries, pd.NA)
df['Quantity_sold_kg'] = df['Quantity_sold_kg'].astype('float64').where(carries)
recorded = pd.to_numeric(df['Quantity'], errors='coerce').astype('float64').sum()
df = stamp_harvest_to_date(df, KEY_HARVEST_TO_DATE)
# A line's kilograms on an unfinished line are harvest-to-date, as its Quantity is, and are
# never served there without that key (GH #1722, "kept labelled harvest-to-date").
open_kg = (df['finished'].astype('string').str.strip().eq('Non').fillna(False).to_numpy()
           & df['Quantity_kg'].notna().to_numpy())
to_date = df['Derivation'].astype('string').str.contains(
    KEY_HARVEST_TO_DATE, regex=False).fillna(False).to_numpy()
assert not (open_kg & ~to_date).any(), \
    'crop_production 2021-22: unfinished kilograms without harvest-to-date'
df = derive_hh_crop_harvest_total(df, _dispositions(rec, rec_codes, unit_table),
                                  KEY_HARVEST_DISPOSITIONS)
# GH #2202: the totals a stock answered Oui with no amount withholds, keyed on their row.
df = derive_blank_stock_total_withheld(
    df, _dispositions(rec, rec_codes, unit_table, withhold_blank_stock=False),
    _blank_stock_pairs(rec_codes), KEY_BLANK_STOCK_WITHHELD)
df = df.drop(columns='finished')
# A Farm-level row is no s16c line: it carries the canonical sentinel.
farm = df['plot_id'].eq(FARM_LEVEL).fillna(False).to_numpy()
df['production_obs'] = df['production_obs'].astype('string').where(~farm, CROP_OBS_NA)

# Conservation: every sale is on exactly one served row, unchanged; no recorded harvest moved.
on_a_row = df[df['Quantity_sold'].notna() | df['Value_sold'].notna()]
assert len(on_a_row) == len(sales), 'crop_production 2021-22: a sale moved or doubled'
assert _same(on_a_row['Value_sold'].sum(), sales['Value_sold'].sum())
assert _same(on_a_row['Quantity_sold'].sum(), sales['Quantity_sold'].sum())
# Every served sold kilogram is on its sale's row, and on no other row.
assert int(df['Quantity_sold_kg'].notna().sum()) == int(sale_state['Quantity_sold_kg'].notna().sum())
assert _same(on_a_row['Quantity_sold_kg'].sum(), sale_state['Quantity_sold_kg'].sum()), \
    'crop_production 2021-22: a sold kilogram moved'
assert _same(df['Quantity_sold_kg'].sum(), derive_sold_kg_estimate(
    rec_codes['s16dq05c'], rec_codes['s16dq05a'], rec_codes['s16dq06']).sum()), \
    'crop_production 2021-22: Quantity_sold_kg is not the eligible s16dq05c sum'
# The raw file's whole s16dq06 column, before any filter, is what the table serves.
assert _same(df['Value_sold'].sum(), RAW_VALUE_SOLD), \
    'crop_production 2021-22: Value_sold is not the s16d sum'
# Every answered sale state is on its sale's row, and on no other row.
assert int(df['condition_sold_native'].notna().sum()) == int(
    sale_state['condition_sold_native'].notna().sum()), 'crop_production 2021-22: a sold state moved'
derived = df['Derivation'].astype('string').str.contains(
    KEY_HARVEST_DISPOSITIONS, regex=False).fillna(False).to_numpy()
assert _same(pd.to_numeric(df.loc[~derived, 'Quantity'], errors='coerce').sum(), recorded), \
    'crop_production 2021-22: a recorded harvest moved'
# A derived harvest has no recorded kilograms, and no kilograms moved or doubled.
assert df.loc[derived, 'Quantity_kg'].isna().all(), 'crop_production 2021-22: a derived row with kilograms'
assert _same(df['Quantity_kg'].sum(), harvest['Quantity_kg'].sum()), \
    'crop_production 2021-22: kilograms moved'
df = _stamp(df, df['Quantity_kg'].notna().to_numpy(), KEY_SURVEY_KG)
df = _stamp(df, df['Quantity_sold_kg'].notna().to_numpy(), KEY_SOLD_KG)

# The crop label, and the key of a label read from the roster text (mapping.py).
from_text = df['crop'].astype(int).isin(list(CROP_CODES_FROM_TEXT)).to_numpy()
df = _stamp(df, from_text, KEY_CROP_FROM_TEXT)
df['crop'] = pd.array([crop_table[int(c)] for c in df['crop']], dtype='string')

for col in ('Quantity', 'Quantity_kg', 'Quantity_sold', 'Quantity_sold_kg', 'Value_sold'):
    df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
df['harvest_month'] = pd.array([pd.NA] * len(df), dtype='Float64')
df['intercropped'] = df['intercropped'].astype('boolean')
df['t'] = T
df['u'] = df['u'].astype('string').fillna(UNIT_NA)
df['condition'] = df['condition'].astype('string').fillna(CONDITION_NA)
for col in ('crop', 'Unit_sold', 'Derivation', 'condition_native', 'Condition_sold',
            'condition_sold_native', 'production_obs'):
    df[col] = df[col].astype('string')
# `str`, as the 2018-19 builder writes it: a different dtype here would retype the
# 2018-19 rows of the concatenated country table (measured: str -> string).
df['plot_id'] = df['plot_id'].astype(str)
# The 2018-19 contract: a sold unit is NA, never the sentinel.
df['Unit_sold'] = df['Unit_sold'].where(df['Unit_sold'] != UNIT_NA, pd.NA)
df = df.set_index(INDEX)[
    ['Quantity', 'Quantity_kg', 'Quantity_sold', 'Quantity_sold_kg', 'Value_sold', 'Unit_sold',
     'harvest_month', 'intercropped',
     'condition_native', 'Condition_sold', 'condition_sold_native', 'Derivation']]
df = add_emc_plate_kg(df)
df = add_harvest_container_kg(df)  # GH #1976, harvest only

# THE GUARD.  The declared index is unique, so the framework collapses nothing.  On the
# key WITHOUT production_obs, two pairs of s16c lines repeat (measured: 2 groups, 4 rows);
# a keyed row -- a sale, a derived or recorded harvest, a text-derived label -- may never
# sit in such a group, and a group may never carry a quantity, so no consumer that groups
# on the plot-crop key can sum a derived value with another line's.
assert df.index.is_unique, 'crop_production 2021-22 repeats a served key'
lines_key = df.index.droplevel('production_obs')
dup = lines_key.duplicated(keep=False)
keyed = df['Derivation'].notna().to_numpy()
assert not (dup & keyed).any(), 'crop_production 2021-22: a keyed row shares its plot-crop key'
assert df.loc[dup, ['Quantity', 'Quantity_kg', 'Quantity_sold', 'Quantity_sold_kg']].isna().all(
    axis=None), 'crop_production 2021-22: a repeated plot-crop line carries a quantity'
assert int(dup.sum()) <= 4, f'crop_production 2021-22: {int(dup.sum())} rows repeat a plot-crop key'
assert len(df) >= len(src), 'crop_production 2021-22 lost a source row'
to_parquet(df, 'crop_production.parquet')

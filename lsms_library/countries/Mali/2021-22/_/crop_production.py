"""Build crop_production for Mali EHCVM 2021-22 (GH #824, option (d)).

The instrument splits the module 2018-19 kept together:

  s16c_me_mli2021.dta  one row per (field, parcel, crop).  Quantity = s16cq16a,
                       u = s16cq16b, filled on 309 of 7,247 rows: 287 of 2,010
                       unfinished harvests and 22 of 5,237 finished ones.
  s16d_me_mli2021.dta  one row per (household, crop), no plot.  Quantity_sold =
                       s16dq05a, Unit_sold = s16dq05b, Value_sold = s16dq06.
                       Unlike Niger's, this file does not repeat its lines: 5,068
                       rows on 5,068 keys.

A SALE is a record with a positive s16dq05a or s16dq06: 1,140, of 5,068.  The
other 3,928 records answer s16dq04 'Non' and hold no quantity, unit or value:
each is 0 sold on every served row of its household's crop, with Sale_response =
gate-no (GH #2847, ruling 2026-12-31; until then they served nothing).

A sale goes on the household's single harvest row for the crop where there is
exactly one (1,070; the Niger 2021-22 rule after GH #1360, and the key
Mali::crop_production::hh-crop-sale-single-row).  Otherwise it
goes on ONE row with plot_id = 'Farm-level' (70: 58 of crops on two rows and 12
on three or more).  No sale is split, summed or dropped.  s16dq05c is an equivalent
TOTAL in kg, so KgFactor_sold stays NA; it is served as Quantity_sold_kg and rides
with the sale (GH #1560, ruling @ligon 2026-11-12, "Treat 2021 as totals"), with a 0
beside a positive sold quantity (4 rows) NA.

THE SURVEY'S KILOGRAMS (GH #1436, ruling 2026-11-04).  Quantity_kg is s16cq16c, the
instrument's "Estimation Quantite totale UML en kg", on the 306 of the 309 rows with a
recorded quantity that state more than 0 kg, keyed
Mali::crop_production::survey-kg-estimate.  A derived harvest has none:
s16d's kg column is on the sale alone, and s16dq02c / s16dq03c / s16dq13c are the state.

THE HARVEST (GH #1437, ruling 2026-11-04).  The instrument sends a finished harvest
to the quantity, and the file has it on 22 of 5,237.  Where every s16c row of a
household's crop is finished, none records a quantity, and the s16d dispositions
(consumed, given, sold, in stock) share one unit, their sum is the harvest, keyed
Mali::crop_production::harvest-from-dispositions, on the single row or on the crop's
one Farm-level row.  A crop whose dispositions span units stays NA: no factor exists.
A recorded Quantity on an unfinished row is served as recorded, keyed
Mali::crop_production::harvest-to-date, a window and not a season.

THE STATE (GH #1436).  condition is s16cq16d, "Etat du produit", by code through
harmonize_crop_condition_ehcvm1, and condition_native the answer as recorded.  The file
states it on exactly the 309 rows with a Quantity.  Every other row carries the sentinel,
and that includes a derived harvest: its dispositions have states of their own in s16d,
not read as a harvest state here, and they fold differently on 166 of the 3,360 totals (derivations.yml).

The sale's own s16dq05d answer is Condition_sold plus condition_sold_native
(GH1528), including on a Farm-level sale row. It supplies no harvest state.

See mali.py, "crop_production: the EHCVM waves".
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from mali import (derive_hh_crop_harvest_total, derive_hh_crop_sale_attachment,
                  derive_survey_kg_estimate, ehcvm_crop_condition_labels, ehcvm_crop_conditions,
                  ehcvm_crop_sold_conditions, ehcvm_sold_kilograms,
                  ehcvm_crop_labels, ehcvm_dispositions, ehcvm_household_ids,
                  ehcvm_intercropped, ehcvm_is_sale, ehcvm_plot_ids, ehcvm_unit_labels,
                  finish_ehcvm_crop_production, sale_gate, sale_harvest_unfinished,
                  serve_sale_answers,
                  stamp_harvest_to_date,
                  stamp_sold_kg_estimate, stamp_survey_kg_estimate)

src = get_dataframe('../Data/s16c_me_mli2021.dta', convert_categoricals=True)
src_codes = get_dataframe('../Data/s16c_me_mli2021.dta', convert_categoricals=False)
harvest = pd.DataFrame({
    'i':            ehcvm_household_ids(src, wave='2021-22').astype('string').values,
    'plot_id':      ehcvm_plot_ids(src).values,
    'crop':         ehcvm_crop_labels(src['s16cq04']).values,
    'u':            ehcvm_unit_labels(src['s16cq16b']).values,
    'condition':    ehcvm_crop_conditions(src_codes['s16cq16d']).values,
    'condition_native': ehcvm_crop_condition_labels(src['s16cq16d']).values,
    'Quantity':     src['s16cq16a'].values,
    # A total for the line, not a factor per unit (GH #1436).
    'Quantity_kg':  derive_survey_kg_estimate(src['s16cq16c'], src['s16cq16a']).values,
    'intercropped': ehcvm_intercropped(src['s16cq07']).values,
    'finished':     src['s16cq11'].values,
})

records = get_dataframe('../Data/s16d_me_mli2021.dta', convert_categoricals=True)
records_codes = get_dataframe('../Data/s16d_me_mli2021.dta', convert_categoricals=False)
sold = records[ehcvm_is_sale(records['s16dq05a'], records['s16dq06'])]
sales = pd.DataFrame({
    'i':             ehcvm_household_ids(sold, wave='2021-22').astype('string').values,
    'crop':          ehcvm_crop_labels(sold['s16dq01']).values,
    'Quantity_sold': pd.to_numeric(sold['s16dq05a'], errors='coerce').values,
    # 16D.05c, the sale's kilograms, served as a TOTAL (GH #1560, ruling 2026-11-12).
    'Quantity_sold_kg': ehcvm_sold_kilograms(records_codes.loc[sold.index, 's16dq05c'],
                                             sold['s16dq05a']).values,
    'Unit_sold':     ehcvm_unit_labels(sold['s16dq05b']).values,
    'Value_sold':    pd.to_numeric(sold['s16dq06'], errors='coerce').values,
    'Condition_sold': ehcvm_crop_sold_conditions(
        records_codes.loc[sold.index, 's16dq05d']).values,
    'condition_sold_native': ehcvm_crop_condition_labels(sold['s16dq05d']).values,
})

# Transport each own sale answer through the existing placement, without
# changing EAC-I/default sale columns or any attachment gate (ledger1528 §4).
df = derive_hh_crop_sale_attachment(
    harvest, sales, columns=['Quantity_sold', 'Quantity_sold_kg', 'Unit_sold', 'Value_sold',
                             'Condition_sold', 'condition_sold_native'])

# Conservation: every sale record is on exactly one served row, unchanged.
on_a_row = df[df['Quantity_sold'].notna() | df['Value_sold'].notna()]
assert len(on_a_row) == len(sales), 'crop_production 2021-22: a sale moved or doubled'
assert on_a_row['Value_sold'].sum() == sales['Value_sold'].sum()
assert on_a_row['Quantity_sold'].sum() == sales['Quantity_sold'].sum()
# Every sold kilogram is on its sale's row, and no sold kilogram is anywhere else: s16d
# holds no positive s16dq05c on a record that is not a sale (GH #1560).
assert on_a_row['Quantity_sold_kg'].sum() == sales['Quantity_sold_kg'].sum()
assert df['Quantity_sold_kg'].sum() == pd.to_numeric(
    records_codes['s16dq05c'], errors='coerce').sum(), 'crop_production 2021-22: sold kg moved'

recorded = pd.to_numeric(df['Quantity'], errors='coerce').astype('float64').sum()
df = stamp_harvest_to_date(df)
df = derive_hh_crop_harvest_total(df, ehcvm_dispositions(records, wave='2021-22'))

# Nothing recorded moved: every other Quantity is the file's.
derived = df['Derivation'].astype('string').str.contains(
    'harvest-from-dispositions', regex=False).fillna(False)
assert df.loc[~derived, 'Quantity'].sum() == recorded, 'crop_production 2021-22: a recorded harvest moved'

# A derived harvest has no recorded kilograms, and no kilograms were moved or doubled.
assert df.loc[derived, 'Quantity_kg'].isna().all(), 'crop_production 2021-22: a derived row with kilograms'
assert df['Quantity_kg'].sum() == src['s16cq16c'].sum(), 'crop_production 2021-22: kilograms moved'
df = stamp_survey_kg_estimate(df)
# The sale's kilograms are the same "Estimation": the sibling key (ruling 2026-11-12 (c)).
df = stamp_sold_kg_estimate(df)

df = finish_ehcvm_crop_production(df, '2021-22')


# GH #2847 (rulings D1, D2 of 2026-12-31; replaces the 2026-11-04 ruling).  s16d
# answers per household and crop (16D.04, "2=Non -> 16D.12"): a 'Non' is 0 sold on
# EVERY served row of that crop, Sale_response = gate-no, and no row is added.  A crop
# with no s16d record keeps NA and no marker.
# A 'Non' on a crop with an unfinished s16c line (16C.11) is no sale to date.
gate_keys = pd.DataFrame({'i': ehcvm_household_ids(records, wave='2021-22').astype('string').values,
                          'crop': ehcvm_crop_labels(records['s16dq01']).values})
df = serve_sale_answers(
    df, gate_keys,
    sale_gate(records['s16dq04']), quantity=records['s16dq05a'], value=records['s16dq06'],
    on=['i', 'crop'],
    unfinished=sale_harvest_unfinished(gate_keys, harvest[['i', 'crop']], src['s16cq11']))

assert len(df) >= len(src), 'crop_production 2021-22 lost a source row'
to_parquet(df, 'crop_production.parquet')

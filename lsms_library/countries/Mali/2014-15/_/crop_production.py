"""Build crop_production (item-level harvest) for Mali EACI 2014-15.

Sources (post-harvest, passage 2 / cultivation, passage 1):
  - EACIS3A_p2.dta   seasonal-crop harvest roster (one row per plot-crop)
  - EACIS3B_p2.dta   perennial-tree roster (one row per HH-tree; no field grid)
  - EACICULTURE_p1.dta (s1c) cultivation roster -> planting month + intercrop

Grain: (t, i, plot_id, crop), with `condition` the sentinel on every row.
plot_id = "{field}_{parcel}" (s3aq01_s3aq02) for
seasonal crops; 'Farm-level' for perennial trees (GH #1476).  Reported,
item-level columns only — Quantity / u / Quantity_sold / Unit_sold / Value_sold /
months_harvested / planting_month / harvest_month / intercropped /
perennial, plus Derivation on the tree rows.  No harvest_kg / yield / share
/ main_crop (those are transformations over these rows).

Variable map (Stata labels and the 2014-15 PH questionnaire, sections 3A/3B):
  field=s3aq01 parcel=s3aq02 crop=s3aq03b harvest_qty=s3aq08a unit=s3aq08b
  sold_y/n=s3aq22 sold_qty=s3aq23a SOLD UNIT=s3aq23b sold_value=s3aq24
  harvest_month=s3aq07b
  perennial: crop=s3bq01 still_prod=s3bq03 months_harvested=s3bq09
             harvest_qty PER HARVEST MONTH=s3bq10a unit=s3bq10b
             sold_qty PER HARVEST MONTH=s3bq13a SOLD UNIT=s3bq13b
             sold_value=s3bq14 (printed and in the manual: "montant total")
             (served: Quantity = s3bq10a x s3bq09, the 12-month harvest;
             Quantity_sold = s3bq13a and Value_sold = s3bq14 AS RECORDED)
  cultivation: field=s1cq01 parcel=s1cq02 crop=s1cq03 plant_month=s1cq11b
             intercrop=s1cq05 (Pure / Association de cultures)

The sold unit (GH #824).  3A.23 asks the quantity sold "en UML de la colonne
suivante" -- its own unit, s3aq23b, on the same 11-label set as the harvest
unit s3aq08b -- and 3B.13 likewise (s3bq13b).  Both are carried as
``Unit_sold`` (canonicalised through the u table in crop_production_finalize),
NA wherever s3aq22 == 'Non', where the sale is 0 (Sale_response = gate-no, GH #2847).

The tree rows (GH #1267).  Until 2026-10-23 they served Quantity = s3bq09,
the NUMBER OF HARVEST MONTHS.  That was copied from the WB MLI_EACI1.do
("qty=s3bq09 unit=s3bq10b"), which itself computes
``harvest_kg_per = s3bq09 * s3bq10b`` -- months times the unit CODE.  3B DOES
record the harvest: s3bq10a, "Durant ces mois, quelle quantite a ete recoltee
en moyenne chaque mois?", and the sale s3bq13a likewise per month, while the
3B.14 value s3bq14 is printed "montant total de cette vente", and the
enumerator manual (WB catalog 2583, PDF p. 68) asks the enumerator to
"determiner le montant total de la vente"; the price levels put it on the
same footing as the per-month quantity.  Served (rulings @ligon 2026-10-23
on PR #1272, the sale revised after the document search, following the
Ethiopia #1257 precedent): Quantity = s3bq10a x s3bq09, the 12-month harvest
(mali.DERIVATION_TREES, every tree row); Quantity_sold = s3bq13a and
Value_sold = s3bq14 AS RECORDED, not multiplied by the month count -- the key
mali.DERIVATION_TREE_SALES, on tree rows with a positive sale, names the
unsettled window.  The raw answers come back from
Country('Mali').derivation_inputs(key).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

from lsms_library.local_tools import get_dataframe, to_parquet
from lsms_library.country import grain_reports
from lsms_library.datetime_parse import wave_datetime_audit
from eaci_crop_month import eaci_crop_month
from mali import (eaci14_i as mali_i, crop_production_finalize, producing_trees,
                  tree_crop_rows, stamp_tree_derivations, FARM_LEVEL,
                  _crop_labels as crop_labels, sale_gate, serve_sale_answers)

WAVE = '2014-15'


def _hhid(df):
    return df.apply(lambda r: mali_i(pd.Series([r['grappe'], r['menage']])), axis=1)


def _plot(df, fcol, pcol):
    f = df[fcol].astype('Int64').astype('string')
    p = df[pcol].astype('Int64').astype('string')
    return (f + '_' + p).where(f.notna() & p.notna(), pd.NA)


# --- seasonal harvest (s3a) ---
s3a = get_dataframe('../Data/EACIS3A_p2.dta').copy()
s3a['i'] = _hhid(s3a)
seasonal = pd.DataFrame({
    't': WAVE,
    'i': s3a['i'],
    'plot_id': _plot(s3a, 's3aq01', 's3aq02'),
    'crop': s3a['s3aq03b'],
    'u': s3a['s3aq08b'],
    'Quantity': s3a['s3aq08a'],
    'Quantity_sold': s3a['s3aq23a'],
    'Unit_sold': s3a['s3aq23b'],
    # FIELD kg per sold unit, not the tree module's sometimes-total kg.
    'KgFactor_sold': pd.to_numeric(s3a['s3aq23c'], errors='coerce'),
    # Preserve the baseline recorded field value. Additional value masks
    # are a separate decision, outside this window correction (task ledger).
    'Value_sold': s3a['s3aq24'],
    'harvest_month': eaci_crop_month(s3a['s3aq07b'], WAVE, 's3aq07b'),
    'planting_month': pd.NA,
    'intercropped': pd.NA,
    'perennial': False,
})
# s3aq22 == 'Non' (3A.22, "2=Non -> 3A.29"): 0 sold, written after the collapse
# by mali.serve_sale_answers (GH #2847), which also marks every row.
# --- planting month + intercrop from cultivation roster (s1c) ---
s1c = get_dataframe('../Data/EACICULTURE_p1.dta').copy()
s1c['i'] = _hhid(s1c)
cult = pd.DataFrame({
    'i': s1c['i'],
    'plot_id': _plot(s1c, 's1cq01', 's1cq02'),
    'crop': s1c['s1cq03'],
    'planting_month': eaci_crop_month(s1c['s1cq11b'], WAVE, 's1cq11b'),
    'intercropped': s1c['s1cq05'].astype('string').str.strip()
                       .map({'Pure': False, 'Association de cultures': True}),
})
cult = cult.dropna(subset=['plot_id', 'crop'])
cult = cult.drop_duplicates(subset=['i', 'plot_id', 'crop'], keep='first')

seasonal = seasonal.drop(columns=['planting_month', 'intercropped']).merge(
    cult, on=['i', 'plot_id', 'crop'], how='left')

# --- perennial trees (s3b): no field grid -> plot = 'Farm-level', perennial=True
# The canonical structural sentinel (GH #1476): a NULL here is a deferred silent
# deletion, because `groupby` drops NaN keys. ---
# s3b is a FIXED tree roster: every HH gets a row per possible species, with
# s3bq03 == 'Non' for trees it does not have/produce (3416 placeholder rows
# with no harvest).  Keep only s3bq03 == 'Oui' (currently producing) — the
# 358 rows that carry an actual harvest, matching WB `drop if s3bq03==2`.
# The measured columns come from mali.tree_crop_rows, which calls the
# registered derivations mali.derive_tree_twelve_month_total and
# mali.derive_tree_sale_window -- so the registry and the build cannot
# drift: Quantity = s3bq10a x s3bq09 (the per-month harvest times months
# harvested; missing codes masked before the product), Quantity_sold =
# s3bq13a and Value_sold = s3bq14 as recorded (missing codes masked),
# months_harvested = s3bq09.
s3b = producing_trees(get_dataframe('../Data/EACIS3B_p2.dta').copy(), WAVE)
s3b['i'] = _hhid(s3b)
perennial = pd.DataFrame({
    't': WAVE,
    'i': s3b['i'],
    'plot_id': FARM_LEVEL,
    'crop': s3b['s3bq01'],
    'harvest_month': pd.NA,
    'planting_month': pd.NA,
    'intercropped': pd.NA,
    'perennial': True,
}).join(tree_crop_rows(s3b, WAVE))

df = pd.concat([seasonal, perennial], ignore_index=True)
df = crop_production_finalize(df)
# Stamp AFTER the collapse (CLAUDE.md "Derived Values", registering step 3):
# the harvest key on every tree row, the sale-window key beside it on a tree
# row with a positive sale.
df['Derivation'] = stamp_tree_derivations(df)

# GH #2847 (rulings D1, D2 of 2026-12-31): a line answering s3aq22 'Non' with no
# amount is 0 sold, Sale_response = gate-no; every other row says what the file
# holds.  The gate is on the harvest line, so the key is the served field row.
# Tree rows (3B) have no gate: their own amounts, reported or blank.
df = serve_sale_answers(
    df, pd.DataFrame({'i': s3a['i'], 'plot_id': _plot(s3a, 's3aq01', 's3aq02'),
                      'crop': crop_labels(s3a['s3aq03b'])}),
    sale_gate(s3a['s3aq22']), quantity=s3a['s3aq23a'], value=s3a['s3aq24'],
    on=['i', 'plot_id', 'crop'],
    where=~df['perennial'].fillna(False).to_numpy(dtype=bool), sentinels=True,
    # 3A.05 "Avez vous fini la récolte?" Non: a 'Non' to 3A.22 there is no sale to date.
    unfinished=s3a['s3aq05'].astype('string').str.strip().eq('Non').fillna(False).to_numpy())

assert len(df) > 0, "crop_production 2014-15 produced no rows"
assert df.index.is_unique, "Non-unique (t, i, plot, crop, condition) in crop_production 2014-15"

to_parquet(df, 'crop_production.parquet',
           grain_audit=grain_reports('Mali', 'crop_production'),
           datetime_audit=wave_datetime_audit('Mali', 'crop_production', WAVE))

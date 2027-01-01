"""Build crop_production for Benin EHCVM 2021-22 (GH #1697).

The instrument splits the module 2018-19 kept together:

  s16c_me_ben2021.dta  one row per (field, parcel, crop), 8,934, unique.  Harvest
                       s16cq16a, unit s16cq16b, state s16cq16d, filled on 381 rows: 324
                       of the 970 unfinished harvests and 57 of the 7,964 finished ones.
  s16d_me_ben2021.dta  one record per (household, crop), no plot, repeated once per harvest
                       line (627 exact repeats of 8,328, removed).  A SALE is a record
                       with a positive s16dq05a or s16dq06: 5,064 of 7,701.

So Benin has Mali's shape (GH #1437) and not Togo's: the instrument sends a finished
harvest to the quantity (16C.11, PDF p. 87), and the file has it on 57 of 7,964.

THE HARVEST, on the ruling for that shape (GH #1437, @ligon 2026-11-04).  Where every s16c
row of a household's crop is finished, none records a quantity, and the s16d dispositions
(consumed, given, sold, in stock) share one unit, their sum is the harvest, keyed
Benin::crop_production::harvest-from-dispositions, on the single row or on the crop's one
Farm-level row.  A crop whose dispositions span units stays NA: no factor exists.  The
ruling names Mali and Burkina Faso; that it reaches Benin is flagged for confirmation in
the PR, and this step is one commit.

SALES take option (d), as ruled for Mali 2021-22 (GH #824, @ligon 2026-11-03).  One harvest
row for the crop: the sale goes on it, keyed Benin::crop_production::hh-crop-sale-single-row.
More: one row with plot_id = 'Farm-level', u = 'Unknown'.  No sale is split, summed or
dropped.

THE CROP IS READ BY CODE: s16dq01 labels only codes 1-47 and 65 (mapping.crop_labels).

A recorded harvest of an unfinished crop (324 rows) is served as recorded, keyed
Benin::crop_production::harvest-to-date: a part of the season.

u is s16cq16b, in the same vocabulary as the sold unit s16dq05b; a missing unit is
`Unknown`.  Neither s16cq16c nor s16dq05c is served: the questionnaire asks the kilograms of
ONE unit and the label says a total, and the file holds both shapes.

KILOGRAMS (GH #2767, ruling @ligon 2026-12-31).  Quantity and u are never changed.
Quantity_kg / Quantity_sold_kg are filled only where the household's own sale price shows
the number is kilograms; an impossible harvest or sale carries a key in Derivation and is
served no kilograms.  The rule is benin.derive_harvest_units.

condition is s16cq16d, read by code through this wave's own three-code table, with the
answer as recorded in condition_native (GH #1436).  A blank state is `unknown_condition` and
NA, as is a Farm-level row, whose sale state is out of scope (GH #1462).
"""
import sys

sys.path.append('../../_/')
import pandas as pd

import lsms_library.local_tools as tools
from lsms_library.local_tools import to_parquet
from benin import derive_harvest_units, plot_areas
from mapping import ID_PREFIX, crop_rows

UNIT_NA = 'Unknown'
CONDITION_NA = 'unknown_condition'
WAVE = '2021-22'


def _conditions(codes):
    """The canonical token of each s16cq16d code.  Strict: a missing table must not
    serve every row as the sentinel."""
    table = tools.get_categorical_mapping(
        tablename='harmonize_crop_condition_ehcvm2', idxvars='Code', dirs=['./'],
        **{'Preferred Label': 'Preferred Label'})
    table = {int(code): token for code, token in table.items()}
    assert sorted(table) == [1, 2, 3], f'harmonize_crop_condition_ehcvm2: {table}'
    return pd.to_numeric(codes, errors='coerce').astype('Int64').map(table).astype('string')


# Named here as literals: the cache hash finds a script's source files in its text.
CROPS, PARCELS = '../Data/s16c_me_ben2021.dta', '../Data/s16a_me_ben2021.dta'

df, lines = crop_rows(CROPS, lambda labels, codes: {
    'condition': _conditions(codes['s16cq16d']).values,
    'condition_native': labels['s16cq16d'].astype('string').str.strip().values,
})
# Kilograms where the number is one, and none where the harvest is impossible (GH #2767).
df = derive_harvest_units(df, plot_areas(PARCELS, ID_PREFIX))

for col in ('Quantity', 'Quantity_sold', 'Value_sold'):
    df[col] = pd.to_numeric(df[col], errors='coerce').astype('Float64')
df['harvest_month'] = pd.array([pd.NA] * len(df), dtype='Float64')
df['intercropped'] = df['intercropped'].astype('boolean')
df['t'] = WAVE
df['u'] = df['u'].astype('string').fillna(UNIT_NA)
df['condition'] = df['condition'].astype('string').fillna(CONDITION_NA)
for col in ('crop', 'plot_id', 'Unit_sold', 'Derivation', 'condition_native'):
    df[col] = df[col].astype('string')
df = df.set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition'])[
    ['Quantity', 'Quantity_sold', 'Unit_sold', 'Value_sold', 'harvest_month',
     'intercropped', 'condition_native', 'Quantity_kg', 'Quantity_sold_kg', 'Derivation']]

assert df.index.is_unique, 'crop_production 2021-22 repeats a key'
assert len(df) >= lines, 'crop_production 2021-22 lost a source row'
to_parquet(df, 'crop_production.parquet')

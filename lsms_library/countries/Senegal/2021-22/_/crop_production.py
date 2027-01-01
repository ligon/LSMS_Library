"""Senegal 2021–22 crop harvests and sales (#2747, ledger §§2–6).

16C names the plot and the harvest, 16D gives household-crop dispositions.
Use crop codes to match them. A household-crop amount goes on the single
16C row or on one Farm-level row shared by its sale and any derived total.
Keep both source paths literal for Wave._input_hash.
"""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import pandas as pd

from lsms_library.derivations import union_keys
from lsms_library.ehcvm import (
    FARM_LEVEL,
    crop_condition_codes,
    derive_hh_crop_harvest_total,
    derive_hh_crop_sale_attachment,
    stamp_harvest_to_date,
)
from lsms_library.local_tools import get_categorical_mapping, to_parquet
from mapping import (
    KEY_HARVEST_DISPOSITIONS,
    KEY_HARVEST_TO_DATE,
    KEY_HH_CROP_SALE,
    KEY_SOLD_KG,
    KEY_SURVEY_KG,
    crop_disposition_records,
    crop_harvest_lines,
    crop_labels,
    crop_sales,
    harvest_dispositions,
)

WAVE = '2021-22'
PAIR = ['i', 'crop']
PLOT = PAIR + ['plot_id']
SALE_COLUMNS = ['Quantity_sold', 'Unit_sold', 'Value_sold', 'Quantity_sold_kg']


def _conditions(codes):
    """16C.16d has three answers, each with a separate canonical token."""
    table = get_categorical_mapping(
        tablename='harmonize_crop_condition_ehcvm2', idxvars='Code',
        dirs=[str(Path(__file__).resolve().parent)],
        **{'Preferred Label': 'Preferred Label'})
    table = {int(code): token for code, token in table.items()}
    if set(table) != {1, 2, 3} or not codes.dropna().isin(table).all():
        raise ValueError('Senegal crop_production: check 2021-22 condition codes')
    return crop_condition_codes(codes, table)


def _stamp(frame, mask, key):
    """Keep all provenance on a row, including a sale and a partial harvest."""
    prior = frame.loc[mask, 'Derivation']
    frame.loc[mask, 'Derivation'] = pd.array(
        [union_keys((value, key)) for value in prior], dtype='string')


def _check_conservation(served, lines, sales):
    """Check answers at their own keys before replacing numeric crop codes."""
    plots = served.loc[served['plot_id'].ne(FARM_LEVEL)].set_index(PLOT)
    original = lines.set_index(PLOT)
    if (not plots.index.is_unique or not original.index.is_unique
            or len(plots) != len(original) or not original.index.isin(plots.index).all()):
        raise ValueError('Senegal crop_production: a harvest line moved')
    plots = plots.reindex(original.index)
    derived = plots['Derivation'].str.contains(KEY_HARVEST_DISPOSITIONS, regex=False, na=False)
    for col in ['Quantity', 'Quantity_kg']:
        got = plots[col].mask(derived) if col == 'Quantity' else plots[col]
        if not got.astype('Float64').equals(original[col].astype('Float64')):
            raise ValueError(f'Senegal crop_production: a recorded {col} changed')
    sold = served.loc[served[SALE_COLUMNS].notna().any(axis=1)].set_index(PAIR)
    expected = sales.set_index(PAIR)
    if (not sold.index.is_unique or not expected.index.is_unique
            or len(sold) != len(expected) or not expected.index.isin(sold.index).all()):
        raise ValueError('Senegal crop_production: a sale moved')
    sold = sold.reindex(expected.index)
    for col in SALE_COLUMNS:
        dtype = 'string' if col == 'Unit_sold' else 'Float64'
        if not sold[col].astype(dtype).equals(expected[col].astype(dtype)):
            raise ValueError(f'Senegal crop_production: a sale changed in {col}')


lines = crop_harvest_lines(WAVE, '../Data/s16c_me_sen2021.dta')
raw, records = crop_disposition_records(WAVE, '../Data/s16d_me_sen2021.dta')
sales = crop_sales(raw, records)
harvest = lines[PLOT + ['u', 'Quantity', 'Quantity_kg', 'intercropped', 'finished']].copy()
harvest['condition'] = _conditions(lines['s16cq16d'])
out = derive_hh_crop_sale_attachment(harvest, sales, KEY_HH_CROP_SALE)

# The shared attachment carries the native sale fields. Place kg only on
# those same rows, once per household-crop, whatever the harvest unit.
carried = out['Quantity_sold'].notna() | out['Value_sold'].notna()
sale_index = pd.MultiIndex.from_frame(out.loc[carried, PAIR])
out['Quantity_sold_kg'] = pd.Series(index=out.index, dtype='float64')
out.loc[carried, 'Quantity_sold_kg'] = (
    sales.set_index(PAIR)['Quantity_sold_kg'].reindex(sale_index).to_numpy())

out = stamp_harvest_to_date(out, KEY_HARVEST_TO_DATE)
# Four unfinished lines report kg alone. The same partial window applies.
kg_only = out['Quantity'].isna() & out['Quantity_kg'].notna()
_stamp(out, kg_only & out['finished'].eq('Non').fillna(False), KEY_HARVEST_TO_DATE)
out = derive_hh_crop_harvest_total(
    out, harvest_dispositions(lines, raw, records), KEY_HARVEST_DISPOSITIONS)
_stamp(out, out['Quantity_kg'].notna(), KEY_SURVEY_KG)
_stamp(out, out['Quantity_sold_kg'].notna(), KEY_SOLD_KG)
_check_conservation(out, lines, sales)

out['t'] = WAVE
out['crop'] = crop_labels(out['crop'])
out['condition'] = out['condition'].astype('string').fillna('unknown_condition')
out['condition_native'] = pd.Series(pd.NA, index=out.index, dtype='string')
out['u'] = out['u'].astype('string').fillna('Unknown')
out['Unit_sold'] = out['Unit_sold'].astype('string')
out['intercropped'] = out['intercropped'].astype('boolean')
out['harvest_month'] = pd.Series(pd.NA, index=out.index, dtype='Float64')
for col in ('Quantity', 'Quantity_kg', 'Quantity_sold', 'Quantity_sold_kg', 'Value_sold'):
    out[col] = out[col].astype('Float64')
out = out.set_index(['t', 'i', 'plot_id', 'crop', 'u', 'condition'])
if not out.index.is_unique:
    raise ValueError('Senegal crop_production: repeated plot-crop key')
to_parquet(out[['Quantity', 'Quantity_kg', *SALE_COLUMNS, 'harvest_month',
                'intercropped', 'condition_native', 'Derivation']], 'crop_production.parquet')

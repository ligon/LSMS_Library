"""Build assets (durable goods) table for Albania 2002.

Source: durables_cl.dta — LONG, one row per (household, durable item INSTANCE).
A household owning 2 refrigerators appears as 2 rows with distinct value/age.
  j     = m3c_q02  (item label, string)
  Age   = m3c_q03  (years since acquired)
  Value = m3c_q05  (current estimated value)
No quantity column is recorded in the source.

We aggregate per (t, i, j) before writing to retain the count and most
recent acquisition as well as the total value across instances.
  Quantity = count of instances (the count IS the quantity owned)
  Value    = sum of instance values
  Age      = min (most recent acquisition)

The household id ``i`` is ``format_id(psu)-format_id(hh)`` as in the
2002 sample and the corrected household roster (GH #340).
"""
import pandas as pd
from lsms_library.local_tools import get_dataframe, format_id, to_parquet


def _instance_totals(rows):
    keys = ['t', 'i', 'j']
    grouped = rows.groupby(keys)
    dtype = rows['Value'].dtype
    if dtype not in ('int8', 'int16', 'int32', 'int64', 'float32', 'float64'):
        # Preserve scalar type inference for e.g. object and nullable arrays.
        value = grouped['Value'].agg(lambda s: s.sum(min_count=1))
    else:
        value = grouped['Value'].sum(min_count=1)
        # GH #905: use the grouped float sum only for singletons. Multiple
        # instances need the original addition order and overflow warnings.
        if dtype.kind == 'f':
            repeated = rows.duplicated(keys, keep=False)
            if repeated.any():
                exact = (rows.loc[repeated].groupby(keys)['Value']
                         .agg(lambda s: s.sum(min_count=1)))
                value.loc[exact.index] = exact
    return pd.DataFrame({
        'Quantity': grouped['j'].size(),
        'Value': value,
        'Age': grouped['Age'].min(),
    })


t = '2002'

df = get_dataframe('../Data/durables_cl.dta')

assets = pd.DataFrame({
    't': t,
    'i': df[['psu', 'hh']].apply(
        lambda r: format_id(r.iloc[0]) + '-' + format_id(r.iloc[1]), axis=1),
    # 41 source rows have no recorded item label; bucket them under a sentinel
    # so they are not silently dropped by groupby(dropna=True) and do not leave
    # a NaN in the j index level.
    'j': df['m3c_q02'].astype('string').fillna('Other/Unspecified'),
    'Age': df['m3c_q03'],
    'Value': df['m3c_q05'],
})

assets = _instance_totals(assets)

to_parquet(assets, 'assets.parquet')

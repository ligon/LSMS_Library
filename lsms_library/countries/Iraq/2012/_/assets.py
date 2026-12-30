#!/usr/bin/env python3
"""Iraq 2012 assets — sum physical instances per (i, j).

The source ``2012ihses18_durables.dta`` records one row per *physical
instance* of a durable, distinguished by ``durable_serial`` (a household
owning two TVs yields two rows with the same ``durable_code``).  The
canonical assets index ``(t, i, j)`` requires uniqueness. The generic
collapse adds only Value. Here we sum Quantity, Value and Purchase Price
independently across serials, keeping all-missing sums missing.

The 2012 wave uses this script and 2006-07 uses YAML. The framework
adds ``t`` when it concatenates the ``(i, j)`` frames.
"""
import pandas as pd

from lsms_library.local_tools import to_parquet, get_dataframe


def _instance_totals(rows):
    keys = ['i', 'j']
    measures = ['Quantity', 'Value', 'Purchase Price']
    rows = rows[keys + measures]
    grouped = rows.groupby(keys)
    if not rows.columns.is_unique:
        # A rename can leave two measures with the same name. Dict agg
        # keeps both, whereas looking up a single Series is ambiguous.
        return grouped.agg({name: lambda s: s.sum(min_count=1) for name in measures})
    repeated = rows.duplicated(keys, keep=False)
    multiple = rows.loc[repeated].groupby(keys) if repeated.any() else None

    # GH #905: sum columns separately. A grouped DataFrame sum can widen
    # every integer column when just one total overflows its source dtype.
    totals = {}
    for name in measures:
        dtype = rows[name].dtype
        if dtype not in ('int8', 'int16', 'int32', 'int64', 'float32', 'float64'):
            # Keep scalar type inference for e.g. object and nullable arrays.
            totals[name] = grouped[name].agg(lambda s: s.sum(min_count=1))
            continue
        total = grouped[name].sum(min_count=1)
        if dtype.kind == 'f' and multiple is not None:
            # Only float singletons can use the grouped result. Repeated
            # serials need the original addition order and overflow warnings.
            exact = multiple[name].agg(lambda s: s.sum(min_count=1))
            total.loc[exact.index] = exact
        totals[name] = total
    result = pd.DataFrame(totals)
    result.columns.name = rows.columns.name
    return result


fn = '../Data/2012ihses18_durables.dta'

df = get_dataframe(fn)

# questid -> i (household), durable_code -> j (item); durable_serial is the
# within-(i, j) physical-instance discriminator we collapse over.
df = df.rename(columns={
    'questid': 'i',
    'durable_code': 'j',
    'q1801': 'Quantity',
    'q1805': 'Value',
    'q1803': 'Purchase Price',
})

# IDs to strings for stable merge keys (matches df_data_grabber/format_id).
df['i'] = df['i'].astype(str)
df['j'] = df['j'].astype(str)

assets = _instance_totals(df)

to_parquet(assets, 'assets.parquet')

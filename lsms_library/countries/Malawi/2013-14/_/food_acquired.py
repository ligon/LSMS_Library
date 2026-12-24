#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
from lsms_library.local_tools import get_dataframe, get_categorical_mapping
from lsms_library.transformations import U_UNKNOWN

import sys
sys.path.append('../../_/')
import pandas as pd
import numpy as np
import json
from malawi import (conversion_table_matching, food_acquired_to_canonical,
                    normalize_food_label, is_other_specify_code,
                    other_specify_to_unknown,
                    recorded_food_lines)

wave = "2013-14"

#: IHS3 Module G unit codes the IHPS 2013 "CODES FOR UNIT" list omits
#: (IHPS.Household.Qx.FINAL.PRINT.pdf, Module G, pp. 30-36).
_IHPS13_UNPRINTED_CODES = ['03', '12', '13', '16', '17', '21']

df = get_dataframe('../Data/HH_MOD_G1_13.dta', convert_categoricals=True)

conversions = pd.read_csv('../../2010-11/_/ihs3_conversions.csv')

# Read region directly from household module for conversion table merge
hh = get_dataframe('../Data/HH_MOD_A_FILT_13.dta', convert_categoricals=True)
regions = hh[['y2_hhid', 'region']].drop_duplicates().set_index('y2_hhid')['region']
regions = regions.replace({'South': 'Southern'})
regions.index.name = 'j'
regions.name = 'm'

columns_dict = {'y2_hhid': 'j', 'hh_g02' : 'i', 'hh_g03a': 'quantity_consumed', 'hh_g03b' : 'unitcode_consumed',
                'hh_g05': 'expenditure', 'hh_g04a': 'quantity_bought', 'hh_g04b': 'unitcode_bought',
                'hh_g06a': 'quantity_produced', 'hh_g06b': 'unitcode_produced',
                'hh_g07a': 'quantity_gifted', 'hh_g07b': 'unitcode_gifted'
                }

df = df.rename(columns_dict, axis=1)
df = df.loc[:, list(columns_dict.values())]
df['i'] = normalize_food_label(df['i'].astype(str).str.capitalize())

unitsdetail_convertions = get_categorical_mapping(tablename='u',
                                                  idxvars={'j':'Code'},
                                                **{'Label':'Preferred Label'})

df['unitsdetail_consumed'] = df['unitcode_consumed'].astype(str).str.lower().map(unitsdetail_convertions).fillna(pd.NA)
df['unitsdetail_bought'] = df['unitcode_bought'].astype(str).str.lower().map(unitsdetail_convertions).fillna(pd.NA)
df['unitsdetail_produced'] = df['unitcode_produced'].astype(str).str.lower().map(unitsdetail_convertions).fillna(pd.NA)
df['unitsdetail_gifted'] = df['unitcode_gifted'].astype(str).str.lower().map(unitsdetail_convertions).fillna(pd.NA)

cols = df.loc[:, ['quantity_consumed', 'expenditure', 'quantity_bought',
                  'quantity_produced', 'quantity_gifted']].columns
df[cols] = df[cols].apply(pd.to_numeric, errors='coerce')
df = recorded_food_lines(df)


match_df, D = conversion_table_matching(df, conversions, conversion_label_name = 'item_name')
conversions['item_name'] = conversions['item_name'].map(D)

df = df.set_index(['j', 'i'])
df = df.join(regions).replace(r'^\s*$', pd.NA, regex=True)

# Uppercase unit codes for the (region, item, unit) merge below.
for src in ('consumed', 'bought', 'produced', 'gifted'):
    col = f'unitcode_{src}'
    df[col] = df[col].str.upper()

conversions = conversions.set_index(['region', 'item_name', 'unit_code'])

# Region-keyed unit conversion.  Merge once per source.
df = df.reset_index()
for src in ('consumed', 'bought', 'produced', 'gifted'):
    df = df.merge(
        conversions, how='left',
        left_on=['i', 'm', f'unitcode_{src}'],
        right_on=['item_name', 'region', 'unit_code'],
    ).rename({'factor': f'cfactor_{src}'}, axis=1)
df = df.set_index(['j', 'i'])

# GH #878: an inline "300 grams" regex fallback used to be written into
# cfactor here as ``x[c] or fallback``.  It never fired (``bool(nan)`` is
# True, so the expression always returned the merged conversion-table
# factor), and it is removed rather than repaired -- metric free-text
# labels are converted at the single choke point in
# food_acquired_to_canonical by _metric_kg_factor.  See Malawi/_/CONTENTS.org.

for src in ('consumed', 'bought', 'produced', 'gifted'):
    detail_col = f'unitsdetail_{src}'
    u_col = f'u_{src}'
    code_col = f'unitcode_{src}'

    # Keep native quantity + native unit; food_acquired_to_canonical computes
    # the summable Quantity_kg = quantity x cfactor (GH #378 / Malawi migration).
    df[u_col] = df[detail_col].replace('nan', pd.NA).fillna(df[code_col])
    # GH #1042: this wave ships no other-specify text, so every code-23
    # (OTHER (SPECIFY)) row has no specification -> missing-unit sentinel.
    df[u_col] = other_specify_to_unknown(
        df[u_col], is_other_specify_code(df[code_col]).values)
    # GH #1042: the shared `u` table decodes 03/12/13/16/17/21 per the IHS3
    # list (90 kg bag, baskets, cup, tin, basin).  The IHPS 2013 Module G
    # list prints none of them, so here they record no unit (6 served rows:
    # buns, sugar, cooking oil, ... "in" a basket or 90 kg bag).
    df[u_col] = other_specify_to_unknown(
        df[u_col], df[code_col].astype('string').str.strip()
        .isin(_IHPS13_UNPRINTED_CODES).fillna(False).values)

    # G05 can be reported without G04b. Keep these acquisitions (and
    # blank G06b/G07b) under the missing-unit sentinel, never a physical
    # unit or a conversion factor from a null join key (GH #1992).
    blank = df[code_col].isna()
    df[u_col] = df[u_col].mask(blank, U_UNKNOWN)
    df[f'cfactor_{src}'] = df[f'cfactor_{src}'].mask(blank)

df['t'] = wave
df = df.reset_index()
out = food_acquired_to_canonical(df.set_index(['j', 't', 'i']), wave=wave)
# 2013-14 source lacks the _os (other-specify) free-text column that 2010-11
# uses to disambiguate two rows with i='OTHER (SPECIFY)' for the same HH.
# Collapse the resulting duplicate canonical-index rows by summing.
out = out.groupby(level=out.index.names, dropna=False).sum(min_count=1)
to_parquet(out, 'food_acquired.parquet')

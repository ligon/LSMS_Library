#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
from lsms_library.local_tools import get_dataframe, format_id

import sys
sys.path.append('../../_/')
import pandas as pd
import numpy as np
import json
from malawi import (handling_unusual_units, published_food_factors, attach_food_factors,
                    food_acquired_to_canonical, normalize_food_label, recorded_food_lines,
                    is_other_specify_code, specify_text_factors, attach_specify_factors)
from lsms_library.transformations import U_UNKNOWN

wave = '2019-20'

# A specify text for which the factor file prints nothing keeps the average over
# the texts it does print (GH #1074).  False gives those lines no published
# weight, so that theirs is inferred: decision B of GH #2457, still open.
KEEP_AVERAGE = True

df = get_dataframe('../Data/Cross_Sectional/HH_MOD_G1.dta', convert_categoricals=True)

conversions = get_dataframe('../Data/Cross_Sectional/ihs_foodconversion_factor_2020.dta', convert_categoricals=True)
# Which published entries each household food reads (GH #2398).
factor_items = pd.read_csv('kg_factor_items.csv', dtype='string')

panel_df = get_dataframe('../Data/Panel/hh_mod_g1_19.dta',convert_categoricals=True)
# The item NUMBER: ten foods share the label 'Other (specify)', and only 414
# has published factors.
for _half, _file in ((df, 'Cross_Sectional/HH_MOD_G1.dta'), (panel_df, 'Panel/hh_mod_g1_19.dta')):
    _raw = get_dataframe(f'../Data/{_file}', convert_categoricals=False)
    assert len(_raw) == len(_half)
    _half['item_code'] = pd.array(_raw['hh_g02'], dtype='Int64')

# Read region directly from household modules for conversion table merge
hh_cs = get_dataframe('../Data/Cross_Sectional/hh_mod_a_filt.dta', convert_categoricals=True)
hh_pn = get_dataframe('../Data/Panel/hh_mod_a_filt_19.dta', convert_categoricals=True)
regions_cs = hh_cs[['case_id', 'region']].rename(columns={'case_id': 'j'})
regions_pn = hh_pn[['y4_hhid', 'region']].rename(columns={'y4_hhid': 'j'})
# The same household-id keyspace the wave's cs_i mapping applies to sample and
# household_roster (GH #1278): cross-sectional cases get the 'cs-19-' prefix,
# panel cases stay bare; both pass through format_id.  Done here too so the
# `regions` join below (keyed on j) still matches once `df`'s ids are prefixed.
regions_cs['j'] = 'cs-19-' + regions_cs['j'].apply(format_id)
regions_pn['j'] = regions_pn['j'].apply(format_id)
regions = pd.concat([regions_cs, regions_pn]).drop_duplicates().set_index('j')['region']
regions = regions.replace({'South': 'Southern'})
regions.name = 'm'

columns_dict = {'case_id': 'j', 'y4_hhid': 'j',  'hh_g02' : 'i', 'hh_g03a': 'quantity_consumed', 'hh_g03b' : 'unitcode_consumed', 'hh_g03b_label': 'units_consumed', 'hh_g03b_oth': 'unitsdetail_consumed',
                'hh_g05': 'expenditure', 'hh_g04a': 'quantity_bought', 'hh_g04b': 'unitcode_bought', 'hh_g04b_label': 'units_bought', 'hh_g04b_oth': 'unitsdetail_bought',
                'hh_g06a': 'quantity_produced', 'hh_g06b': 'unitcode_produced', 'hh_g06b_label': 'units_produced', 'hh_g06b_oth': 'unitsdetail_produced',
                'hh_g07a': 'quantity_gifted', 'hh_g07b': 'unitcode_gifted', 'hh_g07b_label': 'units_gifted', 'hh_g07b_oth': 'unitsdetail_gifted',
                }
df = df.rename(columns_dict, axis=1)
panel_df = panel_df.rename(columns_dict, axis=1)
df = df.loc[:, ['item_code', *set(columns_dict.values())]]
panel_df = panel_df.loc[:, ['item_code', *set(columns_dict.values())]]
df['j'] = 'cs-19-' + df['j'].apply(format_id)
panel_df['j'] = panel_df['j'].apply(format_id)
df = pd.concat([df, panel_df], axis=0)
df['i'] = normalize_food_label(df['i'].astype(str).str.capitalize())

cols = df.loc[:, ['quantity_consumed', 'expenditure', 'quantity_bought',
                  'quantity_produced', 'quantity_gifted']].columns
df[cols] = df[cols].apply(pd.to_numeric, errors='coerce')
df = recorded_food_lines(df)

df = df.set_index(['j', 'i'])
df = df.join(regions).replace(r'^\s*$', pd.NA, regex=True)
df['unitcode_consumed'] = df['unitcode_consumed'].str.upper()
df['unitcode_bought'] = df['unitcode_bought'].str.upper()
df['unitcode_produced'] = df['unitcode_produced'].str.upper()
df['unitcode_gifted'] = df['unitcode_gifted'].str.upper()

# Published kilograms per unit, by region, food number and unit.  The file has
# one factor per cell except unit 23, OTHER (SPECIFY), where it has one per
# specify text.  A line reads the figure of its own text; the average over the
# texts remains only for texts the file does not print (attach_specify_factors).
conversions['region'] = conversions['region'].replace({'South': 'Southern'})
by_text, by_name = specify_text_factors(conversions, factor_items, by='item_code')
other = conversions['unit_code'].eq('23')
conversions = pd.concat([
    conversions.loc[~other, ['region', 'item_name', 'unit_code', 'factor']],
    conversions[other].groupby(['region', 'item_name', 'unit_code'],
                               as_index=False)['factor'].mean()])
factors = published_food_factors(conversions, factor_items, by='item_code')
df = attach_food_factors(df.reset_index(), factors, factor_items, by='item_code',
                         food='item_code')
# One juice line reads '350L BOTTLE' (5 of them): 350 litres is a slip and what
# was meant is not recorded, so the line has no usable unit.
for s in ['consumed', 'bought', 'produced', 'gifted']:
    df[f'unitsdetail_{s}'] = df[f'unitsdetail_{s}'].replace('350L BOTTLE', pd.NA)
df = attach_specify_factors(df, factors, by_text, by_name,
                            food='item_code', keep_average=KEEP_AVERAGE).set_index(['j', 'i'])
df = handling_unusual_units(df, suffixes=['consumed','bought','produced','gifted'])

# GH #1074 ruling (@ligon 2026-11-03): a row served u = 'Unknown' ("no unit
# recorded") does NOT keep the conversion table's code-23 OTHER (SPECIFY)
# factor.  The factor was merged above on the RAW code, so a code-23 row
# whose specify text is absent, 'N/A' or names a food (handling_unusual_units)
# still carried that table's factor for an unnamed unit -- e.g. 10.99 kg per
# mango.  Code-23 rows whose text names a unit keep their factor.
for s in ['consumed', 'bought', 'produced', 'gifted']:
    no_unit = (df[f'u_{s}'].eq(U_UNKNOWN).fillna(False).to_numpy()
               & is_other_specify_code(df[f'unitcode_{s}']).to_numpy())
    df[f'cfactor_{s}'] = df[f'cfactor_{s}'].mask(no_unit)

df['t'] = wave
df = df.reset_index()
out = food_acquired_to_canonical(df.set_index(['j', 't', 'i']), wave=wave)
to_parquet(out, 'food_acquired.parquet')

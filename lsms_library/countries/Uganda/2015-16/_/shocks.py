#!/usr/bin/env python
"""Uganda 2015-16 ``shocks``, from ``GSEC16``.

The complication is the household key.  ``GSEC16``'s one id column is NAMED
``HHID`` but holds ``gsec1.hh`` values (the namespace #1290 found in ``gsec9``), so
a row reaches the sample's ``HHID``, and the interview month its ``Onset`` needs,
only through a cover's ``hh -> HHID`` pair.

GH #1434: 2 rows belong to households only ``AGSEC1`` records (GH #1120 D1), and an
inner merge on ``gsec1.hh`` deleted them.  ``AGSEC1`` is now the fallback, on the
#1290 housing rules: the household cover stays primary, two recorded targets for
one ``hh`` refuse, and a key neither cover records keeps that key with a warning.
On all 2,622 households both covers hold, ``AGSEC1``'s ``HHID`` and interview date
equal ``gsec1``'s wherever both are recorded.
"""
from lsms_library.datetime_parse import parse_datetime, wave_datetime_audit
from lsms_library.local_tools import to_parquet, get_dataframe
import lsms_library._formatting_leaf as _leaf
from pathlib import Path

from calendar import month
import sys
import warnings
sys.path.append('../../_/')
import pandas as pd
from datetime import datetime

#shock dataset
_rule = Path(__file__).resolve().parents[2] / "_" / "uganda_shocks.py"
occurrence, served, admit_month, reported_year, require_content = _leaf.load_bindings(
    _rule, callables=("occurrence", "served", "admit_month", "reported_year", "require_content"))

df = get_dataframe('../Data/GSEC16.dta')
# GH #1917, THE RULE: a row is a shock the household reported (Q1 h16q01 Yes), or
# a row with any recorded follow-up (year, month, duration, effects, coping)
# whatever Q1 says.  A row with no year has no Year and no Onset; the stock path
# is NA-safe there, and keeps every row (the cover merge is a left merge).
df['Experienced'] = occurrence(df['h16q01'], '2015-16')
df = df[served(df, ['h16q2y', 'h16q02a', 'h16q02b', 'h16q3a', 'h16q3b', 'h16q3c',
                    'h16q3d', 'h16q4a', 'h16q4b', 'h16q4c'])]

#general hh dataset: the household cover, then AGSEC1 for the hh it does not hold
cover_columns = ['hh', 'HHID', 'year', 'month']
date = get_dataframe('../Data/gsec1.dta')[cover_columns].dropna(subset=['hh', 'HHID'])
ag = get_dataframe('../Data/AGSEC1.dta')[cover_columns].dropna(subset=['hh', 'HHID'])
both = date[['hh', 'HHID']].merge(ag[['hh', 'HHID']], on='hh', suffixes=('', '_ag'))
if both['HHID'].ne(both['HHID_ag']).any():
    raise ValueError('Uganda/2015-16 shocks: conflicting household/agriculture hh/HHID bridge '
                     f"({int(both['HHID'].ne(both['HHID_ag']).sum())} pairs)")
date = pd.concat([date, ag[~ag['hh'].isin(date['hh'])]], ignore_index=True).drop_duplicates()
if date['hh'].duplicated().any():
    raise ValueError('Uganda/2015-16 shocks: ambiguous hh/HHID bridge '
                     f"({int(date['hh'].duplicated().sum())} repeated hh)")

#filter for hhs who have taken the shock questionnaire 
date = date[date.set_index('hh').index.isin(df.set_index('HHID').index)] 


#calculate shock onset 
# Keep the cooked shock-month admission and leave cover-month assembly alone.
# Unlike the public cover-date parser, this operand must not fill any month.
legacy_month, _ = admit_month(df.h16q02a, '2015-16')
shock_month = parse_datetime(
    legacy_month, calendar='gregorian', kind='month', country='Uganda',
    wave='2015-16', table='shocks', column='h16q02a')
if not shock_month.values.equals(legacy_month.astype('Int64')):
    raise ValueError('Uganda 2015-16 shock month disagrees with the recorded month')
df['h16q02a'] = shock_month.values.astype(legacy_month.dtype)
df['h16q2y'] = reported_year(df.h16q2y, '2015-16')

df['start_date'] = pd.to_datetime(df.rename(columns={'h16q2y': 'year', 'h16q02a': 'month'})[['year', 'month']].assign(DAY=1)) #no day reported; assume 1st of the month 
date['end_date'] = pd.to_datetime(date[['year', 'month']].assign(DAY=1)) #round the interview date to 1st of the month to match shock date
date = date[["hh", "end_date","HHID"]].rename(columns={'hh': 'HHID', 'HHID': 'master_hhid'})
df = pd.merge(df, date, on='HHID', how='left')
unresolved = df['master_hhid'].isna()
if unresolved.any():
    warnings.warn('Uganda/2015-16 shocks: unresolved hh/HHID bridge for '
                  f'{int(unresolved.sum())} of {len(df)} shock rows; retaining recorded keys',
                  UserWarning, stacklevel=2)
    df['master_hhid'] = df['master_hhid'].where(~unresolved, df['HHID'])
df['Onset'] = (df.end_date.dt.to_period('M') - df.start_date.dt.to_period('M')).apply(
    lambda x: x.n if pd.notna(x) else pd.NA)  # no recorded interview month: no Onset

shocks = pd.DataFrame({"i": df.master_hhid.values.tolist(),
                    "Shock":df.h16q00.values.tolist(),
                    "Year": df.h16q2y.values.tolist(),
                    "Month": df.h16q02a.tolist(),
                    "Onset":df.Onset.values.tolist(),
                    "Duration":df.h16q02b.values.tolist(),
                    "AffectedIncome":df.h16q3a.values.tolist(),
                    "AffectedAssets":df.h16q3b.values.tolist(),
                    "AffectedProduction":df.h16q3c.values.tolist(),
                    "AffectedConsumption":df.h16q3d.values.tolist(),
                    "HowCoped0":df.h16q4a.values.tolist(),
                    "HowCoped1":df.h16q4b.values.tolist(),
                    "HowCoped2":df.h16q4c.values.tolist(),
                    "Experienced": df.Experienced.tolist()})

#converting data types 
for col in ["AffectedIncome",  "AffectedAssets",  "AffectedProduction", "AffectedConsumption"]:
    shocks[col] = shocks[col].map({"Yes": True,"No": False})
    shocks[col] = shocks[col].astype('boolean')
shocks = shocks.astype({'Shock': 'category',
                        'Year': 'Int64',
                        'Month': 'Int64',
                        'Onset': 'Int64',
                        'Duration': 'float',
                        "HowCoped0": 'category',
                        "HowCoped1": 'category',
                        "HowCoped2": 'category',
                        "Experienced": 'boolean'
                        }) 

shocks.insert(1, 't', '2015-16')
shocks = shocks.set_index(['i','t','Shock'])

require_content(shocks)
to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2015-16'))

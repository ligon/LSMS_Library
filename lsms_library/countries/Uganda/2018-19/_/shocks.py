#!/usr/bin/env python
from lsms_library.datetime_parse import parse_datetime, wave_datetime_audit
from lsms_library.local_tools import to_parquet, get_dataframe
import lsms_library._formatting_leaf as _leaf
from pathlib import Path

from calendar import month
import sys
sys.path.append('../../_/')
import pandas as pd
from datetime import datetime


#shock dataset
_rule = Path(__file__).resolve().parents[2] / "_" / "uganda_shocks.py"
occurrence = _leaf.load_callable(_rule, "occurrence")
untimed = _leaf.load_callable(_rule, "untimed")
untimed_shocks = _leaf.load_callable(_rule, "untimed_shocks")

df = get_dataframe('../Data/GSEC16.dta')
# GH #1917: a shock the household reported (Q1 s16q01 Yes) is a row whether or
# not its year (Q2y s16q02y) is recorded.  The dated rows keep the stock path
# below; the Yes rows without a year are appended after it.
df['Experienced'] = occurrence(df['s16q01'], '2018-19')
no_year = df[untimed(df, 's16q02y')].replace(20018, 2018)
df = df[df['s16q02y'].notna()] #filter for valid entry

df= df.replace(20018, 2018).loc[df['s16q02y'] != 1] #fix erroneous year entries



date = get_dataframe('../Data/GSEC1.dta')
#filter for hhs who have taken the shock questionnaire 
date = date[date.set_index('hhid').index.isin(df.set_index('hhid').index)]


#calculate shock onset 
# Keep exact cooked label admission and the stock cover and period assembly.
# The shared parser sees a month number, not a date or the corrected year.
legacy_month = pd.to_datetime(df.s16q02a, format='%B').dt.month
shock_month = parse_datetime(
    legacy_month, calendar='gregorian', kind='month', country='Uganda',
    wave='2018-19', table='shocks', column='s16q02a')
if not shock_month.values.equals(legacy_month.astype('Int64')):
    raise ValueError('Uganda 2018-19 shock month disagrees with the recorded month')
df['s16q02a'] = shock_month.values.astype(legacy_month.dtype)
df['start_date'] = pd.to_datetime(df.rename(columns={'s16q02y': 'year', 's16q02a': 'month'})[['year', 'month']].assign(DAY=1)) #no day reported; assume 1st of the month 
date['end_date'] = pd.to_datetime(date[['year', 'month']].assign(DAY=1))#round the interview date to 1st of the month to match shock date
date = date[["hhid", "end_date"]]
df = pd.merge(df, date, on='hhid')
df['Onset'] = (df.end_date.dt.to_period('M') - df.start_date.dt.to_period('M')).apply(lambda x: x.n)


shocks = pd.DataFrame({"i": df.hhid.values.tolist(),
                    "Shock":df.s16qa01.values.tolist(), 
                    "Year": df.s16q02y.values.tolist(), 
                    "Onset":df.Onset.values.tolist(), 
                    "Duration":df.s16q02b.values.tolist(),
                    "AffectedIncome":df.s10q03a.values.tolist(), 
                    "AffectedAssets":df.s16q03b.values.tolist(), 
                    "AffectedProduction":df.s16q03c.values.tolist(), 
                    "AffectedConsumption":df.s16q03d.values.tolist(), 
                    "HowCoped0":df.s16q04a.values.tolist(),
                    "HowCoped1":df.s16q04b.values.tolist(),
                    "HowCoped2":df.s16q04c.values.tolist(),
                    "Experienced": df.Experienced.tolist()})
# GH #1917: the Yes rows with no year (none in the held release), with no Year
# and no Onset (and needing no cover); their other answers as recorded.
if len(no_year):
    shocks = pd.concat([shocks, untimed_shocks(no_year, {
        "i": "hhid", "Shock": "s16qa01", "Year": None, "Onset": None,
        "Duration": "s16q02b", "AffectedIncome": "s10q03a", "AffectedAssets": "s16q03b",
        "AffectedProduction": "s16q03c", "AffectedConsumption": "s16q03d",
        "HowCoped0": "s16q04a", "HowCoped1": "s16q04b", "HowCoped2": "s16q04c"})],
        ignore_index=True)

#converting data types 
for col in ["AffectedIncome",  "AffectedAssets",  "AffectedProduction", "AffectedConsumption"]:
    shocks[col] = shocks[col].map({"Yes": True,"No": False})
    shocks[col] = shocks[col].astype('boolean')
shocks = shocks.astype({'Shock': 'category',
                        'Year': 'Int64',
                        'Onset': 'Int64',
                        'Duration': 'float',
                        "HowCoped0": 'category',
                        "HowCoped1": 'category',
                        "HowCoped2": 'category',
                        "Experienced": 'boolean'
                        }) 

shocks.insert(1, 't', '2018-19')
shocks = shocks.set_index(['i','t','Shock'])

to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2018-19'))

#!/usr/bin/env python
from lsms_library.datetime_parse import parse_datetime, wave_datetime_audit
from lsms_library.local_tools import to_parquet, get_dataframe
import lsms_library._formatting_leaf as _leaf
from pathlib import Path

from calendar import month
from stat import SF_APPEND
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
# GH #1917: a shock the household reported (Q1 h16q01 Yes) is a row whether or
# not its month (Q2a h16q02a) is recorded.  The month-bearing rows keep the
# stock path below; the Yes rows without one are appended after it.
df['Experienced'] = occurrence(df['h16q01'], '2010-11')
no_month = df[untimed(df, 'h16q02a')]
df = df[df['h16q02a'].notna()] #filter for valid entry 

#general hh dataset 
date = get_dataframe('../Data/GSEC1.dta')
#filter for hhs who have taken the shock questionnaire 
date = date[date.set_index('HHID').index.isin(df.set_index('HHID').index)] 


#calculate shock onset 
# Audit the exact legacy-admitted numeric month before the cover and year
# inference. Neither endpoint nor the inferred year enters the shared parser.
legacy_month = pd.to_datetime(df.h16q02a, format='%B').dt.month
shock_month = parse_datetime(
    legacy_month, calendar='gregorian', kind='month', country='Uganda',
    wave='2010-11', table='shocks', column='h16q02a')
if not shock_month.values.equals(legacy_month.astype('Int64')):
    raise ValueError('Uganda 2010-11 shock month disagrees with the recorded month')
df['h16q02a'] = shock_month.values.astype(legacy_month.dtype)
date['end_date'] = pd.to_datetime(date[['year', 'month']].assign(DAY=1)) #round the interview date to 1st of the month to match shock date
date = date[["HHID", "end_date"]]
date = date[date['end_date'].notna()]
df = pd.merge(df, date, on='HHID')

def shock_yr(row): #derive shock year based on assumptions 
    if row['h16q02b'] > 12: #if duration is longer than 12 month
        #suppose onset must >= duration
        if (row["end_date"].month - row['h16q02a']) < (row['h16q02b'] - 12): #shocks with +1yr duration but ended before interview date 
            return row["end_date"].year - (row['h16q02b'] // 12) + 1 #add only one additional year because otherwise the shock won't be still ongoing during the last 12 months 
        else: #shocks with +1yr duration and still ongoing 
            return row["end_date"].year - row['h16q02b'] // 12

    elif row['h16q02b'] == 12: #if duration is 12 month
        if (row['h16q02a'] - row["end_date"].month) > 1: #shocks with +1yr duration, ended in the year before interview year  
            return row["end_date"].year - 2
        else: #shocks with +1yr duration, ended/ongoing in the interview year
            return row["end_date"].year - 1

    else: #if duration is less than 12 month 
        if row['h16q02a'] < row["end_date"].month: 
            #if shock_month <= interview_month, then the shock must've happened within the interview year
            return row["end_date"].year
        elif row['h16q02a'] > row["end_date"].month:
            return row ["end_date"].year - 1
        elif row['h16q02a'] == row["end_date"].month:
            if row['h16q02b'] <=1:
                return row["end_date"].year
            else:
                return row ["end_date"].year - 1

df['shock_year'] = df.apply(shock_yr, axis=1)

df['start_date'] = pd.to_datetime(df.rename(columns={'shock_year': 'year', 'h16q02a': 'month'})[['year', 'month']].assign(DAY=1)) #no day reported; assume 1st of the month 
df['Onset'] = (df.end_date.dt.to_period('M') - df.start_date.dt.to_period('M')).apply(lambda x: x.n)


shocks = pd.DataFrame({"i": df.HHID.values.tolist(),
                    "Shock":df.h16q00.values.tolist(), 
                    "Year": df.shock_year.tolist(),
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
# GH #1917: the Yes rows with no month.  shock_yr infers Year from the month and
# the cover's interview date, so these get no Year and no Onset (and need no
# cover); their other answers are served as recorded.
if len(no_month):
    shocks = pd.concat([shocks, untimed_shocks(no_month, {
        "i": "HHID", "Shock": "h16q00", "Year": None, "Onset": None,
        "Duration": "h16q02b", "AffectedIncome": "h16q3a", "AffectedAssets": "h16q3b",
        "AffectedProduction": "h16q3c", "AffectedConsumption": "h16q3d",
        "HowCoped0": "h16q4a", "HowCoped1": "h16q4b", "HowCoped2": "h16q4c"})],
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

shocks.insert(1, 't', '2010-11')
shocks = shocks.set_index(['i','t','Shock'])

to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2010-11'))

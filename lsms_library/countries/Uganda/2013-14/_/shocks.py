#!/usr/bin/env python
from lsms_library.datetime_parse import parse_datetime, wave_datetime_audit
from lsms_library.local_tools import to_parquet, get_dataframe

from calendar import month
import sys
sys.path.append('../../_/')
import pandas as pd
from datetime import datetime

#shock dataset
df = get_dataframe('../Data/GSEC16.dta')
df = df[df['h16q2y'].notna()] #filter for valid entry 

#general hh dataset 
date = get_dataframe('../Data/GSEC1.dta')

#filter for hhs who have taken the shock questionnaire 
date = date[date.set_index('HHID').index.isin(df.set_index('HHID').index)]

#calculate shock onset 
# Keep exact %B admission on the cooked source labels. The shared parser
# receives only the admitted month, not the reported year or an invented day.
legacy_month = pd.to_datetime(df.h16q02a, format='%B').dt.month
shock_month = parse_datetime(
    legacy_month, calendar='gregorian', kind='month', country='Uganda',
    wave='2013-14', table='shocks', column='h16q02a')
if not shock_month.values.equals(legacy_month.astype('Int64')):
    raise ValueError('Uganda 2013-14 shock month disagrees with the recorded month')
df['h16q02a'] = shock_month.values.astype(legacy_month.dtype)
df['start_date'] = pd.to_datetime(df.rename(columns={'h16q2y': 'year', 'h16q02a': 'month'})[['year', 'month']].assign(DAY=1)) #no day reported; assume 1st of the month 
date['end_date'] = pd.to_datetime(date[['year', 'month']].assign(DAY=1)) #round the interview date to 1st of the month to match shock date
date = date[["HHID", "end_date"]]
df = pd.merge(df, date, on='HHID')
df['Onset'] = (df.end_date.dt.to_period('M') - df.start_date.dt.to_period('M')).dropna().apply(lambda x: x.n)

shocks = pd.DataFrame({"i": df.HHID.values.tolist(),
                    "Shock":df.h16q00.values.tolist(), 
                    "Year": df.h16q2y.values.tolist(),
                    "Onset":df.Onset.values.tolist(), 
                    "Duration":df.h16q02b.values.tolist(),
                    "AffectedIncome":df.h16q3a.values.tolist(), 
                    "AffectedAssets":df.h16q3b.values.tolist(), 
                    "AffectedProduction":df.h16q3c.values.tolist(), 
                    "AffectedConsumption":df.h16q3d.values.tolist(), 
                    "HowCoped0":df.h16q4a.values.tolist(),
                    "HowCoped1":df.h16q4b.values.tolist(),
                    "HowCoped2":df.h16q4c.values.tolist()})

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
                        "HowCoped2": 'category'
                        }) 

shocks.insert(1, 't', '2013-14')
shocks = shocks.set_index(['i','t','Shock'])

to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2013-14'))

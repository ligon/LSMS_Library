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
(YEAR_INFERRED, occurrence, served, unreached, appended_shocks, estimated_year,
 admit_month, strict_onset, require_content) = _leaf.load_bindings(
    _rule, strings=("YEAR_INFERRED",),
    callables=("occurrence", "served", "unreached", "appended_shocks", "estimated_year",
               "admit_month", "strict_onset", "require_content"))
FOLLOWUPS = ['h16q02a', 'h16q02b', 'h16q3a', 'h16q3b', 'h16q3c', 'h16q3d',
             'h16q4a', 'h16q4b', 'h16q4c']

source = get_dataframe('../Data/GSEC16.dta')
# GH #1917, THE RULE: a row is a shock the household reported (Q1 h16q01 Yes), or
# a row with any recorded follow-up (month, duration, effects, coping) whatever
# Q1 says.  The rows with a month keep the stock path below, which estimates
# their year; every served row it does not emit is appended after it.
source['Experienced'] = occurrence(source['h16q01'], '2010-11')
source = source[served(source, FOLLOWUPS)]
df = source[source['h16q02a'].notna()] #filter for valid entry 

#general hh dataset 
date = get_dataframe('../Data/GSEC1.dta')
#filter for hhs who have taken the shock questionnaire 
date = date[date.set_index('HHID').index.isin(df.set_index('HHID').index)] 


#calculate shock onset 
# Audit the exact legacy-admitted numeric month before the cover and year
# inference. Neither endpoint nor the inferred year enters the shared parser.
legacy_month, impossible = admit_month(df.h16q02a, '2010-11')
shock_month = parse_datetime(
    legacy_month, calendar='gregorian', kind='month', country='Uganda',
    wave='2010-11', table='shocks', column='h16q02a')
if not shock_month.values.equals(legacy_month.astype('Int64')):
    raise ValueError('Uganda 2010-11 shock month disagrees with the recorded month')
df['h16q02a'] = shock_month.values.astype(legacy_month.dtype)
months = df['h16q02a']  # every recorded month, parsed and audited once
df = df[~impossible]  # append these without inferring a year from duration alone
date['end_date'] = pd.to_datetime(date[['year', 'month']].assign(DAY=1)) #round the interview date to 1st of the month to match shock date
date = date[["HHID", "end_date"]]
date = date[date['end_date'].notna()]
df = pd.merge(df, date, on='HHID')

# The year is ESTIMATED (Uganda::shocks::year-inferred, _/derivations.yml): this
# wave asks the month and not the year.  uganda_shocks.estimated_year is the
# former shock_yr of this script, unchanged.
if df.empty and impossible.any():
    df['shock_year'] = pd.Series(dtype=float)
else:
    df['shock_year'] = df.apply(lambda row: estimated_year(
        row['h16q02a'], row['h16q02b'], row["end_date"].year, row["end_date"].month), axis=1)

df['start_date'] = pd.to_datetime(df.rename(columns={'shock_year': 'year', 'h16q02a': 'month'})[['year', 'month']].assign(DAY=1)) #no day reported; assume 1st of the month 
df['Onset'] = strict_onset(df)


shocks = pd.DataFrame({"i": df.HHID.values.tolist(),
                    "Shock":df.h16q00.values.tolist(), 
                    "Year": df.shock_year.tolist(),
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
# Every Year above is estimated: the row says so (GH #1917, ruling 2026-12-10).
shocks['Derivation'] = [YEAR_INFERRED if pd.notna(y) else pd.NA for y in shocks['Year']]
# GH #1917: the served rows the stock path did not emit -- no month, or a
# household the cover lacks or does not date.  Their year cannot be estimated
# (shock_yr would read the duration alone, or needs the interview month), so
# Year and Onset are NA and no Derivation is carried; their other answers, the
# month included, are served as recorded.
rest = source[unreached(source, shocks, ['HHID', 'h16q00'])].copy()
if len(rest):
    rest['Month'] = months.reindex(rest.index)
    shocks = pd.concat([shocks, appended_shocks(rest, {
        "i": "HHID", "Shock": "h16q00", "Year": None, "Month": "Month", "Onset": None,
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
                        'Month': 'Int64',
                        'Onset': 'Int64',
                        'Duration': 'float',
                        "HowCoped0": 'category',
                        "HowCoped1": 'category',
                        "HowCoped2": 'category',
                        "Experienced": 'boolean',
                        "Derivation": 'string'
                        }) 

shocks.insert(1, 't', '2010-11')
shocks = shocks.set_index(['i','t','Shock'])

require_content(shocks)
to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2010-11'))

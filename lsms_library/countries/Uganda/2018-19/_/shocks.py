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
(occurrence, served, unreached, appended_shocks, admit_month,
 reported_year, strict_onset, require_content) = _leaf.load_bindings(_rule, callables=(
    "occurrence", "served", "unreached", "appended_shocks", "admit_month",
    "reported_year", "strict_onset", "require_content"))
FOLLOWUPS = ['s16q02y', 's16q02a', 's16q02b', 's10q03a', 's16q03b', 's16q03c', 's16q03d',
             's16q04a', 's16q04b', 's16q04c']

source = get_dataframe('../Data/GSEC16.dta')
# GH #1917, THE RULE: a row is a shock the household reported (Q1 s16q01 Yes), or
# a row with any recorded follow-up (year, month, duration, effects, coping)
# whatever Q1 says.  The dated rows keep the stock path below; every served row
# it does not emit is appended after it.
source['Experienced'] = occurrence(source['s16q01'], '2018-19')
source = source[served(source, FOLLOWUPS)].replace(20018, 2018)  #fix erroneous year entries
# The month parser sees every served row with a year or a month, so the month of
# a row with no year, or with the out-of-range year 1, is admitted and audited
# like any other.
timed = source[source['s16q02y'].notna() | source['s16q02a'].notna()]
df = timed[timed['s16q02y'].notna()] #filter for valid entry
df = df.loc[df['s16q02y'] != 1]  # an out-of-range year: appended below with Year NA



date = get_dataframe('../Data/GSEC1.dta')
#filter for hhs who have taken the shock questionnaire 
date = date[date.set_index('hhid').index.isin(df.set_index('hhid').index)]


#calculate shock onset 
# Keep exact cooked label admission and the stock cover and period assembly.
# The shared parser sees a month number, not a date or the corrected year.
legacy_month, impossible = admit_month(timed.s16q02a, '2018-19')
shock_month = parse_datetime(
    legacy_month, calendar='gregorian', kind='month', country='Uganda',
    wave='2018-19', table='shocks', column='s16q02a')
if not shock_month.values.equals(legacy_month.astype('Int64')):
    raise ValueError('Uganda 2018-19 shock month disagrees with the recorded month')
timed['s16q02a'] = shock_month.values.astype(legacy_month.dtype)
months = timed['s16q02a']
source['s16q02y'] = reported_year(source.s16q02y, '2018-19')
timed['s16q02y'] = source['s16q02y']
df = timed[timed['s16q02y'].notna() & ~impossible]
df['start_date'] = pd.to_datetime(df.rename(columns={'s16q02y': 'year', 's16q02a': 'month'})[['year', 'month']].assign(DAY=1)) #no day reported; assume 1st of the month 
date['end_date'] = pd.to_datetime(date[['year', 'month']].assign(DAY=1))#round the interview date to 1st of the month to match shock date
date = date[["hhid", "end_date"]]
df = pd.merge(df, date, on='hhid')
df['Onset'] = strict_onset(df)


shocks = pd.DataFrame({"i": df.hhid.values.tolist(),
                    "Shock":df.s16qa01.values.tolist(), 
                    "Year": df.s16q02y.values.tolist(), 
                    "Month": df.s16q02a.tolist(),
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
# GH #1917: the served rows the stock path did not emit -- no year, a household
# GSEC1 lacks, or a year recorded as 1.  Onset is NA; a year the household
# reported is served, except 1, which is out of range and served NA (one row in
# the held release, s16q02y == 1); the other answers, the month included, are
# served as recorded.
rest = source[unreached(source, shocks, ['hhid', 's16qa01'])].copy()
if len(rest):
    rest['Year'] = rest['s16q02y']
    rest['Month'] = months.reindex(rest.index)
    shocks = pd.concat([shocks, appended_shocks(rest, {
        "i": "hhid", "Shock": "s16qa01", "Year": "Year", "Month": "Month", "Onset": None,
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
                        'Month': 'Int64',
                        'Onset': 'Int64',
                        'Duration': 'float',
                        "HowCoped0": 'category',
                        "HowCoped1": 'category',
                        "HowCoped2": 'category',
                        "Experienced": 'boolean'
                        }) 

shocks.insert(1, 't', '2018-19')
shocks = shocks.set_index(['i','t','Shock'])

require_content(shocks)
to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2018-19'))

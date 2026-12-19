#!/usr/bin/env python
from pathlib import Path

import lsms_library._formatting_leaf as _leaf
from lsms_library.datetime_parse import wave_datetime_audit
from lsms_library.local_tools import to_parquet, get_dataframe

from stat import SF_APPEND
import sys
sys.path.append('../../_/')
import pandas as pd
import numpy as np 

_rule = Path(__file__).resolve().parents[2] / "_" / "uganda_shocks.py"
occurrence, served, reported_year, require_content = _leaf.load_bindings(
    _rule, callables=("occurrence", "served", "reported_year", "require_content"))

#shock dataset
df = get_dataframe('../Data/GSEC16.dta')
# GH #1917, THE RULE: a row is a shock the household reported (Q3 h16q3 Yes), or
# a row with any recorded follow-up, whatever Q3 says.  Q3 routes "2= No (>> NEXT
# ROW)" (household questionnaire, PDF p. 25, printed p. 24), so every column
# 4-9 is asked only of a Yes.  Served: year (Q5 h16q5), duration (Q6 h16q6),
# coping (Q7 h16q7a-c).  Read only as evidence, never served (ruling
# 2026-12-11, item 4): the episode count (Q4 h16q4), the coping the household
# expects if the shock recurs (Q8 h16q8a-c) and its expected difficulty (Q9
# h16q9).  No month is asked, and no cover is read, so there is no stock path
# to append to.
FOLLOWUPS = ['h16q4', 'h16q5', 'h16q6', 'h16q7a', 'h16q7b', 'h16q7c',
             'h16q8a', 'h16q8b', 'h16q8c', 'h16q9']
df['Experienced'] = occurrence(df['h16q3'], '2005-06')
df = df[served(df, FOLLOWUPS)]

#rename shock labels to match those of other years 
s = {'drought': 'Drought',
    'floods/hailstorm': 'Floods', 
    'pest attack': 'Unusually High Level of Crop Pests &amp; Disease', 
    'bad seed quality': 'Unusually High Costs of Agricultural Inputs', 
    'livestock epidemic': 'Unusually High Level of Livestock Disease',
    'fire accident': 'Fire',
    'civil strife': 'Conflict/Violence',
    'robbery/theft': 'Theft',
    'death of head of the hh': 'Death of Income Earner(s)',
    'death of other hh members': 'Death of Other Household Member(s)',
    'injury from accident': 'Serious Illness or Accident of Income Earner(s)',
    'others': 'Other (Specify)'
     }
df.h16q2 = df.h16q2.map(s)

#rename coping strategy labels to match those of other years 
d = {'mortgage': 'Rented out land/building',
    'sell assets': 'Sold assets', 
    'use savings': 'Relied on savings', 
    'withdraw children from school and sent them for wage employment': 'Withdrew children from school and sent them for wage employment',
    'send children to live else where': 'Sent children to live elsewhere', 
    'migration': 'Household member(s) migrated',
    'formal borrowing': 'Obtained credit',
    'informal borrowing': 'Obtained credit',
    'reduce consumption': 'Reduced consumption',
    'help provided by relatives and friends': 'Unconditional help provided by relatives/friends',
    'help provided from local government': 'Unconditional help provided by local government',
    'more wage employment': 'More wage employment',
    'change crop choices to avoid bad weather or pest attack': 'Changed cropping practices (crop choices or technology)',
    'improve technology': 'Changed cropping practices (crop choices or technology)',
    'work as self employed': 'Worked in self-employment',
    'increased agriculture labour supply': 'Increased agriculture labour supply',
    'other': 'Other (specify)'
     }
df.h16q7a = df.h16q7a.map(d)
df.h16q7b = df.h16q7b.map(d)
df.h16q7c = df.h16q7c.map(d)


shocks = pd.DataFrame({"i": df.HHID.values.tolist(),
                    "Shock":df.h16q2.values.tolist(), 
                    "Year": reported_year(df.h16q5, '2005-06'),
                    "Onset": np.nan, 
                    "Duration":df.h16q6.values.tolist(),
                    "AffectedIncome": np.nan, 
                    "AffectedAssets": np.nan, 
                    "AffectedProduction": np.nan, 
                    "AffectedConsumption": np.nan, 
                    "HowCoped0":df.h16q7a.values.tolist(),
                    "HowCoped1":df.h16q7b.values.tolist(),
                    "HowCoped2":df.h16q7c.values.tolist(),
                    "Experienced": df.Experienced.tolist()})
shocks['Experienced'] = shocks['Experienced'].astype('boolean')
shocks.insert(1, 't', '2005-06')
shocks = shocks.set_index(['i','t','Shock'])

require_content(shocks)
to_parquet(shocks, 'shocks.parquet',
           datetime_audit=wave_datetime_audit('Uganda', 'shocks', '2005-06'))

#!/usr/bin/env python
from pathlib import Path

import lsms_library._formatting_leaf as _leaf
from lsms_library.local_tools import to_parquet, get_dataframe

from stat import SF_APPEND
import sys
sys.path.append('../../_/')
import pandas as pd
import numpy as np 

_rule = Path(__file__).resolve().parents[2] / "_" / "uganda_shocks.py"
occurrence = _leaf.load_callable(_rule, "occurrence")
served = _leaf.load_callable(_rule, "served")

#shock dataset
df = get_dataframe('../Data/GSEC16.dta')
# GH #1917, THE RULE: a row is a shock the household reported (Q3 h16q3 Yes), or
# a row with any recorded follow-up -- year (Q5 h16q5), duration (Q6 h16q6) or
# coping (Q7 h16q7a-c) -- whatever Q3 says.  No month is asked, and no cover is
# read, so there is no stock path to append to.
df['Experienced'] = occurrence(df['h16q3'], '2005-06')
df = df[served(df, ['h16q5', 'h16q6', 'h16q7a', 'h16q7b', 'h16q7c'])]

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
                    "Year": df.h16q5.tolist(),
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

to_parquet(shocks, 'shocks.parquet')

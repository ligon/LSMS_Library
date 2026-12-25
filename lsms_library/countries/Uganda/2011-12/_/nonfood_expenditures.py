#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
import sys
sys.path.append('../../_')
from uganda import nonfood_expenditures

round = '2011-12'

myvars = dict(fn='../Data/GSEC15C.dta',
              item='h15cq2',
              HHID='HHID',
              purchased='h15cq5',
              away=None,
              produced='h15cq7',
              given='h15cq9')

# The 365-day section, served with RecallWindow '12 months'.
myvars['last_365_days'] = dict(
        fn='../Data/GSEC15D.dta', item='h15dq2', HHID='HHID',
        purchased='h15dq5', produced='h15dq7', given='h15dq9',
        # The file has the furniture and education codes a second time, with a digit added.
        recode={3011: 301, 3022: 302, 3033: 303, 3044: 304, 3055: 305, 3066: 306,
                6011: 601, 6022: 602, 6033: 603, 6044: 604, 6055: 605})

x = nonfood_expenditures(**myvars)

# `t` is stamped by the WAVE script, mirroring the sibling food_acquired path
# (2013-14/_/food_acquired.py):  uganda.nonfood_expenditures returns the long
# (i, j) x Expenditure frame, and this is the only place that knows the wave.
x['t'] = round
x = x.reset_index().set_index(['t', 'i', 'j'])

assert x.index.is_unique, 'Non-unique (t, i, j) index!  Fix me!'
assert len(x) > 0, 'nonfood_expenditures produced no rows'

to_parquet(x, 'nonfood_expenditures.parquet')

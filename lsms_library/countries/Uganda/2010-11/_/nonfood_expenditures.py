#!/usr/bin/env python
from lsms_library.local_tools import format_id, to_parquet
import sys
sys.path.append('../../_')
from uganda import nonfood_expenditures

round = '2010-11'

myvars = dict(fn='../Data/GSEC15c.dta',
              item='h15cq2',
              HHID='hh',
              purchased='h15cq5',
              away=None,
              produced='h15cq7',
              given='h15cq9')

# The 365-day section, served with RecallWindow '12 months'.
myvars['last_365_days'] = dict(
        fn='../Data/GSEC15d.dta', item='h15dq2', HHID='hh',
        purchased='h15dq5', produced='h15dq7', given='h15dq9')

x = nonfood_expenditures(**myvars)
# GSEC15c.hh is numeric; use the same household spelling as sample (GH #1291).
x = x.rename(index=format_id, level='i')

# `t` is stamped by the WAVE script, mirroring the sibling food_acquired path
# (2013-14/_/food_acquired.py):  uganda.nonfood_expenditures returns the long
# (i, j) x Expenditure frame, and this is the only place that knows the wave.
x['t'] = round
x = x.reset_index().set_index(['t', 'i', 'j'])

assert x.index.is_unique, 'Non-unique (t, i, j) index!  Fix me!'
assert len(x) > 0, 'nonfood_expenditures produced no rows'

to_parquet(x, 'nonfood_expenditures.parquet')

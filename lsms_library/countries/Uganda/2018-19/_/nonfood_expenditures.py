#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
import sys
sys.path.append('../../_')
from uganda import nonfood_expenditures, recorded_total

round = '2018-19'

myvars = dict(fn='../Data/GSEC15C.dta',
              item='CEC02',
              HHID='hhid',
              purchased='CEC05',
              away=None,
              produced='CEC07',
              given='CEC09',
              # 506 is transport to and from a health facility here, and 507 the health total
              # (_/CONTENTS.org, "The health total is not an item").
              recode={506: 5041},
              total=recorded_total('health', round))

# The 365-day section, served with RecallWindow '12 months'.
myvars['last_365_days'] = dict(
        fn='../Data/GSEC15D.dta', item='CED02', HHID='hhid',
        purchased='CED03', produced='CED04', given='CED05',
        # Bed sheets have a code of their own (3031), so 303 is curtains only.
        recode={303: 3032},
        total=recorded_total('education', round, '../Data/GSEC4.dta'))

x = nonfood_expenditures(**myvars)

# `t` is stamped by the WAVE script, mirroring the sibling food_acquired path
# (2013-14/_/food_acquired.py):  uganda.nonfood_expenditures returns the long
# (i, j) x Expenditure frame, and this is the only place that knows the wave.
x['t'] = round
x = x.reset_index().set_index(['t', 'i', 'j'])

assert x.index.is_unique, 'Non-unique (t, i, j) index!  Fix me!'
assert len(x) > 0, 'nonfood_expenditures produced no rows'

to_parquet(x, 'nonfood_expenditures.parquet')

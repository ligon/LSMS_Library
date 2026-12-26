#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
import sys
sys.path.append('../../_')
from uganda import nonfood_expenditures, recorded_total

round = '2019-20'

myvars = dict(fn='../Data/HH/gsec15c.dta',
              item='CEC02',
              HHID='hhid',
              purchased='CEC05',
              away=None,
              produced='CEC07',
              given='CEC09',
              # 506 is transport to and from a health facility here, and 507 the health total
              # (_/CONTENTS.org, "The health total is not an item").
              # 4651 is motorcycle taxi fares in this round, whatever its label says; repairs are
              # 4624 (_/CONTENTS.org, "In 2019-20, code 4651 is motorcycle taxi fares").
              recode={506: 5041, 4651: 465},
              total=recorded_total('health', round, '../Data/HH/gsec5.dta'))

# The 365-day section, served with RecallWindow '12 months'.
myvars['last_365_days'] = dict(
        fn='../Data/HH/gsec15d.dta', item='CED02', HHID='hhid',
        purchased='CED03', produced='CED04', given='CED05',
        total=recorded_total('education', round, '../Data/HH/gsec4.dta'))

x = nonfood_expenditures(**myvars)

# `t` is stamped by the WAVE script, mirroring the sibling food_acquired path
# (2013-14/_/food_acquired.py):  uganda.nonfood_expenditures returns the long
# (i, j) x Expenditure frame, and this is the only place that knows the wave.
x['t'] = round
x = x.reset_index().set_index(['t', 'i', 'j'])

assert x.index.is_unique, 'Non-unique (t, i, j) index!  Fix me!'
assert len(x) > 0, 'nonfood_expenditures produced no rows'

to_parquet(x, 'nonfood_expenditures.parquet')

#!/usr/bin/env python
from lsms_library.local_tools import to_parquet
import sys
sys.path.append('../../_')
from uganda import nonfood_expenditures

round = '2005-06'

myvars = dict(fn='../Data/GSEC14B.dta',
              item='h14bq2',
              HHID='HHID',
              purchased='h14bq5',
              away=None,
              produced='h14bq7',
              given='h14bq9')

# The 365-day section, served with RecallWindow '12 months'.
myvars['last_365_days'] = dict(
        fn='../Data/GSEC14C.dta', item='h14cq2', HHID='HHID',
        purchased='h14cq3', produced='h14cq4', given='h14cq5',
        # The 2005-06 form numbers this section its own way (p. 21-22).
        recode={209: 204, 210: 205, 221: 206, 222: 207, 223: 208, 229: 209,
                401: 301, 402: 302, 403: 303, 404: 304, 405: 305, 409: 306,
                421: 401, 422: 402, 423: 403, 424: 404, 425: 405, 426: 406,
                427: 407, 428: 408, 429: 409, 430: 410, 431: 411,
                441: 501, 442: 502, 443: 503, 444: 504, 445: 505, 449: 506,
                609: 605, 610: 606, 801: 701, 802: 702, 809: 703})

x = nonfood_expenditures(**myvars)

# `t` is stamped by the WAVE script, mirroring the sibling food_acquired path
# (2013-14/_/food_acquired.py):  uganda.nonfood_expenditures returns the long
# (i, j) x Expenditure frame, and this is the only place that knows the wave.
x['t'] = round
x = x.reset_index().set_index(['t', 'i', 'j'])

assert x.index.is_unique, 'Non-unique (t, i, j) index!  Fix me!'
assert len(x) > 0, 'nonfood_expenditures produced no rows'

to_parquet(x, 'nonfood_expenditures.parquet')

#!/usr/bin/env python3
"""Household labour earnings for Uganda 2013-14 (GH #2182).

A reported amount is summed as before; a household whose amounts are all blank
is served 0 only through the paid-employment screen, and is otherwise dropped.
The rule, the screen and the routing are uganda.EARNINGS_SOURCES /
uganda.earnings_household_rule.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from uganda import earnings_for_wave

fn = '../Data/GSEC8_1.dta'
df = get_dataframe(fn, convert_categoricals=False)
native = get_dataframe(fn, convert_categoricals=False, missing_codes=False)

to_parquet(earnings_for_wave(df, '2013-14', native), 'earnings.parquet')

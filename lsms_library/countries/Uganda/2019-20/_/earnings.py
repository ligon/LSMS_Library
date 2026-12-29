#!/usr/bin/env python3
"""Household labour earnings for Uganda 2019-20 (GH #2182).

A reported amount is summed as before; a household whose amounts are all blank
is served 0 only through the paid-employment screen (members below Section 8's
age floor with a blank screen are not judged), and is otherwise dropped.
The rule, the screen and the routing are uganda.EARNINGS_SOURCES /
uganda.earnings_household_rule.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from uganda import earnings_for_wave

fn = '../Data/HH/gsec8.dta'
df = get_dataframe(fn, convert_categoricals=False)
native = get_dataframe(fn, convert_categoricals=False, missing_codes=False)
# The GSEC2 ages: a member below Section 8's floor with a blank screen is not judged.
roster = get_dataframe('../Data/HH/gsec2.dta', convert_categoricals=False)

to_parquet(earnings_for_wave(df, '2019-20', native, roster), 'earnings.parquet')

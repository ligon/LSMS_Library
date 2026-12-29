#!/usr/bin/env python3
"""Person-level seven-day work for Uganda 2009-10 (GH #2183).

GSEC8 Q4 / Q6 / Q8 / Q12 (h8q04 / h8q06 / h8q08 / h8q12); roster age h2q8.
Yes / No / blank are served True / False / NA; working_age is the roster age
at or above the module's floor.  The rule is uganda.PEOPLE_LAST7DAYS_SOURCES
/ people_last7days_for_wave.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from uganda import people_last7days_for_wave

activity = get_dataframe('../Data/GSEC8.dta', convert_categoricals=False)
roster = get_dataframe('../Data/GSEC2.dta', convert_categoricals=False)

df = people_last7days_for_wave('2009-10', activity, roster)
assert len(df) > 0 and df.index.is_unique, '2009-10: people_last7days is empty or not unique'
to_parquet(df, 'people_last7days.parquet')

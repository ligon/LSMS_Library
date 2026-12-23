#!/usr/bin/env python3
"""Person-level seven-day work for Uganda 2005-06 (GH #2183).

GSEC7 (Section 7A) cols 2-4: hh7q2 wage employment, hh7q3 agriculture incl.
the household farm, hh7q4 non-farm self-employment incl. family workers;
roster age h2q9.  Yes / No / blank are served True / False / NA; working_age
is the roster age at or above the module's floor.  The rule is
uganda.PEOPLE_LAST7DAYS_SOURCES / people_last7days_for_wave.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from uganda import people_last7days_for_wave

activity = get_dataframe('../Data/GSEC7.dta', convert_categoricals=False)
roster = get_dataframe('../Data/GSEC2.dta', convert_categoricals=False)

df = people_last7days_for_wave('2005-06', activity, roster)
assert len(df) > 0 and df.index.is_unique, '2005-06: people_last7days is empty or not unique'
to_parquet(df, 'people_last7days.parquet')

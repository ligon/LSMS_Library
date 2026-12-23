#!/usr/bin/env python3
"""Pay terms and last-week hours per job for Uganda 2018-19 (GH #2182 stage 2, ruling B1).

GSEC8 as recorded: the set rate (Q31A) and its period (Q31C), Q30B weeks per
month and the seven daily hour cells (Q36A-G) of the main job.  Hours are
summed and the days with hours counted (Uganda::labor::last-week-hours).  The
rule is uganda.PAY_TERMS_SOURCES / labor_for_wave.  The 2018-19 second-job
Q45B / Q45C are not served (see uganda.py and CONTENTS.org).
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from uganda import labor_for_wave

df = get_dataframe('../Data/GSEC8.dta', convert_categoricals=False)

out = labor_for_wave(df, '2018-19')
assert len(out) > 0 and out.index.is_unique, '2018-19: labor is empty or not unique'
to_parquet(out, 'labor.parquet')

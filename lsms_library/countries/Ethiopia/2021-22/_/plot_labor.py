#!/usr/bin/env python
"""Build plot_labor for Ethiopia ESS 2021-22 (Wave 5; GAP 3.2).

Plot labor person-DAYS at (t, i, plot_id, source).  Same RENUMBERED §3-PP /
§10-PH scheme as W4 (hired s3q30a..i / s10q01a..i; family s3q29* / s10q02*,
4 member slots; other s3q31a..f / s10q03a..f).  W5 adds a parallel set of
'c2/f2/i2' in-kind-wage columns that the WB code ignores -- we use the cash
daily wage (a..i base columns) for the reported Wage, as the .do does.
i = household_id (matches sample().i for W5).
See ../../2011-12/_/plot_labor.py for the column-block layout.
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import plot_labor_colmap, plot_labor_for_wave


pp = get_dataframe('../Data/sect3_pp_w5.dta',  convert_categoricals=False)
ph = get_dataframe('../Data/sect10_ph_w5.dta', convert_categoricals=False)

df = plot_labor_for_wave('2021-22', pp, ph, plot_labor_colmap('2021-22'))

assert len(df) > 0, "plot_labor 2021-22 produced no rows"
to_parquet(df, 'plot_labor.parquet')

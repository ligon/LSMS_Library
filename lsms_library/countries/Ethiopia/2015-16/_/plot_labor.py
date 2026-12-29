#!/usr/bin/env python
"""Build plot_labor for Ethiopia ESS 2015-16 (Wave 3; GAP 3.2).

Plot labor person-DAYS at (t, i, plot_id, source).  Same §3-PP / §10-PH
variable naming as W1/W2 (pp_s3q27/28/29, ph_s10q01/02/03); the PP/PH
family blocks carry 4 member slots this wave (16 sub-columns each).
i = household_id2 (matches sample().i / plot_features for W3).
See ../../2011-12/_/plot_labor.py for the column-block layout.
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import plot_labor_colmap, plot_labor_for_wave


pp = get_dataframe('../Data/sect3_pp_w3.dta',  convert_categoricals=False)
ph = get_dataframe('../Data/sect10_ph_w3.dta', convert_categoricals=False)

df = plot_labor_for_wave('2015-16', pp, ph, plot_labor_colmap('2015-16'))

assert len(df) > 0, "plot_labor 2015-16 produced no rows"
to_parquet(df, 'plot_labor.parquet')

#!/usr/bin/env python
"""Build plot_labor for Ethiopia ESS 2013-14 (Wave 2; GAP 3.2).

Plot labor person-DAYS at (t, i, plot_id, source).  Same §3-PP / §10-PH
variable naming as W1 (pp_s3q27/28/29, ph_s10q01/02/03); the PP/PH family
blocks carry 7 / 8 member slots this wave (28 / 32 sub-columns).
i = household_id2 (matches sample().i / plot_features for W2).
See ../../2011-12/_/plot_labor.py for the column-block layout.
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import plot_labor_colmap, plot_labor_for_wave


pp = get_dataframe('../Data/sect3_pp_w2.dta',  convert_categoricals=False)
ph = get_dataframe('../Data/sect10_ph_w2.dta', convert_categoricals=False)

df = plot_labor_for_wave('2013-14', pp, ph, plot_labor_colmap('2013-14'))

assert len(df) > 0, "plot_labor 2013-14 produced no rows"
to_parquet(df, 'plot_labor.parquet')

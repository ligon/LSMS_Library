#!/usr/bin/env python
"""Build plot_labor for Ethiopia ESS 2018-19 (Wave 4; GAP 3.2).

Plot labor person-DAYS at (t, i, plot_id, source).  W4 RENUMBERED the §3-PP
labor blocks vs W1-W3 (and dropped the hh_/pp_ prefix): hired s3q30a..i,
family s3q29* (4 member slots), other s3q31a..f.  §10-PH labor: hired
s10q01a..i, family s10q02* (4 member slots), other s10q03a..f.  The W4 §10
file has NO crop_code, but our grain is (plot, source) so the helper sums
over crops to the plot regardless.
i = household_id (W4 is an entirely new sample; matches sample().i).
See ../../2011-12/_/plot_labor.py for the column-block layout.
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import plot_labor_colmap, plot_labor_for_wave


pp = get_dataframe('../Data/sect3_pp_w4.dta',  convert_categoricals=False)
ph = get_dataframe('../Data/sect10_ph_w4.dta', convert_categoricals=False)

df = plot_labor_for_wave('2018-19', pp, ph, plot_labor_colmap('2018-19'))

assert len(df) > 0, "plot_labor 2018-19 produced no rows"
to_parquet(df, 'plot_labor.parquet')

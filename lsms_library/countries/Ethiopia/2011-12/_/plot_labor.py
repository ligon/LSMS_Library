#!/usr/bin/env python
"""Build plot_labor for Ethiopia ESS 2011-12 (Wave 1; GAP 3.2).

Plot labor person-DAYS at (t, i, plot_id, source) with source in
{family, hired, other}, plus the reported cash wage paid to hired labor.
Reproduces the REPORTED item-level data the WB code reads
(ETH_ESS1.do:554-799) -- NOT the WB total_labor_days / total_*_labor_days
sums or the valuation_median_wages imputed wage.

W1 sources / vars:
  post-PLANTING §3 plot roster (sect3_pp_w1): hired pp_s3q28_a..i
    (a=#men b=days/man c=man-wage d=#women e=days/woman f=woman-wage
    g=#child h=days/child i=child-wage); family pp_s3q27_* (6 member slots,
    did/weeks/days at letter-stride 4); other pp_s3q29_a..f (a=#men
    b=days/man c=#women d=days/woman e=#child f=days/child).
    Restricted to cultivated plots (pp_s3q03 in {1,2}), as the WB does.
  post-HARVEST §10 labor (sect10_ph_w1): hired ph_s10q01_a..i; family
    ph_s10q02_* (8 member slots); other ph_s10q03_a..f.  This file is
    plot x crop; the helper sums its days over crops to the plot.
i = household_id (matches sample().i for W1).
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import plot_labor_colmap, plot_labor_for_wave


pp = get_dataframe('../Data/sect3_pp_w1.dta',  convert_categoricals=False)
ph = get_dataframe('../Data/sect10_ph_w1.dta', convert_categoricals=False)

df = plot_labor_for_wave('2011-12', pp, ph, plot_labor_colmap('2011-12'))

assert len(df) > 0, "plot_labor 2011-12 produced no rows"
to_parquet(df, 'plot_labor.parquet')

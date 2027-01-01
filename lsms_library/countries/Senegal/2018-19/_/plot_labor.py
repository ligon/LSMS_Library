"""Build plot_labor for Senegal EHCVM 2018-19 (GH #2142, #2774).

Source: s16a_me_sen2018.dta, the parcel file plot_features also reads, so the
plot ids agree.  One row per (plot, source), source = family or hired; EHCVM
asks for family and non-family labour only.

  family PersonDays = the members' days, 16A.33 / 35 / 37, summed.
  hired PersonDays  = workers x days, 16A.39 / 41 / 43 columns a and b, summed.
  hired Wage        = the category totals of pay, column c, summed (CFA francs).

The construction is senegal.plot_labor_for_wave, shared with 2021-22.  See
_/CONTENTS.org.
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from senegal import plot_labor_for_wave


src = get_dataframe('../Data/s16a_me_sen2018.dta', convert_categoricals=False)
df = plot_labor_for_wave('2018-19', src)

assert df.index.is_unique, 'Non-unique (t, i, plot_id, source) index in plot_labor 2018-19'
assert len(df) > 0, 'plot_labor 2018-19 produced no rows'

to_parquet(df, 'plot_labor.parquet')

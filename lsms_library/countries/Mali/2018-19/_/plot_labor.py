"""Build plot_labor for Mali EHCVM 2018-19 (GH #2009).

Single source file: s16a_me_mli2018.dta, the s16a parcel module that
plot_features reads, so plot_id ("{s16aq02}_{s16aq03}") and i are the
spellings plot_features and crop_production serve.  family PersonDays is the
sum of the per-member day cells of 16A.33/35/37; hired Wage is the sum of the
per-category totals paid in 16A.39/41/43, and hired PersonDays the sum of
workers x days (ruling Q1 (a), 2026-12-20, against the form's "jours total").
See mali.py, "plot_labor: the EHCVM waves", and CONTENTS.org (2026-12-20).
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from mali import ehcvm_plot_labor

src = get_dataframe('../Data/s16a_me_mli2018.dta', convert_categoricals=False)
df = ehcvm_plot_labor(src, '2018-19')

assert len(df) > 0, 'plot_labor 2018-19 produced no rows'
assert df.index.is_unique, 'Non-unique (t, i, plot_id, source) in plot_labor 2018-19'

to_parquet(df, 'plot_labor.parquet')

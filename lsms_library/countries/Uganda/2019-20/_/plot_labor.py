#!/usr/bin/env python
"""plot_labor for Uganda UNPS 2019-20 (GAP 3 item-level build).

Reads AGSEC3A (season 1) + AGSEC3B (season 2) plot-input modules, and the
per-member family-labor rosters Data1/Agric/AGSEC3A_1 / AGSEC3B_1 (GH #2142),
via get_dataframe and emits a canonical (t,i,plot_id,source,season,labor_obs) parquet of
REPORTED plot-labor person-days (PersonDays) and the reported hired wage
(Wage).  Source axis in {family, hired, other}.  See uganda.LABOR_COLMAPS
for the per-wave column map.  Only REPORTED person-days are kept -- the WB
per-parcel total_*_labor_days sums and median-wage hired_labor_value are
transformations, never stored here.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from uganda import plot_labor_for_wave, LABOR_COLMAPS

t = '2019-20'

def _try(path):
    try:
        return get_dataframe(path, convert_categoricals=False)
    except Exception:
        return None

df3a = _try('../Data/Agric/agsec3a.dta')
df3b = _try('../Data/Agric/agsec3b.dta')

# Family labor (GH #2142).  2019-20 asks it per household member in separate
# rosters, which the release ships only under Data1/Agric (Data1's agsec3a /
# agsec3b are the same blobs as Data's).  Read loudly: a roster that cannot be
# read must fail the build, not serve hired-only labor as if that were all.
family_rosters = {
    'A': get_dataframe('../Data1/Agric/AGSEC3A_1.dta', convert_categoricals=False),
    'B': get_dataframe('../Data1/Agric/AGSEC3B_1.dta', convert_categoricals=False),
}

df = plot_labor_for_wave(t, df3a, df3b, LABOR_COLMAPS[t],
                         source_refs={'A': '../Data/Agric/agsec3a.dta', 'B': '../Data/Agric/agsec3b.dta'},
                         family_rosters=family_rosters)
assert len(df) > 0, f"plot_labor produced no rows for {t}"
assert df.index.is_unique, f"Non-unique plot_labor index for {t}"
to_parquet(df, 'plot_labor.parquet')

"""Build plot_features for Niger ECVMA 2014-15 from Section 1 (GH #2187).

Source: the passage-1 parcel roster ECVMA2_AS1P1.dta.  One row per parcel;
plot_id = "{AS01Q01}_{AS01Q03}", the key crop_production reads from section
2E.  i is built from (GRAPPE, MENAGE, EXTENSION) via niger.i, as every
2014-15 table builds it (GH #679; EXTENSION 2 is a split-off household).
The area rule, the codes decoded at the read, and the code maps for tenure,
the land document, soil and water source are in
Niger/_/niger.py:plot_features_for_ecvma.
"""
from pathlib import Path

import pandas as pd

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet

# Bind the country helper named by this Wave's cache key (ledger GH #1742).
_country = get_formatting_functions(
    Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')
niger_i = _country['i']
plot_features_for_ecvma = _country['plot_features_for_ecvma']

src = get_dataframe('../Data/NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS1P1.dta',
                    convert_categoricals=False)
hh = src.apply(lambda r: niger_i(pd.Series([r['GRAPPE'], r['MENAGE'], r['EXTENSION']],
                                           index=['GRAPPE', 'MENAGE', 'EXTENSION'])), axis=1)

df = plot_features_for_ecvma('2014-15', src, hh, dict(
    passage='PASSAGE', field_no='AS01Q01', parcel_no='AS01Q03',
    area_est='AS01Q06', area_gps='AS01Q07', gps_measured='AS01Q11',
    tenure='AS01Q14', document='AS01Q15', soil='AS01Q23',
    water_main='AS01Q31', water_other_used='AS01Q35', water_second='AS01Q36'))

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2014-15"
assert len(df) > 0, "plot_features 2014-15 produced no rows"

to_parquet(df, 'plot_features.parquet')

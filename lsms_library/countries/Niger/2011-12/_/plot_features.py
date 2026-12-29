"""Build plot_features for Niger ECVMA 2011-12 from Section 1 (GH #2187).

Source: the passage-1 parcel roster ecvmaas1_p1_en.dta (the English-labelled
release of ecvmaas1_p1.dta; the data are identical, and 2011-12 plot_labor
reads the French file).  One row per parcel; plot_id = "{as01q03}_{as01q05}",
the key crop_production reads from section 2E.  hid is grappe*100+menage.
The area rule, the codes decoded at the read, and the code maps for tenure,
the land document, soil and water source are in
Niger/_/niger.py:plot_features_for_ecvma.  niger.py:ecvma_parcel_answers then
adds, beside those columns, use and area worked in the rains, the parcel
amounts, access, and the second visit's parcel roster ecvmaas1_p2_en.dta
(issues 2361, 2362, 2363).  The native reads (missing_codes=False) say WHICH
code a decoded cell held; no value is taken from them.
"""
from pathlib import Path

import pandas as pd

from lsms_library.local_tools import get_dataframe, get_formatting_functions, to_parquet

# Bind the country helper named by this Wave's cache key (ledger GH #1742).
_country = get_formatting_functions(
    Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')
niger_i = _country['i']
plot_features_for_ecvma = _country['plot_features_for_ecvma']
ecvma_parcel_answers = _country['ecvma_parcel_answers']
ecvma_area_rulings = _country['ecvma_area_rulings']

src = get_dataframe('../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p1_en.dta',
                    convert_categoricals=False)
hh = src['hid'].apply(lambda x: niger_i(x) if pd.notna(x) else pd.NA)

df = plot_features_for_ecvma('2011-12', src, hh, dict(
    passage='passage', field_no='as01q03', parcel_no='as01q05',
    area_est='as01q08', area_gps='as01q09', gps_measured='as01q13',
    tenure='as01q16', document='as01q18', soil='as01q23',
    water_rain='as01q39', water_dry='as01q34a', water_dry2='as01q38a'))

native = get_dataframe('../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p1_en.dta',
                       convert_categoricals=False, missing_codes=False)
src2 = get_dataframe('../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p2_en.dta',
                     convert_categoricals=False)
native2 = get_dataframe('../Data/NER_2011_ECVMA_v01_M_Stata8/ecvmaas1_p2_en.dta',
                        convert_categoricals=False, missing_codes=False)
hh2 = src2['hid'].apply(lambda x: niger_i(x) if pd.notna(x) else pd.NA)

df = ecvma_parcel_answers(
    '2011-12', df,
    roster=(src, native, hh, dict(
        field_no='as01q03', parcel_no='as01q05', area_gps='as01q09', tenure='as01q16',
        distance='as01q10', transport='as01q11', minutes='as01q12',
        not_measured_reason='as01q14', sale_price='as01q20', rental_value='as01q21',
        rent_or_pledge='as01q22', current_use='as01q40', nonuse_reason='as01q41')),
    work=(src, native, hh, dict(
        field_no='as01q03', parcel_no='as01q05', rainy_use='as02aq04',
        rainy_area='as02aq05')),
    second=(src2, native2, hh2, dict(
        field_no='as01q03', parcel_no='as01q05', area_gps='as01q09',
        rainy_use='as02aq04')))

# GH #2364: ten parcels take the second visit's figure in Area; AreaCheck flags three.
df = ecvma_area_rulings('2011-12', df)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2011-12"
assert len(df) > 0, "plot_features 2011-12 produced no rows"

to_parquet(df, 'plot_features.parquet')

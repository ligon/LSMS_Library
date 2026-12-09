#!/usr/bin/env python
"""Build plot_features for Ethiopia ESS 2018-19 (Wave 4; GH #167).

One row per FIELD (sect3_pp_w4), parcel-level Tenure / SoilType
broadcast from sect2_pp_w4 via (holder_id, household_id, parcel_id).
W4 uses the s{N}q* variable naming (vs pp_s{N}q* in W1-W3) and the
full 1-8 acquire / 1-11 area-unit code schemes.  i = household_id
(matches sample().i for W4).  GPS 100% '**CONFIDENTIAL**' -> not
emitted.
"""
import sys

sys.path.append('../../_/')
sys.path.append('../../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet
from ethiopia import LOCAL_AREA_UNIT_FILE, LOCAL_AREA_UNIT_WAVES, plot_features_for_wave


WAVE = '2018-19'
# The helper computes the factor path, so declare it to the script scanner.
_LOCAL_AREA_SOURCE = '../Data/ET_local_area_unit_conversion.dta'
if (WAVE not in LOCAL_AREA_UNIT_WAVES
        or _LOCAL_AREA_SOURCE != f'../Data/{LOCAL_AREA_UNIT_FILE}'):
    raise RuntimeError(f'Ethiopia/{WAVE}: local area factor source declaration differs')


sect2 = get_dataframe('../Data/sect2_pp_w4.dta', convert_categoricals=False)
sect3 = get_dataframe('../Data/sect3_pp_w4.dta', convert_categoricals=False)

colmap = dict(
    hhid       = 'household_id',
    join_hhid  = 'household_id',
    holder_id  = 'holder_id',
    parcel_id  = 'parcel_id',
    field_id   = 'field_id',
    area_gps   = 's3q08',    # GPS-measured field area, square metres
    area_unit  = 's3q02b',   # farmer-estimate area unit code
    area_est   = 's3q02a',   # farmer-estimate area VALUE (GH #853)
    acquire    = 's2q05',    # how acquired -> Tenure
    soil_type  = 's2q16',
    irrigated  = 's3q17',    # 1 Yes / 2 No
    certificate= 's2q03',    # parcel has a certificate? 1 Yes / 2 No
    fallow     = 's3q03',    # field land-status (code 3 == Fallow)
    erosion    = 's3q38',    # erosion-control structure? 1 Yes / 2 No
    erosion_yes= 1, erosion_no = 2,   # W4-W5 code 1=Yes / 2=No
)

geovar = get_dataframe('../Data/ETH_PlotGeovariables_Y4.dta', convert_categoricals=False)
df = plot_features_for_wave(WAVE, sect2, sect3, colmap, geovar=geovar)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2018-19"
assert len(df) > 0, "plot_features 2018-19 produced no rows"

to_parquet(df, 'plot_features.parquet')

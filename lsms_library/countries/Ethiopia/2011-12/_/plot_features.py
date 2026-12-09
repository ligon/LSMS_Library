#!/usr/bin/env python
"""Build plot_features for Ethiopia ESS 2011-12 (Wave 1; GH #167).

One row per FIELD (sect3_pp_w1), with parcel-level Tenure broadcast
from sect2_pp_w1 via the holder-aware join key
(holder_id, household_id, parcel_id).  See
lsms_library/countries/Ethiopia/_/ethiopia.py:plot_features_for_wave.

W1 specifics: soil type is NOT asked (SoilType -> NaN); the acquire
question uses the narrow 1-6 scheme plus alias codes 10/11/12; the
field area unit code 7 means 'Other' (not 'Tilm' as in W2+).
GPS coordinates are 100% '**CONFIDENTIAL**' -> Latitude/Longitude
not emitted.  i = household_id (matches sample().i for W1).
"""
import importlib.util
from pathlib import Path

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Use the configured source included in this Wave's cache identity.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'ethiopia.py'
_spec = importlib.util.spec_from_file_location('_ethiopia_w1_plot_features_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
LOCAL_AREA_UNIT_FILE = _country.LOCAL_AREA_UNIT_FILE
LOCAL_AREA_UNIT_WAVES = _country.LOCAL_AREA_UNIT_WAVES
plot_features_for_wave = _country.plot_features_for_wave


WAVE = '2011-12'
# The helper computes the factor path, so declare it to the script scanner.
_LOCAL_AREA_SOURCE = '../Data/ET_local_area_unit_conversion.dta'
if (WAVE not in LOCAL_AREA_UNIT_WAVES
        or _LOCAL_AREA_SOURCE != f'../Data/{LOCAL_AREA_UNIT_FILE}'):
    raise RuntimeError(f'Ethiopia/{WAVE}: local area factor source declaration differs')


sect2 = get_dataframe('../Data/sect2_pp_w1.dta', convert_categoricals=False)
sect3 = get_dataframe('../Data/sect3_pp_w1.dta', convert_categoricals=False)

colmap = dict(
    hhid       = 'household_id',
    join_hhid  = 'household_id',
    holder_id  = 'holder_id',
    parcel_id  = 'parcel_id',
    field_id   = 'field_id',
    area_gps   = 'pp_s3q05_a',   # GPS-measured field area, square metres
    area_unit  = 'pp_s3q02_c',   # farmer-estimate area unit code
    area_est   = 'pp_s3q02_a',   # farmer-estimate area VALUE (GH #853)
    acquire    = 'pp_s2q03',     # how the parcel was acquired -> Tenure
    irrigated  = 'pp_s3q12',     # 1 Yes / 2 No
    certificate= 'pp_s2q04',     # parcel has a certificate? 1 Yes / 2 No
    fallow     = 'pp_s3q03',     # field land-status (code 3 == Fallow)
    erosion    = 'pp_s3q32',     # erosion-control structure?
    erosion_yes= 2, erosion_no = 1,   # W1-W3 code 2=Yes / 1=No
    # soil_type: not asked in W1 -> SoilType NaN
)

geovar = get_dataframe('../Data/Pub_ETH_PlotGeovariables_Y1.dta', convert_categoricals=False)
df = plot_features_for_wave(WAVE, sect2, sect3, colmap, geovar=geovar)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2011-12"
assert len(df) > 0, "plot_features 2011-12 produced no rows"

to_parquet(df, 'plot_features.parquet')

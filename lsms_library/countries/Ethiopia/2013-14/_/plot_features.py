#!/usr/bin/env python
"""Build plot_features for Ethiopia ESS 2013-14 (Wave 2; GH #167).

One row per FIELD (sect3_pp_w2), with parcel-level Tenure / SoilType
broadcast from sect2_pp_w2 via the holder-aware join key
(holder_id, household_id, parcel_id).

i = household_id2 (NOT household_id): the W2 sample() and
household_roster index on household_id2, and only household_id2
overlaps the sample spine (99.3% vs 0% for household_id).  GPS
coordinates are 100% '**CONFIDENTIAL**' -> Latitude/Longitude not
emitted.
"""
import importlib.util
from pathlib import Path

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Use the configured source included in this Wave's cache identity.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'ethiopia.py'
_spec = importlib.util.spec_from_file_location('_ethiopia_w2_plot_features_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
LOCAL_AREA_UNIT_FILE = _country.LOCAL_AREA_UNIT_FILE
LOCAL_AREA_UNIT_WAVES = _country.LOCAL_AREA_UNIT_WAVES
plot_features_for_wave = _country.plot_features_for_wave


WAVE = '2013-14'
# The helper computes the factor path, so declare it to the script scanner.
_LOCAL_AREA_SOURCE = '../Data/ET_local_area_unit_conversion.dta'
if (WAVE not in LOCAL_AREA_UNIT_WAVES
        or _LOCAL_AREA_SOURCE != f'../Data/{LOCAL_AREA_UNIT_FILE}'):
    raise RuntimeError(f'Ethiopia/{WAVE}: local area factor source declaration differs')


sect2 = get_dataframe('../Data/sect2_pp_w2.dta', convert_categoricals=False)
sect3 = get_dataframe('../Data/sect3_pp_w2.dta', convert_categoricals=False)

colmap = dict(
    hhid       = 'household_id2',  # EMITTED i; matches sample().i for W2
    join_hhid  = 'household_id',   # join key (present in both files)
    holder_id  = 'holder_id',
    parcel_id  = 'parcel_id',
    field_id   = 'field_id',
    area_gps   = 'pp_s3q05_a',
    area_unit  = 'pp_s3q02_c',
    area_est   = 'pp_s3q02_a',   # farmer-estimate area VALUE (GH #853)
    acquire    = 'pp_s2q03',
    soil_type  = 'pp_s2q14',
    irrigated  = 'pp_s3q12',
    certificate= 'pp_s2q04',     # 1 Yes / 2 No
    fallow     = 'pp_s3q03',     # field land-status (code 3 == Fallow)
    erosion    = 'pp_s3q32',     # erosion-control structure?
    erosion_yes= 2, erosion_no = 1,   # W1-W3 code 2=Yes / 1=No
)

geovar = get_dataframe('../Data/Pub_ETH_PlotGeovariables_Y2.dta', convert_categoricals=False)
df = plot_features_for_wave(WAVE, sect2, sect3, colmap, geovar=geovar)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2013-14"
assert len(df) > 0, "plot_features 2013-14 produced no rows"

to_parquet(df, 'plot_features.parquet')

#!/usr/bin/env python
"""Build plot_features for Ethiopia ESS 2021-22 (Wave 5; GH #167).

One row per FIELD (sect3_pp_w5), parcel-level Tenure / SoilType
broadcast from sect2_pp_w5 via (holder_id, household_id, parcel_id).
Same s{N}q* variable scheme as W4.  i = household_id (matches
sample().i for W5).  GPS 100% '**CONFIDENTIAL**' -> not emitted.
"""
import importlib.util
from pathlib import Path

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Read the configured helper named by this Wave's key, not named-import bytecode.
_COUNTRY_SOURCE = Path(__file__).absolute().parents[2] / '_' / 'ethiopia.py'
_spec = importlib.util.spec_from_file_location('_ethiopia_w5_plot_features_country', _COUNTRY_SOURCE)
_country = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _country)
plot_features_for_wave = _country.plot_features_for_wave


sect2 = get_dataframe('../Data/sect2_pp_w5.dta', convert_categoricals=False)
sect3 = get_dataframe('../Data/sect3_pp_w5.dta', convert_categoricals=False)

colmap = dict(
    hhid       = 'household_id',
    join_hhid  = 'household_id',
    holder_id  = 'holder_id',
    parcel_id  = 'parcel_id',
    field_id   = 'field_id',
    area_gps   = 's3q08',
    area_unit  = 's3q02b',
    area_est   = 's3q02a',   # farmer-estimate area VALUE (GH #853;
                             # W5 ships no WB woreda table -> no
                             # conversion, and we do not borrow one)
    acquire    = 's2q05',
    soil_type  = 's2q16',
    irrigated  = 's3q17',
    certificate= 's2q03',    # parcel has a certificate? 1 Yes / 2 No
    fallow     = 's3q03',    # field land-status (code 3 == Fallow)
    erosion    = 's3q38',    # erosion-control structure? 1 Yes / 2 No
    erosion_yes= 1, erosion_no = 2,   # W4-W5 code 1=Yes / 2=No
)

geovar = get_dataframe('../Data/Pub_ETH_PlotGeovariables_Y5.dta', convert_categoricals=False)
df = plot_features_for_wave('2021-22', sect2, sect3, colmap, geovar=geovar)

assert df.index.is_unique, "Non-unique (t, i, plot_id) index in plot_features 2021-22"
assert len(df) > 0, "plot_features 2021-22 produced no rows"

to_parquet(df, 'plot_features.parquet')

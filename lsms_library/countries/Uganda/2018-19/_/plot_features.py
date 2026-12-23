"""plot_features for Uganda UNPS 2018-19 (GH #167 Phase 1).

This wave switches to a new HHID scheme (`hhid` = 32-char hash) and
q-prefix `s2aq*` for the AGSEC2A columns.  AGSEC2B uses `s2aq0*`
(leading zero on the 2-digit codes — different from AGSEC2A's `s2aq*`).
Water-source column kept its legacy `a2aq18` name (one column the
schema didn't rename).  ~98.3% of HHs map cleanly to sample.
"""
import importlib.util
from pathlib import Path
import pandas as pd

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# The Wave key already names this country source (#1288).
_spec = importlib.util.spec_from_file_location(
    'uganda', Path(__file__).absolute().parents[2] / '_' / 'uganda.py')
_uganda = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _uganda)
plot_features_for_wave = _uganda.plot_features_for_wave
unchanged_household_carry = _uganda.unchanged_household_carry


df_2a = get_dataframe('../Data/AGSEC2A.dta', convert_categoricals=False)
df_2b = get_dataframe('../Data/AGSEC2B.dta', convert_categoricals=False)

colmap_2a = dict(
    hhid          = 'hhid',
    parcel_id     = 'parcelID',
    area_gps      = 's2aq4',
    area_est      = 's2aq5',
    tenure_system = 's2aq7',
    acquire       = 's2aq8',
    soil_type     = 's2aq16',
    water_source  = 'a2aq18',
    certificate   = 's2aq23',   # formal certificate of title (1-3=Yes, 4=No)
    erosion       = 's2aq22a',  # erosion-control facility (method code; 8=None)
)
colmap_2b = dict(
    hhid          = 'hhid',
    parcel_id     = 'parcelID',
    area_gps      = 's2aq04',
    area_est      = 's2aq05',
    tenure_system = 's2aq07',
    acquire       = 's2aq08',
    soil_type     = 's2aq16',
    water_source  = 'a2aq18',
    # No certificate question for use-rights (AGSEC2B) parcels.
    erosion       = 's2aq22a',  # erosion-control facility (method code; 8=None)
)

df_a = plot_features_for_wave('2018-19', df_2a, None, colmap_2a)
df_b = plot_features_for_wave('2018-19', None, df_2b, colmap_2b)
df = pd.concat([df_a, df_b])
assert df.index.is_unique
assert len(df) > 0

# GH #2126 (U15): a household whose parcels all "remained the same" since
# 2015-16 carries its 2015-16 total area on one plot_id='Farm-level' row
# (registered derivation Uganda::plot_features::unchanged-household-carry).
# The 2015-16 parcels and GSEC1's t0_hhid are read only if a parcel is unchanged.
df = unchanged_household_carry(
    df, {'A': df_2a, 'B': df_2b},
    lambda: get_dataframe('../Data/GSEC1.dta', convert_categoricals=False),
    lambda: (get_dataframe('../../2015-16/Data/AGSEC2A.dta', convert_categoricals=False),
             get_dataframe('../../2015-16/Data/AGSEC2B.dta', convert_categoricals=False)))
assert df.index.is_unique
to_parquet(df, 'plot_features.parquet')

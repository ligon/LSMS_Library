"""plot_features for Uganda UNPS 2011-12 (GH #167 Phase 1).

First wave with the modern `parcelID` column name.  AGSEC2A's `a2aq18`
has a Stata label bug — labeled "main water source" but the value
codes correspond to soil-type values (Sand Loam etc.).  We don't trust
either interpretation in AGSEC2A; emit `water_source` from AGSEC2B
only (`a2bq16` is correctly labeled).  `a2aq16` is the real soil-type
column in AGSEC2A (values 1=Sand Loam, 2=Sandy Clay Loam, 3=Black
Clay, 4=Other).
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


df_2a = get_dataframe('../Data/AGSEC2A.dta', convert_categoricals=False)
df_2b = get_dataframe('../Data/AGSEC2B.dta', convert_categoricals=False)

colmap_2a = dict(
    hhid          = 'HHID',
    parcel_id     = 'parcelID',
    area_gps      = 'a2aq4',
    area_est      = 'a2aq5',
    tenure_system = 'a2aq7',
    acquire       = 'a2aq8',
    soil_type     = 'a2aq16',
    # water_source intentionally omitted — a2aq18 Stata label is
    # "main water source" but values are soil-type codes (label bug).
    certificate   = 'a2aq23',   # formal certificate of title (1-3=Yes, 4=No)
    erosion       = 'a2aq22a',  # erosion-control facility (method code; 8=None)
)
colmap_2b = dict(
    hhid          = 'HHID',
    parcel_id     = 'parcelID',
    area_gps      = 'a2bq4',
    area_est      = 'a2bq5',
    tenure_system = 'a2bq7',
    acquire       = 'a2bq8',
    # 2011-12 AGSEC2B uses different numbering — check questionnaire
    # before declaring soil/water columns here.
    # No certificate question for use-rights (AGSEC2B) parcels.
    erosion       = 'a2bq20a',  # erosion-control facility (method code; 8=None)
)

df_a = plot_features_for_wave('2011-12', df_2a, None, colmap_2a)
df_b = plot_features_for_wave('2011-12', None, df_2b, colmap_2b)
df = pd.concat([df_a, df_b])
assert df.index.is_unique
assert len(df) > 0
to_parquet(df, 'plot_features.parquet')

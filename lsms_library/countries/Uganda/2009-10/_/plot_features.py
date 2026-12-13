"""plot_features for Uganda UNPS 2009-10 (GH #167 Phase 1).

AGSEC2A in this wave has Stata label bugs: `a2aq18` is labeled
"soil type" but its values are Good/Fair/Poor (so it's actually
soil-quality).  We skip `soil_type` for AGSEC2A 2009-10 rather than
emit a wrong-labeled column.  AGSEC2B uses `a2bq17` (correctly
labeled Sand Loam / Sandy Clay Loam / Black Clay codes).

The water-source column (a2aq20 in AGSEC2A, a2bq19 in AGSEC2B) is
correctly labeled.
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
    parcel_id     = 'a2aq2',
    area_gps      = 'a2aq4',
    area_est      = 'a2aq5',
    tenure_system = 'a2aq7',
    acquire       = 'a2aq8',
    # soil_type intentionally omitted — Stata label bug.
    water_source  = 'a2aq20',
    certificate   = 'a2aq25',   # formal certificate of title (1-3=Yes, 4=No)
    erosion       = 'a2aq24',   # erosion-control facility (free-text method string)
)
colmap_2b = dict(
    hhid          = 'HHID',
    parcel_id     = 'a2bq2',
    area_gps      = 'a2bq4',
    area_est      = 'a2bq5',
    tenure_system = 'a2bq7',
    acquire       = 'a2bq8',
    soil_type     = 'a2bq17',
    water_source  = 'a2bq19',
    # No certificate question for use-rights (AGSEC2B) parcels.
    erosion       = 'a2bq23',   # erosion-control facility (free-text method string)
)

df_a = plot_features_for_wave('2009-10', df_2a, None, colmap_2a)
df_b = plot_features_for_wave('2009-10', None, df_2b, colmap_2b)
df = pd.concat([df_a, df_b])
assert df.index.is_unique
assert len(df) > 0
to_parquet(df, 'plot_features.parquet')

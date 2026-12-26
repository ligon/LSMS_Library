#!/usr/bin/env python
"""crop_production for Uganda UNPS 2015-16 (GAP 1 item-level build).

Reads AGSEC5A (visit A), AGSEC5B (visit B) and the two plot-crop
rosters AGSEC4A / AGSEC4B (the crop-stand flag, ONE PER SEASON -- GH #872;
season B's flag comes from AGSEC4B and is never borrowed from AGSEC4A)
via get_dataframe and emits a canonical (t,i,plot_id,j,u,condition,season,production_obs)
parquet of REPORTED harvest values.  Harvest unit is a5aq6c (the column
whose labels decode to Kg/Sack/Bunch); the harvest CONDITION is a5aq6b,
now an index level in its own right (GH #323/#637) so fresh and dry
records for one plot-crop no longer collide and get summed.
See uganda.CROP_COLMAPS for the per-wave column map.

GH #829: this wave ships `a5aq8` / `a5bq8` divided by 100; they are
multiplied back to shillings below.  See the block above the build call.

The SOLD unit (a5?q7c) and SOLD condition (a5?q7b) are carried as
Unit_sold / Condition_sold (GH #824): Value_sold / Quantity_sold is a price
per Unit_sold, never per u.  (Value_sold itself carries this wave's x100
fix, #829.)
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, source_fingerprint
from lsms_library.country import Country, grain_reports
from lsms_library.errors import WaveInputGenerationError
from uganda import (crop_production_for_wave, CROP_COLMAPS, CROP_STATUS,
                    restore_sale_value_2015_16)

t = '2015-16'

# Bind the producer's stamp to the starting input generation (#1281).
wave = Country('Uganda', preload_panel_ids=False)[t]
input_hash = wave._input_hash('crop_production')

# Read every declared harvest and roster. An unavailable file is not an empty season.
df5a = get_dataframe('../Data/AGSEC5A.dta', convert_categoricals=False)
df5b = get_dataframe('../Data/AGSEC5B.dta', convert_categoricals=False)
df4a = get_dataframe('../Data/AGSEC4A.dta', convert_categoricals=False)
df4b = get_dataframe('../Data/AGSEC4B.dta', convert_categoricals=False)

# GH #829: a5aq8 / a5bq8 are shipped divided by 100 in this wave only.  The
# evidence, the guard and the correction are in uganda.py; crop_disposition
# reads the sale through the same function.
df5a, df5b = restore_sale_value_2015_16(df5a, df5b)

df = crop_production_for_wave(t, df5a, df5b, df4a, CROP_COLMAPS[t], df4b=df4b,
    status=CROP_STATUS[t],
    source_refs={'A': source_fingerprint('../Data/AGSEC5A.dta'),
                 'B': source_fingerprint('../Data/AGSEC5B.dta')})
assert len(df) > 0, f"crop_production produced no rows for {t}"
assert df.index.is_unique, f"Non-unique crop_production index for {t}"
# Retain grain-audit transport for any reports from the existing build path.
# GH1198 retains native observations rather than reducing their sale labels.
if input_hash is None or wave._input_hash('crop_production') != input_hash:
    raise WaveInputGenerationError(
        f"Uganda/{t}/crop_production: inputs changed during Wave build")
to_parquet(df, 'crop_production.parquet', cache_hash=input_hash,
           grain_audit=grain_reports('Uganda', 'crop_production'))

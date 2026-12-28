#!/usr/bin/env python
"""plantings for Uganda UNHS 2005-06 (GH #2293).

One row per line of the plot-crop roster of each visit, with the planted area
of the plot (Q3, in hectares), the crop stand (Q4) and the crop's percent of the plot
(Q6), as recorded.  Visit B keeps Q3b, the farmer's estimate, in PlotAreaPlanted
and Q3a, the GPS measurement, in PlotAreaPlantedGPS. See uganda.plantings_for_wave.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, source_fingerprint, to_parquet
from lsms_library.country import Country, grain_reports
from lsms_library.errors import WaveInputGenerationError
from uganda import plantings_for_wave, PLANTING_COLMAPS

t = '2005-06'

# Bind the stamp to the inputs the build started from (#1281).
wave = Country('Uganda', preload_panel_ids=False)[t]
input_hash = wave._input_hash('plantings')

rosters = {'A': get_dataframe('../Data/AGSEC4A.dta', convert_categoricals=False),
           'B': get_dataframe('../Data/AGSEC4B.dta', convert_categoricals=False)}
refs = {'A': source_fingerprint('../Data/AGSEC4A.dta'),
        'B': source_fingerprint('../Data/AGSEC4B.dta')}
df = plantings_for_wave(t, rosters, PLANTING_COLMAPS[t], source_refs=refs)
assert len(df) > 0, "plantings produced no rows for 2005-06"
if input_hash is None or wave._input_hash('plantings') != input_hash:
    raise WaveInputGenerationError(
        "Uganda/2005-06/plantings: inputs changed during Wave build")
to_parquet(df, 'plantings.parquet', cache_hash=input_hash,
           grain_audit=grain_reports('Uganda', 'plantings'))

#!/usr/bin/env python
"""crop_production for Uganda UNHS 2005-06 (household-by-crop harvests, GH #2152).

2005-06 has no plot-level harvest module.  AGSEC7A (Section 7A, second crop
season of 2004, first visit) and AGSEC7B (Section 7B, first crop season of
2005, second visit) record each harvest per household, crop line and season.
Ruled 2026-12-19 (U13): serve them in crop_production with
``plot_id = 'Farm-level'``, never joined to the plot roster -- so AGSEC4A /
4B, which allocate crops to plots without quantities, are not read.  The line
number is the reported observation id.  See uganda.FARM_CROP_COLMAPS.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, source_fingerprint
from lsms_library.country import Country, grain_reports
from lsms_library.errors import WaveInputGenerationError
from uganda import crop_production_for_wave, FARM_CROP_COLMAPS

t = '2005-06'

# Bind the producer's stamp to the starting input generation (#1281).
wave = Country('Uganda', preload_panel_ids=False)[t]
input_hash = wave._input_hash('crop_production')

# An unavailable file is not an empty season.
df7a = get_dataframe('../Data/AGSEC7A.dta', convert_categoricals=False)
df7b = get_dataframe('../Data/AGSEC7B.dta', convert_categoricals=False)

df = crop_production_for_wave(t, df7a, df7b, None, FARM_CROP_COLMAPS[t],
    source_refs={'A': source_fingerprint('../Data/AGSEC7A.dta'),
                 'B': source_fingerprint('../Data/AGSEC7B.dta')})
assert len(df) > 0, f"crop_production produced no rows for {t}"
assert df.index.is_unique, f"Non-unique crop_production index for {t}"
assert (df.index.get_level_values('plot_id') == 'Farm-level').all()
if input_hash is None or wave._input_hash('crop_production') != input_hash:
    raise WaveInputGenerationError(
        f"Uganda/{t}/crop_production: inputs changed during Wave build")
to_parquet(df, 'crop_production.parquet', cache_hash=input_hash,
           grain_audit=grain_reports('Uganda', 'crop_production'))

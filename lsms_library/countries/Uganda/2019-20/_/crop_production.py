#!/usr/bin/env python
"""crop_production for Uganda UNPS 2019-20 (GAP 1 item-level build).

2019-20 keeps the WB column names (s5aq06b_1 = harvest unit, s5aq06c_1 =
condition) and records two parallel harvest conditions (_1 / _2) per
(plot, crop); both are emitted as separate reported rows.  The _1/_2 slot
number is NOT an ordinal "first/second harvest" -- the Stata variable
labels read "(2018, full harvest, condition1/condition2)" and each slot
carries its own 6c condition column drawing on the same 20-code scheme as
the 2009-16 long-form waves.  That condition is now an index level
(GH #323/#637).

Season B's agsec5b.dta carries the same slot _2 (s5bq06a_2 / s5bq06b_2 /
s5bq06c_2, labelled "(2019, condition2)", 1 307 harvest records) and it is
read too, since GH #848: +1 303 season-B rows (4 slot-2 records share
(plot, crop, unit, condition) with slot 1; production_obs keeps both). Each
slot carries its own survey-reported q6d factor (GH #849), retaining the
existing builder normalization and downstream screen. See Uganda/_/CONTENTS.org.

Crop module lives under Data/Agric/.  See uganda.CROP_COLMAPS['2019-20'].

The crop-stand flag `intercropped` is read from agsec4a for season A and
agsec4b for season B -- one roster per season, never borrowed across them
(GH #872).

The SOLD unit (s5?q07c_1/_2) and SOLD condition (s5?q07b_1/_2) are carried
as Unit_sold / Condition_sold (GH #824), one pair per wired slot -- four
slots now, two per season.  Season A's _11 / _21 'part harvest' slots are
NOT read, on the sold side or the harvest side, so the two stay consistent.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, source_fingerprint
from lsms_library.country import Country, grain_reports
from lsms_library.errors import WaveInputGenerationError
from uganda import crop_production_for_wave, CROP_COLMAPS, CROP_STATUS

t = '2019-20'

# Bind the producer's stamp to the starting input generation (#1281).
wave = Country('Uganda', preload_panel_ids=False)[t]
input_hash = wave._input_hash('crop_production')

# Read every declared harvest and roster. An unavailable file is not an empty season.
df5a = get_dataframe('../Data/Agric/agsec5a.dta', convert_categoricals=False)
df5b = get_dataframe('../Data/Agric/agsec5b.dta', convert_categoricals=False)
df4a = get_dataframe('../Data/Agric/agsec4a.dta', convert_categoricals=False)
df4b = get_dataframe('../Data/Agric/agsec4b.dta', convert_categoricals=False)

df = crop_production_for_wave(t, df5a, df5b, df4a, CROP_COLMAPS[t], df4b=df4b,
    status=CROP_STATUS[t],
    source_refs={'A': source_fingerprint('../Data/Agric/agsec5a.dta'),
                 'B': source_fingerprint('../Data/Agric/agsec5b.dta')})
assert len(df) > 0, "crop_production produced no rows for 2019-20"
assert df.index.is_unique, "Non-unique crop_production index for 2019-20"
# Retain grain-audit transport for any reports from the existing build path.
# GH1198 retains native observations rather than reducing their sale labels.
if input_hash is None or wave._input_hash('crop_production') != input_hash:
    raise WaveInputGenerationError(
        f"Uganda/{t}/crop_production: inputs changed during Wave build")
to_parquet(df, 'crop_production.parquet', cache_hash=input_hash,
           grain_audit=grain_reports('Uganda', 'crop_production'))

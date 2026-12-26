#!/usr/bin/env python
"""crop_production for Uganda UNPS 2018-19 (GAP 1 item-level build).

Reads AGSEC5A (visit A), AGSEC5B (visit B) and the two plot-crop
rosters AGSEC4A / AGSEC4B (the crop-stand flag, ONE PER SEASON -- GH #872;
season B's flag comes from AGSEC4B and is never borrowed from AGSEC4A)
via get_dataframe and emits a canonical (t,i,plot_id,j,u,condition,season,production_obs)
parquet of REPORTED harvest values.

2018-19 is the odd wave, and the two visits disagree with each other AND
with the questionnaire about which column is the unit -- so the columns are
identified by their VALUE RANGE against the `harvest_units` (46 codes) and
`harvest_conditions` (20 codes) tables, never by their labels.

AGSEC5A carries NO harvest-unit column at all (-> u='Unknown').  Both
a5aq6b and a5aq6c are titled "6c. Condition / state" and both hold the
20-code condition scheme (100% inside it, 0% matching a unit-only code);
they disagree on 158 of 7 144 rows and a5aq6b is used.  The unit question
was asked (form p.13) and was lost in the extract, so this is
`asked-not-distributed`, not `not-asked`.

AGSEC5B does carry the unit in a5bq6b, with the condition in a5bq6c.  It
is now WIRED (GH #842; it used to be `unit: None`, serving u='Unknown' on
all 7 041 rows).  The clinching evidence is the kg factor, not the label:
the median a5bq6d per a5bq6b code reproduces the weight named in that
code's own label -- Kg->1, Sack (100 kgs)->100, Sack (120 kgs)->120,
Sack (50 kgs)->50, Basin (15 lts)->15, Basket (20/10/5 kg)->20/10/5.

Both visits' q6d ("conversion factor into kg") is carried as `KgFactor`,
a survey-reported kg-per-unit RATE.  That is what keeps season A usable
despite having no unit: its kilograms are Quantity * KgFactor.

AGSEC5B also ships a SECOND harvest record per plot-crop -- s5bq06a_2 /
s5bq06b_2 (unit) / s5bq06c_2 (condition) / s5bq06d_2 (kg factor), 1 436
records -- read since GH #848.  It is a second CONDITION of the same crop
in the same season B (harvest-end June/July 2018 on 1 423 of 1 435 rows,
like slot 1), NOT the 2017 second season its variable label names; that
season is AGSEC5A.  Slot 1 uses the legacy a5bq6{b,c,d} names and slot 2
the WB s5bq06{b,c,d}_2 names, in the same file.  14 slot-2 records share
(plot, crop, unit, condition) with slot 1; production_obs keeps both slots; 4 report a
quantity with no unit code and serve u='Unknown'.  AGSEC5A has no _2 slot.

The harvest CONDITION is an index level in its own right (GH #323/#637).
See uganda.CROP_COLMAPS for the per-wave column map.

The SOLD unit and SOLD condition ARE both present in this wave, in BOTH
visits, and are carried as Unit_sold / Condition_sold (GH #824).  AGSEC5A has
no HARVEST unit but s5aq07c_1 IS a unit -- 84.8% unit-only codes, 0.0%
condition-only, the full 40-label harvest_units set, and the questionnaire
agrees -- so a farmgate price for this wave-season is reachable.  The
condition-as-unit trap that EPAR_UW_Uganda_UNPS_W7.do:520-523 falls into on
the harvest side does NOT recur here; the columns were re-derived from the
value ranges, not copied.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, source_fingerprint
from lsms_library.country import Country, grain_reports
from lsms_library.errors import WaveInputGenerationError
from uganda import crop_production_for_wave, CROP_COLMAPS, CROP_STATUS

t = '2018-19'

# Bind the producer's stamp to the starting input generation (#1281).
wave = Country('Uganda', preload_panel_ids=False)[t]
input_hash = wave._input_hash('crop_production')

# Read every declared harvest and roster. An unavailable file is not an empty season.
df5a = get_dataframe('../Data/AGSEC5A.dta', convert_categoricals=False)
df5b = get_dataframe('../Data/AGSEC5B.dta', convert_categoricals=False)
df4a = get_dataframe('../Data/AGSEC4A.dta', convert_categoricals=False)
df4b = get_dataframe('../Data/AGSEC4B.dta', convert_categoricals=False)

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

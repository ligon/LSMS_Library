#!/usr/bin/env python
"""plot_inputs for Uganda UNPS 2015-16 (GAP 2 item-level build).

Reads AGSEC3A (season 1) + AGSEC3B (season 2) plot-input modules (organic /
inorganic fertilizer + pesticide blocks) and the plot-crop rosters AGSEC4A
(visit A) and AGSEC4B (visit B, GH #1988) for the seed block via get_dataframe,
and emits a canonical (t,i,plot,input,j,season) parquet of
REPORTED input values.  See uganda.INPUT_COLMAPS for the per-wave column map.
"""
import sys
sys.path.append('../../_/')
from lsms_library.local_tools import get_dataframe, to_parquet, source_fingerprint
from uganda import plot_inputs_for_wave, INPUT_COLMAPS

t = '2015-16'

def _try(path):
    try:
        return get_dataframe(path, convert_categoricals=False)
    except Exception:
        return None

df3a = _try('../Data/AGSEC3A.dta')
df3b = _try('../Data/AGSEC3B.dta')
df4a = _try('../Data/AGSEC4A.dta')
df4b = _try('../Data/AGSEC4B.dta')

df = plot_inputs_for_wave(t, df3a, df3b, df4a, INPUT_COLMAPS[t], df4b=df4b, source_refs={'A': source_fingerprint('../Data/AGSEC3A.dta'), 'B': source_fingerprint('../Data/AGSEC3B.dta'), 'seed': source_fingerprint('../Data/AGSEC4A.dta'), 'seed_B': source_fingerprint('../Data/AGSEC4B.dta')})
assert len(df) > 0, f"plot_inputs produced no rows for {t}"
assert df.index.is_unique, f"Non-unique plot_inputs index for {t}"
to_parquet(df, 'plot_inputs.parquet')

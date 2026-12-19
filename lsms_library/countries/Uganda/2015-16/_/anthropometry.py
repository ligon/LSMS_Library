#!/usr/bin/env python
"""anthropometry for Uganda UNPS — one wave (GAP 5 item-level build).

Reads the GSEC6 anthropometry module via get_dataframe and emits a canonical
(t, i, pid) parquet of the REPORTED body measures (Weight kg, Height cm,
MUAC cm, Age_months).  This is the raw input the WB cleaning code
(UGA_UNPS{1..8}.do anthro section) feeds into ``zscore06`` — we keep ONLY the
reported measures, never the z-scores or wasting/stunting flags (those are
WHO-2006 reference-population transforms, computed at query time).

The wave id is the parent folder name; the source file and column map come
from uganda.ANTHRO_FILES / uganda.ANTHRO_COLMAPS.
"""
import importlib.util
import os
from pathlib import Path

from lsms_library.local_tools import _exec_declared_source_module, get_dataframe, to_parquet

# Read the configured country helper already named by the Wave key (#1288).
_spec = importlib.util.spec_from_file_location(
    'uganda', Path(__file__).absolute().parents[2] / '_' / 'uganda.py')
_uganda = importlib.util.module_from_spec(_spec)
_exec_declared_source_module(_spec, _uganda)
anthropometry_for_wave = _uganda.anthropometry_for_wave
ANTHRO_COLMAPS = _uganda.ANTHRO_COLMAPS
ANTHRO_FILES = _uganda.ANTHRO_FILES

t = os.path.basename(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
colmap = ANTHRO_COLMAPS[t]

_DECLARED_ANTHRO_SOURCE = '../Data/gsec6_1.dta'
if ANTHRO_FILES[t] != _DECLARED_ANTHRO_SOURCE:
    raise RuntimeError(
        f'Uganda/{t}: anthropometry source declaration differs from ANTHRO_FILES')

df = get_dataframe(ANTHRO_FILES[t])

out = anthropometry_for_wave(t, df, colmap)
assert len(out) > 0, f"anthropometry produced no rows for {t}"
assert out.index.is_unique, f"Non-unique anthropometry index for {t}"
to_parquet(out, 'anthropometry.parquet')

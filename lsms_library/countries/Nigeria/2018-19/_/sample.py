#!/usr/bin/env python
"""sample for Nigeria GHS-Panel 2018-19: each round from its OWN cover page.

The post-planting round (t = PP_QUARTER) reads the post-planting household
cover and the post-harvest round (t = PH_QUARTER) the post-harvest one, each
with its own weights -- GH #1120 D1 (@ligon, 2026-10-23).  Both rounds land
in this one wave parquet; the framework keeps the rows whose t is the
requested round.  See nigeria.round_covers and _/CONTENTS.org, "Sampling
Design".
"""
import sys

sys.path.append('../../_/')
from lsms_library.local_tools import to_parquet
from nigeria import ROUND_COVERS, sample_for_wave

_SAMPLE_WAVE = '2018-19'
# Full paths are required by the Wave fingerprint scanner. ROUND_COVERS
# remains the reader authority, including any round-specific supplement.
_DECLARED_SAMPLE_SOURCES = {
    'pp': '../Data/secta_plantingw4.dta',
    'ph': '../Data/secta_harvestw4.dta',
    'pp_roster': '../Data/sect1_plantingw4.dta',
    'ph_roster': '../Data/sect1_harvestw4.dta',
}
_roles = ('pp', 'ph', 'pp_roster', 'ph_roster', 'pp_supplement', 'ph_supplement')
_cover = ROUND_COVERS.get(_SAMPLE_WAVE, {})
if _DECLARED_SAMPLE_SOURCES != {
    role: '../Data/' + _cover[role] for role in _roles if _cover.get(role)
}:
    raise RuntimeError(f'Nigeria {_SAMPLE_WAVE}: Sample source declaration differs from ROUND_COVERS')

to_parquet(sample_for_wave('2018-19'), 'sample.parquet')

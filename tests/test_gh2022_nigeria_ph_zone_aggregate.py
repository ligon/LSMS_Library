"""GH #2022 aggregate check: a reused PP cluster's Region and District are not always the PH zone and state.

The approved W4/W5 same-location rule (``derive_ph_same_location_v``) gives a
PH household with ea=0 and the labelled same-location answer its own PP EA,
and keeps every PH attribute, the zone (``Region``) and state (``District``)
included.  Where either differs from what the reused cluster is served with, a
``market='Region'`` or ``market='District'`` join gives the household a value
its own cover does not record.  Measured 2026-12-20: zone 2 of 20 reused
households in 2019Q1 and 2 of 31 in 2024Q1 (the four households the issue
reports); state 3 of 20 and 5 of 31 (review of PR #2196, F1, corrected in
review round 2); ``Rural`` 0 in both.  This pins the counts so that a change
to the rule, to Site 2's selection or to the cover labels shows up here.
The synthetic case is in ``tests/test_gh1120_nigeria_same_location.py``.

Cache-gated: skipped unless the data root holds Nigeria's ``sample`` and
``cluster_features``; the household covers are read from their source files.
"""
import importlib.util
import re
from pathlib import Path

import pytest

from lsms_library import Country
from lsms_library.paths import countries_root, data_root


KEY = 'Nigeria::sample::ph-same-location'
# (reused, zone differs, state differs, sector differs)
EXPECTED = {'2019Q1': (20, 2, 3, 0), '2024Q1': (31, 2, 5, 0)}


def _label(value):
    """'2. North East' (cover) and 'North East' (served) name one zone; likewise states.

    The cover's '37. FCT' is served as 'FCT Abuja' (``categorical_mapping.org``),
    one state, code 37, so the two are folded.  Without the fold the 2019Q1
    household 370011 counts as a state change that is only a spelling.
    """
    s = re.sub(r'^\s*\d+\.\s*', '', str(value)).strip().casefold()
    return {'fct abuja': 'fct'}.get(s, s)


def test_reused_households_whose_zone_or_state_differs_from_the_cluster():
    var = Path(data_root()) / 'Nigeria' / 'var'
    if not all((var / f'{t}.parquet').exists() for t in ('sample', 'cluster_features')):
        pytest.skip('no warm Nigeria sample/cluster_features in this data root')
    spec = importlib.util.spec_from_file_location(
        '_nigeria_2022', countries_root() / 'Nigeria' / '_' / 'nigeria.py')
    ng = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ng)
    country = Country('Nigeria')
    sample, clusters = country.sample(), country.cluster_features()
    got = {}
    for folder in ('2018-19', '2023-24'):
        t = ng.PH_QUARTER[folder]
        cover = ng.round_covers(folder)[t]
        visit = sample.xs(t, level='t')
        reused = visit.index[visit['Derivation'].eq(KEY).fillna(False)]
        served = clusters.xs(t, level='t')
        counts = [sum(_label(cover.loc[i, col]) != _label(served[col].get(visit.loc[i, 'v']))
                      for i in reused)
                  for col in ('Region', 'District', 'Rural')]
        got[t] = (len(reused), *counts)
    assert got == EXPECTED

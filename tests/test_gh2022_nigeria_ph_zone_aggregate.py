"""GH #2022 aggregate check: a reused PP cluster's Region is not always the PH zone.

The approved W4/W5 same-location rule (``derive_ph_same_location_v``) gives a
PH household with ea=0 and the labelled same-location answer its own PP EA,
and keeps every PH attribute, the zone (``Region``) included.  Where that zone
differs from the one the reused cluster is served with, a ``market='Region'``
join gives the household a Region its own cover does not record.  Measured
2026-12-20 on development 04325397a: 2 of 20 reused households in 2019Q1 and
2 of 31 in 2024Q1 (the four households the issue reports).  This pins the
count so that a change to the rule, to Site 2's selection or to the cover
labels shows up here.  The synthetic case is in
``tests/test_gh1120_nigeria_same_location.py``.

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
EXPECTED = {'2019Q1': (20, 2), '2024Q1': (31, 2)}   # (reused, zone differs)


def _label(value):
    """'2. North East' (cover) and 'North East' (served) name one zone."""
    return re.sub(r'^\s*\d+\.\s*', '', str(value)).strip().casefold()


def test_reused_households_whose_zone_differs_from_the_cluster_region():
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
        region = clusters.xs(t, level='t')['Region']
        differs = [i for i in reused
                   if _label(cover.loc[i, 'Region']) != _label(region.get(visit.loc[i, 'v']))]
        got[t] = (len(reused), len(differs))
    assert got == EXPECTED

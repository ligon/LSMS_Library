"""GH #2191 -- Niger 2014-15: the passage-2 cover lacks households the food file has.

1,067 households report food in passage 2 and have no record in the passage-2
cover (``ECVMA2_0P2``).  Two causes look the same after a join: the cover record is
missing, or it is there under another key.  The passage-1 cover holds every
household, so it tells them apart.  All 1,067 are missing records, and they are
every passage-2 food household of three regions the cover file does not hold at all.
"""
from __future__ import annotations

import pyreadstat
import pytest

from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

DATA = 'Niger/2014-15/Data/NER_2014_ECVMA-II_v02_M_STATA8/'
KEY = ['GRAPPE', 'MENAGE', 'EXTENSION']
VALUES = ['MS12Q03C', 'MS12Q04C', 'MS12Q05C']       # purchased, own, received


def read(name):
    return get_dataframe(countries_root() / (DATA + name), convert_categoricals=False,
                         missing_codes=False)


def keys(d):
    assert d[KEY].notna().all().all()
    return set(map(tuple, d[KEY].astype('int64').to_numpy().tolist()))


def reconcile(food, cover, roster):
    """Food and cover keys of one passage, with ``roster`` every key the wave used."""
    lone = food - cover
    return {'both': len(food & cover), 'cover only': len(cover - food),
            'cover missing': len(lone & roster),        # a known household, no record
            'key unmatched': len((lone | cover) - roster)}  # a key no household has


def test_reconcile_tells_a_missing_record_from_a_wrong_key():
    roster = {(1, 1, 0), (1, 2, 0), (2, 1, 0)}
    assert reconcile(roster, {(1, 1, 0), (1, 2, 0)}, roster) == {
        'both': 2, 'cover only': 0, 'cover missing': 1, 'key unmatched': 0}
    # The same households, one cover record filed under a wrong extension.
    assert reconcile(roster, {(1, 1, 0), (1, 2, 0), (2, 1, 9)}, roster) == {
        'both': 2, 'cover only': 1, 'cover missing': 1, 'key unmatched': 1}


@pytest.fixture(scope='module')
def covers():
    out = {1: read('ECVMA2_MS00P1.dta'), 2: read('ECVMA2_0P2.dta')}
    for d in out.values():
        assert not d.duplicated(KEY).any()
    return out


@pytest.fixture(scope='module')
def food():
    """Per passage: households with any food record, and with a positive value."""
    out = {}
    for p in (1, 2):
        d = read(f'ECVMA2_MS12P{p}.dta')
        out[p] = keys(d), keys(d[(d[VALUES] > 0).any(axis=1)])
    return out


@pytest.mark.requires_s3
def test_the_documented_counts(covers, food):
    roster = keys(covers[1])
    assert len(roster) == 3617 and len(keys(covers[2])) == 2142
    assert [len(food[p][1]) for p in (1, 2)] == [3617, 3143]
    assert reconcile(food[1][1], roster, roster) == {
        'both': 3617, 'cover only': 0, 'cover missing': 0, 'key unmatched': 0}
    assert reconcile(food[2][1], keys(covers[2]), roster) == {
        'both': 2076, 'cover only': 66, 'cover missing': 1067, 'key unmatched': 0}


@pytest.mark.requires_s3
def test_no_missing_cover_is_there_under_another_extension(covers, food):
    cover = keys(covers[2])
    lone = food[2][1] - cover
    assert not {k[:2] for k in lone} & {k[:2] for k in cover}


@pytest.mark.requires_s3
def test_a_cover_without_food_has_an_empty_food_record(covers, food):
    recorded, positive = food[2]
    assert keys(covers[2]) - positive <= recorded
    assert len(recorded - positive) == 81


@pytest.mark.requires_s3
def test_the_missing_covers_are_three_whole_regions(covers, food):
    path = get_data_file(DATA + 'ECVMA2_MS00P1.dta')
    names = pyreadstat.read_dta(str(path), metadataonly=True)[1].variable_value_labels['MS00Q10']
    region = dict(zip(map(tuple, covers[1][KEY].astype('int64').to_numpy().tolist()),
                      covers[1]['MS00Q10'].map(names)))
    cover, positive = keys(covers[2]), food[2][1]
    missing = {}
    for k in positive - cover:
        missing[region[k]] = missing.get(region[k], 0) + 1
    assert missing == {'Dosso': 364, 'Tahoua': 407, 'Tillabéri': 296}
    assert not {region[k] for k in cover} & set(missing)

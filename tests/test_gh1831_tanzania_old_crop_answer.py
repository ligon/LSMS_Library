"""GH #2097 retired the crop old-answer route: 2008-15 produces crop_production.

Until GH #2097 the four NPS rounds had no crop producer, and an old-only
request was answered by a pinned private compiler (``old_answer_compiler``)
over the modern leaves, with an empty frame.  The 2008-15 folder now owns a
leaf (test_gh1831_tanzania_crop_publication pins it and its #1831 race), so
the registry carries no compiler pin and the route refuses every scope.  The
route's code in ``country.py`` is left in place, unreached for this table
(a residual of GH #2097).
"""
import pytest

from lsms_library import country
from lsms_library.yaml_utils import load_yaml
from tests.test_gh1831_tanzania_crop_publication import (
    ALL, MODERN, SOURCE, TABLE, crop, instrument, measure, pytestmark, receipt, upd_leaf,
)


@pytest.fixture(autouse=True)
def stock_auxiliary_folders(crop):
    # The Makefile glob also discovers these two unregistered stock roots.
    for name in ('2014-15-EXT', '2016-FTFISS'):
        (crop.tz / name).mkdir()


def test_shipped_registry_carries_no_old_answer_pin():
    entry = load_yaml(SOURCE / '_/data_scheme.yml')['Independent Wave Leaves'][TABLE]
    assert 'old_answer_compiler' not in entry and 'absent_alias_groups' not in entry


@pytest.mark.parametrize('leaf', [False, True], ids=['modern-leaves', 'upd-leaf'])
def test_old_answer_route_refuses_every_scope(crop, leaf):
    if leaf:
        upd_leaf(crop)
    request = crop.fresh()
    contract = request._owned_wave_contract(TABLE)
    assert contract
    scope = country._OwnedWaveScope(
        request, TABLE, request._table_cache_hash(TABLE, ALL), *contract, {})
    assert not request._owns_tanzania_old_crop_answer(TABLE, scope)


def test_old_only_request_builds_the_upd_leaf(crop, monkeypatch):
    upd_leaf(crop)
    old = ALL[:2]
    trace = instrument(crop, monkeypatch)
    # Two stand-in round rows of 7 kg, not the retired compiler's empty frame.
    assert measure(crop.fresh().crop_production(waves=old)) == (2, old, 14.)
    key = crop.fresh()._table_cache_hash(TABLE, ALL)
    assert receipt(crop.target) == (key.encode(), old)
    # One owned consumption per logical round the folder produces.
    assert trace['owned'] == ['2008-15'] * 4 and not trace['make']
    assert trace['writers'] == [(key, old, True)]
    assert all(not (crop.target.parents[1] / w / '_' / crop.target.name).exists() for w in MODERN)

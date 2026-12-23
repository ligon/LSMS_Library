"""GH #2097 retired the crop UPD absence alias: 2008-15 produces crop_production.

Until GH #2097 the shared 2008-15 folder had no crop producer, and the
registry's ``absent_alias_groups`` let a mixed UPD/modern request publish as
an owned leaf by proving that folder's physical absence
(``_owned_tanzania_upd_absences``).  The folder now owns a pinned leaf, so no
absence is claimed; the mixed late-request race is
test_gh1831_tanzania_crop_publication's
``test_late_request_keeps_wider_file_with_the_upd_leaf[mixed]``.  The alias
code in ``country.py`` is left in place, unreached for this table (a residual
of GH #2097).
"""
import pytest

from lsms_library.yaml_utils import load_yaml
from tests.test_gh1831_tanzania_crop_publication import (
    ALL, MODERN, SOURCE, TABLE, crop, pytestmark, upd_leaf,
)


def test_shipped_registry_claims_no_upd_absence():
    entry = load_yaml(SOURCE / '_/data_scheme.yml')['Independent Wave Leaves'][TABLE]
    assert 'absent_alias_groups' not in entry
    assert set(entry['scripts']) == {'2008-15', *MODERN}


@pytest.mark.parametrize('leaf', [False, True], ids=['modern-leaves', 'upd-leaf'])
def test_no_upd_round_is_an_owned_absence(crop, leaf):
    if leaf:
        upd_leaf(crop)
    request = crop.fresh()
    assert (TABLE in request[ALL[0]].data_scheme) is leaf
    assert request._owned_tanzania_upd_absences(TABLE, ALL) == frozenset()
    assert request._owned_tanzania_upd_absences(TABLE, [ALL[0], MODERN[0]]) == frozenset()

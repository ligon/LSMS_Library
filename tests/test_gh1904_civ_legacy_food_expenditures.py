"""Côte d'Ivoire 1985-89 declare no ``food_expenditures`` (GH #1904).

Each 1985-89 wave used to ship a ``_/food_expenditures.py`` that imported a
function ``_/cotedivoire.py`` does not define and wrote a ``(j, t, m)`` frame
with no household.  ``Wave.data_scheme`` counts every wave ``.py`` as a declared
table, so the four waves declared ``food_expenditures`` and the coverage matrix
graded them ``dropped``.  The scripts are retired; restoring any one of them
fails ``test_the_1985_89_waves_declare_no_food_expenditures``.
"""
import pytest

from lsms_library import Country
from lsms_library.paths import countries_root

OLD_WAVES = ['1985-86', '1986-87', '1987-88', '1988-89']


@pytest.mark.parametrize('wave', OLD_WAVES)
def test_the_1985_89_waves_declare_no_food_expenditures(wave):
    assert not (countries_root() / 'CotedIvoire' / wave / '_' / 'food_expenditures.py').exists()
    assert 'food_expenditures' not in Country('CotedIvoire', preload_panel_ids=False)[wave].data_scheme


def test_no_legacy_route_remains_for_the_old_waves():
    c = Country('CotedIvoire', preload_panel_ids=False)
    assert not any('food_expenditures' in c[w].data_scheme for w in OLD_WAVES)
    # 2018-19 keeps its own wave script, so the country still has a route there.
    assert 'food_expenditures' in c['2018-19'].data_scheme

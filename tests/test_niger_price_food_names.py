"""Niger 2011-12 and 2014-15: a food and its market price have one name."""
import sys

import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root

DIR = countries_root() / "Niger" / "_"
#: household product code (ecvma_food) -> CS07 variety codes, as recorded on the forms
SAME_GOOD = {701: ("7011", "7012", "7013", "7014"), 709: ("7091", "7092"),
             711: ("7111", "7112"), 735: ("7351",), 740: ("7401", "7402"),
             746: ("7461", "7462"), 779: ("7791", "7792"), 787: ("7871", "7872"),
             801: ("8011", "8012")}
#: the CS07 product label of each, as cs07q01 decodes
PRODUCT = {701: "Maïs", 709: "Farine de manioc", 711: "Pain", 735: "Cube (Maggi)",
           740: "Soumbala", 746: "Piment", 779: "Huile de palme",
           787: "Lait caillé", 801: "Thé"}


@pytest.fixture(scope="module")
def names():
    sys.path.insert(0, str(DIR))
    try:
        import niger
    finally:
        sys.path.pop(0)
    foods = local_tools.code_label_map("ecvma_food", [str(DIR)],
                                       value="Preferred Label", dual_keys=False)
    items, _ = niger._community_prices_maps(dirs=[DIR])
    return foods, items, niger._CS07_VARIETY_J


@pytest.mark.parametrize("code", sorted(SAME_GOOD))
def test_price_and_food_share_a_name(names, code):
    foods, items, by_variety = names
    for variety in SAME_GOOD[code]:
        assert by_variety.get(variety, items[PRODUCT[code]]) == foods[str(code)]


def test_no_two_household_foods_share_a_name(names):
    """One name per product code, so no two lines of a household can merge."""
    foods, _, _ = names
    assert len(set(foods.values())) == len(foods) == 125

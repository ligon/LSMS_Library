"""Malawi community prices: the soft drink has the name food_acquired serves."""
from lsms_library import local_tools
from lsms_library.paths import countries_root


def _table(name):
    return local_tools.df_from_orgfile(
        countries_root() / 'Malawi' / '_' / 'categorical_mapping.org',
        name=name, to_numeric=False)


def test_soft_drink_price_has_the_food_name():
    items = _table('harmonize_price_item')
    name = items.loc[items['Code'].astype(str).str.strip() == '31', 'Preferred Label'].str.strip()
    foods = _table('harmonize_food')['Preferred Label'].astype(str).str.strip()
    assert len(name) == 1 and (foods == name.iloc[0]).sum() == 1
    assert name.iloc[0].startswith('Soft Drinks')

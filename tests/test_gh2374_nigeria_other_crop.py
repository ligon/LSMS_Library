"""Nigeria: crop code 9996, "other (specify)" in 2023-24, is served (GH #2374)."""
import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root

NIGERIA = countries_root() / 'Nigeria'
W5 = '2023-24/Data/Post {} Wave 5/Agriculture/{}_{}w5.dta'
HARVEST = W5.format('Harvest', 'secta3i', 'harvest')
PLANTING = W5.format('Planting', 'sect11f', 'planting')
# Every file the seed and harvest builds take a crop code from.
CROP_CODES = [
    ('2010-11/Data/Post Planting Wave 1/Agriculture/sect11e_plantingw1.dta', 's11eq2'),
    ('2010-11/Data/Post Harvest Wave 1/Agriculture/secta3_harvestw1.dta', 'sa3q2'),
    ('2012-13/Data/Post Planting Wave 2/Agriculture/sect11e_plantingw2.dta', 'cropcode'),
    ('2012-13/Data/Post Harvest Wave 2/Agriculture/secta3_harvestw2.dta', 'cropcode'),
    ('2015-16/Data/sect11e_plantingw3.dta', 'cropcode'),
    ('2015-16/Data/secta3i_harvestw3.dta', 'cropcode'),
    ('2015-16/Data/secta3ii_harvestw3.dta', 'cropcode'),
    ('2018-19/Data/sect11f_plantingw4.dta', 'cropcode'),
    ('2018-19/Data/secta3i_harvestw4.dta', 'cropcode'),
    ('2018-19/Data/secta3ii_harvestw4.dta', 'cropcode'),
    ('2018-19/Data/secta3iii_harvestw4.dta', 'cropcode'),
    (PLANTING, 'cropcode'), (HARVEST, 'cropcode'),
    (W5.format('Harvest', 'secta3ii', 'harvest'), 'cropcode'),
    (W5.format('Harvest', 'secta3iii', 'harvest'), 'cropcode'),
]


def raw(path, **kwargs):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return get_dataframe(str(NIGERIA / path), **kwargs)


def test_both_codes_have_one_label():
    table = df_from_orgfile(NIGERIA / '_/categorical_mapping.org', name='harmonize_food')
    rows = table[table['Code'].map(format_id).isin(['9996', '9999'])]
    assert len(rows) == 2
    for column in ('Preferred Label', 'Aggregate Label', 'Demand Label'):
        assert rows[column].tolist() == ['Other crop'] * 2


@pytest.mark.requires_s3
def test_every_crop_code_has_a_label_but_the_named_2018_ones():
    spec = importlib.util.spec_from_file_location('nigeria_2374', NIGERIA / '_/nigeria.py')
    nigeria = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(nigeria)
    labels, missing = nigeria._crop_labels_from_anywhere(), {}
    for path, column in CROP_CODES:
        code = pd.to_numeric(raw(path, convert_categoricals=False)[column], errors='coerce').dropna()
        for value in set(code.astype(int)) - set(labels):
            missing.setdefault(path.split('/')[0], set()).add(value)
    assert set(missing) == {'2018-19'}
    assert missing['2018-19'] <= set(range(9001, 9013))


@pytest.mark.requires_s3
@pytest.mark.parametrize('table, t, path, value', [
    ('crop_production', '2024Q1', HARVEST, {'Quantity': 'sa3iq9a', 'Value_harvested': 'sa3iq10'}),
    ('plot_inputs', '2023Q3', PLANTING, {})])
def test_the_lines_are_served(table, t, path, value):
    from lsms_library import Country
    source = raw(path, convert_categoricals=False)
    source = source[source['cropcode'].eq(9996)].set_index(['hhid', 'plotid'])
    source.index = [(format_id(i), format_id(p)) for i, p in source.index]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = getattr(Country('Nigeria'), table)().reset_index()
    served = served[served['t'].eq(t) & served['crop'].astype(str).eq('Other crop')]
    served.index = list(zip(served['i'].astype(str), served['plot_id'].astype(str)))
    assert len(served) == len(source) == 14
    assert served.index.is_unique and set(served.index) == set(source.index)
    for column, variable in value.items():
        want = source[variable].reindex(served.index).astype(float)
        assert want.notna().any()
        pd.testing.assert_series_equal(served[column].astype(float), want, check_names=False)

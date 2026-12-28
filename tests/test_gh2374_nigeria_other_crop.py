"""Nigeria: every crop code has a label, "other (specify)" and named crops too (GH #2374)."""
import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root

NIGERIA = countries_root() / 'Nigeria'
W5 = '2023-24/Data/Post {} Wave 5/Agriculture/{}_{}w5.dta'
HARVEST = W5.format('Harvest', 'secta3i', 'harvest')
SALE_2018, ANNUAL_2018, TREE_2018 = (
    f'2018-19/Data/secta3{part}_harvestw4.dta' for part in ('ii', 'i', 'iii'))
#: Crops people named in 2018-19 that the printed list lacks.
NAMED_2018 = {
    9001: 'Baka', 9002: 'Locust bean', 9003: 'Moringa', 9004: 'Unground Ogbono',
    9006: 'Fresh Pepper', 9007: 'Shea nuts', 9008: 'Sweet melon', 9009: 'Yam--roots',
    9011: 'Turmeric', 9012: 'Yam--roots'}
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
    (ANNUAL_2018, 'cropcode'),
    (SALE_2018, 'cropcode'),
    (TREE_2018, 'cropcode'),
    (PLANTING, 'cropcode'), (HARVEST, 'cropcode'),
    (W5.format('Harvest', 'secta3ii', 'harvest'), 'cropcode'),
    (W5.format('Harvest', 'secta3iii', 'harvest'), 'cropcode'),
]


def raw(path, **kwargs):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return get_dataframe(str(NIGERIA / path), **kwargs)


def _module():
    spec = importlib.util.spec_from_file_location('nigeria_2374', NIGERIA / '_/nigeria.py')
    nigeria = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(nigeria)
    return nigeria


def test_a_blank_code_is_read_only_with_a_name_and_seed_used():
    """In the files, every blank-code line with seed used has a name, so only this checks the name."""
    lines = pd.DataFrame([
        # code, name, seed used, served label
        (pd.NA, 'TICK TREE', 1, 'Other Crop'),
        (pd.NA, '', 1, pd.NA), (pd.NA, '  ', 1, pd.NA), (pd.NA, None, 1, pd.NA),
        (pd.NA, 'RAFFIA PALM', 2, pd.NA), (pd.NA, 'FALLOW LAND', None, pd.NA),
        (1080, 'MAIZE', 1, 'Maize')], columns=['code', 'name', 'used', 'want'])
    code = lines['code'].astype('Int64')
    label = code.map({1080: 'Maize'}).astype('string')
    got, take = _module().derive_seed_named_crop(label, code, lines['name'], lines['used'], 'Other Crop')
    assert take.tolist() == [True] + [False] * 6
    pd.testing.assert_series_equal(got, lines['want'].astype('string'), check_names=False)


def test_both_codes_have_one_label():
    table = df_from_orgfile(NIGERIA / '_/categorical_mapping.org', name='harmonize_food')
    rows = table[table['Code'].map(format_id).isin(['9996', '9999'])]
    assert len(rows) == 2
    for column in ('Preferred Label', 'Aggregate Label', 'Demand Label'):
        assert rows[column].tolist() == ['Other Crop'] * 2


@pytest.mark.requires_s3
def test_every_crop_code_has_a_label():
    nigeria = _module()
    labels, missing = nigeria._crop_labels_from_anywhere(), {}
    for path, column in CROP_CODES:
        code = pd.to_numeric(raw(path, convert_categoricals=False)[column], errors='coerce').dropna()
        for value in set(code.astype(int)) - set(labels):
            missing.setdefault(path.split('/')[0], set()).add(value)
    assert not missing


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
    served = served[served['t'].eq(t) & served['crop'].astype(str).eq('Other Crop')]
    served.index = list(zip(served['i'].astype(str), served['plot_id'].astype(str)))
    assert len(served) == len(source) == 14
    assert served.index.is_unique and set(served.index) == set(source.index)
    for column, variable in value.items():
        want = source[variable].reindex(served.index).astype(float)
        assert want.notna().any()
        pd.testing.assert_series_equal(served[column].astype(float), want, check_names=False)


def _served_2019q1():
    from lsms_library import Country
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = Country('Nigeria').crop_production().reset_index()
    served = served[served['t'].eq('2019Q1')]
    return served.assign(**{c: served[c].astype(str) for c in ('i', 'plot_id', 'crop')})


@pytest.mark.requires_s3
def test_the_named_2018_crops_are_served_with_their_sales():
    served = _served_2019q1()
    lines = pd.concat([raw(path, convert_categoricals=False)[['hhid', 'plotid', 'cropcode']]
                       for path in (ANNUAL_2018, TREE_2018)])
    lines = lines[lines['cropcode'].isin(NAMED_2018)]
    got = served[served['production_obs'].astype(str).str.contains(r':90\d\d$')]
    assert len(lines) == len(got) == 22
    assert sorted(zip(got['i'], got['plot_id'], got['crop'])) == sorted(
        (format_id(i), format_id(p), NAMED_2018[int(c)]) for i, p, c in lines.itertuples(index=False))

    sales = raw(SALE_2018, convert_categoricals=False)
    named = sales[sales['cropcode'].isin(NAMED_2018) & sales['sa3iiq6'].gt(0)]
    assert len(named) == 7 and named['sa3iiq6'].sum() == 378_000
    for household, code, value in named[['hhid', 'cropcode', 'sa3iiq6']].itertuples(index=False):
        sold = served[served['i'].eq(format_id(household)) & served['crop'].eq(NAMED_2018[int(code)])
                      & served['Value_sold'].notna()]
        assert len(sold) == 1
        # 19141 also sold sweet pepper (27,500), which has the same label.
        both = household == 19141
        assert sold['Value_sold'].item() == value + (27_500 if both else 0)
        assert sold['plot_id'].eq('Farm-level').item() == both
    assert served['Value_sold'].sum() == sales['sa3iiq6'].sum()
    assert not served['crop'].str.isupper().any()


@pytest.mark.requires_s3
def test_named_2010_seed_lines_without_a_code():
    """Three lines name a tree and record seedlings; the six that record nothing stay out."""
    from lsms_library import Country
    nigeria = Country('Nigeria')
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = nigeria.plot_inputs()
    # GH #2390. Payment sums carry the additional key only on W1–W3
    # fertilizer rows. They have no overlap with a seed or free key.
    sums = served.Derivation.eq('Nigeria::plot_inputs::fertilizer-payment-sum').fillna(False)
    payments = served.loc[sums].reset_index()
    assert payments.groupby('t').size().to_dict() == {'2010Q3': 51, '2012Q3': 12, '2015Q3': 7}
    assert set(payments.input) == {'NPK', 'Urea', 'Organic Fertilizer'}
    assert payments.Value_purchased.notna().all()
    served = served.loc[~sums]
    keyed = served[served['Derivation'].notna()]
    phone = keyed['Derivation'].eq('Nigeria::plot_inputs::w5-inputs-since-last-phone-call')
    assert keyed.loc[phone].reset_index().groupby('t').size().to_dict() == {'2023Q3': 1514}
    assert 'Seed' not in keyed.loc[phone].index.get_level_values('input')
    keyed = keyed.loc[~phone]
    # The other key is GH #2373's, on 52 2012Q3 fertilizer rows.
    assert set(keyed['Derivation']) == {'Nigeria::plot_inputs::seed-named-crop-blank-code',
                                        'Nigeria::plot_inputs::w2-free-fertilizer-hundredths'}
    assert keyed['Derivation'].eq('Nigeria::plot_inputs::w2-free-fertilizer-hundredths').sum() == 52
    keyed = keyed[keyed['Derivation'].eq('Nigeria::plot_inputs::seed-named-crop-blank-code')]
    got = keyed.reset_index()
    assert set(got['t']) == {'2010Q3'} and set(got['crop']) == {'Other Crop'}
    assert dict(zip(zip(got['i'], got['plot_id'], got['input_obs']), got['Quantity'])) == {
        ('290173', '2', 'reported:crop_id:1'): 480, ('290179', '3', 'reported:crop_id:1'): 100,
        ('290179', '3', 'reported:crop_id:2'): 100}
    inputs = nigeria.derivation_inputs(
        'Nigeria::plot_inputs::seed-named-crop-blank-code', '2010-11')
    assert sorted(inputs['s11eq1']) == ['MALAINA', 'TEAK TREE', 'TICK TREE']
    levels = list(inputs.index.names)
    assert set(inputs.index) == set(keyed.reset_index().set_index(levels).index)

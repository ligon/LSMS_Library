"""Food Aggregate coverage, survey bundles and source identity in the ISA panels."""

from types import SimpleNamespace
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.countries.Ethiopia._ import ethiopia
from lsms_library.country import (
    _categorical_key_column,
    LabelAmbiguousError,
    LabelPassThroughError,
    LabelPassThroughWarning,
)
from lsms_library.local_tools import CATEGORICAL_KEY_ATTR, df_from_orgfile, get_categorical_mapping
from lsms_library.paths import countries_root


COUNTRIES = (
    'Burkina_Faso', 'Ethiopia', 'Malawi', 'Mali',
    'Niger', 'Nigeria', 'Tanzania', 'Uganda',
)
PREFERRED = 'Preferred Label'
AGGREGATE = 'Aggregate Label'


def _table(country, name='harmonize_food'):
    path = countries_root() / country / '_' / 'categorical_mapping.org'
    return df_from_orgfile(path, name=name)


def _mapping(country):
    table = _table(country)
    if country in ('Burkina_Faso', 'Niger'):
        supplement = _table(country, 'food_label_supplement')
        assert supplement.columns.tolist() == [PREFERRED, AGGREGATE]
        assert supplement[PREFERRED].is_unique
        assert set(table[PREFERRED]).isdisjoint(supplement[PREFERRED])
        table = pd.concat([table, supplement])
    table = table.loc[table[PREFERRED].fillna('').str.strip().ne('')]
    assert not table[AGGREGATE].fillna('').str.strip().isin(['---', '', '???', 'x']).any()
    assert table.groupby(PREFERRED)[AGGREGATE].nunique().eq(1).all()
    return dict(zip(table[PREFERRED], table[AGGREGATE]))


def _purchases(labels):
    index = pd.MultiIndex.from_product(
        [['H'], ['W'], labels, ['purchased']], names=['i', 't', 'j', 's']
    )
    return pd.DataFrame({'Expenditure': np.arange(1, len(index) + 1, dtype=float)}, index=index)


@pytest.mark.parametrize('country', COUNTRIES)
def test_each_preferred_food_has_one_explicit_target(country, monkeypatch):
    monkeypatch.setenv('LSMS_LABELS_STRICT', '1')
    data = Country(country, preload_panel_ids=False)
    targets = _mapping(country)
    inputs = _purchases(list(targets))
    with warnings.catch_warnings():
        warnings.simplefilter('error', LabelPassThroughWarning)
        detail = Country._relabel_j(data, inputs, 'Aggregate', reaggregate=False)
        totals = Country._relabel_j(data, inputs, 'Aggregate', reaggregate=True)

    assert not detail.attrs.get('labels_unmatched')
    assert not totals.attrs.get('labels_unmatched')
    assert inputs.index.get_level_values('j').tolist() == list(targets)
    assert detail.index.get_level_values('j').tolist() == list(targets.values())
    expected = inputs.Expenditure.groupby(inputs.index.get_level_values('j').map(targets)).sum()
    actual = totals.Expenditure.groupby('j').sum()
    pd.testing.assert_series_equal(actual.sort_index(), expected.sort_index(), check_exact=True)
    assert len(totals) == len(set(targets.values()))


@pytest.mark.parametrize('country', COUNTRIES)
def test_a_conflicting_served_key_and_an_unknown_key_are_distinct(country, monkeypatch):
    table = _table(country)
    key = next(iter(_mapping(country)))
    extra = pd.DataFrame([{PREFERRED: key, AGGREGATE: 'intentional conflict'}])
    data = SimpleNamespace(
        name=country, categorical_mapping={'harmonize_food': pd.concat([table, extra])}
    )
    monkeypatch.delenv('LSMS_LABELS_STRICT', raising=False)
    with pytest.raises(LabelAmbiguousError):
        Country._relabel_j(data, _purchases([key]), 'Aggregate', reaggregate=False)

    monkeypatch.setenv('LSMS_LABELS_STRICT', '1')
    with pytest.raises(LabelAmbiguousError):
        Country._relabel_j(data, _purchases([key]), 'Aggregate', reaggregate=False)
    with pytest.raises(LabelPassThroughError):
        Country._relabel_j(data, _purchases(['intentionally absent']), 'Aggregate', reaggregate=False)


def test_the_two_niger_food_cards_and_the_opaque_code():
    table = _table('Niger')
    targets = _mapping('Niger')
    assert set(_table('Niger', 'ecvma_food')[PREFERRED]) <= set(targets)
    assert targets['166'] == '166'
    assert '166' not in set(table[PREFERRED])
    assert '166' in set(_table('Niger', 'food_label_supplement')[PREFERRED])


def test_burkina_literal_names_add_no_raw_source_keys():
    table = _table('Burkina_Faso')
    targets = _mapping('Burkina_Faso')
    extra = {'11', '15', 'Voandzou', 'arachide', 'chenille', 'piment'}
    assert extra <= targets.keys()
    for code in ('11', '11.0', '15', '15.0'):
        assert targets[code] == code
    assert set(table[PREFERRED]).isdisjoint(extra)
    assert set(_table('Burkina_Faso', 'food_label_supplement')[PREFERRED]) == extra


def test_burkina_uses_seven_one_to_one_names_only():
    targets = _mapping('Burkina_Faso')
    assert len(set(targets.values())) == len(targets)
    assert {k: v for k, v in targets.items() if k != v} == {
        'Attiéke': 'Attiéké',
        'Autres feuilles': 'Autres légumes en feuilles',
        'Caramel, bonbons, confiseries': 'Confiserie',
        'Oeufs': 'Œufs',
        'Petit mil': 'Mil',
        'Viande de boeuf': 'Viande de bœuf',
        'arachide': 'Arachide',
    }


def test_nigeria_retains_all_literal_harvest_matches():
    targets = _mapping('Nigeria')
    # Intersection of the delivered Preferred food and crop labels at #2654.
    shared = {
        'Apples', 'Avocado pear', 'Bananas', 'Cashew nut', 'Cassava--roots', 'Coconut',
        'Cocoyam', 'Coffee', 'Dry Pepper', 'Fresh Pepper', 'Garden eggs/egg plant',
        'Groundnuts (shelled)', 'Groundnuts (unshelled)', 'Guava', 'Guinea corn/sorghum',
        'Kola nut', 'Leaves (Cocoyam, Spinach, etc.)', 'Maize', 'Maize (shelled, off the cob)',
        'Maize (unshelled, on the cob)', 'Mangoes', 'Melon (shelled)', 'Melon (unshelled)',
        'Millet', 'Okra--fresh', 'Onions', 'Orange/tangerine', 'Other Spices', 'Palm oil',
        'Pawpaw', 'Pineapples', 'Plantains', 'Potatoes', 'Rice--local', 'Soya beans',
        'Sweet potatoes', 'Tomatoes', 'Unground Ogbono', 'Watermelon', 'Yam--roots',
    }
    assert len(shared) == 40
    assert {name for name in shared if targets[name] != name} == set()


def test_tanzania_separates_processing_states_and_unsupported_parent_folds():
    targets = _mapping('Tanzania')
    for distinct in (
        ('Maize (grain)', 'Maize (flour)', 'Maize (green, cob)'),
        ('Cassava Fresh', 'Cassava Dry/Flour'),
        ('Rice (husked)', 'Rice (paddy)'),
        ('Fish (fresh)', 'Fish (dried)', 'Fish (packaged)'),
        ('Vegetables (fresh)', 'Onions', 'Tomatoes', 'Carrots, Green Pepper, Other Viungo'),
        ('Pulses', 'Green Beans', 'Peas', 'Other Beans, Lentils, Pulses'),
        ('Other Fruits', 'Mangoes', 'Avocado', 'Other Fruits (excl. Mangoes, Avocado)'),
        ('Fish (fresh)', 'Dagaa (fresh)', 'Tilapia (fresh)', 'Kolekole (fresh)',
         'Other Fish And Seafood (fresh)'),
    ):
        assert len({targets[key] for key in distinct}) == len(distinct)

    bundles = {
        'Citrus Fruits': ('Citrus Fruits', 'Lemon/Lime', 'Orange/Tangerine', 'Other Citrus Fruits'),
        'Leafy Greens': ('Leafy Greens', 'Cabbage', 'Chinese/Spinach', 'Other Green Vegetables'),
        'Poultry': ('Chicken', 'Other Poultry', 'Chicken (excl. Other Poultry)'),
        'Buns, Cakes And Biscuits': ('Buns, Cakes And Biscuits', 'Buns', 'Cakes And Biscuits'),
    }
    for name, members in bundles.items():
        assert {targets[key] for key in members} == {name}


@pytest.mark.parametrize('country,count,keys', [('Burkina_Faso', 6, 295), ('Niger', 49, 454)])
def test_crosswalk_entries_do_not_name_missing_food_answers(country, count, keys):
    survey = Country(country, preload_panel_ids=False)
    assert len(survey.categorical_mapping['food_label_supplement']) == count
    # The script readers use both map and replace on a plain dictionary.
    food = get_categorical_mapping(
        tablename='harmonize_food', idxvars='Original Label',
        dirs=[str(countries_root() / country / '_')],
        **{PREFERRED: PREFERRED})
    assert len(food) == keys
    assert all(pd.notna(k) and str(k).strip() for k in food)
    crop = pd.Series([None, np.nan, pd.NA, ''], dtype='string')
    pd.testing.assert_series_equal(crop.map(food).astype('string').fillna(crop), crop)
    pd.testing.assert_series_equal(crop.replace(food), crop)
    raw = pd.DataFrame({'harmonize_food': [None, np.nan, pd.NA, '']})
    for target in ('Preferred', 'Aggregate'):
        decoded = survey._apply_categorical_mappings(
            raw.copy(), labels={'harmonize_food': target})
        assert decoded['harmonize_food'].iloc[:3].isna().all()
        assert decoded['harmonize_food'].iloc[3] == ''


def test_served_supplement_is_checked_for_ambiguity_and_does_not_change_originals():
    table = _table('Burkina_Faso')
    old = SimpleNamespace(name='Burkina_Faso', categorical_mapping={'harmonize_food': table})
    key = table[PREFERRED].iloc[0]
    conflict = pd.DataFrame([{PREFERRED: key, AGGREGATE: 'different'}])
    new = SimpleNamespace(name=old.name, categorical_mapping={
        **old.categorical_mapping, 'food_label_supplement': conflict})
    data = _purchases([key])
    with pytest.raises(LabelAmbiguousError):
        Country._relabel_j(new, data, 'Aggregate', reaggregate=False)
    pd.testing.assert_frame_equal(
        Country._relabel_j(new, data, 'Original', reaggregate=False),
        Country._relabel_j(old, data, 'Original', reaggregate=False),
    )


@pytest.mark.parametrize('country', ['Burkina_Faso', 'Ethiopia', 'Mali', 'Niger', 'Tanzania'])
def test_new_food_axis_preserves_each_existing_mapping_key(country):
    # A target next to Preferred can silently become the new source,
    # especially when the caller selects Code itself (GH #1077).
    mapping = Country(country, preload_panel_ids=False).categorical_mapping['harmonize_food']
    prior = mapping.drop(columns=AGGREGATE)
    prior.attrs.pop(CATEGORICAL_KEY_ATTR, None)
    for target in prior.columns:
        key = _categorical_key_column(prior, exclude=(target,))
        assert _categorical_key_column(mapping, exclude=(target,)) == key


def test_ethiopia_respects_the_separate_cards_and_processing_states():
    targets = _mapping('Ethiopia')
    meat = ('Meat', 'Beef', 'Goat & mutton meat', 'Camel meat')
    assert {targets[key] for key in meat} == {'Meat'}
    assert targets['Meat'] not in {targets['Fish'], targets['Poultry']}
    assert targets['Kocho'] != targets['Bula']
    assert targets['Millet'] != targets['Sorghum']


def test_ethiopia_aggregate_column_never_decodes_a_raw_answer(monkeypatch):
    path = countries_root() / 'Ethiopia' / '_' / 'categorical_mapping.org'
    source = ethiopia._read_food_label_table(str(path)).drop(columns=[AGGREGATE])
    actual = ethiopia.harmonize_food_union_map(str(path))
    with monkeypatch.context() as patch:
        patch.setattr(ethiopia, '_read_food_label_table', lambda fn: source.copy())
        expected = ethiopia.harmonize_food_union_map(str(path))
    assert actual == expected
    assert actual['Meat'] == 'Meat'

    # A collision can alter the old answer. An output-only term can silently
    # enlarge the keyset even when the column comes after every wave.
    for position in (1, len(source.columns)):
        candidate = source.copy()
        values = ['Only an output'] * len(candidate)
        values[0] = 'Meat'
        candidate.insert(position, AGGREGATE, values)
        with monkeypatch.context() as patch:
            patch.setattr(ethiopia, '_read_food_label_table', lambda fn: candidate.copy())
            assert ethiopia.harmonize_food_union_map(str(path)) == expected


def test_french_vocabulary_preserves_literal_harvest_spellings():
    bf, ml, ne = [_mapping(c) for c in ('Burkina_Faso', 'Mali', 'Niger')]
    assert bf['Maïs'] == ml['Maïs'] == 'Maïs'
    assert ne['Maïs en grain'] == 'Maïs en grain'
    assert ne['Salade (laitue)'] == 'Salade (laitue)'
    assert ml['Salade'] == 'Salade'
    assert ne['Courge/Courgette'] == 'Courge/Courgette'
    assert ml['Courge, Courgette'] == 'Courge, Courgette'
    assert ne['Aubergine'] != ne['Courge/Courgette']
    assert len({ne[k] for k in ('Piment', 'Piment frais', 'Piment séché')}) == 3
    assert bf['Riz importé'] == ml['Riz importé parfumé'] == ne['Riz importé non parfumé']
    assert ml['Riz local fumé'] != ml['Riz local Gambiaka']
    assert ml['Sucre morceaux'] == bf['Sucre en morceaux']
    assert ml['Sucre poudre'] == bf['Sucre en poudre']
    assert ml['Sucre morceaux'] != ml['Sucre poudre']
    assert len({ne[k] for k in ('Poisson frais', 'Poisson fumé', 'Poisson séché')}) == 3

"""ERHS harvest coverage and own-food quantities, using synthetic inputs only."""

from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools, missing_codes
from lsms_library.country import LabelPassThroughWarning
from lsms_library.recall import attach as attach_recall


@pytest.fixture
def erhs():
    return ll.Country('EthiopiaRHS', preload_panel_ids=False)


def _wave(monkeypatch, erhs, year, table, filename, raw):
    """Exercise the wave's actual declaration, missing-code policy and melt."""
    wave = erhs[year]
    source = wave.file_path / 'Data' / filename

    def read(path, *, convert_categoricals, **kwargs):
        assert Path(path).resolve() == source.resolve()
        assert not convert_categoricals
        return missing_codes.apply_on_read(raw.copy(), source)

    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    return wave.grab_data(table)


@pytest.fixture
def harvest(monkeypatch, erhs):
    # The same local household number in different associations. The last
    # household supplies neither member of any pair.
    raw = pd.DataFrame({'q1c': [701, 702, 703], 'hhid': [900] * 3})
    crops = {'wtef': 'White Teff', 'btef': 'Black Teff', 'barl': 'Barley',
             'wht': 'Wheat', 'maiz': 'Maize', 'sorg': 'Sorghum',
             'coff': 'Coffee', 'chat': 'Chat', 'enset': 'Enset'}
    for k, stub in enumerate(crops, 1):
        raw[stub + 'prd94'] = [k, None, None]
        raw[stub + 'ha94'] = [k / 10, None, None]
    raw.loc[1, 'whtprd94'] = 0
    raw.loc[1, 'barlha94'] = 0.5
    raw.loc[1, 'maizha94'] = 0
    out = _wave(monkeypatch, erhs, '1994a', 'crop_production',
                'area_output_94.tab', raw)
    return out, list(crops.values())


def test_1994a_pair_coverage_and_missing_harvest(harvest):
    out, crops = harvest
    assert out.index.names == ['t', 'i', 'j', 'u']
    assert out.index.is_unique
    assert set(out.index.get_level_values('u')) == {'Kg'}
    assert set(out.index.get_level_values('j')) == set(crops)
    assert out.index.get_level_values('i').nunique() == 2
    full, sparse = sorted((g.droplevel(['t', 'i', 'u'])
                           for _, g in out.groupby(level='i')), key=len, reverse=True)
    for k, name in enumerate(crops, 1):
        assert full.loc[name, 'Quantity'] == k
        assert full.loc[name, 'Area_ha'] == k / 10
    assert set(sparse.index) == {'Wheat', 'Barley', 'Maize'}
    assert sparse.loc['Wheat', 'Quantity'] == 0
    assert pd.isna(sparse.loc['Wheat', 'Area_ha'])
    assert sparse.loc[['Barley', 'Maize'], 'Quantity'].isna().all()
    assert sparse.loc[['Barley', 'Maize'], 'Area_ha'].tolist() == [0.5, 0]


def test_1994a_food_labels_do_not_extend_harvest_coverage(harvest, erhs, monkeypatch):
    out, _ = harvest
    # A label request neither creates a Beans row nor silently equates
    # the two crop labels for teff with the food labels.
    monkeypatch.delenv('LSMS_LABELS_STRICT', raising=False)
    with pytest.warns(LabelPassThroughWarning):
        grouped = erhs._relabel_j(out, 'Bellemare-etal13', reaggregate=False)
    assert 'Beans' not in grouped.index.get_level_values('j')
    assert grouped.attrs['labels_unmatched']['n_unmatched'] == 2
    assert {'White Teff', 'Black Teff'} <= set(grouped.index.get_level_values('j'))


def test_1994a_harvest_does_not_inherit_food_recall(harvest):
    out, _ = harvest
    out.attrs['recall'] = {'EthiopiaRHS': {'1994a': {}}}
    attach_recall(out, 'EthiopiaRHS', 'crop_production')
    assert 'recall' not in out.attrs


def test_1994a_beans_is_a_food_group(monkeypatch, erhs):
    raw = pd.DataFrame({
        'q1c': 701, 'q5': 900, 'q36_1b': [122, 129],
        'q36_2a': [None, 2], 'q36_2b': 1, 'q36_2c': [None, 5],
        'q36_3a': [3, None], 'q36_3b': 1, 'q36_4a': None, 'q36_4b': None,
    })
    food = _wave(monkeypatch, erhs, '1994a', 'food_acquired', 'food1.dta', raw)

    def by_source(frame):
        return frame.reset_index().set_index('s')['j'].to_dict()

    assert by_source(food) == {'produced': 'Horse Beans', 'purchased': 'Haricot Beans'}
    view = erhs._relabel_j(food, 'Bellemare-etal13', reaggregate=False)
    assert by_source(view) == {'produced': 'Beans', 'purchased': 'Pulses'}
    broad = erhs._relabel_j(food, 'Aggregate', reaggregate=False)
    assert by_source(broad) == {'produced': 'Pulses', 'purchased': 'Pulses'}


def test_1997_own_quantity_keeps_its_own_unit_and_no_bill(monkeypatch, erhs):
    # Artificial unit assignments. Neither the item nor the observed unit
    # of any respondent is needed to test the treatment of this number.
    raw = pd.DataFrame({
        'q1c': 701, 'q1d': [900, 900, 901, 902], 'q36_1': 7,
        'q36_2a': [5, 5, None, None], 'q36_2b': 2, 'q36_2c': [8, 8, None, None],
        'q36_3a': [99.99, 99.99, 99.99, 101.25], 'q36_3b': [1, 1, None, 95],
        'q36_4a': None, 'q36_4b': None,
    })
    out = _wave(monkeypatch, erhs, '1997', 'food_acquired', 'food4.dta', raw)
    assert out.index.is_unique
    own = out.xs('produced', level='s')
    assert len(own) == 3 and own['Expenditure'].isna().all()
    assert own.index.get_level_values('i').nunique() == 3
    assert own.reset_index().set_index('u')['Quantity'].to_dict() == {
        'kg': 99.99, 'Unknown': 99.99, '95': 101.25,
    }
    purchase = out.xs('purchased', level='s')
    assert purchase.index.get_level_values('u').tolist() == ['100 kg']
    assert purchase[['Quantity', 'Expenditure']].values.tolist() == [[5, 8]]
    # Country applies its global u spelling table after the wave melt.
    canonical = erhs._apply_categorical_mappings(own)
    assert canonical.xs('Kg', level='u')['Quantity'].tolist() == [99.99]

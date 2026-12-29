"""Nigeria's opt-in food grouping by form, ``labels='Demand'`` (GH #2325).

The first tests read only the committed table.  The delivered tests compare
totals per household visit and print counts, never household ids.
"""
import warnings

import pytest

from lsms_library.country import LabelAmbiguousWarning, LabelPassThroughWarning
from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

ORG = countries_root() / 'Nigeria/_/categorical_mapping.org'
FISH = {f'Fish--{form}' for form in ('fresh', 'frozen', 'smoked', 'dried')}
PRICED_ONLY = {'Fish--fried'}    # on the 2011Q1 and 2013Q1 community price lists, no food card
OKRA = {'Okra--fresh', 'Okra--dried'}
PEPPER = 'Pepper (fresh or unspecified)'


@pytest.fixture(scope='module')
def table():
    t = df_from_orgfile(ORG, name='harmonize_food')
    cols = ['Preferred Label', 'Aggregate Label', 'Demand Label']
    return t[cols].astype('string').apply(lambda s: s.str.strip()).fillna('')


def test_every_preferred_label_has_one_demand_group(table):
    """Fails when a new Preferred Label is added without a Demand Label."""
    named = table[table['Preferred Label'] != '']
    blank = named[named['Demand Label'].isin(['', '---', '???'])]
    assert sorted(set(blank['Preferred Label'])) == []
    groups = named.groupby('Preferred Label')['Demand Label'].nunique()
    assert groups[groups > 1].to_dict() == {}


def test_demand_and_aggregate_retain_fish_and_okra_forms(table):
    forms = FISH | PRICED_ONLY | OKRA
    for col in ('Demand Label', 'Aggregate Label'):
        rows = table.loc[table['Preferred Label'].isin(forms)]
        assert set(rows['Preferred Label']) == forms
        assert rows['Preferred Label'].equals(rows[col])
        assert not {'Fish', 'Okra'} & set(table[col])
        assert not forms & set(table.loc[~table['Preferred Label'].isin(forms), col])


def test_only_adjudicated_distinctions_differ_between_demand_and_aggregate(table):
    """#2654 changes only Aggregate. Pin both targets on every differing row."""
    grouped_by_demand = {
        'Cassava': ['Cassava--roots'],
        'Gari': ['Gari--white', 'Gari--yellow'],
        'Groundnuts': ['Groundnuts (shelled)', 'Groundnuts (unshelled)'],
        'Leaves': ['Leaves (Cocoyam, Spinach, etc.)'],
        'Maize': ['Maize (shelled, off the cob)', 'Maize (shelled, on the cob)',
                  'Maize (unshelled, on the cob)'],
        'Melon': ['Melon (ground)', 'Melon (shelled)', 'Melon (unshelled)'],
        'Rice': ['Rice--imported', 'Rice--local'],
        'Yam': ['Yam--roots'],
    }
    expected = {
        **{key: (key, group) for group, keys in grouped_by_demand.items() for key in keys},
        **{key: ('Water', key) for key in ['Sachet water', 'Bottled water']},
        **{key: ('Goat & mutton meat', key) for key in ['Goat', 'Mutton']},
        **{key: ('Fresh Pepper', PEPPER) for key in ['Pepper', 'Fresh Pepper']},
    }
    moved = table[table['Demand Label'] != table['Aggregate Label']]
    assert len(moved) == 46
    assert set(moved.itertuples(index=False, name=None)) == {
        (key, *pair) for key, pair in expected.items()
    }


@pytest.fixture(scope='module')
def nigeria():
    import lsms_library as ll
    country = ll.Country('Nigeria')
    try:
        country.food_acquired()
    except FileNotFoundError as exc:                        # pragma: no cover
        pytest.skip(f'no Nigeria microdata: {type(exc).__name__}')
    return country


@pytest.mark.requires_s3
def test_demand_moves_no_money(nigeria):
    default = nigeria.food_expenditures()
    with warnings.catch_warnings():
        warnings.simplefilter('error', LabelPassThroughWarning)
        warnings.simplefilter('error', LabelAmbiguousWarning)
        demand = nigeria.food_expenditures(labels='Demand')
        aggregate = nigeria.food_expenditures(labels='Aggregate')

    def visits(frame):
        return frame['Expenditure'].astype(float).groupby(level=['i', 't']).sum().sort_index()

    want = visits(default)
    for frame in (demand, aggregate):
        got = visits(frame)
        same = got.index.equals(want.index)
        assert same
        off = int(((got - want).abs() > 1e-9 * want.abs().clip(lower=1)).sum())
        assert off == 0


@pytest.mark.requires_s3
def test_demand_groups_served(nigeria):
    default = nigeria.food_acquired()
    demand = nigeria.food_acquired(labels='Demand')
    count = lambda frame: frame.groupby(level='j', observed=True).size()  # noqa: E731
    before, after = count(default), count(demand)
    assert len(default) == len(demand)
    for label in sorted(FISH | OKRA):
        assert after[label] == before[label]
    assert after[PEPPER] == before['Pepper'] + before['Fresh Pepper']
    assert not {'Fish', 'Okra', 'Pepper', 'Fresh Pepper'} & set(after.index)

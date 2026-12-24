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


def test_demand_is_the_aggregate_except_fish_okra_and_pepper(table):
    moved = table[table['Demand Label'] != table['Aggregate Label']]
    assert dict(zip(moved['Preferred Label'], moved['Demand Label'])) == {
        **{label: label for label in FISH | PRICED_ONLY | OKRA},
        'Pepper': PEPPER, 'Fresh Pepper': PEPPER}
    # The Aggregate column itself still pools them.
    pooled = dict(zip(moved['Preferred Label'], moved['Aggregate Label']))
    assert pooled == {**dict.fromkeys(FISH | PRICED_ONLY, 'Fish'), **dict.fromkeys(OKRA, 'Okra'),
                      'Pepper': 'Fresh Pepper', 'Fresh Pepper': 'Fresh Pepper'}


def test_no_other_group_is_split_or_joined(table):
    rest = table[~table['Aggregate Label'].isin(['Fish', 'Okra', 'Fresh Pepper'])]
    assert (rest['Demand Label'] == rest['Aggregate Label']).all()
    assert not set(rest['Demand Label']) & (FISH | PRICED_ONLY | OKRA | {PEPPER, 'Fish', 'Okra'})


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

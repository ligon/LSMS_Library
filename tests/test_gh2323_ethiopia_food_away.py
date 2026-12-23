"""food_away (GH #2323): Ethiopia's meals and drinks away from home.

Synthetic: the country hook on hand-built lines.  Config: the declarations.
Data-gated (``requires_s3``): every served line against the released file."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library._formatting_leaf import _namespace
from lsms_library.currency import _monetary_columns
from lsms_library.local_tools import get_dataframe, id_walk
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ETH = countries_root() / 'Ethiopia'
WAVES = ['2013-14', '2015-16', '2018-19', '2021-22']
GROUPS = ['Breakfast', 'Lunch', 'Dinner', 'Snacks', 'Dairy-based beverages',
          'Vegetables and roasted or boiled items', 'Non-alcoholic drinks',
          'Alcoholic drinks']
#: (lines, Yes, No, blank, Yes with a recorded 0), counted on the raw files.
COUNTS = {'2013-14': (42096, 8988, 32940, 168, 6), '2015-16': (39632, 7885, 31747, 0, 0),
          '2018-19': (54160, 7001, 46513, 646, 336), '2021-22': (39672, 6352, 33167, 153, 238)}


@pytest.fixture(scope='module')
def leaf():
    path = ETH / '_' / 'ethiopia_food_away.py'
    return _namespace(path, path.read_bytes())


def _lines(rows, t='2013-14'):
    return pd.DataFrame(rows, columns=['i', 'j', 'Consumed', 'Value']).assign(t=t).set_index(
        ['t', 'i', 'j'])


def test_yes_no_blank_and_zero_stay_apart(leaf):
    out = leaf['food_away'](_lines([
        ('h', 'A', 'Yes', 35.0), ('h', 'B', 'No', None), ('h', 'C', None, None),
        ('h', 'D', 'Yes', 0.0), ('h', 'E', '', None)])).reset_index()
    assert out['j'].tolist() == GROUPS[:5]
    assert out['Consumed'].isna().tolist() == [False, False, True, False, True]
    assert out['Consumed'].dropna().tolist() == [True, False, True]
    assert out['Value'].isna().tolist() == [False, True, True, False, True]
    assert out['Value'].dropna().tolist() == [35.0, 0.0]
    assert out['Valuation'].dropna().tolist() == ['paid-or-estimated'] * 2
    assert out['Valuation'].isna().tolist() == out['Value'].isna().tolist()
    # Metadata is on every line: an unanswered line must not be an all-null row.
    assert out[['RecallWindow', 'Question', 'Code']].notna().all().all()


def test_both_item_id_families_give_the_same_groups(leaf):
    letters = leaf['food_away'](_lines([('h', x, 'No', None) for x in 'ABCDEFGH']))
    numbers = leaf['food_away'](_lines(
        [('h', f'{n}. some text', '2. NO', None) for n in range(1, 9)], t='2018-19'))
    assert letters.index.get_level_values('j').tolist() == GROUPS
    assert numbers.index.get_level_values('j').tolist() == GROUPS
    assert numbers['Code'].tolist() == list('12345678')


@pytest.mark.parametrize('rows', [
    [('h', 'A', 'Maybe', None)], [('h', 'I', 'No', None)], [('h', '', 'No', None)],
    [('h', 'A', 'No', None), ('h', 'A', 'Yes', 1.0)], [(None, 'A', 'No', None)],
    # one group under both spellings of its id
    [('h', 'A', 'No', None), ('h', '1. Full meals: Breakfast', 'No', None)]])
def test_a_line_it_cannot_read_is_refused(leaf, rows):
    with pytest.raises(leaf['EthiopiaFoodAwayError']):
        leaf['food_away'](_lines(rows))
    assert not issubclass(leaf['EthiopiaFoodAwayError'], (KeyError, ValueError, RuntimeError))


def test_declarations(leaf):
    asked = {}
    for path in sorted(ETH.glob('*/_/data_info.yml')):
        block = load_yaml(path).get('food_away')
        if block:
            asked[path.parent.parent.name] = f"{block['file'][:-4]}.{block['myvars']['Value']}"
    assert asked == leaf['QUESTION'] and list(asked) == WAVES     # 2011-12 did not ask
    info = load_yaml(countries_root().parent / 'data_info.yml')
    assert info['Index Info']['index_info']['food_away'] == '(t, v, i, j)'
    spec = info['Columns']['food_away']
    assert leaf['VALUATION'] in spec['Valuation']['spellings']
    assert 'Value' in _monetary_columns('food_away')


@pytest.fixture(scope='module')
def served():
    return ll.Country('Ethiopia').food_away()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', WAVES)
def test_every_released_line_is_served(served, leaf, wave):
    block = load_yaml(ETH / wave / '_' / 'data_info.yml')['food_away']
    raw = get_dataframe(str(ETH / wave / 'Data' / block['file']), convert_categoricals=False,
                        missing_codes=False)
    screen, value = raw[block['myvars']['Consumed']], raw[block['myvars']['Value']]
    assert (len(raw), int((screen == 1).sum()), int((screen == 2).sum()), int(screen.isna().sum()),
            int(((screen == 1) & (value == 0)).sum())) == COUNTS[wave]
    code = raw[block['idxvars']['j']].map(lambda x: x if isinstance(x, str) else str(int(x)))
    want = pd.DataFrame({
        't': wave, 'i': raw[block['idxvars']['i']].astype(str).str.strip(),
        'j': code.map(leaf['ITEMS']), 'yes': screen, 'Value': value, 'Code': code,
    }).set_index(['t', 'i', 'j'])
    want = id_walk(want, ll.Country('Ethiopia').updated_ids).sort_index()
    got = served.xs(wave, level='t', drop_level=False)
    assert got.index.is_unique and want.index.is_unique
    assert got.index.get_level_values('v').notna().all()
    got = got.droplevel('v').reorder_levels(['t', 'i', 'j']).sort_index()
    assert got.index.tolist() == want.index.tolist()
    assert [-1 if pd.isna(x) else 1 if x else 2 for x in got['Consumed']] == \
        want['yes'].fillna(-1).tolist()
    assert got['Value'].astype(float).fillna(-1).tolist() == want['Value'].fillna(-1).tolist()
    assert got['Code'].tolist() == want['Code'].tolist()


@pytest.mark.requires_s3
def test_the_wave_that_did_not_ask_has_no_rows(served):
    assert set(served.index.get_level_values('t')) == set(WAVES)
    assert len(ll.Country('Ethiopia').food_away(waves=['2011-12'])) == 0


@pytest.mark.requires_s3
def test_food_acquired_does_not_carry_it():
    food = ll.Country('Ethiopia').food_acquired()
    assert not set(food.index.get_level_values('j')) & set(GROUPS)

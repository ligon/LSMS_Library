"""food_away (GH #2323): Ethiopia's meals and drinks away from home.

Synthetic: the country hook on hand-built lines.  Config: the declarations.
Data-gated (``requires_s3``): every served line against the released file."""
import re
from pathlib import Path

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
#: The file's own household key and item id.  In W2 and W3 `household_id` is the
#: 2011-12 id, blank (W2) or repeated (W2, W3) for some households.
KEYS = {'2013-14': ('household_id2', 'hh_s5cq0b'), '2015-16': ('household_id2', 'hh_s5cq0b'),
        '2018-19': ('household_id', 'meal_id'), '2021-22': ('household_id', 'meal_id')}
#: Households: (said No to all eight, answered none, answered some, of these only No), and
#: the unweighted mean total, Birr.
TOTALS = {'2013-14': (1913, 3, 33, 13, 57.6), '2015-16': (1981, 0, 0, 0, 57.5),
          '2018-19': (3527, 1, 311, 145, 83.5), '2021-22': (2092, 4, 85, 78, 183.7)}
GUIDE = Path(__file__).resolve().parents[1] / 'docs' / 'guide' / 'food-away.md'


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
    assert set(out['RecallWindow']) == {'7 days'}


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
    asked, keys = {}, {}
    for path in sorted(ETH.glob('*/_/data_info.yml')):
        block = load_yaml(path).get('food_away')
        if block:
            asked[path.parent.parent.name] = f"{block['file'][:-4]}.{block['myvars']['Value']}"
            keys[path.parent.parent.name] = (block['idxvars']['i'], block['idxvars']['j'])
    assert asked == leaf['QUESTION'] and list(asked) == WAVES     # 2011-12 did not ask
    assert keys == KEYS
    info = load_yaml(countries_root().parent / 'data_info.yml')
    assert info['Index Info']['index_info']['food_away'] == '(t, v, i, j)'
    spec = info['Columns']['food_away']
    assert leaf['VALUATION'] in spec['Valuation']['spellings']
    assert 'Value' in _monetary_columns('food_away')


def _guide_total(monkeypatch, table):
    """Run the guide's first code block on ``table()`` and return its ``total``."""
    code = re.search(r'```python\n(.*?)```', GUIDE.read_text(encoding='utf-8'), re.S).group(1)

    class Country:
        def __init__(self, name):
            assert name == 'Ethiopia'

        def food_away(self):
            return table()

    monkeypatch.setattr(ll, 'Country', Country)
    scope = {}
    exec(code, scope)
    return scope['total']


def test_the_guides_household_total(leaf, monkeypatch):
    def household(i, answers):
        return [(i, item, *answer) for item, answer in zip('ABCDEFGH', answers)]
    no, blank = ('No', None), (None, None)
    table = leaf['food_away'](_lines(
        household('all no', [no] * 8) + household('unanswered', [blank] * 8)
        + household('some yes', [('Yes', 35.0), ('Yes', 5.0)] + [no] * 6)
        + household('partly', [('Yes', 35.0)] + [blank] * 3 + [no] * 4)
        + household('partly, only no', [blank] * 3 + [no] * 5)))
    total = _guide_total(monkeypatch, lambda: table).xs('2013-14')
    assert total['all no'] == 0
    assert pd.isna(total['unanswered'])
    assert total['some yes'] == 40
    assert total['partly'] == 35
    assert total['partly, only no'] == 0


@pytest.fixture(scope='module')
def served():
    """A function returning the table.  A failing test prints its arguments and every
    part of its ``assert``, so tests on real data take no frame as an argument and
    assert only on plain values: no household id reaches the output."""
    table = ll.Country('Ethiopia').food_away()
    return lambda: table


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', WAVES)
def test_every_released_line_is_served(served, leaf, wave):
    block = load_yaml(ETH / wave / '_' / 'data_info.yml')['food_away']
    raw = get_dataframe(str(ETH / wave / 'Data' / block['file']), convert_categoricals=False,
                        missing_codes=False)
    screen, value = raw[block['myvars']['Consumed']], raw[block['myvars']['Value']]
    counts = (len(raw), int((screen == 1).sum()), int((screen == 2).sum()),
              int(screen.isna().sum()), int(((screen == 1) & (value == 0)).sum()))
    assert counts == COUNTS[wave]
    code = raw[block['idxvars']['j']].map(lambda x: x if isinstance(x, str) else str(int(x)))
    want = pd.DataFrame({
        't': wave, 'i': raw[block['idxvars']['i']].astype(str).str.strip(),
        'j': code.map(leaf['ITEMS']), 'yes': screen, 'Value': value, 'Code': code,
    }).set_index(['t', 'i', 'j'])
    want = id_walk(want, ll.Country('Ethiopia').updated_ids).sort_index()
    got = served().xs(wave, level='t', drop_level=False)
    unique = bool(got.index.is_unique and want.index.is_unique)
    assert unique
    clusters = bool(got.index.get_level_values('v').notna().all())
    assert clusters
    got = got.droplevel('v').reorder_levels(['t', 'i', 'j']).sort_index()
    same_keys = got.index.tolist() == want.index.tolist()
    assert same_keys
    same_answers = [-1 if pd.isna(x) else 1 if x else 2 for x in got['Consumed']] == \
        want['yes'].fillna(-1).tolist()
    assert same_answers
    same_values = (got['Value'].astype(float).fillna(-1).tolist()
                   == want['Value'].fillna(-1).tolist())
    assert same_values
    same_codes = got['Code'].tolist() == want['Code'].tolist()
    assert same_codes


@pytest.mark.requires_s3
def test_the_guides_total_on_the_served_table(served, monkeypatch):
    total = _guide_total(monkeypatch, served)
    consumed = served()['Consumed']
    answers = consumed.groupby(['t', 'i'])
    blank = answers.apply(lambda s: int(s.isna().sum()))
    some = blank.between(1, 7)
    yes = consumed.fillna(False).groupby(['t', 'i']).any()
    all_no = answers.apply(lambda s: bool(s.eq(False).fillna(False).all()))
    zero_when_all_no = bool((total[all_no] == 0).all())
    assert zero_when_all_no
    missing_when_unanswered = bool(total.isna().equals(blank == 8))
    assert missing_when_unanswered
    got = {t: (int(all_no.xs(t).sum()), int((blank.xs(t) == 8).sum()),
               int(some.xs(t).sum()), int((some & ~yes).xs(t).sum()), round(float(total.xs(t).mean()), 1))
           for t in WAVES}
    assert got == TOTALS


@pytest.mark.requires_s3
def test_the_wave_that_did_not_ask_has_no_rows(served):
    waves = set(served().index.get_level_values('t'))
    assert waves == set(WAVES)
    rows = len(ll.Country('Ethiopia').food_away(waves=['2011-12']))
    assert rows == 0


@pytest.mark.requires_s3
def test_food_acquired_does_not_carry_it():
    food = ll.Country('Ethiopia').food_acquired()
    shared = set(food.index.get_level_values('j')) & set(GROUPS)
    assert not shared

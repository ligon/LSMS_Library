"""Ethiopia nonfood_expenditures (GH #2327): one list over a month, one over a year.

Synthetic: the country hook on a hand-built grid.  Data-gated (``requires_s3``):
the served table against a recount of the ten released files that uses the item
codes and none of the hook's labels.  No assertion here prints a household id."""
import re
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library._formatting_leaf import _namespace
from lsms_library.local_tools import get_dataframe, id_walk
from lsms_library.paths import countries_root

ETH = countries_root() / 'Ethiopia'
LISTS = ('MonthItem', 'YearItem')

#: wave -> list -> (file, item code, screen, amount), and the wave's own household key.
FILES = {
    '2011-12': ('household_id', ('sect6a_hh_w1', 'hh_s6aq00', 'hh_s6aq01', 'hh_s6aq02'),
                ('sect6b_hh_w1', 'hh_s6bq00', 'hh_s6bq03', 'hh_s6bq04')),
    '2013-14': ('household_id2', ('sect6a_hh_w2', 'hh_s6aq00', 'hh_s6aq01', 'hh_s6aq02'),
                ('sect6b_hh_w2', 'hh_s6bq00', 'hh_s6bq03', 'hh_s6bq04')),
    '2015-16': ('household_id2', ('sect6a_hh_w3', 'hh_s6aq00', 'hh_s6aq01', 'hh_s6aq02'),
                ('sect6b_hh_w3', 'hh_s6bq00', 'hh_s6bq03', 'hh_s6bq04')),
    '2018-19': ('household_id', ('sect7a_hh_w4', 'item_cd_30day', 's7q01', 's7q02'),
                ('sect7b_hh_w4_v2', 'item_cd_12months', 's7q03', 's7q04')),
    '2021-22': ('household_id', ('sect7a_hh_w5', 'item_cd_30day', 's7q01', 's7q02'),
                ('sect7b_hh_w5', 'item_cd_12months', 's7q03', 's7q04')),
}
#: (rows, Yes without an amount, blank screen without an amount, recorded 0,
#: amount above 0 beside a screen that is not Yes), counted on the raw files.
COUNTS = {
    ('2011-12', 'MonthItem'): (17768, 0, 633, 6, 0),
    ('2011-12', 'YearItem'): (24888, 0, 735, 2, 0),
    ('2013-14', 'MonthItem'): (26663, 16, 78, 20, 10),
    ('2013-14', 'YearItem'): (32989, 16, 38, 3, 21),
    ('2015-16', 'MonthItem'): (23704, 0, 0, 0, 0),
    ('2015-16', 'YearItem'): (30388, 0, 0, 0, 0),
    ('2018-19', 'MonthItem'): (32612, 0, 0, 0, 0),
    ('2018-19', 'YearItem'): (27625, 0, 0, 0, 0),
    ('2021-22', 'MonthItem'): (24534, 3, 0, 0, 0),
    ('2021-22', 'YearItem'): (24748, 0, 0, 0, 0),
}
_FUEL = ['Charcoal', 'Firewood', 'Kerosene', 'Cigarettes, tobacco, suret, gaya', 'Transport']


def _month(soap, *last):
    return ['Matches', 'Batteries', "Candles (tua'af), incense",
            'Laundry soap/OMO/endod/besana leaves', soap, 'Other personal care goods',
            *_FUEL, *last]


def _year(*last):
    return [*(f'Clothes/shoes/fabric for {who}' for who in ('men', 'women', 'boys', 'girls')),
            'Kitchen equipment', 'Linens', 'Furniture', *last]


_SERVANTS = 'Salary for servants, guards, baby-sitters'
_SOLAR = ['Lamp/torch/solar power', 'Ceremonial expenses',
          'Contributions to informal social security institutions',
          'Donations to religious institutions']
_LAMP = ['Lamp/torch', 'Ceremonial expenses', 'Contributions to IDDIR']
_MOSQUES = 'Donations to the churches and mosques'
#: Every served label in the order of the released item codes, read off the forms.
LABELS = {
    ('2011-12', 'MonthItem'): _month('Hand soap'),
    ('2013-14', 'MonthItem'): _month('Hand/body soap', 'House rent'),
    ('2015-16', 'MonthItem'): _month('Hand/body soap', 'House rent'),
    ('2018-19', 'MonthItem'): _month('Hand/body soap', _SERVANTS, 'House rent'),
    ('2021-22', 'MonthItem'): _month('Hand/body soap', _SERVANTS),
    ('2011-12', 'YearItem'): _year(*_LAMP, 'Donations to the church', 'Taxes and levies'),
    ('2013-14', 'YearItem'): _year(*_LAMP, _MOSQUES, 'Taxes and levies'),
    ('2015-16', 'YearItem'): _year(*_LAMP, _MOSQUES, 'Taxes and levies'),
    ('2018-19', 'YearItem'): _year(*_SOLAR),
    ('2021-22', 'YearItem'): _year(*_SOLAR, 'Contribution to community development activities',
                                   'Contribution to social and political activities'),
}


@pytest.fixture(scope='module')
def leaf():
    path = ETH / '_' / 'ethiopia_nonfood.py'
    return _namespace(path, path.read_bytes())


def _grid(leaf, changes=(), wave='2013-14'):
    """Two made-up households, every item answered No but for *changes*:
    ``(household, list, item text, screen, amount)``."""
    lines = [{'t': wave, 'i': hh, 'j': text, 'MonthItem': None, 'YearItem': None,
              name: text, 'Screen': 'No', 'Expenditure': None}
             for hh in ('h1', 'h2') for name in LISTS for text in leaf['ITEMS'][wave][name]]
    frame = pd.DataFrame(lines)
    base = [('h2', name, next(iter(leaf['ITEMS'][wave][name])), 'Yes', 5.0) for name in LISTS]
    frame['Screen'] = frame['Screen'].astype(object)
    frame['Expenditure'] = frame['Expenditure'].astype(object)
    for hh, name, text, screen, amount in [*base, *changes]:
        at = (frame['i'] == hh) & (frame[name] == text)
        assert at.sum() == 1
        frame.loc[at, 'Screen'] = screen
        frame.loc[at, 'Expenditure'] = amount
    return frame.set_index(['t', 'i', 'j'])


def _h1(out):
    out = out.reset_index()
    out = out[out['i'] == 'h1']
    return {j: (None if pd.isna(e) else e, w, a) for j, e, w, a in zip(
        out['j'], out['Expenditure'], out['RecallWindow'], out['Answer'])}


def test_what_is_a_row(leaf):
    out = leaf['nonfood_expenditures'](_grid(leaf, [
        ('h1', 'MonthItem', 'Matches', 'Yes', 3.0),
        ('h1', 'MonthItem', 'Batteries', 'Yes', 0.0),
        ('h1', 'MonthItem', 'Charcoal', 'Yes', None),
        ('h1', 'MonthItem', 'Firewood', None, None),
        ('h1', 'MonthItem', 'Kerosene', '', 2.0),
        ('h1', 'MonthItem', 'Transport', 0.0, 0.0),
        ('h1', 'MonthItem', 'House rent', 4.0, 28.0),
        ('h1', 'YearItem', 'Linens', 'No', 80.0),
        ('h1', 'YearItem', 'Furniture', 'No', 0.0),
        ('h1', 'YearItem', 'Lamp/torch', 'Yes', 7.5),
    ]))
    # No row: every plain No, and the No with a recorded 0 (Furniture).
    assert _h1(out) == {
        'Matches': (3.0, '30 days', 'yes'), 'Batteries': (0.0, '30 days', 'yes'),
        'Charcoal': (None, '30 days', 'yes'), 'Firewood': (None, '30 days', 'blank'),
        'Kerosene': (2.0, '30 days', 'blank'), 'Transport': (0.0, '30 days', 'undocumented'),
        'House rent': (28.0, '30 days', 'undocumented'), 'Linens': (80.0, '12 months', 'no'),
        'Lamp/torch': (7.5, '12 months', 'yes')}
    assert list(out.index.names) == ['t', 'i', 'j']
    assert list(out.columns) == ['Expenditure', 'RecallWindow', 'Answer']


@pytest.mark.parametrize('wave', sorted(FILES))
def test_a_label_belongs_to_one_list(leaf, wave):
    month, year = (leaf['ITEMS'][wave][name] for name in LISTS)
    for labels in (month, year):
        assert len(set(labels.values())) == len(labels)
    assert not set(month.values()) & set(year.values())
    assert leaf['WINDOW'][wave] == {'MonthItem': '30 days',
                                    'YearItem': '12 months'}


def _rename(frame, column, old, new):
    frame = frame.copy()
    frame.loc[frame[column] == old, column] = new
    return frame


@pytest.mark.parametrize('broken, message', [
    (lambda leaf: _grid(leaf, [('h1', 'MonthItem', 'Matches', 'Maybe', 1.0)]), 'unknown answer'),
    (lambda leaf: _grid(leaf, [('h1', 'MonthItem', 'Matches', 6.0, 1.0)]), 'unknown answer'),
    # Codes 0, 3, 4 and 5 are known in the 2013-14 monthly list only.
    (lambda leaf: _grid(leaf, [('h1', 'YearItem', 'Linens', 4.0, 1.0)]), 'unknown answer'),
    (lambda leaf: _grid(leaf, [('h1', 'MonthItem', 'Matches', 4.0, 1.0)], '2015-16'),
     'unknown answer'),
    (lambda leaf: _grid(leaf, [('h1', 'MonthItem', 'Matches', 'Yes', -1.0)]), 'negative'),
    (lambda leaf: _rename(_grid(leaf), 'MonthItem', 'Matches', 'Lighters'), 'not the ones'),
    (lambda leaf: _grid(leaf)[lambda d: d['MonthItem'] != 'Matches'], 'not the ones'),
    (lambda leaf: _grid(leaf).assign(MonthItem=None), 'no item'),
    (lambda leaf: _grid(leaf).assign(YearItem='Linens'), 'both lists'),
    # A misnamed variable reaches the hook as a column of blanks.
    (lambda leaf: _grid(leaf).assign(Screen=None), 'no Yes'),
    (lambda leaf: _grid(leaf).assign(Expenditure=None), 'no amount'),
    (lambda leaf: pd.concat([_grid(leaf), _grid(leaf)]), 'blank or repeated'),
    (lambda leaf: _grid(leaf).rename(index={'h1': ''}, level='i'), 'blank or repeated'),
], ids=['word', 'code', 'code-other-list', 'code-other-wave', 'negative', 'unknown-item',
        'missing-item', 'no-item', 'two-items', 'no-screen', 'no-amount', 'repeated', 'blank-id'])
def test_a_release_of_another_shape_is_refused(leaf, broken, message):
    with pytest.raises(leaf['EthiopiaNonfoodError'], match=message):
        leaf['nonfood_expenditures'](broken(leaf))


def test_one_label_in_both_lists_is_refused(leaf, monkeypatch):
    items = leaf['ITEMS']['2013-14']
    monkeypatch.setitem(items, 'YearItem', {**items['YearItem'], 'Linens': 'Matches'})
    with pytest.raises(leaf['EthiopiaNonfoodError'], match='both lists of a wave'):
        leaf['nonfood_expenditures'](_grid(leaf, [
            ('h2', 'YearItem', 'Linens', 'Yes', 1.0)]))


def _quiet(build):
    """``build()``; a failure reports its type (and text, if the table raised it)."""
    try:
        return build()
    except Exception as exc:
        name = type(exc).__name__
        text = f': {exc}' if name == 'EthiopiaNonfoodError' else ''
        pytest.fail(f'{name}{text}', pytrace=False)


@pytest.fixture(scope='module')
def served():
    table = _quiet(ll.Country('Ethiopia').nonfood_expenditures)
    return lambda: table


def _released(wave, name):
    """The list's released lines on the served household id, item as its code."""
    household, *lists = FILES[wave]
    file, item, screen, amount = lists[LISTS.index(name)]
    raw = get_dataframe(str(ETH / wave / 'Data' / f'{file}.dta'), convert_categoricals=False)
    out = pd.DataFrame({'t': wave, 'i': raw[household].astype(str), 'code': raw[item].astype(int),
                        'screen': raw[screen], 'amount': raw[amount].astype('float64')})
    out = _quiet(lambda: id_walk(out.set_index(['t', 'i', 'code']),
                                 ll.Country('Ethiopia').updated_ids))
    return out.reset_index()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave, name', sorted(COUNTS))
def test_every_row_against_the_released_file(served, wave, name):
    raw = _released(wave, name)
    raw = raw[(raw['screen'] != 2) | (raw['amount'] > 0)]
    got = served().xs(wave, level='t').reset_index()
    window = '30 days' if name == 'MonthItem' else '12 months'
    got = got[got['RecallWindow'] == window]

    yes, blank, zero = raw['screen'] == 1, raw['screen'].isna(), raw['amount'] == 0
    counts = (len(raw), int((yes & raw['amount'].isna()).sum()),
              int((blank & raw['amount'].isna()).sum()), int(zero.sum()),
              int((~yes & (raw['amount'] > 0)).sum()))
    assert counts == COUNTS[wave, name]
    served_rows, released_rows = len(got), len(raw)
    assert served_rows == released_rows

    answer = raw['screen'].map({1: 'yes', 2: 'no'}).fillna('undocumented').where(~blank, 'blank')
    raw = raw.assign(answer=answer)
    assert (got['Answer'].value_counts().to_dict() == answer.value_counts().to_dict())

    # The served label of each code, found from the households and amounts alone.
    def keys(frame, item, amount, answer):
        return {frozenset(zip(part['i'], part[amount].astype('float64').fillna(-1),
                              part[answer])): value for value, part in frame.groupby(item)}
    codes, labels = keys(raw, 'code', 'amount', 'answer'), keys(got, 'j', 'Expenditure', 'Answer')
    same_lines = codes.keys() == labels.keys()
    assert same_lines
    by_code = {int(code): labels[lines] for lines, code in codes.items()}
    assert by_code == dict(enumerate(LABELS[wave, name], start=1))


@pytest.mark.requires_s3
def test_keys_and_the_join_to_sample(served):
    rows = served().reset_index()
    unique = not rows.duplicated(['t', 'v', 'i', 'j']).any()
    assert unique
    households = rows[['t', 'i', 'v']].drop_duplicates()
    sample = _quiet(ll.Country('Ethiopia').sample).reset_index()[['t', 'i', 'v']]
    one_cluster = not households.duplicated(['t', 'i']).any()
    one_sample_row = not sample.duplicated(['t', 'i']).any()
    assert one_cluster
    assert one_sample_row
    joined = households.merge(sample, on=['t', 'i'], how='left', suffixes=('', '_sample'))
    same_cluster = bool((joined['v'] == joined['v_sample']).all())
    assert same_cluster


@pytest.mark.requires_s3
def test_an_unknown_amount_keeps_its_window(served):
    unknown = served()[served()['Expenditure'].isna()]
    by_wave = unknown.groupby(level='t').size().to_dict()
    assert by_wave == {'2011-12': 1368, '2013-14': 148, '2021-22': 3}
    window_present = bool(served()['RecallWindow'].notna().all())
    assert window_present


@pytest.mark.requires_s3
def test_feature_keeps_every_row(served):
    feature = _quiet(lambda: ll.Feature('nonfood_expenditures')(['Ethiopia', 'Uganda']))
    part = feature.xs('Ethiopia', level='country')
    counts = [(len(f), int(f['Expenditure'].isna().sum()), int((f['Expenditure'] == 0).sum()),
               int(f['RecallWindow'].isna().sum())) for f in (part, served())]
    assert counts[0] == counts[1] == (265919, 1519, 31, 0)


@pytest.mark.requires_s3
def test_the_guides_example_tells_a_no_from_an_unknown(monkeypatch, served):
    """The guide's code against the released files: a No is 0, a blank answer NA."""
    text = (Path(__file__).resolve().parents[1] / 'docs/guide/nonfood-expenditures.md').read_text()
    code, = [b for b in re.findall(r'```python\n(.*?)```', text, re.S) if "'Ethiopia'" in b]
    monkeypatch.setattr(ll.country.Country, 'nonfood_expenditures', lambda self: served(),
                        raising=False)
    names = {}
    _quiet(lambda: exec(code, names))
    got = names['kerosene']
    for wave in FILES:
        raw = _released(wave, 'MonthItem')
        raw = raw[raw['code'] == 9]
        raw.loc[raw['screen'] == 2, 'amount'] = 0.0
        mine = got.xs(wave, level='t')
        want = raw.set_index('i')['amount'].reindex(mine.index)
        unknown = (int(want.isna().sum()), int(mine.isna().sum()))
        assert unknown[0] == unknown[1]
        same = bool((want.fillna(-1) == mine.astype('float64').fillna(-1)).all())
        assert same

"""Nigeria nonfood_expenditures: unanswered items are rows, as in Ethiopia (GH #2346).

Synthetic: the rule on made-up lines, beside Ethiopia's own.  Data-gated: the served
table against a recount of the released files that uses none of the module's code.
"""
import json
import re
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library._formatting_leaf import _namespace
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

NIGERIA = countries_root() / 'Nigeria'
ROOT = Path(__file__).resolve().parents[1]

#: round -> rows by (Answer, amount), counted on the released files.
COUNTS = {
    '2010Q3': {('yes', 'above 0'): 56412, ('yes', '0'): 22, ('yes', 'NA'): 97},
    '2011Q1': {('yes', 'above 0'): 52614, ('yes', '0'): 34, ('yes', 'NA'): 91,
               ('no', 'above 0'): 2},
    '2012Q3': {('yes', 'above 0'): 51986, ('yes', '0'): 12, ('yes', 'NA'): 27,
               ('no', 'above 0'): 34, ('blank', 'NA'): 8015},
    '2013Q1': {('yes', 'above 0'): 54191, ('yes', '0'): 10, ('yes', 'NA'): 74,
               ('no', 'above 0'): 1, ('blank', 'NA'): 2747},
    '2015Q3': {('yes', 'above 0'): 60763, ('blank', 'NA'): 2},
    '2016Q1': {('yes', 'above 0'): 53526, ('blank', 'NA'): 15, ('undocumented', 'NA'): 1},
    '2018Q3': {('yes', 'above 0'): 69412, ('yes', 'NA'): 15, ('blank', 'NA'): 21},
    '2019Q1': {('yes', 'above 0'): 65989, ('blank', 'NA'): 279},
    '2023Q3': {('yes', 'above 0'): 66482},
    '2024Q1': {('yes', 'above 0'): 67822},
}
#: Households of the roster with no row: (No to every item, not in the released files).
#: The 2010-11 files list only what was reported, so their first number is 0 by construction.
NO_ROW = {'2010Q3': (0, 32), '2011Q1': (0, 105), '2012Q3': (21, 49), '2013Q1': (29, 0),
          '2015Q3': (12, 20), '2016Q1': (18, 0), '2018Q3': (0, 4), '2019Q1': (0, 1),
          '2023Q3': (26, 0), '2024Q1': (9, 1)}


@pytest.fixture(scope='module')
def leaf():
    path = NIGERIA / '_' / 'nigeria_nonfood.py'
    return _namespace(path, path.read_bytes())


LABELS = {'r': {'1': 'Matches', '2': 'Soap', '3': 'Candles', '4': 'Water', '5': 'Rent',
                '6': 'Fuel', '7': 'Fees', '8': ''}}
WINDOWS = {'r': {'s8q4': '30 days'}}


def _lines(*rows):
    return pd.DataFrame([{'hhid': 1, 'item_cd': code, 's8q3': screen, 's8q4': amount}
                         for code, screen, amount in rows])


def _serve(leaf, lines, labels=LABELS, windows=WINDOWS):
    return leaf['nonfood_rows']([('r', lines)], windows, labels)


CASES = [(1, 1, 3.0), (2, 1, 0.0), (3, 1, None), (4, None, None), (5, 2, 80.0), (6, 2, 0.0),
         (7, 2, None)]


def _plain(out):
    out = out.reset_index()
    return {j: (None if pd.isna(e) else e, a)
            for j, e, a in zip(out['j'], out['Expenditure'], out['Answer'])}


def test_what_is_a_row(leaf):
    out = _serve(leaf, _lines(*CASES))
    # No row: the plain No, and the No with a recorded 0.
    assert _plain(out) == {'Matches': (3.0, 'yes'), 'Soap': (0.0, 'yes'), 'Candles': (None, 'yes'),
                           'Water': (None, 'blank'), 'Rent': (80.0, 'no')}
    assert list(out.columns) == ['Expenditure', 'RecallWindow', 'Answer']
    assert set(out['RecallWindow']) == {'30 days'}


def test_ethiopias_rule_gives_the_same_rows(leaf):
    """One name means one thing: the same answers, through Ethiopia's hook."""
    path = countries_root() / 'Ethiopia/_/ethiopia_nonfood.py'
    ethiopia = _namespace(path, path.read_bytes())
    items = list(ethiopia['ITEMS']['2013-14']['MonthItem'])
    lines = pd.DataFrame({'i': 'h', 'MonthItem': items, 'Screen': 2.0, 'Expenditure': None})
    lines['Screen'] = 'No'
    lines = lines.astype({'Screen': object, 'Expenditure': object})
    for n, (_, screen, amount) in enumerate(CASES):
        lines.loc[n, 'Screen'] = {1: 'Yes', 2: 'No'}.get(screen)
        lines.loc[n, 'Expenditure'] = amount
    theirs = ethiopia['_one_list'](lines, '2013-14', 'MonthItem')
    theirs = [(None if pd.isna(e) else e, a)
              for e, a in zip(theirs['Expenditure'], theirs['Answer'])]
    assert theirs == list(_plain(_serve(leaf, _lines(*CASES))).values())


def test_the_undocumented_code_is_known_in_one_list_only(leaf):
    labels, windows = {'2016Q1': LABELS['r']}, {'2016Q1': {'s11bq4': '30 days'}}
    lines = _lines((1, 1, 2.0), (2, 0, None)).rename(columns={'s8q3': 's11bq3', 's8q4': 's11bq4'})
    out = leaf['nonfood_rows']([('2016Q1', lines)], windows, labels)
    assert _plain(out) == {'Matches': (2.0, 'yes'), 'Soap': (None, 'undocumented')}
    with pytest.raises(leaf['NigeriaNonfoodError'], match='unknown answers'):
        _serve(leaf, _lines((1, 0, None)))


@pytest.mark.parametrize('rows, message', [
    ([(1, 3, 1.0)], 'unknown answers'),
    ([(1, 1, -1.0)], 'negative or infinite'),
    ([(1, 1, float('inf'))], 'negative or infinite'),
    ([(9, 1, 1.0)], 'item code'),
    ([(8, 1, 1.0)], 'item code'),       # a code the round did not ask: blank label
    ([(None, 1, 1.0)], 'item code'),
    ([(1, 1, 1.0), (1, 1, None)], 'duplicate'),
    ([(1, 2, None)], 'no rows'),
])
def test_a_release_of_another_shape_is_refused(leaf, rows, message):
    with pytest.raises(leaf['NigeriaNonfoodError'], match=message):
        _serve(leaf, _lines(*rows))


def test_the_first_four_waves_name_a_code_one_way():
    """Their forms share one code list; 2010Q3 called item 316 `Vitamins`, the others `Vitamin`."""
    labels = pd.DataFrame(json.loads((NIGERIA / '_/nonfood_items.json').read_text()))
    names = labels[[t for t in FILES if t < '2019Q2']].replace('', None)
    assert names.nunique(axis=1).max() == 1 and names.loc['316'].eq('Vitamin').all()


def test_wave_5_keeps_62_of_the_earlier_names():
    """A Wave 5 item merged into an earlier one, or split from it, changes this number."""
    labels = json.loads((NIGERIA / '_/nonfood_items.json').read_text())
    earlier = {v for t in FILES if t < '2019Q2' for v in labels[t].values() if v}
    for t in ('2023Q3', '2024Q1'):
        names = [v for v in labels[t].values() if v]
        assert (len(names), len(set(names)), len(earlier & set(names))) == (116, 116, 62)


def test_one_label_in_two_lists_is_refused(leaf):
    other = _lines((2, 1, 1.0)).rename(columns={'s8q3': 's8q5', 's8q4': 's8q6'}).assign(hhid=2)
    with pytest.raises(leaf['NigeriaNonfoodError'], match='two lists'):
        leaf['nonfood_rows']([('r', _lines((2, 1, 1.0))), ('r', other)],
                             {'r': {'s8q4': '30 days', 's8q6': '6 months'}}, LABELS)


# ---- the released files ------------------------------------------------------

W5 = 'Post {} Wave 5/Household/sect{}{}_{}w5.dta'
FILES = {
    '2010Q3': ('2010-11', [f'sect8{n}_plantingw1.csv' for n in range(1, 6)]),
    '2011Q1': ('2010-11', [f'sect11{s}_harvestw1.csv' for s in 'abcde']),
    '2012Q3': ('2012-13', [f'sect8{s}_plantingw2.csv' for s in 'abcde']),
    '2013Q1': ('2012-13', [f'sect11{s}_harvestw2.csv' for s in 'abcde']),
    '2015Q3': ('2015-16', [f'sect8{s}_plantingw3.csv' for s in 'abc']),
    '2016Q1': ('2015-16', [f'sect11{s}_harvestw3.csv' for s in 'abcde']),
    '2018Q3': ('2018-19', [f'sect8{s}_plantingw4.csv' for s in 'abc']),
    '2019Q1': ('2018-19', [f'sect11{s}_harvestw4.csv' for s in 'abcd']),
    '2023Q3': ('2023-24', [W5.format('Planting', 7, s, 'planting') for s in 'abc']),
    '2024Q1': ('2023-24', [W5.format('Harvest', 6, s, 'harvest') for s in 'abc']),
}


class _Tables:
    """The served rows and the roster's households."""

    def __init__(self):
        try:
            c = ll.Country('Nigeria')
            self.frame = c.nonfood_expenditures()
            self.roster = c.household_roster().reset_index()[['t', 'i']].drop_duplicates()
        except FileNotFoundError as exc:                    # pragma: no cover
            pytest.skip(f'no Nigeria microdata: {type(exc).__name__}')
        self.rows = self.frame.reset_index()

    def __repr__(self):
        return '<served nonfood_expenditures>'


@pytest.fixture(scope='module')
def served():
    return _Tables()


def _released(t):
    """Every line of the round: household, item code, answer (1, 2, other) and amount."""
    wave, names = FILES[t]
    parts = []
    for name in names:
        lines = get_dataframe(str(NIGERIA / wave / 'Data' / name))
        # The Yes/No, then the amount.  2024Q1 puts the respondent, s6q0, before them.
        first = list(lines.columns).index('item_cd') + 1
        questions = [c for c in lines.columns[first:] if re.fullmatch(r's\d+[a-e]?q[1-9]\d*', c)][:2]
        parts.append(pd.DataFrame({
            'i': lines['hhid'].astype(int).astype(str),
            'code': lines['item_cd'].astype(str).str.extract(r'^(\d+)')[0],
            'answer': lines[questions[0]].astype(object).replace({'1. YES': 1, '2. NO': 2}),
            'amount': lines[questions[1]].astype(float)}))
    return pd.concat(parts, ignore_index=True)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', sorted(COUNTS))
def test_every_row_against_the_released_files(served, t):
    raw = _released(t)
    kept = raw[(raw['answer'] != 2) | (raw['amount'] > 0)]
    answer = kept['answer'].map({1: 'yes', 2: 'no'}).where(kept['answer'].notna(), 'blank')
    answer = answer.fillna('undocumented')
    kind = pd.Series('above 0', index=kept.index).mask(kept['amount'] == 0, '0')
    kind = kind.mask(kept['amount'].isna(), 'NA')
    counts = kept.groupby([answer.rename('Answer'), kind.rename('amount')]).size().to_dict()
    assert counts == COUNTS[t]

    labels = json.loads((NIGERIA / '_/nonfood_items.json').read_text())[t]
    want = {(i, labels[code]): (a, x) for i, code, a, x in
            zip(kept['i'], kept['code'], answer, kept['amount'].fillna(-1))}
    mine = served.rows[served.rows['t'] == t]
    got = {(i, j): (a, x) for i, j, a, x in
           zip(mine['i'], mine['j'], mine['Answer'], mine['Expenditure'].astype(float).fillna(-1))}
    assert len(want) == len(kept) and len(got) == len(mine)
    same = got == want
    assert same

    roster = set(served.roster.loc[served.roster['t'] == t, 'i']) - set(mine['i'])
    in_files = len(roster & set(raw['i']))
    assert (in_files, len(roster) - in_files) == NO_ROW[t]


@pytest.mark.requires_s3
def test_the_two_visits_of_wave_5_asked_for_together(served):
    both = ['2023Q3', '2024Q1']
    got = ll.Country('Nigeria').nonfood_expenditures(waves=both)
    want = served.frame[served.frame.index.get_level_values('t').isin(both)]
    pd.testing.assert_frame_equal(got.sort_index(), want.sort_index(), check_dtype=False)
    assert got.groupby(level='t', observed=True).size().to_dict() == {'2023Q3': 66482, '2024Q1': 67822}


#: Our name -> the released words, for the three names a plain comparison cannot place.
REWORDED = {'Landline cards': 'Landline charges', 'Polyester cloth': 'Polyester material',
            'Health care (excl. pharmaceutical products)': 'Health expenditures'}


def _likeness(name, released):
    """Share of words in common, by their first four letters and without examples or exclusions."""
    a, b = ({w[:4] for w in re.findall('[a-z]+', re.split(' [(]|, including| EXCLUDE', s)[0].lower())}
            for s in (REWORDED.get(name, name), released))
    return len(a & b) / len(a | b)


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', ['2023Q3', '2024Q1'])
def test_wave_5_names_are_those_of_the_released_codes(t):
    """Each name is closest to the released label of its own code, so two swapped names fail."""
    names = {c: n for c, n in json.loads((NIGERIA / '_/nonfood_items.json').read_text())[t].items() if n}
    wave, files = FILES[t]
    released = {}
    for name in files:
        lines = get_dataframe(str(NIGERIA / wave / 'Data' / name))
        released.update(x.split('. ', 1) for x in lines['item_cd'].astype(str).unique())
    assert set(names) == set(released) and len(names) == 116
    wrong = {}
    for code, name in names.items():
        own = _likeness(name, released[code])
        rivals = [r for c, r in released.items() if c != code and _likeness(name, r) >= own]
        if rivals:
            wrong[code, name] = (released[code], rivals)
    assert not wrong


@pytest.mark.requires_s3
def test_every_row_has_its_window_answer_and_cluster(served):
    missing = {c: int(served.rows[c].isna().sum()) for c in ('RecallWindow', 'Answer', 'v')}
    assert missing == {'RecallWindow': 0, 'Answer': 0, 'v': 0}


@pytest.mark.requires_s3
def test_the_guides_example(served, monkeypatch):
    """A No is 0, an unanswered item NA."""
    text = (ROOT / 'docs/guide/nonfood-expenditures.md').read_text(encoding='utf-8')
    code, = [b for b in re.findall(r'```python\n(.*?)```', text, re.S) if "'Nigeria'" in b]
    monkeypatch.setattr(ll.country.Country, 'nonfood_expenditures', lambda self: served.frame,
                        raising=False)
    names = {}
    exec(code, names)
    got = names['kerosene']
    for t, code in (('2012Q3', '301'), ('2024Q1', '201')):
        raw = _released(t)
        raw = raw[raw['code'] == code].set_index('i')
        want = raw['amount'].mask(raw['answer'] == 2, 0.0)
        mine = got.xs(t, level='t').astype(float)
        same = want.reindex(mine.index).fillna(-1).eq(mine.fillna(-1)).all()
        assert same
        assert int(mine.isna().sum()) == int(want.reindex(mine.index).isna().sum())

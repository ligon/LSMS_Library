"""Nigeria nonfood_expenditures carries its recall window (GH #2326).

The windows are transcribed here from the questionnaires, by round and item-code
block, independently of the wave scripts.  Sources and pages: Nigeria's
CONTENTS.org, "Recall windows, by round and submodule".  Where another
document conflicts, the questionnaire's window is the maintainer's ruling of
2026-12-23.
"""
import json

import pandas as pd
import pytest

from lsms_library.paths import countries_root

TABLE = 'nonfood_expenditures'
D7, D30, M6, M12 = '7 days', '30 days', '6 months', '12 months'

#: round -> {(first code, last code): window}; a block not listed was not asked.
INSTRUMENT = {
    '2010Q3': {(101, 105): D7, (301, 330): D30, (401, 441): M6, (501, 519): M12},
    '2011Q1': {(101, 105): D7, (301, 330): D30, (401, 441): M6, (501, 519): M12},
    '2012Q3': {(101, 105): D7, (301, 330): D30, (401, 441): M6, (501, 519): M12},
    '2013Q1': {(101, 105): D7, (301, 330): D30, (401, 441): M6, (501, 519): M12},
    '2015Q3': {(101, 105): D7, (301, 330): D30, (401, 441): M6},
    '2016Q1': {(101, 105): D7, (301, 330): D30, (401, 441): M6, (501, 519): M12},
    '2018Q3': {(101, 105): D7, (301, 330): D30, (401, 441): M6},
    '2019Q1': {(101, 105): D7, (301, 330): D30, (401, 441): M6, (501, 517): M12},
    # GH #2346: another list, under other codes, with no 6-month block.  Laundry (327)
    # is printed in the 30-day block.
    '2023Q3': {(101, 105): D7, (201, 249): D30, (327, 327): D30, (301, 326): M12, (328, 365): M12},
    '2024Q1': {(101, 105): D7, (201, 249): D30, (327, 327): D30, (301, 326): M12, (328, 365): M12},
}

#: The blocks settled by ruling: rows and naira, counted from the raw files.
RULED = {('2013Q1', 401, 430, M6): (24_055, 63_441_686),
         ('2013Q1', 501, 517, M12): (1_353, 42_769_950),
         ('2018Q3', 401, 441, M6): (35_942, 148_390_420)}


def _labels():
    path = countries_root() / 'Nigeria/_/nonfood_items.json'
    return json.loads(path.read_text(encoding='utf-8'))


def _expected_items():
    """(t, j) -> window, for every item the round asked."""
    out = {}
    for t, blocks in INSTRUMENT.items():
        for code, label in _labels()[t].items():
            for (lo, hi), window in blocks.items():
                if label and lo <= int(code) <= hi:
                    out[t, label] = window
    return out


@pytest.mark.parametrize('t', sorted(INSTRUMENT))
def test_a_label_names_one_item_code(t):
    """What lets (t, j) identify the submodule without another column."""
    labels = [label for label in _labels()[t].values() if label]
    assert len(labels) == len(set(labels))


class _Served:
    """What the tests read of a served table: names, counts and the rows and
    amount of each (t, j, RecallWindow)."""

    def __init__(self, load, country=None):
        frame = load()
        if country is not None:
            levels = list(frame.index.names)
            assert 'country' in levels
            held = set(frame.index.get_level_values('country'))
            assert country in held
            frame = frame.xs(country, level='country')
        self.columns = list(frame.columns)
        self.levels = list(frame.index.names)
        missing = {'t', 'i', 'j'} - set(self.levels) | (
            {'Expenditure', 'RecallWindow'} - set(self.columns))
        assert not missing
        self.repeated = int(frame.index.duplicated().sum())
        self.unknown = int(frame['RecallWindow'].isna().sum())
        rows = frame.reset_index()
        # Amounts above 0.  Items left blank are rows too (test_gh2346_nigeria_nonfood_answers).
        paid = rows[(rows['Expenditure'] > 0).fillna(False)]
        self.items = paid.groupby(
            ['t', 'j', 'RecallWindow'], dropna=False)['Expenditure'].agg(['size', 'sum'])
        self.keys = rows[['t', 'j', 'RecallWindow']].drop_duplicates(ignore_index=True)

    def __repr__(self):
        return '<served nonfood_expenditures>'


def _check(got, unknown, rounds):
    """Compare the served (t, j, RecallWindow) with the instrument, by round and item."""
    assert not got.duplicated(['t', 'j']).any(), 'an item has two windows in one round'
    expected = _expected_items()
    wrong = {}
    for t, j, window in got.astype(object).itertuples(index=False):
        window = None if pd.isna(window) else window
        if (t, j) not in expected or expected[t, j] != window:
            wrong[t, j] = window
    assert not wrong, f'{len(wrong)} items: {sorted(wrong)[:5]}'
    assert set(got['t']) == set(rounds)
    assert unknown == 0


@pytest.fixture(scope='module')
def nigeria():
    import lsms_library as ll
    try:
        return _Served(ll.Country('Nigeria').nonfood_expenditures)
    except FileNotFoundError as exc:                        # pragma: no cover
        pytest.skip(f'no Nigeria microdata: {type(exc).__name__}')


@pytest.mark.requires_s3
def test_country_serves_the_instruments_window(nigeria):
    assert nigeria.columns == ['Expenditure', 'RecallWindow', 'Answer']
    assert nigeria.repeated == 0
    _check(nigeria.keys, nigeria.unknown, sorted(INSTRUMENT))


@pytest.mark.requires_s3
def test_ruled_blocks_serve_the_questionnaires_window(nigeria):
    """Every row of the ruled blocks, with its amount, under the ruled window."""
    labels, items, got = _labels(), nigeria.items.reset_index(), {}
    for t, lo, hi, window in RULED:
        block = {v for code, v in labels[t].items() if v and lo <= int(code) <= hi}
        rows = items[(items['t'] == t) & items['j'].isin(block)
                     & (items['RecallWindow'] == window).fillna(False)]
        got[t, lo, hi, window] = (int(rows['size'].sum()), round(float(rows['sum'].sum())))
    assert got == RULED


@pytest.mark.requires_s3
def test_feature_keeps_the_window(nigeria):
    """Through Feature, beside a country with its own windows."""
    import lsms_library as ll

    frame = ll.Feature(TABLE)(['Nigeria', 'Togo'])
    ours, togo = (_Served(lambda: frame, country) for country in ('Nigeria', 'Togo'))
    _check(ours.keys, ours.unknown, sorted(INSTRUMENT))

    def counts(served):
        return served.items['size'].groupby(['t', 'RecallWindow']).sum().to_dict()

    assert counts(ours) == counts(nigeria)
    assert {D7, D30, M6, M12} <= {w for _, w in counts(togo)}


# --- Wave 5 (GH #2346) -----------------------------------------------------

W5 = {'2023Q3': [f'Post Planting Wave 5/Household/sect7{s}_plantingw5.dta' for s in 'abc'],
      '2024Q1': [f'Post Harvest Wave 5/Household/sect6{s}_harvestw5.dta' for s in 'abc']}


def test_w5_shares_a_label_only_with_the_same_item():
    """Items whose meaning changed with the W5 list have a name of their own."""
    labels = _labels()
    old = {v for t, items in labels.items() if t not in W5 for v in items.values() if v}
    for t in W5:
        assert len(labels[t]) == 116
        new = set(labels[t].values())
        assert len(new & old) == 62
        # Men's, women's, boys' and girls' clothes and shoes are asked together; health
        # spending leaves out medicines; the clothing-material residual is narrower; and
        # umbrella and raincoat are two items.
        assert not new & {'Health care', 'Other clothing materials', 'Rain gear', "Men's dress",
                          "Men's shoes", 'Sport & hobby equipment', 'House rent'}


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', sorted(W5))
def test_w5_serves_every_released_amount(t):
    """Every positive amount of the released files, once, and nothing else."""
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe

    window = dict(zip('abc', (D7, D30, M12)))
    raw, answers = {}, 0
    try:
        for s, fn in zip('abc', W5[t]):
            df = get_dataframe(str(countries_root() / 'Nigeria/2023-24/Data' / fn))
            amount, = [c for c in df if c in ('s7q2', 's7q4', 's7q6', 's6q2', 's6q4', 's6q6')]
            yes = df[f'{amount[:-1]}{int(amount[-1]) - 1}'].astype(str).eq('1. YES')
            # No blank, zero, or "don't know": an amount exactly where the answer is Yes.
            assert (yes == (df[amount] > 0)).all() and df[amount].notna().equals(yes)
            answers += len(df)
            for i, item, x in df.loc[yes, ['hhid', 'item_cd', amount]].itertuples(index=False):
                raw[str(i), _labels()[t][str(item).split('. ')[0]], window[s]] = float(x)
        c = ll.Country('Nigeria')
        served = c.nonfood_expenditures(waves=[t])
        households = set(c.sample(waves=[t]).index.get_level_values('i'))
    except FileNotFoundError as exc:                        # pragma: no cover
        pytest.skip(f'no Nigeria microdata: {type(exc).__name__}')
    flat = served.reset_index()
    got = {(i, j, w): float(x) for i, j, w, x in
           flat[['i', 'j', 'RecallWindow', 'Expenditure']].itertuples(index=False)}
    assert set(flat['t']) == {t} and len(got) == len(flat)
    assert set(flat['Answer']) == {'yes'}
    assert got.keys() == raw.keys() and got == raw
    assert (len(raw), answers) == {'2023Q3': (66_482, 553_436), '2024Q1': (67_822, 546_940)}[t]
    assert set(flat['i']) <= households
    assert flat['v'].notna().all()

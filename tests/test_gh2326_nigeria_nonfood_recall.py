"""Nigeria nonfood_expenditures carries its recall window (GH #2326).

The windows are transcribed here from the questionnaires, by round and item-code
block, independently of the wave scripts.  Sources and pages: Nigeria's
CONTENTS.org, "Recall windows, by round and submodule".  Where another
document conflicts, the questionnaire's window is the maintainer's ruling of
2026-12-23.  No failure message prints a household id.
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


def _check(frame, waves):
    """Compare a served frame with the instrument, by round and item."""
    got = frame.reset_index()[['t', 'j', 'RecallWindow']].drop_duplicates()
    assert not got.duplicated(['t', 'j']).any(), 'an item has two windows in one round'
    expected = _expected_items()
    wrong = {}
    for t, j, window in got.astype(object).itertuples(index=False):
        window = None if pd.isna(window) else window
        if (t, j) not in expected or expected[t, j] != window:
            wrong[t, j] = window
    assert not wrong, f'{len(wrong)} items: {sorted(wrong)[:5]}'
    assert set(got['t']) == set(waves)
    unknown = int(frame['RecallWindow'].isna().sum())
    assert unknown == 0


@pytest.fixture(scope='module')
def nigeria():
    import lsms_library as ll
    try:
        return ll.Country('Nigeria').nonfood_expenditures()
    except FileNotFoundError as exc:                        # pragma: no cover
        pytest.skip(f'no Nigeria microdata: {type(exc).__name__}')


@pytest.mark.requires_s3
def test_country_serves_the_instruments_window(nigeria):
    assert list(nigeria.columns) == ['Expenditure', 'RecallWindow']
    # Counts, not frames: pytest prints the operands of a failed assert.
    repeated = int(nigeria.index.duplicated().sum())
    assert repeated == 0
    _check(nigeria, sorted(INSTRUMENT))


@pytest.mark.requires_s3
def test_ruled_blocks_serve_the_questionnaires_window(nigeria):
    """Every row of the ruled blocks, with its amount, under the ruled window."""
    labels, items = _labels(), nigeria.index.get_level_values('j')
    rounds, got = nigeria.index.get_level_values('t'), {}
    for t, lo, hi, window in RULED:
        block = {v for code, v in labels[t].items() if v and lo <= int(code) <= hi}
        rows = nigeria[(rounds == t) & items.isin(block)
                       & (nigeria['RecallWindow'] == window).fillna(False)]
        got[t, lo, hi, window] = (len(rows), round(float(rows['Expenditure'].sum())))
    assert got == RULED


@pytest.mark.requires_s3
def test_feature_keeps_the_window(nigeria):
    """Through Feature, beside a country with its own windows."""
    import lsms_library as ll

    def counts(frame):
        windows = frame['RecallWindow'].astype(object)
        return windows.groupby([frame.index.get_level_values('t'), windows]).size().to_dict()

    frame = ll.Feature(TABLE)(['Nigeria', 'Togo'])
    ours = frame.xs('Nigeria', level='country')
    _check(ours, sorted(INSTRUMENT))
    assert counts(ours) == counts(nigeria)
    togo = frame.xs('Togo', level='country')['RecallWindow']
    assert {D7, D30, M6, M12} <= set(togo.dropna())

"""Malawi: a "No" recorded under a sibling code of the same crop answers the crop (GH #2847).

Ruling of 2027-01-01. Module I / Q asks "did you sell any?" per household and crop
CODE; one served label covers several codes (maize 1 to 4, groundnut 11 to 16) and
Modules G and I are keyed independently. A household that harvested maize under code
2 and answered No for maize under code 1, which it has no harvest row for, sold no
maize: the row is served as any other No and carries a registered key. The tree
module's OTHER line is NOT read as the answer for the trees Module Q cannot name.
"""
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.transformations import gross_crop_revenue
from tests.test_gh1457_malawi_farm_level_sales import BAG, KG, _harvest, malawi  # noqa: F401
from tests.test_gh2775_malawi_no_sale_all_rows import _block

KEY = 'Malawi::crop_production::no-sale-sibling-code'
N = None
#: code: the crop table's label
MAIZE, GROUNDNUT = 'Maize', 'Groundnut'


def _build(mw, harvest, lines, trees=(), tree_lines=()):
    blocks = [_harvest([(i, plot, label, code, KG, 'shelled', 10.) for i, plot, label, code in harvest])]
    if trees:
        blocks.append(_harvest([(i, plot, label, code, KG, 'shelled', 10.)
                                for i, plot, label, code in trees]).assign(
            perennial=pd.array([True] * len(trees), dtype='boolean'),
            production_obs=lambda d: 'reported:P:' + (d._crop_code - 1000).astype(str)))
    pieces = [_block(mw, list(lines))] if lines else []
    if tree_lines:
        pieces.append(_block(mw, list(tree_lines), perennial=True))
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return mw.assemble_crop_production('2010-11', blocks, pieces).reset_index()


def _took(rows):
    return set(rows.loc[rows['Derivation'].astype('string').str.contains(KEY, regex=False).fillna(False),
                        'production_obs'])


def test_the_sibling_codes_are_declared_and_a_new_label_collapse_is_not_one(malawi):
    """Siblings are varieties of ONE crop asked under separate codes, declared per wave
    with their evidence. A crop label that covers several codes is not a sibling group
    unless declared: every such label of the crop table is in exactly one of the two
    lists, so a new collapse fails here instead of silently answering a crop."""
    table = malawi._malawi_code_map('harmonize_crop')
    assert table[48] == table[1018] == 'Other' and malawi._CATCH_ALL_SALE_CODES == (48, 1018)
    declared = malawi._SIBLING_SALE_CODES
    assert sorted(declared) == ['2010-11', '2013-14', '2016-17', '2019-20', '2024-25']
    for groups in declared.values():
        assert groups == {'Maize': (1, 2, 3, 4), 'Groundnut': tuple(range(11, 17)),
                          'Rice': tuple(range(17, 27))}
        for name, codes in groups.items():      # the table agrees, code for code
            assert {table[c] for c in codes} == {name}
            assert sorted(c for c, v in table.items() if v == name) == list(codes)
    codes_of = {}
    for code, name in table.items():
        codes_of.setdefault(name, set()).add(code)
    many = {name for name, codes in codes_of.items() if isinstance(name, str) and len(codes) > 1}
    siblings = set(declared['2010-11'])
    assert not siblings & set(malawi._NOT_SIBLING_SALE_LABELS)
    assert many == siblings | set(malawi._NOT_SIBLING_SALE_LABELS)


def test_a_wave_or_label_not_declared_has_no_siblings(malawi, monkeypatch):
    harvest, lines = [('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N)]
    assert _took(_build(malawi, harvest, lines)) == {'reported:G:2'}
    monkeypatch.setattr(malawi, '_SIBLING_SALE_CODES', {'2010-11': {GROUNDNUT: tuple(range(11, 17))}})
    assert _took(_build(malawi, harvest, lines)) == set()
    monkeypatch.setattr(malawi, '_SIBLING_SALE_CODES', {'2013-14': {MAIZE: (1, 2, 3, 4)}})
    assert _took(_build(malawi, harvest, lines)) == set()


def test_a_no_under_a_different_fruit_of_one_label_is_not_a_sibling(malawi):
    """Citrus covers orange (tree code 5), lemon (10) and tangerine (11): different
    fruits. A No for oranges does not answer the tangerines (2024-25, 2 households)."""
    rows = _build(malawi, [('h', 'R1', MAIZE, 2)], [], trees=[('h', 'T1', 'Citrus', 1011)],
                  tree_lines=[('h', 5, 2, N, N, N)])
    assert _took(rows) == set()
    assert rows.loc[rows.crop.eq('Citrus'), ['Quantity_sold', 'Value_sold', 'Sale_response']].isna().all(axis=None)
    # Tobacco types (5 to 10) are not declared either.
    rows = _build(malawi, [('h', 'R1', 'Tobacco', 5)], [('h', 6, 2, N, N, N)])
    assert _took(rows) == set()


def test_a_no_under_a_sibling_code_answers_the_crop(malawi):
    rows = _build(malawi, [('h', 'R1', MAIZE, 2), ('h', 'R2', MAIZE, 2), ('h', 'R1', GROUNDNUT, 12)],
                  [('h', 1, 2, N, N, N)])
    maize = rows[rows.crop.eq(MAIZE)]
    assert maize.Quantity_sold.tolist() == maize.Value_sold.tolist() == [0, 0]
    assert maize.Sale_gate.tolist() == ['no', 'no'] and maize.Sale_coverage.tolist() == ['blank', 'blank']
    assert maize.Sale_response.tolist() == ['gate-no', 'gate-no']
    assert maize.Derivation.tolist() == [KEY, KEY]
    # Another crop of the household is not answered by it.
    other = rows[rows.crop.eq(GROUNDNUT)]
    assert other[['Quantity_sold', 'Value_sold', 'Sale_response', 'Derivation']].isna().all(axis=None)
    # Its revenue is 0, known: the household is listed.  Without the No it is not listed.
    frame = rows[rows.crop.eq(MAIZE)].set_index(['t', 'i', 'plot_id', 'crop'])
    assert gross_crop_revenue(frame)['Gross_crop_revenue'].tolist() == [0]


@pytest.mark.parametrize('harvest, lines', [
    # the No is for a code the household also harvested: it answers that code only
    ([('h', 'R1', MAIZE, 1), ('h', 'R2', MAIZE, 3)], [('h', 1, 2, N, N, N)]),
    # a second unowned line of the crop says Yes with no amount
    ([('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N), ('h', 4, 1, N, N, N)]),
    # ... or is unanswered
    ([('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N), ('h', 4, N, N, N, N)]),
    # ... or records an amount (that sale goes to a Farm-level row)
    ([('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N), ('h', 4, 1, 1, 3, 40)]),
    # the No is for another crop
    ([('h', 'R1', MAIZE, 2)], [('h', 11, 2, N, N, N)]),
    # ... or another household's
    ([('h', 'R1', MAIZE, 2)], [('g', 1, 2, N, N, N)]),
    # the row's label is not the table's label for its code (a crop text relabel)
    ([('h', 'R1', 'Crop', 2)], [('h', 1, 2, N, N, N)]),
    # the catch-all code neither takes nor gives an answer
    ([('h', 'R1', 'Other', 48)], [('h', 1018, 2, N, N, N)]),
    # the sibling line says No and records an amount
    ([('h', 'R1', MAIZE, 2)], [('h', 1, 2, 1, 3, 40)]),
], ids=['owned-code', 'yes-blank-sibling', 'blank-sibling', 'amount-sibling', 'other-crop',
        'other-household', 'relabelled-row', 'catch-all', 'no-with-amount-sibling'])
def test_the_no_is_not_taken(malawi, harvest, lines):
    rows = _build(malawi, harvest, lines)
    assert _took(rows) == set()
    own = {f'reported:G:{code}' for _, code, gate, *_ in lines if gate == 2}
    held = rows[rows.plot_id.ne('Farm-level') & ~rows.production_obs.isin(own)]
    assert held[['Quantity_sold', 'Value_sold', 'Sale_gate']].isna().all(axis=None)


def test_a_row_whose_own_code_has_a_line_keeps_that_answer(malawi):
    """Maize 2 is unanswered on its own line; the No under maize 1 does not replace it."""
    rows = _build(malawi, [('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N), ('h', 2, N, N, N, N)])
    assert _took(rows) == set()
    assert rows.Sale_response.tolist() == ['blank'] and rows.Value_sold.isna().all()


def test_a_crop_sold_under_its_own_code_takes_no_sibling_no(malawi):
    """Maize 2's own line is a sale with a receipt and no quantity: it sits on a
    Farm-level row and the harvest row stays open. The No under maize 1 is not its answer."""
    rows = _build(malawi, [('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N), ('h', 2, 1, N, N, 40)])
    assert _took(rows) == set()
    plot = rows[rows.plot_id.ne('Farm-level')]
    assert plot[['Quantity_sold', 'Value_sold', 'Sale_gate', 'Sale_response']].isna().all(axis=None)
    assert rows.loc[rows.plot_id.eq('Farm-level'), 'Value_sold'].tolist() == [40]


def _gated(mw, harvest, lines):
    """As 2024-25 builds its rainy rows: the ladder gets the No lines, the gate rules every line."""
    blocks = [_harvest([(i, plot, label, code, KG, 'shelled', 10.) for i, plot, label, code in harvest])]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return mw.assemble_crop_production(
            '2024-25', blocks, [_block(mw, [line for line in lines if line[2] == 2])],
            attach_other_unit_sales=False, gate_pieces=[_block(mw, list(lines))]).reset_index()


@pytest.mark.parametrize('line, response', [
    (('h', 2, N, N, N, N), 'blank'), (('h', 2, 1, N, N, N), 'gate-yes-blank'),
    (('h', 2, 2, N, N, N), 'gate-no'), (('h', 2, 1, 1, 3, 40), N)])
def test_the_gate_lines_mark_a_blank_and_a_yes_where_the_ladder_sees_only_the_no(malawi, line, response):
    """GH #2847 Delta 3 H1 (2024-25: 25 I lines with no gate, 2 with a Yes and no amount)."""
    rows = _gated(malawi, [('h', 'R1', MAIZE, 2), ('h', 'R1', GROUNDNUT, 12)], [line, ('h', 12, 2, N, N, N)])
    got = rows.loc[rows.crop.eq(MAIZE), 'Sale_response']
    assert got.tolist() == [response] if response else got.isna().all()
    assert rows.loc[rows.crop.eq(GROUNDNUT), 'Sale_response'].tolist() == ['gate-no']
    assert _took(rows) == set()
    if response != 'gate-no':
        assert rows.loc[rows.crop.eq(MAIZE), ['Quantity_sold', 'Value_sold']].isna().all(axis=None)


@pytest.mark.parametrize('other, takes', [
    (('h', 4, 2, N, N, N), True), (('h', 4, 1, N, N, N), False), (('h', 4, N, N, N, N), False),
    (('h', 4, 1, 1, 3, 40), False), (('h', 2, 1, 1, 3, 40), False)],
    ids=['no', 'yes-blank', 'blank', 'amount', 'own-code-sold'])
def test_a_sibling_yes_is_visible_where_the_ladder_sees_only_the_no(malawi, other, takes):
    rows = _gated(malawi, [('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N), other])
    assert _took(rows) == ({'reported:G:2'} if takes else set())


def test_trees_are_answered_by_the_tree_module_only(malawi):
    """No tree code is a declared sibling: a No for lemons does not answer the oranges,
    and the tree module's OTHER line never answers a tree it does not name (fuel wood, 2000)."""
    trees = [('h', 'T1', 'Citrus', 1005), ('h', 'T1', 'Fuel Wood Trees', 2000)]
    rows = _build(malawi, [('h', 'R1', MAIZE, 2)], [('h', 1, 2, N, N, N)], trees=trees,
                  tree_lines=[('h', 10, 2, N, N, N), ('h', 18, 2, N, N, N)])
    assert _took(rows) == {'reported:G:2'}
    assert rows.loc[rows.crop.eq('Citrus'), ['Quantity_sold', 'Value_sold', 'Sale_response']].isna().all(axis=None)
    wood = rows[rows.crop.eq('Fuel Wood Trees')]
    assert wood[['Quantity_sold', 'Value_sold', 'Sale_response']].isna().all(axis=None)
    # So the household, at 0 on maize and citrus, is still not listed.
    frame = rows.set_index(['t', 'i', 'plot_id', 'crop'])
    assert gross_crop_revenue(frame).empty


def test_the_key_is_registered(malawi):
    import importlib
    derivations = importlib.import_module('lsms_library.derivations')
    record = derivations.records_for('Malawi', 'crop_production')[KEY]
    assert malawi.NO_SALE_SIBLING_CODE == KEY
    assert record.resolve('function').__name__ == 'derive_no_sale_sibling_code'
    assert record.resolve('inputs').__name__ == 'inputs_no_sale_sibling_code'


# --------------------------------------------------------------------------- served

# rows carrying the key, households.  2024-25 has none: its 2 citrus rows took a No
# recorded for a different fruit, which is not a sibling (Delta 3 H2).
ROWS = {'2010-11': (121, 102), '2013-14': (57, 51), '2016-17': (300, 165), '2019-20': (27, 25)}
LINES = {'2010-11': 108, '2013-14': 51, '2016-17': 175, '2019-20': 25, '2024-25': 0}
#: Households whose receipts sum to 0 and that are listed at 0 only because of the key.
BACK_TO_ZERO = {'2010-11': 57, '2013-14': 13, '2016-17': 82, '2019-20': 11}


@pytest.fixture(scope='module')
def served():
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        country = ll.Country('Malawi')
        return country, country.crop_production()


def _keyed(rows):
    return rows['Derivation'].astype('string').str.contains(KEY, regex=False).fillna(False)


@pytest.mark.requires_s3
def test_served_rows_by_wave(served):
    _, rows = served
    took = rows[_keyed(rows)].reset_index()
    assert {t: (len(w), w.i.nunique()) for t, w in took.groupby('t')} == ROWS
    assert took.Sale_response.eq('gate-no').all()
    assert took.Quantity_sold.eq(0).all() and took.Value_sold.eq(0).all()
    assert took.crop.value_counts().to_dict() == {'Maize': 426, 'Groundnut': 64, 'Rice': 15}
    assert rows.attrs['derivations']['Malawi'][KEY]['rows'] == 505


@pytest.mark.requires_s3
def test_households_listed_at_zero_because_of_the_sibling_no(served):
    """Take the answer away again (the rows as they were served before the ruling) and
    these households are not listed: their receipts sum to 0 beside a harvest with no
    sale record, or they had no receipt at all."""
    _, rows = served
    now = gross_crop_revenue(rows)
    before = rows.copy()
    at = _keyed(rows).to_numpy()
    before.loc[at, ['Quantity_sold', 'Value_sold', 'Sale_response']] = pd.NA
    was = gross_crop_revenue(before)
    back = now.index.difference(was.index)
    assert now.loc[back, 'Gross_crop_revenue'].eq(0).all()
    assert back.get_level_values('t').value_counts().sort_index().to_dict() == BACK_TO_ZERO
    # No household's revenue moves, and none listed before is lost.
    assert was.index.difference(now.index).empty
    pd.testing.assert_series_equal(now.loc[was.index, 'Gross_crop_revenue'], was['Gross_crop_revenue'])


@pytest.mark.requires_s3
def test_the_tree_other_line_is_not_read_and_the_both_household_stays_missing(served):
    """Held until the questionnaire is read: a Q OTHER "No" beside fertiliser or fuel-wood
    trees.  2019-20 panel household 0743-001 holds both kinds of evidence: its groundnut
    is answered by a sibling code, its fuel wood is not, so it is still not listed."""
    country, rows = served
    revenue = gross_crop_revenue(rows)
    for t, i, tree in (('2016-17', 'cs-17-204023320124', 'Fertiliser Trees'),
                       ('2019-20', 'cs-19-205073420207', 'Fuel Wood Trees'),
                       ('2019-20', country.updated_ids['2019-20'].get('0743-001', '0743-001'),
                        'Fuel Wood Trees')):
        mine = rows.xs((t, i), level=('t', 'i')).reset_index()
        assert mine.loc[mine.crop.eq(tree), 'Sale_response'].isna().all()
        assert mine.Value_sold.fillna(0).eq(0).all() and (t, i) not in revenue.index
    both = rows.xs(('2019-20', country.updated_ids['2019-20'].get('0743-001', '0743-001')),
                   level=('t', 'i')).reset_index()
    assert both.loc[_keyed(both), 'crop'].tolist() == ['Groundnut']


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', sorted(LINES))
def test_the_inputs_are_the_no_lines_of_the_keyed_households(served, wave):
    country, rows = served
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        lines = country.derivation_inputs(KEY, wave=wave)
    assert len(lines) == LINES[wave]
    if not LINES[wave]:
        return
    gate = lines['ag_i01'].where(lines['module'].eq('I'), lines['ag_q01'])
    assert gate.eq(2).all()
    amounts = [c for c in ('ag_i02a', 'ag_i03', 'ag_q02a', 'ag_q03') if c in lines]
    assert lines[amounts].isna().all(axis=None)
    took = rows[_keyed(rows)].xs(wave, level='t').reset_index()
    got = lines.reset_index()
    assert set(zip(got.i, got.crop)) == set(zip(took.i, took.crop))

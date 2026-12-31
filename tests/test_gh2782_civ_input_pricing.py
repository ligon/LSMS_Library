"""#2782 on invented receipts through the explicit #2395 rules override."""
import pandas as pd
import pytest

from lsms_library import crop_expenditures as costs
from tests import test_crop_expenditures as fixtures

COUNTRY, WAVE = 'CotedIvoire', '2021-22'
FLAG = 'Input_code_compromised'


def seed(name, flag, *, paid=False, **kw):
    return fixtures.line(name, 10, *([500, 10] if paid else []),
                         input='Seed', crop='Rice', t=WAVE, **{FLAG: flag}, **kw)


def table(rows, **kw):
    return fixtures.table(rows, country=COUNTRY, rounds=(WAVE,), **kw)


def test_flagged_payment_is_retained_but_never_a_third_donor():
    rows = [seed('a', True, paid=True), seed('b', False, paid=True),
            seed('c', False, paid=True), seed('d', False), seed('e', True)]
    assert not costs.supports(COUNTRY)
    with pytest.raises(costs.CropExpendituresError):
        costs.build(fixtures.frame(rows), None, None, COUNTRY)

    receipts = table(rows, view='purchases')
    assert (len(receipts), receipts.Expenditure.sum(), receipts.Quantity_purchased.sum()) == (3, 1500, 30)
    assert fixtures.of(receipts, 'a').pair == 'input_code_compromised'
    fit = receipts[receipts.pair.eq('complete')]
    assert set(fit.index.get_level_values('i')) == {'b', 'c'}

    out = table(rows)
    assert len(out) == 5 and out.Expenditure.sum() == 1500
    assert out.Quantity.sum() == 50 and out.Quantity_purchased.sum() == 30
    assert set(out.dropna(subset=['Price']).index.get_level_values('i')) == {'b', 'c'}
    assert fixtures.of(out, 'a').Expenditure == 500
    assert fixtures.of(out, 'd').Price_note == costs.FEW_OTHERS
    for name in ('a', 'e'):
        row = fixtures.of(out, name)
        assert row.Price_note == costs.CODE_LOST
        assert row[['Price', 'Value', 'Price_source', 'Price_level', 'Price_households']].isna().all()
    record = out.attrs[costs.ATTRS_KEY][COUNTRY]['waves'][WAVE]
    assert record['Expenditure'] == 1500 and record['notes'][costs.CODE_LOST]['rows'] == 2

    rows[0][FLAG] = False
    clean = table(rows)
    assert fixtures.of(clean, 'd').Price_households == 3
    assert fixtures.of(clean, 'd').Price == 50
    assert pd.isna(fixtures.of(clean, 'e').Price)


@pytest.mark.parametrize('value', [pd.NA, None, 'False', 'absent'])
def test_unverified_inputs_keep_both_units_and_exact_sizes_without_fitting(value):
    rows = [seed('a', value, paid=True, bought_u='Sac (50 kg)'), seed('b', value)]
    if isinstance(value, str) and value == 'absent':
        for row in rows:
            del row[FLAG]

    def no_fit(*args):
        pytest.fail('an unverified input reached the fit')

    out = table(rows, price_step=no_fit, size_step=no_fit, units='iu')
    assert len(out) == 3 and out.Price_note.eq(costs.CODE_UNKNOWN).all()
    assert out.Price.isna().all() and out.Value.isna().all()
    assert fixtures.of(out, 'a', u='Kg').Quantity_iu == 10
    receipt = fixtures.of(out, 'a', u='Sac (50 kg)')
    assert (receipt.Expenditure, receipt.Quantity_purchased) == (500, 10)
    lines = table(rows, view='purchases')
    assert lines.pair.tolist() == ['input_code_unverified']
    assert lines.Expenditure.tolist() == [500]


def test_sales_and_a_replacement_price_or_size_do_not_reach_rejected_labels():
    rows = [seed('bad', True, paid=True), seed('open', pd.NA), seed('clean', False)]
    sold = [fixtures.sale(f's{i}', 'Rice', 10, 900, t=WAVE) for i in range(3)]

    def sizes(targets, evidence):
        assert not set(targets.i) & {'bad', 'open'}
        assert not set(evidence.i) & {'bad', 'open'}
        return costs.stated_sizes(targets)

    def prices(targets, evidence):
        assert set(targets.i) == {'clean'} and evidence.empty
        return costs.local_medians(targets, evidence)

    out = table(rows, sales=sold, size_step=sizes, price_step=prices)
    assert fixtures.of(out, 'clean').Price_source == costs.SALES
    assert fixtures.of(out, 'clean').Price == 90
    assert out.Price.notna().sum() == 1 and out.Expenditure.sum() == 500
    assert fixtures.of(out, 'bad').Price_note == costs.CODE_LOST
    assert fixtures.of(out, 'open').Price_note == costs.CODE_UNKNOWN


@pytest.mark.parametrize('step,kind', [(costs.FittedPrices, 'price_step'), (costs.FittedSizes, 'size_step')])
def test_a_fit_trained_on_an_excluded_payment_is_refused(step, kind):
    rows = [seed('bad', True, paid=True), seed('clean', False)]
    for reports in ([], [(COUNTRY, 'bad', 'in_fit')]):
        fit = fixtures.Fit('v', [], reports=reports)
        with pytest.raises(costs.CropExpendituresError, match='unverified input codes'):
            table(rows, **{kind: step([fit], COUNTRY)})


def test_distinct_household_inputs_and_earlier_round_stay_available():
    rows = [seed('a', True, paid=True), fixtures.line('a', 8, 80, 8, t=WAVE, **{FLAG: False}),
            fixtures.line('a', 9, 90, 9, t='2018-19')]
    data = fixtures.frame(rows)
    data[FLAG] = data[FLAG].astype('boolean')
    base = data.copy()
    out = costs.build(data, None, None, COUNTRY, rules=costs.Rules())
    assert len(out) == 3 and out.Expenditure.sum() == 670
    assert fixtures.of(out, 'a', input='Seed').Price_note == costs.CODE_LOST
    assert out.Value.dropna().sort_values().tolist() == [80, 90]
    pd.testing.assert_frame_equal(data, base)

    for view in ('purchases', 'households'):
        for country in costs.countries():
            def direct(frame):
                return costs.build(frame, None, None, country, rules=costs.Rules(), view=view)

            pd.testing.assert_frame_equal(direct(data), direct(data.drop(columns=FLAG)))


def test_conflicting_marker_on_a_single_key_cannot_duplicate_the_receipt():
    rows = [seed('a', True, paid=True), seed('a', False, paid=True)]
    for view in ('purchases', 'households'):
        with pytest.raises(costs.CropExpendituresError, match='Inconsistent input code flags'):
            table(rows, view=view)


def test_fit_excluding_the_affected_buyer_still_prices_the_control():
    rows = [seed('bad', True, paid=True), seed('clean', False)]
    answers = [dict(good='Seed: Rice', u='Kg', market='v1', native_price=70., native_n=4)]
    fit = fixtures.Fit('v', answers, reports=[(COUNTRY, 'bad', 'held_out')])
    out = table(rows, price_step=costs.FittedPrices([fit], COUNTRY))
    assert fixtures.of(out, 'clean').Price == 70
    assert fixtures.of(out, 'clean').Price_source == costs.FITTED
    assert pd.isna(fixtures.of(out, 'bad').Price)
    assert fixtures.of(out, 'bad').Expenditure == 500


def test_payment_only_line_stays_separate_from_its_value():
    rules = costs.Rules(use_from_plots=(WAVE,), payment_for_use=({'t': WAVE, 'input': 'Seed'},))
    rows = [fixtures.line(name, 10, 700, input='Seed', crop='Rice', t=WAVE, plot='p', **{FLAG: flagged})
            for name, flagged in [('bad', True), ('clean', False)]]
    out = table(rows, rules=rules)
    assert out.Expenditure.sum() == 1400
    assert fixtures.of(out, 'clean').Price_source == costs.FOR_USE
    assert fixtures.of(out, 'clean').Value == 700
    assert pd.isna(fixtures.of(out, 'bad').Value)
    assert table(rows, rules=rules, view='purchases').pair.eq('no_quantity').all()

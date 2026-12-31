"""GH #2782: an input label the survey file has lost never supplies or receives a price.

Côte d'Ivoire has no ``crop_expenditures.yml``, so every route here is the explicit ``rules=``
override, on made-up receipts.  The served rows are in ``test_gh2782_civ_served.py``.
"""
from functools import partial

import pandas as pd
import pytest

from lsms_library import crop_expenditures as costs
from lsms_library.country import Country
from tests import test_crop_expenditures as fixtures

COUNTRY, WAVE, BEFORE = 'CotedIvoire', '2021-22', '2018-19'
FLAG = 'Input_code_compromised'


def seed(name, flag, *, paid=False, **kw):
    return fixtures.line(name, 10, *([500, 10] if paid else []),
                         input='Seed', crop='Rice', t=WAVE, **{FLAG: flag}, **kw)


def table(rows, **kw):
    kw = {'country': COUNTRY, 'rounds': (WAVE,), **kw}
    return fixtures.table(rows, **kw)


def test_the_column_is_declared_optional_for_the_library_and_the_country():
    import yaml
    from lsms_library.paths import countries_root
    canonical = yaml.safe_load((countries_root().parent / 'data_info.yml').read_text(encoding='utf-8'))
    own = Country(COUNTRY).resources['Data Scheme']
    for declared in (canonical['Columns'], own):
        entry = declared['plot_inputs'][FLAG]
        assert (entry['type'], entry['optional']) == ('bool', True)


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


@pytest.mark.parametrize('value', [pd.NA, None, 'unclear', 'absent'])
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


# --- a fit made beforehand ---------------------------------------------------

STEPS = [(costs.FittedPrices, 'price_step'), (costs.FittedSizes, 'size_step')]


@pytest.fixture
def fit(monkeypatch):
    """``fit(rows)``: a real Metrology fit on the purchase view of *rows*, as the bench recipe makes it."""
    from bench.research.crop_expenditures.fit import fit_purchases
    from lsms_library import Metrology

    def make(rows, reports=True, **kw):
        view = table(rows, view='purchases', rounds=(BEFORE, WAVE))
        with monkeypatch.context() as m:
            m.setattr(costs, 'rules_for', lambda country: costs.Rules())
            if not reports:
                original = Metrology.from_tables
                m.setattr(Metrology, 'from_tables', staticmethod(
                    lambda manifest, *, prices, conversions, reports: original(
                        manifest, prices=prices, conversions=conversions)))
            return fit_purchases(view, COUNTRY, 'country', **kw)
    return make


def market(flag, t=WAVE, prefix=''):
    """Twelve buyers by the kilogram at 50 and twelve by the Tas at 1,000; the first Tas buyer has *flag*."""
    good = dict(input='Seed', crop='Rice', t=t)
    kg = [fixtures.line(f'{prefix}k{n}', 10, 500, 10, **good, **{FLAG: False}) for n in range(12)]
    tas = [fixtures.line(f'{prefix}t{n}', 1, 9000 if n == 0 else 1000, 1, u='Tas', **good,
                         **{FLAG: flag if n == 0 else False}) for n in range(12)]
    return [*kg, *tas]


def ask(rows, fit, step, kind, wrap=lambda s: s, **kw):
    return table(rows, **{kind: wrap(step([fit], COUNTRY))}, rounds=(BEFORE, WAVE), **kw)


TARGET = seed('target', False, u='Tas')
OTHER_LOST = seed('elsewhere', True)


@pytest.mark.parametrize('step,kind', STEPS)
@pytest.mark.parametrize('reports', [True, False])
@pytest.mark.parametrize('request_rows', [
    [*market(True), TARGET], [TARGET], [TARGET, OTHER_LOST], [*market(True)[:12], TARGET]],
    ids=['whole round', 'target alone', 'another lost household', 'without the lost buyer'])
def test_a_fit_that_used_a_lost_label_is_refused_whatever_rows_are_asked(fit, step, kind, reports, request_rows):
    old = fit(market(False), reports=reports)            # made before the flag was known
    with pytest.raises(costs.CropExpendituresError, match='Input_code_compromised'):
        ask(request_rows, old, step, kind)


@pytest.mark.parametrize('step,kind', STEPS)
@pytest.mark.parametrize('wrap', [lambda s: s.__call__, lambda s: partial(s), lambda s: lambda r, e: s(r, e)],
                         ids=['bound', 'partial', 'lambda'])
def test_wrapping_the_step_does_not_hide_the_fit(fit, step, kind, wrap):
    with pytest.raises(costs.CropExpendituresError, match='Input_code_compromised'):
        ask([*market(True), TARGET], fit(market(False)), step, kind, wrap)


@pytest.mark.parametrize('step,kind', STEPS)
def test_a_fit_without_the_lost_buyer_serves_the_whole_round(fit, step, kind):
    clean = fit(market(True), scopes=None)
    assert 't0' not in clean.measurements(costs.TABLE, role='purchase').index.get_level_values('i')
    out = ask([*market(True), TARGET], clean, step, kind)
    assert fixtures.of(out, 'target').Price == pytest.approx(1000)
    lost = fixtures.of(out, 't0')
    assert (lost.Expenditure, lost.Quantity, lost.Price_note) == (9000, 1, costs.CODE_LOST) and pd.isna(lost.Price)
    # A slice that leaves the training buyers out cannot show that they were sound.
    with pytest.raises(costs.CropExpendituresError, match='whole round'):
        ask([TARGET], clean, step, kind)


@pytest.mark.parametrize('step,kind', STEPS)
@pytest.mark.parametrize('reports', [True, False])
def test_an_earlier_round_keeps_its_own_fit(fit, step, kind, reports):
    good = dict(input='Seed', crop='Rice', t=BEFORE)
    old = market(pd.NA, t=BEFORE, prefix='e')[1:12] + market(False, t=BEFORE, prefix='e')
    earlier = fit(old, reports=reports)
    target = fixtures.line('target', 1, u='Tas', **good)
    alone = ask([*old, target], earlier, step, kind)
    beside = ask([*old, target, OTHER_LOST], earlier, step, kind)
    assert fixtures.of(alone, 'target').Price > 0
    pd.testing.assert_frame_equal(beside[beside.index.get_level_values('t') == BEFORE], alone)


def test_a_size_shared_over_the_rounds_carries_the_refusal_to_the_earlier_one(fit):
    rows = [*market(False, t=BEFORE, prefix='e'), *market(False)]
    target = fixtures.line('target', 1, input='Seed', crop='Rice', t=BEFORE, u='Tas')
    apart, shared = fit(rows), fit(rows, scopes={'Tas': 'country'})
    assert fixtures.of(ask([target], apart, *STEPS[0]), 'target').Price > 0
    with pytest.raises(costs.CropExpendituresError, match='Input_code_compromised'):
        ask([target], shared, *STEPS[0])


# --- slices, names and grain --------------------------------------------------

def donors(*flags):
    return [seed(f'b{n}', flag, paid=True) for n, flag in enumerate(flags)]


def test_a_slice_without_the_round_is_refused():
    whole = fixtures.frame([*donors(True, False, False), seed('d', False)])
    loose = whole.xs(WAVE, level='t')
    blank = whole.reset_index().assign(t=pd.NA).set_index(whole.index.names)
    for data in (loose, blank):
        for view in costs.VIEWS:
            with pytest.raises(costs.CropExpendituresError, match='drop_level=False'):
                costs.build(data, None, None, COUNTRY, rules=costs.Rules(), view=view)
    kept = costs.build(whole.xs(WAVE, level='t', drop_level=False), None, None, COUNTRY, rules=costs.Rules())
    assert pd.isna(fixtures.of(kept, 'd').Price)


@pytest.mark.parametrize('name', ["Côte d'Ivoire", 'Mali'])
def test_a_lost_label_prices_nothing_under_any_country_name(name):
    out = table([*donors(True, False, False), seed('d', False)], country=name)
    assert pd.isna(fixtures.of(out, 'd').Price)
    assert fixtures.of(out, 'b0').Price_note == costs.CODE_LOST and pd.isna(fixtures.of(out, 'b0').Price)


def test_a_feature_frame_must_be_the_country_named():
    data = fixtures.frame(donors(False, False, False))
    pooled = pd.concat({COUNTRY: data, 'Mali': data.drop(columns=FLAG)}, names=['country'])
    for name in (COUNTRY, 'Mali', 'Niger'):
        with pytest.raises(costs.CropExpendituresError, match='one country'):
            costs.build(pooled, None, None, name, rules=costs.Rules())
    one = costs.build(pooled.xs(COUNTRY, level='country', drop_level=False), None, None, COUNTRY, rules=costs.Rules())
    pd.testing.assert_frame_equal(one, costs.build(data, None, None, COUNTRY, rules=costs.Rules()))


def test_the_country_table_keeps_its_uses_without_a_plot_level():
    data = fixtures.frame([*donors(True, False, False, False), seed('d', False), seed('e', pd.NA)])
    farm, native = (costs.build(d, None, None, COUNTRY, rules=costs.Rules()) for d in (data, data.droplevel('plot_id')))
    assert native.Quantity.notna().sum() == 6
    pd.testing.assert_frame_equal(native, farm)


def test_a_lost_quantity_is_no_yardstick_for_the_others():
    """100 times the p90 of 30 uses names the slip; ten lost labels as large would hide it."""
    rows = [*(seed(f'u{n}', False) for n in range(40)), *(seed(f'x{n}', True) for n in range(10))]
    rows[0]['Quantity'] = 50_000
    for row in rows[40:]:
        row['Quantity'] = 50_000
    out = table(rows)
    assert costs.QUANTITY in fixtures.notes(fixtures.of(out, 'u0'))


def test_a_withheld_household_and_a_lost_label_are_separate_exclusions():
    rows = [*donors(True, False, False, False, False), seed('d', False)]
    assert fixtures.of(table(rows), 'd').Price_households == 4
    out = table(rows, held_out=['b1'])
    assert fixtures.of(out, 'd').Price_households == 3
    assert fixtures.of(out, 'b0').Price_note == costs.CODE_LOST and out.Expenditure.sum() == 2500
    assert pd.isna(fixtures.of(table(rows, held_out=['b1', 'b2']), 'd').Price)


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

    # The column says nothing about another country, whose rows never carry a True.
    data[FLAG] = data[FLAG].mask(data[FLAG].fillna(False))
    for view in costs.VIEWS:
        for country in costs.countries():
            def direct(frame):
                return costs.build(frame, None, None, country, rules=costs.Rules(), view=view)

            pd.testing.assert_frame_equal(direct(data), direct(data.drop(columns=FLAG)))


def test_conflicting_marker_on_a_single_key_cannot_duplicate_the_receipt():
    rows = [seed('a', True, paid=True), seed('a', False, paid=True)]
    with pytest.raises(costs.CropExpendituresError, match='Inconsistent input code flags'):
        table(rows)
    receipts = table(rows, view='purchases')              # one line per record, each with its own verdict
    assert sorted(receipts.pair) == ['complete', 'input_code_compromised'] and receipts.Expenditure.sum() == 1000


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

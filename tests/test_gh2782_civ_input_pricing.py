"""GH #2782: an input label the survey file has lost neither supplies nor receives a price in ``build``.

Côte d'Ivoire has no ``crop_expenditures.yml``, so every route here is the explicit ``rules=``
override, on made-up receipts.  The served rows are in ``test_gh2782_civ_served.py``.
"""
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


@pytest.mark.parametrize('value', [pd.NA, None, 'absent'])
def test_a_row_without_a_verdict_is_priced_like_any_other(value):
    rows = [seed('a', value, paid=True), seed('b', value, paid=True), seed('c', value, paid=True), seed('d', value)]
    if isinstance(value, str):
        for row in rows:
            del row[FLAG]
    pd.testing.assert_frame_equal(table(rows), table([{**row, FLAG: False} for row in rows]))


def test_a_lost_purchase_in_another_unit_keeps_its_own_row():
    out = table([seed('a', True, paid=True, bought_u='Sac (50 kg)')], units='iu')
    assert len(out) == 2 and out[['Price', 'Value']].isna().all(axis=None)
    assert fixtures.of(out, 'a', u='Kg').Quantity_iu == 10
    receipt = fixtures.of(out, 'a', u='Sac (50 kg)')
    assert (receipt.Expenditure, receipt.Quantity_purchased) == (500, 10)
    assert fixtures.notes(receipt) == [costs.NOT_USED, costs.CODE_LOST]


def test_sales_and_a_replacement_price_do_not_price_a_lost_label():
    rows = [seed('bad', True, paid=True), seed('clean', False)]
    sold = [fixtures.sale(f's{i}', 'Rice', 10, 900, t=WAVE) for i in range(3)]

    def steps(targets, evidence):
        assert evidence.empty
        return costs.local_medians(targets, evidence).assign(Price=70., Price_source=costs.LOCAL, Price_level='v')

    for kw, price in (({}, 90), ({'price_step': steps}, 70)):
        out = table(rows, sales=sold, **kw)
        assert fixtures.of(out, 'clean').Price == price
        assert out.Price.notna().sum() == 1 and out.Expenditure.sum() == 500
        assert fixtures.of(out, 'bad').Price_note == costs.CODE_LOST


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


def ask(rows, fit, step, kind, name=COUNTRY):
    return table(rows, **{kind: step([fit], name)}, rounds=(BEFORE, WAVE), country=name)


TARGET = seed('target', False, u='Tas')


@pytest.mark.parametrize('step,kind', STEPS)
@pytest.mark.parametrize('reports', [True, False])
def test_a_fit_that_used_a_lost_label_is_refused(fit, step, kind, reports):
    old = fit(market(False), reports=reports)            # made before the flag was known
    with pytest.raises(costs.CropExpendituresError, match=f'{FLAG}: the fit'):
        ask([*market(True), TARGET], old, step, kind)


@pytest.mark.parametrize('step,kind', STEPS)
def test_a_fit_without_the_lost_buyer_serves_the_round_and_a_slice(fit, step, kind):
    clean = fit(market(True), scopes=None)
    assert 't0' not in clean.measurements(costs.TABLE, role='purchase').index.get_level_values('i')
    out = ask([*market(True), TARGET], clean, step, kind)
    assert fixtures.of(out, 'target').Price == pytest.approx(1000)
    lost = fixtures.of(out, 't0')
    assert (lost.Expenditure, lost.Quantity, lost.Price_note) == (9000, 1, costs.CODE_LOST) and pd.isna(lost.Price)
    if kind == 'price_step':
        assert fixtures.of(ask([TARGET], clean, step, kind), 'target').Price == pytest.approx(1000)


@pytest.mark.parametrize('step,kind', STEPS)
def test_an_earlier_round_keeps_its_own_fit_beside_a_lost_label(fit, step, kind):
    old = market(False, t=BEFORE, prefix='e')
    target = fixtures.line('target', 1, u='Tas', input='Seed', crop='Rice', t=BEFORE)
    earlier = fit(old)
    alone = ask([*old, target], earlier, step, kind)
    beside = ask([*old, target, seed('elsewhere', True)], earlier, step, kind)
    assert fixtures.of(alone, 'target').Price > 0
    pd.testing.assert_frame_equal(beside[beside.index.get_level_values('t') == BEFORE], alone)


# --- names, grain and screens -------------------------------------------------

def donors(*flags):
    return [seed(f'b{n}', flag, paid=True) for n, flag in enumerate(flags)]


@pytest.mark.parametrize('name', ["Côte d'Ivoire", 'Mali'])
@pytest.mark.parametrize('t', [WAVE, '2030-31'])
def test_the_flag_counts_in_any_country_and_round(name, t):
    rows = [{**row, 't': t} for row in [*donors(True, False, False), seed('d', False)]]
    out = table(rows, country=name, rounds=(t,))
    assert pd.isna(fixtures.of(out, 'd').Price)
    assert fixtures.of(out, 'b0').Price_note == costs.CODE_LOST and pd.isna(fixtures.of(out, 'b0').Price)


def test_the_country_table_keeps_its_uses_without_a_plot_level():
    data = fixtures.frame([*donors(True, False, False, False), seed('d', False), seed('e', pd.NA)])
    farm, native = (costs.build(d, None, None, COUNTRY, rules=costs.Rules()) for d in (data, data.droplevel('plot_id')))
    assert native.Quantity.notna().sum() == 6
    pd.testing.assert_frame_equal(native, farm)


def test_a_lost_purchase_is_no_yardstick_for_the_others():
    """100 times the p90 of 30 purchases names the slip; ten lost labels as large would hide it."""
    rows = [seed(f'u{n}', False, paid=True) for n in range(40)] + [seed(f'x{n}', True, paid=True) for n in range(10)]
    for row in (rows[0], *rows[40:]):
        row['Quantity_purchased'] = 50_000
    assert fixtures.of(table([*rows, seed('d', False)]), 'd').Price_households == 39
    for row in rows[40:]:
        row[FLAG] = False
    assert fixtures.of(table([*rows, seed('d', False)]), 'd').Price_households == 50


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


def test_a_key_with_both_verdicts_is_lost_and_not_duplicated():
    rows = [seed('a', True, paid=True), seed('a', False, paid=True)]
    out = table(rows)
    assert len(out) == 1 and out.Expenditure.sum() == 1000 and out.Price.isna().all()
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

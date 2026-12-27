"""Nigeria W2/W3 metric purchases retain their own question and price evidence."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools, transformations as tr
from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.derivations import union_keys

W2 = 'Nigeria::food_acquired::w2-metric-unit'
W3 = 'Nigeria::food_acquired::w3-metric-unit'
VISITS = {'2012Q3': W2, '2013Q1': W2, '2015Q3': W3, '2016Q1': W3}
SCALE = {1: 1., 2: .001, 3: 1., 4: .01}


def _table(t):
    if VISITS[t] == W2:
        code = 's7bq2b' if t == '2012Q3' else 'nsu_cd'
        return pd.DataFrame({'item_cd': [10], code: [5], 'conv': [600.], 'g_cl': [1]})
    scale = pd.Series(list(SCALE.values()))
    zones = {c: scale.astype('float32') for c in ng.W3_CONVERSION_ZONES.values()}
    return pd.DataFrame({'item_cd': 10, 'unit_cd': list(SCALE), 'unit_other': '', 'note': '',
                         'conv_national': scale, **zones})


@pytest.mark.parametrize('t,key', VISITS.items())
def test_only_the_purchase_is_converted_and_the_bill_is_independent(t, key):
    raw = pd.DataFrame({
        'hhid': range(1, 10), 'item_cd': 10, 'zone': 3,
        'quantity': [2., 300., 4., 150., np.nan, 0., 12., 5., -2.],
        'unit': [1, 2, 3, 4, 1, 2, np.nan, 65, 3],
        'bill': [20., 30., np.nan, 0., 6., 7., 8., 9., 10.],
        'other_amount': 5., 'other_unit': 1, 'eaten_from_purchases': 11.,
    })
    sources = {'purchased': dict(quantity='quantity', unit='unit'),
               'produced': dict(quantity='other_amount', unit='other_unit'),
               'inkind': dict(quantity='other_amount', unit='other_unit')}
    got = ng._food_acquired_rows(raw, t, sources, 'bill', _table(t))
    bought = got.xs('purchased', level='s').reset_index().sort_values('i')
    assert bought.u.tolist() == ['Kg', 'g', 'l', 'cl', 'Kg', 'g', 'Unknown', '65', 'l']
    np.testing.assert_equal(bought.Quantity.to_numpy(), raw.quantity.to_numpy())
    np.testing.assert_equal(bought.Expenditure.to_numpy(), raw.bill.to_numpy())
    np.testing.assert_equal(bought.Quantity_kg.to_numpy(), [2., .3, 4., 1.5] + [np.nan] * 5)
    assert bought.Derivation.iloc[:4].tolist() == [key] * 4
    assert bought.Derivation.iloc[4:].isna().all()
    others = got.drop('purchased', level='s')
    assert len(others) == 18 and others.Quantity.eq(5).all()
    assert others[['Quantity_kg', 'Expenditure', 'Derivation']].isna().all().all()


@pytest.mark.parametrize('fault', ['zone', 'unlisted', 'repeated', 'zero', 'conflict', 'national'])
def test_w3_needs_a_unique_control_in_the_households_zone(fault):
    table = _table('2016Q1')
    if fault == 'unlisted':
        table.loc[1, 'item_cd'] = 11
    elif fault == 'repeated':
        table = pd.concat([table, table.iloc[[1]]])
    elif fault == 'national':
        table.loc[1, 'conv_national'] = 1.
    elif fault != 'zone':
        table.loc[1, 'conv_NE_2'] = 0. if fault == 'zero' else 1.
    raw = pd.DataFrame({'hhid': [1, 2], 'item_cd': 10, 'unit': 2, 'qty': 500., 'bill': 100.,
                        'zone': [np.nan if fault == 'zone' else 2, 1]})
    got = ng._food_acquired_rows(raw, '2016Q1', {'purchased': dict(quantity='qty', unit='unit')},
                                 'bill', table).reset_index().set_index('i')
    assert pd.isna(got.loc['1', 'Quantity_kg']) and pd.isna(got.loc['1', 'Derivation'])
    if fault in ('zone', 'zero', 'conflict'):
        assert got.loc['2', 'Quantity_kg'] == .5 and got.loc['2', 'Derivation'] == W3
    else:
        assert got[['Quantity_kg', 'Derivation']].isna().all().all()


def test_incomplete_metric_contributors_leave_no_total_or_key():
    raw = pd.DataFrame({'hhid': 1, 'item_cd': 10, 'unit': 3, 'qty': 2., 'bill': 10.,
                        'zone': [1, np.nan]})
    with pytest.warns(UserWarning, match='does not all cover'):
        got = ng._food_acquired_rows(raw, '2015Q3', {'purchased': dict(quantity='qty', unit='unit')},
                                     'bill', _table('2015Q3'))
    assert len(got) == 1 and got.Quantity.item() == 4. and got.Expenditure.item() == 20.
    assert got.Quantity_kg.isna().all() and got.Derivation.isna().all()


def test_registry_selects_decoded_quantities_and_preserves_the_raw_operands(monkeypatch):
    raw = pd.DataFrame({'hhid': [1, 2], 'item_cd': 10, 'zone': 1,
                        's7bq3a': [300., 999.], 's7bq3b': 2, 's7bq4': 50.,
                        's7bq5a': 6., 's7bq6a': 0., 's7bq7a': 0.})
    monkeypatch.setattr(local_tools, 'get_dataframe',
                        lambda path, **kw: _table('2012Q3') if 'conv' in str(path) else raw.copy())
    result = ng.inputs_w2_metric_purchases(wave='2012Q3')
    assert len(result) == 1 and result.hhid.item() == 1
    assert (result.s7bq3a.item(), result.s7bq3b.item(), result.s7bq4.item()) == (300, 2, 50)
    assert result.kg_per_unit.item() == .001 and result.KgFactorSource.item() == 'metric-unit'
    with pytest.raises(KeyError, match='does not apply'):
        ng.inputs_w3_metric_purchases('2013Q1')


def test_existing_w3_registry_reader_keeps_only_container_rows(monkeypatch):
    # The existing W3 key calls the shared reader without a key argument.
    # Its mask can be read-only and its columns have an established order.
    def read(path, **kwargs):
        if 'food_conv' in str(path):
            table = _table('2016Q1')
            container = table.iloc[[0]].assign(unit_cd=20)
            return pd.concat([table, container], ignore_index=True)
        q = 's7bq' if 'planting' in str(path) else 's10bq'
        return pd.DataFrame({'hhid': [1, 2], 'item_cd': 10, 'zone': 1,
                             q+'3a': 2., q+'3b': [20, 1], q+'3b_os': '', q+'4': 50.,
                             q+'6a': 0., q+'6b': 1, q+'6b_os': '',
                             q+'7a': 0., q+'7b': 1, q+'7b_os': ''})

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    country = ll.Country('Nigeria')
    old = country.derivation_inputs('Nigeria::food_acquired::w3-food-conversion')
    new = country.derivation_inputs(W3)
    assert old.hhid.tolist() == [1, 1] and new.hhid.tolist() == [2, 2]
    assert old.index.get_level_values('t').tolist() == ['2015Q3', '2016Q1']
    assert old.index.intersection(new.index).empty
    assert old.columns[old.columns.get_loc('kg_per_unit'):][:6].tolist() == [
        'kg_per_unit', 'conv', 'g_cl', 'as_grams', 'as_centilitres', 'note']
    assert 'KgFactorSource' not in old and new.KgFactorSource.eq('conversion-table').all()


@pytest.mark.parametrize('volume', [True, False])
def test_metric_copies_leave_inference_prices_and_quantities_unchanged(volume):
    # A litre priced below a kg in the same household would move the factor
    # of the bowl if it entered the kg reference a second time.
    rows = [('2016Q1', 'a', 'Kg', 1., 100., W3),
            ('2016Q1', 'a', 'l', 1., 50., union_keys([W3, 'Nigeria::food_acquired::flag'])),
            ('2016Q1', 'a', 'bowl', np.nan, 100., None),
            ('2013Q1', 'b', 'cl', .01, 10., W2),
            ('2013Q1', 'c', 'l', 2., 50., W2 + '-independent')]
    frame = pd.DataFrame(rows, columns=['t', 'i', 'u', 'Quantity_kg', 'Expenditure', 'Derivation'])
    frame = frame.assign(j='grain', s='purchased', Quantity=1.).set_index(['t', 'i', 'j', 'u', 's'])
    before = frame.copy()
    before.loc[before.index[[0, 1, 3]], ['Quantity_kg', 'Derivation']] = np.nan
    original = frame.copy()
    assert tr.conversion_to_kgs(frame, index=['t', 'i']) == tr.conversion_to_kgs(
        before, index=['t', 'i'])
    assert tr.conversion_to_kgs(frame, index=['t', 'i'])['bowl'] == 1.
    # A similar key on another survey still marks an independent total.
    peer = frame.assign(Derivation=W3.replace('Nigeria', 'Control'))
    def pooled(nga):
        return pd.concat({'Nigeria': nga, 'Control': peer}, names=['country'])

    for transform in (tr.food_kg_factors, tr.food_quantities_from_acquired,
                      tr.food_prices_from_acquired):
        pd.testing.assert_frame_equal(transform(pooled(frame), volume_as_mass=volume),
                                      transform(pooled(before), volume_as_mass=volume),
                                      check_exact=True)
    factors = tr.food_kg_factors(frame, volume_as_mass=volume)
    assert factors.KgFactorSource.iloc[-1] == 'survey_kg'
    assert factors.kg_per_unit.iloc[-1] == 2.
    for key in (W2, W3):
        assert tr.PURCHASE_GAP_DONOR_CLASSES[key] == 'own-evidence'
    pd.testing.assert_frame_equal(frame, original)


@pytest.mark.requires_s3
def test_every_published_metric_purchase_replays_the_released_answers():
    country = ll.Country('Nigeria')
    bought = country.food_acquired(currency='index').xs('purchased', level='s', drop_level=False)
    eaten = country.food_consumed()
    factors = {'Kg': 1., 'g': .001, 'l': 1., 'cl': .01}
    expected = {
        # Metric bills, bills converted, all Q3 answers converted.
        '2012Q3': (41742, 41736, 41802), '2013Q1': (43762, 43753, 43791),
        '2015Q3': (18508, 18505, 18514), '2016Q1': (16419, 16415, 16426),
    }
    for key, source in ((W2, 'metric-unit'), (W3, 'conversion-table')):
        inputs = country.derivation_inputs(key)
        product = country.derivations()[key].resolve()
        marked = bought[bought.Derivation.eq(key).fillna(False)]
        marked = marked.droplevel(['v', 'currency']).reorder_levels(inputs.index.names)
        assert inputs.index.is_unique and marked.index.is_unique
        assert len(inputs) == len(marked) and inputs.index.isin(marked.index).all()
        assert inputs.KgFactorSource.eq(source).fillna(False).all()
        for t in (visit for visit in VISITS if VISITS[visit] == key):
            q = 's7bq' if t.endswith('Q3') else 's10bq'
            raw = inputs.xs(t, level='t', drop_level=False)
            got = marked.reindex(raw.index)
            assert np.array_equal(raw[q + '3a'], got.Quantity)
            assert np.array_equal(raw[q + '4'].astype(float), got.Expenditure.astype(float),
                                  equal_nan=True)
            scale = raw[q + '3b'].map(SCALE)
            assert np.array_equal(scale, raw.kg_per_unit)
            assert np.array_equal(scale, got.index.get_level_values('u').map(factors))
            assert np.array_equal(product(raw.quantity, raw.kg_per_unit), got.Quantity_kg)
            if key == W3:
                assert np.array_equal(raw[q + '3b'], raw.unit_cd)
                assert np.array_equal(raw.conv_national, scale)
            lines = bought.xs(t, level='t')
            metric = lines[lines.index.get_level_values('u').isin(factors)]
            bills = metric[metric.Expenditure.gt(0)]
            assert (len(bills), bills.Quantity_kg.notna().sum(), len(got)) == expected[t]
            assert metric.Quantity_kg.notna().sum() == len(got)
            assert lines.xs('Unknown', level='u').Quantity_kg.isna().all()
            # The two answers share unit definitions, never a quantity.
            meals = eaten.xs(t, level='t')
            meals = meals[meals.index.get_level_values('u').isin(factors) & meals.KgFactor.notna()]
            assert meals.KgFactorSource.eq(source).fillna(False).all()
            assert np.array_equal(meals.KgFactor, meals.index.get_level_values('u').map(factors))

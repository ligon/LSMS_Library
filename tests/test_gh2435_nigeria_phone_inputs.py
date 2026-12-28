"""Nigeria W5 A11C2. Keep reported use separate from the inferred window."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.derivations import records_for
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


KEY = 'Nigeria::plot_inputs::w5-inputs-since-last-phone-call'
ITEMS = {2: 'Herbicide', 4: 'Pesticide', 7: 'NPK', 9: 'Other Inorganic Fertilizer',
         11: 'Urea', 16: 'Organic Fertilizer'}
SCREENS = (1, 3, 5, 11, 14, 19, 20, 21)


@pytest.fixture
def answers():
    # One phone plot, one enrolled plot with a planting date and one
    # phone plot with only a prefill and a machinery answer.
    cols = ['15', '16', *(str(q) + suffix for q in ITEMS for suffix in 'ab')]
    raw = pd.DataFrame({'hhid': [1, 1, 2], 'plotid': [1, 2, 1], 'mm_plot': 1,
                        's11c2q5_prefilled': 1, 's11c2q17m': [10, 0, np.nan]})
    for q in SCREENS:
        raw[f's11c2q{q}m'] = [1 if q in (5, 14) else 2, np.nan, 1 if q == 20 else 2]
        raw[f's11c2q{q}'] = [np.nan, 1 if q == 5 else 2, np.nan]
    for col in cols:
        raw['s11c2q' + col] = raw['s11c2q' + col + 'm'] = np.nan
    raw.loc[0, ['s11c2q7am', 's11c2q7bm', 's11c2q15m', 's11c2q16m']] = [3, 12, 4, 1]
    raw.loc[1, ['s11c2q7a', 's11c2q7b']] = [20, 1]
    dec = raw.copy()
    dec['s11c2q7bm'] = ['12. SACK/BAG (50 KG)', None, None]
    return raw, dec


def test_warning_and_coverage(answers):
    record = records_for('Nigeria', 'plot_inputs')[KEY]
    assert record.rows == {'t': '2023Q3'}
    assert 'inference' in str(record['assumptions'])
    assert ng._w5_phone_input_mask(answers[0]).tolist() == [True, False, True]
    with pytest.warns(ng.W5InputWindowWarning, match='2 rows from 2 phone.*omit use') as w:
        out = ng.derive_w5_phone_inputs(*answers)
    assert len(w) == 1 and KEY in str(w[0].message)
    assert out[['plot_id', 'input', 'Quantity', 'u']].values.tolist() == [
        ['1', 'NPK', 3., 'Sack/Bag'], ['1', 'Animal Traction', 5., 'days']]
    assert out['Derivation'].tolist() == [KEY, KEY]
    assert out[['Purchased', 'Quantity_purchased', 'Improved']].isna().all(axis=None)


def test_preserves_existing_provenance(answers, monkeypatch):
    other = 'Nigeria::plot_inputs::example'
    fert = ng.fert_rows_wide_typed
    monkeypatch.setattr(ng, 'fert_rows_wide_typed',
                        lambda *args: fert(*args).assign(Derivation=other))
    with pytest.warns(ng.W5InputWindowWarning):
        out = ng.derive_w5_phone_inputs(*answers)
    assert out['Derivation'].tolist() == [other + '+' + KEY, KEY]


@pytest.mark.parametrize('row,col,x', [
    (0, 's11c2q21m', np.nan), (0, 's11c2q3', 1), (0, 's11c2q4a', 1),
    (1, 's11c2q7bm', 1), (1, 's11c2q15m', 1), (0, 'mm_plot', 2),
    (1, 'mm_plot', np.nan), (1, 'plotid', 1), (0, 'hhid', np.nan)])
def test_uncertain_route_stops_the_build(answers, row, col, x):
    answers[0].loc[row, col] = x
    with pytest.raises(ng.W5InputWindowError, match='A11C2'):
        ng.derive_w5_phone_inputs(*answers)


def test_missing_fields_cannot_default_to_kg(answers):
    raw, dec = answers
    with pytest.raises(ng.W5InputWindowError, match='s11c2q7am'):
        ng.derive_w5_phone_inputs(raw.drop(columns='s11c2q7am'), dec)
    with pytest.raises(ng.W5InputWindowError, match='decoded'):
        ng.derive_w5_phone_inputs(raw, dec.drop(columns='s11c2q7bm'))
    with pytest.raises(KeyError, match='W5'):
        ng.inputs_w5_inputs_since_last_phone_call('2018-19')


@pytest.mark.requires_s3
def test_both_routes_and_all_phone_plots_against_the_release():
    directory = countries_root() / 'Nigeria/2023-24/Data/Post Harvest Wave 5'

    def read(name):
        return get_dataframe(directory / (name + '_harvestw5.dta'), convert_categoricals=False)

    raw = read('Agriculture/secta11c2')
    dates = ng._w5_with_window(raw[['hhid', 'plotid']], read('Agriculture/secta1'),
                               read('Household/secta'))
    assert raw['mm_plot'].eq(dates['mm_plot']).all()
    call = dates['since_call']
    assert len(raw) == 6041 and call.sum() == 1483
    assert ng._w5_phone_input_mask(raw).eq(call).all()
    country = ll.Country('Nigeria')
    trace = country.derivation_inputs(KEY, wave='2023-24')
    assert trace.index.names == ['t', 'i', 'plot_id'] and trace.index.is_unique
    cols = ['hhid', 'plotid', 'mm_plot'] + [c for c in raw if c.startswith('s11c2q')]
    want = raw.loc[call, cols].copy()
    want.index = pd.MultiIndex.from_arrays(
        [['2023Q3'] * len(want), want['hhid'].map(format_id), want['plotid'].map(format_id)],
        names=['t', 'i', 'plot_id'])
    pd.testing.assert_frame_equal(trace, want.sort_index(), check_exact=True)
    assert (trace.s11c2q5_prefilled.eq(1) & trace.s11c2q5m.eq(2)).sum() == 619

    # Check m codes independently. For the ordinary branch use the
    # historical decoder, which also handles tractors and other units.
    dec = get_dataframe(directory / 'Agriculture/secta11c2_harvestw5.dta',
                        convert_categoricals=True)
    units = {1: 'Kg', 2: 'g', 3: 'l', 4: 'cl', 10: 'Sack/Bag', 11: 'Sack/Bag',
             12: 'Sack/Bag', 13: 'Sack/Bag', 30: 'Mudu', 31: 'Mudu', 51: 'Tiya', 52: 'Tiya'}
    all_rows = country.plot_inputs(waves=['2023Q3']).reset_index()
    assert len(all_rows) == 16297 + 1514
    short = all_rows.Derivation.str.contains(KEY, regex=False, na=False)
    assert all_rows.loc[~short, 'Derivation'].isna().all()
    new = all_rows.loc[short]
    assert new.Derivation.eq(KEY).all()
    assert new['input'].value_counts().to_dict() == {
        'Herbicide': 390, 'Pesticide': 176, 'NPK': 268, 'Urea': 229,
        'Other Inorganic Fertilizer': 2, 'Organic Fertilizer': 257, 'Animal Traction': 192}
    assert new[['Purchased', 'Quantity_purchased', 'Improved']].isna().all(axis=None)
    assert new['input_obs'].eq('unresolved_observation').all()
    assert new['crop'].eq('(not crop-specific)').all()
    assert len(new[['i', 'plot_id']].drop_duplicates()) == 724
    served = all_rows[all_rows.input.ne('Seed')].set_index(['i', 'plot_id', 'input'])
    assert served.index.is_unique
    ids = country.updated_ids.get('2023Q3', {})
    fields = raw.assign(i=raw.hhid.map(format_id).map(lambda h: ids.get(h, h)),
                        plot_id=raw.plotid.map(format_id))
    exceptions = ~call & raw.mm_plot.eq(1)
    assert exceptions.sum() == 2
    pairs = fields.loc[exceptions].set_index(['i', 'plot_id']).index
    assert served.index.droplevel('input').isin(pairs).sum() == 7
    for suffix, mask in [('m', call), ('', ~call)]:
        for q, name in {**ITEMS, None: 'Animal Traction'}.items():
            if q is None:
                qty = raw[['s11c2q15' + suffix, 's11c2q16' + suffix]].sum(axis=1, min_count=1)
                unit = pd.Series('days', index=raw.index)
            else:
                qty = raw[f's11c2q{q}a{suffix}']
                col = f's11c2q{q}b{suffix}'
                unit = raw[col].map(units) if suffix else dec[col].map(ng._canon_input_unit)
            selection = mask & qty.gt(0)
            expected = fields.loc[selection, ['i', 'plot_id']].assign(
                Quantity=qty, u=unit).set_index(['i', 'plot_id']).sort_index()
            actual = served.xs(name, level='input')
            actual = actual.loc[actual.Derivation.notna().eq(bool(suffix))].sort_index()
            assert list(actual.index) == list(expected.index)
            assert actual.Quantity.tolist() == expected.Quantity.tolist()
            assert actual.u.tolist() == expected.u.tolist()

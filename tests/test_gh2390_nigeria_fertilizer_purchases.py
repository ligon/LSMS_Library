"""GH #2390. Check the payment and the purchase unit against their own answers."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.derivations import records_for
from lsms_library.local_tools import format_id, get_dataframe, source_fingerprint
from lsms_library.paths import countries_root


PAY = 'Nigeria::plot_inputs::fertilizer-payment-sum'
FREE = 'Nigeria::plot_inputs::w2-free-fertilizer-hundredths'
OMIT = 'Nigeria::plot_inputs::fertilizer-untyped-not-served'
FILE = 'secta11d_harvestw3.dta'
W3 = countries_root() / 'Nigeria/2015-16/Data' / FILE
SOURCE = 'dvc:' + FILE + ':' + 'a' * 64
TYPES = {1: 'NPK', 2: 'Urea', 3: 'Organic Fertilizer', 4: 'Other Inorganic Fertilizer'}
UNITS = {1: 'Kg', 2: 'g', 3: 'l'}
KEYS = ['i', 'plot_id', 'input']


def test_paid_and_used_have_distinct_units_and_rules():
    channels = [dict(type='free', qty='q0', unit='u0', purchased=False, derivation=FREE),
                dict(type='first', qty='q1', unit='u1', purchased=True, value='bill1'),
                dict(type='second', qty='q2', unit='u2', purchased=True, value='bill2')]
    raw = pd.DataFrame(dict(hhid=1, plotid=[1, 2, 3, 4],
                            free=[1, np.nan, 1, np.nan], q0=[5000, np.nan, 8000, np.nan],
                            first=1, second=[1, 1, np.nan, np.nan],
                            q1=[5, 2, 1, np.nan], q2=[10, 3, np.nan, np.nan],
                            bill1=[0, 15, 60, 40], bill2=[13, np.nan, np.nan, np.nan]))
    dec = raw.assign(u0=['Kg', None, 'Grams', None], u1='Kg', u2='Kg')
    for col in ('free', 'first', 'second'):
        dec[col] = dec[col].map(TYPES)
    out = ng.fert_rows_long_typed(raw, dec, 'hhid', 'plotid', channels, ng.FERT_TYPE_LABELS)
    assert out.Value_purchased.tolist() == [13., pd.NA, 60., 40.]
    assert out.Quantity_purchased.tolist() == [15., 5., 1., pd.NA]
    assert out.Purchased.tolist() == [True, True, True, pd.NA]
    assert out.Quantity.tolist() == [65., 5., 80., pd.NA]
    assert out.u.tolist() == ['Kg', 'Kg', 'g', 'Kg']
    assert out.Unit_purchased.tolist() == ['Kg'] * 4
    assert out.Derivation.tolist() == [PAY + '+' + FREE, pd.NA, FREE, pd.NA]
    assert records_for('Nigeria', 'plot_inputs')[PAY]['columns'] == ['Value_purchased']
    with pytest.raises(ng.FertilizerChannelError, match='different units'):
        ng.fert_rows_long_typed(raw, dec.assign(u2='Grams'), 'hhid', 'plotid', channels,
                                ng.FERT_TYPE_LABELS)
    with pytest.raises(ng.FertilizerChannelError, match='numeric bill2'):
        ng.fert_rows_long_typed(raw, dec.drop(columns='bill2'), 'hhid', 'plotid', channels,
                                ng.FERT_TYPE_LABELS)


def test_ewallet_names_the_source_position_and_ignores_unsubsidized_cost():
    raw = pd.DataFrame(dict(hhid=1, plotid=[2, 1, 3], s11dq5b=[2, np.nan, 1],
                            s11dq5c1=[14, 11, 12], s11dq5c2=1,
                            s11dq5d=[0, 1, 2], s11dq5e=500), index=[22, 13, 17])
    dec = raw.assign(s11dq5b=raw.s11dq5b.map(TYPES), s11dq5c2='1. KILOGRAMS')
    with pytest.warns(ng.FertilizerChannelWarning, match='s11dq5b/s11dq5c1: 1 '):
        out = ng.w3_ewallet_rows(raw, dec, SOURCE).set_index('plot_id')
    assert out.index.tolist() == ['2', '3']
    assert out.input_obs.tolist() == [f'row:{SOURCE}:{p}/field:s11dq5c1' for p in [0, 2]]
    assert out.Value_purchased.tolist() == [0, 2]
    assert out.Quantity.tolist() == out.Quantity_purchased.tolist() == [14, 12]
    assert out.Unit_purchased.tolist() == out.u.tolist() == ['Kg', 'Kg']
    with pytest.raises(ng.FertilizerChannelError, match='sidecar'):
        ng.w3_ewallet_rows(raw, dec, 'missing:' + FILE)


def test_organic_zero_missing_and_paid_zero():
    spec = dict(input='Organic Fertilizer', qty='q37', unit='u37',
                purchase_qty='q38', purchase_unit='u38', value='q39')
    raw = pd.DataFrame(dict(hhid=2, plotid=[1, 2, 3], q37=5, u37=1,
                            q38=[0, np.nan, 15], u38=[np.nan, np.nan, 2],
                            q39=[np.nan, np.nan, 0.]))
    dec = raw.assign(u37='Kg', u38=raw.u38.map({2: '2. GRAMS'}))
    out = ng.fert_rows_wide_typed(raw, dec, 'hhid', 'plotid', [spec])
    assert out.Purchased.tolist() == [False, pd.NA, True]
    assert out.Quantity_purchased.tolist() == [0, pd.NA, 15]
    assert out.Unit_purchased.tolist() == [pd.NA, pd.NA, 'g']
    assert out.Value_purchased.tolist() == [pd.NA, pd.NA, 0]
    with pytest.raises(ng.FertilizerChannelError, match='without its use'):
        ng.fert_rows_wide_typed(raw.assign(q37=np.nan), dec, 'hhid', 'plotid', [spec])


@pytest.fixture(scope='module')
def delivered():
    country = ll.Country('Nigeria')
    all_rows = country.plot_inputs().reset_index()
    assert not all_rows.duplicated(['i', 't', 'plot_id', 'input', 'crop', 'input_obs']).any()
    eligible = all_rows.input.isin(TYPES.values()) & all_rows.t.isin(['2010Q3', '2012Q3', '2015Q3'])
    assert all_rows.loc[~eligible, ['Unit_purchased', 'Value_purchased']].isna().all(axis=None)
    return country, all_rows.loc[eligible]


def _plot_keys(raw, country, t):
    walk = country.updated_ids.get(t, {})
    return pd.DataFrame({'i': raw.hhid.map(format_id).map(lambda h: walk.get(h, h)),
                         'plot_id': raw.plotid.map(format_id)})


def _same(left, right):
    pd.testing.assert_series_equal(left.sort_index(), right.sort_index(), check_exact=True,
                                   check_names=False, check_dtype=False, check_index_type=False)


SOURCES = [
    ('2010-11', 'Post Planting Wave 1/Agriculture/sect11d_plantingw1.dta',
     [('14', '15', None, '18'), ('25', '26', None, '29')], 2039),
    ('2012-13', 'Post Planting Wave 2/Agriculture/sect11d_plantingw2.dta',
     [('15', '16', None, '19'), ('27', '28', None, '29')], 2024),
    ('2015-16', FILE, [('15', '16a', '16b', '19'), ('27', '28a', '28b', '29')], 2039),
]


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave,name,channels,count', SOURCES)
def test_every_ordinary_purchase(delivered, wave, name, channels, count):
    country, frame = delivered
    t = wave[:4] + 'Q3'
    path = countries_root() / 'Nigeria' / wave / 'Data' / name
    raw = get_dataframe(path, convert_categoricals=False)
    keys = _plot_keys(raw, country, t)
    parts = []
    for typ, qty, unit, bill in channels:
        q = raw['s11dq' + qty]
        units = (raw['s11dq' + unit].map(UNITS) if unit else
                 pd.Series('Kg', index=raw.index).where(q.notna()))
        parts.append(keys.assign(input=raw['s11dq' + typ].map(TYPES), qty=q, unit=units,
                                 payment=raw['s11dq' + bill]))
    grouped = pd.concat(parts).dropna(subset=['input']).groupby(KEYS)
    expected = grouped.payment.sum(min_count=1).where(grouped.payment.count().eq(grouped.size()))
    assert expected.count() == count
    ordinary = frame.loc[frame.t.eq(t) & frame.input_obs.eq('unresolved_observation')]
    rows = ordinary.astype({k: str for k in KEYS}).set_index(KEYS)
    assert rows.index.is_unique and expected.index.isin(rows.index).all()
    _same(rows.loc[expected.index, 'Value_purchased'].astype(float), expected.astype(float))
    _same(rows.loc[expected.index, 'Quantity_purchased'].astype(float),
          grouped.qty.sum(min_count=1).astype(float))
    assert (grouped.unit.nunique() <= 1).all()
    _same(rows.loc[expected.index, 'Unit_purchased'].astype('string'),
          grouped.unit.first().astype('string'))
    assert rows.Value_purchased.count() == count + (239 if t == '2015Q3' else 0)
    pair = grouped.size().eq(2)
    complete = pair & expected.notna()
    keyed = rows.Derivation.str.contains(PAY, na=False, regex=False)
    assert set(rows.index[keyed]) == set(expected.index[complete])
    trace = country.derivation_inputs(PAY, wave=wave).reset_index().set_index(KEYS)
    assert set(trace.index) == set(expected.index[pair])
    _same(trace.complete, complete.loc[pair])
    # Accessors return source answers before missing-code handling.
    native = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    named = ['s11dq' + c for spec in channels for c in spec if c is not None]
    original = keys.assign(input=raw['s11dq' + channels[0][0]].map(TYPES))
    original = original.join(native[named]).set_index(KEYS)
    for field in named:
        _same(trace[field], original.loc[trace.index, field])
    # Q29 in W1 follows the form. Q27 and financing answers never enter.
    if wave == '2010-11':
        assert raw.s11dq26.eq(99).sum() == 16
    elif wave == '2012-13':
        assert raw.s11dq15.eq(4).sum() == 43
    else:
        # The NPK example in #2373 has grams on both sides. The one
        # ordinary g/Kg mismatch is a urea purchase.
        npk = rows.xs('NPK', level='input')
        example = npk.loc[npk.Quantity.eq(3000) & npk.Quantity_purchased.eq(1000)]
        assert example.u.tolist() == example.Unit_purchased.tolist() == ['g']
        at = pd.MultiIndex.from_frame(keys).isin(example.index)
        assert at.sum() == 1
        grams = ((raw.s11dq3.eq(1) & raw.s11dq4b.eq(2) & raw.s11dq4a.eq(2000))
                 | (raw.sect11dq7.eq(1) & raw.sect11dq8b.eq(2) & raw.sect11dq8a.eq(2000)))
        assert grams.loc[at].fillna(False).all()
        urea = (raw.s11dq3.eq(2) & raw.s11dq4b.eq(2) & raw.s11dq15.eq(2)
                & raw.s11dq16b.eq(1) & raw.s11dq4a.gt(raw.s11dq16a))
        assert urea.sum() == 1
        paid = rows.loc[expected.index]
        mismatch = paid.loc[paid.u.eq('g') & paid.Unit_purchased.eq('Kg')]
        source = keys.loc[urea].assign(input='Urea').set_index(KEYS)
        assert list(mismatch.index) == list(source.index)


@pytest.mark.requires_s3
def test_each_ewallet_answer_keeps_its_type_unit_amount_and_payment(delivered):
    country, frame = delivered
    raw = get_dataframe(W3, convert_categoricals=False)
    at = raw.s11dq5c1.notna()
    typed = at & raw.s11dq5b.notna()
    assert at.sum() == 65 and typed.sum() == 64
    ref = source_fingerprint(W3)
    keys = _plot_keys(raw, country, '2015Q3')
    want = keys.loc[typed].assign(input=raw.s11dq5b.map(TYPES), amount=raw.s11dq5c1,
                                 unit=raw.s11dq5c2.map(UNITS), bill=raw.s11dq5d)
    want['input_obs'] = [f'row:{ref}:{i}/field:s11dq5c1' for i in np.flatnonzero(typed)]
    want = want.set_index([*KEYS, 'input_obs']).sort_index()
    obs = frame.input_obs.str.endswith('/field:s11dq5c1')
    got = frame.loc[obs].set_index([*KEYS, 'input_obs']).sort_index()
    assert list(got.index) == list(want.index)
    assert got.Purchased.tolist() == [True] * 64
    assert got.Quantity.tolist() == got.Quantity_purchased.tolist() == want.amount.tolist()
    assert got.u.tolist() == got.Unit_purchased.tolist() == want.unit.tolist()
    assert got.Value_purchased.tolist() == want.bill.tolist()
    assert got.Quantity.sum() == 4395 and got.Value_purchased.eq(0).sum() == 1
    assert got.Derivation.isna().all()
    # This purchase is reported in addition to the first supplier, even
    # where the reported type, quantity, unit and price agree.
    first = frame.loc[~obs & frame.t.eq('2015Q3') & frame.Purchased.fillna(False)]
    assert got.index.droplevel('input_obs').isin(first.set_index(KEYS).index).sum() == 8
    exact = (typed & raw.s11dq5b.eq(raw.s11dq15) & raw.s11dq5c1.eq(raw.s11dq16a)
             & raw.s11dq5c2.eq(raw.s11dq16b) & raw.s11dq5d.eq(raw.s11dq19))
    assert exact.sum() == 3
    missing = country.derivation_inputs(OMIT, wave='2015-16').xs('s11dq5c1', level='channel')
    assert len(missing) == 1 and missing.s11dq5b.isna().all()
    assert missing.s11dq5c1.tolist() == raw.loc[at & ~typed, 's11dq5c1'].tolist()
    assert missing.s11dq5d.tolist() == raw.loc[at & ~typed, 's11dq5d'].tolist()


@pytest.mark.requires_s3
def test_all_organic_purchase_answers_including_zeros(delivered):
    country, frame = delivered
    raw = get_dataframe(W3, convert_categoricals=False)
    keys = _plot_keys(raw, country, '2015Q3')
    used = raw.s11dq37a.notna()
    assert used.equals(raw.s11dq38a.notna())
    want = keys.loc[used].assign(amount=raw.s11dq37a, q=raw.s11dq38a,
                                unit=raw.s11dq38b.map(UNITS), bill=raw.s11dq39)
    want = want.set_index(['i', 'plot_id'])
    organic = frame.loc[frame.t.eq('2015Q3') & frame.input.eq('Organic Fertilizer')]
    organic = organic.set_index(['i', 'plot_id'])
    assert organic.index.is_unique and len(organic) == 1285
    got = organic.loc[want.index]
    assert got.Quantity.tolist() == want.amount.tolist()
    assert got.Quantity_purchased.tolist() == want.q.tolist()
    assert got.Purchased.tolist() == want.q.gt(0).tolist()
    assert got.Purchased.value_counts().to_dict() == {False: 1045, True: 239}
    _same(got.Unit_purchased.astype('string'), want.unit.astype('string'))
    _same(got.Value_purchased.astype(float), want.bill.astype(float))
    assert got.Unit_purchased.value_counts().to_dict() == {'Kg': 234, 'g': 5}
    assert got.Value_purchased.eq(0).sum() == 14
    assert got.loc[~got.Purchased, ['Unit_purchased', 'Value_purchased']].isna().all(axis=None)
    bought = got.loc[got.Purchased]
    assert bought.u.ne(bought.Unit_purchased).sum() == 1
    assert (bought.u.eq(bought.Unit_purchased) & bought.Quantity_purchased.gt(bought.Quantity)).sum() == 4
    assert organic.loc[~organic.index.isin(want.index), 'Purchased'].tolist() == [True]

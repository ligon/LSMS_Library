"""``crop_disposition(valuation='sale_price', holdout=...)`` (issue 2289).

A withheld household's sales price nothing, from either sale source: its own
uses and everybody else's are valued from the remaining sales.  Every row is
still served.  Omitted, the call is the one it was.
"""
import json
import traceback
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from lsms_library.country import _check_table_kwargs
from tests.served_data import held
from tests.test_gh2015_crop_valuation import (
    E1, S12, W, EthiopiaLike, FakeCountry, _geo, cp_frame, eth_frame, eth_row, frame, row, s12,
    sellers, value)

GEO = _geo({'A': ('R1', 'D1')})


def valued(country, df, **kw):
    return V.value_disposition(country, df, **kw)


def record(out, name='Mali'):
    return out.attrs[V.ATTRS_KEY][name]


# --- the argument -----------------------------------------------------------

def test_what_holdout_accepts_and_refuses():
    ok = _check_table_kwargs('crop_disposition', valuation='sale_price', holdout=['h1'])['holdout']
    assert ok.of('Mali') == {'h1'} == ok.of('Ethiopia')
    assert V.read_holdout(ok, 'sale_price') is ok          # Feature hands it on already read
    one_shot = V.read_holdout((x for x in ('h1', 'h2')), 'sale_price')
    assert one_shot.of('Mali') == one_shot.of('Mali') == {'h1', 'h2'}
    by = V.read_holdout({'Mali': pd.Index(['h1'])}, 'sale_price')
    assert by.of('Mali') == {'h1'} and by.of('Ethiopia') == frozenset()
    assert _check_table_kwargs('crop_disposition')['holdout'] is None
    with pytest.raises(TypeError, match='valuation='):
        _check_table_kwargs('crop_disposition', holdout=['h1'])
    with pytest.raises(TypeError, match="only 'crop_disposition'"):
        _check_table_kwargs('crop_production', holdout=['h1'])
    flag = pd.Series([True, False], index=['h1', 'h2'])
    for bad in ('h1', 7, [7], [None], [''], [('Mali', 'h1')], flag, pd.DataFrame({'i': ['h1']}),
                {'Mail': ['h1']}, {'Mali': 'h1'}, {'Mali': {'h1': 1}}, {None: ['h1']}):
        with pytest.raises(V.CropValuationError):
            V.read_holdout(bad, 'sale_price')


@pytest.fixture
def no_read(monkeypatch):
    """A refusal comes before anything is read."""
    from lsms_library.country import Country

    def read(self, *a, **kw):
        raise AssertionError('the table was read')
    monkeypatch.setattr(Country, '_aggregate_wave_data', read)


def _callers():
    """The two front doors."""
    import lsms_library as ll
    return [lambda h: ll.Country('Mali').crop_disposition(valuation='sale_price', holdout=h),
            lambda h: ll.Feature('crop_disposition')(['Mali'], valuation='sale_price', holdout=h)]


def _refusal(call, holdout):
    """The refusal's whole text: its message, notes and anything chained to it."""
    with pytest.raises(V.CropValuationError) as exc:
        call(holdout)
    return ''.join(traceback.format_exception_only(exc.value)) + ''.join(
        repr(e) for e in (exc.value.args, exc.value.__cause__, exc.value.__context__))


@pytest.mark.parametrize('bad', [
    ['SECRET-ID', 7], {'Mali': ['SECRET-ID', None]}, {'Mali': {'SECRET-ID': True}},
    {'SECRET-ID': True}, {'SECRET-ID': 1}, {'SECRET-ID': ['SECRET-ID']},
    pd.Series([True, False], index=['SECRET-ID', 'SECRET-ID-2']).to_dict(),
    pd.Series([True], index=pd.Index(['SECRET-ID'], name='i')),
    {'Mali': ['h1'], 'SECRET-ID': True}, {'SECRET-ID' * 60: True}, {'SECRETID': True}])
def test_a_refusal_prints_no_household_id(bad, no_read):
    for call in [lambda h: V.read_holdout(h, 'sale_price'), *_callers()]:
        assert 'SECRET' not in _refusal(call, bad)


def test_a_flag_by_household_is_told_that_ids_go_in_a_list(no_read):
    flag = pd.Series(True, index=[f'10{k:02d}' for k in range(12)]).to_dict()
    for call in _callers():
        said = _refusal(call, flag)
        assert '12 of its 12 keys' in said and 'ids go in a list' in said
        assert 'Did you mean' not in said and '10' not in said


@pytest.mark.parametrize('key, meant', [
    ('Mail', 'Mali'), ('mali', 'Mali'), ('Burkina Faso', 'Burkina_Faso'), ('Etiopia', 'Ethiopia'),
    ('Mali7', None), ('SECRET', None), (7, None), (None, None), ('', None)])
def test_a_misspelt_country_is_named_only_as_the_librarys_own(key, meant):
    said = _refusal(lambda h: V.read_holdout(h, 'sale_price'), {key: ['h1']})
    assert '1 of its 1 keys' in said
    assert (f'Did you mean {meant}?' in said) if meant else ('Did you mean' not in said)
    if isinstance(key, str) and key:
        assert key not in said.replace(meant or '\0', '')


def test_a_blank_id_is_called_blank():
    assert 'got a blank string' in _refusal(lambda h: V.read_holdout(h, 'sale_price'), ['h1', ' '])


def test_a_country_named_and_not_read_is_refused(no_read):
    """Its households would not be withheld from anything, and nothing would say
    so.  Naming the country read as well does not help."""
    import lsms_library as ll
    country, feature = _callers()
    for call in (country, feature,
                 lambda h: valued(FakeCountry(geo=GEO), frame(sellers(1, price=1.0)), holdout=h)):
        for bad in ({'Ethiopia': ['SECRET-ID']}, {'Mali': ['SECRET-ID'], 'Ethiopia': ['h2']},
                    {'Malawi': ['SECRET-ID']}):
            said = _refusal(call, bad)
            assert (sorted(set(bad) - {'Mali'})[0] in said and 'does not read' in said
                    and 'It reads Mali;' in said and 'SECRET' not in said)
    # asked for, but Malawi has no such table
    with pytest.raises(V.CropValuationError, match='names Malawi, which'):
        ll.Feature('crop_disposition')(['Mali', 'Malawi'], valuation='sale_price',
                                       holdout={'Malawi': ['h1']})
    with pytest.raises(V.CropValuationError, match='names Malawi, which'):
        ll.Feature('crop_disposition')(valuation='sale_price', holdout={'Malawi': ['h1']})


def test_a_mapping_may_omit_a_country_that_is_read(monkeypatch):
    """Through Feature, countries given once; each reads its own part."""
    import lsms_library as ll
    from lsms_library.country import Country
    real, seen = V.value_disposition, []

    def on_a_fake(country, df, **kw):
        seen.append(country.name)
        return real(FakeCountry(name=country.name, geo=GEO), df, **kw)
    monkeypatch.setattr(V, 'value_disposition', on_a_fake)
    monkeypatch.setattr(Country, '_aggregate_wave_data',
                        lambda self, *a, **kw: frame(sellers(12, price=10.0)))
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        warnings.simplefilter('error', V.HoldoutNotMatchedWarning)
        out = ll.Feature('crop_disposition')(
            (c for c in ('Mali', 'Burkina_Faso')), valuation='sale_price', holdout={'Mali': ['s1']})
    assert seen == ['Mali', 'Burkina_Faso'] and set(seen) == set(out.index.get_level_values('country'))
    assert record(out)['holdout']['excluded_sales'] == {'crop_disposition': {W: 1}}
    assert record(out, 'Burkina_Faso')['holdout'] == {
        'households': 0, 'households_found': 0, 'households_not_found': 0,
        'excluded_sales': {'crop_disposition': {W: 0}}}


def test_a_holdout_read_once_is_checked_again_by_another_country():
    held_out = V.read_holdout({'Mali': ['s1']}, 'sale_price')
    held_out.require_read(['Mali', 'Ethiopia'])
    held_out.require_read(['Ethiopia'])                   # one of those the call reads
    with pytest.raises(V.CropValuationError, match='names Mali, which'):
        held_out.require_read(['Niger'])


def test_feature_needs_the_country_of_each_household():
    import lsms_library as ll
    with pytest.raises(V.CropValuationError, match='repeat across countries'):
        ll.Feature('crop_disposition')(['Mali'], valuation='sale_price', holdout=['h1'])


# --- omitted, nothing changes -----------------------------------------------

def test_omitted_the_frame_and_its_record_are_as_before():
    rows = sellers(12, price=10.0) + [row('s0', 'consumed', 1.0, 'Tas')]
    out = valued(FakeCountry(geo=GEO), frame(rows))
    assert 'holdout' not in record(out)
    assert 'excluded_holdout' not in record(out)['waves'][W]['donors']
    none = valued(FakeCountry(geo=GEO), frame(rows), holdout=[])
    pd.testing.assert_frame_equal(out, none)
    assert record(none)['holdout']['excluded_sales'] == {'crop_disposition': {W: 0}}


# --- one sale source --------------------------------------------------------

def test_a_withheld_household_is_priced_by_the_others():
    """h1 sells at 90 a Tas; the other twelve at 10.  Its own sale prices its
    use until it is withheld; its sale row is served either way."""
    rows = sellers(12, price=10.0) + [row('h1', 'sold', 1.0, 'Tas', value=90.0),
                                      row('h1', 'consumed', 2.0, 'Tas')]
    df = frame(rows)
    plain = valued(FakeCountry(geo=GEO), df)
    assert value(plain, 'h1', 'consumed')['ValuationSource'] == 'own_sale_unit'
    out = valued(FakeCountry(geo=GEO), df, holdout=['h1'])
    use = value(out, 'h1', 'consumed')
    assert (use['ValuationSource'], use['valuation_level'], use['Value']) == (
        'median_sale_unit', 'v', 20.0)
    assert out.index.equals(df.index)
    pd.testing.assert_series_equal(value(out, 'h1', 'sold'), value(plain, 'h1', 'sold'))
    rec = record(out)
    assert rec['holdout'] == {'households': 1, 'households_found': 1, 'households_not_found': 0,
                              'excluded_sales': {'crop_disposition': {W: 1}}}
    donors = rec['waves'][W]['donors']
    assert (donors['sales_priced'], donors['per_unit'], donors['excluded_site_q'],
            donors['excluded_holdout']) == (13, 12, 0, 1)
    json.dumps(out.attrs[V.ATTRS_KEY])


def test_withheld_sales_leave_the_sample_counts():
    """Twelve sales in the cluster; with three withheld nine remain, under the
    ten a cell needs, so everybody's price comes from the thin national rung."""
    rows = sellers(12, price=10.0) + [row('h1', 'consumed', 2.0, 'Tas')]
    out = valued(FakeCountry(geo=GEO), frame(rows), holdout=['s0', 's1', 's2'])
    assert value(out, 'h1', 'consumed')['ValuationSource'] == 'median_sale_unit_thin'
    inputs = V.valuation_inputs(country='Mali')
    assert inputs.loc[inputs['i'] == 'h1', 'valuation_sales'].tolist() == [9.0]


def test_a_crop_only_the_withheld_sold_has_no_price():
    rows = sellers(3, price=10.0) + [row('s0', 'consumed', 2.0, 'Tas')]
    out = valued(FakeCountry(geo=GEO), frame(rows), holdout=['s0', 's1', 's2'])
    use = value(out, 's0', 'consumed')
    assert pd.isna(use['Value']) and use['valuation_withheld'] == 'no_sale_of_crop'


def test_the_per_kilogram_prices_leave_the_withheld_out():
    rows = sellers(12, price=2.0, u='Kg', kg_each=1.0) + [
        row('h1', 'sold', 1.0, 'Kg', value=15.0, kg=1.0),
        row('h1', 'consumed', 1.0, 'Sac (50 Kg)')]
    df = frame(rows)
    assert value(valued(FakeCountry(geo=GEO), df), 'h1', 'consumed')['Value'] == 750.0
    use = value(valued(FakeCountry(geo=GEO), df, holdout=['h1']), 'h1', 'consumed')
    assert (use['ValuationSource'], use['Value']) == ('median_sale_kg', 100.0)


def test_the_price_implied_kilograms_leave_the_withheld_out():
    """A Kg sells at 10.  Six Tas sell at 90 and six at 30, a median of 60: 6 kg.
    With three of the 30s withheld the median is 90: 9 kg."""
    rows = [row(f'k{k}', 'sold', 1.0, 'Kg', value=10.0) for k in range(6)]
    rows += [row(f't{k}', 'sold', 1.0, 'Tas', value=90.0) for k in range(6)]
    rows += [row(f'x{k}', 'sold', 1.0, 'Tas', value=30.0) for k in range(6)]
    rows += [row('t0', 'consumed', 2.0, 'Tas')]
    df = frame(rows)
    full = value(valued(FakeCountry(geo=GEO), df), 't0', 'consumed')
    assert (full['KgSource'], full['Quantity_kg']) == ('price_implied', pytest.approx(12.0))
    few = value(valued(FakeCountry(geo=GEO), df, holdout=['x0', 'x1', 'x2']), 't0', 'consumed')
    assert (few['KgSource'], few['Quantity_kg']) == ('price_implied', pytest.approx(18.0))


def _perturbed(df, factor, columns=('Quantity', 'Value')):
    out = df.copy()
    at = ((out.index.get_level_values('i') == 'h1') & (out.index.get_level_values('use') == 'sold'))
    for col in columns:
        out.loc[at, col] = out.loc[at, col] * factor
    return out


@pytest.mark.parametrize('factor', [1e-6, 3.0, 1e6])
def test_changing_a_withheld_sale_changes_no_prediction(factor):
    """The issue's own check: whatever the withheld sale was, every use is
    valued as before."""
    rows = [row(f's{k}', 'sold', 1.0, 'Tas', value=10.0, crop='Mais') for k in range(35)]
    rows += [row('s_big', 'sold', 99.0, 'Tas', value=99.0 * 700, crop='Mais', v='B'),
             row('h1', 'sold', 1.0, 'Tas', value=40.0),
             row('h1', 'consumed', 2.0, 'Tas'), row('h2', 'stored', 2.0, 'Tas', v='B')]
    df = frame(rows)
    base = valued(FakeCountry(geo=GEO), df, holdout=['h1'])
    moved = valued(FakeCountry(geo=GEO), _perturbed(df, factor), holdout=['h1'])
    uses = base.index.get_level_values('use') != 'sold'
    pd.testing.assert_frame_equal(base[uses], moved[uses])


def test_site_q_judges_the_remaining_sales_without_the_withheld():
    """Forty sales of 1 Tas and six withheld ones of 1000: with them the cell's
    90th percentile is 1000 and s_big's 500 passes; without them it is flagged,
    whatever the withheld sold."""
    rows = [row(f's{k}', 'sold', 1.0, 'Tas', value=10.0) for k in range(40)]
    rows += [row(f'w{k}', 'sold', 1000.0, 'Tas', value=10000.0) for k in range(6)]
    rows += [row('s_big', 'sold', 500.0, 'Tas', value=5000.0)]
    df = frame(rows)
    out = valued(FakeCountry(geo=GEO), df)
    assert record(out)['waves'][W]['donors']['excluded_site_q'] == 0
    out = valued(FakeCountry(geo=GEO), df, holdout=[f'w{k}' for k in range(6)])
    donors = record(out)['waves'][W]['donors']
    assert (donors['excluded_site_q'], donors['excluded_holdout'], donors['per_unit']) == (1, 6, 40)


def test_the_screens_on_units_state_and_quantities_still_apply():
    rows = sellers(35, price=10.0) + sellers(12, price=9.0, u='Autre', start=100)
    rows += [row('hx', 'sold', 1.0, 'Tas', value=1e9), row('hx', 'consumed', 1.0, 'Tas'),
             row('h1', 'consumed', 1.0, 'Autre'), row('h2', 'consumed', 1.0, 'Tas',
                                                      condition='Epis')]
    out = valued(FakeCountry(geo=GEO), frame(rows), holdout=['s0'])
    assert value(out, 'hx', 'consumed')['Value'] == 10.0          # hx's own sale is flagged
    assert value(out, 'h1', 'consumed')['valuation_withheld'] == 'unit_catch_all_no_kg'
    assert value(out, 'h2', 'consumed')['valuation_withheld'] == 'no_sale_in_state'


@pytest.mark.parametrize('hold, found, missing', [
    (['SECRET-ID'], 0, 1), (['SECRET-ID', 's1'], 1, 1), (['0s1', 'SECRET-ID', 's1', 's2'], 2, 2)])
def test_ids_not_served_warn_with_counts_and_no_id(hold, found, missing):
    rows = sellers(12, price=10.0) + [row('h1', 'consumed', 2.0, 'Tas')]
    with pytest.warns(V.HoldoutNotMatchedWarning) as caught:
        out = valued(FakeCountry(geo=GEO), frame(rows), holdout=hold)
    said = [str(w.message) for w in caught if w.category is V.HoldoutNotMatchedWarning]
    assert len(said) == 1 and f'{missing} of the {len(hold)} households' in said[0]
    assert not any(x in said[0] for x in hold)
    assert not any(x in json.dumps(out.attrs[V.ATTRS_KEY]) for x in ('SECRET-ID', '0s1'))
    got = record(out)['holdout']
    assert (got['households_found'], got['households_not_found']) == (found, missing)


def test_a_holdout_all_served_or_empty_is_quiet():
    rows = sellers(12, price=10.0) + [row('h1', 'consumed', 2.0, 'Tas')]
    with warnings.catch_warnings():
        warnings.simplefilter('error', V.HoldoutNotMatchedWarning)
        for hold in (['s1', 'h1'], [], {}, {'Mali': []}):     # h1 sells nothing, and is served
            valued(FakeCountry(geo=GEO), frame(rows), holdout=hold)


def test_a_withheld_households_implausible_use_is_still_screened():
    """Only its sales leave the screen: forty uses of 1 Tas and h1's of 5000."""
    rows = sellers(12, price=10.0) + [row(f'c{k}', 'consumed', 1.0, 'Tas') for k in range(40)]
    rows += [row('h1', 'consumed', 5000.0, 'Tas'), row('h1', 'sold', 1.0, 'Tas', value=10.0)]
    for kw in ({}, {'holdout': ['h1']}):
        use = value(valued(FakeCountry(geo=GEO), frame(rows), **kw), 'h1', 'consumed')
        assert pd.isna(use['Value']) and use['valuation_withheld'] == 'quantity_implausibly_high'


def test_an_empty_frame_takes_a_holdout():
    with pytest.warns(V.HoldoutNotMatchedWarning, match='1 of the 1 households'):
        out = valued(FakeCountry(), frame(sellers(1, price=1.0)).iloc[0:0], holdout=['s0'])
    assert record(out)['holdout'] == {'households': 1, 'households_found': 0,
                                      'households_not_found': 1,
                                      'excluded_sales': {'crop_disposition': {}}}


# --- two sale sources -------------------------------------------------------

def test_a_withheld_households_section_12_sale_donates_nothing():
    """The issue's example.  p0 sold Avocado in section 12 at 9, eleven others at
    2.  p0's use is the only row of the disposition frame, so dropping sold rows
    from that frame could never have withheld the sale."""
    cp = cp_frame(s12(1, price=9.0) + s12(11, price=2.0, start=1))
    df = eth_frame([eth_row('p0', 'consumed', 3.0)])
    plain = value(valued(EthiopiaLike(cp), df), 'p0', 'consumed', crop='Avocado')
    assert (plain['ValuationSource'], plain['Value']) == ('own_sale_unit', 27.0)
    out = valued(EthiopiaLike(cp), df, holdout={'Ethiopia': ['p0']})
    use = value(out, 'p0', 'consumed', crop='Avocado')
    assert (use['ValuationSource'], use['Value']) == ('median_sale_unit', 6.0)
    rec = record(out, 'Ethiopia')
    assert rec['holdout']['excluded_sales'] == {'crop_disposition': {E1: 0},
                                                'section_12_sales': {E1: 1}}
    extra = rec['extra_sale_donors']['waves'][E1]
    assert (extra['sales_priced'], extra['per_unit'], extra['excluded_site_q'],
            rec['waves'][E1]['donors']['excluded_holdout']) == (12, 11, 0, 0)


def test_both_sources_are_counted_by_wave():
    E3 = '2015-16'
    cp = cp_frame(s12(3, price=4.0) + s12(4, price=4.0, t=E3))
    rows = [eth_row(f'p{k}', 'sold', 1.0, value=5.0, crop='Teff', t=t)
            for k in range(2) for t in (E1, E3, '2018-19')]
    out = valued(EthiopiaLike(cp), eth_frame(rows), holdout=['p0', 'p1', 'p3'])
    assert record(out, 'Ethiopia')['holdout'] == {
        'households': 3, 'households_found': 3, 'households_not_found': 0,
        'excluded_sales': {'crop_disposition': {E1: 2, E3: 2, '2018-19': 2},
                           'section_12_sales': {E1: 2, E3: 3}}}


def test_site_q_judges_the_remaining_section_12_sales_without_the_withheld():
    """As for the table's own sales: a withheld section 12 sale moves no verdict
    on another, and the prediction is the same whatever it was."""
    def cp(withheld_quantity):
        return cp_frame(s12(40, price=2.0) + s12(8, price=2.0, start=40, quantity=withheld_quantity)
                        + s12(1, price=50.0, start=90, quantity=500.0))
    df = eth_frame([eth_row('p40', 'consumed', 3.0)])
    hold = [f'p{k}' for k in range(40, 48)]
    a, b = (valued(EthiopiaLike(cp(q)), df, holdout=hold) for q in (1.0, 1000.0))
    pd.testing.assert_frame_equal(a, b)
    for out in (a, b):
        extra = record(out, 'Ethiopia')['extra_sale_donors']['waves'][E1]
        assert (extra['sales_priced'], extra['excluded_site_q'], extra['per_unit']) == (49, 1, 40)


def test_a_wave_emptied_by_the_holdout_is_no_missing_donor_table():
    """The missing-donor warning is about the table read, not the caller's
    choice: withholding every section 12 seller does not warn."""
    cp = cp_frame(s12(3, price=4.0))
    with warnings.catch_warnings():
        warnings.simplefilter('error', V.DonorSalesMissingWarning)
        out = valued(EthiopiaLike(cp), eth_frame([eth_row('p0', 'consumed', 3.0)]),
                     holdout=['p0', 'p1', 'p2'])
    assert value(out, 'p0', 'consumed', crop='Avocado')['valuation_withheld'] == 'no_sale_of_crop'
    assert S12 in record(out, 'Ethiopia')['extra_sale_donors']['source']


# --- served -----------------------------------------------------------------

@pytest.mark.requires_s3
# nightly: Ethiopia, the third and slowest country of the same held-data check
# (about 110 s).  Mali and Burkina Faso stay per pull request, and Ethiopia's
# Section 12 holdout rule is tested on invented rows above.
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso',
                                     pytest.param('Ethiopia', marks=pytest.mark.nightly)])
def test_a_tenth_of_the_households_withheld(country):
    """Every source and wave partitions, the sales are served as recorded, and
    no withheld use is priced by its household's own sale."""
    import lsms_library as ll
    c = ll.Country(country)
    with held(f'{country} crop_disposition'):
        plain = c.crop_disposition(valuation='sale_price')
        ids = np.array(sorted(set(plain.index.get_level_values('i').astype(str))))
        hold = set(np.random.default_rng(2289).choice(ids, len(ids) // 10, replace=False))
        out = c.crop_disposition(valuation='sale_price', holdout=hold)
        feat = ll.Feature('crop_disposition')([country], valuation='sale_price',
                                              holdout={country: hold})
    assert out.index.equals(plain.index)
    base = c.crop_disposition()
    known = base['Value'].notna()
    pd.testing.assert_series_equal(out.loc[known, 'Value'], base.loc[known, 'Value'],
                                   check_dtype=False)
    mine = out.index.get_level_values('i').astype(str).isin(hold)
    assert not out.loc[mine, 'ValuationSource'].isin(['own_sale_unit', 'own_sale_kg']).any()
    assert out.loc[mine, 'ValuationSource'].str.startswith('median').any()
    rec, was = record(out, country), record(plain, country)
    got = rec['holdout']
    assert got['households_found'] == len(hold)
    flat = plain.reset_index()
    sale = (flat['use'].eq('sold') & flat['Response'].eq('reported') & flat['Quantity'].gt(0)
            & flat['Value'].gt(0) & flat['i'].astype(str).isin(hold)).fillna(False).astype(bool)
    if country == 'Ethiopia':      # section 12's sales donate, and are counted, once: from crop_production
        sale &= ~flat['production_obs'].astype(str).str.startswith('reported:s12:')
    want = flat[sale].groupby(flat['t'].astype(str)).size()
    assert got['excluded_sales']['crop_disposition'] == {
        w: int(want.get(w, 0)) for w in rec['waves']}
    for w, fw in rec['waves'].items():
        assert fw['donors']['sales_priced'] == was['waves'][w]['donors']['sales_priced']
    if country == 'Ethiopia':
        s12_out = got['excluded_sales']['section_12_sales']
        assert sorted(s12_out) == ['2011-12', '2013-14', '2015-16'] and min(s12_out.values()) > 0
    pd.testing.assert_series_equal(
        feat['Value'].sort_values().reset_index(drop=True),
        out['Value'].sort_values().reset_index(drop=True), check_dtype=False)
    assert feat.attrs[V.ATTRS_KEY][country]['holdout'] == got

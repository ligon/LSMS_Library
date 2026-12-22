"""``crop_disposition(valuation='sale_price')`` (issue 2015 stage 2).

Rulings of 2026-12-22: Q1 (a) an opt-in read-time valuation, the default frame
unchanged; Q2 (a) no price-implied kilograms until #2261; Q4 (a) the ladder
v -> District -> Region -> national at 10 sales, a thinner national median
under its own key; Q6 (a)/(b) a flagged use is not valued, a flagged sale and
an F4 sack sale do not donate.  States are never pooled (Q3 pending).
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from lsms_library.country import _check_table_kwargs

INDEX = ['t', 'v', 'i', 'crop', 'use']
W = '2021-22'


class FakeCountry:
    """What value_disposition reads off a Country: its name, its declared unit
    masses and the coarser geography of its clusters."""

    def __init__(self, name='Mali', geo=None, unit_kg=None):
        self.name = name
        self._geo = geo
        self._unit_kg = unit_kg or {}

    def _unit_kg_factors(self):
        return self._unit_kg

    def _valuation_geo(self, waves=None, rungs=None, table='food_expenditures'):
        return self._geo


def _geo(clusters):
    """{v: (Region, District)} -> the (t, v) frame _valuation_geo returns."""
    rows = [dict(t=W, v=v, Region=r, District=d) for v, (r, d) in clusters.items()]
    return pd.DataFrame(rows).set_index(['t', 'v'])


def row(i, use, q, u='Kg', *, crop='Mais', v='A', condition='Grain', value=None,
        kg=None, response='reported'):
    return dict(t=W, v=v, i=i, crop=crop, use=use, Quantity=q, u=u, condition=condition,
                Quantity_kg=kg, Value=value, Response=response,
                source_variable='s16dq05' if use == 'sold' else 's16dq02')


def frame(rows):
    df = pd.DataFrame(rows)
    for col in ('Quantity', 'Quantity_kg', 'Value'):
        df[col] = df[col].astype('Float64')
    for col in ('u', 'condition', 'Response', 'source_variable'):
        if col in df:
            df[col] = df[col].astype('string')
    return df.set_index(INDEX)


def value(df, i, use, crop='Mais'):
    got = df.xs((i, crop, use), level=['i', 'crop', 'use'])
    assert len(got) == 1
    return got.iloc[0]


def sellers(n, *, price, u='Tas', v='A', crop='Mais', condition='Grain', start=0, kg_each=None):
    return [row(f's{start + k}', 'sold', 2.0, u, crop=crop, v=v, condition=condition,
                value=2.0 * price, kg=None if kg_each is None else 2.0 * kg_each)
            for k in range(n)]


# ---------------------------------------------------------------------------

def test_the_kwarg_gate():
    assert _check_table_kwargs('crop_disposition', valuation='sale_price')['valuation'] == 'sale_price'
    with pytest.raises(V.CropValuationError):
        _check_table_kwargs('crop_disposition', valuation='median_price')
    with pytest.raises(TypeError, match="'crop_disposition'"):
        _check_table_kwargs('shocks', valuation='sale_price')
    assert issubclass(V.CropValuationError, ValueError)


def test_own_sale_in_the_same_state_and_unit_comes_first():
    rows = sellers(12, price=50.0, u='Kg') + [
        row('h1', 'sold', 10.0, 'Kg', value=1000.0),
        row('h1', 'consumed', 5.0, 'Kg')]
    out = V.value_disposition(FakeCountry(geo=_geo({'A': ('R1', 'D1')})), frame(rows))
    got = value(out, 'h1', 'consumed')
    assert got['ValuationSource'] == 'own_sale_unit' and got['valuation_level'] == 'own'
    assert got['Value'] == 500.0
    assert got['KgSource'] == 'metric' and got['Quantity_kg'] == 5.0


def test_median_ladder_picks_the_finest_cell_with_ten_sales():
    geo = _geo({'A': ('R1', 'D1'), 'B': ('R1', 'D1'), 'C': ('R1', 'D2'), 'Z': ('R2', 'D9')})
    rows = (sellers(4, price=10.0, v='A') + sellers(8, price=20.0, v='B', start=10)
            + sellers(30, price=99.0, v='Z', start=100)
            + [row('h1', 'consumed', 3.0, 'Tas', v='A'), row('h2', 'stored', 1.0, 'Tas', v='C')])
    out = V.value_disposition(FakeCountry(geo=geo), frame(rows))
    h1 = value(out, 'h1', 'consumed')   # v A holds 4, District D1 holds 12
    assert (h1['ValuationSource'], h1['valuation_level']) == ('median_sale_unit', 'District')
    assert h1['Value'] == pytest.approx(3 * 20.0)
    h2 = value(out, 'h2', 'stored')     # D2 holds none, Region R1 holds 12
    assert h2['valuation_level'] == 'Region'


def test_a_state_is_never_priced_from_another_states_sales():
    rows = sellers(15, price=10.0, condition='Grain') + [
        row('h1', 'consumed', 3.0, 'Tas', condition='Epis')]
    out = V.value_disposition(FakeCountry(geo=_geo({'A': ('R1', 'D1')})), frame(rows))
    got = value(out, 'h1', 'consumed')
    assert pd.isna(got['Value']) and got['ValuationSource'] == 'none'
    assert got['valuation_withheld'] == 'no_sale_in_state'


def test_a_crop_never_sold_is_counted_as_such():
    rows = sellers(15, price=10.0) + [row('h1', 'consumed', 3.0, 'Tas', crop='Fonio')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    assert value(out, 'h1', 'consumed', crop='Fonio')['valuation_withheld'] == 'no_sale_of_crop'


def test_a_thin_national_unit_price_ranks_below_a_ten_sale_kilogram_cell():
    """Three sales in the use's own sack size nationally; twelve per-kg sales in
    its cluster.  The 10-sale kilogram cell serves before the thin unit median."""
    rows = (sellers(3, price=999.0, u='Sac (50 Kg)')
            + sellers(12, price=2.0, u='Kg', start=50, kg_each=1.0)
            + [row('h1', 'stored', 2.0, 'Sac (50 Kg)')])
    out = V.value_disposition(FakeCountry(geo=_geo({'A': ('R1', 'D1')})), frame(rows))
    got = value(out, 'h1', 'stored')
    assert got['KgSource'] == 'metric' and got['Quantity_kg'] == 100.0
    assert (got['ValuationSource'], got['valuation_level']) == ('median_sale_kg', 'v')
    assert got['Value'] == pytest.approx(200.0)


def test_a_thin_national_median_serves_under_its_own_key():
    rows = sellers(3, price=40.0, u='Tas', v='Z') + [row('h1', 'given', 2.0, 'Tas', v='A')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    got = value(out, 'h1', 'given')
    assert got['ValuationSource'] == 'median_sale_unit_thin'
    assert got['valuation_level'] == 'national' and got['Value'] == 80.0


def test_a_flagged_use_is_withheld_and_a_flagged_sale_never_donates():
    # 35 ordinary consumption rows make the cell thick enough to judge.
    rows = [row(f'c{k}', 'consumed', 1.0, 'Tas') for k in range(35)]
    rows += [row('big', 'consumed', 5000.0, 'Tas')]
    # 35 ordinary sales at 10 a Tas, and one at 1e9 by household 'hx', which
    # also consumed: its own price would be 1e9 if the sale donated.
    rows += sellers(35, price=10.0)
    rows += [row('hx', 'sold', 1.0, 'Tas', value=1e9), row('hx', 'consumed', 1.0, 'Tas')]
    out = V.value_disposition(FakeCountry(geo=_geo({'A': ('R1', 'D1')})), frame(rows))
    big = value(out, 'big', 'consumed')
    assert pd.isna(big['Value']) and big['valuation_withheld'] == 'quantity_implausibly_high'
    hx = value(out, 'hx', 'consumed')
    assert hx['ValuationSource'] == 'median_sale_unit' and hx['Value'] == 10.0
    assert value(out, 'hx', 'sold')['Value'] == 1e9      # served as recorded
    record = out.attrs[V.ATTRS_KEY]['Mali']['waves'][W]
    assert record['donors']['excluded_site_q'] == 1


def test_f4_sack_signature():
    units = ['Sac (100 Kg)', 'Sac (100 Kg)', 'Sac (50 Kg)', 'Sac (50 Kg)', 'Kg', 'Sac (100 Kg)']
    qty = [6.0, 3.0, 4.0, 1.0, 7.0, 3.0]
    kg = [100.0, 3.0, 200.0, 1.0, 7.0, 300.0]
    assert V.f4_signature(units, qty, kg).tolist() == [True, True, False, False, False, False]


def test_an_f4_sale_donates_no_price_per_kilogram():
    # Five honest per-kg sales at 2 a kg, and ten "kg of one sack" sales whose
    # price per kg is 6x too high.  With them the per-kg cell would hold 15
    # sales and a median of 12; without them, 5 sales and a thin median of 2.
    rows = sellers(5, price=2.0, u='Kg', kg_each=1.0)
    rows += [row(f'f{k}', 'sold', 6.0, 'Sac (100 Kg)', value=1200.0, kg=100.0)
             for k in range(10)]
    rows += [row('h1', 'stored', 1.0, 'Sac (25 Kg)')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    got = value(out, 'h1', 'stored')
    assert got['ValuationSource'] == 'median_sale_kg_thin'
    assert got['Value'] == pytest.approx(50.0)
    record = out.attrs[V.ATTRS_KEY]['Mali']['waves'][W]
    assert record['donors']['excluded_f4_kg'] == 10


def test_served_values_are_never_changed_and_zeros_are_zeros():
    rows = sellers(12, price=5.0) + [
        row('g', 'sold', 0.0, None, value=0.0, response='gate-no'),
        row('g', 'stored', 0.0, None, response='gate-no'),
        row('c', 'sold', 3.0, 'Tas', value=70.0, response='contradicts-gate'),
        row('b', 'sold', None, None, value=55.0, response='blank'),
        row('z', 'consumed', 0.0, 'Kg', kg=4.0),          # a 0 beside positive kilograms
        row('k', 'consumed', None, None, response='coded'),
        row('x', 'stored', 4.0, 'Tas', response='contradicts-gate'),
        row('x', 'sold', 2.0, 'Tas', value=1e6, response='contradicts-gate'),
        row('y', 'stored', 1.0, 'Tas')]
    df = frame(rows)
    out = V.value_disposition(FakeCountry(), df)
    for col in df.columns:
        default = df[col]
        served = out[col]
        known = default.notna()
        pd.testing.assert_series_equal(served[known], default[known], check_dtype=False)
    assert value(out, 'g', 'stored')['ValuationSource'] == 'zero'
    assert value(out, 'g', 'stored')['Value'] == 0 and value(out, 'g', 'stored')['Quantity_kg'] == 0
    assert value(out, 'g', 'sold')['ValuationSource'] == 'reported'
    assert value(out, 'c', 'sold')['Value'] == 70.0
    assert value(out, 'b', 'sold')['ValuationSource'] == 'reported'
    z = value(out, 'z', 'consumed')
    assert pd.isna(z['Value']) and z['valuation_withheld'] == 'quantity_zero_kg_positive'
    assert z['KgSource'] == 'survey_kg'
    assert value(out, 'k', 'consumed')['valuation_withheld'] == 'not_reported'
    # An amount beside a contradicting gate is neither valued nor a donor.
    assert value(out, 'x', 'stored')['valuation_withheld'] == 'contradicts_gate'
    assert value(out, 'y', 'stored')['Value'] == 5.0
    assert out.attrs[V.ATTRS_KEY]['Mali']['waves'][W]['donors']['sales_priced'] == 12


def test_every_row_has_a_source_and_only_unvalued_rows_a_reason():
    rows = sellers(12, price=5.0) + [row('h', 'consumed', 2.0, 'Tas'),
                                    row('n', 'consumed', 2.0, 'Tas', condition='Epis')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    assert out['ValuationSource'].notna().all()
    none = out['ValuationSource'] == 'none'
    assert (out['valuation_withheld'].notna() == none).all()
    assert out.loc[~none, 'Value'].notna().all() and out.loc[none, 'Value'].isna().all()
    assert set(out['ValuationSource']) <= set(V.VALUATION_SOURCES)
    assert set(out['valuation_withheld'].dropna()) <= set(V.WITHHELD_REASONS)


def test_the_registry_entries_are_stated_on_a_valued_call_only():
    from lsms_library.derivations import ATTRS_KEY, framework_records
    keys = set(V.DERIVATION_KEYS.values())
    assert keys <= set(framework_records())
    rows = sellers(12, price=5.0) + [row('h', 'consumed', 2.0, 'Tas')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    summary = out.attrs[ATTRS_KEY]['Mali']
    assert summary[V.DERIVATION_KEYS['median_sale_unit']]['rows'] == 1
    assert all(summary[k]['rows'] > 0 for k in keys & set(summary))   # no rows-0 listing
    # A default frame that the attach listed at rows 0 gets its prior attrs back.
    default = frame(rows)
    default.attrs[ATTRS_KEY] = {'Mali': {k: {'rows': 0, 'columns': [], 'in': 'crop_disposition'}
                                         for k in keys}}
    V.unlist_derivations(default, 'Mali', None)
    assert ATTRS_KEY not in default.attrs


def test_valuation_inputs_returns_the_derived_rows_on_the_served_keys():
    rows = sellers(12, price=5.0) + [row('h', 'consumed', 2.0, 'Tas')]
    out = V.value_disposition(FakeCountry(name='Testland'), frame(rows))
    got = V.valuation_inputs(country='Testland')
    assert set(got['country']) == {'Testland'}
    assert len(got) == 1 and got['ValuationSource'].iloc[0] == 'median_sale_unit'
    assert got['valuation_price'].iloc[0] == 5.0 and got['valuation_sales'].iloc[0] == 12
    assert got.attrs['id_converted'] is True
    keyed = got.set_index(INDEX)
    assert keyed.index.isin(out.index).all()
    assert (out.loc[keyed.index, 'Value'].to_numpy() == keyed['Value'].to_numpy()).all()
    assert V.valuation_inputs(country='Nowhere').empty


# ---------------------------------------------------------------------------
# delivered
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso', 'Ethiopia'])
def test_a_valued_call_changes_no_default_value(country):
    import lsms_library as ll
    from lsms_library.derivations import ATTRS_KEY
    c = ll.Country(country)
    try:
        default = c.crop_disposition()
        valued = c.crop_disposition(valuation='sale_price')
    except Exception as exc:                      # pragma: no cover - no microdata
        pytest.skip(f'{country} crop_disposition not buildable here: {exc}')
    assert valued.index.equals(default.index)
    assert set(default.columns) < set(valued.columns)
    assert set(valued.columns) - set(default.columns) == {
        'KgSource', 'ValuationSource', 'valuation_level', 'valuation_withheld'}
    for col in default.columns:
        known = default[col].notna()
        pd.testing.assert_series_equal(valued.loc[known, col], default.loc[known, col],
                                       check_dtype=False, obj=col)
        if col not in ('Quantity_kg', 'Value'):
            assert valued[col].isna().sum() == (~known).sum(), col
    keys = set(V.DERIVATION_KEYS.values())
    assert not keys & set((default.attrs.get(ATTRS_KEY) or {}).get(country, {}))
    assert keys & set(valued.attrs[ATTRS_KEY][country])
    none = valued['ValuationSource'] == 'none'
    assert (valued['valuation_withheld'].notna() == none).all()
    # A use is priced only by sales of its crop in its own state (never pooled).
    flat = valued.reset_index()
    crop = 'crop' if 'crop' in flat else 'j'
    key = lambda f: list(zip(f['t'].astype(str), f[crop].astype(str),
                             f['condition'].astype(str)))
    sales = flat[flat['use'].eq('sold') & flat['Response'].eq('reported')
                 & (flat['Value'] > 0) & (flat['Quantity'] > 0)]
    priced = flat[flat['ValuationSource'].isin([s for s in V.DERIVATION_KEYS if s != 'metric'])]
    assert len(priced) and set(key(priced)) <= set(key(sales))
    record = valued.attrs[V.ATTRS_KEY][country]
    # Counts are provisional until #2261 merges: say which state this is.
    from lsms_library import transformations
    if not hasattr(transformations, 'PRICE_IMPLIED_CATCH_ALL_UNITS'):
        assert '#2261' in record['catch_all_units']


@pytest.mark.requires_s3
def test_feature_forwards_valuation_and_carries_both_records():
    import lsms_library as ll
    from lsms_library import crop_disposition_uses as U
    with pytest.raises(V.CropValuationError):
        ll.Feature('crop_disposition')(['Mali'], valuation='median')
    try:
        df = ll.Feature('crop_disposition')(['Mali', 'Burkina_Faso'], valuation='sale_price')
    except Exception as exc:                      # pragma: no cover - no microdata
        pytest.skip(f'crop_disposition not buildable here: {exc}')
    assert sorted(df.attrs[V.ATTRS_KEY]) == ['Burkina_Faso', 'Mali']
    assert sorted(df.attrs[U.ATTRS_KEY]) == ['Burkina_Faso', 'Mali']
    assert {'KgSource', 'ValuationSource', 'valuation_level', 'valuation_withheld'} <= set(df.columns)
    plain = ll.Feature('crop_disposition')(['Mali'])
    assert V.ATTRS_KEY not in plain.attrs and 'ValuationSource' not in plain.columns
    assert sorted(plain.attrs[U.ATTRS_KEY]) == ['Mali']


# ---------------------------------------------------------------------------
# the gross-output check (ruling Q7 (a) with (i))
# ---------------------------------------------------------------------------

def use(i, crop, use_, q, u='Tas', *, value=None, kg=None, response='reported',
        finished=True, recorded=False):
    return dict(t=W, v='A', i=i, crop=crop, use=use_, Quantity=q, u=u, Quantity_kg=kg,
                Value=value, Response=response, harvest_finished=finished,
                harvest_recorded=recorded, ValuationSource='x')


def valued(rows):
    df = frame(rows)
    for col in ('harvest_finished', 'harvest_recorded'):
        df[col] = df[col].astype('boolean')
    df.attrs[V.ATTRS_KEY] = {'Mali': {}}
    return df


def test_the_check_refuses_what_it_cannot_judge():
    rows = [use('a', 'Mais', 'consumed', 1.0, value=1.0)]
    plain = valued(rows).drop(columns='ValuationSource')
    with pytest.raises(V.GrossOutputCheckError, match='valued frame'):
        V.gross_output_check(plain)
    no_flags = valued(rows).drop(columns=['harvest_finished', 'harvest_recorded'])
    with pytest.raises(V.GrossOutputCheckError, match='Q8-5'):
        V.gross_output_check(no_flags)


def test_a_gate_no_use_contributes_zero_and_never_makes_a_crop_partial():
    rows = [use('a', 'Mais', 'consumed', 5.0, value=50.0, kg=5.0),
            use('a', 'Mais', 'sold', 0.0, None, value=0.0, response='gate-no'),
            use('a', 'Mais', 'stored', 0.0, None, response='gate-no')]   # no Value: still 0
    got = V.gross_output_check(valued(rows)).loc[(W, 'a', 'Mais')]
    assert (got['parts'], got['parts_valued'], got['value_class']) == (1, 1, 'full')
    assert got['Value_total'] == 50.0 and got['Quantity_kg_total'] == 5.0
    assert got['Quantity_total'] == 5.0 and got['u_total'] == 'Tas'
    assert got['population'] == 'one-unit'


@pytest.mark.parametrize('response', ['coded', 'gate-yes-blank'])
def test_an_unknown_use_makes_the_totals_na_and_the_crop_never_full(response):
    rows = [use('a', 'Mais', 'consumed', 5.0, value=50.0, kg=5.0),
            use('a', 'Mais', 'sold', None, None, value=70.0, kg=3.0, response=response),
            use('a', 'Mais', 'stored', None, None, response=response)]
    got = V.gross_output_check(valued(rows)).loc[(W, 'a', 'Mais')]
    assert got['value_class'] == 'partial' and got['kg_class'] == 'partial'
    assert pd.isna(got['Value_total']) and pd.isna(got['Quantity_kg_total'])
    assert pd.isna(got['Quantity_total'])
    assert got['Value_known'] == 50.0          # the known part, a lower bound
    assert got['population'] == 'other'        # #2015's filter excludes it


def test_population_and_classes_from_the_served_flags():
    rows = [
        # one unit, valued
        use('one', 'Mais', 'consumed', 2.0, value=20.0), use('one', 'Mais', 'stored', 1.0, value=10.0),
        # two units: one valued, one not -> partial; the gap is 3 Kg
        use('multi', 'Mais', 'consumed', 2.0, value=20.0), use('multi', 'Mais', 'stored', 3.0, 'Kg'),
        # two units, nothing valued -> none
        use('none', 'Mais', 'consumed', 2.0), use('none', 'Mais', 'stored', 3.0, 'Kg', kg=3.0),
        use('rec', 'Mais', 'consumed', 2.0, value=1.0, recorded=True),
        use('unfin', 'Mais', 'consumed', 2.0, value=1.0, finished=False),
        use('blank', 'Mais', 'consumed', 2.0, value=1.0, finished=None),
        use('noline', 'Mais', 'consumed', 2.0, value=1.0, finished=None, recorded=None),
        use('contra', 'Mais', 'consumed', 2.0, value=1.0),
        use('contra', 'Mais', 'stored', 4.0, response='contradicts-gate'),
        use('zero', 'Mais', 'consumed', 0.0, None, value=0.0),
    ]
    out = V.gross_output_check(valued(rows)).droplevel(['t', 'crop'])
    assert out['population'].to_dict() == {
        'blank': 'other', 'contra': 'other', 'multi': 'multi-unit', 'none': 'multi-unit',
        'noline': 'other', 'one': 'one-unit', 'rec': 'other', 'unfin': 'other', 'zero': 'other'}
    assert out.loc['one', 'value_class'] == 'full' and out.loc['one', 'Value_total'] == 30.0
    assert out.loc['multi', 'value_class'] == 'partial' and pd.isna(out.loc['multi', 'Value_total'])
    assert out.loc['none', 'value_class'] == 'none' and out.loc['none', 'kg_class'] == 'partial'
    assert pd.isna(out.loc['contra', 'Value_total'])
    assert out.loc['zero', 'value_class'] == 'full' and out.loc['zero', 'Value_total'] == 0
    summary = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Mali'][W]
    multi = summary['multi-unit']
    assert multi['crops'] == 2 and multi['value_class'] == {'partial': 1, 'none': 1}
    assert multi['gap']['parts_unvalued'] == 3
    assert multi['gap']['unvalued_quantity_by_unit'] == {'Kg': 6.0, 'Tas': 2.0}
    assert multi['gap']['unvalued_kg'] == 3.0 and multi['gap']['unvalued_kg_share'] == 1.0
    assert summary['one-unit']['crops'] == 1


def test_the_one_unit_sum_is_compared_with_crop_productions_derived_harvest():
    rows = [use('a', 'Mais', 'consumed', 2.0, value=20.0), use('a', 'Mais', 'stored', 1.0, value=10.0),
            use('b', 'Mil', 'consumed', 2.0, value=20.0)]
    cp = pd.DataFrame([
        dict(t=W, i='a', crop='Mais', plot_id='P1', Quantity=3.0, u='Tas', Quantity_kg=None,
             Derivation='Mali::crop_production::harvest-from-dispositions'),
        dict(t=W, i='a', crop='Mais', plot_id='P2', Quantity=9.0, u='Tas', Quantity_kg=None,
             Derivation=None),
        dict(t=W, i='b', crop='Mil', plot_id='P1', Quantity=5.0, u='Tas', Quantity_kg=None,
             Derivation='Mali::crop_production::harvest-from-dispositions')]
    ).set_index(['t', 'i', 'crop', 'plot_id'])
    out = V.gross_output_check(valued(rows), cp).droplevel(['t', 'crop'])
    assert out.loc['a', 'derived_Quantity'] == 3.0 and bool(out.loc['a', 'matches_derived'])
    assert out.loc['b', 'derived_Quantity'] == 5.0 and not bool(out.loc['b', 'matches_derived'])
    one = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]['Mali'][W]['one-unit']
    assert (one['derived'], one['matches_derived']) == (2, 1)


FILTER_2015 = {"Mali": (4528, 1168, 3360), "Burkina_Faso": (6209, 2257, 3952)}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso'])
def test_the_check_on_the_served_frames(country):
    """#2015's population from the served flags; every one-unit crop's use sum
    is crop_production's derived harvest; the classes partition each population."""
    import lsms_library as ll
    c = ll.Country(country)
    try:
        cd = c.crop_disposition(valuation='sale_price')
        cp = c.crop_production(waves=['2021-22'])
    except Exception as exc:                      # pragma: no cover - no microdata
        pytest.skip(f'{country} not buildable here: {exc}')
    out = V.gross_output_check(cd, cp)
    pop = out['population'].value_counts()
    total, multi, one = FILTER_2015[country]
    assert (int(pop['multi-unit']) + int(pop['one-unit']), int(pop['multi-unit']),
            int(pop['one-unit'])) == (total, multi, one)
    ones = out[out['population'] == 'one-unit']
    assert ones['derived_Quantity'].notna().all()
    assert ones['matches_derived'].fillna(False).all()
    summary = out.attrs[V.GROSS_OUTPUT_ATTRS_KEY][country]['2021-22']
    for name in ('one-unit', 'multi-unit', 'other'):
        rec = summary[name]
        assert sum(rec['value_class'].values()) == rec['crops']
        assert rec['gap']['parts_unvalued'] == rec['parts'] - rec['parts_valued']
    with pytest.raises(V.GrossOutputCheckError):
        V.gross_output_check(ll.Country('Ethiopia').crop_disposition(valuation='sale_price'))


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso', 'Ethiopia'])
def test_derivation_inputs_join_to_the_served_rows(country):
    """Through the public route, the inputs of every valuation entry are exactly
    the served rows that entry stated, on the served frame's own index."""
    import lsms_library as ll
    c = ll.Country(country)
    try:
        valued = c.crop_disposition(valuation='sale_price')
    except Exception as exc:                      # pragma: no cover - no microdata
        pytest.skip(f'{country} not buildable here: {exc}')
    names = list(valued.index.names)
    stated = valued.attrs['derivations'][country]
    for source, key in V.DERIVATION_KEYS.items():
        got = c.derivation_inputs(key)
        column = 'KgSource' if source == 'metric' else 'ValuationSource'
        mine = got[got[column] == source].set_index(names)
        assert mine.index.is_unique, key
        assert len(mine) == stated.get(key, {}).get('rows', 0), key
        served = valued.loc[mine.index]
        assert (served[column] == source).all(), key
        np.testing.assert_allclose(served['Value'].to_numpy(dtype=float, na_value=np.nan),
                                   mine['Value'].to_numpy(dtype=float), equal_nan=True)


@pytest.mark.requires_s3
def test_a_one_wave_valued_call_is_the_slice_of_the_all_waves_call():
    import lsms_library as ll
    c = ll.Country('Ethiopia')
    try:
        full = c.crop_disposition(valuation='sale_price')
        one = c.crop_disposition(waves=['2015-16'], valuation='sale_price')
    except Exception as exc:                      # pragma: no cover - no microdata
        pytest.skip(f'Ethiopia not buildable here: {exc}')
    cols = ['Quantity_kg', 'Value', 'KgSource', 'ValuationSource', 'valuation_level',
            'valuation_withheld']
    sl = full[full.index.get_level_values('t') == '2015-16']
    pd.testing.assert_frame_equal(one[cols].sort_index(), sl[cols].sort_index())
    assert list(one.attrs[V.ATTRS_KEY]['Ethiopia']['waves']) == ['2015-16']

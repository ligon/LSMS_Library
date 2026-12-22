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
        row('k', 'consumed', None, None, response='coded')]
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


def test_valuation_inputs_returns_the_derived_rows():
    rows = sellers(12, price=5.0) + [row('h', 'consumed', 2.0, 'Tas')]
    V.value_disposition(FakeCountry(name='Testland'), frame(rows))
    got = V.valuation_inputs()
    mine = got[got['country'] == 'Testland']
    assert len(mine) == 1 and mine['ValuationSource'].iloc[0] == 'median_sale_unit'
    assert mine['valuation_price'].iloc[0] == 5.0 and mine['valuation_sales'].iloc[0] == 12
    assert got.attrs['id_converted'] is True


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

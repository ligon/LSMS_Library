"""``crop_disposition(valuation='sale_price')`` (issue 2015 stage 2).

Rulings of 2026-12-22: Q1 (a) an opt-in read-time valuation, the default frame
unchanged; Q2 (a) a use in a unit stating no mass gets #2261's price-implied
kilograms, state-matched and below a shipped or stated factor; Q4 (a) the ladder
v -> District -> Region -> national at 10 sales, a thinner national median
under its own key; Q6 (a)/(b) a flagged use is not valued, a flagged sale and
an F4 sack sale do not donate.  States are never pooled (Q3 refused); a
food-purchase rung is refused (Q5).  Q8-1: kilograms from a factor table only
the caller passes (``shipped_factors=``); Q8-4: Ethiopia's section 12 sales of
W1-W3 donate, and add no rows.
"""
import json
import subprocess
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import crop_valuation as V
from lsms_library.country import _check_table_kwargs
from tests.served_data import held as _held

INDEX = ['t', 'v', 'i', 'crop', 'use']
W = '2021-22'


def test_a_served_call_skips_only_for_a_source_not_held():
    with pytest.raises(pytest.skip.Exception, match='not held'):
        with _held('Mali crop_disposition'):
            raise FileNotFoundError('Data/s16d_me_mli2021.dta')
    # A skip is a BaseException, so pytest.raises(type(exc)) would let a widened
    # helper's skip through as this test's own skip: catch it and fail.
    for exc in (ZeroDivisionError('injected'), V.DonorOverlapError('counted twice'),
                V.DonorDerivationMissingError('no Derivation'), RuntimeError('rebuild failed'),
                KeyError('Value'), PermissionError('read-only root'),
                subprocess.CalledProcessError(2, 'make')):
        try:
            with _held('Mali crop_disposition'):
                raise exc
        except pytest.skip.Exception:
            pytest.fail(f'{type(exc).__name__} was read as a source not held')
        except type(exc):
            pass
        else:                                     # pragma: no cover
            pytest.fail(f'{type(exc).__name__} was swallowed')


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


def test_a_district_code_in_two_regions_is_two_cells():
    """Review 889c06b8 (mutant A): District is keyed with its Region, so one
    District code under two Regions does not pool.  No served country repeats
    a District across Regions today; this holds the rule."""
    geo = _geo({'A': ('R1', 'D1'), 'B': ('R2', 'D1')})
    rows = sellers(12, price=20.0, v='B') + [row('h1', 'consumed', 3.0, 'Tas', v='A')]
    h1 = value(V.value_disposition(FakeCountry(geo=geo), frame(rows)), 'h1', 'consumed')
    assert (h1['ValuationSource'], h1['valuation_level']) == ('median_sale_unit', 'national')
    same = _geo({'A': ('R2', 'D1'), 'B': ('R2', 'D1')})
    h1 = value(V.value_disposition(FakeCountry(geo=same), frame(rows)), 'h1', 'consumed')
    assert h1['valuation_level'] == 'District'


def test_clusters_missing_their_geography_do_not_pool():
    """Review 889c06b8 (mutant B): a cluster with no Region or District, or
    not in cluster_features at all, shares no cell above v with any other."""
    rows = sellers(12, price=20.0, v='B') + [row('h1', 'consumed', 3.0, 'Tas', v='A')]
    for geo in (_geo({'A': (None, None), 'B': (None, None)}),
                _geo({'C': ('R1', 'D1')})):
        h1 = value(V.value_disposition(FakeCountry(geo=geo), frame(rows)), 'h1', 'consumed')
        assert (h1['ValuationSource'], h1['valuation_level']) == ('median_sale_unit', 'national')


def test_an_empty_frame_gets_the_valued_columns_and_reads_nothing():
    """A valued call on a wave subset with no rows serves the columns a valued
    frame has, typed alike (review 889c06b8, non-blocking 7)."""
    rows = sellers(12, price=20.0) + [row('h1', 'consumed', 3.0, 'Tas')]
    full = V.value_disposition(FakeCountry(), frame(rows))
    empty = frame(rows).iloc[0:0]

    class ReadsNothing(EthiopiaWhoseReadFails):
        def _valuation_geo(self, waves=None, rungs=None, table='food_expenditures'):
            raise AssertionError('an empty frame reads no geography')

    country = ReadsNothing(None)
    got = V.value_disposition(country, empty)
    assert country.asked == []                    # no donor table read
    assert list(got.columns) == list(full.columns) and got.index.names == full.index.names
    assert got.dtypes.astype(str).to_dict() == full.dtypes.astype(str).to_dict()
    assert len(got) == 0
    rec = got.attrs[V.ATTRS_KEY]['Ethiopia']
    assert rec['waves'] == {} and rec['extra_sale_donors'] is None
    json.dumps(got.attrs[V.ATTRS_KEY])
    # The gross-output check reads the record's country: not built, not refused.
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        checked = V.gross_output_check(got)
    assert len(checked) == 0 and 'Ethiopia' in checked.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]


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


def test_the_shipped_factors_gate():
    table = pd.DataFrame({'u': ['Tas'], 'KgFactor': [2.5]}).set_index('u')
    got = _check_table_kwargs('crop_disposition', valuation='sale_price', shipped_factors=table)
    assert got['shipped_factors'] is table
    assert _check_table_kwargs('crop_disposition')['shipped_factors'] is None
    with pytest.raises(TypeError, match="valuation="):
        _check_table_kwargs('crop_disposition', shipped_factors=table)
    with pytest.raises(TypeError, match="only 'crop_disposition'"):
        _check_table_kwargs('crop_production', shipped_factors=table)
    with pytest.raises(V.CropValuationError, match='KgFactor'):
        _check_table_kwargs('crop_disposition', valuation='sale_price',
                            shipped_factors={'Tas': 2.5})


def test_a_shipped_factor_serves_kilograms_only_when_passed():
    """Ruling Q8-1: the caller's table, under its own KgSource, never by default.
    It outranks a stated mass, as in harvest_kg."""
    rows = (sellers(12, price=2.0, u='Kg', kg_each=1.0)
            + [row('h1', 'stored', 4.0, 'Tas'), row('h2', 'stored', 1.0, 'Sac (50 Kg)')])
    geo = _geo({'A': ('R1', 'D1')})
    plain = V.value_disposition(FakeCountry(geo=geo), frame(rows))
    assert value(plain, 'h1', 'stored')['KgSource'] == 'none'
    assert value(plain, 'h2', 'stored')['KgSource'] == 'metric'
    assert plain.attrs[V.ATTRS_KEY]['Mali']['shipped_factors'].startswith('not passed')
    table = pd.DataFrame({'crop': ['Mais', 'Mais'], 'u': ['Tas', 'Sac (50 Kg)'],
                          'KgFactor': [2.5, 45.0], 'Source': ['WB', 'WB']}
                         ).set_index(['crop', 'u'])
    out = V.value_disposition(FakeCountry(geo=geo), frame(rows), shipped_factors=table)
    h1 = value(out, 'h1', 'stored')
    assert h1['KgSource'] == 'shipped' and h1['Quantity_kg'] == 10.0
    assert (h1['ValuationSource'], h1['Value']) == ('median_sale_kg', 20.0)
    h2 = value(out, 'h2', 'stored')
    assert h2['KgSource'] == 'shipped' and h2['Quantity_kg'] == 45.0
    record = out.attrs[V.ATTRS_KEY]['Mali']
    assert record['shipped_factors'] == {
        'rows_offered': 2, 'rows_rejected_by_screen': 0, 'rows_served': 2,
        'extra_sale_donors_served': 0, 'table_digest': V.factor_table_digest(table, 'Mali')}
    import json
    json.dumps(out.attrs[V.ATTRS_KEY])                # the record stays JSON
    assert record['waves'][W]['kg']['shipped'] == 2
    from lsms_library.derivations import ATTRS_KEY
    assert out.attrs[ATTRS_KEY]['Mali'][V.DERIVATION_KEYS['shipped']]['rows'] == 2
    inputs = V.valuation_inputs(country='Mali')
    assert set(inputs.loc[inputs['KgSource'] == 'shipped', 'i']) == {'h1', 'h2'}


def test_a_shipped_table_that_cannot_join_is_refused_or_named():
    rows = sellers(12, price=2.0, u='Kg', kg_each=1.0) + [row('h1', 'stored', 4.0, 'Tas')]
    no_unit = pd.DataFrame({'crop': ['Mais'], 'KgFactor': [2.5]}).set_index('crop')
    with pytest.raises(V.CropValuationError, match="'u'"):
        V.value_disposition(FakeCountry(), frame(rows), shipped_factors=no_unit)
    from lsms_library.transformations import ShippedFactorWarning
    other = pd.DataFrame({'u': ['Calabash'], 'KgFactor': [2.5]}).set_index('u')
    with pytest.warns(ShippedFactorWarning, match='matched 0'):
        out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=other)
    assert value(out, 'h1', 'stored')['KgSource'] == 'none'
    assert out.attrs[V.ATTRS_KEY]['Mali']['shipped_factors']['rows_offered'] == 0
    # A table keyed on country that names no row for this one offers it nothing,
    # silently: Feature hands every country the same table.
    import warnings
    elsewhere = pd.DataFrame({'country': ['Burkina_Faso'], 'u': ['Tas'], 'KgFactor': [2.5]})
    with warnings.catch_warnings():
        warnings.simplefilter('error', ShippedFactorWarning)
        out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=elsewhere)
    assert value(out, 'h1', 'stored')['KgSource'] == 'none'
    assert 'no row for country' in out.attrs[V.ATTRS_KEY]['Mali']['shipped_factors']['note']
    mine = elsewhere.assign(country='Mali')
    out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=mine)
    assert value(out, 'h1', 'stored')['KgSource'] == 'shipped'
    # A table keyed on j (Ethiopia's spelling) joins Mali's crop axis too: on
    # the crop, not on the unit alone (another crop's Tas weighs 9 kg).
    as_j = pd.DataFrame({'j': ['Mais', 'Riz'], 'u': ['Tas', 'Tas'], 'KgFactor': [2.5, 9.0]})
    with warnings.catch_warnings():
        warnings.simplefilter('error', ShippedFactorWarning)
        out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=as_j)
    assert value(out, 'h1', 'stored')['Quantity_kg'] == 10.0


def test_a_condition_keyed_table_matches_a_missing_state_as_na():
    """As harvest_kg reads it: a NA key matches NA and only NA."""
    rows = (sellers(12, price=2.0, u='Kg', kg_each=1.0, condition=None)
            + [row('h1', 'stored', 4.0, 'Tas', condition=None),
               row('h2', 'stored', 4.0, 'Tas', condition='Epis')])
    table = pd.DataFrame({'u': ['Tas'], 'condition': [np.nan], 'KgFactor': [3.0]})
    out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=table)
    h1 = value(out, 'h1', 'stored')
    assert h1['KgSource'] == 'shipped' and h1['Quantity_kg'] == 12.0
    assert value(out, 'h2', 'stored')['KgSource'] == 'none'


class EthiopiaLike(FakeCountry):
    """A FakeCountry whose crop_production serves section 12 sales (Q8-4)."""

    def __init__(self, crop_production, **kw):
        super().__init__(name='Ethiopia', **kw)
        self._cp = crop_production
        self.asked = []

    def crop_production(self, waves=None):
        self.asked.append(waves)
        return self._cp


E1 = '2013-14'


def eth_row(i, use, q, u='Kg', *, crop='Avocado', v='A', value=None, t=E1):
    return dict(t=t, v=v, i=i, crop=crop, use=use, Quantity=q, u=u, condition=None,
                Quantity_kg=None, Value=value, Response='reported',
                source_variable='x')


#: The key crop_production stamps on every row holding a section 12 sale.
S12 = 'Ethiopia::crop_production::sect12-sale-period'
#: The key on a section 9 row holding a section 11 sale.
S11 = 'Ethiopia::crop_production::hh-crop-sale-single-row'


def s12(n, *, price, crop='Avocado', u='Kg', start=0, t=E1, obs='reported:s12:1:', v='A',
        key=S12, plot='Farm-level', unit_sold=None, hh=None, quantity=1.0, **more):
    """n keyed section 12 sales of *quantity* units at *price* a unit.  ``u`` is
    the row's harvest unit, ``unit_sold`` (default ``u``) the sale's, ``hh``
    (default ``p<k>``) the household; *more* overrides or adds columns.  The
    harvest is 8 units and never the sale's quantity, so a donor read from the
    harvest is priced wrongly (PR #2314 review, N4)."""
    return [dict(t=t, i=hh or f'p{start + k}', v=v, plot_id=plot, j=crop, u=u,
                 production_obs=f'{obs}{start + k}', Quantity=8.0, Quantity_sold=quantity,
                 Unit_sold=u if unit_sold is None else unit_sold, Value_sold=price * quantity,
                 Derivation=key, **more) for k in range(n)]


def cp_frame(rows):
    df = pd.DataFrame(rows)
    for col in ('Quantity', 'Quantity_sold', 'Value_sold'):
        df[col] = df[col].astype('Float64')
    if 'Derivation' in df:
        df['Derivation'] = df['Derivation'].astype('string')
    return df.set_index(['i', 't', 'v', 'plot_id', 'j', 'u', 'production_obs'])


def eth_frame(rows):
    df = pd.DataFrame(rows)
    for col in ('Quantity', 'Quantity_kg', 'Value'):
        df[col] = df[col].astype('Float64')
    for col in ('u', 'condition', 'Response', 'source_variable'):
        df[col] = df[col].astype('string')
    return df.set_index(INDEX)


def test_section_12_sales_donate_and_add_no_rows():
    """Ruling Q8-4.  A crop section 11 never sold is priced from section 12's
    sales; a section 11 line in crop_production is not read twice; the served
    index is the table's own."""
    cp = cp_frame(s12(12, price=4.0)
                  + s12(5, price=999.0, obs='reported:s11:1:', start=50, key=None))
    country = EthiopiaLike(cp, geo=pd.DataFrame(
        [dict(t=E1, v='A', Region='R1', District='D1')]).set_index(['t', 'v']))
    rows = [eth_row('h1', 'consumed', 3.0), eth_row('h2', 'stored', 2.0, t='2018-19')]
    df = eth_frame(rows)
    out = V.value_disposition(country, df)
    assert out.index.equals(df.index)
    assert country.asked == [[E1]]                  # donor waves the call serves only
    h1 = value(out, 'h1', 'consumed', crop='Avocado')
    assert (h1['ValuationSource'], h1['valuation_level'], h1['Value']) == (
        'median_sale_unit', 'v', 12.0)
    assert value(out, 'h2', 'stored', crop='Avocado')['valuation_withheld'] == 'no_sale_of_crop'
    rec = out.attrs[V.ATTRS_KEY]['Ethiopia']
    extra = rec['extra_sale_donors']
    assert extra['name'] == 'section_12_sales' and extra['waves_read'] == [E1]
    assert extra['waves'][E1]['sales_priced'] == 12 and extra['waves'][E1]['per_unit'] == 12
    assert rec['waves'][E1]['donors']['sales_priced'] == 0   # the table's own sales
    # A shipped table gives the donors kilograms too; the record counts the
    # served rows it offered apart from them.
    table = pd.DataFrame({'u': ['Kg'], 'KgFactor': [1.0]})
    shipped = V.value_disposition(country, df, shipped_factors=table)
    got = shipped.attrs[V.ATTRS_KEY]['Ethiopia']['shipped_factors']
    assert (got['rows_offered'], got['rows_served'], got['extra_sale_donors_served']) == (2, 2, 12)
    # Without them, the crop was never sold; the unkeyed donor wave warns (F2).
    with pytest.warns(V.DonorSalesMissingWarning, match=f'row of {E1} carries'):
        alone = V.value_disposition(
            EthiopiaLike(cp_frame(s12(1, price=1.0, obs='x:', key=None)), geo=None), df)
    assert value(alone, 'h1', 'consumed', crop='Avocado')['valuation_withheld'] == 'no_sale_of_crop'


def test_a_section_12_sale_on_its_section_9_row_donates_by_its_key():
    """Review 889c06b8 (B1).  crop_production serves a section 12 sale on the
    crop's one section 9 row (reported:crop_code:) as well as on a row of its
    own (reported:s12:), and both carry sect12-sale-period: the donors are the
    keyed rows, read as one member of a '+'-joined Derivation.  A section 9 row
    holding a section 11 sale carries no such key and does not donate; a row
    carrying both, or a keyed reported:s11: row, would count a sale twice and
    raises."""
    window = 'Ethiopia::crop_production::permanent-crop-12-month-window'
    attached = (s12(6, price=4.0, obs='reported:crop_code:7', plot='p_1_1')
                + s12(6, price=4.0, obs='reported:crop_code:7', plot='p_1_1', start=6,
                      key=f'{window}+{S12}'))
    own11 = s12(30, price=999.0, obs='reported:crop_code:7', plot='p_1_2', start=50, key=S11)
    rows = [eth_row('h1', 'consumed', 3.0)]
    out = V.value_disposition(EthiopiaLike(cp_frame(attached + own11)), eth_frame(rows))
    h1 = value(out, 'h1', 'consumed', crop='Avocado')
    assert (h1['ValuationSource'], h1['Value']) == ('median_sale_unit', 12.0)
    extra = out.attrs[V.ATTRS_KEY]['Ethiopia']['extra_sale_donors']
    assert extra['waves'][E1]['sales_priced'] == 12
    assert S12 in extra['source']
    # The prefix rule this replaces would have read none of them.
    prefix = [r for r in attached if r['production_obs'].startswith('reported:s12:')]
    assert prefix == []
    for bad in (s12(1, price=4.0, obs='reported:crop_code:7', key=f'{S11}+{S12}'),
                s12(1, price=4.0, obs='reported:s11:3:', key=S12)):
        with pytest.raises(V.DonorOverlapError, match='counted twice'):
            V.value_disposition(EthiopiaLike(cp_frame(attached + bad)), eth_frame(rows))
    assert not issubclass(V.DonorOverlapError, (ValueError, RuntimeError, KeyError))


def test_a_section_12_donor_table_without_derivation_is_refused():
    """The donors are chosen by their key, so a crop_production frame with no
    Derivation column cannot say which rows they are; it is refused rather than
    read as no donors."""
    cp = cp_frame(s12(12, price=4.0)).drop(columns='Derivation')
    rows = [eth_row('h1', 'consumed', 2.0)]
    with pytest.raises(V.DonorDerivationMissingError, match='no Derivation'):
        V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
    assert not issubclass(V.DonorDerivationMissingError, (ValueError, RuntimeError, KeyError))


def test_the_donor_keys_are_the_ones_ethiopia_registers_and_stamps():
    """EXTRA_SALE_DONORS names crop_production's keys by string.  A renamed key
    upstream would leave every donor unread, so both keys must be registered in
    Ethiopia's derivations.yml, and the section 12 key must be the one
    ethiopia.py stamps (read as text: a country module reads data on import)."""
    # lsms_library.derivations (the attribute) is the public function, not the module.
    from lsms_library.derivations import derivation_records
    from lsms_library.paths import countries_root
    spec = V.EXTRA_SALE_DONORS['Ethiopia']
    registered = derivation_records('Ethiopia')
    for key in (spec['derivation_key'], *spec['own_sale_keys']):
        assert key in registered, key
    source = (countries_root() / 'Ethiopia' / '_' / 'ethiopia.py').read_text()
    assert f"SECT12_SALE_DERIVATION = '{spec['derivation_key']}'" in source
    assert f"HH_CROP_SALE_SINGLE_ROW = '{spec['own_sale_keys'][0]}'" in source


def test_a_section_12_donor_is_priced_in_its_sale_unit_not_its_harvest_unit():
    """PR #2287 review, F3.  A section 12 donor's unit is ``Unit_sold``, not
    the harvest ``u`` of the row it is served on; they differ on 1,560 of the
    2,608 W3 donors.  Twelve Avocado sales in Sack on rows harvested in Kg
    price a use in Sack, and give a use in Kg no price per Kg."""
    cp = cp_frame(s12(12, price=4.0, u='Kg', unit_sold='Sack'))
    rows = [eth_row('h1', 'consumed', 3.0, u='Sack'), eth_row('h2', 'stored', 2.0, u='Kg')]
    out = V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
    h1 = value(out, 'h1', 'consumed', crop='Avocado')
    assert (h1['ValuationSource'], h1['Value']) == ('median_sale_unit', 12.0)
    h2 = value(out, 'h2', 'stored', crop='Avocado')
    assert h2['ValuationSource'] == 'none' and pd.isna(h2['Value'])
    extra = out.attrs[V.ATTRS_KEY]['Ethiopia']['extra_sale_donors']['waves'][E1]
    assert (extra['per_unit'], extra['per_kg']) == (12, 0)


def test_a_households_own_section_12_sale_prices_its_own_use():
    """PR #2287 review, F3.  A section 12 donor keeps its household, so it can
    serve that household's own-sale rung.  Served data never reach this: no
    use is of a crop its household sold in section 12, since
    ``ethiopia._attach_sect12_sales`` uses no section 12 line whose holder and
    crop are in section 11.  h1's own sale, at 7 a Kg, prices its use; h2's
    use gets the median of the twelve sales, 4 a Kg."""
    cp = cp_frame(s12(11, price=4.0) + s12(1, price=7.0, hh='h1', start=11))
    rows = [eth_row('h1', 'consumed', 3.0), eth_row('h2', 'consumed', 3.0)]
    out = V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
    h1 = value(out, 'h1', 'consumed', crop='Avocado')
    assert (h1['ValuationSource'], h1['Value']) == ('own_sale_unit', 21.0)
    h2 = value(out, 'h2', 'consumed', crop='Avocado')
    assert (h2['ValuationSource'], h2['Value']) == ('median_sale_unit', 12.0)


def _donor_warnings(caught):
    return [str(w.message) for w in caught if issubclass(w.category, V.DonorSalesMissingWarning)]


def test_a_served_donor_wave_with_no_keyed_row_warns():
    """PR #2287 review, F2.  A donor wave the call serves in which no
    crop_production row carries the section 12 key (an unkeyed frame, or no
    rows at all) warns, naming the wave, and is valued from crop_disposition's
    own sales.  With two donor waves served and one keyed, only the bare one is
    named.  Keyed rows in every served donor wave, or a call serving no donor
    wave (which reads nothing), never warn."""
    E3 = '2015-16'
    rows = [eth_row('h1', 'consumed', 3.0), eth_row('h2', 'consumed', 3.0, t=E3)]
    keyed = cp_frame(s12(12, price=4.0))
    unkeyed = cp_frame(s12(12, price=4.0, key=None))
    for cp in (unkeyed, keyed.iloc[0:0]):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            out = V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
        got = _donor_warnings(caught)
        assert len(got) == 1 and f'row of {E1}, {E3} carries {S12}' in got[0], got
        for i in ('h1', 'h2'):
            assert value(out, i, 'consumed', crop='Avocado')['valuation_withheld'] == 'no_sale_of_crop'
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        out = V.value_disposition(EthiopiaLike(keyed), eth_frame(rows))
    got = _donor_warnings(caught)
    assert len(got) == 1 and f'row of {E3} carries' in got[0] and f'row of {E1}' not in got[0], got
    assert value(out, 'h1', 'consumed', crop='Avocado')['ValuationSource'] == 'median_sale_unit'
    with warnings.catch_warnings():
        warnings.simplefilter('error', V.DonorSalesMissingWarning)
        V.value_disposition(EthiopiaLike(keyed), eth_frame(rows[:1]))
        country = EthiopiaLike(unkeyed)
        V.value_disposition(country, eth_frame([eth_row('h3', 'stored', 2.0, t='2018-19')]))
    assert country.asked == []                    # 2018-19 is no donor wave: nothing read
    assert issubclass(V.DonorSalesMissingWarning, UserWarning)


@pytest.mark.parametrize('lost', ['Value_sold', 'Quantity_sold', 'Unit_sold'])
def test_a_served_donor_wave_whose_keyed_rows_lost_the_sale_warns(lost):
    """PR #2314 review, N3.  Keyed rows that no longer hold a quantity, a value
    and a unit donate nothing, and look like a wave with no outside sales.
    Emptied or absent, the lost column is warned about once, naming the wave;
    a wave with one usable donor left does not warn."""
    E3 = '2015-16'
    rows = [eth_row('h1', 'consumed', 3.0), eth_row('h2', 'consumed', 3.0, t=E3)]
    good, bad = s12(12, price=4.0), s12(12, price=4.0, t=E3)
    emptied = cp_frame(good + [{**r, lost: None} for r in bad])
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        V.value_disposition(EthiopiaLike(emptied), eth_frame(rows))
    got = _donor_warnings(caught)
    assert len(got) == 1 and f'row of {E3} carrying {S12} has' in got[0], got
    assert f'row of {E1}' not in got[0]
    gone = cp_frame(good + bad).drop(columns=lost)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        V.value_disposition(EthiopiaLike(gone), eth_frame(rows))
    got = _donor_warnings(caught)
    assert len(got) == 1 and f'row of {E1}, {E3} carrying' in got[0], got
    one_left = cp_frame(good + bad[:1] + [{**r, lost: None} for r in bad[1:]])
    with warnings.catch_warnings():
        warnings.simplefilter('error', V.DonorSalesMissingWarning)
        V.value_disposition(EthiopiaLike(one_left), eth_frame(rows))


def test_an_unkeyed_wave_and_an_unusable_one_share_one_warning():
    E2, E3 = '2015-16', '2011-12'
    rows = [eth_row('h1', 'consumed', 3.0), eth_row('h2', 'consumed', 3.0, t=E2),
            eth_row('h3', 'consumed', 3.0, t=E3)]
    cp = cp_frame(s12(12, price=4.0) + s12(2, price=4.0, t=E2, key=None)
                  + s12(2, price=4.0, t=E3, unit_sold='Unknown'))
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
    got = _donor_warnings(caught)
    assert len(got) == 1, got
    assert f'row of {E2} carries {S12}' in got[0] and f'row of {E3} carrying {S12}' in got[0]


def test_a_section_12_donor_keeps_the_state_it_was_sold_in():
    """PR #2314 review, N4.  Ethiopia records no crop state, so no served row
    shows this: a donor's ``Condition_sold`` is its state, and it prices only a
    use in that state."""
    cp = cp_frame(s12(12, price=4.0, Condition_sold='Dry'))
    rows = [{**eth_row('h1', 'consumed', 3.0), 'condition': 'Dry'},
            {**eth_row('h2', 'consumed', 3.0), 'condition': 'Fresh'}]
    out = V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
    assert value(out, 'h1', 'consumed', crop='Avocado')['Value'] == 12.0
    h2 = value(out, 'h2', 'consumed', crop='Avocado')
    assert pd.isna(h2['Value']) and h2['valuation_withheld'] == 'no_sale_in_state'


def test_a_section_12_donors_quantity_is_the_sales_not_the_harvests():
    """PR #2314 review, N4: 5 units sold for 20 price a unit at 4, not 20 / 8."""
    cp = cp_frame(s12(12, price=4.0, quantity=5.0))
    out = V.value_disposition(EthiopiaLike(cp), eth_frame([eth_row('h1', 'consumed', 3.0)]))
    assert value(out, 'h1', 'consumed', crop='Avocado')['Value'] == 12.0


class EthiopiaWhoseReadFails(EthiopiaLike):
    """crop_production cannot be read (a missing blob, a strict lever)."""

    def crop_production(self, waves=None):
        self.asked.append(waves)
        raise FileNotFoundError('crop_production blob not held')


def test_a_failed_donor_read_raises_and_is_not_read_as_no_donors():
    """A failure must not read as absence (GH #1546): when the donor table
    cannot be read, the valued call fails; it does not go on without the
    section 12 sales.  A call serving no donor wave never reads it."""
    country = EthiopiaWhoseReadFails(None)
    with pytest.raises(FileNotFoundError):
        V.value_disposition(country, eth_frame([eth_row('h1', 'consumed', 3.0)]))
    out = V.value_disposition(country, eth_frame([eth_row('h2', 'stored', 2.0, t='2018-19')]))
    assert country.asked == [[E1]]
    assert out.attrs[V.ATTRS_KEY]['Ethiopia']['extra_sale_donors'] is None


def test_a_section_12_sale_site_q_flags_donates_nothing():
    cp = cp_frame(s12(35, price=10.0) + [dict(
        t=E1, i='hx', v='A', plot_id='Farm-level', j='Avocado', u='Kg',
        production_obs='reported:s12:9:9', Quantity=1.0, Quantity_sold=1.0,
        Unit_sold='Kg', Value_sold=1e12, Derivation=S12)])
    rows = [eth_row('hx', 'consumed', 1.0)]
    out = V.value_disposition(EthiopiaLike(cp), eth_frame(rows))
    hx = value(out, 'hx', 'consumed', crop='Avocado')
    assert hx['ValuationSource'] == 'median_sale_unit' and hx['Value'] == 10.0
    extra = out.attrs[V.ATTRS_KEY]['Ethiopia']['extra_sale_donors']['waves'][E1]
    assert extra['excluded_site_q'] == 1 and extra['sales_priced'] == 36
    import json
    json.dumps(out.attrs[V.ATTRS_KEY])                # the record stays JSON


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


def _implied(use_unit='Tas', use_state='Grain', *, kg_state='Grain', tas_state='Grain',
             tas_unit='Tas'):
    """Six sales at 100 a kilogram, six at 250 a Tas: a Tas weighs 2.5 kg."""
    return (sellers(6, price=100.0, u='Kg', condition=kg_state)
            + sellers(6, price=250.0, u=tas_unit, condition=tas_state, start=6)
            + [row('h1', 'consumed', 4.0, use_unit, condition=use_state)])


def _implied_record(out, name='Mali'):
    return out.attrs[V.ATTRS_KEY][name]['price_implied_kg']['waves'].get(W, {})


def test_a_use_in_a_massless_unit_gets_price_implied_kilograms():
    """Ruling Q2 (a): #2261's rung, state-matched, on a use only."""
    rows = _implied() + [row('h2', 'sold', 2.0, 'Kg', value=240.0),
                         row('h2', 'consumed', 4.0, 'Tas')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    h1 = value(out, 'h1', 'consumed')
    assert h1['KgSource'] == 'price_implied' and h1['Quantity_kg'] == pytest.approx(10.0)
    # its value is still the per-unit one (no 10-sale cell, so the thin rung)
    assert (h1['ValuationSource'], h1['Value']) == ('median_sale_unit_thin', 1000.0)
    # the kilograms open the household's own price per kilogram (Q4's order)
    h2 = value(out, 'h2', 'consumed')
    assert h2['KgSource'] == 'price_implied'
    assert (h2['ValuationSource'], h2['Value']) == ('own_sale_kg', pytest.approx(1200.0))
    # a sale is never given price-implied kilograms
    assert (out.xs('sold', level='use').loc[lambda d: d['u'] == 'Tas', 'KgSource']
            == 'none').all()
    assert _implied_record(out) == {'asked': 2, 'served': {'t,j,state,u': 2},
                                    'refused': {}, 'no_offer': 0}
    json.dumps(out.attrs[V.ATTRS_KEY])
    from lsms_library.derivations import ATTRS_KEY
    assert out.attrs[ATTRS_KEY]['Mali'][V.DERIVATION_KEYS['price_implied']]['rows'] == 2
    got = V.valuation_inputs(country='Mali').set_index('i').loc['h1']
    assert got['kg_price_rung'] == 't,j,state,u'
    assert (got['kg_price_implied'], got['kg_price_unit_price'], got['kg_price_kg_price'],
            got['kg_price_n_unit']) == (2.5, 250.0, 100.0, 6)
    assert got['kg_price_n_kg'] == 7


def test_price_implied_ranks_below_a_shipped_factor_and_a_stated_mass():
    rows = _implied() + [row('h3', 'consumed', 4.0, 'Sac (50 Kg)')]
    table = pd.DataFrame({'u': ['Tas'], 'KgFactor': [3.0]}).set_index('u')
    out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=table)
    h1 = value(out, 'h1', 'consumed')
    assert h1['KgSource'] == 'shipped' and h1['Quantity_kg'] == 12.0
    assert value(out, 'h3', 'consumed')['KgSource'] == 'metric'
    assert _implied_record(out) == {}                 # nothing was left to ask about
    # a shipped offer the screen refused is mass evidence: never replaced
    table = pd.DataFrame({'u': ['Tas'], 'KgFactor': [1000.0]}).set_index('u')
    out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=table)
    assert value(out, 'h1', 'consumed')['KgSource'] == 'none'
    assert _implied_record(out) == {'asked': 1, 'served': {},
                                    'refused': {'refused_evidence': 1}, 'no_offer': 0}


def test_price_implied_kilograms_never_pool_crop_states():
    """Ruling Q3 (a): the rung's t,j,u cell pools states, so it serves only a
    crop whose use and sales record none."""
    rows = _implied('Tas', 'Epi', kg_state='Epi') + [
        row('h2', 'consumed', 4.0, 'Tas', condition='Grain'),
        row('h3', 'consumed', 4.0, 'Tas', condition=None)]
    out = V.value_disposition(FakeCountry(), frame(rows))
    for i in ('h1', 'h2', 'h3'):
        assert value(out, i, 'consumed')['KgSource'] == 'none'
    assert _implied_record(out) == {'asked': 3, 'served': {},
                                    'refused': {'state_pooled': 3}, 'no_offer': 0}
    stateless = [{**r, 'condition': None} for r in _implied()]
    out = V.value_disposition(FakeCountry(), frame(stateless))
    h1 = value(out, 'h1', 'consumed')
    assert h1['KgSource'] == 'price_implied' and h1['Quantity_kg'] == pytest.approx(10.0)
    assert _implied_record(out)['served'] == {'t,j,u': 1}


def test_price_implied_refuses_the_catch_all_unit():
    out = V.value_disposition(FakeCountry(), frame(_implied('Autre', tas_unit='Autre')))
    h1 = value(out, 'h1', 'consumed')
    assert h1['KgSource'] == 'none'
    assert h1['valuation_withheld'] == 'unit_catch_all_no_kg'
    assert _implied_record(out)['refused'] == {'catch_all': 1}


def test_a_sale_read_only_for_its_price_joins_no_shipped_table():
    """A sale with its own kilograms enters the price-implied frame as a sale
    only: a shipped table matching only such sales still matches nothing."""
    from lsms_library.transformations import ShippedFactorWarning
    rows = (sellers(6, price=100.0, u='Kg', kg_each=1.0)
            + sellers(6, price=250.0, u='Tas', kg_each=2.5, start=6)
            + [row('h1', 'consumed', 4.0, 'Panier')])
    table = pd.DataFrame({'u': ['Tas'], 'KgFactor': [2.5]}).set_index('u')
    with pytest.warns(ShippedFactorWarning, match='matched 0'):
        out = V.value_disposition(FakeCountry(), frame(rows), shipped_factors=table)
    assert out.attrs[V.ATTRS_KEY]['Mali']['shipped_factors']['rows_offered'] == 0
    assert _implied_record(out) == {'asked': 1, 'served': {}, 'refused': {}, 'no_offer': 1}


def test_an_f4_sale_weighs_no_unit():
    """The F4 sacks' price per kilogram (barred as a donor, Q6 (b)) is not the
    rung's kilogram price either: without them there is no kilogram side."""
    rows = [row(f'f{k}', 'sold', 6.0, 'Sac (100 Kg)', value=1200.0, kg=100.0)
            for k in range(10)]
    rows += sellers(6, price=250.0, u='Tas', start=20)
    rows += [row('h1', 'consumed', 4.0, 'Tas')]
    out = V.value_disposition(FakeCountry(), frame(rows))
    assert value(out, 'h1', 'consumed')['KgSource'] == 'none'
    assert _implied_record(out) == {'asked': 1, 'served': {}, 'refused': {}, 'no_offer': 1}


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
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso', 'Ethiopia', 'Uganda'])
def test_a_valued_call_changes_no_default_value(country):
    import lsms_library as ll
    from lsms_library.derivations import ATTRS_KEY
    c = ll.Country(country)
    with _held(f'{country} crop_disposition'), warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        default = c.crop_disposition()
        valued = c.crop_disposition(valuation='sale_price')
    # Every donor wave served has keyed rows (F2): Ethiopia W1-W3 do not warn.
    assert not [w for w in caught if issubclass(w.category, V.DonorSalesMissingWarning)]
    assert valued.index.equals(default.index)
    assert set(default.columns) < set(valued.columns)
    assert set(valued.columns) - set(default.columns) == {
        'KgSource', 'ValuationSource', 'valuation_level', 'valuation_withheld',
        'valuation_caution'}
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
    # A use is priced only by sales of its crop in its own state (never pooled):
    # the table's own sales, and in Ethiopia W1-W3 section 12's (ruling Q8-4).
    flat = valued.reset_index()
    crop = 'crop' if 'crop' in flat else 'j'

    def key(f, c=crop):
        state = (f['condition'].astype('string').fillna('NA') if 'condition' in f
                 else pd.Series('NA', index=f.index))
        return list(zip(f['t'].astype(str), f[c].astype(str), state.astype(str)))
    sales = flat[flat['use'].eq('sold') & flat['Response'].eq('reported')
                 & (flat['Value'] > 0) & (flat['Quantity'] > 0)]
    sale_keys = set(key(sales))
    if country == 'Ethiopia':
        cp = c.crop_production(waves=['2011-12', '2013-14', '2015-16']).reset_index()
        positive = lambda col: pd.to_numeric(cp[col], errors='coerce').to_numpy(
            dtype=float, na_value=np.nan) > 0
        # Every row holding a section 12 sale carries its key, on the crop's
        # section 9 row or on its own (review 889c06b8, B1).
        is_s12 = np.array([S12 in str(x).split('+') for x in cp['Derivation'].astype(object)],
                          dtype=bool)
        s12 = cp[is_s12 & positive('Quantity_sold') & positive('Value_sold')]
        sale_keys |= set(key(s12, 'j'))
        extra = valued.attrs[V.ATTRS_KEY][country]['extra_sale_donors']
        assert extra['waves_read'] == ['2011-12', '2013-14', '2015-16']
        assert all(w['sales_priced'] > 0 for w in extra['waves'].values())
    priced = flat[flat['ValuationSource'].isin([s for s in V.DERIVATION_KEYS
                                                if s not in V._KG_DERIVED])]
    assert len(priced) and set(key(priced)) <= sale_keys
    record = valued.attrs[V.ATTRS_KEY][country]
    marks = valued['valuation_caution'].dropna().astype(str).value_counts().to_dict()
    assert {k: marks.get(k, 0) for k in V.SALE_PRICE_CAUTIONS + V.USE_CAUTIONS} == dict(zip(
        V.SALE_PRICE_CAUTIONS + V.USE_CAUTIONS, PINNED_MARKS[country]))
    # Counts are provisional until #2261 merges: say which state this is.
    from lsms_library import transformations
    if not hasattr(transformations, 'PRICE_IMPLIED_CATCH_ALL_UNITS'):
        assert '#2261' in record['catch_all_units']


@pytest.fixture(scope='module')
def ethiopia_module():
    """``Ethiopia/_/ethiopia.py``, imported as test_ethiopia_shipped_factors does."""
    import importlib.util
    import sys
    from lsms_library.paths import countries_root
    path = countries_root() / 'Ethiopia' / '_' / 'ethiopia.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('ethiopia_under_test_2015', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


@pytest.mark.requires_s3
def test_ethiopias_shipped_factors_through_country_and_feature(ethiopia_module):
    """Ruling Q8-1 delivered: the WB table, passed by the caller, serves only
    rows the instrument gives no kilograms, under KgSource 'shipped'."""
    import warnings
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.filterwarnings('ignore', message='.*DISAGREE on.*')
        table = ethiopia_module.crop_conversion_factors(by_code=False)
    c = ll.Country('Ethiopia')
    with _held('Ethiopia crop_disposition'):
        plain = c.crop_disposition(valuation='sale_price')
        shipped = c.crop_disposition(valuation='sale_price', shipped_factors=table)
    assert shipped.index.equals(plain.index)
    got = shipped['KgSource'] == 'shipped'
    assert got.sum() > 0
    assert set(shipped.index.get_level_values('t')[got]) <= set(ethiopia_module.CROP_CF_FILES)
    survey = plain['KgSource'] == 'survey_kg'
    pd.testing.assert_series_equal(shipped.loc[survey, 'Quantity_kg'],
                                   plain.loc[survey, 'Quantity_kg'])
    # without the table, those rows have a stated mass, price-implied kilograms
    # (ranked below a shipped factor, as in harvest_kg) or none
    assert (plain.loc[got, 'KgSource'].isin(['none', 'metric', 'price_implied'])).all()
    rec = shipped.attrs[V.ATTRS_KEY]['Ethiopia']['shipped_factors']
    assert rec['rows_served'] == int(got.sum()) and rec['rows_offered'] >= rec['rows_served']
    # the default is never the table
    assert (plain['KgSource'] != 'shipped').all()
    feat = ll.Feature('crop_disposition')(['Ethiopia'], valuation='sale_price',
                                          shipped_factors=table)
    assert int((feat['KgSource'] == 'shipped').sum()) == int(got.sum())


@pytest.mark.requires_s3
def test_feature_forwards_valuation_and_carries_both_records():
    import lsms_library as ll
    from lsms_library import crop_disposition_uses as U
    with pytest.raises(V.CropValuationError):
        ll.Feature('crop_disposition')(['Mali'], valuation='median')
    with _held('crop_disposition'):
        df = ll.Feature('crop_disposition')(['Mali', 'Burkina_Faso'], valuation='sale_price')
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
    with pytest.raises(V.GrossOutputCheckError, match='harvest_finished'):
        V.gross_output_check(no_flags)


def cp_for_check(rows):
    """A crop_production carrying each record's derived harvest."""
    crop = 'crop'
    return pd.DataFrame([
        dict(t=r['t'], i=r['i'], crop=r[crop], plot_id='P1', Quantity=r['Quantity'], u=r['u'],
             Quantity_kg=None, Derivation='x::crop_production::harvest-from-dispositions')
        for r in rows]).set_index(['t', 'i', 'crop', 'plot_id'])


def ethiopia_valued(rows):
    df = valued(rows).drop(columns=['harvest_finished', 'harvest_recorded'])
    df.attrs[V.ATTRS_KEY] = {'Ethiopia': {}}
    return df


def test_ethiopia_is_reported_separately_with_what_each_wave_records():
    """Issue 2298 (rulings 2026-12-23): a structured record pointing at its own report,
    not an error, whose reasons state what the waves record (review 889c06b8:
    W1 asks consumption as a share; section 9 records an unfinished harvest
    per field)."""
    rows = [use('a', 'Maize', 'consumed', 1.0, value=1.0)]
    mali = V.gross_output_check(valued(rows), cp_for_check(rows))
    with pytest.warns(V.GrossOutputNotBuiltWarning, match='no rows for Ethiopia'):
        out = V.gross_output_check(ethiopia_valued(rows), cp_for_check(rows))
    assert len(out) == 0 and list(out.columns) == list(mali.columns)
    assert out.attrs[V.GROSS_OUTPUT_ATTRS_KEY] == {}
    assert V.GROSS_OUTPUT_NOT_BUILT_KEY == 'crop_gross_output_not_built'
    rec = out.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Ethiopia']
    assert (rec['built'], rec['status']) == (False, 'reported separately')
    assert '#2298 rulings 1-7' in rec['ruling'] and '#2298' in rec['issue']
    assert [r['code'] for r in rec['reasons']] == [
        'consumption_share_only', 'planned_uses', 'no_household_crop_finished_question']
    assert rec['reasons'][0]['waves'] == ['2011-12']
    assert 'ph_s11q22_a' in rec['reasons'][0]['text']
    assert rec['reasons'][1]['waves'] == ['2013-14', '2015-16']
    assert rec['reasons'][2]['waves'] == 'all'
    assert 'per field' in rec['reasons'][2]['text'] and 's9q12g' in rec['reasons'][2]['text']
    assert (rec['waves'], rec['rows']) == ([W], 1)
    assert 'KgSource' in rec['summary_missing']        # this frame cannot be reported on
    json.dumps(out.attrs)                         # parquet-safe
    # Without crop_production too.
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        bare = V.gross_output_check(ethiopia_valued(rows))
    assert list(bare.columns) == list(V.gross_output_check(valued(rows)).columns)
    # Not built is not a licence: an unvalued frame is still refused.
    with pytest.raises(V.GrossOutputCheckError, match='valued frame'):
        V.gross_output_check(ethiopia_valued(rows).drop(columns='ValuationSource'))


def test_a_feature_frame_checks_mali_and_reports_ethiopia():
    rows = [use('a', 'Mais', 'consumed', 1.0, value=1.0),
            use('b', 'Mais', 'stored', 2.0, value=3.0)]
    mali = valued(rows)
    eth = valued([use('e', 'Maize', 'consumed', 4.0, value=5.0, finished=None,
                      recorded=None)])
    both = pd.concat({'Mali': mali, 'Ethiopia': eth}, names=['country'])
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        out = V.gross_output_check(both)
    assert set(out.index.get_level_values('country')) == {'Mali'}
    alone = V.gross_output_check(pd.concat({'Mali': mali}, names=['country']))
    pd.testing.assert_frame_equal(out, alone)
    assert list(out.attrs[V.GROSS_OUTPUT_ATTRS_KEY]) == ['Mali']
    rec = out.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Ethiopia']
    assert rec['rows'] == 1 and len(rec['reasons']) == 3
    # A country with no flags and no ruling is still refused.
    other = pd.concat({'Mali': mali, 'Burkina_Faso': eth}, names=['country'])
    with pytest.raises(V.GrossOutputCheckError, match='Burkina_Faso'):
        V.gross_output_check(other)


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
    with _held(f'{country} crop_disposition'):
        cd = c.crop_disposition(valuation='sale_price')
        cp = c.crop_production(waves=['2021-22'])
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
    with pytest.warns(V.GrossOutputNotBuiltWarning):
        eth = V.gross_output_check(ll.Country('Ethiopia').crop_disposition(valuation='sale_price'))
    rec = eth.attrs[V.GROSS_OUTPUT_NOT_BUILT_KEY]['Ethiopia']
    assert len(eth) == 0 and rec['built'] is False and len(rec['reasons']) == 3
    assert rec['waves'] == ['2011-12', '2013-14', '2015-16', '2018-19', '2021-22']


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso', 'Ethiopia', 'Uganda'])
def test_derivation_inputs_join_to_the_served_rows(country):
    """Through the public route, the inputs of every valuation entry are exactly
    the served rows that entry stated, on the served frame's own index."""
    import lsms_library as ll
    c = ll.Country(country)
    with _held(f'{country} crop_disposition'):
        valued = c.crop_disposition(valuation='sale_price')
    names = list(valued.index.names)
    stated = valued.attrs['derivations'][country]
    for source, key in V.DERIVATION_KEYS.items():
        got = c.derivation_inputs(key)
        column = 'KgSource' if source in V._KG_DERIVED else 'ValuationSource'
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
    with _held('Ethiopia crop_disposition'):
        full = c.crop_disposition(valuation='sale_price')
        one = c.crop_disposition(waves=['2015-16'], valuation='sale_price')
    cols = ['Quantity_kg', 'Value', 'KgSource', 'ValuationSource', 'valuation_level',
            'valuation_withheld']
    sl = full[full.index.get_level_values('t') == '2015-16']
    pd.testing.assert_frame_equal(one[cols].sort_index(), sl[cols].sort_index())
    assert list(one.attrs[V.ATTRS_KEY]['Ethiopia']['waves']) == ['2015-16']

# ---------------------------------------------------------------------------
# pinned (the post-#2261 head, warm root, 2026-12-22; ledger section 9)
# ---------------------------------------------------------------------------

#: Rows by ``valuation_caution``, in the order ``SALE_PRICE_CAUTIONS + USE_CAUTIONS``
#: (rulings of 2026-12-24).
PINNED_MARKS = {
    'Mali': (9, 15, 38, 200, 29),
    'Burkina_Faso': (5, 16, 33, 883, 12),
    'Ethiopia': (100, 221, 1687, 4643, 1193),
    'Uganda': (363, 514, 3975, 6878, 994)}

#: Per wave, the positive reported non-sale uses: how many, how many valued,
#: where their kilograms come from and why the rest are not valued.  Pinned so
#: that any change is seen; re-measure and re-pin with the ledger.
PINNED_COVERAGE = {
    'Mali': {
        '2021-22': {
            'recipients': 9317,
            'valued': 7634,
            'kg': {'metric': 7620, 'none': 1697},
            'withheld': {
                'no_sale_in_state': 705,
                'no_sale_of_crop': 15,
                'own_sale_price_implausible': 29,
                'sale_in_state_other_unit_no_kg': 879,
                'unit_catch_all_no_kg': 55,
            },
        },
    },
    'Burkina_Faso': {
        '2021-22': {
            'recipients': 12212,
            'valued': 10282,
            'kg': {'metric': 987, 'none': 3594, 'price_implied': 7631},
            'withheld': {
                'no_sale_in_state': 203,
                'no_sale_of_crop': 38,
                'only_implausible_sale_prices': 13,
                'own_sale_price_implausible': 26,
                'quantity_implausibly_high': 1,
                'sale_in_state_other_unit_no_kg': 766,
                'unit_catch_all_no_kg': 883,
            },
        },
    },
    'Ethiopia': {
        '2011-12': {
            'recipients': 14709,
            'valued': 14632,
            'kg': {'metric': 14709},
            'withheld': {
                'no_sale_of_crop': 18,
                'own_sale_price_implausible': 20,
                'quantity_implausibly_low': 39,
            },
        },
        '2013-14': {
            'recipients': 23312,
            'valued': 23178,
            'kg': {'metric': 7061, 'none': 79, 'survey_kg': 16172},
            'withheld': {
                'own_sale_price_implausible': 48,
                'quantity_implausibly_high': 1,
                'quantity_implausibly_low': 6,
                'sale_in_state_other_unit_no_kg': 15,
                'unit_catch_all_no_kg': 1,
                'unit_unusable_no_kg': 63,
            },
        },
        '2015-16': {
            'recipients': 19540,
            'valued': 17723,
            'kg': {'metric': 9022, 'none': 4424, 'price_implied': 6094},
            'withheld': {
                'kg_no_kg_sale_in_state': 33,
                'no_sale_of_crop': 63,
                'own_sale_price_implausible': 66,
                'quantity_implausibly_high': 6,
                'sale_in_state_other_unit_no_kg': 1272,
                'unit_catch_all_no_kg': 375,
                'unit_unusable_no_kg': 2,
            },
        },
        '2018-19': {
            'recipients': 15117,
            'valued': 12536,
            'kg': {'metric': 6933, 'none': 6503, 'price_implied': 1681},
            'withheld': {
                'kg_no_kg_sale_in_state': 43,
                'no_sale_of_crop': 49,
                'own_sale_price_implausible': 43,
                'quantity_implausibly_high': 6,
                'sale_in_state_other_unit_no_kg': 1886,
                'unit_catch_all_no_kg': 554,
            },
        },
        '2021-22': {
            'recipients': 11342,
            'valued': 9724,
            'kg': {'metric': 6457, 'none': 3460, 'price_implied': 1425},
            'withheld': {
                'kg_no_kg_sale_in_state': 18,
                'no_sale_of_crop': 32,
                'own_sale_price_implausible': 51,
                'sale_in_state_other_unit_no_kg': 1165,
                'unit_catch_all_no_kg': 352,
            },
        },
    },
}

#: The same for Ethiopia's section 12 (tree, fruit and root crops, issue 2125);
#: PINNED_COVERAGE['Ethiopia'] is section 11's, unchanged by it.
PINNED_COVERAGE_SECTION_12 = {
    '2011-12': {
        'recipients': 1140,
        'valued': 1137,
        'kg': {'metric': 1140},
        'withheld': {'own_sale_price_implausible': 3},
    },
    '2013-14': {
        'recipients': 7925,
        'valued': 7832,
        'kg': {'metric': 1332, 'none': 46, 'survey_kg': 6547},
        'withheld': {
            'no_sale_of_crop': 13,
            'own_sale_price_implausible': 31,
            'quantity_implausibly_high': 3,
            'sale_in_state_other_unit_no_kg': 17,
            'unit_unusable_no_kg': 29,
        },
    },
    '2015-16': {
        'recipients': 7408,
        'valued': 6107,
        'kg': {'metric': 2390, 'none': 3918, 'price_implied': 1100},
        'withheld': {
            'kg_no_kg_sale_in_state': 4,
            'no_sale_of_crop': 9,
            'own_sale_price_implausible': 59,
            'sale_in_state_other_unit_no_kg': 868,
            'unit_catch_all_no_kg': 359,
            'unit_unusable_no_kg': 2,
        },
    },
}

#: ``attrs[ATTRS_KEY][country]['price_implied_kg']['waves']`` (ruling Q2 (a)).
PINNED_PRICE_IMPLIED = {
    'Mali': {
        '2021-22': {
            'asked': 1697,
            'served': {},
            'refused': {'state_pooled': 63},
            'no_offer': 1634,
        },
    },
    'Burkina_Faso': {
        '2021-22': {
            'asked': 11225,
            'served': {'t,j,state,u': 7631},
            'refused': {'state_pooled': 899},
            'no_offer': 2695,
        },
    },
    'Ethiopia': {
        '2013-14': {
            'asked': 125,
            'served': {},
            'refused': {},
            'no_offer': 125,
        },
        '2015-16': {
            'asked': 15536,
            'served': {'t,j,u': 7194},
            'refused': {'catch_all': 97},
            'no_offer': 8245,
        },
        '2018-19': {
            'asked': 8184,
            'served': {'t,j,u': 1681},
            'refused': {'catch_all': 92},
            'no_offer': 6411,
        },
        '2021-22': {
            'asked': 4885,
            'served': {'t,j,u': 1425},
            'refused': {'catch_all': 65},
            'no_offer': 3395,
        },
    },
}

#: ``gross_output_check``, 2021-22, #2015's two populations (ruling Q7 (a)/(i)).
PINNED_GROSS = {
    'Mali': {
        'one-unit': {
            'crops': 3360,
            'value_class': {'full': 2791, 'none': 552, 'partial': 17},
            'kg_class': {'full': 2795, 'none': 537, 'partial': 28},
            'parts': 6756,
            'parts_valued': 5621,
            'parts_kg': 5621,
            'parts_unvalued': 1135,
        },
        'multi-unit': {
            'crops': 1168,
            'value_class': {'full': 842, 'partial': 271, 'none': 55},
            'kg_class': {'full': 823, 'partial': 298, 'none': 47},
            'parts': 3103,
            'parts_valued': 2631,
            'parts_kg': 2612,
            'parts_unvalued': 472,
        },
    },
    'Burkina_Faso': {
        'one-unit': {
            'crops': 3952,
            'value_class': {'full': 3364, 'none': 526, 'partial': 62},
            'kg_class': {'full': 2871, 'none': 885, 'partial': 196},
            'parts': 7573,
            'parts_valued': 6764,
            'parts_kg': 5944,
            'parts_unvalued': 809,
        },
        'multi-unit': {
            'crops': 2257,
            'value_class': {'full': 1494, 'partial': 643, 'none': 120},
            'kg_class': {'full': 1061, 'partial': 901, 'none': 295},
            'parts': 5854,
            'parts_valued': 4802,
            'parts_kg': 4000,
            'parts_unvalued': 1052,
        },
    },
}


#: What Ethiopia's not-built reasons cite, read natively from the source
#: files (review 889c06b8; this lane's step cdb-s7-chk): ``(file, variable,
#: code)`` -> ``(lines, answered, hits)``, where *hits* is the lines answering
#: *code*, or answering above 0 where *code* is None.
ETHIOPIA_REASON_EVIDENCE = {
    ('2011-12', 'sect11_ph_w1.dta', 'ph_s11q22_a', None): (9226, 8598, 7806),
    ('2013-14', 'sect9_ph_w2.dta', 'ph_s9q10_a', 7): (30180, 2532, 517),
    ('2013-14', 'sect9_ph_w2.dta', 'ph_s9q10_b', 7): (30180, 707, 49),
    ('2015-16', 'sect9_ph_w3.dta', 'ph_s9q10_a', 7): (30322, 4014, 467),
    ('2015-16', 'sect9_ph_w3.dta', 'ph_s9q10_b', 7): (30322, 1680, 27),
    ('2018-19', 'sect9_ph_w4.dta', 's9q12', 7): (16205, 1903, 357),
    ('2021-22', 'sect9_ph_w5.dta', 's9q12g', 1): (13772, 1370, 460),
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('key', sorted(ETHIOPIA_REASON_EVIDENCE), ids=lambda k: f'{k[0]}-{k[2]}')
def test_the_evidence_ethiopias_reasons_cite(key):
    """The counts behind GROSS_OUTPUT_NOT_BUILT['Ethiopia']: W1 records
    consumption as a share (Q22), and section 9 records an unfinished harvest
    per field, as a reason less was harvested than planted (code 7, "NOT
    READY/NOT FINISHED"; W5 a yes/no item, 1 = yes)."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    wave, fn, var, code = key
    d = get_dataframe(str(countries_root() / 'Ethiopia' / wave / 'Data' / fn),
                      convert_categoricals=False, missing_codes=False)
    x = pd.to_numeric(d[var], errors='coerce')
    hits = int((x > 0).sum()) if code is None else int((x == code).sum())
    assert (len(d), int(x.notna().sum()), hits) == ETHIOPIA_REASON_EVIDENCE[key]


@pytest.mark.requires_s3
def test_a_valued_call_on_a_wave_without_the_table_has_the_valued_columns():
    """Mali 2018-19 declares no crop_disposition: the valued call serves no
    rows, with the columns a valued frame carries (review 889c06b8, 7)."""
    import lsms_library as ll
    c = ll.Country('Mali')
    c.crop_disposition()                          # the all-waves table, as a user has it
    got = c.crop_disposition(valuation='sale_price', waves=['2018-19'])
    assert len(got) == 0 and got.attrs[V.ATTRS_KEY]['Mali']['waves'] == {}
    for col in ('KgSource', 'ValuationSource', 'valuation_level', 'valuation_withheld',
                'valuation_caution'):
        assert str(got[col].dtype) == 'string', col
    for col in ('Quantity_kg', 'Value'):
        assert pd.api.types.is_float_dtype(got[col].dtype), col


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ['Mali', 'Burkina_Faso', 'Ethiopia'])
def test_coverage_price_implied_kilograms_and_the_gap_are_pinned(country):
    from collections import Counter
    import lsms_library as ll
    c = ll.Country(country)
    with _held(f'{country} crop_disposition'):
        valued = c.crop_disposition(valuation='sale_price')
    f = valued.reset_index()
    f['t'] = f['t'].astype(str)
    q = pd.to_numeric(f['Quantity'], errors='coerce')
    uses = f[(f['use'].astype(str) != 'sold') & (f['Response'].astype(str) == 'reported') & (q > 0)]
    s12 = (uses['production_obs'].astype(str).str.startswith('reported:s12:')
           if country == 'Ethiopia' else pd.Series(False, index=uses.index))
    got, got_12 = {}, {}
    for section_12, w, g in ((b, w, g) for b, part in uses.groupby(s12)
                             for w, g in part.groupby('t')):
        (got_12 if section_12 else got)[w] = {
                  'recipients': len(g),
                  'valued': int((g['ValuationSource'].astype(str) != 'none').sum()),
                  'kg': dict(sorted(Counter(g['KgSource'].astype(str)).items())),
                  'withheld': dict(sorted(Counter(
                      g['valuation_withheld'].dropna().astype(str)).items()))}
    assert got == PINNED_COVERAGE[country]
    assert got_12 == (PINNED_COVERAGE_SECTION_12 if country == 'Ethiopia' else {})
    record = valued.attrs[V.ATTRS_KEY][country]['price_implied_kg']['waves']
    assert record == PINNED_PRICE_IMPLIED[country]
    if country == 'Ethiopia':                     # its own report (issue 2298)
        return
    cp = c.crop_production(waves=['2021-22'])
    summary = V.gross_output_check(valued, cp).attrs[V.GROSS_OUTPUT_ATTRS_KEY]
    for pop, want in PINNED_GROSS[country].items():
        s = summary[country]['2021-22'][pop]
        assert {**{k: s[k] for k in ('crops', 'value_class', 'kg_class', 'parts',
                                     'parts_valued', 'parts_kg')},
                'parts_unvalued': s['gap']['parts_unvalued']} == want, pop

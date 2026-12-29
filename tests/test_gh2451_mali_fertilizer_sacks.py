"""Q7B and Q7D.26, Mali 2017–18. Preserve every numeric answer and the released units."""
from importlib import import_module

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import quantity_audit as audit, transformations

m = import_module('lsms_library.countries.Mali.2017-18._.mapping')
PURCHASE = 'Mali::plot_inputs::purchase-sac-as-kilogram'
USE = 'Mali::plot_inputs::use-sac-as-kilogram'
UNKNOWN = 'Mali::plot_inputs::use-sac-withheld'
FARM = 'Farm-level'


def test_packet_is_neither_a_sack_nor_a_vote_for_the_cluster():
    raw = pd.DataFrame(dict(grappe=1, exploitation=[1, 2, 3, 4], s7bq01='Engrais inorganiques - Urée',
                            s7bq09a=10, s7bq09b=['Sac', 'Sac', 'Sachet', 'Kilogramme'], s7bq09c=2000))
    found = m.derive_sac_purchases(m._mineral_purchases(raw))
    assert len(found) == 2 and found.cluster_count.eq(2).all()


def test_every_price_must_agree_in_a_cluster_with_at_least_three_purchases():
    # A crossed line pair averages 200 but contains a 90. The other two
    # prices in the same cluster sit on the inclusive kilogram boundaries.
    rows = [('a', 1, 100), ('a', 2, 400), ('a', 3, 90), ('a', 3, 310),
            ('thin', 1, 200), ('thin', 2, 200),
            ('mixed', 1, 200), ('mixed', 2, 200), ('mixed', 3, 1000)]
    rows.extend(('ordinary', i, 10000) for i in range(12))
    d = pd.DataFrame(rows, columns=['grappe', 'exploitation', 'paid'])
    d = d.assign(input='urea', q=1., unit='sac', slot_agrees=True)
    kg = d.iloc[[0]].assign(unit='kg', grappe='reference', paid=200.)
    found = m.derive_sac_purchases(pd.concat([d, kg], ignore_index=True))
    assert found['sack_median'].eq(10000).all() and found['kg_median'].eq(200).all()
    assert found['unanimous'].sum() == 3 and found['infer'].sum() == 2
    assert found.xs('a')['infer'].tolist() == [True, True, False]


def test_use_needs_both_product_mappings_the_total_and_each_parcel_dose():
    # Only group 1 passes. For 2 the product mappings differ, 3 is under
    # the minimum, 4 has another unit, 5 exceeds the dose and 6 has no area.
    # Farm 7 has no purchase. A tonne and a second cluster are out of scope.
    purchases = pd.DataFrame(dict(grappe=1, exploitation=range(1, 7), input='urea', unanimous=True,
                                  infer=True, slot_agrees=[True, False, True, True, True, True]))
    rows = [(1, 1, 5, 'sac', 1), (1, 1, 20, 'sac', 1), (1, 2, 25, 'sac', 1),
            (1, 3, 24, 'sac', 1), (1, 4, 25, 'sac', 1), (1, 4, 1, 't', 1),
            (1, 5, 1, 'sac', 1), (1, 5, 26, 'sac', 1), (1, 6, 25, 'sac', np.nan),
            (1, 7, 25, 'sac', 1), (2, 1, 25, 'sac', 1), (2, 2, 25, 'kg', 1)]
    records = pd.DataFrame(rows, columns=['grappe', 'exploitation', 'q', 'unit', 'area']).assign(input='urea')
    found = m.derive_sac_uses(records, purchases.set_index(['grappe', 'exploitation', 'input']))
    assert len(found) == 9 and found.threshold_kg_per_ha.eq(25).all()
    assert found['as_kg'].equals(found.exploitation.eq(1))
    assert found.loc[found.exploitation.eq(1), 'sac_sum'].eq(25).all()


@pytest.fixture(scope='module')
def served():
    c = ll.Country('Mali')
    return c, c.plot_inputs(waves=['2017-18'])


@pytest.mark.requires_s3
@pytest.mark.parametrize('marker,unit,expected', [(PURCHASE, 'Kg', 98), (USE, 'Kg', 164), (UNKNOWN, 'Unknown', 139)])
def test_each_inference_joins_to_the_original_sack_answers(served, marker, unit, expected):
    c, plots = served
    raw = c.derivation_inputs(marker)
    rows = plots[plots.Derivation.eq(marker).fillna(False)].reset_index().set_index(list(raw.index.names))
    assert rows.index.is_unique and len(rows) == expected and set(rows.index) == set(raw.index)
    if marker == PURCHASE:
        sales = m._mineral_purchases(m._tonne_raw('2017-18', 'eaci17_s07bp2.dta'))
        sacks = m.derive_sac_purchases(sales)
        assert (len(sacks), sacks.low.sum(), sacks.unanimous.sum(), sacks.infer.sum()) == (3080, 155, 99, 98)
        # Medians are over farm-product pairs, after summing the source lines.
        for code, kg, sack in [('complexe_cereale', 250, 11500), ('complexe_coton', 225, 11500),
                               ('other_inorganic', 240, 11000)]:
            group = sacks.xs(code, level='input')
            assert group.kg_median.eq(kg).all() and group.sack_median.eq(sack).all()
        assert len(raw) == 110 and raw.s7bq09b.astype('string').eq('Sac').all()
        assert raw.grappe.nunique() == 8 and raw.index.unique('i').size == 40
        assert raw.cluster_count.ge(3).all() and raw.cluster_count.eq(raw.cluster_low).all()
        assert (raw.price < raw.sack_median / 10).all()
        assert (raw.price / raw.kg_median).between(.5, 2).all()
        assert (raw.s7bq09c / raw.s7bq09a / raw.kg_median).between(.5, 2).all()
        assert rows.index.get_level_values('plot_id').isin([FARM]).all()
        assert rows.Unit_purchased.eq(unit).all() and rows.Value_purchased.sum() == 3181500
        assert rows.Quantity_purchased.sum() == 14217
        assert rows.index.get_level_values('input').astype('string').value_counts().to_dict() == {
            'Urea': 33, 'DAP': 20, 'NPK': 2, 'Other inorganic': 16,
            'Complexe céréale': 21, 'Complexe coton': 6}
        totals = raw.groupby(level=list(raw.index.names))[['s7bq09a', 's7bq09c']].sum().reindex(rows.index)
        np.testing.assert_array_equal(totals.s7bq09a.to_numpy(), rows.Quantity_purchased.to_numpy())
        np.testing.assert_array_equal(totals.s7bq09c.to_numpy(), rows.Value_purchased.to_numpy())
    else:
        assert raw.index.is_unique and raw.unit.eq('sac').all() and rows.u.eq(unit).all()
        assert not rows.index.get_level_values('plot_id').isin([FARM]).any()
        np.testing.assert_allclose(raw.threshold_kg_per_ha, 594.588, atol=.001)
        for product, letter in [('Urea', 'a'), ('DAP', 'b'), ('NPK', 'c'), ('Other inorganic', 'd')]:
            part = raw[raw.index.get_level_values('input') == product]
            assert part[f's7dq26{letter}2'].astype('string').eq('Sac').all()
            answers = part[f's7dq26{letter}1'].to_numpy()
            np.testing.assert_array_equal(answers, rows.loc[part.index, 'Quantity'].to_numpy())
        possible = raw.infer & raw.doses_ok & ~raw.other_units & raw.sac_sum.ge(25)
        if marker == USE:
            assert possible.all() and raw.slot_agrees.all()
            assert (raw.q / raw.area_ha <= raw.threshold_kg_per_ha).all()
            assert len(raw.index.droplevel('plot_id').unique()) == 49
            components = raw.explode(['s7bq01', 's7bq09a', 's7bq09b', 's7bq09c'])
            assert components.s7bq09b.eq('Sac').all()
            assert m._s7b_slot(components.s7bq01).eq(components.s7bq01.map(m._s7b_type)).all()
            prices = components.s7bq09c / components.s7bq09a
            assert (prices / components.kg_median).between(.5, 2).all()
        else:
            assert not (possible & raw.slot_agrees).any()
            assert not (possible & ~raw.slot_agrees).any()


@pytest.mark.requires_s3
def test_the_raw_and_inferred_unit_views_keep_the_quantity_checks(served):
    _, plots = served
    raw = plots.copy()
    raw.loc[plots.Derivation.eq(PURCHASE).fillna(False), 'Unit_purchased'] = 'Sac'
    raw.loc[plots.Derivation.isin([USE, UNKNOWN]), 'u'] = 'Sac'
    raw.loc[plots.Derivation.isin([USE, UNKNOWN, PURCHASE]), 'Derivation'] = pd.NA
    for d, count, total in [(raw, 1532, 42273.27), (plots, 1603, 45588.19)]:
        flagged = d[audit.implausible_purchases(d)]
        assert flagged.index.get_level_values('input').astype('string').value_counts().to_dict() == {
            'Complexe coton': 1, 'DAP': 1, 'Fungicide': 1, 'Herbicide': 2}
        assert flagged.Derivation.isna().all()
        assert not audit.implausible_quantities(d, 'Quantity', table='plot_inputs').any()
        n = transformations.nitrogen_kg(d).Nitrogen_kg
        assert len(n) == count and n.sum() == pytest.approx(total, abs=.01)
    assert transformations.seed_kg(raw).equals(transformations.seed_kg(plots))

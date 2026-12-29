"""Mali 2014-15 tea: no estimated kilograms (maintainer, 2026-12-24)."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.transformations import (
    food_kg_factors, food_prices_from_acquired, food_quantities_from_acquired)

TEA, HOT = 'Thé', 'Thé en boisson chaude pris hors du domicile'


def _food():
    """Twenty households; tea and millet by the kg, the gram and the packet; later tea is weighed."""
    rows = [('2014-15', str(i), j, u, 1., price, None)
            for i in range(20) for j in (TEA, HOT, 'Mil')
            for u, price in (('Kg', 100.), ('Gramme', .1), ('Paquet', 25.), ('Tas', 10.))]
    rows += [('2018-19', str(i), TEA, 'Paquet (Petit)', 2., 100., .05) for i in range(20)]
    return pd.DataFrame(rows, columns=['t', 'i', 'j', 'u', 'Quantity', 'Expenditure', 'Quantity_kg']
                        ).set_index(['t', 'i', 'j', 'u'])


def test_only_the_estimated_weight_of_tea_is_withheld():
    food, guard = _food(), ll.Country('Mali')._no_kg_factor_cells()
    assert list(guard) == [(TEA, None)]                     # no other food, every unit
    before, after = food_kg_factors(food), food_kg_factors(food, no_kg=guard)
    t, j, u = (food.index.get_level_values(n) for n in 'tju')
    target = (t == '2014-15') & (j == TEA) & u.isin(['Paquet', 'Tas'])
    assert target.sum() == 40 and before.kg_per_unit[target].notna().all()
    assert after.kg_per_unit[target].isna().all() and after.KgFactorSource[target].eq('none').all()
    for column in ('kg_per_unit', 'KgFactorSource'):
        pd.testing.assert_series_equal(after[column][~target], before[column][~target])
    assert after.KgFactorSource[t == '2018-19'].eq('survey_kg').all()

    kept = food_quantities_from_acquired(food, units='kgs', no_kg=guard)
    native = kept[kept.index.get_level_values('u') != 'kg']
    assert set(native.index) == set(food.index[target]) and native.Quantity.eq(1).all()
    pd.testing.assert_frame_equal(food_prices_from_acquired(food, units='unitvalue', no_kg=guard),
                                  food_prices_from_acquired(food, units='unitvalue'))


@pytest.mark.requires_s3
def test_the_served_tea():
    """Later tea has the survey's kilograms on every row, so the decision reaches 2014-15 alone."""
    mali = ll.Country('Mali')
    try:
        food = mali.food_acquired().xs(TEA, level='j')
    except FileNotFoundError as exc:                        # pragma: no cover
        pytest.skip(f'no Mali microdata: {type(exc).__name__}')
    later = food[food.index.get_level_values('t') != '2014-15']
    assert len(later) == 11631 and later.Quantity_kg.gt(0).all()
    tea = mali.food_quantities().xs(TEA, level='j').reset_index()
    early = tea['t'].eq('2014-15')
    assert tea.loc[~early, 'u'].eq('kg').all()
    assert tea.loc[early & tea['u'].eq('kg'), 'Quantity'].sum() == pytest.approx(33.662)
    assert {'Paquet', 'Sachet'} <= set(tea.loc[early, 'u'])

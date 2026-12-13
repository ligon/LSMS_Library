"""Nutrient coverage distinguishes a known share from usable invented mass."""
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T


DAP = 'DAP et autres engrais inorganiques'


def _plot_inputs(*rows):
    return pd.DataFrame.from_records(
        [('2021-22', 'invented-household', '2_1', label, 'not crop-specific', unit, quantity)
         for label, unit, quantity in rows],
        columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity'],
    ).set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])


def _area():
    return pd.DataFrame({'Area': [2.]}, index=pd.MultiIndex.from_tuples(
        [('2021-22', 'invented-household', '2_1')], names=['t', 'i', 'plot_id']))


@pytest.mark.parametrize('quantity,unit', [(5, 'Sac'), ('not an amount', 'Kg'), (pd.NA, 'Kg')])
@pytest.mark.parametrize('basis', ['N', 'product'])
def test_known_share_with_no_usable_mass_explains_empty_rate(quantity, unit, basis):
    pi = _plot_inputs((DAP, unit, quantity), ('Inorganic Fertilizer?', 'Unknown', None))
    with pytest.warns(T.NutrientCoverageWarning, match='1 of 1 row.*positive share.*no usable converted mass') as seen:
        out = T.fertilizer_rate(pi, _area(), nutrient=basis, on='plot')
    assert len(seen) == 1 and out.empty
    assert 'result is empty' in str(seen[0].message)
    assert 'every fertilizer label' not in str(seen[0].message)
    if basis == 'N':
        record = out.attrs['nitrogen_assumed_share'][DAP]
        assert (record['share'], record['rows'], record['rows_with_kg'], record['nitrogen_kg']) == (.18, 1, 0, 0.)
    else:
        assert 'nitrogen_assumed_share' not in out.attrs


def test_mixed_reasons_name_unusable_mass_and_keep_the_label_gaps():
    pi = _plot_inputs((DAP, 'Sac', 2.), ('Urea', 'Kg', 0.), ('Phosphate', 'Kg', 5.),
                      ('Unknown fertilizer form', 'Kg', 4.), ('Manure', 'Kg', 3.),
                      ('Inorganic Fertilizer?', 'Unknown', None))
    with pytest.warns(T.NutrientCoverageWarning, match='1 of 2 row.*positive share.*no usable converted mass') as seen:
        out = T.nitrogen_kg(pi)
    message = str(seen[0].message)
    assert 'has no positive total' in message
    assert "'Unknown fertilizer form' (1 rows)" in message and "'Manure' (1 rows)" in message
    assert 'refused a share by policy' in message
    assert out['Nitrogen_kg'].tolist() == [0.]
    tally = out.attrs['nitrogen_input_match']
    assert (tally['matched_rows'], tally['unmatched_rows'], tally['use_answer_rows']) == (3, 2, 1)
    assert tally['unmatched_labels'] == {'Unknown fertilizer form': 1, 'Manure': 1}
    # The product basis still includes the recognized zero-N class as mass.
    with pytest.warns(T.NutrientCoverageWarning, match='contribute nothing') as seen_product:
        product = T.fertilizer_rate(pi, _area(), nutrient='product', on='plot')
    assert len(seen_product) == 1 and product['Fertilizer_kg_per_ha'].tolist() == [2.5]


def test_zero_share_is_not_an_unusable_conversion():
    pi = _plot_inputs(('Phosphate', 'Kg', 10.))
    with pytest.warns(T.NutrientCoverageWarning, match='No matched row has a finite positive share'):
        n = T.fertilizer_rate(pi, _area(), nutrient='N', on='plot')
    assert n['Nitrogen_kg_per_ha'].tolist() == [0.]
    with warnings.catch_warnings():
        warnings.simplefilter('error', T.NutrientCoverageWarning)
        product = T.fertilizer_rate(pi, _area(), nutrient='product', on='plot')
    assert product['Fertilizer_kg_per_ha'].tolist() == [5.]


@pytest.mark.parametrize('q', [0., -2.])
def test_finite_nonpositive_mass_does_not_become_unknown(q):
    with pytest.warns(T.NutrientCoverageWarning, match='has no positive total') as seen:
        out = T.nitrogen_kg(_plot_inputs(('Urea', 'Kg', q)))
    message = str(seen[0].message)
    assert 'identically zero' not in message and 'no usable converted mass' not in message
    assert out['Nitrogen_kg'].tolist() == pytest.approx([q * .46])


def test_nonfinite_converted_mass_is_reported_without_changing_retained_values():
    # Opposite infinities cancel in the global total, triggering the stock warning.
    pi = _plot_inputs(('Urea', 'Kg', np.inf), (DAP, 'Kg', -np.inf))
    ix = pi.index.to_frame(index=False)
    ix.loc[1, 'plot_id'] = '2_2'
    pi.index = pd.MultiIndex.from_frame(ix)
    with pytest.warns(T.NutrientCoverageWarning, match='2 of 2 row.*no usable converted mass'):
        out = T.nitrogen_kg(pi)
    assert out['Nitrogen_kg'].tolist() == [np.inf, -np.inf]


def test_positive_partial_mass_does_not_add_a_warning_or_drop_rows():
    pi = _plot_inputs((DAP, 'Sac', 4.), ('Urea', 'Kg', 10.))
    with warnings.catch_warnings():
        warnings.simplefilter('error', T.NutrientCoverageWarning)
        out = T.fertilizer_rate(pi, _area(), on='plot')
    assert out['Nitrogen_kg_per_ha'].tolist() == pytest.approx([2.3])

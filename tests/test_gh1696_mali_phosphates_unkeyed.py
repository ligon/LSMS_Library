"""Mali's ``Engrais inorganiques - Phosphates`` stays unkeyed (GH #1696, R18 a).

Ruling @ligon 2026-12-11 (R1-R42 "defaults"; R18 a): keep the s16a/s16b
phosphate slot unkeyed, as designed (Mali ``CONTENTS.org``: "Phosphates also
stays its full native label, never inferred TSP").  It is not given an N share
of 0.0 (option b), so neither basis of ``fertilizer_rate`` counts its
kilograms: under ``nutrient='product'`` a parcel's product rate omits them, and
``nitrogen_kg`` names the label as unmatched.  The served row counts are in
``Mali/_/CONTENTS.org`` (2026-12-11 entry).  Invented frames only.
"""
import warnings

import pandas as pd
import pytest

from lsms_library import transformations as T
from lsms_library.transformations import (
    NutrientCoverageWarning,
    fertilizer_rate,
    nitrogen_kg,
)

PHOSPHATES = 'Engrais inorganiques - Phosphates'
CROP = '(not crop-specific)'


def _inputs(rows):
    df = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'input', 'crop', 'u', 'Quantity'])
    df['Quantity'] = df['Quantity'].astype('float64')
    return df.set_index(['t', 'i', 'plot_id', 'input', 'crop', 'u'])


def _frames(with_phosphates=True):
    rows = [('2018-19', 'h', '1_1', 'Urea', CROP, 'Kilogramme', 10.0),
            ('2018-19', 'h', 'Farm-level', 'Urea', CROP, 'Kilogramme', 99.0)]
    if with_phosphates:
        rows += [('2018-19', 'h', '1_1', PHOSPHATES, CROP, 'Kilogramme', 50.0),
                 ('2018-19', 'h', '1_2', PHOSPHATES, CROP, 'Kilogramme', 40.0),
                 ('2018-19', 'h', 'Farm-level', PHOSPHATES, CROP, 'Kilogramme', 7.0)]
    pi = _inputs(rows)
    pf = pd.DataFrame({'t': ['2018-19'] * 2, 'i': ['h'] * 2, 'plot_id': ['1_1', '1_2'],
                       'Area': [2.0, 4.0]}).set_index(['t', 'i', 'plot_id'])
    pi.attrs['country'] = pf.attrs['country'] = 'Mali'
    return pi, pf


def test_the_label_resolves_to_no_nutrient_key():
    keys = set(T._normalise_input_label(PHOSPHATES))
    assert not keys & set(T._NITROGEN_CONTENT)
    # Never inferred TSP, SSP or the generic phosphate class.
    assert not keys & {'tsp', 'ssp', 'phosphate', 'phosphates'}
    assert not {k for k in T._NITROGEN_CONTENT if 'phosphates' in k}


@pytest.mark.parametrize('nutrient,col,share', [('product', 'Fertilizer_kg_per_ha', 1.0),
                                                ('N', 'Nitrogen_kg_per_ha', 0.46)])
def test_neither_basis_counts_the_phosphate_kilograms(nutrient, col, share):
    pi, pf = _frames()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        got = fertilizer_rate(pi, pf, nutrient=nutrient, on='plot')
    without = fertilizer_rate(*_frames(with_phosphates=False), nutrient=nutrient, on='plot')
    pd.testing.assert_frame_equal(got, without, check_exact=True)
    # Parcel 1_1's 50 kg of phosphates add nothing; parcel 1_2, phosphates only,
    # has no numerator and so no rate (not a zero).
    assert got[col].tolist() == pytest.approx([10.0 * share / 2.0])
    assert list(got.index.get_level_values('plot_id')) == ['1_1']
    # The omission is disclosed, by label.
    assert any(PHOSPHATES in str(w.message) for w in caught
               if issubclass(w.category, NutrientCoverageWarning))


def test_nitrogen_kg_names_every_phosphate_row_unmatched():
    pi, _ = _frames()
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', NutrientCoverageWarning)
        out = nitrogen_kg(pi)
    assert out.attrs['nitrogen_input_match']['unmatched_labels'] == {PHOSPHATES: 3}
    assert 'nitrogen_assumed_share' not in out.attrs

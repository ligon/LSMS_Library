"""Nigeria W5, GH #2021. Household and community package evidence is separate."""
import importlib
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import local_tools, transformations
from lsms_library.paths import countries_root


def test_sachet_factors_follow_their_own_question_and_visit(monkeypatch):
    nigeria = countries_root() / 'Nigeria'
    monkeypatch.setattr(sys, 'path', [str(nigeria / '_'), *sys.path])
    mapping = importlib.import_module('lsms_library.countries.Nigeria.2023-24._.mapping')
    monkeypatch.setitem(sys.modules, 'mapping', mapping)
    outputs = []
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, path: outputs.append(df))

    # The same household switches sizes between visits. At each visit Q2
    # and Q7 differ. Deliberately allow both own production and gifts.
    def read(file, *, convert_categoricals):
        assert not convert_categoricals
        p, q2, q7, bill = {
            'sect6b_plantingw5.dta': ('s6bq', 52, 50, 600.),
            'sect5b_harvestw5.dta': ('s5bq', 50, 52, 900.),
        }[Path(file).name]
        return pd.DataFrame({
            'hhid': [1], 'item_cd': [148],
            p+'2b': 120, p+'2c': q2, p+'2_cvn': factors[q2], p+'2b_os': '',
            p+'4': 1., p+'5': 2., p+'7a': 3., p+'7b': 120, p+'7c': q7,
            p+'7_cvn': factors[q7], p+'7b_os': '', p+'8': bill,
        })

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    no_factors = {50: float('nan'), 52: float('nan')}
    for factors in ({50: .12, 52: .22}, {50: .10, 52: .20}, no_factors):
        runpy.run_path(str(nigeria / '2023-24' / '_' / 'food_acquired.py'))
    actual, alternative, missing = outputs
    assert len(actual) == 6 and actual.index.is_unique
    assert missing.Quantity_kg.isna().all()
    amounts = transformations.food_expenditures_from_acquired
    for comparison in (alternative, missing):
        pd.testing.assert_frame_equal(actual.drop(columns='Quantity_kg'),
                                      comparison.drop(columns='Quantity_kg'))
        pd.testing.assert_frame_equal(amounts(actual), amounts(comparison))

    small, large = 'sachet (25 cubes)', 'sachet (50 cubes)'
    for frame, kg50, kg52 in [(actual, .12, .22), (alternative, .10, .20)]:
        for t, bill, purchase, eaten, kg7, kg2 in [
            ('2023Q3', 600., small, large, kg50, kg52),
            ('2024Q1', 900., large, small, kg52, kg50),
        ]:
            rows = frame.xs(t, level='t').reset_index().set_index('s')
            assert rows.loc['purchased', 'u'] == purchase
            assert rows.loc['purchased', 'Quantity'] == 3
            assert rows.loc['purchased', 'Expenditure'] == bill
            assert rows.loc['purchased', 'Quantity_kg'] == pytest.approx(3 * kg7)
            for role, n in [('produced', 1), ('inkind', 2)]:
                assert rows.loc[role, 'u'] == eaten
                assert rows.loc[role, 'Quantity'] == n
                assert pd.isna(rows.loc[role, 'Expenditure'])
                assert rows.loc[role, 'Quantity_kg'] == pytest.approx(n * kg2)

    prices = transformations.food_prices_from_acquired
    pd.testing.assert_frame_equal(prices(actual, units='unitvalue'),
                                  prices(alternative, units='unitvalue'))
    ratio = prices(alternative, units='kgvalue').Price / prices(actual, units='kgvalue').Price
    assert len(ratio) == 2
    assert ratio.xs('2023Q3', level='t').item() == pytest.approx(1.2)
    assert ratio.xs('2024Q1', level='t').item() == pytest.approx(1.1)


@pytest.mark.parametrize('factors', [[.10, .20], [float('nan'), float('nan')]])
def test_harvest_community_uses_its_own_coded_grams(factors):
    from lsms_library.countries.Nigeria._ import nigeria

    raw = pd.DataFrame({
        'state': 1, 'lga': 101, 'ea': [1, 2], 'item_cd': 148, 'c8aq2_b': 120,
        'c8aq2_a': float('nan'), 'c8aq2_c': [50, 52],
        'c8aq2_cvn': factors, 'c8aq3': [300., 800.],
    })
    decoded = raw.assign(c8aq2_b='120. SACHET',
                         c8aq2_c=['50. 100 GRAMS (25 CUBES)', '52. 200 GRAMS (50 CUBES)'])
    prices = nigeria.community_prices_for_wave(
        '2024Q1', [dict(df=raw, dec=decoded, ea='ea', item='item_cd',
                        price='c8aq3', unit='c8aq2_b', size='c8aq2_c')],
        mode='codes', crop_labels=nigeria._crop_labels_from_anywhere())
    assert prices.index.get_level_values('u').tolist() == ['g', 'g']
    assert prices.Price.tolist() == [3., 4.]
    assert prices.Derivation.eq('Nigeria::community_prices::c8-metric-size').all()

"""Community price dates follow the price interview, including repeat visits."""

import importlib
from pathlib import Path
import runpy

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import conversion, local_tools
from lsms_library.paths import countries_root


GRAMS = 'Ethiopia::community_prices::inferred-grams'


def _build(monkeypatch, country, wave, files):
    """Run the wave script on synthetic records or the reviewed producer's output."""
    root = countries_root() / country
    monkeypatch.chdir(root / wave / '_')
    monkeypatch.syspath_prepend(str(root / '_'))

    def read(path, *, convert_categoricals=True):
        name = Path(path).name
        if country == 'Ethiopia':
            assert name == 'sect10a_com_w5.dta'
        if name in ('price_sec0.dta', 'sect10a_com_w5.dta'):
            assert not convert_categoricals
        return files[name].copy()

    if country == 'GhanaLSS':
        monkeypatch.setattr(importlib.import_module('glss_prices'), 'get_dataframe', read)
    else:
        # #2632 binds the real producer to the exact reviewed source answers.
        def reviewed_prices(t, path):
            assert (t, path) == (wave, '../Data/sect10b_com_w5.dta')
            return files[Path(path).name].copy()

        monkeypatch.setattr(importlib.import_module('ethiopia'),
                            'derive_ess10b_inferred_grams', reviewed_prices)
    writes = []
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, path: writes.append(df))
    runpy.run_path('community_prices.py', run_name='__main__')
    (out,) = writes
    assert out.index.is_unique
    return out


@pytest.mark.parametrize('wave,year', [('1987-88', 87), ('1988-89', 88)])
def test_glss12_each_vendor_keeps_its_price_interview(monkeypatch, wave, year):
    raw = pd.DataFrame({
        'CLUST': [1, 1, 2], 'ITEMNO': 1, 'YRINT': [year + 1, year, year],
        'MOINT': [2, 12, None], 'PRICE1': [4, 1, 6], 'PRICE2': [5, 2, None],
        'PRICE3': [None, 3, None], 'QUAN1': 1, 'QUAN2': 1, 'QUAN3': 1,
    })
    out = _build(monkeypatch, 'GhanaLSS', wave, {'PRICE.DAT': raw})
    assert out.index.get_level_values('obs').tolist() == [1, 2, 3, 4, 5, 1]
    assert out.Price.tolist() == [1, 2, 3, 4, 5, 6]
    assert out.Year.tolist() == [1900 + year] * 3 + [1901 + year] * 2 + [1900 + year]
    assert out.Month.iloc[:5].tolist() == [12, 12, 12, 2, 2]
    assert pd.isna(out.Month.iloc[5])
    assert 'Day' not in out


def test_glss6_only_unique_covers_date_a_price(monkeypatch):
    # A second cover with no date still makes its cluster ambiguous.
    cover = pd.DataFrame({
        'clust': [2, 1, 1, 3, 4, 5, 6], 'year': [2012, 2012, None, 3, 2013, 2013, 2013],
        'month': [2, 12, None, 1, None, 2, 13], 'day': [29, 6, None, 30, None, 29, 1],
    })
    food = pd.DataFrame({
        'clust': range(1, 8), 'fcode': 1, 's1stkg': 1, 's1stpx': range(1, 8),
        's1ndkg': None, 's1ndpx': None, 's1rdkg': None, 's1rdpx': None,
    })
    other = pd.DataFrame({
        'clust': [2], 'nfcode': 103, 's2desc': 'box',
        's2stpx': 8, 's2ndpx': None, 's2rdpx': None,
    })
    out = _build(monkeypatch, 'GhanaLSS', '2012-13', {
        'price_sec0.dta': cover, 'price_sec1.dta': food, 'price_sec2.dta': other,
    })
    dates = out.set_index('Price')[['Year', 'Month', 'Day']].sort_index()
    assert dates.index.tolist() == list(range(1, 9))
    assert dates.loc[[1, 3, 7]].isna().all().all()
    assert dates.loc[[2, 8]].values.tolist() == [[2012, 2, 29]] * 2
    assert dates.loc[[4, 5, 6]].Year.tolist() == [2013] * 3
    assert dates.loc[[4, 6], ['Month', 'Day']].isna().all().all()
    assert dates.loc[5, 'Month'] == 2 and pd.isna(dates.loc[5, 'Day'])


def test_ethiopia_w5_uses_the_ethiopian_calendar_only_on_complete_dates(monkeypatch):
    # The wave stores i == v until the framework restores the public cluster index.
    areas = ['A', 'B', 'C', 'D', 'E']
    prices = pd.DataFrame({
        't': '2021-22', 'v': areas, 'i': areas, 'j': 'Teff',
        'u': ['Gram', 'Kg', 'Kg', 'Kg', 'Kg'],
        'Price': [4, 5, 6, 7, 8], 'Quantity': [1000, 1, 1, 1, 1],
        'Derivation': pd.array([GRAMS, None, None, None, None], dtype='string'),
    }).set_index(['t', 'v', 'i', 'j', 'u'])
    cover = pd.DataFrame({
        'ea_id': ['B', ' A ', 'C', 'C', 'D'], 'cs10q04c': 2014,
        'cs10q04b': [8, 8, 8, 9, 13], 'cs10q04a': [None, 1, 4, 5, 6],
    })
    out = _build(monkeypatch, 'Ethiopia', '2021-22', {
        'sect10a_com_w5.dta': cover, 'sect10b_com_w5.dta': prices,
    })
    pd.testing.assert_frame_equal(out[prices.columns], prices, check_exact=True)
    dates = out.set_index('Price')[['Year', 'Month', 'Day']]
    assert dates.loc[4].tolist() == [2022, 4, 9]
    assert dates.loc[[5, 6, 7, 8]].isna().all().all()
    assert dates.dtypes.astype(str).tolist() == ['Int64'] * 3


def test_collection_day_selects_the_rate_and_blank_year_keeps_the_fallback(monkeypatch):
    # The shipped series is annual. A daily rate distinguishes all three fields.
    rates = pd.DataFrame({
        'Country': 'GhanaLSS',
        '_date': pd.to_datetime(['2012-01-01', '2013-01-01', '2013-04-10']),
        'FX': [1., 2., 4.],
    })
    monkeypatch.setattr(conversion, '_load_factors', lambda: rates)
    idx = pd.MultiIndex.from_product([['2012-13'], ['A'], ['Rice'], ['Kg'], range(4)],
                                     names=['t', 'v', 'j', 'u', 'obs'])
    frame = pd.DataFrame({
        'Year': [2013, 2013, 2013, None], 'Month': [4, 4, None, None],
        'Day': [9, 10, None, None], 'Price': 20., 'NumberOfUnits': 2.,
    }, index=idx)
    out = ll.convert(frame, to='FX', country='GhanaLSS', table='community_prices')
    assert out.Price.tolist() == [10., 5., 10., 20.]
    assert out.NumberOfUnits.tolist() == [2.] * 4
    assert out.attrs['conversion']['date_sources'] == {
        'interview_date': 0, 'row_date': 3, 'fieldwork_midpoint': 0, 'wave_nominal': 1,
    }


@pytest.mark.slow
@pytest.mark.requires_s3
def test_price_dates_survive_country_and_feature_conversion():
    frame = ll.Feature('community_prices')(['GhanaLSS', 'Ethiopia'], numeraire='FX')
    groups = frame.groupby(level=['country', 't'])
    counts = groups[['Price', 'Year', 'Month', 'Day']].count()
    assert counts.loc['GhanaLSS', '1987-88'].tolist() == [16582, 16582, 16454, 0]
    assert counts.loc['GhanaLSS', '1988-89'].tolist() == [12642, 12642, 12642, 0]
    assert counts.loc['GhanaLSS', '2012-13'].tolist() == [288243, 281730, 281622, 281622]
    assert counts.loc['Ethiopia', '2021-22'].tolist() == [12327] * 4
    assert groups.get_group(('Ethiopia', '2021-22')).Year.eq(2022).all()
    eth = frame.xs('Ethiopia', level='country')
    marked = eth.loc[eth.Derivation.eq(GRAMS).fillna(False)]
    assert marked.groupby(level='t', observed=True).size().to_dict() == {
        '2018-19': 75, '2021-22': 9,
    }
    assert marked.index.get_level_values('u').isin(['Gram']).all()
    assert marked.Quantity.eq(1000).all()
    sources = frame.attrs['conversion']['date_sources']
    assert sources['row_date'] == frame.Year.notna().sum()
    assert sources['interview_date'] == 0
    assert sum(sources.values()) == len(frame)

    # A filtered read from this cache must count only the requested wave.
    prices = ll.Country('GhanaLSS').community_prices(waves=['2012-13'], numeraire='FX')
    assert prices.attrs['conversion']['date_sources'] == {
        'interview_date': 0, 'row_date': 281730, 'fieldwork_midpoint': 0, 'wave_nominal': 6513,
    }

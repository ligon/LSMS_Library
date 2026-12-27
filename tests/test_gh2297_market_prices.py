"""market_prices (GH #2297): Mali 2021-22's sales-point prices, one row per price.

Synthetic: the wave hook's rows on a hand-built file.  Config: the declarations.
Data-gated (``requires_s3``): the served table against the file, through Country,
Wave and Feature."""
import importlib.util
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import quantity_audit
from lsms_library.conversion import _load_factors, convert
from lsms_library.currency import _monetary_columns
from lsms_library.local_tools import df_from_orgfile, get_dataframe, map_index, source_fingerprint
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

INDEX = ['t', 'Region', 'Rural', 'j', 'u', 'price_obs']
#: What the file records about a price other than its amount and quantity.
NATIVE = ['Region', 'Rural', 'Year', 'Month', 'Week', 'SourceProductCode', 'Variety',
          'SourceUnitCode', 'Reading', 'PriceSource']


@pytest.fixture(scope='module')
def wave_module():
    path = countries_root() / 'Mali' / '2021-22' / '_' / 'mapping.py'
    spec = importlib.util.spec_from_file_location('mali_2021_mapping_2297', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


FOODS = {'Semoule de mais': 'Semoule de mais', 'Viande de bœuf': 'Viande de bœuf'}


def _pair(rows):
    """(labelled, coded) frames; a row is (product, product label, unit, unit label,
    reading, price, source)."""
    base = {'region': 1, 'milieu': 1, 'annee': 2022, 'mois': 3, 'semaine': 4,
            'variete': 1, 'poids': 1}
    num = pd.DataFrame([{**base, 'produitID': p, 'unite': u, 'releve': r, 'prix': x,
                         'typeprix': s} for p, _, u, _, r, x, s in rows])
    lab = num.assign(region='Kayes', milieu='Urbain', produitID=[r[1] for r in rows],
                     unite=[r[3] for r in rows])
    return lab, num


ROWS = [(13, 'semoule de mais', 3, 'Gramme', 1, 500., 1),
        (13, 'semoule de mais', 3, 'Gramme', 1, 500., 1),        # an exact copy
        (13, 'semoule de mais', 3, 'Gramme', 1, 600., 1),        # same key, another price
        (13, 'semoule de mais', 100, 'Kilogramme (Kg)', 2, 550., 2),
        (143, 'Gingembre moulu', 140, 'Sans os au kg', 1, 700., None),
        (331, ' Loyer maison', 6, 'Unité', 1, 50000., 1)]


def test_every_row_is_served_in_file_order(wave_module):
    out = wave_module.market_price_observations(*_pair(ROWS), 'dvc:f:abc', FOODS)
    assert list(out.index.names) == INDEX and out.index.is_unique
    assert out['Price'].tolist() == [500., 500., 600., 550., 700., 50000.]
    assert out.index.get_level_values('price_obs').tolist() == [
        f'row:dvc:f:abc:{n}' for n in range(6)]


def test_labels_follow_the_food_tables_and_the_native_ones_stay(wave_module):
    out = wave_module.market_price_observations(*_pair(ROWS), 'x', FOODS).reset_index()
    assert out.j.tolist() == ['Semoule de mais'] * 4 + ['Gingembre moulu', 'Loyer maison']
    assert out.u.tolist() == ['Gramme'] * 3 + ['kg', 'Sans os au Kg', 'Unité']
    assert out.SourceUnit.tolist()[-3:] == ['Kilogramme (Kg)', 'Sans os au kg', 'Unité']
    assert out.Description[0] == 'semoule de mais'
    assert out.Quantity.eq(1).all()
    assert out.PriceSource.tolist()[2:4] == ['IHPC', 'EHCVM'] and pd.isna(out.PriceSource[4])


def test_an_unlisted_column_is_refused_and_not_named(wave_module):
    lab, num = _pair(ROWS)
    lab, num = lab.assign(zz_person='A B'), num.assign(zz_person='A B')
    with pytest.raises(wave_module.MarketPriceError) as err:
        wave_module.market_price_observations(lab, num, 'x', FOODS)
    assert 'zz_person' not in str(err.value) and 'A B' not in str(err.value)


@pytest.mark.parametrize('change', [
    lambda f: f.rename(columns={'prix': 'Prix'}),
    lambda f: f.assign(PRIX='A B')], ids=['renamed', 'added'])
def test_the_column_check_is_case_sensitive(wave_module, change):
    lab, num = _pair(ROWS)
    with pytest.raises(wave_module.MarketPriceError, match='expected 12 columns') as err:
        wave_module.market_price_observations(change(lab), change(num), 'x', FOODS)
    assert 'A B' not in str(err.value) and 'PRIX' not in str(err.value)


def test_convert_uses_declared_market_prices_row_dates(wave_module):
    """GH #2334: market_prices declares (Year, Month) under Conversion Dates, so
    2021 and 2022 readings in a 2021-22 wave convert on their own collection year."""
    lab, num = _pair(ROWS)
    num['annee'] = [2021, 2022] * 3
    p = wave_module.market_price_observations(lab, num, 'x', FOODS)
    mali = _load_factors().query("Country == 'Mali'")
    fx = mali.set_index(mali['_date'].dt.year)['FX'].astype(float)
    assert fx[2021] != fx[2022]

    converted = convert(p, 'FX', country='Mali', table='market_prices')
    lcu_per_dollar = p['Price'].to_numpy() / converted['Price'].to_numpy(float)
    assert lcu_per_dollar == pytest.approx([fx[2021], fx[2022]] * 3)
    assert converted.attrs['conversion']['date_sources'] == {
        'interview_date': 0,
        'row_date': 6,
        'fieldwork_midpoint': 0,
        'wave_nominal': 0,
    }


def test_an_unmatched_food_or_a_blank_key_is_refused(wave_module):
    with pytest.raises(wave_module.MarketPriceError, match='13'):
        wave_module.market_price_observations(*_pair(ROWS), 'x', {})
    lab, num = _pair(ROWS)
    num.loc[0, 'semaine'] = None
    with pytest.raises(wave_module.MarketPriceError, match='semaine is blank on 1'):
        wave_module.market_price_observations(lab, num, 'x', FOODS)


def test_price_observation_is_an_item_even_without_a_cluster():
    row = ('2021-22', 'region', 'rural', 'rice', 'Kg', 'r1')
    x = pd.DataFrame({'Price': [50]}, index=pd.MultiIndex.from_tuples([row], names=INDEX))
    pd.testing.assert_frame_equal(map_index(x.copy()), x)
    legacy = x.droplevel(['Region', 'Rural', 'u', 'price_obs'])
    pd.testing.assert_frame_equal(map_index(legacy.copy()), legacy.rename_axis(index={'j': 'i'}))
    community = x.rename_axis(index={'Region': 'v'}).droplevel(['Rural', 'price_obs'])
    pd.testing.assert_frame_equal(map_index(community.copy()), community)


def test_declarations():
    schema = load_yaml(countries_root().parent / 'data_info.yml')
    declared = schema['Index Info']['index_info']['market_prices']
    assert declared.strip('()').split(', ') == INDEX
    assert schema['Columns']['market_prices']['Price'] == {
        **schema['Columns']['market_prices']['Price'], 'required': True, 'monetary': True}
    assert 'price_obs' in schema['Index Info']['Single Index'] if 'Single Index' in \
        schema['Index Info'] else 'price_obs' in schema['Single Index']
    scheme = load_yaml(countries_root() / 'Mali' / '_' / 'data_scheme.yml')['Data Scheme']
    assert scheme['market_prices']['index'].strip('()').split(', ') == INDEX
    assert _monetary_columns('market_prices', 'Mali') == {'Price'}
    assert quantity_audit._SCREENED_COLUMNS['market_prices'] == ('Price',)


@pytest.fixture(scope='module')
def served():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        df = ll.Country('Mali').market_prices()
    return df, caught


@pytest.fixture(scope='module')
def source():
    path = str(countries_root() / 'Mali' / '2021-22' / 'Data' / 'ehcvm_prix_mli2021.dta')
    return get_dataframe(path), get_dataframe(path, convert_categoricals=False)


@pytest.mark.requires_s3
class TestDelivered:
    def test_one_row_per_source_row(self, served, source):
        df, (_, num) = served[0], source
        assert len(df) == len(num) == 175_352 and df.index.is_unique
        obs = df.index.get_level_values('price_obs').str.rsplit(':', n=1).str
        name = 'ehcvm_prix_mli2021.dta'
        path = countries_root() / 'Mali' / '2021-22' / 'Data' / name
        assert name in source_fingerprint(path)
        assert set(obs[0]) == {f'row:{source_fingerprint(path)}'}
        n = obs[1].astype(int)
        got, want = df.set_axis(n).sort_index(), num
        for col, var in {'Price': 'prix', 'Quantity': 'poids', 'Year': 'annee', 'Month': 'mois',
                         'Week': 'semaine', 'Reading': 'releve', 'Variety': 'variete',
                         'SourceProductCode': 'produitID', 'SourceUnitCode': 'unite'}.items():
            assert (got[col].astype(float).to_numpy() == want[var].astype(float).to_numpy()).all(), col

    def test_what_repeats(self, served):
        df = served[0].reset_index()
        rep = df[df.duplicated(NATIVE, keep=False)]
        keys = rep.groupby(NATIVE, dropna=False)
        assert (len(rep), keys.ngroups) == (935, 422)
        assert int((keys['Price'].nunique() > 1).sum()) == 383
        assert rep.SourceProductCode.value_counts().to_dict() == {'331': 915, '648': 20}

    def test_no_cluster_and_nothing_personal(self, served):
        df = served[0]
        assert not {'v', 'i', 'm'} & set(df.index.names)
        assert list(df.columns) == ['Price', 'Quantity', 'Year', 'Month', 'Week', 'Reading',
                                    'Variety', 'PriceSource', 'Description',
                                    'SourceProductCode', 'SourceUnit', 'SourceUnitCode']
        with pytest.raises(ValueError, match='household'):
            ll.Country('Mali').market_prices(market='Region')

    def test_spelling_tables_match_the_two_files(self, wave_module, source):
        """A respelt code is one whose labels differ, and it takes 7B's."""
        def pairs(lab, num, var):
            both = pd.DataFrame({'c': num[var], 'l': lab[var].astype('string').str.strip()})
            return both.dropna().drop_duplicates().set_index('c')['l'].to_dict()
        path = str(countries_root() / 'Mali' / '2021-22' / 'Data' / 's07b_me_mli2021.dta')
        food = get_dataframe(path), get_dataframe(path, convert_categoricals=False)
        org = str(countries_root() / 'Mali' / '_' / 'categorical_mapping.org')
        foods = df_from_orgfile(org, name='harmonize_food').set_index('Code')['Preferred Label'].to_dict()
        for var, theirs, table, last, served_as in (
                ('produitID', 's07bq01', wave_module.PRIX_FOOD_SPELLINGS, (1, 165), foods.get),
                ('unite', 's07bq03b', wave_module.PRIX_UNIT_SPELLINGS, (100, 999), str)):
            mine, house = pairs(*source, var), pairs(*food, theirs)
            for code, label in mine.items():
                if last[0] <= code <= last[1] and code in house:
                    assert served_as(table.get(int(code), label)) == served_as(house[code]), (var, code)

    def test_labels(self, served):
        df = served[0].reset_index()
        code = df.SourceProductCode.astype(int)
        food = set(ll.Country('Mali').food_acquired(waves=['2021-22'])
                   .index.get_level_values('j'))
        lone = df[(code <= 165) & ~df.j.isin(food)]
        assert set(lone.SourceProductCode) == {'47', '48', '49', '143'} and len(lone) == 2_419
        assert not df[code > 165].j.isin(food).any()
        assert df.u.value_counts().to_dict() == {
            'Gramme': 83_023, 'Kg': 41_481, 'Unité': 20_376, 'Service': 12_386, 'Litre': 9_101,
            'Paquet': 2_555, 'Boite': 2_185, 'Flacon': 1_644, 'Bouteille': 1_099, 'Tas': 720,
            'Sachet': 538, 'Mètre': 244}
        assert df.PriceSource.value_counts(dropna=False).to_list() == [107_377, 63_827, 4_148]

    def test_geography_is_that_of_cluster_features(self, served):
        cells = set(served[0].reset_index()[['Region', 'Rural']].itertuples(index=False, name=None))
        cf = ll.Country('Mali').cluster_features(waves=['2021-22'])
        assert cells == set(cf[['Region', 'Rural']].itertuples(index=False, name=None))
        assert len(cells) == 17

    @pytest.mark.usefixtures("site_q_detail")
    def test_implausible_prices_are_reported_and_kept(self, served):
        df, caught = served
        said = [str(w.message) for w in caught
                if issubclass(w.category, quantity_audit.QuantityImplausibleWarning)]
        assert len(said) == 1 and '7 of 175,352' in said[0]
        named, = quantity_audit.quantity_reports(country='Mali', table='market_prices')
        detail = quantity_audit._format_quantity_report(named)
        assert 'same wave, unit and item' in detail
        assert 'a recorded unit that is not the one priced is the known case' in detail
        flat = df.reset_index()
        code = flat.drop_duplicates('j').set_index('j').SourceProductCode
        assert sorted(code[o['j']] for o in named['offenders']) == ['609'] * 5 + ['651'] * 2
        assert {o['u'] for o in named['offenders']} == {'Kg'}
        assert df['Price'].max() == 40_000_000

    def test_strict_lever_and_market_through_feature(self, served, monkeypatch):
        with pytest.warns(UserWarning, match="market='Region' needs a household"):
            assert ll.Feature('market_prices')(['Mali'], market='Region').empty
        monkeypatch.setenv('LSMS_QUANTITY_STRICT', '1')
        with pytest.raises(quantity_audit.QuantityImplausibleError):
            ll.Country('Mali').market_prices()
        with pytest.warns(UserWarning, match='QuantityImplausibleError'):
            assert ll.Feature('market_prices')(['Mali']).empty

    def test_wave_and_feature(self, served):
        """The raw observation key identifies the same product on all routes."""
        df = served[0]
        wave = ll.Country('Mali')['2021-22'].market_prices()
        assert list(wave.index.names) == INDEX and len(wave) == len(df)
        assert wave.index.is_unique

        def by_row(frame):
            return frame.reset_index().set_index('price_obs').sort_index()

        # Unit spellings are normalized on Country reads (e.g. kg to Kg).
        # Compare the original codes and text, and the product itself.
        columns = ['j', 'SourceProductCode', 'SourceUnit', 'SourceUnitCode', 'Price', 'Quantity']
        pd.testing.assert_frame_equal(by_row(wave)[columns], by_row(df)[columns],
                                      check_dtype=False, check_exact=True)
        feat = ll.Feature('market_prices')(['Mali'])
        assert list(feat.index.names) == ['country', *INDEX, 'currency']
        assert all('id_converted' not in frame.attrs for frame in (wave, df, feat))
        flat = feat.droplevel(['country', 'currency'])
        pd.testing.assert_frame_equal(flat, df, check_index_type=False)

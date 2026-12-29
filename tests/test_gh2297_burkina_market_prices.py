"""Burkina Faso's 2021–22 price slots. Never read the unprojected file."""
import hashlib
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import quantity_audit
from lsms_library.conversion import _load_factors, convert
from lsms_library.currency import _monetary_columns
from lsms_library.data_access import get_data_file
from lsms_library.local_tools import df_from_orgfile, scan_script_data_refs, source_fingerprint
from lsms_library.paths import countries_root, data_root
from lsms_library.transformations import U_UNKNOWN

COUNTRY = 'Burkina_Faso'
WAVE = '2021-22'
TABLE = 'market_prices'
ROOT = countries_root() / COUNTRY
SCRIPT = ROOT / WAVE / '_' / 'market_prices.py'
SOURCE = ROOT / WAVE / 'Data' / 'Cross_Section' / 'ehcvm_prix_bfa2021.dta'
INDEX = ['t', 'Region', 'Rural', 'j', 'u', 'price_obs']
# Independent allowlist for both the synthetic decoder guard and the live
# comparison. Never use a negative selection, even if the release changes.
FIELDS = (
    'region province commune milieu mois_collecte code_serie prod_desc_prix '
    'prod_lbl_menage variété_menage unite1 unite_lbl variete_id codemarche '
    'periode_collecte releve1 poids1 prix1 releve2 poids2 prix2 releve3 '
    'poids3 prix3 codpr variete annee type_prod'
).split()
LABELS = {
    'region': {1: 'A'}, 'milieu': {1: 'Urbain', 2: 'Rural'},
    'periode_collecte': {2: 'semaine 2', 5: 'quinzaine 1'},
    'type_prod': {1: 'Alimentaire', 2: 'Non alimentaire'},
    **{f'releve{k}': {1: 'Oui', 2: 'Non'} for k in (1, 2, 3)},
}


@pytest.fixture(scope='module')
def adapter():
    spec = importlib.util.spec_from_file_location('bfa_market_2297', SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _forms():
    form = dict(region=1, province=None, commune=3, milieu=1, mois_collecte=12,
                code_serie='000123', prod_desc_prix='Description', prod_lbl_menage='Mil',
                variété_menage='Variety', unite1=None, unite_lbl='', variete_id=None,
                codemarche=75, periode_collecte=5, releve1=1, poids1=1.25, prix1=0,
                releve2=2, poids2=1, prix2=None, releve3=1, poids3=None, prix3=None,
                codpr=7, variete=8, annee=2021, type_prod=1)
    changed = dict(form, prix1=90, prix2=100, releve2=1, prix3=110, poids3=4)
    unit = dict(form, codemarche=None, periode_collecte=None, unite1=147, unite_lbl='m',
                variete_id=2, milieu=2, annee=2022, type_prod=2, releve2=None)
    return pd.DataFrame([form, form, changed, unit], index=[8, 8, 8, 11])


def test_slot_order_preserves_repeats_flags_zeroes_and_missing_values(adapter):
    df = adapter.market_price_observations(_forms(), LABELS, 'dvc:f:x')
    assert list(df.index.names) == INDEX and df.index.is_unique
    assert df.index.get_level_values('price_obs').tolist() == [
        f'row:dvc:f:x:{n}/slot:{k}' for n in range(4) for k in (1, 2, 3)]
    assert df.Reading.tolist() == [1, 2, 3] * 4
    assert df.Price.iloc[0] == 0.0 and df.Price.iloc[1:3].isna().all()
    assert df.Price.iloc[6:9].tolist() == [90, 100, 110]
    assert df.RecordedWeight.iloc[:2].tolist() == [1.25, 1]
    assert df.ReadingFlag.iloc[:3].tolist() == ['Oui', 'Non', 'Oui']
    assert pd.isna(df.RecordedWeight.iloc[2])
    assert pd.isna(df.ReadingFlag.iloc[10]) and df.RecordedWeight.iloc[10] == 1
    assert df.Quantity.isna().all() and df.ProvinceCode.isna().all()
    assert df.SeriesCode.eq('000123').all() and df.Variety.eq('8').all()
    assert df.VarietyID.iloc[:9].isna().all() and df.VarietyID.iloc[9:].eq('2').all()
    assert df.CollectionPeriod.iloc[:9].eq('quinzaine 1').all()
    assert df.CollectionPeriod.iloc[9:].isna().all() and df.MarketCode.iloc[9:].isna().all()
    assert df.SourceUnit.iloc[:9].isna().all() and df.SourceUnitCode.iloc[:9].isna().all()
    assert df.HouseholdProduct.eq('Mil').all()
    assert df.index.get_level_values('j').tolist() == ['Petit mil'] * 9 + ['Mil'] * 3
    assert df.index.get_level_values('u').tolist() == [U_UNKNOWN] * 9 + ['m'] * 3
    assert df.index.get_level_values('Rural').tolist() == ['Urban'] * 9 + ['Rural'] * 3


@pytest.mark.parametrize('field, value', [('region', 44), ('milieu', 0), ('releve2', 3),
                                          ('type_prod', None), ('code_serie', '')])
def test_unusable_identifiers_or_unlabelled_categories_fail(adapter, field, value):
    raw = _forms().assign(**{field: value})
    with pytest.raises(ValueError):
        adapter.market_price_observations(raw, LABELS, 'x')


def test_market_aliases_leave_the_food_tables_intact(adapter):
    def named(table):
        return df_from_orgfile(ROOT / '_' / 'categorical_mapping.org', name=table).set_index(
            'Original Label')

    foods, units = named('harmonize_food'), named('u')
    aliases, pairs = named('market_price_food'), named('market_price_units')
    assert len(aliases) == 10 and aliases.index.is_unique
    assert not aliases.index.intersection(foods.index).size
    assert set(aliases['Preferred Label']) <= set(foods['Preferred Label'])
    assert len(pairs) == 7 and pairs.index.is_unique
    assert set(pairs['Preferred Label']) <= set(units['Preferred Label'])
    card = ll.Country(COUNTRY).categorical_mapping['ehcvm_units'].set_index('Code')
    assert pairs['Code'].astype(int).map(card['Preferred Label']).eq(pairs['Preferred Label']).all()
    native = pd.Series(['unite', 'm', 'annee', 'rouleau', 'tube', 'l', 'l'], dtype='string')
    products = pd.Series(['Sucre morceaux', 'Concentré de tomate', 'Autre poisson frais',
                          'Poisson frais chinsard', 'Café soluble (Nescafé, Chicorée, etc)',
                          'Pain moderne', 'Unlisted'], dtype='string')
    j, u = adapter._display_labels(products, products.notna(), native,
                                   pd.Series([147] * 5 + [101, 147], dtype='Int64'))
    assert u.tolist() == ['Unité', 'm', 'annee', 'rouleau', 'tube', 'Litre', 'l']
    assert j.tolist() == ['Sucre en morceaux', 'Concentré de tomate', 'Autres poissons frais',
                          'Poisson frais', 'Café', 'Pain', 'Unlisted']


def test_schema_hash_and_currency_contract():
    feature = ll.Feature(TABLE)
    assert {COUNTRY, 'Mali'} <= set(feature.countries)
    assert feature.columns == ['Price']
    assert _monetary_columns(TABLE, COUNTRY) == {'Price'}
    assert quantity_audit._SCREENED_COLUMNS[TABLE] == ('Price',)
    assert [x for x in scan_script_data_refs(SCRIPT) if x.endswith('.dta')] == [
        '../Data/Cross_Section/ehcvm_prix_bfa2021.dta']
    assert source_fingerprint(SOURCE).startswith('dvc:' + SOURCE.name + ':')


def test_conversion_example_uses_calendar_year_for_price_only(adapter):
    p = adapter.market_price_observations(_forms(), LABELS, 'x')
    p['Price'] = 100.
    by_year = p.rename_axis(index={'t': 'wave'}).set_index(
        p['Year'].astype(str).rename('t'), append=True)
    factors = _load_factors().query("Country == 'Burkina_Faso'")
    rates = factors.set_index(factors['_date'].dt.year)['FX'].astype(float)
    assert rates[2021] != rates[2022]
    # Compare the declared collection dates with the earlier calculation
    # that used the calendar year as a temporary wave label.
    legacy = convert(by_year, 'FX', country=COUNTRY, interview_dates={})
    result = convert(p, 'FX', country=COUNTRY, table=TABLE)
    assert result.index.equals(p.index)
    assert result.attrs['conversion']['date_sources']['row_date'] == len(p)
    assert result.Price.to_numpy(float) == pytest.approx(legacy.Price.to_numpy(float))
    assert (100 / result.Price.to_numpy(float)) == pytest.approx(p.Year.map(rates).tolist())
    assert result.RecordedWeight.reset_index(drop=True).equals(p.RecordedWeight.reset_index(drop=True))
    assert result.Quantity.isna().all()


@pytest.fixture
def local_copy(monkeypatch, tmp_path, adapter):
    relative = SOURCE.relative_to(countries_root())
    root, cache = tmp_path / 'root', tmp_path / 'cache'
    path, local = root / relative, cache / relative
    path.parent.mkdir(parents=True)
    local.parent.mkdir(parents=True)
    payload = b'synthetic'
    local.write_bytes(payload)
    path.with_suffix('.dta.dvc').write_text(yaml.safe_dump({'outs': [{
        'md5': hashlib.md5(payload, usedforsecurity=False).hexdigest(),
        'hash': 'md5', 'path': path.name, 'size': len(payload)}]}))
    monkeypatch.setattr(adapter, 'countries_root', lambda: root)
    monkeypatch.setattr(adapter, 'data_root', lambda: cache)

    def fetch(query):
        assert query == relative
        return local

    monkeypatch.setattr(adapter, 'get_data_file', fetch)
    return path, local


@pytest.mark.parametrize('mode', ['ok', 'stale', 'intree', 'extra', 'absent', 'short'])
def test_projection_and_transport_guards(adapter, monkeypatch, local_copy, mode):
    path, local = local_copy
    seen = []

    class ApprovedLabels:
        def __getitem__(self, key):
            return LABELS[key]

    def read(file, *, usecols, apply_value_formats):
        assert mode not in {'stale', 'intree'}
        assert Path(file) == local and len(usecols) == len(FIELDS) and set(usecols) == set(FIELDS)
        assert apply_value_formats is False
        seen.append(True)
        frame = _forms()
        if mode == 'extra':
            frame['unused'] = 'withheld'
        if mode == 'absent':
            frame = frame.drop(columns='prix3')
        return frame, SimpleNamespace(number_rows=3 if mode == 'short' else 4,
                                      variable_value_labels=ApprovedLabels())

    monkeypatch.setattr(adapter.pyreadstat, 'read_dta', read)
    if mode == 'stale':
        local.write_bytes(b'corrupted')
    if mode == 'intree':
        path.write_bytes(b'synthetic')
    if mode != 'ok':
        with pytest.raises(ValueError) as err:
            adapter._read_form(path)
        assert 'unused' not in str(err.value) and 'withheld' not in str(err.value)
    else:
        frame, labels = adapter._read_form(path)
        assert seen == [True] and labels == LABELS and frame.equals(_forms())


@pytest.fixture(scope='module')
def delivered():
    return ll.Country(COUNTRY).market_prices()


def _same(got, expected, column):
    """Report only the failed column, never rows or place codes."""
    matched = got.reset_index(drop=True).astype('string').equals(expected.astype('string'))
    assert matched, column


@pytest.mark.requires_s3
class TestReleased:
    def test_all_approved_fields_survive_in_release_order(self, delivered):
        import pyreadstat

        relative = SOURCE.relative_to(countries_root())
        path = get_data_file(relative)
        assert path.resolve() == data_root().resolve() / relative
        raw, meta = pyreadstat.read_dta(str(path), usecols=FIELDS, apply_value_formats=False)
        assert len(raw) == 214_270 and len(delivered) == 3 * len(raw)
        obs = delivered.index.get_level_values('price_obs')
        assert obs.is_unique and list(delivered.index.names) == INDEX
        prefix = 'row:' + source_fingerprint(SOURCE)
        native = {
            'RegionCode': 'region', 'ProvinceCode': 'province', 'CommuneCode': 'commune',
            'MarketCode': 'codemarche', 'SourceProductCode': 'codpr', 'SourceUnitCode': 'unite1',
            'Variety': 'variete', 'VarietyID': 'variete_id', 'Year': 'annee', 'Month': 'mois_collecte'}
        text = {'SeriesCode': 'code_serie', 'Description': 'prod_desc_prix',
                'HouseholdProduct': 'prod_lbl_menage', 'HouseholdVariety': 'variété_menage',
                'SourceUnit': 'unite_lbl'}
        for k in (1, 2, 3):
            positions = obs.get_indexer([f'{prefix}:{n}/slot:{k}' for n in range(len(raw))])
            assert (positions >= 0).all()
            got = delivered.take(positions).reset_index()
            assert got.Reading.eq(k).all()
            for output, source in native.items():
                _same(got[output], raw[source].astype('Int64'), output)
            for output, source in text.items():
                _same(got[output], raw[source].replace('', pd.NA), output)
            for output, source in {'CollectionPeriod': 'periode_collecte',
                                   'ReadingFlag': f'releve{k}', 'ProductType': 'type_prod',
                                   'Rural': 'milieu'}.items():
                want = raw[source].map(meta.variable_value_labels[source])
                if output == 'Rural':
                    want = want.replace('Urbain', 'Urban')
                _same(got[output], want, output)
            for output, source in [('Price', f'prix{k}'), ('RecordedWeight', f'poids{k}')]:
                matched = np.array_equal(got[output].to_numpy(float, na_value=np.nan),
                                         raw[source].to_numpy(float), equal_nan=True)
                assert matched, output

    def test_labels_follow_product_text_and_keep_the_native_distinctions(self, delivered):
        products = delivered.reset_index()[['j', 'HouseholdProduct', 'ProductType',
                                            'SourceProductCode']].drop_duplicates()
        food = products.ProductType.eq('Alimentaire')
        assert food.sum() == 77 and (~food).sum() == 76
        assert products.loc[~food, 'j'].eq(products.loc[~food, 'HouseholdProduct']).all()
        org = ROOT / '_' / 'categorical_mapping.org'
        names = df_from_orgfile(org, name='harmonize_food')
        aliases = df_from_orgfile(org, name='market_price_food')
        # Aggregate-only entries have no source spelling to decode.
        named = names['Original Label'].fillna('').str.strip().ne('')
        assert products.loc[food, 'HouseholdProduct'].fillna('').str.strip().ne('').all()
        labels = pd.concat([names.loc[named], aliases]).set_index(
            'Original Label', verify_integrity=True)['Preferred Label']
        matched = products.loc[food, 'HouseholdProduct'].map(labels)
        matched = matched.fillna(products.loc[food, 'HouseholdProduct'])
        assert products.loc[food, 'j'].eq(matched).all()
        assert set(aliases['Original Label']) <= set(products.loc[food, 'HouseholdProduct'])

    def test_unpriced_slots_and_native_dimensions(self, delivered):
        p = delivered
        assert p.Quantity.isna().all() and p.Price.eq(0).sum() == 1
        assert p.groupby('Reading').Price.count().to_dict() == {1: 185954, 2: 104790, 3: 101465}
        assert p.groupby('Year').Price.count().to_dict() == {2021: 59037, 2022: 333172}
        assert p.groupby('Reading').RecordedWeight.count().tolist() == [198802, 197630, 195128]
        assert (p.Price.isna() & p.RecordedWeight.notna()).sum() == 199351
        assert (p.Price.isna() & p.RecordedWeight.isna() & p.ReadingFlag.notna()).sum() == 51250
        assert (p.Price.isna() & p.ReadingFlag.eq('Oui')).sum() == 22827
        assert p.MarketCode.nunique() == 63 and p.MarketCode.notna().sum() == 3 * 129662
        assert p.SeriesCode.str.startswith('0').sum() == 3 * 200577
        assert p.SeriesCode.nunique() == p.groupby(['SourceProductCode', 'Variety']).ngroups == 304
        assert p.index.get_level_values('u').isin([U_UNKNOWN]).sum() == 3 * 129662
        assert p.loc[p.SourceUnitCode.eq('147'), 'SourceUnit'].nunique() == 5
        assert p.index.get_level_values('u').nunique() == 12
        assert 'id_converted' not in p.attrs
        assert not {'i', 'v', 'pid', 'Week', 'PriceSource'} & set(p.columns)
        with pytest.raises(ValueError, match='household'):
            ll.Country(COUNTRY).market_prices(market='Region')

    def test_public_surfaces_agree(self, delivered):
        wave = ll.Country(COUNTRY)[WAVE].market_prices()
        assert list(wave.index.names) == INDEX and len(wave) == len(delivered)
        assert wave.Quantity.isna().all()
        with pytest.warns(UserWarning, match='all-NaN.*Quantity'):
            feat = ll.Feature(TABLE)([COUNTRY])
        assert list(feat.index.names) == ['country', *INDEX, 'currency']
        assert set(feat.index.get_level_values('currency')) == {'XOF'}
        assert 'Quantity' not in feat and len(feat) == len(delivered)
        for other in (wave, feat):
            obs = other.index.get_level_values('price_obs')
            positions = obs.get_indexer(delivered.index.get_level_values('price_obs'))
            assert (positions >= 0).all()
            for key in ['Price', 'RecordedWeight', 'Reading', 'SeriesCode', 'SourceProductCode',
                        'SourceUnit', 'SourceUnitCode', 'ReadingFlag']:
                _same(other[key].take(positions), delivered[key].reset_index(drop=True), key)

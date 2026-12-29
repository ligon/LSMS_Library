"""Independent market readings, Burkina Faso 2021–22 (GH #2297).

Only the held 6277 cross-section has this file. Each form has three slots.
Even an unpriced slot can carry a weight or a flag. The file does not
establish the scale of the weights. See the country notes and ledger §4.
"""
import hashlib
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pyreadstat
import yaml

from lsms_library.data_access import get_data_file
from lsms_library.local_tools import get_categorical_mapping, source_fingerprint, to_parquet
from lsms_library.missing_codes import apply_on_read
from lsms_library.paths import countries_root, data_root
from lsms_library.transformations import U_UNKNOWN


SOURCE = '../Data/Cross_Section/ehcvm_prix_bfa2021.dta'
SLOTS = (1, 2, 3)
# Positive projection at the decoder, including on release changes. No
# unselected fields, value-label tables or market names enter the builder.
COLUMNS = (
    'region', 'province', 'commune', 'milieu', 'mois_collecte', 'code_serie',
    'prod_desc_prix', 'prod_lbl_menage', 'variété_menage', 'unite1', 'unite_lbl',
    'variete_id', 'codemarche', 'periode_collecte', 'codpr', 'variete', 'annee',
    'type_prod', 'releve1', 'poids1', 'prix1', 'releve2', 'poids2', 'prix2',
    'releve3', 'poids3', 'prix3',
)
LABELS = ('region', 'milieu', 'periode_collecte', 'type_prod', 'releve1', 'releve2', 'releve3')


def _read_form(path):
    """Fetch through the library and decode only the public columns (ledger §5).

    The regular get_dataframe(columns=...) can decode the entire Stata
    file before selecting columns. Check the materialized copy against
    the sidecar because get_data_file can reuse a previous local copy.
    """
    relative = path.relative_to(countries_root())
    if path.exists() or path.is_symlink():
        raise ValueError('market_prices refuses a raw file in the country configuration tree')
    record, = yaml.safe_load(path.with_suffix('.dta.dvc').read_bytes())['outs']
    if record['path'] != path.name or record['hash'] != 'md5':
        raise ValueError('market_prices needs a matching DVC file declaration')
    local = get_data_file(relative)
    if local is None:
        raise FileNotFoundError(f'market_prices could not fetch {relative}')
    if local.resolve() != data_root().resolve() / relative:
        raise ValueError('market_prices received a file outside its declared cache path')
    with local.open('rb') as stream:
        digest = hashlib.file_digest(stream, lambda: hashlib.md5(usedforsecurity=False))
    if local.stat().st_size != record['size'] or digest.hexdigest() != record['md5']:
        raise ValueError('market_prices cache copy does not match its DVC sidecar')

    raw, meta = pyreadstat.read_dta(str(local), usecols=list(COLUMNS), apply_value_formats=False)
    if (len(raw) != meta.number_rows or not raw.columns.is_unique
            or set(raw.columns) != set(COLUMNS)):
        raise ValueError('Incomplete or unexpected Burkina Faso market_prices projection')
    labels = {name: meta.variable_value_labels[name] for name in LABELS}
    return apply_on_read(raw, path), labels


def _display_labels(products, food, units, unit_codes):
    """Apply named market aliases without changing the household tables (ledger §5)."""
    root = countries_root() / 'Burkina_Faso'
    dirs = [str(root / '2021-22' / '_'), str(root / '_')]

    def table(name, **columns):
        return get_categorical_mapping(
            tablename=name, idxvars='Original Label', dirs=dirs, asdict=False,
            **{'Preferred Label': 'Preferred Label', **columns})

    # The price and food files give many numbers to different foods.
    # Crosswalk entries without an original label cannot identify a product.
    original = table('harmonize_food')
    names = original.loc[original.index.notna()].to_dict()
    names.update(table('market_price_food').to_dict())
    j = products.map(names).where(food).fillna(products)

    # For instance, five distinct market unit names share code 147.
    pairs = table('market_price_units', Code='Code')
    matches = units.map(pairs['Code']).astype('Int64').eq(unit_codes)
    u = units.map(pairs['Preferred Label']).where(matches).fillna(units)
    return j.astype('string'), u.astype('string').fillna(U_UNKNOWN)


def market_price_observations(raw, labels, fingerprint):
    """Keep release order and native slot numbers, regardless of the flag."""
    raw = raw.reset_index(drop=True)

    def code(key):
        return pd.to_numeric(raw[key], errors='raise').astype('Int64')

    def text(key):
        return raw[key].astype('string').replace('', pd.NA)

    def label(key):
        values = code(key)
        result = values.map(labels[key]).astype('string')
        if (values.notna() & result.isna()).any():
            raise ValueError(f'Unlabelled {key} code in Burkina Faso market_prices')
        return result

    products = text('prod_lbl_menage')
    units = text('unite_lbl')
    unit_codes = code('unite1')
    product_type = label('type_prod')
    rural = label('milieu').replace('Urbain', 'Urban')
    if not rural.isin(['Urban', 'Rural']).all() or not product_type.isin(
            ['Alimentaire', 'Non alimentaire']).all():
        raise ValueError('Check Burkina Faso market_prices milieu or product type')
    j, u = _display_labels(products, product_type.eq('Alimentaire'), units, unit_codes)
    base = pd.DataFrame({
        't': '2021-22', 'Region': label('region'), 'Rural': rural, 'j': j, 'u': u,
        'Year': code('annee'), 'Month': code('mois_collecte'),
        'Variety': code('variete').astype('string'),
        'Description': text('prod_desc_prix'),
        'SourceProductCode': code('codpr').astype('string'),
        'SourceUnit': units, 'SourceUnitCode': unit_codes.astype('string'),
        'CollectionPeriod': label('periode_collecte'),
        'RegionCode': code('region').astype('string'),
        'ProvinceCode': code('province').astype('string'),
        'CommuneCode': code('commune').astype('string'),
        'MarketCode': code('codemarche').astype('string'),
        'SeriesCode': text('code_serie'), 'HouseholdProduct': products,
        'HouseholdVariety': text('variété_menage'),
        'VarietyID': code('variete_id').astype('string'), 'ProductType': product_type,
    })
    required = ['Region', 'j', 'Year', 'Month', 'Variety', 'SourceProductCode',
                'CommuneCode', 'SeriesCode']
    if base[required].isna().any().any():
        raise ValueError('Blank required field in Burkina Faso market_prices')

    def numbers(stem):
        fields = [f'{stem}{k}' for k in SLOTS]
        return raw[fields].to_numpy(dtype=float, na_value=np.nan).ravel()

    flags = pd.concat([label(f'releve{k}') for k in SLOTS], axis=1)
    slots = pd.DataFrame({
        'price_obs': [f'row:{fingerprint}:{n}/slot:{k}' for n in base.index for k in SLOTS],
        'Price': numbers('prix'), 'Quantity': np.nan,
        'Reading': np.tile(SLOTS, len(base)), 'RecordedWeight': numbers('poids'),
        'ReadingFlag': pd.array(flags.to_numpy().ravel(), dtype='string'),
    })
    forms = base.loc[base.index.repeat(len(SLOTS))].reset_index(drop=True)
    out = pd.concat([slots, forms], axis=1)
    return out.set_index(['t', 'Region', 'Rural', 'j', 'u', 'price_obs'])


def build_wave():
    path = Path(os.path.normpath(Path(__file__).resolve().parent / SOURCE))
    raw, labels = _read_form(path)
    return market_price_observations(raw, labels, source_fingerprint(path))


if __name__ == '__main__':
    to_parquet(build_wave(), 'market_prices.parquet')

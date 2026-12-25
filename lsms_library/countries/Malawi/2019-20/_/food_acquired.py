#!/usr/bin/env python
"""Malawi 2019-20 food: the lines as recorded, their weights, and the served table.

Unit 23, OTHER (SPECIFY), is read from its text (GH #2457): see malawi.attach_specify_factors,
the derivation registry and Malawi/_/CONTENTS.org, 2026-12-24.
"""
import contextlib
import sys
from pathlib import Path

import pandas as pd

from lsms_library.derivations import union_keys
from lsms_library.local_tools import format_id, get_dataframe, to_parquet
from lsms_library.transformations import U_UNKNOWN

HERE = Path(__file__).resolve().parent
sys.path.append(str(HERE.parents[1] / '_'))
from malawi import (handling_unusual_units, published_food_factors, attach_food_factors,  # noqa: E402
                    food_acquired_to_canonical, normalize_food_label, recorded_food_lines,
                    is_other_specify_code, specify_text_factors, attach_specify_factors,
                    solid_volume_label, _states_metric_amount)

wave = '2019-20'
SOURCES = ('consumed', 'bought', 'produced', 'gifted')
SERVED_AS = {'bought': 'purchased', 'produced': 'produced', 'gifted': 'inkind'}
FILES = {'xs': '../Data/Cross_Sectional/HH_MOD_G1.dta', 'panel': '../Data/Panel/hh_mod_g1_19.dta'}

# How a line of unit 23 was read from its text.  A named unit without a figure keeps
# the text as its unit and has no key.
KG_IN_TEXT = 'Malawi::food_acquired::kg-in-unit-text'
FACTOR_OF_TEXT = 'Malawi::food_acquired::kg-factor-of-unit-text'
VOLUME_IN_TEXT = 'Malawi::food_acquired::volume-in-unit-text'

# Specify texts (unit 23) read as something else than written, one by one.
# The amounts are clear; 350 litres of juice is a slip whose meaning is not
# recorded, so that line has no usable unit.
SPECIFY_TEXTS = {
    '90 ZZGRAM PACKET': '90 GRAM PACKET', 'KKILOGRAM': 'KILOGRAM', '1 KG PACKET': '1KG PACKET',
    "LITRE'S": 'LITRES', 'HALF LITER': '0.5 LITRE', 'HALF LITR': '0.5 LITRE',
    'QUOTER LITRE BOTTLE': '0.25 LITRE BOTTLE', 'QUOTER LITTLER BOTTLE': '0.25 LITRE BOTTLE',
    'MILTERS': 'MILLILITRES', 'MILLTRE': 'MILLILITRE', '350L BOTTLE': pd.NA}

# Foods that are liquid as bought: milk, sour milk, yoghurt, oil, two sauces, honey and drinks.
LIQUID_FOODS = {'701', '705', '706', '803', '813', '814', '817', *(str(n) for n in range(904, 917))}

columns_dict = {'case_id': 'j', 'y4_hhid': 'j', 'hh_g02': 'i', 'hh_g05': 'expenditure',
                'hh_g03a': 'quantity_consumed', 'hh_g03b': 'unitcode_consumed', 'hh_g03b_label': 'units_consumed', 'hh_g03b_oth': 'unitsdetail_consumed',
                'hh_g04a': 'quantity_bought', 'hh_g04b': 'unitcode_bought', 'hh_g04b_label': 'units_bought', 'hh_g04b_oth': 'unitsdetail_bought',
                'hh_g06a': 'quantity_produced', 'hh_g06b': 'unitcode_produced', 'hh_g06b_label': 'units_produced', 'hh_g06b_oth': 'unitsdetail_produced',
                'hh_g07a': 'quantity_gifted', 'hh_g07b': 'unitcode_gifted', 'hh_g07b_label': 'units_gifted', 'hh_g07b_oth': 'unitsdetail_gifted'}


def read_food_lines():
    """Every line that records an acquisition, both halves, with region and food number."""
    df = get_dataframe('../Data/Cross_Sectional/HH_MOD_G1.dta', convert_categoricals=True)
    panel_df = get_dataframe('../Data/Panel/hh_mod_g1_19.dta', convert_categoricals=True)
    # The item NUMBER: ten foods share the label 'Other (specify)', and only 414
    # has published factors.
    for half, name in ((df, 'xs'), (panel_df, 'panel')):
        raw = get_dataframe(FILES[name], convert_categoricals=False)
        assert len(raw) == len(half)
        half['item_code'] = pd.array(raw['hh_g02'], dtype='Int64')
        half['food_obs'] = [f'{name}:{n}' for n in range(len(half))]

    # Read region directly from household modules for conversion table merge
    hh_cs = get_dataframe('../Data/Cross_Sectional/hh_mod_a_filt.dta', convert_categoricals=True)
    hh_pn = get_dataframe('../Data/Panel/hh_mod_a_filt_19.dta', convert_categoricals=True)
    regions_cs = hh_cs[['case_id', 'region']].rename(columns={'case_id': 'j'})
    regions_pn = hh_pn[['y4_hhid', 'region']].rename(columns={'y4_hhid': 'j'})
    # The same household-id keyspace the wave's cs_i mapping applies to sample and
    # household_roster (GH #1278): cross-sectional cases get the 'cs-19-' prefix,
    # panel cases stay bare; both pass through format_id.  Done here too so the
    # `regions` join below (keyed on j) still matches once `df`'s ids are prefixed.
    regions_cs['j'] = 'cs-19-' + regions_cs['j'].apply(format_id)
    regions_pn['j'] = regions_pn['j'].apply(format_id)
    regions = pd.concat([regions_cs, regions_pn]).drop_duplicates().set_index('j')['region']
    regions = regions.replace({'South': 'Southern'})
    regions.name = 'm'

    keep = ['item_code', 'food_obs', *dict.fromkeys(columns_dict.values())]
    df = df.rename(columns_dict, axis=1).loc[:, keep]
    panel_df = panel_df.rename(columns_dict, axis=1).loc[:, keep]
    df['j'] = 'cs-19-' + df['j'].apply(format_id)
    panel_df['j'] = panel_df['j'].apply(format_id)
    df = pd.concat([df, panel_df], axis=0)
    df['i'] = normalize_food_label(df['i'].astype(str).str.capitalize())

    cols = ['quantity_consumed', 'expenditure', 'quantity_bought', 'quantity_produced', 'quantity_gifted']
    df[cols] = df[cols].apply(pd.to_numeric, errors='coerce')
    df = recorded_food_lines(df)

    df = df.set_index(['j', 'i'])
    df = df.join(regions).replace(r'^\s*$', pd.NA, regex=True)
    for s in SOURCES:
        df[f'unitcode_{s}'] = df[f'unitcode_{s}'].str.upper()
    return df.reset_index()


def weigh_food_lines(df, conversions, factor_items):
    """Add ``cfactor_<source>``, ``u_<source>`` and ``read_<source>``, the key of the reading."""
    # Published kilograms per unit, by region, food number and unit.  The file has
    # one factor per cell except unit 23, OTHER (SPECIFY), where it has one per
    # specify text: a line reads the figure of its own text (attach_specify_factors).
    conversions = conversions.assign(region=conversions['region'].replace({'South': 'Southern'}))
    by_text, by_name = specify_text_factors(conversions, factor_items, by='item_code')
    conversions['unit_code'] = conversions['unit_code'].mask(is_other_specify_code(conversions['unit_code']))
    df = attach_food_factors(df, published_food_factors(conversions, factor_items, by='item_code'),
                             factor_items, by='item_code', food='item_code')
    for s in SOURCES:
        df[f'unitsdetail_{s}'] = df[f'unitsdetail_{s}'].replace(SPECIFY_TEXTS)
    df = attach_specify_factors(df, by_text, by_name, food='item_code')
    # A volume of a solid food has no weight, unless the file prints a figure for that text.
    solid = ~df['item_code'].astype('string').isin(LIQUID_FOODS)
    volumes = {}
    for s in SOURCES:
        volume = solid & is_other_specify_code(df[f'unitcode_{s}']).to_numpy() & df[f'cfactor_{s}'].isna()
        text = df[f'unitsdetail_{s}'].astype('string')
        label = text.where(~volume, text.map(solid_volume_label)).astype('string')
        volumes[s] = label.ne(text).fillna(False).to_numpy(dtype=bool)
        df[f'unitsdetail_{s}'] = df[f'unitsdetail_{s}'].mask(volumes[s], label)
    df = df.set_index(['j', 'i'])
    df = handling_unusual_units(df, suffixes=list(SOURCES))

    # GH #1074 ruling (@ligon 2026-11-03): a row served u = 'Unknown' ("no unit
    # recorded") has no code-23 OTHER (SPECIFY) factor.  The factor is read above
    # from the raw text; handling_unusual_units decides what names no unit.
    for s in ['consumed', 'bought', 'produced', 'gifted']:
        other = is_other_specify_code(df[f'unitcode_{s}']).to_numpy()
        no_unit = df[f'u_{s}'].eq(U_UNKNOWN).fillna(False).to_numpy() & other
        df[f'cfactor_{s}'] = df[f'cfactor_{s}'].mask(no_unit)
        read = pd.Series(pd.NA, index=df.index, dtype='string')
        read = read.mask(other & df[f'u_{s}'].map(_states_metric_amount).to_numpy(dtype=bool), KG_IN_TEXT)
        read = read.mask(volumes[s], VOLUME_IN_TEXT)
        df[f'read_{s}'] = read.mask(other & df[f'cfactor_{s}'].notna().to_numpy(), FACTOR_OF_TEXT)
    return df.reset_index().assign(t=wave)


def _canonical(df):
    return food_acquired_to_canonical(df.set_index(['j', 't', 'i']), wave=wave)


def _lines_read(df, key):
    """``df`` with only the quantities whose unit text was read as ``key`` says."""
    return df.assign(expenditure=float('nan'), **{
        f'quantity_{s}': df[f'quantity_{s}'].where(df[f'read_{s}'].eq(key).fillna(False).to_numpy(dtype=bool))
        for s in SOURCES})


def derive_unit_text(df):
    """The served table of weighed lines, with the key of every row read from a text.

    The rows of a key are found by serving its lines alone, so a row that sums
    a line read from its text with another line has the key too.
    """
    out = _canonical(df)
    keys = pd.DataFrame(index=out.index)
    for key in (KG_IN_TEXT, FACTOR_OF_TEXT, VOLUME_IN_TEXT):
        rows = _canonical(_lines_read(df, key)).index
        assert rows.isin(out.index).all(), key
        keys[key] = pd.Series(key, index=rows, dtype='string').reindex(out.index)
    some = keys.notna().any(axis=1).to_numpy()
    out['Derivation'] = pd.Series(pd.NA, index=out.index, dtype='string')
    out.loc[some, 'Derivation'] = [union_keys(row) for row in keys[some].itertuples(index=False)]
    return out


def read_factors():
    """The published weights, and which of its foods each household food reads (GH #2398)."""
    return (get_dataframe('../Data/Cross_Sectional/ihs_foodconversion_factor_2020.dta', convert_categoricals=True),
            pd.read_csv('kg_factor_items.csv', dtype='string'))


def _inputs(key, wave):
    """The survey answers behind the rows of ``key``, original names, one row per line and source.

    ``kg_per_unit`` is the published figure used, by the ``region`` of the household.
    """
    from lsms_library.country import _apply_build_categorical_mappings
    if wave != '2019-20':
        raise ValueError(f'{key} applies only to 2019-20')
    with contextlib.chdir(HERE):
        lines = weigh_food_lines(read_food_lines(), *read_factors())
        raw = pd.concat([get_dataframe(path, convert_categoricals=True)
                         .assign(food_obs=lambda x, half=half: [f'{half}:{n}' for n in range(len(x))])
                         for half, path in FILES.items()]).set_index('food_obs')
        # One household per line, so that no two lines share a served row.
        own = _canonical(_lines_read(lines, key).assign(j=lines['j'] + '|' + lines['food_obs']))
    own = _apply_build_categorical_mappings('Malawi', own).reset_index()   # 'kg' is served as 'Kilogramme'
    own[['i', 'food_obs']] = own['i'].str.rsplit('|', n=1, expand=True)
    lines = lines.set_index('food_obs')
    out = raw.reindex(own['food_obs'])[[c for c in raw.columns if c in columns_dict]]
    out['region'] = lines['m'].reindex(own['food_obs']).to_numpy()
    source = own['s'].map({v: k for k, v in SERVED_AS.items()})
    out['kg_per_unit'] = float('nan')
    for s in SERVED_AS:
        out['kg_per_unit'] = out['kg_per_unit'].mask(
            source.eq(s).to_numpy(), lines[f'cfactor_{s}'].reindex(own['food_obs']).to_numpy(dtype=float))
    out.index = pd.MultiIndex.from_frame(own[['t', 'i', 'j', 'u', 's', 'food_obs']])
    return out


def inputs_kg_in_unit_text(wave='2019-20'):
    return _inputs(KG_IN_TEXT, wave)


def inputs_kg_factor_of_unit_text(wave='2019-20'):
    return _inputs(FACTOR_OF_TEXT, wave)


def inputs_volume_in_unit_text(wave='2019-20'):
    return _inputs(VOLUME_IN_TEXT, wave)


if __name__ == '__main__':
    to_parquet(derive_unit_text(weigh_food_lines(read_food_lines(), *read_factors())), 'food_acquired.parquet')

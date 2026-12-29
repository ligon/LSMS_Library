"""Invented 2021-22 s16a rows, own-release cards and independent key/mask controls."""
import importlib.util
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools, transformations as T
from lsms_library.paths import countries_root
from tests.test_mali_1483_header_adapter_20261110 import public_native

MALI = countries_root() / 'Mali'
DIR = MALI / '2021-22/_'
WAVE = '2021-22'
KEYS = ['t', 'i', 'plot_id', 'input', 'crop']
CROP = '(not crop-specific)'
DAP = 'DAP et autres engrais inorganiques'
ANSWERS = [
    ('s16aq27', 'Inorganic Fertilizer?', 2655),
    ('s16aq22', 'Manure?', 1797),
    ('s16aq30', 'Phytosanitary products?', 2692),
]
INORGANIC = [
    ('s16aq29a1', 's16aq29a2', 'Urea', 2655, 318),
    ('s16aq29b1', 's16aq29b2', 'Engrais inorganiques - Phosphates', 2655, 1805),
    ('s16aq29c1', 's16aq29c2', 'NPK', 2655, 1620),
    ('s16aq29d1', 's16aq29d2', DAP, 2655, 2203),
]
OTHER = [
    ('s16aq24a', 's16aq24b', 'Manure', 1493, 0),
    ('s16aq31a1', 's16aq31a2', 'Pesticide', 2692, 2093),
    ('s16aq31b1', 's16aq31b2', 'Fungicide', 2692, 2339),
    ('s16aq31c1', 's16aq31c2', 'Herbicide', 2692, 154),
    ('s16aq31d1', 's16aq31d2', 'Other phytosanitary', 2692, 2593),
]
AMOUNTS = INORGANIC + OTHER


@pytest.fixture
def driver(monkeypatch):
    monkeypatch.chdir(DIR)
    monkeypatch.setattr(sys, 'path', sys.path[:])
    spec = importlib.util.spec_from_file_location('mali_s16a_2021_plot_inputs', DIR / 'plot_inputs.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def raw(*rows):
    base = dict(grappe=12, menage=3, s16aq02=2, s16aq03=1, s16aq23=np.nan)
    base.update({q: np.nan for q, _, _ in ANSWERS})
    base.update({field: np.nan for q, u, *_ in AMOUNTS for field in (q, u)})
    return pd.DataFrame([dict(base, **row) for row in rows], dtype='float64')


def test_independent_order_and_use_amount_masks(driver):
    src = raw(
        dict(s16aq27=1, s16aq29a1=10, s16aq29a2=1, s16aq29b1=98, s16aq29b2=2,
             s16aq29c1=0, s16aq29d1=9999, s16aq29d2=3,
             s16aq22=1, s16aq24a=98, s16aq24b=9, s16aq23=3,
             s16aq30=2, s16aq31a1=1, s16aq31a2=1),
        dict(s16aq03=2, s16aq22=1, s16aq24a=98,
             s16aq30=1, s16aq31a1=0, s16aq31b1=2, s16aq31b2=2,
             s16aq31c1=3, s16aq31c2=3, s16aq31d1=4, s16aq31d2=4),
        dict(s16aq03=3, s16aq27=2, s16aq22=2, s16aq24a=9999, s16aq24b=9,
             s16aq31d1=98, s16aq31d2=2),
        dict(s16aq03=np.nan, s16aq24b=2, s16aq31d2=3),
    )
    src.index = [3, 3, 2, 2]
    before = src.copy(deep=True)
    got = driver.ehcvm_2021_parcel_inputs(src)
    pd.testing.assert_frame_equal(src, before, check_exact=True)
    assert got.index.is_unique and list(got.index.names) == KEYS
    assert set(got.index.get_level_values('t')) == {WAVE}
    assert set(got.index.get_level_values('i')) == {'EHCVM21_12003'}
    assert set(got.index.get_level_values('crop')) == {CROP}
    assert got['Applied'].dtype == 'boolean'
    assert got[['Purchased', 'Quantity_purchased', 'Improved']].isna().all().all()
    out = got.reset_index()[['plot_id', 'input', 'Quantity', 'u', 'Applied']].astype('object')
    assert list(out.where(out.notna(), None).itertuples(index=False, name=None)) == [
        ('2_1', 'Inorganic Fertilizer?', None, 'Unknown', True),
        ('2_3', 'Inorganic Fertilizer?', None, 'Unknown', False),
        ('2_1', 'Urea', 10.0, 'Kg', None),
        ('2_1', 'Engrais inorganiques - Phosphates', 98.0, 'Tonne', None),
        ('2_1', 'NPK', 0.0, 'Unknown', None),
        ('2_1', DAP, 9999.0, 'Sac', None),
        ('2_1', 'Manure?', None, 'Unknown', True),
        ('2_2', 'Manure?', None, 'Unknown', True),
        ('2_3', 'Manure?', None, 'Unknown', False),
        ('2_1', 'Phytosanitary products?', None, 'Unknown', False),
        ('2_2', 'Phytosanitary products?', None, 'Unknown', True),
        ('2_3', 'Manure', 9999.0, 'Camion benne', None),
        ('2_1', 'Pesticide', 1.0, 'Gramme', None),
        ('2_2', 'Pesticide', 0.0, 'Unknown', None),
        ('2_2', 'Fungicide', 2.0, 'Kg', None),
        ('2_2', 'Herbicide', 3.0, 'Litre', None),
        ('2_2', 'Other phytosanitary', 4.0, 'Sachet', None),
        ('2_3', 'Other phytosanitary', 98.0, 'Kg', None),
    ]


@pytest.mark.parametrize('code,label', [
    (1, 'Kg'), (2, 'Gros sac'), (3, 'Sac moyen'), (4, 'Petit sac'),
    (5, 'Cart (donkey)'), (6, 'Cart (ox)'), (7, 'Seau'), (8, 'Panier'),
    (9, 'Camion benne'), (10, 'Autre'),
])
def test_each_own_manure_unit_and_no_bag_mass(driver, code, label):
    got = driver.ehcvm_2021_parcel_inputs(raw(dict(s16aq24a=5, s16aq24b=code)))
    assert got.u.tolist() == [label]
    if code in (2, 3, 4):
        assert T._kg_factor_series_with_declared(got).isna().all()
        # Public Country may attach declared masses. The actual configured
        # lookup has no entry for any of these plain names.
        from lsms_library import Country
        country = Country('Mali')
        finalized_units = country._apply_categorical_mappings(got)
        assert finalized_units.u.tolist() == [label]
        declared = country._unit_kg_factors()
        assert label.lower() not in declared
        assert T._kg_factor_series_with_declared(finalized_units, unit_kg=declared).isna().all()


@pytest.mark.parametrize('row,error', [
    (dict(s16aq22=9), 'use codes not 1/2'),
    (dict(s16aq27=1.5), 'use codes not 1/2'),
    (dict(s16aq30=1, s16aq02=np.nan), 'no field/parcel number'),
    (dict(s16aq29d1=0, s16aq03=np.nan), 'no field/parcel number'),
    (dict(s16aq24a=5, menage=0), 'positive integer key'),
    (dict(s16aq31b1=1, grappe=1.1), 'positive integer key'),
    (dict(s16aq31a1=4, s16aq31a2=4.5), 'integral unit codes'),
    (dict(s16aq29a1=4, s16aq29a2=5), 'unlisted unit labels'),
    (dict(s16aq31b1=4, s16aq31b2=8), 'unlisted unit labels'),
    (dict(s16aq24a=4, s16aq24b=11), 'unlisted unit labels'),
    (dict(s16aq24a=np.inf), 'finite quantities'),
])
def test_content_and_card_guards(driver, row, error):
    with pytest.raises(ValueError, match=error):
        driver.ehcvm_2021_parcel_inputs(raw(row))


def test_raw_codes_not_prefixed_display_labels_and_no_mixed_amount_card(driver):
    src = raw(dict(s16aq22=1, s16aq24a=7))
    for field, label in [('s16aq22', '1. Oui'), ('s16aq24a', '98. Parcage'), ('s16aq24b', '2. Gros sac')]:
        invalid = src.assign(**{field: [label]})
        with pytest.raises(ValueError, match=field + ' requires numeric source data'):
            driver.ehcvm_2021_parcel_inputs(invalid)


def test_duplicate_placeholder_and_missing_schema(driver):
    with pytest.raises(ValueError, match='repeats a parcel key'):
        driver.ehcvm_2021_parcel_inputs(raw(dict(s16aq22=1), dict(s16aq31a1=1)))
    assert driver.ehcvm_2021_parcel_inputs(raw(dict(s16aq03=np.nan, s16aq24b=2))).empty
    with pytest.raises(ValueError, match='lacks.*s16aq31d2'):
        driver.ehcvm_2021_parcel_inputs(raw({}).drop(columns='s16aq31d2'))


def test_fabricated_marginals_and_complete_ordinal_keys(driver):
    # The receipts give only counts. This is an invented allocation of
    # those marginals to keys, not reconstructed native rows or a replay.
    complete, wide = 6638, 9924
    pos = np.arange(wide)
    frame = pd.DataFrame({'grappe': pos // 50 + 1, 'menage': pos % 50 + 1,
                          's16aq02': np.where(pos < complete, 1, np.nan),
                          's16aq03': np.where(pos < complete, 2, np.nan)})
    for q, _, yes in ANSWERS:
        frame[q] = np.where(pos < complete, np.where(pos < yes, 1, 2), np.nan)
    for q, u, _, amount, zeros in AMOUNTS:
        frame[q] = np.where(pos < amount, np.where(pos < zeros, 0, 3.5), np.nan)
        frame[u] = np.where((pos >= zeros) & (pos < amount), 1, np.nan)
    frame.loc[1493:1796, 's16aq24a'] = 98
    frame.loc[1493, 's16aq24b'] = 2
    result = driver.ehcvm_2021_parcel_inputs(frame)
    assert len(result) == 42795 and result.index.is_unique
    assert result.Applied.count() == 19914 and result.Quantity.count() == 22881
    assert result.Quantity.eq(0).sum() == 13125
    old_use, manure, spray = ANSWERS
    order = [(old_use[1], complete), *[(label, count) for _, _, label, count, _ in INORGANIC],
             (manure[1], complete), (spray[1], complete),
             *[(label, count) for _, _, label, count, _ in OTHER]]
    expected = [(WAVE, f'EHCVM21_{p // 50 + 1}0{p % 50 + 1:02}', '1_2', label, CROP)
                for label, count in order for p in range(count)]
    assert list(result.index) == expected
    for _, label, yes in ANSWERS:
        assert result.xs(label, level='input').Applied.tolist() == [True] * yes + [False] * (complete - yes)


def test_actual_two_source_driver_keep_households_exact(driver, monkeypatch):
    from tests.s16b_oracle import invented_s16b
    invented_s16b(monkeypatch, "Mali", WAVE)
    farm = public_native(WAVE)
    parcel = raw(dict(s16aq27=1, s16aq29d1=10, s16aq29d2=1, s16aq22=1))
    for field, value in {'s16aq47': 1, 's16aq45': 1, 's16aq09a': 1,
                         's16aq09b': 1, 's16aq10': 1, 's16aq13': 1,
                         's16aq18': 1, 's16aq17': 1, 's16aq19': 1, 's16aq20': 1}.items():
        parcel[field] = value
    old = driver.s16b_plot_inputs_for_wave(farm, WAVE, household_id=driver.household_id)
    # GH #2299: the s16b purchase and gift units are then read through Mali's u table.
    old = driver.ehcvm_acquisition_units(old, WAVE)
    reads, writes = [], {}

    def read(path, *, convert_categoricals):
        assert not convert_categoricals
        reads.append(path)
        return {'../Data/s16a_me_mli2021.dta': parcel,
                '../Data/s16b_me_mli2021.dta': farm}[path].copy(deep=True)

    monkeypatch.setattr(driver, 'get_dataframe', read)
    monkeypatch.setattr(driver, 'to_parquet', lambda df, path: writes.setdefault(path, df))
    driver.build()
    assert reads == ['../Data/s16b_me_mli2021.dta', '../Data/s16a_me_mli2021.dta']
    got = writes['plot_inputs.parquet']
    kept = got.iloc[:len(old)]
    # GH #2343: the household lines carry the organic-total key column; no total here is
    # a 98 beside a coded parcel, so it is empty and every other column is unchanged.
    assert kept['Derivation'].isna().all()
    pd.testing.assert_frame_equal(kept.drop(columns='Derivation'), old, check_exact=True)
    assert kept.attrs == old.attrs
    assert got.index.is_unique and len(got) == len(old) + 3
    land = got.iloc[len(old):]
    assert land[['Purchased', 'Quantity_purchased', 'Unit_purchased', 'Received_as_gift',
                 'Quantity_received_as_gift', 'Unit_received_as_gift', 'Input_native',
                 'input_code_native']].isna().all().all()
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, path: writes.setdefault(path, df))
    runpy.run_path(str(DIR / 'plot_features.py'))
    assert set(land.index.droplevel(['input', 'crop'])) == set(writes['plot_features.parquet'].index)
    nitrogen = T.nitrogen_kg(got)
    household_n = nitrogen.loc[nitrogen.index.get_level_values('plot_id') == 'Farm-level']
    old_n = T.nitrogen_kg(old)
    pd.testing.assert_frame_equal(household_n, old_n, check_exact=True)
    walked = local_tools.id_walk(got, {WAVE: {'EHCVM21_12003': '12003'}})
    assert '12003' in walked.index.get_level_values('i')
    assert 'EHCVM21_12003' not in walked.index.get_level_values('i')
    assert walked.index.is_unique and len(walked) == len(got)
    assert nitrogen.loc[(WAVE, 'EHCVM21_12003', '2_1'), 'Nitrogen_kg'] == pytest.approx(1.8)
    assert nitrogen.attrs['nitrogen_assumed_share'][DAP]['share'] == 0.18

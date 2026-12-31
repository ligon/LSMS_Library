"""GH #1737: Senegal 2021-22 plot_inputs optional scheme declarations.

Verifies that every column emitted by Senegal/_/s16b_2021.py (19 raw source
transport fields, Used, and 7 nullable boolean *_unlisted check columns) is
declared with ``optional: true`` and its canonical type in
``Senegal/_/data_scheme.yml``, leaving 0 undeclared served columns (aside from
the globally declared ``Derivation`` column) and preserving full Country vs
Feature parity across 2018-19 and 2021-22.
"""
from __future__ import annotations

import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import _build_registry, diagnostics
from lsms_library.country import (
    _optional_scheme_columns,
    _required_scheme_columns,
)
from lsms_library.derivations import COLUMN as DERIVATION_COL
from lsms_library.null_read_audit import NullReadWarning
from lsms_library.paths import countries_root


REQUIRED_COLUMNS = {
    'Quantity': 'float',
    'Purchased': 'bool',
    'Quantity_purchased': 'float',
}

PRIOR_OPTIONAL_COLUMNS = {
    'Unit_purchased': 'str',
    'Value_purchased': 'float',
    'Received_as_gift': 'bool',
    'Quantity_received_as_gift': 'float',
    'Unit_received_as_gift': 'str',
    'Input_native': 'str',
    'input_code_native': 'int',
}

NEW_OPTIONAL_RAW_COLUMNS = {
    'grappe': 'int',
    'menage': 'int',
    'vague': 'int',
    's16bq01': 'int',
    's16bq02': 'int',
    's16bq03a': 'float',
    's16bq03b': 'int',
    's16bq03b_autre': 'str',
    's16bq04': 'int',
    's16bq04_autre': 'str',
    's16bq05': 'int',
    's16bq06': 'int',
    's16bq06_autre': 'str',
    's16bq07a': 'float',
    's16bq07b': 'int',
    's16bq08': 'int',
    's16bq09a': 'float',
    's16bq09b': 'int',
    's16bq09c': 'int',
}

UNLISTED_CHECK_COLUMNS = (
    'Input_native_unlisted',
    'Used_unlisted',
    'u_unlisted',
    'Received_as_gift_unlisted',
    'Unit_received_as_gift_unlisted',
    'Purchased_unlisted',
    'Unit_purchased_unlisted',
)

NEW_OPTIONAL_BOOL_COLUMNS = {
    'Used': 'bool',
    **{col: 'bool' for col in UNLISTED_CHECK_COLUMNS},
}

ALL_NEW_OPTIONAL_COLUMNS = {
    **NEW_OPTIONAL_RAW_COLUMNS,
    **NEW_OPTIONAL_BOOL_COLUMNS,
}

# Disjoint synthetic cluster/household integers for s16b_2021.s16b_plot_inputs
# (which enforces bare decimal IDs); Senegal clusters are 1..598.
_SYNTHETIC_GRAPPE = 999901
_SYNTHETIC_MENAGE = 1
_SYNTHETIC_DECIMAL_HH = f'{_SYNTHETIC_GRAPPE}0{_SYNTHETIC_MENAGE:02d}'


def _load_plot_inputs_scheme_raw(country: str) -> dict:
    """Parse ``Data Scheme.plot_inputs`` from ``data_scheme.yml`` safely."""
    path = countries_root() / country / '_' / 'data_scheme.yml'
    tree = yaml.compose(path.read_text(encoding='utf-8'))
    ds = next(v for k, v in tree.value if k.value == 'Data Scheme')
    node = next(v for k, v in ds.value if k.value == 'plot_inputs')
    return yaml.safe_load(yaml.serialize(node))


def _load_s16b_2021_module():
    path = countries_root() / 'Senegal' / '_' / 's16b_2021.py'
    spec = importlib.util.spec_from_file_location('senegal_s16b_2021_gh1737', path)
    mod = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(mod)
    return mod


def _synthetic_s16b_raw() -> pd.DataFrame:
    """Minimal synthetic 2021-22 s16b table covering applied and unapplied rows."""
    return pd.DataFrame({
        'grappe': np.array([_SYNTHETIC_GRAPPE] * 3, dtype='int32'),
        'menage': np.array([_SYNTHETIC_MENAGE] * 3, dtype='int8'),
        'vague': np.array([1, 1, 1], dtype='int8'),
        's16bq01': np.array([1, 3, 11], dtype='int8'),
        's16bq02': np.array([1, 1, 2], dtype='int8'),
        's16bq03a': np.array([10.5, 25.0, np.nan], dtype='float64'),
        's16bq03b': np.array([1.0, 2.0, np.nan], dtype='float64'),
        's16bq03b_autre': pd.Series(['', '', ''], dtype='str'),
        's16bq04': np.array([1.0, 2.0, np.nan], dtype='float64'),
        's16bq04_autre': pd.Series(['', '', ''], dtype='str'),
        's16bq05': np.array([1.0, 2.0, np.nan], dtype='float64'),
        's16bq06': np.array([2.0, np.nan, np.nan], dtype='float64'),
        's16bq06_autre': pd.Series(['', '', ''], dtype='str'),
        's16bq07a': np.array([5.5, np.nan, np.nan], dtype='float64'),
        's16bq07b': np.array([2.0, np.nan, np.nan], dtype='float64'),
        's16bq08': np.array([2.0, 1.0, np.nan], dtype='float64'),
        's16bq09a': np.array([np.nan, 25.5, np.nan], dtype='float64'),
        's16bq09b': np.array([np.nan, 2.0, np.nan], dtype='float64'),
        's16bq09c': np.array([np.nan, 5000.0, np.nan], dtype='float64'),
    })


def test_scheme_declares_all_s16b_2021_optional_columns_and_canonical_types():
    scheme = _load_plot_inputs_scheme_raw('Senegal')
    assert DERIVATION_COL not in scheme
    assert all(not str(k).lower().startswith('derivation') for k in scheme)

    # Required columns preserved verbatim
    assert _required_scheme_columns(scheme) == list(REQUIRED_COLUMNS)
    for col, typ in REQUIRED_COLUMNS.items():
        assert scheme[col] == typ

    # All prior + 27 newly declared optional columns present with exact types
    expected_optional = {**PRIOR_OPTIONAL_COLUMNS, **ALL_NEW_OPTIONAL_COLUMNS}
    assert set(_optional_scheme_columns(scheme)) == set(expected_optional)
    for col, typ in expected_optional.items():
        assert scheme[col] == {'type': typ, 'optional': True}, col

    # Exact Burkina_Faso Own2021 type alignment on all 14 shared raw s16b fields
    bfa_scheme = _load_plot_inputs_scheme_raw('Burkina_Faso')
    shared_raw = (
        'grappe', 'menage', 'vague', 's16bq01', 's16bq02', 's16bq03a',
        's16bq03b', 's16bq05', 's16bq07a', 's16bq07b', 's16bq08',
        's16bq09a', 's16bq09b', 's16bq09c',
    )
    for col in shared_raw:
        assert scheme[col] == bfa_scheme[col], col


def test_offline_s16b_2021_projection_columns_and_dtypes_match_scheme():
    mod = _load_s16b_2021_module()
    raw = _synthetic_s16b_raw()
    assert tuple(raw.columns) == mod.RAW_FIELDS

    input_map = {
        "Engrais organiques - déchets d'animaux": 'Organic manure',
        'Engrais inorganiques - Urée': 'Urea',
    }
    out = mod.s16b_plot_inputs(
        raw,
        household_id=lambda pair: f'{int(pair.iloc[0])}0{int(pair.iloc[1]):02d}',
        input_map=input_map,
        seed_crop_map={},
        unit_map={'Kg': 'Kg', 'Sac Gros': 'Sac Gros', 'Kilogramme': 'Kg'},
    )

    country_scheme = diagnostics._load_scheme('Senegal')
    declared = set(country_scheme['plot_inputs']['columns'])
    undeclared = set(out.columns) - declared
    assert undeclared == set(), f'Undeclared s16b_2021 columns: {sorted(undeclared)}'

    for col in NEW_OPTIONAL_BOOL_COLUMNS:
        assert str(out[col].dtype) == 'boolean', col
    for col in UNLISTED_CHECK_COLUMNS:
        assert out[col].eq(False).all(), col
    assert out['Used'].eq(True).all()

    for stage in ('native', 'finalized'):
        chk = diagnostics._check_dtype_consistency(out, country_scheme, 'plot_inputs', stage=stage)
        assert chk.status == 'pass', f'{stage}: {chk.detail}'
    decl_chk = diagnostics._check_declared_columns(out, country_scheme, 'plot_inputs')
    assert decl_chk.status == 'pass', decl_chk.detail


def test_offline_two_wave_country_and_feature_preserve_optional_dtypes(monkeypatch):
    mod = _load_s16b_2021_module()
    raw = _synthetic_s16b_raw()
    later = mod.s16b_plot_inputs(
        raw,
        household_id=lambda pair: f'{int(pair.iloc[0])}0{int(pair.iloc[1]):02d}',
        input_map={
            "Engrais organiques - déchets d'animaux": 'Organic manure',
            'Engrais inorganiques - Urée': 'Urea',
        },
        seed_crop_map={},
        unit_map={'Kg': 'Kg', 'Sac Gros': 'Sac Gros', 'Kilogramme': 'Kg'},
    )
    # Replace decimal ID with clearly non-numeric synthetic ID for Country/Feature mock
    later = later.reset_index()
    later['i'] = 'syn_hh_01'
    later = later.set_index(['t', 'i', 'input', 'crop', 'u'])

    earlier = pd.DataFrame({
        't': ['2018-19'],
        'i': ['syn_hh_02'],
        'input': ['Urea'],
        'crop': ['(not crop-specific)'],
        'u': ['Kg'],
        'Quantity': pd.array([12.0], dtype='Float64'),
        'Purchased': pd.array([True], dtype='boolean'),
        'Quantity_purchased': pd.array([12.0], dtype='Float64'),
        'Unit_purchased': pd.array(['Kg'], dtype='string'),
        'Value_purchased': pd.array([3000.0], dtype='Float64'),
        'Received_as_gift': pd.array([False], dtype='boolean'),
        'Quantity_received_as_gift': pd.array([pd.NA], dtype='Float64'),
        'Unit_received_as_gift': pd.array([pd.NA], dtype='string'),
    }).set_index(['t', 'i', 'input', 'crop', 'u'])

    combined = pd.concat([earlier, later], sort=False)
    sample = pd.DataFrame({
        'i': ['syn_hh_02', 'syn_hh_01'],
        't': ['2018-19', '2021-22'],
        'v': ['syn_ea_01', 'syn_ea_01'],
        'weight': [1.0, 1.0],
        'panel_weight': [1.0, 1.0],
        'strata': ['Syn Rural', 'Syn Rural'],
        'Rural': ['Rural', 'Rural'],
    }).set_index(['i', 't'])

    def fake_cache(self, method_name, cache_path, waves, **options):
        assert self.name == 'Senegal'
        frame = sample if method_name == 'sample' else combined
        if waves is not None:
            want = set(waves)
            frame = frame[frame.index.get_level_values('t').isin(want)]
        return frame.copy(), waves, None

    monkeypatch.setattr(ll.Country, '_read_l2_country_cache', fake_cache)

    with warnings.catch_warnings(record=True) as w_18:
        warnings.simplefilter('always')
        df_18 = ll.Country('Senegal').plot_inputs(waves=['2018-19'])
    null_warns = [w for w in w_18 if issubclass(w.category, NullReadWarning)]
    assert null_warns == [], [str(w.message) for w in null_warns]

    df_all = ll.Country('Senegal').plot_inputs()
    df_feat = ll.Feature('plot_inputs')(['Senegal']).xs('Senegal', level='country')

    country_scheme = diagnostics._load_scheme('Senegal')
    declared = set(country_scheme['plot_inputs']['columns'])
    optional = country_scheme['plot_inputs']['optional']

    for frame in (df_all, df_18, df_feat):
        assert set(frame.columns) - {DERIVATION_COL} <= declared
        for col in NEW_OPTIONAL_BOOL_COLUMNS:
            assert str(frame[col].dtype) == 'boolean', col
        assert diagnostics._check_declared_columns(frame, country_scheme, 'plot_inputs').status == 'pass'
        assert diagnostics._check_no_all_null_columns(frame, optional).status == 'pass'
        assert diagnostics._check_dtype_consistency(
            frame, country_scheme, 'plot_inputs', stage='finalized'
        ).status == 'pass'


def test_build_transforms_closure_coupling_intact():
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name


# ---------------------------------------------------------------------------
# Held-data tests (load each multi-wave DataFrame ONCE per module)
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def held_senegal_plot_inputs():
    country = ll.Country('Senegal')
    sample = country.sample()

    with warnings.catch_warnings(record=True) as w_all:
        warnings.simplefilter('always')
        df_all = country.plot_inputs()

    with warnings.catch_warnings(record=True) as w_18:
        warnings.simplefilter('always')
        df_18 = country.plot_inputs(waves=['2018-19'])

    with warnings.catch_warnings(record=True) as w_21:
        warnings.simplefilter('always')
        df_21 = country.plot_inputs(waves=['2021-22'])

    with warnings.catch_warnings(record=True) as w_feat:
        warnings.simplefilter('always')
        df_feat = ll.Feature('plot_inputs')(['Senegal'])

    return {
        'sample': sample,
        'all': df_all,
        '2018-19': df_18,
        '2021-22': df_21,
        'feature': df_feat,
        'warnings': {'all': w_all, '2018-19': w_18, '2021-22': w_21, 'feature': w_feat},
    }


@pytest.mark.requires_s3
def test_held_zero_undeclared_columns_and_synthetic_id_disjoint(held_senegal_plot_inputs):
    sample_ids = set(held_senegal_plot_inputs['sample'].index.get_level_values('i'))
    assert _SYNTHETIC_DECIMAL_HH not in sample_ids

    country_scheme = diagnostics._load_scheme('Senegal')
    declared = set(country_scheme['plot_inputs']['columns'])
    assert len(declared) == len(REQUIRED_COLUMNS) + len(PRIOR_OPTIONAL_COLUMNS) + len(ALL_NEW_OPTIONAL_COLUMNS)

    for key in ('all', '2018-19', '2021-22', 'feature'):
        frame = held_senegal_plot_inputs[key]
        undeclared = set(frame.columns) - declared - {DERIVATION_COL}
        assert undeclared == set(), f'{key} undeclared columns: {sorted(undeclared)}'
        assert set(ALL_NEW_OPTIONAL_COLUMNS) <= set(frame.columns)


@pytest.mark.requires_s3
def test_held_country_vs_feature_dtype_and_value_parity(held_senegal_plot_inputs):
    df_all = held_senegal_plot_inputs['all']
    df_feat = held_senegal_plot_inputs['feature'].xs('Senegal', level='country')

    # Drop Feature's constant sentinel/currency levels and restore Country's crop level name
    assert df_feat.index.get_level_values('plot_id').unique().tolist() == ['Farm-level']
    assert df_feat.index.get_level_values('season').unique().tolist() == ['unknown_season']
    assert df_feat.index.get_level_values('input_obs').unique().tolist() == ['unresolved_observation']
    drop_levels = ['plot_id', 'season', 'input_obs']
    if 'currency' in df_feat.index.names and 'currency' not in df_all.index.names:
        assert df_feat.index.get_level_values('currency').unique().tolist() == ['XOF']
        drop_levels.append('currency')
    feat_aligned = (
        df_feat
        .droplevel(drop_levels)
        .rename_axis(index={'j': 'crop'})
        .reorder_levels(df_all.index.names)
    )

    assert list(df_all.columns) == list(feat_aligned.columns)
    for col in df_all.columns:
        assert df_all[col].dtype == feat_aligned[col].dtype, col
    for col in NEW_OPTIONAL_BOOL_COLUMNS:
        assert str(df_all[col].dtype) == 'boolean', col
        assert str(feat_aligned[col].dtype) == 'boolean', col

    pd.testing.assert_frame_equal(
        df_all.sort_index(),
        feat_aligned.sort_index(),
        check_exact=True,
    )


@pytest.mark.requires_s3
def test_held_single_waves_no_null_read_warning_and_diagnostics_pass(held_senegal_plot_inputs):
    for key in ('all', '2018-19', '2021-22'):
        null_warns = [
            w for w in held_senegal_plot_inputs['warnings'][key]
            if issubclass(w.category, NullReadWarning)
        ]
        assert null_warns == [], f'{key}: {[str(w.message) for w in null_warns]}'

    df_18 = held_senegal_plot_inputs['2018-19']
    df_21 = held_senegal_plot_inputs['2021-22']
    assert len(df_18) == 9916 and len(df_21) == 9368

    # 2018-19: all 27 2021-22-only optional columns are all-NA
    assert df_18[list(ALL_NEW_OPTIONAL_COLUMNS)].isna().all(axis=None)
    # 2021-22: Used is all True; all 7 *_unlisted checks are boolean False (never string 'False')
    assert df_21['Used'].eq(True).all()
    for col in UNLISTED_CHECK_COLUMNS:
        assert str(df_21[col].dtype) == 'boolean', col
        assert df_21[col].eq(False).all(), col

    country_scheme = diagnostics._load_scheme('Senegal')
    optional = country_scheme['plot_inputs']['optional']
    for key in ('all', '2018-19', '2021-22'):
        frame = held_senegal_plot_inputs[key]
        assert diagnostics._check_declared_columns(frame, country_scheme, 'plot_inputs').status == 'pass'
        assert diagnostics._check_no_all_null_columns(frame, optional).status == 'pass'
        chk = diagnostics._check_dtype_consistency(
            frame, country_scheme, 'plot_inputs', stage='finalized'
        )
        assert chk.status == 'pass', f'{key}: {chk.detail}'

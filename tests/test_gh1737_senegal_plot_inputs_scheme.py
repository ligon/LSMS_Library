"""GH #1737: Senegal 2021-22 plot_inputs optional scheme declarations.

Verifies that every column emitted by Senegal/_/s16b_2021.py (19 raw source
transport fields, Used, and 7 nullable boolean *_unlisted check columns) is
declared with ``optional: true`` and its canonical type in
``Senegal/_/data_scheme.yml``, leaving 0 undeclared served columns (aside from
the globally declared ``Derivation`` column) and preserving full Country vs
Feature parity across 2018-19 and 2021-22.
"""
from __future__ import annotations

from functools import wraps
import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from tests._held_checks import private_held_check
from lsms_library import _build_registry, diagnostics
from lsms_library.country import (
    _no_cache,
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

# The older producer omits both pre-existing native labels as well (ledger §3).
# #2485 attaches these after the #1483 projection and prior corrections.
DECISIONS = {'u_native': 'str', 'Purchase_sack_price_unresolved': 'bool'}
LATER_ONLY = set(ALL_NEW_OPTIONAL_COLUMNS) | {'Input_native', 'input_code_native'} | set(DECISIONS)
BOTH_WAVES = set(REQUIRED_COLUMNS) | (set(PRIOR_OPTIONAL_COLUMNS) - LATER_ONLY)
SHARED_RAW = (
    'grappe', 'menage', 'vague', 's16bq01', 's16bq02', 's16bq03a',
    's16bq03b', 's16bq05', 's16bq07a', 's16bq07b', 's16bq08',
    's16bq09a', 's16bq09b', 's16bq09c',
)

# The adapter requires decimal household IDs. Check this invented cluster
# against the served sample and 2021-22 applications in the held test.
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
    expected_optional = {**PRIOR_OPTIONAL_COLUMNS, **ALL_NEW_OPTIONAL_COLUMNS, **DECISIONS}
    assert set(_optional_scheme_columns(scheme)) == set(expected_optional)
    for col, typ in expected_optional.items():
        assert scheme[col] == {'type': typ, 'optional': True}, col

    # Exact Burkina_Faso Own2021 type alignment on all 14 shared raw s16b fields
    bfa_scheme = _load_plot_inputs_scheme_raw('Burkina_Faso')
    for col in SHARED_RAW:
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

    assert set(out) == BOTH_WAVES | (LATER_ONLY - set(DECISIONS))
    _check_later_flags(out)

    for stage in ('native', 'finalized'):
        chk = diagnostics._check_dtype_consistency(out, country_scheme, 'plot_inputs', stage=stage)
        assert chk.status == 'pass', f'{stage}: {chk.message}'
    decl_chk = diagnostics._check_declared_columns(out, country_scheme, 'plot_inputs')
    assert decl_chk.status == 'pass', decl_chk.message


def _check_later_flags(frame):
    # eq(...).all() alone accepts an entirely missing nullable series.
    for col in NEW_OPTIONAL_BOOL_COLUMNS:
        if str(frame[col].dtype) != 'boolean' or not frame[col].eq(col == 'Used').fillna(False).all():
            pytest.fail(f'2021-22 expected complete nullable boolean for {col}', pytrace=False)


def _check_earlier(frame, *, wide, provenance):
    # #1742. An earlier-only producer has a narrower schema than a row
    # slice of a combined table. Reject partial or populated later fields.
    expected = BOTH_WAVES | ({DERIVATION_COL} if provenance else set())
    if wide:
        expected |= LATER_ONLY
    if not frame.columns.is_unique or set(frame) != expected:
        pytest.fail('Unexpected 2018-19 plot_inputs columns', pytrace=False)
    if wide:
        if not frame[list(LATER_ONLY)].isna().all(axis=None):
            pytest.fail('2018-19 carries a 2021-22 value', pytrace=False)
        for col in NEW_OPTIONAL_BOOL_COLUMNS:
            if str(frame[col].dtype) != 'boolean':
                pytest.fail(f'2018-19 projected {col} lost nullable dtype', pytrace=False)


@pytest.mark.parametrize('wide', [False, True], ids=['standalone', 'combined-slice'])
def test_offline_two_wave_country_and_feature_preserve_optional_dtypes(monkeypatch, wide):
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
    later['u_native'] = later['s16bq03b'].map(mod.USED_UNITS).astype('string')
    later['Purchase_sack_price_unresolved'] = pd.array([False] * len(later), dtype='boolean')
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

    # Invent a second household roster with Burkina Faso's shared transport
    # and declared farm-level index. No comparator survey reads (ledger §6).
    comparator = later[[*sorted(BOTH_WAVES), *SHARED_RAW]].assign(plot_id='Farm-level')
    comparator = comparator.set_index('plot_id', append=True)
    comparator = comparator.reorder_levels(['t', 'i', 'plot_id', 'input', 'crop', 'u'])

    def fake_cache(self, method_name, cache_path, waves, **options):
        assert self.name in {'Senegal', 'Burkina_Faso'}
        assert method_name in {'sample', 'plot_inputs'}
        if method_name == 'sample':
            frame = sample
        elif self.name == 'Burkina_Faso':
            frame = comparator
        elif not wide and waves is not None and len(waves) == 1:
            frame = {'2018-19': earlier, '2021-22': later}[next(iter(waves))]
        else:
            frame = combined
        if waves is not None:
            frame = frame[frame.index.get_level_values('t').isin(waves)]
        return frame.copy(), waves, None

    monkeypatch.setattr(ll.Country, '_read_l2_country_cache', fake_cache)
    monkeypatch.setattr(ll.Country, 'updated_ids', None)
    with warnings.catch_warnings():
        warnings.simplefilter('error', NullReadWarning)
        df_18 = ll.Country('Senegal').plot_inputs(waves=['2018-19'])
        df_21 = ll.Country('Senegal').plot_inputs(waves=['2021-22'])
        df_all = ll.Country('Senegal').plot_inputs()
        df_feat = ll.Feature('plot_inputs')(['Senegal']).xs('Senegal', level='country')
        pooled = ll.Feature('plot_inputs')(['Senegal', 'Burkina_Faso'])

    assert len(df_18) == len(earlier) and len(df_21) == len(later)
    _check_earlier(df_18, wide=wide, provenance=False)
    _check_later_flags(df_21)
    for frame in (df_all, df_feat):
        assert len(frame) == len(combined)
        _check_earlier(frame.xs('2018-19', level='t'), wide=True, provenance=False)
        _check_later_flags(frame.xs('2021-22', level='t'))
    for frame in (df_all, df_21, df_feat):
        assert set(frame) == BOTH_WAVES | LATER_ONLY
    for frame in (df_all, df_18, df_21, df_feat):
        _check_diagnostics(frame)

    assert set(pooled.index.get_level_values('country')) == {'Senegal', 'Burkina_Faso'}
    sen = pooled.xs('Senegal', level='country')
    bfa = pooled.xs('Burkina_Faso', level='country')
    assert len(bfa) == len(comparator)
    pd.testing.assert_frame_equal(sen.sort_index(), df_feat.sort_index(), check_exact=True)
    assert bfa[sorted(LATER_ONLY - set(SHARED_RAW))].isna().all(axis=None)
    # These five invented integer fields widen because Senegal 2018-19
    # contributes missing rows. Preserve every other dtype exactly.
    widened = {col: 'float64' for col in ('grappe', 'menage', 'vague', 's16bq01', 's16bq02')}
    pd.testing.assert_frame_equal(
        bfa.sort_values('input')[list(SHARED_RAW)].reset_index(drop=True),
        comparator.sort_values('input')[list(SHARED_RAW)].astype(widened).reset_index(drop=True),
        check_exact=True,
    )


def _check_diagnostics(frame):
    scheme = diagnostics._load_scheme('Senegal')
    # Retain only booleans. A diagnostic from a different check can
    # otherwise enter pytest's display of locals on an earlier failure.
    passed = (
        diagnostics._check_declared_columns(frame, scheme, 'plot_inputs').status == 'pass',
        diagnostics._check_no_all_null_columns(
            frame, scheme['plot_inputs']['optional']
        ).status == 'pass',
        diagnostics._check_dtype_consistency(
            frame, scheme, 'plot_inputs', stage='finalized'
        ).status == 'pass',
    )
    for name, ok in zip(('declared columns', 'null columns', 'dtypes'), passed, strict=True):
        if not ok:
            pytest.fail(f'plot_inputs failed the {name} check', pytrace=False)


@pytest.mark.parametrize('failed', ['declared columns', 'null columns', 'dtypes'])
def test_private_diagnostic_failures_use_fixed_names(monkeypatch, failed):
    from types import SimpleNamespace

    def diagnostic(label):
        status = 'fail' if label == failed else 'pass'
        return lambda *a, **kw: SimpleNamespace(
            name='invented-column', status=status, message='invented-answer',
        )

    monkeypatch.setattr(diagnostics, '_check_declared_columns', diagnostic('declared columns'))
    monkeypatch.setattr(diagnostics, '_check_no_all_null_columns', diagnostic('null columns'))
    monkeypatch.setattr(diagnostics, '_check_dtype_consistency', diagnostic('dtypes'))
    with pytest.raises(pytest.fail.Exception) as raised:
        _private(_check_diagnostics)(pd.DataFrame())
    assert str(raised.value) == f'plot_inputs failed the {failed} check'
    # The frame and scheme here are invented. Check what --showlocals
    # could render, including messages from subsequent diagnostics.
    entry, = (item for item in raised.traceback if item.name == '_check_diagnostics')
    assert 'invented-answer' not in repr(entry.locals)
    assert not raised.value.pytrace
    assert raised.value.__context__ is None


def test_build_transforms_closure_coupling_intact():
    for name, (fn, _tables) in _build_registry._BUILD_TRANSFORMS.items():
        parts = _build_registry._closure_parts(fn, set())
        assert len(parts) > 0, name


class _HeldTables(dict):
    def __repr__(self):
        return '<Senegal plot_inputs tables>'


def _private(fn):
    """Keep frame diffs, keys and warning text out of held-data failures."""
    @wraps(fn)
    def guarded(*args, **kwargs):
        try:
            with warnings.catch_warnings(record=True) as seen:
                warnings.simplefilter('always')
                result = fn(*args, **kwargs)
        except Exception as exc:
            problem = type(exc).__name__
        else:
            if not any(issubclass(w.category, NullReadWarning) for w in seen):
                return result
            problem = 'NullReadWarning'
        # Leave the exception handler before failing so the original error
        # cannot appear in a chained traceback. Explicit pytest.fail checks
        # below already use fixed messages and pytrace=False.
        pytest.fail(f'{fn.__name__} failed ({problem})', pytrace=False)

    return guarded


def test_private_comparisons_and_warnings_do_not_reveal_values():
    marker = 'synthetic-private-value'
    frame = pd.DataFrame({'answer': [marker]}, index=[marker])
    assert marker not in repr(_HeldTables(all=frame))

    @_private
    def parity():
        pd.testing.assert_frame_equal(frame, frame.assign(answer='other'), check_exact=True)

    @_private
    def read():
        warnings.warn(marker, NullReadWarning)

    for check, reason in ((parity, 'AssertionError'), (read, 'NullReadWarning')):
        with pytest.raises(pytest.fail.Exception) as failure:
            check()
        assert str(failure.value) == f'{check.__name__} failed ({reason})'
        assert failure.value.__context__ is None
        assert not failure.value.pytrace


def _check_earlier_read(frame):
    if len(frame) != 9916 or set(frame.index.get_level_values('t')) != {'2018-19'}:
        pytest.fail('Unexpected 2018-19 coverage', pytrace=False)
    wide = not _no_cache() and bool(set(frame) & LATER_ONLY)
    _check_earlier(frame, wide=wide, provenance=True)
    _check_diagnostics(frame)


@pytest.mark.requires_s3
@private_held_check
@_private
def test_held_standalone_earlier_wave():
    # Run independently before a combined build. A no-cache build always
    # uses the standalone producer, even when a wider cache already exists.
    _check_earlier_read(ll.Country('Senegal').plot_inputs(waves=['2018-19']))


@pytest.fixture(scope='module')
@private_held_check
@_private
def held_senegal_plot_inputs():
    country = ll.Country('Senegal')
    tables = _HeldTables(sample=country.sample(), all=country.plot_inputs())
    for wave in ('2018-19', '2021-22'):
        tables[wave] = country.plot_inputs(waves=[wave])
    tables['feature'] = ll.Feature('plot_inputs')(['Senegal'])
    return tables


@pytest.mark.requires_s3
@private_held_check
@_private
def test_held_zero_undeclared_columns_and_synthetic_id_disjoint(held_senegal_plot_inputs):
    tables = held_senegal_plot_inputs
    declared = set(diagnostics._load_scheme('Senegal')['plot_inputs']['columns'])
    if declared != BOTH_WAVES | LATER_ONLY:
        pytest.fail('Unexpected plot_inputs scheme', pytrace=False)
    for key in ('all', '2021-22', 'feature'):
        frame = tables[key]
        if not frame.columns.is_unique or set(frame.columns) != declared | {DERIVATION_COL}:
            pytest.fail(f'Unexpected {key} plot_inputs columns', pytrace=False)
    _check_earlier_read(tables['2018-19'])

    # Served sample IDs may have been re-keyed. Check the native application
    # cluster separately, without claiming coverage of unapplied inputs.
    sample = tables['sample']
    if (_SYNTHETIC_DECIMAL_HH in sample.index.get_level_values('i').astype(str)
            or sample['v'].astype(str).eq(str(_SYNTHETIC_GRAPPE)).any()
            or tables['2021-22']['grappe'].eq(_SYNTHETIC_GRAPPE).any()):
        pytest.fail('Invented IDs overlap served survey data', pytrace=False)


@pytest.mark.requires_s3
@private_held_check
@_private
def test_held_country_vs_feature_dtype_and_value_parity(held_senegal_plot_inputs):
    country = held_senegal_plot_inputs['all']
    feature = held_senegal_plot_inputs['feature']
    sentinels = {
        'country': 'Senegal', 'plot_id': 'Farm-level',
        'season': 'unknown_season', 'input_obs': 'unresolved_observation',
    }
    if 'currency' in feature.index.names and 'currency' not in country.index.names:
        sentinels['currency'] = 'XOF'
    for level, expected in sentinels.items():
        if set(feature.index.get_level_values(level)) != {expected}:
            pytest.fail(f'Unexpected Feature {level} level', pytrace=False)
    aligned = (feature.droplevel(list(sentinels)).rename_axis(index={'j': 'crop'})
               .reorder_levels(country.index.names))
    if not country.index.is_unique or not aligned.index.is_unique:
        pytest.fail('Duplicate plot_inputs keys', pytrace=False)

    # Keep pandas' exact comparison, suppressing its row-level diff on failure.
    pd.testing.assert_frame_equal(country.sort_index(), aligned.sort_index(), check_exact=True)


@pytest.mark.requires_s3
@private_held_check
@_private
def test_held_single_waves_no_null_read_warning_and_diagnostics_pass(held_senegal_plot_inputs):
    tables = held_senegal_plot_inputs
    later = tables['2021-22']
    if len(later) != 9368 or set(later.index.get_level_values('t')) != {'2021-22'}:
        pytest.fail('Unexpected 2021-22 coverage', pytrace=False)
    _check_later_flags(later)
    for key in ('all', 'feature'):
        frame = tables[key]
        earlier_rows = frame.xs('2018-19', level='t')
        later_rows = frame.xs('2021-22', level='t')
        if len(frame) != 19284 or len(earlier_rows) != 9916 or len(later_rows) != 9368:
            pytest.fail(f'Unexpected {key} wave coverage', pytrace=False)
        _check_earlier(earlier_rows, wide=True, provenance=True)
        _check_later_flags(later_rows)
    for key in ('all', '2018-19', '2021-22', 'feature'):
        _check_diagnostics(tables[key])

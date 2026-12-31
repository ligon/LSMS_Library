"""GH #1500 source-only regression DRAFTS — UNRUN at delivery.

Collecting or running this file needs a separate task-runtime grant. All numbers
and row identities below are invented; none encodes the issue's historical
counts. No Country/Feature/table API or raw reader is used by these drafts.

Two deliberately bounded tiers:
* Return-boundary tests execute the actual live food_acquired function, extracted
  by AST, with its upstream helper replaced by an invented canonical frame.
  This isolates label repair and dtype/row/attrs conservation, not NSU parity.
* Composition tests keep the real shared size/reshape/value/NSU-stamping code,
  stub _nsu_factor (invented factors), and replace served_unit_labels with a
  tiny declared fake label map. They do NOT validate the real Org tables, NSU
  reads/joins, native-source counts, typed API metadata or cache/Feature behavior.

The AST extraction avoids executing the other mapping-module hooks or importing
the module by path. These drafts themselves have not been imported or executed.
"""
from __future__ import annotations

import ast
from collections import namedtuple
from copy import deepcopy
import hashlib
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import ehcvm, local_tools
from lsms_library.transformations import U_UNKNOWN


ROOT = Path(__file__).resolve().parents[1]
COUNTRY = ROOT / 'lsms_library' / 'countries' / 'Senegal'
MAPPING = COUNTRY / '2018-19' / '_' / 'mapping.py'
PURCHASE = 'Senegal::food_acquired::7day-purchase-at-last-purchase-unit-value'
NSU = 'Senegal::food_acquired::nsu-national-unit-weight'
BoundaryRecord = namedtuple('BoundaryRecord', 'label axes')


def _live_hook(upstream):
    tree = ast.parse(MAPPING.read_text(encoding='utf-8'))
    functions = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                 and n.name == 'food_acquired']
    assert len(functions) == 1
    namespace = dict(pd=pd, np=np, U_UNKNOWN=U_UNKNOWN,
                     FOOD_ACQUIRED_DERIVATION=PURCHASE,
                     _food_acquired_with_unit_weights=upstream)
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(MAPPING), 'exec'),
         namespace)
    return namespace['food_acquired']


@pytest.fixture(autouse=True)
def forbid_source_reads(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('GH1500 draft crossed its source-free stub boundary')

    monkeypatch.setattr(local_tools, 'get_dataframe', forbidden)
    monkeypatch.setattr(local_tools, 'df_data_grabber', forbidden)
    monkeypatch.setattr(ehcvm, '_nsu_read', forbidden)


def _output(units, source='purchased'):
    """Invented post-helper frame with nullable/categorical unrelated axes."""
    n = len(units)
    households = pd.array(range(n), dtype='Int64')
    clusters = ['invented-cluster'] * n
    if n:
        households[-1] = pd.NA
        clusters[0] = None
    idx = pd.MultiIndex.from_arrays([
        pd.Index(pd.array(['2018-19'] * n, dtype='string')),
        pd.CategoricalIndex(clusters,
                            categories=['unused-cluster', 'invented-cluster'],
                            ordered=True),
        pd.Index(households),
        pd.CategoricalIndex(['invented-item'] * n,
                            categories=['invented-item', 'unused-item']),
        units,
        pd.CategoricalIndex([source] * n,
                            categories=['purchased', 'produced', 'inkind', 'other']),
    ], names=['t', 'v', 'i', 'j', 'u', 's'])
    def repeated(values):
        return [values[k % len(values)] for k in range(n)]
    out = pd.DataFrame({
        'Quantity': pd.array(repeated([7.0, 0.0, -3.0, None]), dtype='Float64'),
        'Expenditure': pd.array(repeated([None, 0.0, -8.0, 16.0]), dtype='Float64'),
        'Quantity_kg': pd.array(repeated([1.75, None, -0.75, 0.0]), dtype='Float64'),
        'Derivation': pd.array(repeated([PURCHASE + '+' + NSU, None, NSU, PURCHASE]),
                               dtype='string'),
    }, index=idx)
    # A typed synthetic carrier, explicitly NOT real Country/Feature metadata.
    out.attrs = {'id_converted': True,
                 'typed_boundary': BoundaryRecord('invented', ('t', 'u')),
                 'nested': {'source': ['synthetic-return-boundary']}}
    return out


def _assert_only_u(got, before, expected_units):
    pd.testing.assert_frame_equal(got.droplevel('u'), before.droplevel('u'),
                                  check_exact=True)
    assert got.index.names == before.index.names
    assert got.index.get_level_values('u').tolist() == expected_units
    for position, name in enumerate(before.index.names):
        if name != 'u':
            pd.testing.assert_index_equal(got.index.levels[position],
                                          before.index.levels[position], exact=True)
            np.testing.assert_array_equal(got.index.codes[position],
                                          before.index.codes[position])
    assert got.attrs == before.attrs
    assert type(got.attrs.get('typed_boundary')) is type(before.attrs.get('typed_boundary'))


def _boundary(upstream_output):
    incoming = object()
    calls = []
    def upstream(df, key, *, wave):
        assert df is incoming
        assert key == PURCHASE and wave == '2018-19'
        calls.append(wave)
        return upstream_output
    return _live_hook(upstream), incoming, calls


@pytest.mark.parametrize('missing', [None, float('nan'), pd.NA])
@pytest.mark.parametrize('source', ['purchased', 'produced', 'inkind'])
def test_missing_label_only_preserves_payload_order_axes_and_typed_boundary(missing, source):
    original = _output(pd.Index([missing, 'Kg', 'Tas (Petit)', 'Unknown'], dtype=object), source)
    before = deepcopy(original)
    hook, incoming, calls = _boundary(original)
    got = hook(incoming)
    assert U_UNKNOWN == 'Unknown'
    _assert_only_u(got, before, ['Unknown', 'Kg', 'Tas (Petit)', 'Unknown'])
    assert calls == ['2018-19']


def test_present_codes_tokens_and_mojibake_labels_are_never_reclassified():
    units = ['nan', 'None', '', ' ', 0, 659, '659', 'Manquant', 'unitÃ©',
             'Unité (Moyen)', 'BoÃ®te', 'Kg', 'Value', 'Unknown']
    original = _output(pd.Index(units, dtype=object))
    before = deepcopy(original)
    hook, incoming, _ = _boundary(original)
    got = hook(incoming)
    _assert_only_u(got, before, units)
    pd.testing.assert_frame_equal(got, before, check_exact=True)


@pytest.mark.parametrize('unknown_in_categories', [False, True])
def test_categorical_unit_adds_or_reuses_an_unused_unknown_category(unknown_in_categories):
    categories = ['Kg', 'Tas (Petit)', 'unused-unit']
    if unknown_in_categories:
        categories.append('Unknown')
    units = pd.CategoricalIndex([None, 'Kg', 'Tas (Petit)', None],
                                categories=categories, ordered=True)
    original = _output(units)
    before = deepcopy(original)
    hook, incoming, _ = _boundary(original)
    got = hook(incoming)
    _assert_only_u(got, before, ['Unknown', 'Kg', 'Tas (Petit)', 'Unknown'])
    level = got.index.levels[got.index.names.index('u')]
    assert isinstance(level, pd.CategoricalIndex) and level.ordered
    assert level.categories.tolist() == ['Kg', 'Tas (Petit)', 'unused-unit', 'Unknown']


def test_empty_output_preserves_every_dtype_level_and_attribute():
    original = _output(pd.Index([], dtype=object))
    before = deepcopy(original)
    hook, incoming, _ = _boundary(original)
    pd.testing.assert_frame_equal(hook(incoming), before, check_exact=True)
    assert original.attrs == before.attrs


def _same_key_output(units):
    out = _output(pd.Index(units, dtype=object))
    out.index = pd.MultiIndex.from_tuples([
        ('2018-19', 'invented-cluster', 'invented-household', 'invented-item', u, 'purchased')
        for u in units], names=out.index.names)
    return out


def test_preexisting_duplicate_full_keys_are_preserved_without_reduction():
    original = _same_key_output([None, None, None, 'Kg'])
    before = deepcopy(original)
    hook, incoming, _ = _boundary(original)
    got = hook(incoming)
    _assert_only_u(got, before, ['Unknown', 'Unknown', 'Unknown', 'Kg'])
    assert got.index.duplicated(keep=False).tolist() == [True, True, True, False]


@pytest.mark.parametrize('units', [[None, 'Unknown'],
                                   [None, None, 'Unknown', 'Unknown']])
def test_new_full_key_collision_preserves_all_rows_even_if_old_keys_repeat(units):
    original = _same_key_output(units)
    before = deepcopy(original)
    incoming = _output(pd.Index(['Kg', None], dtype=object))
    input_before = deepcopy(incoming)
    def upstream(df, key, *, wave):
        assert df is incoming
        assert key == PURCHASE and wave == '2018-19'
        return deepcopy(original)
    got = _live_hook(upstream)(incoming)
    _assert_only_u(got, before, ['Unknown'] * len(units))
    assert got.shape == before.shape
    assert got.index.duplicated(keep=False).tolist() == [True] * len(units)
    pd.testing.assert_frame_equal(original, before, check_exact=True)
    assert original.attrs == before.attrs
    pd.testing.assert_frame_equal(incoming, input_before, check_exact=True)
    assert incoming.attrs == input_before.attrs


def _wide(unit='Tas', size='Petit', **changes):
    idx = pd.MultiIndex.from_arrays([
        ['2018-19'], ['invented-cluster'], [1], ['invented-household'],
        ['invented-item'], pd.Index([unit], dtype=object)],
        names=['t', 'v', 'visit', 'i', 'j', 'u'])
    values = dict(Quantity=12.0, Produced=3.0, GiftQuantity=2.0,
                  ConsumptionUnitCode=unit, ConsumptionUnitSize=size,
                  LastPurchaseQuantity=2.0, LastPurchaseUnitCode=unit,
                  LastPurchaseUnitSize=size, LastPurchaseValue=80.0)
    values.update(changes)
    return pd.DataFrame({k: [v] for k, v in values.items()}, index=idx)


def _composition(monkeypatch, wide, factor=np.nan):
    """Actual shared pipeline; only label lookup and source-dependent factor stubbed."""
    before = deepcopy(wide)
    calls = []
    def factors(df, country, wave, decode=None):
        assert country == 'Senegal' and wave == '2018-19' and decode is None
        pd.testing.assert_frame_equal(df, before, check_exact=True)
        calls.append((country, wave))
        return np.full(len(df), factor)
    fake_labels = {'unitÃ©': 'Unité', 'BoÃ®te': 'Boîte'}
    def labels(country, values):
        assert country == 'Senegal'
        return np.asarray([fake_labels.get(v, v) for v in values], dtype=object)
    monkeypatch.setattr(ehcvm, '_nsu_factor', factors)
    monkeypatch.setattr(ehcvm, 'served_unit_labels', labels)
    hook = _live_hook(ehcvm.food_acquired_with_unit_weights)
    got = hook(wide)
    base = ehcvm.food_acquired_with_unit_weights(before.copy(), PURCHASE, wave='2018-19')
    pd.testing.assert_frame_equal(wide, before, check_exact=True)
    assert wide.attrs == before.attrs
    assert calls == [('Senegal', '2018-19'), ('Senegal', '2018-19')]
    return got, base


@pytest.mark.parametrize('missing', [None, float('nan'), pd.NA])
@pytest.mark.parametrize('size', ['Moyen', None, 'Taille unique'])
def test_missing_base_with_size_or_last_purchase_stays_exact_unknown(monkeypatch, missing, size):
    wide = _wide(missing, size, LastPurchaseUnitCode='Kg', LastPurchaseUnitSize='Grand')
    got, base = _composition(monkeypatch, wide)
    _assert_only_u(got, base, ['Unknown', 'Unknown', 'Unknown'])
    assert got.index.get_level_values('s').tolist() == ['purchased', 'produced', 'inkind']
    assert got['Quantity'].tolist() == [7.0, 3.0, 2.0]
    assert got['Expenditure'].isna().tolist() == [True, True, True]
    assert got['Quantity_kg'].isna().tolist() == [True, True, True]
    assert got['Derivation'].iloc[0] == PURCHASE
    assert got['Derivation'].iloc[1:].isna().all()


@pytest.mark.parametrize('unit,size,want', [
    ('Tas', 'Petit', 'Tas (Petit)'), ('Tas', None, 'Tas'),
    ('unitÃ©', 'Moyen', 'Unité (Moyen)'),
    ('BoÃ®te', 'Petit', 'Boîte (Petit)'),
    ('unitÃ©', 'Taille unique', 'unitÃ©'),  # bare mapping remains a later API step
    ('Kg', 'Moyen', 'Kg'), ('659', 'Taille unique', '659'),
    ('nan', 'Taille unique', 'nan'), ('None', 'Taille unique', 'None'),
    ('', 'Taille unique', ''), (0, 'Taille unique', 0),
])
def test_existing_size_and_label_behavior_is_preserved_under_fake_label_map(monkeypatch, unit, size, want):
    got, base = _composition(monkeypatch, _wide(unit, size))
    _assert_only_u(got, base, [want, want, want])
    pd.testing.assert_frame_equal(got, base, check_exact=True)
    assert got['Quantity'].tolist() == [7.0, 3.0, 2.0]


def test_survey_kilograms_and_derivation_stamp_keep_literal_invented_values(monkeypatch):
    got, base = _composition(monkeypatch, _wide(), factor=0.25)
    pd.testing.assert_frame_equal(got, base, check_exact=True)
    assert got['Quantity'].tolist() == [7.0, 3.0, 2.0]
    assert got['Expenditure'].iloc[0] == 280.0
    assert got['Expenditure'].iloc[1:].isna().all()
    assert got['Quantity_kg'].tolist() == [1.75, 0.75, 0.5]
    assert got['Derivation'].tolist() == [PURCHASE + '+' + NSU, NSU, NSU]


@pytest.mark.parametrize('changes', [
    {'LastPurchaseUnitCode': 'Kg'}, {'LastPurchaseUnitSize': 'Grand'},
    {'LastPurchaseQuantity': 0.0}, {'LastPurchaseQuantity': -2.0},
    {'LastPurchaseQuantity': np.nan},
])
def test_original_scalar_answers_still_control_value_eligibility(monkeypatch, changes):
    got, base = _composition(monkeypatch, _wide(**changes))
    pd.testing.assert_frame_equal(got, base, check_exact=True)
    assert got['Quantity'].tolist() == [7.0, 3.0, 2.0]
    assert got['Expenditure'].isna().all()


@pytest.mark.parametrize('quantity', [0.0, -2.0, np.nan])
def test_upstream_nonpositive_or_missing_eligibility_is_not_changed(monkeypatch, quantity):
    got, base = _composition(monkeypatch, _wide(None, 'Moyen', Quantity=quantity,
                                              Produced=0.0, GiftQuantity=0.0))
    pd.testing.assert_frame_equal(got, base, check_exact=True)
    assert len(got) == 0


def test_live_yaml_and_2021_binding_remain_source_exact():
    protected = {
        # Re-pinned 2026-12-18 (issue 2163): a comment above LastPurchaseUnitCode names the
        # new 2018-19 formatter; no binding changed (asserted below).
        # Re-pinned 2026-12-18 (issue 1958): the shocks block reads s14q02 / s14q03 as
        # Experienced / Rank; no food_acquired line changed (asserted below).
        # Re-pinned 2026-12-22 (issue 2212): a new `consumption` block (ehcvm_welfare
        # dtot / dali / dnal / hhsize, i from grappe and menage) and its comment are
        # added; no other line changed, food_acquired included (asserted below).
        '2018-19/_/data_info.yml': '6f70e1605dc0e2d3a9dbfdef7d1a725d6724e37da05a35bed98edabf7bc0c83d',
        # Re-pinned 2026-11-12: the salt-per-capita rule (ruling @ligon 2026-11-12)
        # adds its hook to the 2021-22 wave.  Its selector reads s07b alone (red team
        # F1), so 2021-22's data_info.yml is development's again, byte for byte.
        # Re-pinned 2026-12-18 (issue 1958): the shocks block reads s14bq02, s14bq03a/b
        # and two membership-only columns; no food_acquired line changed.
        # Re-pinned 2026-12-22 (issue 2212): a new `consumption` block and its comment
        # are added, as in 2018-19; no other line changed.
        # Re-pinned 2026-12-31 (#1565): household_roster reads s01q00aa and s01q00b, with
        # one comment; food_acquired is unchanged.
        '2021-22/_/data_info.yml': '67201c822e3db4a1f853ba90b4a449738073e53374d1aacd02b9dd45768707f8',
        # GH #2074 changes only food_security's docstring and nullable item
        # assignment in both waves. Keep the entire 2021-22 module pinned.
        # Re-pinned 2026-12-18 (issues 1958, 1731): only the shocks hook and the
        # loaders above it changed (the occurrence rule, the shared option-25 rank
        # and its registered key); no food hook changed.  Re-pinned 2026-12-19
        # (PR #2172 review): the shocks hook writes Derivation only where a row is keyed.
        # Re-pinned 2026-12-22 (issue 2212, PR #2262 review): one import after the
        # local_tools import binds the `consumption` hook
        # (lsms_library.consumption.ehcvm_welfare), with a two-line comment; no
        # function in the module changed, food hooks included.  Re-pinned 2026-12-23
        # (issue 2343): one function appended, inputs_unknown_manure_total (plot_inputs'
        # derivation_inputs); no hook changed.
        # Re-pinned 2026-12-26 (#2513). Only sample's imported helper
        # and the call to it changed. All food hooks are byte-identical.
        # #2747 appends the 16C and 16D helpers after the entire original module.
        # Re-pinned 2026-12-31 (#1565): only the household_roster hook and Relationship's
        # docstring changed; no food hook did.
        '2021-22/_/mapping.py': '6667e859b9ca4f1816b23f0ae9a524f6cc139446f9278b1710f48168b7800841',
        # Re-pinned 2026-11-13 (GH #1118 / #1119, stream manquant): the plot_inputs
        # comment in data_scheme.yml now names the Unknown fill, and
        # harmonize_seed_crop maps maize / cowpea seed to crop_production's 'Maïs'
        # / 'Niébé'.  Neither touches the food_acquired u path this test guards.
        # The scheme digest moved again (comments only) when the plot_inputs
        # comment stopped calling the 2018-19 gift answers a purchase, and when
        # 2018-19 began reading the purchase (ruling "Extend to all four now").
        # Re-pinned 2026-12-18 (issue 1958): shocks declares Experienced, Rank, Year
        # and Month; food_acquired's entry is unchanged.
        # Re-pinned 2026-12-22 (issue 2212): a new `consumption` entry and its comment;
        # food_acquired's entry is unchanged.
        # Re-pinned 2026-12-23 (issue 2214): plot_inputs declares Value_purchased and its
        # two-line comment; food_acquired's entry is unchanged.
        # Re-pinned 2026-12-27 (#2211). Removing the new farm_participation
        # block restores the prior digest. Both waves' food rows are unchanged.
        # #2747 changes only crop_production. The food block is byte-identical.
        # Re-pinned 2026-12-31 (GH #2774): the plot_labor comment only.
        '_/data_scheme.yml': '88f8d4141dd5e4d053b9d188c0a300ccec869116169e0610eea2a67dd1b4d712',
        # Re-pinned 2026-12-18 (issue 2163): one u cell, `129. paquet (250 g)` now serves
        # `Paquet` (was `Paquet (250 g)`); no key and no Unknown row changed.
        '_/categorical_mapping.org': '6f4f1773a769606bf3263dc4dd3118df7fccd69438e0038381a52c579f069261',
    }
    for rel, digest in protected.items():
        source = (COUNTRY / rel).read_bytes()
        if rel == '_/data_scheme.yml':
            # #1565 adds DepartureReason to household_roster; food_acquired is untouched.
            departure = (b'    # 2021-22 s01q00b label on Departed rows where recorded (GH #1565).\n'
                         b'    DepartureReason:\n'
                         b'      type: str\n'
                         b'      optional: true\n')
            assert source.count(departure) == 1
            source = source.replace(departure, b'')
            # Keep checking #2210's sale-unit block immediately after both
            # sale measures. #2747 adds reported kg to the 2021-22 wave.
            sold = (b'    Quantity_sold: float\n'
                    b'    Quantity_sold_kg: {type: float, optional: true}\n')
            unit = (b'    # Each sale has its own unit, s16cq16b in 2018-19 and s16dq05b in 2021-22.\n'
                    b'    Unit_sold:\n'
                    b'      type: str\n'
                    b'      optional: true\n')
            assert source.count(sold + unit) == 1
            source = source.replace(sold + unit, sold)
            # #1737 declares the 27 optional Own2021 s16b_2021 transport, Used,
            # and *_unlisted check columns on plot_inputs; food_acquired is untouched.
            code_native = b'    input_code_native: {type: int, optional: true}\n'
            # #2485 adds just these 2021-22 input fields after input_code_native.
            decisions = (
                b'    # GH #2485. The original use card and the separate unresolved purchase screen.\n'
                b'    u_native: {type: str, optional: true}\n'
                b'    Purchase_sack_price_unresolved: {type: bool, optional: true}\n'
            )
            assert source.count(code_native + decisions) == 1
            source = source.replace(code_native + decisions, code_native)
            s16b_2021_opt = (
                b'    # Own2021 (_/s16b_2021.py, GH #1483 / #1737) retains its 19 raw source\n'
                b'    # transport fields (including q09c alongside Value_purchased per GH #2214),\n'
                b'    # the Used application-gate alias, and 7 nullable boolean *_unlisted checks\n'
                b'    # (60c4f5e01).  Absent in 2018-19, so every column is optional.\n'
                b'    grappe: {type: int, optional: true}\n'
                b'    menage: {type: int, optional: true}\n'
                b'    vague: {type: int, optional: true}\n'
                b'    s16bq01: {type: int, optional: true}\n'
                b'    s16bq02: {type: int, optional: true}\n'
                b'    s16bq03a: {type: float, optional: true}\n'
                b'    s16bq03b: {type: int, optional: true}\n'
                b'    s16bq03b_autre: {type: str, optional: true}\n'
                b'    s16bq04: {type: int, optional: true}\n'
                b'    s16bq04_autre: {type: str, optional: true}\n'
                b'    s16bq05: {type: int, optional: true}\n'
                b'    s16bq06: {type: int, optional: true}\n'
                b'    s16bq06_autre: {type: str, optional: true}\n'
                b'    s16bq07a: {type: float, optional: true}\n'
                b'    s16bq07b: {type: int, optional: true}\n'
                b'    s16bq08: {type: int, optional: true}\n'
                b'    s16bq09a: {type: float, optional: true}\n'
                b'    s16bq09b: {type: int, optional: true}\n'
                b'    s16bq09c: {type: int, optional: true}\n'
                b'    Used: {type: bool, optional: true}\n'
                b'    Input_native_unlisted: {type: bool, optional: true}\n'
                b'    Used_unlisted: {type: bool, optional: true}\n'
                b'    u_unlisted: {type: bool, optional: true}\n'
                b'    Received_as_gift_unlisted: {type: bool, optional: true}\n'
                b'    Unit_received_as_gift_unlisted: {type: bool, optional: true}\n'
                b'    Purchased_unlisted: {type: bool, optional: true}\n'
                b'    Unit_purchased_unlisted: {type: bool, optional: true}\n'
            )
            assert source.count(code_native + s16b_2021_opt) == 1
            source = source.replace(code_native + s16b_2021_opt, code_native)
        assert hashlib.sha256(source).hexdigest() == digest, rel
    text = (COUNTRY / '2018-19' / '_' / 'data_info.yml').read_text(encoding='utf-8')
    block = text.split('\nfood_acquired:\n', 1)[1].split('\nassets:', 1)[0]
    assert '    file: s07b_me_sen2018.dta\n' in block
    assert '        u: s07bq03b\n' in block
    assert '        ConsumptionUnitCode: s07bq03b\n' in block
    assert '        ConsumptionUnitSize: s07bq03c\n' in block
    assert '        LastPurchaseUnitCode: s07bq07b\n' in block
    assert '        LastPurchaseUnitSize: s07bq07c\n' in block


def test_all_other_mapping_symbols_and_imports_keep_the_base_source():
    """Protect all non-food hooks, including scalar formatters and community prices."""
    source = MAPPING.read_text(encoding='utf-8')
    tree = ast.parse(source)
    assert sum(isinstance(n, ast.ImportFrom)
               and n.module == 'lsms_library.transformations'
               and [(a.name, a.asname) for a in n.names] == [('U_UNKNOWN', None)]
               for n in tree.body) == 1
    # GH #1975. Python 3.12 adds type_params to the AST dump of unchanged
    # functions. Use the AST only to locate the hook and pin all other text,
    # including the U_UNKNOWN import. read_text normalizes line endings.
    hooks = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'food_acquired']
    assert len(hooks) == 1
    hook = hooks[0]
    lines = source.split('\n')
    del lines[hook.lineno - 1:hook.end_lineno]
    protected = '\n'.join(lines).encode('utf-8')

    # Re-pinned 2026-11-12 for GH #1519: the shared hook is imported as
    # `_shared_food_acquired_with_unit_weights` and wrapped by a module-level
    # `_food_acquired_with_unit_weights` plus the near-zero helpers; `food_acquired`
    # itself is unchanged.
    # Re-pinned 2026-11-13 for GH #1562: the `shocks` hook now writes HowCopedSet
    # from the s14q05__N grid (`ehcvm.coping_set_from_grid`, imported as
    # `_coping_set_from_grid`) and HowCoped0..2 NA; no food hook changed.
    # Re-pinned 2026-12-12 for GH #1226: `_s05_base` (community prices) serves
    # `variety` through `ehcvm.s05_preferred_variety` instead of an inline
    # `lumped` count; served rows unchanged (measured); no food hook changed.
    # GH #2074 changes food_security as in 2021-22. The protected source
    # still includes that hook, all imports and the near-zero helpers.
    # Re-pinned 2026-12-18 for issue 2163: `LastPurchaseUnitCode` and its one-entry
    # map read s07bq07b's `paquet (250 g)` as `paquet`; `food_acquired` is unchanged.
    # Re-pinned 2026-12-18 for issue 1958: the `shocks` hook applies the occurrence
    # rule (`_/senegal_shocks.py`, loaded by path); no food hook changed.
    # Re-pinned 2026-12-22 for issue 2212 (PR #2262 review): one import after the
    # local_tools import binds the `consumption` hook
    # (lsms_library.consumption.ehcvm_welfare), with a two-line comment; no other
    # line of the protected text changed (measured against development 568143654).
    # Re-pinned 2026-12-23 for PR #2341 (ages of babies): a new function `roster_age`,
    # and the `household_roster` hook calls it instead of its own `_age_from_row`.
    # `food_acquired`, its helpers, the imports and every other line are unchanged
    # (compared with development da7d36234).
    assert hashlib.sha256(protected).hexdigest() == 'd04e1d4706ee6c2dd0a55771b9749202bf51d39eafae16d66619dbb8323ec3d4'

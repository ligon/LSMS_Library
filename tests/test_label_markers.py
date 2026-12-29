"""A presence marker in a label column is a missing label (ruling 2026-12-23).

Mali's wave columns (``2014-15``, ``2018-19``, ``2021-22``, in ``harmonize_food``,
``u``, ``harmonize_input``, ``harmonize_labor_source`` and ``harmonize_industry``)
hold ``x`` where an item occurs in that wave and ``---`` where it does not.  Neither is a label.  When ``labels=`` resolves such a
column, a marker cell is treated like a blank cell: the item keeps its
Preferred Label.  In the scalar form it is reported (``LabelPassThroughWarning``,
fatal under ``LSMS_LABELS_STRICT``).  The dictionary form has no pass-through
report, and must not turn a marker into NaN.

Config-free: every country here is a stand-in.
"""
from __future__ import annotations

from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lsms_library.country import (
    Country,
    LabelPassThroughError,
    LabelPassThroughWarning,
    _MISSING_LABEL_MARKERS,
    _is_missing_label,
    _keep_preferred_where_label_missing,
)


def _food_table():
    # The org reader turns '---' into NaN, so it arrives here as NaN.
    return pd.DataFrame({
        'Code': ['a', 'b', 'c', 'd'],
        'Preferred Label': ['Ail', 'Ananas', 'Mil', 'Riz'],
        'Wave': ['x', 'Pineapple', np.nan, ''],
        'Marks': ['x', 'x', np.nan, 'x'],
    })


def _fake(cat_maps, name='Fixtureland'):
    fake = SimpleNamespace(name=name, categorical_mapping=cat_maps)
    for meth in ('_relabel_j', '_apply_categorical_mappings', '_aggregate_asset_labels'):
        setattr(fake, meth, getattr(Country, meth).__get__(fake))
    return fake


def _food_frame():
    j = ['Ail', 'Ananas', 'Mil', 'Riz', 'Absent', 'Ail']
    idx = pd.MultiIndex.from_arrays([['h1', 'h1', 'h2', 'h2', 'h3', 'h4'], j], names=['i', 'j'])
    return pd.DataFrame({'Expenditure': [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]}, index=idx)


@pytest.mark.parametrize('value, missing', [
    (np.nan, True), (None, True), (pd.NA, True), ('', True), ('  ', True),
    ('x', True), (' x ', True), ('---', True),
    ('X', False), ('xx', False), ('--', False), ('Maize', False), (0, False),
])
def test_missing_label_predicate(value, missing):
    assert _MISSING_LABEL_MARKERS == {'x', '---'}
    assert _is_missing_label(value) is missing


def test_scalar_marker_keeps_preferred_and_is_reported():
    fake = _fake({'harmonize_food': _food_table()})
    with pytest.warns(LabelPassThroughWarning):
        out = fake._relabel_j(_food_frame(), 'Wave', reaggregate=False)
    assert out.index.get_level_values('j').tolist() == [
        'Ail', 'Pineapple', 'Mil', 'Riz', 'Absent', 'Ail']
    report = out.attrs['labels_unmatched']
    assert report['n_unmatched'] == 4 and report['n_values'] == 5
    assert report['rows'] == 5
    assert set(report['examples']) == {'Ail', 'Mil', 'Riz', 'Absent'}


def test_scalar_marker_only_column_is_the_preferred_view():
    """No marker becomes a key, so nothing collapses under reaggregate."""
    fake = _fake({'harmonize_food': _food_table()})
    frame = _food_frame()
    for reaggregate in (False, True):
        with pytest.warns(LabelPassThroughWarning):
            out = fake._relabel_j(frame, 'Marks', reaggregate=reaggregate)
        expected = frame.groupby(list(frame.index.names)).sum() if reaggregate else frame
        pd.testing.assert_frame_equal(out, expected, check_exact=True)
        assert 'x' not in out.index.get_level_values('j')
        report = out.attrs['labels_unmatched']
        assert report['n_unmatched'] == report['n_values'] == 5


def test_scalar_marker_is_fatal_under_strict(monkeypatch):
    fake = _fake({'harmonize_food': _food_table()})
    monkeypatch.setenv('LSMS_LABELS_STRICT', '1')
    with pytest.raises(LabelPassThroughError):
        fake._relabel_j(_food_frame(), 'Marks', reaggregate=False)


def test_asset_aggregate_marker_is_a_missing_label():
    table = pd.DataFrame({'Preferred Label': ['Bed', 'Radio', 'Car'],
                          'Aggregate Label': ['Furniture', 'x', 'Vehicles']})
    fake = _fake({'harmonize_assets': table})
    idx = pd.MultiIndex.from_arrays([['h1', 'h1', 'h2'], ['Bed', 'Radio', 'Car']],
                                    names=['i', 'j'])
    frame = pd.DataFrame({'Value': [1.0, 2.0, 3.0]}, index=idx)
    with pytest.warns(LabelPassThroughWarning):
        out = fake._aggregate_asset_labels(frame)
    assert out.index.get_level_values('j').tolist() == ['Furniture', 'Radio', 'Vehicles']
    assert out.attrs['labels_unmatched']['examples'] == ['Radio']


def _unit_table():
    return pd.DataFrame({
        'Code': ['1', '2', '3', '4'],
        'Preferred Label': ['Kg', 'Tas', 'Sac', 'Boite'],
        'W': ['x', 'Bowl', np.nan, ''],
    })


def _stub_finalize(fake):
    """The real _finalize_result on a stand-in (as tests/test_label_selection.py)."""
    fake._augment_index_from_related_tables = lambda df, scheme_entry, wave: df
    fake.data_scheme = []
    fake._updated_ids_cache = None
    fake._finalize_result = Country._finalize_result.__get__(fake)
    return fake


def _unit_frame():
    idx = pd.MultiIndex.from_tuples(
        [('2000', 'v1', f'h{n}') for n in range(1, 6)], names=['t', 'v', 'i'])
    return pd.DataFrame({'u': ['1', '2', '3', '4', '9'],
                         'weight': [1.0, 2.0, 3.0, 4.0, 5.0]}, index=idx)


def test_dict_marker_keeps_preferred_label_through_finalize():
    """``x`` and ``---`` (NaN) serve the Preferred Label, not ``x`` or NaN.

    A blank cell read as ``''`` is served as ``''``, and an unknown raw code
    passes through as it does on the default path.
    """
    fake = _stub_finalize(_fake({'u': _unit_table()}))
    default = fake._finalize_result(_unit_frame(), {}, 'sample')
    assert default['u'].tolist() == ['Kg', 'Tas', 'Sac', 'Boite', '9']
    out = fake._finalize_result(_unit_frame(), {}, 'sample', labels={'u': 'W'})
    assert out['u'].tolist() == ['Kg', 'Bowl', 'Sac', '', '9']
    assert 'labels_unmatched' not in out.attrs


def test_dict_marker_only_column_equals_the_default_view():
    table = _unit_table().assign(W=['x', 'x', np.nan, np.nan])
    fake = _stub_finalize(_fake({'u': table}))
    default = fake._finalize_result(_unit_frame(), {}, 'sample')
    out = fake._finalize_result(_unit_frame(), {}, 'sample', labels={'u': 'W'})
    pd.testing.assert_frame_equal(out, default, check_exact=True)


def test_repair_on_an_index_level_and_a_column():
    """Names match case-insensitively, as in the mapper; other names are untouched."""
    keys = ['1', '2', '3', '4']
    idx = pd.MultiIndex.from_arrays([keys, range(4)], names=['u', 'row'])
    preferred = pd.DataFrame({'q': 1.0, 'Unit': ['Kg', 'Tas', 'Sac', 'Boite']},
                             index=idx.set_levels(['Kg', 'Tas', 'Sac', 'Boite'], level='u'))
    labels = ['x', 'Bowl', np.nan, '']
    variant = pd.DataFrame({'q': 1.0, 'Unit': labels}, index=pd.MultiIndex.from_arrays(
        [labels, range(4)], names=['u', 'row']))
    out = _keep_preferred_where_label_missing(variant.copy(), preferred, {'U': 'W'})
    assert out.index.get_level_values('u').tolist() == ['Kg', 'Bowl', 'Sac', '']
    pd.testing.assert_series_equal(out['Unit'].reset_index(drop=True),
                                   variant['Unit'].reset_index(drop=True))
    out = _keep_preferred_where_label_missing(variant.copy(), preferred, {'unit': 'W'})
    assert out['Unit'].tolist() == ['Kg', 'Bowl', 'Sac', '']
    pd.testing.assert_index_equal(out.index, variant.index)
    for same in ({'u': 'Preferred'}, {'u': 'Preferred Label'}, None, {}):
        assert _keep_preferred_where_label_missing(variant, preferred, same) is variant


def test_repair_keeps_the_preferred_level_when_every_label_is_missing():
    cat = pd.CategoricalIndex(['Kg', 'Tas'], name='u')
    preferred = pd.DataFrame({'q': [1.0, 2.0]},
                             index=pd.MultiIndex.from_arrays([cat, [0, 1]], names=['u', 'row']))
    variant = pd.DataFrame({'q': [1.0, 2.0]}, index=pd.MultiIndex.from_arrays(
        [['x', np.nan], [0, 1]], names=['u', 'row']))
    out = _keep_preferred_where_label_missing(variant, preferred, {'u': 'W'})
    pd.testing.assert_index_equal(out.index, preferred.index)


def test_partial_repair_keeps_a_string_level_dtype():
    """Measured on Mali food_acquired(labels={'u': '2018-19'}): the repaired u
    level came back 'str' where the default serves 'string'."""
    def frame(units):
        level = pd.Index(units, dtype='string', name='u')
        return pd.DataFrame({'q': [1.0, 2.0, 3.0]},
                            index=pd.MultiIndex.from_arrays([level, [0, 1, 2]],
                                                            names=['u', 'row']))
    preferred = frame(['Kg', 'Tas', 'Sac'])
    variant = frame(['x', 'Bowl', pd.NA])
    out = _keep_preferred_where_label_missing(variant, preferred, {'u': 'W'})
    level = out.index.get_level_values('u')
    assert level.dtype == preferred.index.get_level_values('u').dtype
    assert level.tolist() == ['Kg', 'Bowl', 'Sac']


def test_new_helpers_are_outside_the_build_fingerprint():
    """Read-path only, like the label selection (tests/test_label_selection.py)."""
    from lsms_library._build_registry import _BUILD_TRANSFORMS, _closure_parts

    seen: set = set()
    parts: list = []
    for _qn, (fn, _tables) in sorted(_BUILD_TRANSFORMS.items()):
        parts += _closure_parts(fn, seen)
    for qualname in ('_is_missing_label', '_keep_preferred_where_label_missing',
                     '_MISSING_LABEL_MARKERS'):
        assert not any(p.startswith(f'lsms_library.country.{qualname}=') for p in parts), qualname


# ---------------------------------------------------------------------------
# Every null target, not only a marker, serves the Preferred Label in the
# dictionary form: option (a), as built, pending the maintainer (2026-12-23).
# The two cases measured on real data, in invented tables, read through the
# real org reader and the real additive merge.  If the ruling narrows the
# repair to literal ``x`` / ``---`` cells, these two tests change.
# ---------------------------------------------------------------------------

def _org_tables(tmp_path, text):
    from lsms_library.local_tools import all_dfs_from_orgfile
    path = tmp_path / 'categorical_mapping.org'
    path.write_text(text, encoding='utf-8')
    return all_dfs_from_orgfile(path)


def test_dict_blank_numeric_cell_serves_the_preferred_label(tmp_path):
    """Niger's ``u`` shape: a numeric ``Code`` column with blank cells.

    Measured: ``food_acquired(labels={'u': 'Code'})`` served 20,080 rows NaN
    (``Gramme``, ``Autre``, two sacks) and now serves their Preferred Label,
    beside the numeric codes of the other rows.
    """
    tables = _org_tables(tmp_path, """#+name: u
| Original Label | Preferred Label | Code |
|----------------+-----------------+------|
| Kilogramme     | Kg              |  100 |
| Gramme         | Gramme          |      |
| Tas            | Tas             |  108 |
""")
    table = tables['u']
    assert pd.api.types.is_numeric_dtype(table['Code'])
    assert table['Code'].isna().tolist() == [False, True, False]
    fake = _stub_finalize(_fake({'u': table}))
    idx = pd.MultiIndex.from_tuples(
        [('2000', 'v1', f'h{n}') for n in range(1, 4)], names=['t', 'v', 'i'])
    frame = pd.DataFrame({'u': ['Kilogramme', 'Gramme', 'Tas'],
                          'weight': [1.0, 2.0, 3.0]}, index=idx)
    out = fake._finalize_result(frame.copy(), {}, 'sample', labels={'u': 'Code'})
    served = out['u'].tolist()
    assert served[1] == 'Gramme'
    assert [float(v) for v in (served[0], served[2])] == [100.0, 108.0]
    assert 'labels_unmatched' not in out.attrs


def test_dict_merged_additive_gap_serves_the_preferred_label():
    """Tanzania's ``u`` shape: the global table adds a key with no wave column.

    Measured: under each of Tanzania's wave columns ``food_acquired`` served
    305,975 rows of ``Kg`` as NaN, and now serves ``Kg``.
    """
    from lsms_library.country import _merge_categorical_tables
    global_u = pd.DataFrame({'Original Label': ['Kg', 'kg'],
                             'Preferred Label': ['Kg', 'Kg']})
    country_u = pd.DataFrame({'Original Label': ['KILOGRAMS', 'GRAMS'],
                              'Preferred Label': ['Kg', 'Gram'],
                              '2008-15': ['KILOGRAMS', 'GRAMS']})
    merged = _merge_categorical_tables({'u': global_u}, {'u': country_u},
                                       country='Fixtureland')['u']
    by_key = merged.set_index('Original Label')['2008-15']
    assert pd.isna(by_key['Kg']) and by_key['GRAMS'] == 'GRAMS'
    fake = _stub_finalize(_fake({'u': merged}))
    idx = pd.MultiIndex.from_tuples(
        [('2000', 'v1', f'h{n}') for n in range(1, 4)], names=['t', 'v', 'i'])
    frame = pd.DataFrame({'u': ['Kg', 'GRAMS', 'KILOGRAMS'],
                          'weight': [1.0, 2.0, 3.0]}, index=idx)
    out = fake._finalize_result(frame.copy(), {}, 'sample', labels={'u': '2008-15'})
    assert out['u'].tolist() == ['Kg', 'GRAMS', 'KILOGRAMS']
    assert 'labels_unmatched' not in out.attrs

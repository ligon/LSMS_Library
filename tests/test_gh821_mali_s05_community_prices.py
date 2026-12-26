"""Mali s05 preserves both source slots and never invents a quantity (#821)."""
import importlib.util
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


@pytest.fixture
def mapping(monkeypatch):
    path = countries_root() / 'Mali' / '2018-19' / '_'
    spec = importlib.util.spec_from_file_location('mapping', path / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, 'mapping', module)
    spec.loader.exec_module(module)
    monkeypatch.chdir(path)
    return module


def sources():
    codes = pd.DataFrame({
        'grappe': [12, 12, 12, 13], 'vague': [1, 1, 1, 2],
        'Existe': [1, 1, 1, 2], 's05q01': [5, 6, 5, 7],
        's05q02': [1071, 1071, 1071, 1433],
        's05q03': [100.125, 0, 100.125, pd.NA],
        's05q04': [200.25, -1, 250.5, pd.NA],
    })
    labels = codes.copy()
    labels['s05q01'] = ['Maïs en épi', 'Maïs en grain', 'Maïs en épi', 'Mil']
    labels['s05q02'] = ['Boite - Petit'] * 3 + ['Tas - Grand']
    return codes, labels


def exact_numbers(actual, expected):
    expected = pd.Series(expected, dtype='Float64')
    np.testing.assert_array_equal(actual.isna().to_numpy(), expected.isna().to_numpy())
    mask = expected.notna().to_numpy()
    np.testing.assert_array_equal(actual.to_numpy(dtype=float, na_value=np.nan)[mask],
                                  expected.to_numpy(dtype=float, na_value=np.nan)[mask])


def test_slots_duplicates_sizes_and_missing_prices_are_retained(mapping):
    codes, labels = sources()
    out = mapping.community_prices_s05(codes, labels)
    assert len(out) == 2 * len(codes) and out.index.is_unique
    assert out.index.names == ['t', 'v', 'j', 'u', 'variety', 'visit', 'obs']
    assert set(out.index.get_level_values('v')) == {'12', '13'}
    assert 'i' not in out.index.names
    # Re-pinned for GH #1453: the sized labels take the household's spelling.
    assert set(out.index.get_level_values('u')) == {'Boite (Petit)', 'Tas (Grand)'}
    # Both source product codes survive their shared harmonized j='Maïs'.
    maize = out.xs('Maïs', level='j')
    assert set(maize.index.get_level_values('variety')) == {'5', '6'}
    repeated = maize.xs('5', level='variety')
    assert repeated.index.get_level_values('obs').tolist() == [1, 2, 3, 4]
    exact_numbers(repeated.Price, [100.125, 200.25, 100.125, 250.5])
    exact_numbers(maize.xs('6', level='variety').Price, [0, -1])
    mil = out.xs('13', level='v')
    assert mil.Price.isna().all()  # Existe=2 is not an exclusion
    assert mil.index.get_level_values('variety').tolist() == ['unknown_variety'] * 2
    assert mil.SourceProductCode.tolist() == ['7'] * 2
    assert out.Quantity.isna().all() and out.Quantity.dtype == pd.Float64Dtype()
    assert 'NumberOfUnits' not in out and 'Derivation' not in out


@pytest.mark.parametrize('unreported_weight', [0, pd.NA, 999, 2.5])
def test_no_weight_or_count_inferred_from_unselected_fields(mapping, unreported_weight):
    codes, labels = sources()
    # No such field is declared in this module. In particular, a kg unit
    # label or a hypothetical extra field must not make Quantity=1/weight.
    codes['poids'] = unreported_weight
    # GH #1453: the unit code now has to agree with its label; 1000 is Kg's.
    codes['s05q02'] = 1000
    labels['s05q02'] = 'Kg'
    out = mapping.community_prices_s05(codes, labels)
    assert out.Quantity.isna().all()
    exact_numbers(out.xs(('12', '5'), level=('v', 'variety')).Price,
                  [100.125, 200.25, 100.125, 250.5])


def test_script_uses_selected_source_and_shared_writer(mapping, monkeypatch):
    codes, labels = sources()
    reads, writes = [], []
    def read(path, convert_categoricals=True):
        assert path == '../Data/s05_co_mli2018.dta'
        reads.append(convert_categoricals)
        return (labels if convert_categoricals else codes).copy()
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, path: writes.append((df, path)))
    runpy.run_path('community_prices.py')
    assert reads == [True, False] and len(writes) == 1
    assert writes[0][1] == 'community_prices.parquet'
    pd.testing.assert_frame_equal(writes[0][0], mapping.community_prices_s05(codes, labels))


def test_absent_source_is_not_silently_replaced(mapping, monkeypatch):
    def absent(*args, **kwargs):
        raise FileNotFoundError('selected s05 source unavailable')
    monkeypatch.setattr(local_tools, 'get_dataframe', absent)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda *_: pytest.fail('must not write a substitute'))
    with pytest.raises(FileNotFoundError, match='selected s05 source'):
        runpy.run_path('community_prices.py')


def test_missing_key_is_loud_instead_of_dropped(mapping):
    codes, labels = sources()
    codes.loc[0, 'vague'] = pd.NA
    with pytest.raises(ValueError, match='missing observation key'):
        mapping.community_prices_s05(codes, labels)


def test_public_transform_preserves_sizes_and_pool_respects_required_quantity(mapping):
    from lsms_library import Country
    from lsms_library.feature import _harmonize_country_frame, _canonical_index_levels

    codes, labels = sources()
    # Existing u-table spelling rule removes only this space; it must not
    # strip the fixed-mass size or collapse the small/large container labels.
    # GH #1453: the unit code now has to agree with its label; 4660 is this Seau's.
    codes.loc[3, 's05q02'] = 4660
    labels.loc[3, 's05q02'] = 'Seau (5 Kg )'
    native = mapping.community_prices_s05(codes, labels)
    country = Country('Mali', preload_panel_ids=False)
    public = country._finalize_result(
        native, country._materialization_entry('community_prices'), 'community_prices')
    assert len(public) == len(native) and public.index.is_unique
    assert public.index.names == ['t', 'v', 'j', 'u', 'variety', 'visit', 'obs']
    assert set(public.index.get_level_values('u')) == {'Boite (Petit)', 'Seau (5 Kg)'}
    assert public.Quantity.isna().all()
    # A provider with no declared requirements retains the original projection.
    feature = _harmonize_country_frame(
        public, _canonical_index_levels('community_prices'), 'Mali', 'community_prices')
    assert list(feature.columns) == ['Price', 'Description', 'SourceProductCode']
    assert feature.index.equals(public.index)
    exact_numbers(feature.Price, public.Price.tolist())
    # Mali declares Quantity even on a round which has no lot weights (GH #2471).
    declared = _harmonize_country_frame(
        public, _canonical_index_levels('community_prices'), 'Mali', 'community_prices',
        required_columns=('Price', 'Quantity'))
    pd.testing.assert_frame_equal(declared, public, check_exact=True)


@pytest.fixture
def optional_quotes(mapping):
    """Invented integer source codes and real selectable coverage labels."""
    codes = pd.DataFrame({
        'grappe': [12, 12, 12, 13, 14], 'vague': [1, 1, 1, 2, 2],
        'Existe': [1, 1, 1, 1, 1], 's05q01': [101, 102, 101, 103, 104],
        's05q02': [1071] * 4 + [1000],
        's05q03': [11, 21, 11, pd.NA, 0],
        's05q04': [12, 22, 12, pd.NA, -1],
    })
    labels = codes.copy()
    labels['s05q01'] = [
        'Ail', 'Ananas', 'Ail', 'Aubergine, Courge/Courgette',
        'Invented uncatalogued product',
    ]
    labels['s05q02'] = ['Boite - Petit'] * 4 + ['Kg']
    return mapping.community_prices_s05(codes, labels)


#: A real label shared by three products, in an injected label column.  Mali's
#: own wave columns hold presence markers (``x`` / ``---``), which are missing
#: labels (maintainer ruling 2026-12-23), so they no longer put two products on
#: one key; this column does, so the #1226 key preservation stays tested.
SHARED = 'Fruits et légumes'


@pytest.fixture
def shared_labels(monkeypatch):
    """Give Mali's food crosswalk a ``Shared`` column at class level.

    Class level, so the ``Country`` that ``Feature`` builds sees it too.
    """
    from lsms_library import Country

    prop = Country.__dict__['categorical_mapping']

    def fget(self):
        tables = prop.fget(self)
        if self.name != 'Mali':
            return tables
        tables = dict(tables)
        food = tables['harmonize_food'].copy()
        food['Shared'] = food['Preferred Label'].map(
            {'Ail': SHARED, 'Ananas': SHARED, 'Aubergine, Courge': SHARED})
        tables['harmonize_food'] = food
        return tables

    monkeypatch.setattr(Country, 'categorical_mapping', property(fget))
    return 'Shared'


def _with_legacy_wave(native):
    eaci = pd.DataFrame(
        {'Price': [110.0], 'Quantity': [25.0], 'Description': ['EAC-I variety']},
        index=pd.MultiIndex.from_tuples(
            [('2014-15', '12', 'Ail', 'Sac', '9991', 1, 3)],
            names=native.index.names),
    )
    return pd.concat([eaci, native])


def _supply_quotes(monkeypatch, quotes):
    """Replace only the normal build/read seam, keeping public finalization."""
    from lsms_library import Country

    def supply(country, waves, table, currency=None):
        assert country.name == 'Mali' and table == 'community_prices'
        frame = quotes
        if waves is not None:
            wave_names = [waves] if isinstance(waves, str) else waves
            frame = frame[frame.index.get_level_values('t').isin(wave_names)]
        return country._finalize_result(
            frame.copy(), country._materialization_entry(table), table, currency=currency)

    monkeypatch.setattr(Country, '_serve_with_proven_empty_visits', supply)
    return Country('Mali', preload_panel_ids=False)


@pytest.mark.parametrize('selector', ['Shared', 'Shared Label', {'j': 'Shared'}])
def test_optional_coverage_label_preserves_keys_in_country_and_feature(
        optional_quotes, shared_labels, monkeypatch, selector):
    from lsms_library import Feature
    from lsms_library.country import LabelPassThroughWarning

    mali = _supply_quotes(monkeypatch, _with_legacy_wave(optional_quotes))
    preferred = mali.community_prices(currency=None)
    assert preferred.index.is_unique and len(preferred) == 11
    pd.testing.assert_frame_equal(preferred, mali.community_prices(currency=None, labels=None))
    pd.testing.assert_frame_equal(
        preferred, mali.community_prices(currency=None, labels='Preferred Label'))
    current = preferred.xs('2018-19', level='t')
    assert set(current.index.get_level_values('variety')) == {'unknown_variety'}

    with pytest.warns(LabelPassThroughWarning):
        unguarded = mali._relabel_j(current, 'Shared', reaggregate=False)
    assert len(unguarded) == 10 and len(unguarded.index.unique()) == 8

    with pytest.warns(LabelPassThroughWarning):
        actual = mali.community_prices(currency=None, labels=selector)
    with pytest.warns(LabelPassThroughWarning):
        feature = Feature('community_prices')(['Mali'], currency=None, labels=selector)
    assert actual.index.is_unique and feature.index.is_unique and len(feature) == 11
    ids = actual.index.to_frame(index=False)
    s05 = ids['t'].eq('2018-19')
    assert ids.loc[s05 & ids['j'].eq(SHARED), 'variety'].tolist().count('103') == 2
    assert set(ids.loc[s05 & ids['j'].eq(SHARED), 'variety']) == {'101', '102', '103'}
    assert set(ids.loc[s05 & ids['j'].eq('Invented uncatalogued product'),
                       'variety']) == {'unknown_variety'}
    assert ids.loc[~s05, ['variety', 'obs']].values.tolist() == [['9991', 3]]
    assert ids.loc[s05 & ids['variety'].eq('101'), 'obs'].tolist() == [1, 2, 3, 4]
    for untouched in ['t', 'v', 'u', 'visit', 'obs']:
        pd.testing.assert_index_equal(
            actual.index.get_level_values(untouched), preferred.index.get_level_values(untouched))
    pd.testing.assert_frame_equal(
        actual.reset_index(drop=True), preferred.reset_index(drop=True), check_exact=True)
    pooled = feature.xs('Mali', level='country')
    pd.testing.assert_frame_equal(pooled, actual, check_exact=True)
    assert feature.attrs['labels_unmatched']['Mali'] == actual.attrs['labels_unmatched']


@pytest.mark.parametrize('bad_provenance', [pd.NA, 'guess', '999'])
def test_optional_relabel_refuses_malformed_provenance(
        optional_quotes, shared_labels, monkeypatch, bad_provenance):
    from lsms_library.country import LabelPassThroughWarning

    changed = optional_quotes.reset_index()
    changed.loc[0, 'SourceProductCode'] = bad_provenance
    if bad_provenance is not pd.NA:
        # A syntactically valid native variety is not allowed to disagree
        # with an explicit provenance field.
        changed.loc[0, 'variety'] = '101'
    mali = _supply_quotes(monkeypatch, changed.set_index(optional_quotes.index.names))
    with pytest.warns(LabelPassThroughWarning):
        with pytest.raises(ValueError, match='invalid native product provenance'):
            mali.community_prices(currency=None, labels='Shared')


@pytest.mark.parametrize('mixed', [False, True])
def test_optional_relabel_preserves_old_all_native_keys(optional_quotes, shared_labels,
                                                        monkeypatch, mixed):
    from lsms_library.country import LabelPassThroughWarning

    old = optional_quotes.reset_index()
    if mixed:
        legacy_rows = old['SourceProductCode'].eq('101')
        old.loc[legacy_rows, 'variety'] = old.loc[legacy_rows, 'SourceProductCode']
        old.loc[legacy_rows, 'SourceProductCode'] = pd.NA
    else:
        old['variety'] = old.pop('SourceProductCode')
    mali = _supply_quotes(monkeypatch, old.set_index(optional_quotes.index.names))
    with pytest.warns(LabelPassThroughWarning):
        actual = mali.community_prices(currency=None, labels='Shared')
    assert actual.index.is_unique and len(actual) == 10
    assert set(actual.xs(SHARED, level='j').index.get_level_values('variety')) == {
        '101', '102', '103',
    }
    expected_single = 'unknown_variety' if mixed else '104'
    assert actual.xs('Invented uncatalogued product', level='j').index.get_level_values(
        'variety').tolist() == [expected_single] * 2


def test_optional_relabel_keeps_strict_pass_through(optional_quotes, shared_labels,
                                                    monkeypatch):
    from lsms_library.country import LabelPassThroughError

    mali = _supply_quotes(monkeypatch, optional_quotes)
    monkeypatch.setenv('LSMS_LABELS_STRICT', '1')
    with pytest.raises(LabelPassThroughError):
        mali.community_prices(currency=None, labels='Shared')


@pytest.mark.parametrize('ordered', [False, True])
def test_optional_relabel_preserves_native_codes_from_categorical_roundtrip(
        tmp_path, shared_labels, monkeypatch, ordered):
    from lsms_library import Feature

    # Distinct v keeps both observation keys unique even if a bad categorical
    # cast silently turns both intended native varieties into missing keys.
    index = pd.MultiIndex.from_arrays(
        [['2018-19', '2018-19'], ['12', '13'], ['Ail', 'Ananas'], ['Kg', 'Kg'],
         pd.Categorical(['unknown_variety'] * 2, ordered=ordered), [1, 2], [1, 2]],
        names=['t', 'v', 'j', 'u', 'variety', 'visit', 'obs'],
    )
    frame = pd.DataFrame({
        'Price': pd.array([11.25, 30.5], dtype='Float64'),
        'Quantity': pd.array([pd.NA, pd.NA], dtype='Float64'),
        'Description': pd.array(['Ail', 'Ananas'], dtype='string'),
        'SourceProductCode': pd.array(['101', '102'], dtype='string'),
    }, index=index)
    path = tmp_path / 'invented.parquet'
    frame.to_parquet(path)
    restored = pd.read_parquet(path)
    categories = restored.index.levels[4]
    assert isinstance(categories, pd.CategoricalIndex)
    assert categories.ordered == ordered
    assert categories.categories.tolist() == ['unknown_variety']

    mali = _supply_quotes(monkeypatch, restored)
    preferred = mali.community_prices(currency=None)
    actual = mali.community_prices(currency=None, labels='Shared')
    pooled = Feature('community_prices')(['Mali'], currency=None, labels='Shared')
    pooled = pooled.xs('Mali', level='country')
    for out in (actual, pooled):
        assert out.index.is_unique and len(out) == 2
        assert out.index.get_level_values('j').tolist() == [SHARED, SHARED]
        variety = out.index.get_level_values('variety')
        assert isinstance(variety, pd.CategoricalIndex) and variety.ordered == ordered
        assert variety.tolist() == out.SourceProductCode.tolist() == ['101', '102']
        for key in ['t', 'v', 'u', 'visit', 'obs']:
            pd.testing.assert_index_equal(
                out.index.get_level_values(key), preferred.index.get_level_values(key))
        pd.testing.assert_frame_equal(
            out.reset_index(drop=True), preferred.reset_index(drop=True),
            check_exact=True)


def test_wave_marker_column_serves_the_preferred_view(optional_quotes, monkeypatch):
    """``labels='2018-19'`` on Mali is the Preferred view, every food reported.

    Mali's ``2018-19`` column holds only ``x`` (the item occurs in that wave)
    and ``---`` (it does not).  Both are missing labels (maintainer ruling
    2026-12-23), so every product keeps its Preferred Label and stays
    distinct, which is what the 1 December #1226 ruling requires.
    """
    from lsms_library import Feature
    from lsms_library.country import LabelPassThroughError, LabelPassThroughWarning

    mali = _supply_quotes(monkeypatch, _with_legacy_wave(optional_quotes))
    preferred = mali.community_prices(currency=None)
    pooled_preferred = Feature('community_prices')(['Mali'], currency=None)
    j = preferred.index.get_level_values('j')
    for selector in ('2018-19', '2018-19 Label', {'j': '2018-19'}):
        with pytest.warns(LabelPassThroughWarning):
            actual = mali.community_prices(currency=None, labels=selector)
        report = actual.attrs['labels_unmatched']
        assert report['n_unmatched'] == report['n_values'] == j.nunique()
        assert report['rows'] == len(preferred) == 11
        a, p = actual.copy(), preferred.copy()
        a.attrs, p.attrs = {}, {}
        pd.testing.assert_frame_equal(a, p, check_exact=True)
        with pytest.warns(LabelPassThroughWarning):
            pooled = Feature('community_prices')(['Mali'], currency=None, labels=selector)
        a, p = pooled.copy(), pooled_preferred.copy()
        a.attrs, p.attrs = {}, {}
        pd.testing.assert_frame_equal(a, p, check_exact=True)
    monkeypatch.setenv('LSMS_LABELS_STRICT', '1')
    with pytest.raises(LabelPassThroughError):
        mali.community_prices(currency=None, labels='2018-19')

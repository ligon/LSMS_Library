"""Generated S05 API controls for shared Preferred variety, not sources."""

import importlib.util
import runpy
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, Feature, country as C, local_tools as L
from lsms_library.paths import countries_root, data_root
from lsms_library.null_read_audit import NullReadWarning


TABLE, WAVE = 'community_prices', '2018-19'


def test_shared_s05_variety_counts_distinct_codes_over_aligned_rows():
    from lsms_library.ehcvm import s05_preferred_variety

    items = pd.Series(['Maïs', 'Mil', 'Maïs', 'Mil', 'Maïs'],
                      index=[29, 4, 9, 4, 1], dtype='string')
    codes = pd.Series(['5', '7', '6', '7', '5'], index=items.index,
                      dtype='string', name='source')
    expected = pd.Series(['5', 'unknown_variety', '6', 'unknown_variety', '5'],
                         index=items.index, dtype='string', name='source')
    pd.testing.assert_series_equal(s05_preferred_variety(items, codes), expected)
    with pytest.raises(ValueError, match='align'):
        s05_preferred_variety(items, codes.reset_index(drop=True))


def mali_inputs():
    codes = pd.DataFrame({
        'grappe': [12, 13, 12, 12, 12, 14, 14], 'vague': [1, 2, 1, 1, 1, 2, 2],
        'Existe': [1, 2, 1, 1, 2, 1, 1], 's05q01': [5, 6, 5, 101, 102, 103, 104],
        's05q02': [1071] * 6 + [1000],
        's05q03': [np.nextafter(100., 101.), 0, np.nextafter(100., 101.), 11, 21, pd.NA, 0],
        's05q04': [200.25, -1, 200.25, 12, 22, pd.NA, -2],
    }, index=[107, 8, 107, 22, 2, 6, 4])
    labels = codes.assign(
        s05q01=['Maïs en épi', 'Maïs en grain', 'Maïs en épi',
                'Ail', 'Ananas', 'Aubergine, Courge/Courgette', 'Invented product'],
        s05q02=['Boite - Petit'] * 6 + ['Kg'])
    return codes, labels


def burkina_inputs():
    codes = pd.DataFrame({
        'grappe': [12, 12, 12, 13], 'vague': [1, 1, 1, 2],
        'Existe': [1, 1, 2, 2], 's05q01': [5, 5, 5, 6],
        's05q02': [1000, 1030, 1000, 1081],
        's05q03': [100.125, 0, 100.125, -2],
        's05q04': [200.25, -1, pd.NA, pd.NA],
    }, index=[8, 12, 8, 19])
    community = {'s05q01': {5: 'Maïs en épi', 6: 'Maïs en grain'},
                 's05q02': {1000: 'Kg', 1030: 'Avec os au Kg',
                             1081: 'Boîte de tomate - petit'}}
    household = {'s07bq01': {5: 'Maïs en épi', 6: 'Maïs en grain'},
                 's07bq03b': {100: 'Kg', 108: 'Boîte de tomate'},
                 's07bq03c': {0: 'Taille unique', 1: 'Petit'}}
    return codes, community, household


@pytest.fixture
def public_owner(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path/'data'))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path/'issues.log'))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()

    def no_repo(*_a, **_k):
        raise C.DvcException('invented owner fixture, no DVC repository')

    launches, reads = [], []
    monkeypatch.setattr(C, 'Repo', no_repo)
    initialize = Country.__init__

    def no_panel_init(self, *args, **kwargs):
        initialize(self, *args, **kwargs)
        # Project only S05 metadata, not real panel crosswalks. These
        # cluster-grain rows have no i to remap.
        self._panel_ids_attempted = True

    monkeypatch.setattr(Country, '__init__', no_panel_init)

    def launch(cwd, target, *, force=False):
        name = cwd.parent.name
        path = cwd.parent / target.with_suffix('.py')
        assert path == countries_root()/name/WAVE/'_'/f'{TABLE}.py'
        assert not force and not launches
        launches.append(name)
        spec = importlib.util.spec_from_file_location('mapping', path.with_name('mapping.py'))
        mapping = importlib.util.module_from_spec(spec)

        def extract(raw, **kw):
            reads.append((raw, kw))
            if name == 'Mali':
                codes, labels = mali_inputs()
                assert raw == '../Data/s05_co_mli2018.dta'
                return codes if kw == {'convert_categoricals': False} else labels
            assert name == 'Burkina_Faso'
            codes, community, household = burkina_inputs()
            if raw == '../Data/s07b_me_bfa2018.dta':
                assert kw == {'categories_only': True}
                return household
            assert raw == '../Data/s05_co_bfa2018.dta'
            return community if kw == {'categories_only': True} else codes

        with monkeypatch.context() as scoped:
            scoped.chdir(path.parent)
            scoped.setitem(sys.modules, 'mapping', mapping)
            spec.loader.exec_module(mapping)
            scoped.setattr(L, 'get_dataframe', extract)
            # A real script runs in a fresh interpreter. Do not reuse
            # another fixture's cached filename-to-country redirect.
            L._resolve_data_path.cache_clear()
            try:
                runpy.run_path(str(path))
            finally:
                L._resolve_data_path.cache_clear()
        persisted = data_root(name)/WAVE/'_'/f'{TABLE}.parquet'
        assert persisted.is_file()

    monkeypatch.setattr(C, '_build_wave_script_target', launch)
    yield launches, reads
    data_root.cache_clear()


#: A real label shared by five products, in an injected label column.  Mali's
#: own ``2018-19`` column holds presence markers (``x`` / ``---``), which are
#: missing labels (maintainer ruling 2026-12-23), so it no longer puts these
#: products on one key; this column does, so #1226's shared-variety keys stay
#: tested.
SHARED = 'Céréales et légumes'


@pytest.fixture
def shared_labels(monkeypatch):
    """Give Mali's food crosswalk a ``Shared`` column, at class level so the
    ``Country`` that ``Feature`` builds sees it too."""
    prop = Country.__dict__['categorical_mapping']

    def fget(self):
        tables = prop.fget(self)
        if self.name != 'Mali':
            return tables
        tables = dict(tables)
        food = tables['harmonize_food'].copy()
        food['Shared'] = food['Preferred Label'].map(
            dict.fromkeys(['Maïs', 'Ail', 'Ananas', 'Aubergine, Courge'], SHARED))
        tables['harmonize_food'] = food
        return tables

    monkeypatch.setattr(Country, 'categorical_mapping', property(fget))
    return 'Shared'


def test_mali_generated_cold_country_and_warm_optional_feature(public_owner, shared_labels):
    launches, reads = public_owner
    country = Country('Mali', preload_panel_ids=False)
    options = {'waves': [WAVE], 'currency': None}
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', NullReadWarning)
        frame = country.community_prices(**options)
    assert launches == ['Mali'] and reads == [
        ('../Data/s05_co_mli2018.dta', {}),
        ('../Data/s05_co_mli2018.dta', {'convert_categoricals': False})]
    assert len(frame) == 14 and frame.index.is_unique
    assert frame.Quantity.isna().all() and pd.api.types.is_float_dtype(frame.Quantity.dtype)
    assert {key[3] for key in frame.index if key[1] == '13'} == {'Boite (Petit)'}
    by_code = frame.reset_index().groupby('SourceProductCode', sort=False)
    for code, price, obs in (
        ('5', [np.nextafter(100., 101.), 200.25, np.nextafter(100., 101.), 200.25], [1, 2, 3, 4]),
        ('6', [0, -1], [1, 2]),
        ('101', [11, 12], [1, 2]), ('102', [21, 22], [1, 2]),
        ('103', [pd.NA, pd.NA], [1, 2]), ('104', [0, -2], [1, 2]),
    ):
        block = by_code.get_group(code)
        pd.testing.assert_extension_array_equal(block.Price.array, pd.array(price, dtype='Float64'))
        assert block.obs.tolist() == obs
        # Maize products at different clusters still belong to one Preferred item.
        assert set(block.variety) == ({code} if code in {'5', '6'} else {'unknown_variety'})
    cache = data_root('Mali')/'var'/f'{TABLE}.parquet'
    before = cache.read_bytes()
    assert L.read_parquet_cache_waves(cache) == [WAVE]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', NullReadWarning)
        warnings.simplefilter('ignore', C.LabelPassThroughWarning)
        preferred = country.community_prices(labels='Preferred Label', **options)
        pd.testing.assert_frame_equal(preferred, frame, check_exact=True)
        for selector in (shared_labels, f'{shared_labels} Label', {'j': shared_labels}):
            opt = country.community_prices(labels=selector, **options)
            feature = Feature(TABLE)(['Mali'], trust_cache=False, labels=selector, **options)
            assert opt.index.is_unique and feature.index.is_unique and len(opt) == len(frame)
            idx = opt.index.to_frame(index=False)
            assert set(idx.loc[idx.j.eq(SHARED), 'variety']) == {'5', '6', '101', '102', '103'}
            pd.testing.assert_frame_equal(
                opt.reset_index(drop=True), frame.reset_index(drop=True), check_exact=True)
            # A required float even though S05 does not report a quantity
            # (GH #2471). Pooling must retain the column and its missing mask.
            pd.testing.assert_frame_equal(
                feature.xs('Mali', level='country'), opt, check_exact=True)
        # Mali's own wave column marks presence, so it is the Preferred view.
        for selector in ('2018-19', '2018-19 Label', {'j': '2018-19'}):
            opt = country.community_prices(labels=selector, **options)
            feature = Feature(TABLE)(['Mali'], trust_cache=False, labels=selector, **options)
            pd.testing.assert_frame_equal(opt, frame, check_exact=True)
            assert opt.attrs['labels_unmatched']['n_unmatched'] == frame.index.get_level_values('j').nunique()
            pd.testing.assert_frame_equal(
                feature.xs('Mali', level='country'), frame,
                check_exact=True)
    assert cache.read_bytes() == before and len(launches) == 1 and len(reads) == 2


def test_burkina_generated_country_keeps_both_code_coordinate_and_quoted_count(public_owner):
    from lsms_library.ehcvm import carry_unit_size

    launches, reads = public_owner
    country = Country('Burkina_Faso', preload_panel_ids=False)
    options = {'waves': [WAVE], 'currency': None}
    frame = country.community_prices(**options)
    assert launches == ['Burkina_Faso'] and reads == [
        ('../Data/s05_co_bfa2018.dta', {'convert_categoricals': False}),
        ('../Data/s05_co_bfa2018.dta', {'categories_only': True}),
        ('../Data/s07b_me_bfa2018.dta', {'categories_only': True})]
    assert len(frame) == 8 and frame.index.is_unique and frame.Quantity.eq(1).all()
    ids = frame.index.to_frame(index=False)
    assert set(ids.loc[ids.u.eq('Kg'), 'variety']) == {
        's05q01=5;s05q02=1000', 's05q01=5;s05q02=1030'}
    assert set(ids.loc[ids.u.eq('Boîte de tomate (Petit)'), 'variety']) == {'s05q01=6;s05q02=1081'}
    by_unit = frame.reset_index().groupby('SourceUnitCode', sort=False)
    for code, price, obs in (('1000', [100.125, 200.25, 100.125, pd.NA], [1, 2, 3, 4]),
                             ('1030', [0, -1], [1, 2]), ('1081', [-2, pd.NA], [1, 2])):
        block = by_unit.get_group(code)
        pd.testing.assert_extension_array_equal(block.Price.array, pd.array(price, dtype='Float64'))
        assert block.obs.tolist() == obs
    assert set(frame.Derivation) == {'Burkina_Faso::community_prices::quoted-native-unit-count'}
    tin = pd.DataFrame({'Quantity': [1.]},
                      index=pd.MultiIndex.from_tuples([('i', 'Boîte de tomate')], names=['i', 'u']))
    folded = carry_unit_size(tin, ['Petit'], 'Burkina_Faso')
    assert folded.index.get_level_values('u').tolist() == ['Boîte (Petit)']
    cache = data_root('Burkina_Faso')/'var'/f'{TABLE}.parquet'
    before = cache.read_bytes()
    feature = Feature(TABLE)(['Burkina_Faso'], trust_cache=False, **options)
    pd.testing.assert_frame_equal(feature.xs('Burkina_Faso', level='country'), frame, check_exact=True)
    assert cache.read_bytes() == before and len(launches) == 1 and len(reads) == 3


@pytest.mark.parametrize('country', ['Benin', 'Senegal', 'Guinea-Bissau'])
def test_wave_module_serves_variety_through_the_shared_rule(country):
    """GH #1226 (ruling 2026-12-12): these three counted a ``lumped`` Series inline.

    ``_s05_base`` now serves ``variety`` as ``s05_preferred_variety(j, code)``,
    the served ``j`` first and the product code as ``'string'`` second (never
    ``'12.0'``).  Read with ``ast``: a country module is never imported here.
    Senegal and Guinea-Bissau lump no priced code today, so a frame comparison
    there cannot tell the arguments apart; this pins the wiring itself.
    """
    import ast

    path = countries_root() / country / WAVE / '_' / 'mapping.py'
    tree = ast.parse(path.read_text(encoding='utf-8'))
    assert not [n for n in ast.walk(tree) if isinstance(n, ast.Name) and n.id == 'lumped']
    base = next(n for n in ast.walk(tree)
                if isinstance(n, ast.FunctionDef) and n.name == '_s05_base')
    assert not [n for n in ast.walk(base)
                if isinstance(n, ast.Attribute) and n.attr == 'value_counts']
    assert [n for n in ast.walk(base) if isinstance(n, ast.ImportFrom)
            and n.module == 'lsms_library.ehcvm'
            and 's05_preferred_variety' in {a.name for a in n.names}]
    calls = [n for n in ast.walk(base) if isinstance(n, ast.Call)
             and isinstance(n.func, ast.Name) and n.func.id == 's05_preferred_variety']
    assert len(calls) == 1 and len(calls[0].args) == 2 and not calls[0].keywords
    item, code = calls[0].args
    served = next(n for n in ast.walk(base) if isinstance(n, ast.Dict) and any(
        isinstance(k, ast.Constant) and k.value == 'variety' for k in n.keys))
    columns = {k.value: v for k, v in zip(served.keys, served.values)
               if isinstance(k, ast.Constant)}
    assert columns['variety'] is calls[0]
    assert isinstance(item, ast.Name) and isinstance(columns['j'], ast.Name)
    assert item.id == columns['j'].id
    assert (isinstance(code, ast.Call) and isinstance(code.func, ast.Attribute)
            and code.func.attr == 'astype' and isinstance(code.func.value, ast.Name)
            and code.func.value.id == 'product'
            and [a.value for a in code.args] == ['string'])

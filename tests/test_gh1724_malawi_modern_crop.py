"""Source-free tests of Malawi 2024-25's native G/I and P/Q scope."""
from pathlib import Path
import os
import runpy
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import Country, Feature, local_tools
from lsms_library.country import Wave
from lsms_library.derivations import resolve_callable
from lsms_library.feature import _canonical_index_levels


MALAWI = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi'
DRIVER = MALAWI / '2024-25/_/crop_production.py'
XS = '../Data/Cross_Sectional/'
PN = '../Data/Panel/'
SOURCE_PATHS = {
    XS + 'hh_mod_a_filt.dta', PN + 'hh_mod_a_filt_24.dta',
    XS + 'ag_mod_g.dta', PN + 'ag_mod_g_24.dta',
    XS + 'ag_mod_i.dta', PN + 'ag_mod_i_24.dta',
    XS + 'ag_mod_p.dta', PN + 'ag_mod_p_24.dta',
    XS + 'ag_mod_q.dta', PN + 'ag_mod_q_24.dta',
}
DATA = MALAWI / '2024-25/Data'
WILDCARD = 'Malawi::crop_production::sale-basis-unknown-wildcard'
GRAIN = ['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']


def _g(id_field, records):
    return pd.DataFrame([{
        id_field: hh, 'gardenid': 'g1', 'plotid': plot, 'crop_code': code,
        'ag_g13a': qty, 'ag_g13b': unit, 'ag_g13c': 2,
        'ag_g13b_oth': '90 KG BAG', 'ag_g08a': 12345, 'ag_g07': 2,
        'ag_g01': 1, 'ag_g05a': 10, 'ag_g05b': 2024, 'ag_g12b': 2,
        'ag_g13_1': 7000 if qty else None,      # GH #2011: skipped at no harvest
    } for hh, plot, code, qty, unit in records])


def _i(id_field, records):
    return pd.DataFrame([{
        id_field: hh, 'crop_code': code, 'ag_i02a': qty, 'ag_i03': value,
        'ag_i01': 1, 'ag_i02b': unit, 'ag_i02c': 1,
        'ag_i02b_oth': 'BASKET (DENGU)',
    } for hh, code, qty, value, unit in records])


def _p(id_field, crop_field, records):
    columns = [id_field, 'plotid', crop_field, 'ag_p09a', 'ag_p09b', 'ag_p09b_oth']
    return pd.DataFrame(records, columns=columns).assign(
        gardenid='g1', ag_p04=2020, ag_p06c=5, ag_p09_1=2)


def _q(id_field, records):
    columns = [id_field, 'crop_code', 'ag_q02a', 'ag_q03', 'ag_q02b', 'ag_q02b_oth']
    return pd.DataFrame(records, columns=columns).assign(ag_q01=1, ag_q02c=2)


@pytest.fixture
def modern_crop(monkeypatch):
    files = {
        XS + 'hh_mod_a_filt.dta': pd.DataFrame({'case_id': ['xs', 'shared']}),
        PN + 'hh_mod_a_filt_24.dta': pd.DataFrame({
            'y5_hhid': ['retained', 'refresh'], 'y4_hhid': ['previous', ''],
            # A retained case_id can look like an IHS6 case. y4_hhid distinguishes it.
            'case_id': ['xs', 'shared'],
        }),
        XS + 'ag_mod_g.dta': _g('case_id', [
            ('xs', 'a', 48, 0, 1), ('xs', 'a', 49, None, 2),
            ('shared', 'a', 50, 3, 13),
        ]),
        PN + 'ag_mod_g_24.dta': _g('y5_hhid', [
            ('refresh', 'a', 50, 999, 1), ('refresh', 'b', 50, 1, 1),
            ('retained', 'a', 50, 8, 1),
        ]),
        XS + 'ag_mod_i.dta': _i('case_id', [
            ('xs', 49, 2, 88, 2), ('xs', 48, 0, None, 1),
            ('shared', 50, None, 5, 13),
        ]),
        PN + 'ag_mod_i_24.dta': _i('y5_hhid', [
            ('refresh', 50, 33, 999, 1), ('retained', 50, 2, 20, 1),
        ]),
    }
    for prefix, suffix, hhid, p_crop in (
            (XS, '', 'case_id', 'ag_p0c'), (PN, '_24', 'y5_hhid', 'crop_code')):
        files[prefix + 'ag_mod_p' + suffix + '.dta'] = _p(hhid, p_crop, [])
        files[prefix + 'ag_mod_q' + suffix + '.dta'] = _q(hhid, [])
    calls = []
    def read(path, **kw):
        if kw.get('categories_only'):
            # GH #2193: p_condition_labels reads ag_p09_1's value labels, a metadata read
            # outside the data-read contract; the 2024-25 P files label it as below.
            return ({'ag_p09_1': {1: 'FRESH', 2: 'DRY', 3: 'NOT APPLICABLE.'}}
                    if 'ag_mod_p' in str(path) else {})
        if Path(path).is_absolute():
            path = '../Data/' + Path(path).relative_to(DATA).as_posix()
        calls.append(path)
        assert kw.get('convert_categoricals') is False
        return files[path].copy()

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.syspath_prepend(str(MALAWI / '_'))
    from lsms_library.countries.Malawi._ import malawi
    monkeypatch.setitem(sys.modules, 'malawi', malawi)
    # The cover bridge already has separate exact-source verification. Pin its
    # contract here so this test never reads or writes actual survey data.
    assert Path(malawi.__file__).resolve() == (MALAWI / '_/malawi.py').resolve()
    monkeypatch.setattr(malawi, 'ihps24_refreshed', lambda: {'refresh': 'shared'})
    runner = runpy.run_path(str(DRIVER))
    return files, calls, runner['build_crop_production']


def test_rainy_harvest_and_unallocated_native_sales(modern_crop):
    _, calls, build = modern_crop
    rows = build().reset_index()
    assert set(calls) == SOURCE_PATHS and len(calls) == len(SOURCE_PATHS)
    assert rows['t'].unique().tolist() == ['2024-25']
    assert set(rows['i']) == {'cs-24-xs', 'cs-24-shared', 'retained'}
    g = rows[rows['production_obs'].str.startswith('reported:G:')].set_index(
        ['i', 'production_obs'])
    i = rows[rows['production_obs'].str.startswith('reported:I:')].set_index(
        ['i', 'production_obs'])
    assert len(g) == 4 and len(i) == 3
    assert g.loc[('cs-24-xs', 'reported:G:48'), 'crop'] == 'Other (Specify) 1'
    assert g.loc[('cs-24-xs', 'reported:G:49'), 'crop'] == 'Other (Specify) 2'
    assert g.loc[('cs-24-xs', 'reported:G:48'), 'Quantity'] == 0
    assert pd.isna(g.loc[('cs-24-xs', 'reported:G:49'), 'Quantity'])
    # GH #2011: the value stays on its harvest line, and no sale line has one.
    assert g['Value_harvested'].dropna().to_dict() == {
        ('cs-24-shared', 'reported:G:50'): 7000, ('retained', 'reported:G:50'): 7000}
    assert i['Value_harvested'].isna().all()
    # G07 says not complete and G08 says 12345. Only the IHS6 G13 is served.
    assert g.loc[('cs-24-shared', 'reported:G:50'), 'Quantity'] == 3
    # GH #2457 applies #856 to the two explicit code-13 unit texts
    # in this fixture. The recorded text on a listed code still loses.
    assert g.loc[('cs-24-shared', 'reported:G:50'), 'u'] == '90 kg Bag'
    assert g.loc[('cs-24-shared', 'reported:G:50'), 'condition'] == 'unshelled'
    assert g.loc[('cs-24-shared', 'reported:G:50'), 'crop'] == 'Cowpea (Khobwe)'
    assert g[['Quantity_sold', 'Value_sold', 'Unit_sold', 'Condition_sold']].isna().all().all()
    assert set(g['plot_id']) == {'g1_a'}
    assert set(i['plot_id']) == {'Farm-level'}
    assert set(i['u']) == {'Unknown'}
    assert set(i['condition']) == {'unknown_condition'}
    assert set(i['Condition_sold']) == {'shelled'}
    assert i['Quantity'].isna().all()
    assert i.loc[('cs-24-xs', 'reported:I:49'), 'Quantity_sold'] == 2
    assert i.loc[('cs-24-xs', 'reported:I:49'), 'Unit_sold'] == '50 kg Bag'
    assert i.loc[('cs-24-xs', 'reported:I:49'), 'crop'] == 'Other (Specify) 2'
    assert pd.isna(i.loc[('cs-24-shared', 'reported:I:50'), 'Quantity_sold'])
    assert i.loc[('cs-24-shared', 'reported:I:50'), 'Unit_sold'] == 'Basket (Dengu)'
    assert i.loc[('cs-24-shared', 'reported:I:50'), 'Value_sold'] == 5
    assert i.loc[('retained', 'reported:I:50'), 'Value_sold'] == 20
    # Both harvest and sale name cowpea from their native code, not from text.
    native_cowpea = rows['production_obs'].isin({'reported:G:50', 'reported:I:50'})
    assert rows['crop'].eq('Cowpea (Khobwe)').tolist() == native_cowpea.tolist()
    assert rows['Derivation'].isna().all()
    assert not rows['perennial'].any()
    assert 'season' not in rows
    assert not rows.duplicated(['t', 'i', 'plot_id', 'crop', 'u', 'condition', 'production_obs']).any()


@pytest.mark.parametrize('case', ('cover', 'orphan', 'duplicate-harvest', 'duplicate-sale', 'bad-route'))
def test_source_contract_fails_instead_of_silently_reallocating(modern_crop, case):
    files, _, build = modern_crop
    if case == 'cover':
        files[PN + 'hh_mod_a_filt_24.dta'].loc[1, 'case_id'] = 'xs'
        expected = 'invalid refreshment cover bridge'
    elif case == 'orphan':
        files[PN + 'ag_mod_i_24.dta'].loc[1, 'y5_hhid'] = 'orphan'
        expected = 'outside its own cover'
    elif case == 'duplicate-harvest':
        path = XS + 'ag_mod_g.dta'
        files[path] = pd.concat([files[path], files[path].iloc[:1]], ignore_index=True)
        expected = 'repeated native key'
    elif case == 'duplicate-sale':
        path = XS + 'ag_mod_i.dta'
        files[path] = pd.concat([files[path], files[path].iloc[:1]], ignore_index=True)
        expected = 'repeated native key'
    else:
        files[XS + 'ag_mod_i.dta'].loc[0, 'ag_i01'] = 2
        expected = 'positive I record without Sale Yes'
    with pytest.raises(ValueError, match=expected):
        build()


def test_native_source_paths_bind_wave_fingerprints_and_make_inputs():
    assert set(local_tools.scan_script_data_refs(DRIVER)) == SOURCE_PATHS | {'crop_production.parquet'}
    for logical in SOURCE_PATHS:
        assert (DRIVER.parent / (logical + '.dvc')).is_file()
    country = Country('Malawi', preload_panel_ids=False)
    assert 'crop_production' in country['2024-25'].data_scheme
    _, make_paths = country._make_declared_inputs('crop_production', _with_sources=True)
    assert {str((DRIVER.parent / path).resolve()) for path in SOURCE_PATHS} <= {
        str(path.resolve()) for path in make_paths
    }
    make = (MALAWI / '_/Makefile').read_text()
    crop_waves, = [line for line in make.splitlines() if line.startswith('crop_waves :=')]
    assert crop_waves.split()[2:] == ['2010-11', '2013-14', '2016-17', '2019-20', '2024-25']
    sidecars = make.split('crop_2024_sidecars :=', 1)[1].split('\n$(')[0]
    assert {word for word in sidecars.split() if word.endswith('.dvc')} == {
        path.replace('../Data/', '../2024-25/Data/') + '.dvc' for path in SOURCE_PATHS
    }


def _with_perennials(files):
    files[XS + 'ag_mod_p.dta'] = _p('case_id', 'ag_p0c', [
        ('xs', 'a', 100, 6, 13, 'BASKET (DENGU)'),
        ('xs', 'a', 21, 0, 1, None),
        ('xs', 'a', 1800, 4, 1, None),
        ('xs', 'b', 1800, 5, 1, None),
        ('xs', None, 1900, None, 1, None),
        ('shared', 'a', 2000, 4, 1, None),
        ('shared', 'b', 2, 6, 1, None),
    ])
    files[PN + 'ag_mod_p_24.dta'] = _p('y5_hhid', 'crop_code', [
        ('retained', 'a', 100, 8, 1, None),
        ('refresh', 'c', 2000, 999, 1, None),
        ('refresh', 'd', 1, 999, 1, None),
    ])
    files[XS + 'ag_mod_q.dta'] = _q('case_id', [
        ('xs', 1, None, 100, 13, 'BASKET (BAMBOO)'),
        ('xs', 18, 3, None, 1, None),
        ('xs', 1800, 1, 10, 1, None),
        ('xs', 1900, 1, 20, 1, None),
        ('xs', 2000, 4, 40, 13, 'UNSPECIFIED CUSTOM TIN'),
        ('shared', 2000, 2, 70, 2, None),
        ('shared', 2, 0, 20, 1, None),
    ])
    files[PN + 'ag_mod_q_24.dta'] = _q('y5_hhid', [
        ('retained', 1, 2, 80, 2, None),
        ('refresh', 2000, 333, 999, 1, None),
        ('refresh', 1, 333, 999, 1, None),
    ])


def test_perennial_payload_masks_and_same_unit_wildcard(modern_crop):
    files, _, build = modern_crop
    rainy = build().reset_index()
    _with_perennials(files)
    all_rows = build().reset_index()
    pd.testing.assert_frame_equal(
        all_rows.loc[~all_rows['perennial']].reset_index(drop=True), rainy)
    tree = all_rows.loc[all_rows['perennial']]
    assert all_rows.attrs['perennial_crop_production']['unit_text_recovered'] == {
        'harvest': {3: 0, 11: 1}, 'sale': {3: 0, 11: 1},
    }
    assert not all_rows.duplicated(GRAIN).any()
    assert 'season' not in all_rows
    assert set(tree['condition']) == {'unknown_condition'}
    assert tree['Value_sold'].sum() == 340
    assert tree.groupby('Unit_sold')['Quantity_sold'].sum(min_count=1).dropna().to_dict() == {
        '50 kg Bag': 4, 'Kilogramme': 5, 'Other (Specify)': 4,
    }
    p = tree.loc[tree['production_obs'].str.startswith('reported:P:')].set_index(
        ['i', 'plot_id', 'production_obs'])
    assert len(p) == 8
    cassava = p.loc[('cs-24-xs', 'g1_a', 'reported:P:100')]
    assert cassava['crop'] == 'Cassava'
    assert cassava['u'] == cassava['Unit_sold'] == 'Basket (Dengu)'
    assert cassava['Quantity'] == 6 and cassava['Value_sold'] == 100
    assert pd.isna(cassava['Quantity_sold'])
    other = p.loc[('cs-24-xs', 'g1_a', 'reported:P:21')]
    assert other['Quantity'] == 0 and other['Quantity_sold'] == 3
    assert pd.isna(other['Value_sold'])
    zero = p.loc[('cs-24-shared', 'g1_b', 'reported:P:2')]
    assert zero['Quantity_sold'] == 0 and zero['Value_sold'] == 20
    unknown = p.loc[('cs-24-xs', 'unknown_plot', 'reported:P:1900')]
    assert pd.isna(unknown['Quantity']) and pd.isna(unknown['Value_sold'])
    assert pd.isna(p.loc[('retained', 'g1_a', 'reported:P:100'), 'Value_sold'])
    assert p['Derivation'].dropna().eq(WILDCARD).all()
    assert p['Derivation'].notna().sum() == 3
    assert p.loc[p['Derivation'].notna(), 'Condition_sold'].eq('unshelled').all()
    farm = tree.loc[tree['plot_id'].eq('Farm-level')].set_index(['i', 'Value_sold'])
    assert len(farm) == 5 and farm['Quantity'].isna().all()
    assert farm.loc[('cs-24-xs', 40), 'Unit_sold'] == 'Other (Specify)'
    assert farm.loc[('retained', 80), 'Unit_sold'] == '50 kg Bag'
    assert farm['Derivation'].isna().all()
    assert farm['Condition_sold'].eq('unshelled').all()
    assert set(farm['production_obs'].str.split(':').str[1]) == {'Q'}


@pytest.fixture
def perennial_inputs(monkeypatch):
    replay = resolve_callable(
        'lsms_library.countries.Malawi._.malawi:inputs_sale_basis_wildcard')
    # The registry deliberately resolves the exact packaged path in its own module.
    monkeypatch.setitem(replay.__globals__, 'ihps24_refreshed', lambda: {'refresh': 'shared'})
    monkeypatch.setattr(Country, 'updated_ids', property(lambda self: None))
    country = Country('Malawi', preload_panel_ids=False)
    return lambda: country.derivation_inputs(WILDCARD, '2024-25').reset_index()


def test_perennial_wildcard_replay_has_one_native_q_line_per_attachment(modern_crop, perennial_inputs):
    files, calls, build = modern_crop
    _with_perennials(files)
    tree = build().reset_index()
    served = tree.loc[tree['Derivation'].eq(WILDCARD), ['t', 'i', 'crop', 'u']].copy()
    calls.clear()
    inputs = perennial_inputs()
    assert len(inputs) == len(served) == 3
    assert len(calls) == 6 and not any('ag_mod_g' in p or 'ag_mod_i' in p for p in calls)
    assert set(inputs['module']) == {'Q'} and set(inputs['half']) == {'xs'}
    assert set(inputs['ag_q02b_oth'].dropna()) == {'BASKET (BAMBOO)'}
    keys = ['t', 'i', 'crop', 'u']
    assert pd.MultiIndex.from_frame(inputs[keys]).sort_values().equals(
        pd.MultiIndex.from_frame(served[keys]).sort_values())


def test_repeated_p_lines_consolidate_before_one_to_one_q_matching(modern_crop, perennial_inputs):
    files, _, build = modern_crop
    rainy = build().reset_index()
    p = _p('case_id', 'ag_p0c', [
        ('xs', 'a', 100, 6, 13, 'BASKET (DENGU)'),
        ('xs', 'a', 100, 4, 11, None),
        ('xs', 'a', 100, 4, 11, None),   # Even identical fixture lines are operands.
        ('xs', 'a', 100, None, 11, None),
        ('xs', 'a', 100, 3, 1, None),    # The same native key in another unit.
        ('xs', 'a', 21, 0, 1, None),
        ('xs', 'a', 21, None, 1, None),
        ('xs', 'a', 1800, 4, 1, None),
        ('xs', 'a', 1800, 5, 1, None),
        ('xs', 'b', 1800, 7, 1, None),   # A second plot rules out Q attachment.
        ('xs', 'a', 1900, None, None, None),
        ('xs', 'a', 1900, None, None, None),
        ('shared', 'a', 100, 6, 1, None),
        ('shared', 'a', 1, 9, 1, None),  # An alias shares label/code for matching only.
    ])
    p['ag_p06c'] = p['ag_p06c'].astype('Int64')
    p.loc[:3, 'ag_p06c'] = [pd.NA, 7, 7, 9]
    p.loc[:3, 'ag_p09_1'] = [1, 2, 2, 1]  # Fresh/Dry is not a condition key.
    files[XS + 'ag_mod_p.dta'] = p
    files[PN + 'ag_mod_p_24.dta'] = _p('y5_hhid', 'crop_code', [
        ('retained', 'a', 100, 8, 1, None),
        ('retained', 'a', 100, 2, 1, None),
    ])
    files[XS + 'ag_mod_q.dta'] = _q('case_id', [
        ('xs', 1, None, 101, 13, 'BASKET (BAMBOO)'),
        ('xs', 18, 3, None, 1, None),
        ('xs', 1800, 1, 103, 1, None),
        ('xs', 1900, None, 104, None, None),
        ('shared', 1, 2, 105, 1, None),
    ])
    files[PN + 'ag_mod_q_24.dta'] = _q('y5_hhid', [('retained', 1, 0, 106, 1, None)])

    rows = build().reset_index()
    rainy_with_trees = rows.loc[~rows['perennial']].reset_index(drop=True)
    rainy_with_trees.attrs.pop('perennial_crop_production')
    pd.testing.assert_frame_equal(rainy_with_trees, rainy, check_exact=True)
    assert rainy_with_trees.attrs == rainy.attrs
    tree = rows.loc[rows['perennial']]
    assert not tree.duplicated(GRAIN).any()
    assert tree['condition'].eq('unknown_condition').all()
    p = tree.loc[tree['production_obs'].str.startswith('reported:P:')]
    assert len(p) == 9
    assert p['Quantity'].isna().sum() == 1
    assert p.loc[p['Quantity'].notna()].set_index(
        ['i', 'plot_id', 'production_obs', 'u'])['Quantity'].to_dict() == {
        ('cs-24-xs', 'g1_a', 'reported:P:100', 'Basket (Dengu)'): 14,
        ('cs-24-xs', 'g1_a', 'reported:P:100', 'Kilogramme'): 3,
        ('cs-24-xs', 'g1_a', 'reported:P:21', 'Kilogramme'): 0,
        ('cs-24-xs', 'g1_a', 'reported:P:1800', 'Kilogramme'): 9,
        ('cs-24-xs', 'g1_b', 'reported:P:1800', 'Kilogramme'): 7,
        ('cs-24-shared', 'g1_a', 'reported:P:100', 'Kilogramme'): 6,
        ('cs-24-shared', 'g1_a', 'reported:P:1', 'Kilogramme'): 9,
        ('retained', 'g1_a', 'reported:P:100', 'Kilogramme'): 10,
    }
    assert p.loc[p['u'].eq('Basket (Dengu)'), 'harvest_month'].tolist() == [7]
    assert p.loc[p['Quantity'].isna(), 'production_obs'].tolist() == ['reported:P:1900']
    attached = p.loc[p['Derivation'].eq(WILDCARD)]
    assert len(attached) == 4
    assert sorted(attached['Value_sold'].dropna().tolist()) == [101, 104, 106]
    assert sorted(attached['Quantity_sold'].dropna().tolist()) == [0, 3]
    assert attached['Condition_sold'].eq('unshelled').all()
    farm = tree.loc[tree['plot_id'].eq('Farm-level')]
    assert sorted(farm['Value_sold'].tolist()) == [103, 105]
    assert farm['Derivation'].isna().all()

    inputs = perennial_inputs()
    key = ['t', 'i', 'crop', 'u']
    assert len(inputs) == len(attached)
    matches = attached.merge(inputs, on=key, validate='1:1')
    assert len(matches) == len(attached)
    for served, native in [('Quantity_sold', 'ag_q02a'), ('Value_sold', 'ag_q03')]:
        pd.testing.assert_series_equal(matches[served].astype('Float64'),
                                       matches[native].astype('Float64'), check_names=False)


def test_historical_perennial_wildcard_replay_still_reads_own_wave(monkeypatch):
    root = MALAWI / '2013-14/Data'
    files = {
        'AG_MOD_G_13.dta': _g('y2_hhid', [('legacy', 'a', 2, 2, 1)]).rename(
            columns={'plotid': 'ag_g00', 'crop_code': 'ag_g0b'}),
        'AG_MOD_P_13.dta': _p('y2_hhid', 'ag_p0c', [
            ('legacy', 'a', 1, 7, 1, None), ('legacy', 'a', 1, 11, 1, None),
        ]).rename(columns={'plotid': 'ag_p00'}).drop(columns='ag_p09_1'),  # not asked in 2013-14
        'AG_MOD_I_13.dta': _i('y2_hhid', [('legacy', 2, 0, 0, 1)]).rename(
            columns={'crop_code': 'ag_i0b'}),
        'AG_MOD_Q_13.dta': _q('y2_hhid', [('legacy', 1, 3, 42, 1, None)]).rename(
            columns={'crop_code': 'ag_q0b'}),
    }
    calls = []

    def read(path, *, convert_categoricals=None, categories_only=False):
        if categories_only:      # GH #2193 label read; 2013-14's P carries no ag_p09_1
            return {}
        assert convert_categoricals is False
        name = Path(path).relative_to(root).as_posix()
        calls.append(name)
        return files[name].copy()

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(Country, 'updated_ids', property(lambda self: None))
    country = Country('Malawi', preload_panel_ids=False)
    inputs = country.derivation_inputs(WILDCARD, '2013-14').reset_index()
    assert calls == list(files)
    cols = ['t', 'i', 'crop', 'u', 'module', 'half', 'ag_q0b', 'ag_q02a', 'ag_q03']
    assert list(inputs[cols].itertuples(index=False, name=None)) == [
        ('2013-14', 'legacy', 'Cassava', 'Kilogramme', 'Q', 'full', 1, 3, 42),
    ]


@pytest.mark.parametrize('defect', ['missing-key', 'changed-quantity', 'blank-to-zero'])
def test_modern_p_projection_refuses_assembly_loss(modern_crop, monkeypatch, defect):
    files, _, build = modern_crop
    _with_perennials(files)
    assemble = build.__globals__['assemble_crop_production']

    def simulate_loss(*args, **kwargs):
        rows = assemble(*args, **kwargs)
        if not kwargs.get('preserve_attached_sale_masks'):
            return rows
        p = rows['production_obs'].str.startswith('reported:P:')
        if defect == 'missing-key':
            return rows.iloc[1:]
        if defect == 'changed-quantity':
            rows.loc[p & rows['Quantity'].notna(), 'Quantity'] += 1
        else:
            rows.loc[p & rows['Quantity'].isna(), 'Quantity'] = 0
        return rows

    monkeypatch.setitem(build.__globals__, 'assemble_crop_production', simulate_loss)
    with pytest.raises(ValueError, match='changed the consolidated P keys or amounts'):
        build()


def _with_unit_pair(files, p_unit, q_unit):
    files[XS + 'ag_mod_p.dta'] = _p('case_id', 'ag_p0c', [
        ('xs', 'a', 100, 6, p_unit, None),
    ])
    files[XS + 'ag_mod_q.dta'] = _q('case_id', [
        ('xs', 1, 3, 40, q_unit, None),
    ])


@pytest.mark.parametrize(('p_unit', 'q_unit', 'side', 'field'), [
    (91, 92, 'P', 'ag_p09b'),  # Different reported codes cannot meet as two blanks.
    (91, None, 'P', 'ag_p09b'),
    (None, 92, 'Q', 'ag_q02b'),
    (1, 92, 'Q', 'ag_q02b'),   # Also refuse to serve an unadmitted code on Farm-level.
])
def test_unadmitted_perennial_units_fail_before_matching(
        modern_crop, perennial_inputs, p_unit, q_unit, side, field):
    files, _, build = modern_crop
    _with_unit_pair(files, p_unit, q_unit)
    message = rf'Module {side} \(xs\).*unadmitted reported unit code.*{field}'
    for load in (build, perennial_inputs):
        with pytest.raises(ValueError, match=message):
            load()


@pytest.mark.parametrize(('module', 'columns'), [
    ('p', ('ag_p09b',)),
    ('p', ('ag_p09b_oth',)),
    ('p', ('ag_p09b', 'ag_p09b_oth')),
    ('q', ('ag_q02b',)),
    ('q', ('ag_q02b_oth',)),
    ('q', ('ag_q02b', 'ag_q02b_oth')),
])
def test_missing_perennial_unit_columns_are_not_blank_answers(
        modern_crop, perennial_inputs, module, columns):
    files, _, build = modern_crop
    _with_unit_pair(files, 1, 1)
    path = XS + f'ag_mod_{module}.dta'
    files[path] = files[path].drop(columns=list(columns))
    message = rf'Module {module.upper()} \(xs\).*missing required source columns: {", ".join(columns)}'
    for load in (build, perennial_inputs):
        with pytest.raises(ValueError, match=message):
            load()


def test_genuinely_blank_perennial_units_keep_the_named_wildcard(modern_crop, perennial_inputs):
    files, _, build = modern_crop
    _with_unit_pair(files, None, None)
    rows = build().reset_index()
    tree = rows.loc[rows['perennial']]
    assert tree['plot_id'].tolist() == ['g1_a']
    assert tree['Derivation'].tolist() == [WILDCARD]
    assert tree[['u', 'Unit_sold']].isna().all().all()
    assert tree['Quantity_sold'].tolist() == [3]
    assert tree['Value_sold'].tolist() == [40]
    inputs = perennial_inputs()
    assert inputs['i'].tolist() == ['cs-24-xs']
    assert inputs[['u', 'ag_q02b']].isna().all().all()


@pytest.mark.parametrize(('case', 'error'), [
    ('p-code', 'harvest amount without a crop code'),
    ('p-unmapped', 'unlabelled harvest record'),
    ('q-code', 'missing or repeated positive sale key'),
    ('q-duplicate', 'missing or repeated positive sale key'),
    ('q-alias', 'unlabelled or nonunique normalized crop'),
    ('q-route', 'positive record without Sale Yes'),
])
def test_perennial_source_contract_refuses_unresolved_rows(modern_crop, case, error):
    files, _, build = modern_crop
    _with_perennials(files)
    p = files[XS + 'ag_mod_p.dta']
    q = files[XS + 'ag_mod_q.dta']
    if case == 'p-code':
        p.loc[1, 'ag_p0c'] = None  # A reported zero is still an answer.
    elif case == 'p-unmapped':
        p.loc[0, 'ag_p0c'] = 98765
    elif case == 'q-code':
        q.loc[0, 'crop_code'] = None
    elif case == 'q-duplicate':
        q.loc[1, 'crop_code'] = 1
    elif case == 'q-alias':
        q.loc[1, 'crop_code'] = 100
    else:
        q.loc[1, 'ag_q01'] = 2
    with pytest.raises(ValueError, match=error):
        build()


def test_perennial_without_coded_p_keeps_the_q_record(modern_crop):
    files, _, build = modern_crop
    files[XS + 'ag_mod_p.dta'] = _p('case_id', 'ag_p0c', [
        ('xs', None, None, None, None, None),
    ])
    files[PN + 'ag_mod_q_24.dta'] = _q('y5_hhid', [
        ('retained', 1, 30, None, 2, None),
    ])
    with pytest.warns(UserWarning, match='without a crop code or harvest amount'):
        rows = build().reset_index()
    tree = rows.loc[rows['perennial']]
    assert len(tree) == 1
    row = tree.iloc[0]
    assert (row['plot_id'], row['production_obs']) == ('Farm-level', 'reported:Q:1')
    assert row['Quantity_sold'] == 30 and row['Unit_sold'] == '50 kg Bag'
    assert pd.isna(row['Value_sold']) and pd.isna(row['Derivation'])


def test_perennial_rows_and_blank_amounts_reach_country_and_feature(modern_crop, monkeypatch, tmp_path):
    files, _, build = modern_crop
    _with_perennials(files)
    path = XS + 'ag_mod_p.dta'
    repeat = files[path].iloc[:1].assign(ag_p09a=2)
    files[path] = pd.concat([files[path], repeat], ignore_index=True)
    source = build()
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))

    # Substitute only the script producer in the ordinary Country wave walk.
    # Every other wave or read would indicate an unintended dependency.
    def grab_data(self, request, *, _with_origin=False):
        assert (self.name, request) == ('Malawi/2024-25', 'crop_production')
        return (source.copy(), 'parquet') if _with_origin else source.copy()

    monkeypatch.setattr(Wave, 'grab_data', grab_data)
    sample = pd.DataFrame({'t': '2024-25', 'i': source.index.unique('i'),
                           'v': 'invented-v'}).set_index(['t', 'i'])
    monkeypatch.setattr(Country, 'sample', lambda self: sample, raising=False)
    country = Country('Malawi', preload_panel_ids=False).crop_production(waves=['2024-25'])
    feature = Feature('crop_production')(['Malawi'], currency=None, waves=['2024-25'])
    assert list(country.index.names) == ['i', 't', 'v', *GRAIN[2:]]
    assert list(feature.index.names) == ['country', *_canonical_index_levels('crop_production')]
    assert feature.index.unique('country').tolist() == ['Malawi']
    assert feature.index.unique('season').tolist() == ['unknown_season']
    assert country.index.is_unique and feature.index.is_unique
    projected = (feature.droplevel(['country', 'season']).rename_axis(index={'j': 'crop'})
                 .reorder_levels(country.index.names))
    cols = ['Quantity', 'Quantity_sold', 'Value_sold', 'Unit_sold', 'Condition_sold', 'Derivation']
    pd.testing.assert_frame_equal(country[cols].sort_index(), projected[cols].sort_index())
    cassava = country.loc[('cs-24-xs', '2024-25', 'invented-v', 'g1_a', 'Cassava',
                           'Basket (Dengu)', 'unknown_condition', 'reported:P:100')]
    assert cassava['Quantity'] == 8
    assert cassava['Value_sold'] == 100 and cassava['Derivation'] == WILDCARD
    assert pd.isna(cassava['Quantity_sold'])


@pytest.mark.skipif(shutil.which('make') is None, reason='GNU Make unavailable')
def test_only_modern_wave_reacts_to_new_p_q_sidecars(tmp_path):
    targets = []
    for wave in ('2019-20', '2024-25'):
        target = tmp_path / 'Malawi' / wave / '_/crop_production.parquet'
        target.parent.mkdir(parents=True)
        target.touch()
        os.utime(target, (2_000_000_000, 2_000_000_000))
        targets.append(str(target))
    base = ['make', '-n', f'LSMS_DATA_ROOT={tmp_path}']
    cwd = MALAWI / '_'
    plain = subprocess.run(base + targets, cwd=cwd, capture_output=True, check=True, text=True)
    assert 'python crop_production.py' not in plain.stdout
    paths = [p for p in SOURCE_PATHS if '/ag_mod_p' in p or '/ag_mod_q' in p]
    assert len(paths) == 4
    for path in sorted(paths):
        token = path.replace('../Data/', '../2024-25/Data/') + '.dvc'
        edited = subprocess.run(base + ['-W', token] + targets,
                                cwd=cwd, capture_output=True, check=True, text=True)
        assert 'cd ../2024-25/_/ && python crop_production.py' in edited.stdout
        assert 'cd ../2019-20/_/ && python crop_production.py' not in edited.stdout

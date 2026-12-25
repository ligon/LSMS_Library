"""Generated controls for the modern rainy D/G/H/F/E scope and #1174 replay."""
from pathlib import Path
import runpy
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import Country, Feature, local_tools
from lsms_library.country import Wave
from lsms_library.derivations import _resolve_module
from lsms_library.feature import _canonical_index_levels


MALAWI = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi'
WAVE = '2024-25'
DRIVER = MALAWI / WAVE / '_/plot_inputs.py'
DELETION = 'Malawi::plot_inputs::seed-line-no-payload'
XS = 'Cross_Sectional'
PN = 'Panel'
SOURCE_PATHS = {
    f'{half}/{file}{suffix}.dta'
    for half, suffix in ((XS, ''), (PN, '_24'))
    for file in ('hh_mod_a_filt', 'ag_mod_d', 'ag_mod_g', 'ag_mod_h', 'ag_mod_f', 'ag_mod_e2')
}
GRAIN = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']


def _d(key, records):
    return pd.DataFrame(records, columns=[key, 'ag_d38', 'ag_d39d']).assign(
        gardenid='g1', plotid='a', ag_d36=1, ag_d37a=None, ag_d37b=10,
        ag_d39a=2, ag_d39b=500, ag_d39c=5, ag_d39f=2, ag_d39g=4,
        ag_d39h=999, ag_d39i=3, ag_d39j=7, ag_d40=1, ag_d41a=7,
        ag_d41b=0, ag_d41c=8, ag_d41d=1, ag_d41e=8, ag_d41f=2,
        ag_d41g=9, ag_d20b_oth='COW PEAS',
    )


def _g(key, records):
    fields = [key, 'plotid', 'crop_code', 'ag_g04a', 'ag_g0f']
    return pd.DataFrame(records, columns=fields).assign(
        gardenid='g1', ag_g04b=5, ag_g04_1a__1=1, ag_g04b_oth='NOT A CODEBOOK',
    )


def _h(key, records):
    fields = [key, 'crop_code', 'ag_h07a', 'ag_h10', 'ag_h37', 'ag_h38a']
    return pd.DataFrame(records, columns=fields).assign(
        ag_h07b=5, ag_h38b=2, ag_h09=9999, ag_h40=8888,
        ag_h07_1a=3, ag_h07_1b=4, ag_h06a=5, ag_h14a=2,
        ag_h16a=77, ag_h16b=5, ag_h19=78, ag_h26a=79, ag_h26b=5, ag_h29=80,
        ag_h34=1, ag_h35__0=3, ag_h36a=81, ag_h36b=5, ag_h38b_oth='DO NOT EXPORT',
    )


def _f(key, records):
    fields = [key, 'ag_f0c', 'ag_f04', 'ag_f07a', 'ag_f07b', 'ag_f10']
    return pd.DataFrame(records, columns=fields).assign(ag_f03=2, ag_f09=9999, ag_f12=8888)


def _e(key, records):
    return pd.DataFrame(records, columns=[key, 'input_id', 'ag_e08a', 'ag_e08b', 'ag_e15']).assign(
        ag_e14=9999, ag_e15_1=8888)


@pytest.fixture
def modern_plot(monkeypatch):
    from lsms_library.countries.Malawi._ import malawi

    xs_cases = ['shared', 'zero', 'local', 'buy', 'gift', 'ambiguous', 'other-code',
                'unknown-plot', 'cost-only']
    files = {
        f'{XS}/hh_mod_a_filt.dta': pd.DataFrame({'case_id': xs_cases}),
        f'{PN}/hh_mod_a_filt_24.dta': pd.DataFrame({
            'y5_hhid': ['retained-first', 'refresh', 'retained-last'],
            'y4_hhid': ['old-first', '', 'old-last'],
            'case_id': ['zero', 'shared', 'previous'],
        }),
        f'{XS}/ag_mod_d.dta': _d('case_id', [('shared', 1, None)]),
        f'{PN}/ag_mod_d_24.dta': _d('y5_hhid', [('retained-first', 2, 0), ('refresh', 1, 999)]),
        f'{XS}/ag_mod_g.dta': _g('case_id', [
            ('shared', 'a', 50, None, None), ('zero', 'a', 48, 0, None),
            ('local', 'a', 49, None, 1), ('buy', 'a', 50, None, None),
            ('gift', 'a', 1, None, None), ('ambiguous', 'a', 1, 1, None),
            ('ambiguous', None, 1, None, None), ('other-code', 'a', 2, None, None),
            ('unknown-plot', None, 1, None, None),
        ]),
        f'{PN}/ag_mod_g_24.dta': _g('y5_hhid', [
            ('retained-first', 'a', 50, 3, None), ('refresh', 'a', 50, 999, 2),
            ('retained-last', 'a', 50, None, None),
        ]),
        f'{XS}/ag_mod_h.dta': _h('case_id', [
            ('buy', 50, 0, 8, None, None), ('gift', 1, None, None, 2, 2),
            ('ambiguous', 1, 7, 12, None, None), ('other-code', 1, 3, 16, None, None),
            ('unknown-plot', 1, 7, 14, None, None), ('cost-only', 48, 7, 0, 1, None),
        ]),
        f'{PN}/ag_mod_h_24.dta': _h('y5_hhid', [
            ('retained-first', 50, 4, -20, None, 5), ('refresh', 50, 999, 999, 1, 999),
            ('retained-last', 50, None, None, None, None),
        ]),
        f'{XS}/ag_mod_f.dta': _f('case_id', [
            ('shared', 4, 1, 50, 2, 900), ('zero', 0, 2, None, None, None)]),
        f'{PN}/ag_mod_f_24.dta': _f('y5_hhid', [
            ('refresh', 4, 1, 999, 2, 999), ('retained-last', 7, 1, 100, 9, 0)]),
        f'{XS}/ag_mod_e2.dta': _e('case_id', [('shared', 1, 50, 2, 15000), ('zero', 24, 5, 2, 100)]),
        f'{PN}/ag_mod_e2_24.dta': _e('y5_hhid', [('refresh', 1, 999, 2, 999), ('retained-last', 20, 5, 2, 0)]),
    }
    # An integer offset index is not a release-row position.
    for frame in files.values():
        frame.index += 30
    files[f'{PN}/ag_mod_d_24.dta'].loc[30, 'ag_d40'] = 2
    calls = []

    def read(path, **kwargs):
        key = Path(path).resolve().relative_to(MALAWI / WAVE / 'Data').as_posix()
        assert kwargs.get('convert_categoricals') is False or (
            key == f'{PN}/hh_mod_a_filt_24.dta' and not kwargs)
        calls.append(key)
        return files[key].copy(deep=True)

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setitem(sys.modules, 'malawi', malawi)
    monkeypatch.setattr(Country, 'updated_ids', property(lambda self: None))
    malawi._ihps24_refreshed.cache_clear()
    _resolve_module.cache_clear()
    try:
        yield files, calls
    finally:
        malawi._ihps24_refreshed.cache_clear()
        _resolve_module.cache_clear()


def _write_capture(monkeypatch):
    writes = []

    def take(frame, filename):
        assert filename == 'plot_inputs.parquet'
        writes.append(frame.copy(deep=True))

    monkeypatch.setattr(local_tools, 'to_parquet', take)
    runpy.run_path(str(DRIVER), run_name='__main__')
    [written] = writes
    assert list(written.index.names) == GRAIN and written.index.is_unique
    return written


def test_owned_wave_writer_seed_and_input_semantics(modern_plot, monkeypatch):
    _, calls = modern_plot
    written = _write_capture(monkeypatch)
    assert set(calls) == SOURCE_PATHS and len(calls) == 13  # cover bridge independently confirms Panel
    rows = written.reset_index()
    assert 'refresh' not in set(rows.i)
    assert not rows.Quantity.eq(999).any()
    assert not rows.Acquisition_quantity.eq(999).any()

    # Module F (#2395): the refreshed household's copy is not served, and positions are the file's.
    f = rows[rows.Carrier_role.eq('reported_F_purchase').fillna(False)]
    assert f[['i', 'input', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased']].values.tolist() == [
        ['cs-24-shared', 'Urea Fertilizer', 50, 'Kilogramme', 900],
        ['retained-last', 'Insecticide', 100, 'Milliliter', 0]]
    assert f.input_obs.str.extract(r':(\d+/field:\w+)$')[0].tolist() == ['0/field:ag_f07a', '1/field:ag_f07a']
    # Module E: the same, on rows of its own; 24, "any other input", names none.
    e = rows[rows.Carrier_role.eq('reported_E_coupon_purchase').fillna(False)]
    assert e[['i', 'input', 'crop', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased']].values.tolist() == [
        ['cs-24-shared', 'NPK 23:21:0+4S Fertilizer', '(not crop-specific)', 50, 'Kilogramme', 15000],
        ['retained-last', 'Seed', 'Rice', 5, 'Kilogramme', 0]]
    assert e.input_obs.str.extract(r':(\d+/field:\w+)$')[0].tolist() == ['0/field:ag_e08a', '1/field:ag_e08a']
    rows = rows.drop(f.index.union(e.index))
    d = rows[rows.input.ne('Seed')].set_index(['i', 'input'])
    xs = d.loc['cs-24-shared']
    assert pd.isna(xs.loc['DAP Fertilizer', 'Quantity'])
    assert bool(xs.loc['DAP Fertilizer', 'Applied'])
    # A stated D39f No is not a new gate on its typed second slot.
    assert xs.loc['Urea Fertilizer', 'Quantity'] == 7
    assert xs.loc['Urea Fertilizer', 'u'] == 'Kilogramme'
    assert xs.loc['Insecticide', 'Quantity'] == 0 and xs.loc['Insecticide', 'u'] == 'Liter'
    assert xs.loc['Herbicide', 'Quantity'] == 2 and xs.loc['Herbicide', 'u'] == 'Milliliter'
    assert pd.isna(xs.loc['Organic Fertilizer', 'Quantity'])
    assert bool(xs.loc['Organic Fertilizer', 'Applied'])
    assert d.loc[('retained-first', 'DAP Fertilizer'), 'Quantity'] == 0
    assert not bool(d.loc[('retained-first', 'DAP Fertilizer'), 'Applied'])
    assert ('retained-first', 'Insecticide') not in d.index
    assert set(d.crop) == {'(not crop-specific)'}

    g = rows[rows.input.eq('Seed') & rows.Carrier_role.isna()].set_index('i')
    assert len(g) == 11 and g.Quantity.isna().sum() == 8
    assert g.loc['cs-24-zero', 'crop'] == 'Other (Specify) 1'
    assert g.loc['cs-24-zero', 'Quantity'] == 0 and g.loc['cs-24-zero', 'u'] == '3.7 kg Bag'
    assert g.loc['cs-24-local', 'crop'] == 'Other (Specify) 2'
    assert not bool(g.loc['cs-24-local', 'Improved'])
    assert g.loc['cs-24-buy', 'crop'] == 'Cowpea (Khobwe)'
    assert pd.isna(g.loc['cs-24-buy', 'Quantity'])
    assert g.loc['cs-24-buy', 'Quantity_purchased'] == 0
    assert g.loc['cs-24-buy', 'Unit_purchased'] == '3.7 kg Bag'
    assert g.loc['cs-24-gift', 'Quantity_received_as_gift'] == 2
    assert not bool(g.loc['cs-24-gift', 'Received_as_gift'])
    assert g.loc[['cs-24-ambiguous', 'cs-24-other-code', 'cs-24-unknown-plot'],
                 'Quantity_purchased'].isna().all()
    assert g.loc['cs-24-unknown-plot', 'plot_id'] == 'unknown_plot'
    assert g.loc[['retained-first', 'retained-last'], 'input_obs'].str.rsplit(':', n=1).str[-1].tolist() == ['0', '2']
    assert rows['Derivation'].isna().all()

    h = rows[rows.Carrier_role.eq('reported_H_component')]
    assert len(h) == 8 and h.plot_id.eq('Farm-level').all()
    assert h[h.i.eq('cs-24-cost-only')][['Acquisition_quantity', 'Value_purchased']].values.tolist() == [[7, 0]]
    assert set(h.Acquisition_kind) == {'purchase:first', 'gift'}
    assert list(h[h.i.eq('retained-first')].Acquisition_value.dropna()) == [-20]
    assert h[['Quantity', 'Applied', 'Purchased', 'Quantity_purchased',
              'Quantity_received_as_gift']].isna().all().all()
    assert set(h.Source_half) == {XS, PN}
    assert set(h[h.Source_half.eq(PN)].Source_row) == {0}
    assert set(h[h.Source_half.eq(PN)].crop) == {'Cowpea (Khobwe)'}
    assert {c for c in rows if c.startswith('ag_h')} == {
        'ag_h07a', 'ag_h07b', 'ag_h10', 'ag_h37', 'ag_h38a', 'ag_h38b'}


def test_modern_registry_discloses_exact_public_missing_seed_lines(modern_plot, monkeypatch, tmp_path):
    from lsms_library.paths import data_root

    # The generated Wave must feed both public calls, even in a native run
    # with a full-coverage Malawi Country parquet already on disk.
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'managed'))
    data_root.cache_clear()
    _, calls = modern_plot
    in_wave = _write_capture(monkeypatch)
    calls.clear()
    country = Country('Malawi', preload_panel_ids=False)
    disclosed = country.derivation_inputs(DELETION, wave=WAVE)
    assert set(calls) == SOURCE_PATHS and len(calls) == 12
    assert len(disclosed) == 5 and disclosed.index.is_unique
    expected = {'cs-24-shared', 'cs-24-ambiguous', 'cs-24-other-code',
                'cs-24-unknown-plot', 'retained-last'}
    assert set(disclosed.index.get_level_values('i')) == expected
    assert 'ag_g04b_oth' not in disclosed and 'ag_g04_1a__1' not in disclosed
    assert disclosed.loc[disclosed['source'].str.startswith(f'Data/{PN}/')].index[0][-1].endswith(':2')

    def grab(self, request, *, _with_origin=False):
        assert (self.name, request) == (f'Malawi/{WAVE}', 'plot_inputs')
        return (in_wave.copy(), 'parquet') if _with_origin else in_wave.copy()

    monkeypatch.setattr(Wave, 'grab_data', grab)
    sample = pd.DataFrame({'t': WAVE, 'i': in_wave.index.unique('i'), 'v': 'invented-v'}).set_index(['t', 'i'])
    monkeypatch.setattr(Country, 'sample', lambda self: sample, raising=False)
    served = country.plot_inputs(waves=[WAVE])
    pooled = Feature('plot_inputs')(['Malawi'], currency=None, waves=[WAVE])
    gone = set(in_wave.index.get_level_values('input_obs')) - set(served.index.get_level_values('input_obs'))
    assert gone == set(disclosed.index.get_level_values('input_obs'))
    assert set(pooled.index.get_level_values('input_obs')) == set(served.index.get_level_values('input_obs'))
    assert list(pooled.index.names) == ['country', *_canonical_index_levels('plot_inputs')]
    assert served.index.is_unique and pooled.index.is_unique


@pytest.mark.parametrize('defect,match', [
    ('omit-column', 'missing required source columns'),
    # The shared cover helpers name this table, not crop_production (MW24 N3).
    ('orphan', 'plot_inputs has a record outside its own cover'),
    ('missing-partner', 'plot_inputs has an invalid refreshment cover bridge'),
])
def test_modern_plot_inputs_refuses_shape_or_ownership_drift(modern_plot, defect, match):
    files, _ = modern_plot
    if defect == 'omit-column':
        files[f'{PN}/ag_mod_h_24.dta'].drop(columns='ag_h10', inplace=True)
    elif defect == 'orphan':
        files[f'{PN}/ag_mod_g_24.dta'].iloc[0, 0] = 'not-in-own-cover'
    else:
        files[f'{XS}/hh_mod_a_filt.dta'].loc[30, 'case_id'] = 'new-other-household'
    run = runpy.run_path(str(DRIVER))
    with pytest.raises(ValueError, match=match):
        run['build_plot_inputs']()


def test_modern_plot_input_sources_are_declared_and_country_make_reaches_driver(tmp_path):
    literal = {f'../Data/{path}' for path in SOURCE_PATHS}
    assert set(local_tools.scan_script_data_refs(DRIVER)) == literal | {'plot_inputs.parquet'}
    country = Country('Malawi', preload_panel_ids=False)
    assert 'plot_inputs' in country[WAVE].data_scheme
    _, make_paths = country._make_declared_inputs('plot_inputs', _with_sources=True)
    exact = {MALAWI / WAVE / 'Data' / path for path in SOURCE_PATHS}
    assert exact <= {path.resolve() for path in make_paths}
    assert all(path.with_suffix('.dta.dvc').is_file() for path in exact)
    makefile = MALAWI / '_/Makefile'
    decl = makefile.read_text().split('inputs_2024_sidecars :=', 1)[1].split('\n$(')[0]
    assert {word for word in decl.split() if word.endswith('.dvc')} == {
        f'../{WAVE}/Data/{path}.dvc' for path in SOURCE_PATHS
    }
    if shutil.which('make') is None:
        return
    target = tmp_path / 'Malawi' / 'var' / 'plot_inputs.parquet'
    recipe = subprocess.run(
        ['make', '-n', f'LSMS_DATA_ROOT={tmp_path}', str(target)],
        cwd=makefile.parent, capture_output=True, text=True, check=True).stdout
    for wave in ('2010-11', '2013-14', '2016-17', '2019-20', WAVE):
        assert f'(cd ../{wave}/_/ && python plot_inputs.py)' in recipe
    assert recipe.rstrip().endswith('\npython plot_inputs.py')
    assert not target.exists()

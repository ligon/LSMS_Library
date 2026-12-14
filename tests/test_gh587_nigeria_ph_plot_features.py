"""Own PH cards/routing and actual script→writer→country compiler, invented data.

No native/parser/table API is called. Script getter leaves return invented
frames; the real sanctioned writer and existing country concatenator are used.
W1-W3 keep every PH record; W4 keeps only its fresh GPS measurements (issue
1899), never the previous-visit preloads.
"""
import ast
from copy import deepcopy
import hashlib
from pathlib import Path
import runpy
import sys

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.countries.Nigeria._ import nigeria
from lsms_library.countries.Nigeria._ import nigeria_ph_plot_features as ph
from lsms_library import local_tools
from lsms_library.paths import data_root
from tests.test_gh1196_parquet_index_policy import _exact

ROOT = Path(__file__).resolve().parents[1]
NIGERIA = ROOT / 'lsms_library/countries/Nigeria'
FOLDERS = ('2010-11', '2012-13', '2015-16')
MD5 = ('79dd6900d209b11330d952d5588d4ed1',
       '4eafe18762b5c2c6ef7b64c307388974',
       'a010e45cc651a983d420553e951f870d')
TIMES = ('2011Q1', '2013Q1', '2016Q1')
OLD_PP_SHA = ('1d0795acfa0bbd4341c410e96d5af4c7c68bdc194d9764481befc3aeb62889c3',
              '157f5759465a232fe79faa5da96ad3fc5e29ae2425c2ba8f587e3ca8c6e0f0ab',
              '4998beaf33e5de759395ed608ff37bdb7530e4d1d12230101fdc7767451c8b94')
W4 = '2018-19'
W4_MD5 = '403cdaf7873753d9ddcda41629c85778'
# Issue 1899 rewrote only the W4 docstring; the PP statements after it are
# the base's (4412dbc44) byte for byte.
OLD_W4_PP_BODY_SHA = 'dd8b283eb00d3251815da2291defe800193f7e908b37c120ad434e92da08f878'


@pytest.fixture(autouse=True)
def private_cache_per_case(tmp_path, monkeypatch):
    private = tmp_path / 'data'
    private.mkdir()
    monkeypatch.setenv('LSMS_DATA_DIR', str(private))
    data_root.cache_clear()
    local_tools._resolve_data_path.cache_clear()
    yield
    data_root.cache_clear()
    local_tools._resolve_data_path.cache_clear()


def invented(folder):
    spec = ph.ph_plot_source(folder)
    raw = pd.DataFrame({c: [np.nan] * 7 for c in spec['raw_columns']})
    raw.hhid = pd.Series([101, 101, 102, 102, 103, 103, 104], dtype='int32')
    raw.plotid = pd.Series([1, 2, 1, 2, 1, 2, 1], dtype='int8')
    raw[spec['estimate']] = [30., 2., 3., 4., 5., 6., np.nan]
    raw[spec['unit']] = [7., 5., 6., 8., 99., 7., np.nan]
    raw[spec['gps']] = [10000., np.nan, np.nan, np.nan, 0., 20000000., np.nan]
    raw[spec['acquire']] = [1., 2., 3., 4., 5., 99., np.nan]
    raw.sa1q3 = [1., 2., 2., np.nan, 9., 1., 2.]
    raw.sa1q4 = [np.nan, 1., 2., 9., np.nan, 2., 1.]
    if spec['other_unit']:
        raw[spec['other_unit']] = pd.array(['', 'nan', 'None', 'local unit', '', None, ''], dtype='string')
    raw.index = pd.Index([40, 10, 90, 30, 60, 20, 80], name='native_row')
    raw.attrs = {'invented': {'source': folder, 'uninterpreted': True}}
    return raw


# W4 A1 shape: (hhid, plotid, sa1q1aa listed at PP, sa1q1a measured before,
# prefilled_gps_area, sa1q1d flagged, sa1q4 access, sa1q9 measured now,
# sa1q10 reason, sa1q11 area in square metres).
W4_ROWS = [
    (201, 1, 1, 2, np.nan, 2, 1., 1., np.nan, 2500.),    # fresh, no prior area: kept
    (201, 2, 1, 1, 900., 1, 1., 1., np.nan, 1200.),      # remeasured: kept, never 900
    (202, 1, 1, 1, 700., 1, 1., 2., 1., np.nan),         # failed remeasurement
    (202, 2, 1, 1, 5000., 2, 1., np.nan, np.nan, np.nan),  # previous-visit preload only
    (203, 1, 2, 2, np.nan, 2, 2., np.nan, np.nan, np.nan),  # no area at all
    (203, 2, 1, 2, np.nan, 1, 1., 1., np.nan, 0.),       # success, zero area
    (204, 1, 1, 2, np.nan, 2, 1., 1., np.nan, 2e7),      # fresh, above the 1,000 ha cap: kept
    (204, 2, 1, 2, np.nan, 2, 1., 1., np.nan, np.nan),   # success, no area
    (205, 1, 1, 1, 333., 1, 1., 2., 4., 333.),           # failure carrying an area
]
W4_KEPT = [0, 1, 6]


def invented_w4():
    cols = ['hhid', 'plotid', 'sa1q1aa', 'sa1q1a', 'prefilled_gps_area', 'sa1q1d',
            'sa1q4', 'sa1q9', 'sa1q10', 'sa1q11']
    raw = pd.DataFrame(W4_ROWS, columns=cols)
    for col, dtype in [('hhid', 'int32'), ('plotid', 'int8'), ('sa1q1aa', 'int8'),
                       ('sa1q1a', 'int8'), ('sa1q1d', 'int8')]:
        raw[col] = raw[col].astype(dtype)
    raw['sa1q3'] = 1.
    raw['sa1q10_os'] = ''
    raw.index = pd.Index(range(90, 0, -10), name='native_row')
    raw.attrs = {'invented': {'source': W4, 'uninterpreted': True}}
    return raw


@pytest.mark.parametrize('folder,t,md5', zip(FOLDERS, TIMES, MD5))
def test_exact_own_source_and_card_binding(folder, t, md5):
    spec = ph.ph_plot_source(folder)
    assert spec['t'] == t and spec['md5'] == md5
    entry = yaml.safe_load((NIGERIA / (spec['path'] + '.dvc')).read_text(encoding='utf-8'))['outs'][0]
    assert entry['md5'] == md5 and entry['size'] == spec['bytes']
    assert set(spec['acquire_labels']) == {1, 2, 3, 4, 5}
    assert spec['acquire_labels'][5].casefold() == 'family/inheritance' if folder != FOLDERS[2] else spec['acquire_labels'][5] == '5. FAMILY/INHERITANCE'
    assert set(spec['unit_labels']) == set(range(1, 9 if folder == FOLDERS[0] else 8))
    if folder == FOLDERS[0]:
        assert spec['unit_labels'][8] == 'other specify'
    spec['unit_labels'][8] = 'poisoned'
    assert ph.ph_plot_source(folder)['unit_labels'].get(8) != 'poisoned'


@pytest.mark.parametrize('folder', FOLDERS + (W4,))
def test_positive_admission_of_actual_committed_sidecar(folder):
    spec = ph.ph_plot_source(folder)
    ph.admit_ph_plot_source(folder, NIGERIA / spec['path'])


@pytest.mark.parametrize('mutation', ['md5', 'size', 'path', 'malformed', 'wrong-source'])
def test_changed_version_or_wrong_path_refuses_before_getter(tmp_path, monkeypatch, mutation):
    folder = FOLDERS[0]
    spec = ph.ph_plot_source(folder)
    root = tmp_path / 'countries'
    target = root / 'Nigeria' / spec['path']
    target.parent.mkdir(parents=True)
    entry = {'md5': spec['md5'], 'size': spec['bytes'], 'path': target.name}
    if mutation in entry:
        entry[mutation] = 1 if mutation == 'size' else 'unreviewed'
    declaration = 'outs: []\n' if mutation == 'malformed' else yaml.safe_dump({'outs': [entry]})
    Path(str(target) + '.dvc').write_text(declaration, encoding='utf-8')
    monkeypatch.setattr(ph, 'countries_root', lambda: root)
    with pytest.raises(RuntimeError, match='source|declaration'):
        ph.admit_ph_plot_source(folder, target.with_name('other.dta') if mutation == 'wrong-source' else target)
    assert not target.exists()


@pytest.mark.parametrize('folder,t', zip(FOLDERS, TIMES))
def test_all_native_keys_order_routes_and_unknowns_survive(folder, t):
    raw = invented(folder)
    before = deepcopy(raw)
    got = ph.ph_plot_features_for_wave(folder, raw)
    _exact(raw, before)
    assert got.index.tolist() == [(t, str(h), str(p)) for h, p in zip(raw.hhid, raw.plotid)]
    assert len(got) == 7 and got.index.is_unique
    spec = ph.ph_plot_source(folder)
    for col in spec['raw_columns']:
        values = got[f'NativePH_{spec["role"]}_{col}']
        expected = raw[col].tolist()
        for actual, original in zip(values, expected):
            assert pd.isna(actual) if pd.isna(original) else actual == original
    assert got[f'NativePH_{spec["role"]}_sa1q3'].iloc[4] == 9
    assert got[f'NativePH_{spec["role"]}_sa1q4'].iloc[2] == 2
    assert got[f'NativePH_{spec["role"]}_hhid'].iloc[-1] == 104
    assert got.SoilType.isna().all() and got.Irrigated.isna().all()
    assert got.PlotSlope.isna().all() and got.TenureSystem.isna().all()


@pytest.mark.parametrize('folder', FOLDERS)
def test_free_private_use_is_not_communal_and_family_is_not_narrowed(folder):
    got = ph.ph_plot_features_for_wave(folder, invented(folder))
    spec = ph.ph_plot_source(folder)
    assert got.PHReportedAcquisition.iloc[3] == spec['acquire_labels'][4]
    assert got.PHReportedAcquisition.iloc[4] == spec['acquire_labels'][5]
    assert got.Tenure.iloc[:2].tolist() == ['owned', 'rented_in']
    # This literal source answer is also compatible with free use of a
    # privately owned plot: it cannot establish communal ownership.
    assert 'free' in got.PHReportedAcquisition.iloc[2].casefold()
    assert got[f'NativePH_{spec["role"]}_sa1q12'].iloc[2] == 3
    assert pd.isna(got.Tenure.iloc[2])
    assert got.Tenure.iloc[2:].isna().all()
    assert pd.isna(got.PHReportedAcquisition.iloc[5])
    assert got[f'NativePH_{spec["role"]}_sa1q12'].iloc[5] == 99


@pytest.mark.parametrize('folder', FOLDERS)
def test_only_existing_matching_metric_policy_and_own_other_card(folder):
    spec = ph.ph_plot_source(folder)
    got = ph.ph_plot_features_for_wave(folder, invented(folder))
    assert got.Area.iloc[0] == 1.0  # GPS wins over the estimate.
    assert got.Area.iloc[1] == 2 * nigeria.HECTARES_PER_ACRE
    assert got.Area.iloc[2] == 3.0
    assert pd.isna(got.Area.iloc[3])  # No factor for native unit8.
    # GH #1518 screens the GPS zero. Its raw answer and plot stay observable.
    assert got.index[4] == (spec['t'], '103', '1')
    assert got[f'NativePH_{spec["role"]}_{spec["gps"]}'].iloc[4] == 0.0
    assert pd.isna(got.Area.iloc[4])
    assert got.Derivation.iloc[4] == nigeria.GPS_WITHHELD_KEY
    assert got.Derivation.notna().sum() == 1
    assert pd.isna(got.Area.iloc[5])  # Existing >1000ha policy, raw retained.
    assert pd.isna(got.Area.iloc[6])
    if folder == FOLDERS[0]:
        assert got.AreaUnit.iloc[3] == got.PHReportedAreaUnit.iloc[3] == 'other specify'
        assert got.NativePH_W1_sa1q9c.iloc[3] == 'local unit'
        assert got.NativePH_W1_sa1q9c.iloc[1] == 'nan'
    else:
        assert pd.isna(got.AreaUnit.iloc[3])
        assert pd.isna(got.PHReportedAreaUnit.iloc[3])


@pytest.mark.parametrize('folder', FOLDERS)
@pytest.mark.parametrize('failure', ['missing', 'fractional', 'bool', 'duplicate', 'normalized-collision', 'missing-column'])
def test_invalid_keys_never_firstkeep_or_truncate(folder, failure):
    raw = invented(folder)
    if failure == 'missing-column':
        raw = raw.drop(columns=[ph.ph_plot_source(folder)['gps']])
    elif failure == 'duplicate':
        raw = pd.concat([raw, raw.iloc[:1]])
    elif failure == 'normalized-collision':
        raw = raw.iloc[:2].copy()
        raw.hhid = pd.array(['101', '101.0'], dtype='string')
        raw.plotid = 1
    else:
        raw.hhid = raw.hhid.astype('object')
        raw.loc[40, 'hhid'] = {'missing': None, 'fractional': .5, 'bool': True}[failure]
    before = deepcopy(raw)
    with pytest.raises((ValueError, KeyError), match='key|operand'):
        ph.ph_plot_features_for_wave(folder, raw)
    _exact(raw, before)


def test_w4_exact_own_source_binding():
    spec = ph.ph_plot_source(W4)
    assert spec['t'] == nigeria.PH_QUARTER[W4] == '2019Q1' and spec['role'] == 'W4'
    assert spec['md5'] == W4_MD5 and spec['bytes'] == 6197653
    entry = yaml.safe_load((NIGERIA / (spec['path'] + '.dvc')).read_text(encoding='utf-8'))['outs'][0]
    assert entry['md5'] == W4_MD5 and entry['size'] == spec['bytes']
    assert spec['fresh'] == {'measured': 'sa1q9', 'yes': 1, 'sqm': 'sa1q11',
                             'unit': 'square metres'}
    assert not any('prefilled' in col for col in spec['raw_columns'])
    assert '2023-24' not in ph._SOURCES  # W5 stays parked (issue 1900).


def test_w4_serves_only_fresh_gps_measurements():
    raw = invented_w4()
    before = deepcopy(raw)
    got = ph.ph_plot_features_for_wave(W4, raw)
    _exact(raw, before)
    assert got.index.tolist() == [('2019Q1', str(raw.hhid.iloc[k]), str(raw.plotid.iloc[k]))
                                  for k in W4_KEPT]
    assert got.Area.iloc[0] == 2500. / nigeria.SQM_PER_HECTARE
    assert got.Area.iloc[1] == 1200. / nigeria.SQM_PER_HECTARE
    assert pd.isna(got.Area.iloc[2])  # Existing >1000 ha policy; operand retained.
    assert got.NativePH_W4_sa1q11.iloc[2] == 2e7
    assert (got.AreaUnit == 'square metres').all()
    for col in ['Tenure', 'TenureSystem', 'SoilType', 'Irrigated', 'PlotSlope',
                'PHReportedAreaUnit', 'PHReportedAcquisition']:
        assert got[col].isna().all()
    # The 493/573 split is readable from the operands kept.
    assert got.NativePH_W4_sa1q1a.tolist() == [2, 1, 2]
    assert got.NativePH_W4_sa1q1d.tolist() == [2, 1, 2]
    assert (got.NativePH_W4_sa1q9 == 1).all()


def test_w4_never_serves_a_previous_visit_area():
    raw = invented_w4()
    got = ph.ph_plot_features_for_wave(W4, raw)
    assert not any('prefilled' in col for col in got.columns)
    preloads = set(raw.prefilled_gps_area.dropna())
    served = set((got.Area.dropna() * nigeria.SQM_PER_HECTARE).round(6))
    assert not preloads & served
    # Moving the preload moves nothing that is served.
    poisoned = raw.assign(prefilled_gps_area=raw.prefilled_gps_area * 1000 + 7)
    _exact(ph.ph_plot_features_for_wave(W4, poisoned), got)


def test_w4_validates_every_source_key_before_selecting():
    raw = invented_w4()
    dropped = raw.iloc[[3]].copy()  # a previous-visit-only row is not served
    raw = pd.concat([raw, dropped])
    with pytest.raises(ValueError, match='key'):
        ph.ph_plot_features_for_wave(W4, raw)
    raw = invented_w4().drop(columns=['sa1q1d'])
    with pytest.raises(KeyError, match='operand'):
        ph.ph_plot_features_for_wave(W4, raw)


def test_w4_serves_no_row_when_nothing_was_measured():
    raw = invented_w4().assign(sa1q9=np.nan, sa1q11=np.nan)
    got = ph.ph_plot_features_for_wave(W4, raw)
    assert got.empty and got.index.names == ['t', 'i', 'plot_id']
    assert got.Area.dtype == pd.Float64Dtype()


def _run_wave(folder, monkeypatch):
    script = NIGERIA / folder / '_/plot_features.py'
    w4 = folder == W4
    raw = invented_w4() if w4 else invented(folder)
    tree = ast.parse(script.read_text(encoding='utf-8'))
    colmap = next(n.value for n in tree.body if isinstance(n, ast.Assign)
                  and any(isinstance(t, ast.Name) and t.id == 'colmap' for t in n.targets))
    columns = {kw.arg: ast.literal_eval(kw.value) for kw in colmap.keywords}
    pp = pd.DataFrame({c: [1., 1.] for c in columns.values()})
    pp[columns['hhid']] = [501, 502]
    pp[columns['plot_id']] = [1, 1]
    pp[columns['area_gps']] = [10000., 20000.]
    pp[columns['area_unit']] = 5
    reads, writes = [], []
    original_parquet_leaf = pd.DataFrame.to_parquet

    def reader(filename, **kwargs):
        assert kwargs == {'convert_categoricals': False}
        reads.append(filename)
        return raw.copy(deep=True) if 'secta1_harvest' in filename else pp.copy(deep=True)

    def parquet_leaf(frame, filename, **kwargs):
        # Observe only after the actual script→to_parquet stack has resolved
        # its target; wrapping to_parquet itself changes that source identity.
        assert Path(filename).resolve().is_relative_to(data_root().resolve())
        writes.append(frame.copy(deep=True))
        return original_parquet_leaf(frame, filename, **kwargs)

    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, 'nigeria', nigeria)
        patch.setitem(sys.modules, 'nigeria_ph_plot_features', ph)
        patch.setattr(local_tools, 'get_dataframe', reader)
        patch.setattr(pd.DataFrame, 'to_parquet', parquet_leaf)
        patch.chdir(script.parent)
        # Production executes each wave script in a fresh interpreter.
        local_tools._resolve_data_path.cache_clear()
        runpy.run_path(str(script))
    assert sum('secta1_harvest' in name for name in reads) == 1
    assert len(reads) == 4 and len(writes) == 1
    saved = data_root() / 'Nigeria' / folder / '_/plot_features.parquet'
    assert saved.is_file() and not (script.parent / 'plot_features.parquet').exists()
    got = pd.read_parquet(saved)
    kept = W4_KEPT if w4 else range(len(raw))
    assert len(got) == 2 + len(kept) and got.index.is_unique
    pp_t = nigeria.PP_QUARTER[folder]
    assert got.loc[pp_t].index.tolist() == [('501', '1'), ('502', '1')]
    assert got.loc[pp_t, 'Area'].tolist() == [1., 2.]
    spec = ph.ph_plot_source(folder)
    assert got.loc[spec['t']].index.tolist() == [(str(raw.hhid.iloc[k]), str(raw.plotid.iloc[k]))
                                                 for k in kept]
    probe = 'sa1q11' if w4 else 'sa1q12'
    if w4:
        assert got.loc[spec['t'], 'NativePH_W4_sa1q11'].tolist() == [2500., 1200., 2e7]
    else:
        assert got.loc[spec['t'], f'NativePH_{spec["role"]}_sa1q12'].iloc[4] == 5
    assert got.loc[pp_t, f'NativePH_{spec["role"]}_{probe}'].isna().all()
    return got


@pytest.mark.parametrize('folder', FOLDERS + (W4,))
def test_actual_wave_script_writes_both_rounds_with_invented_getter_leaves(folder, monkeypatch):
    _run_wave(folder, monkeypatch)


@pytest.mark.parametrize('folder', FOLDERS + (W4,))
def test_existing_empty_pp_refusal_precedes_any_ph_getter(folder, monkeypatch):
    script = NIGERIA / folder / '_/plot_features.py'
    reads = []

    def reader(filename, **kwargs):
        reads.append(filename)
        assert 'secta1_harvest' not in filename
        return pd.DataFrame()

    monkeypatch.setitem(sys.modules, 'nigeria', nigeria)
    monkeypatch.setitem(sys.modules, 'nigeria_ph_plot_features', ph)
    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    monkeypatch.setattr(nigeria, 'plot_features_for_wave', lambda *args, **kwargs:
        pd.DataFrame(index=pd.MultiIndex.from_arrays([[], [], []], names=['t', 'i', 'plot_id'])))
    monkeypatch.chdir(script.parent)
    with pytest.raises(AssertionError, match='produced no rows'):
        runpy.run_path(str(script))
    assert len(reads) == 3
    assert not (data_root() / 'Nigeria' / folder / '_/plot_features.parquet').exists()


@pytest.mark.parametrize('folder', FOLDERS + (W4,))
def test_ph_getter_failure_never_writes_a_pp_only_partial(folder, monkeypatch):
    script = NIGERIA / folder / '_/plot_features.py'
    pp = pd.DataFrame({'Area': [1.]}, index=pd.MultiIndex.from_tuples(
        [(nigeria.PP_QUARTER[folder], '501', '1')], names=['t', 'i', 'plot_id']))
    error = OSError('invented PH source failed')
    reads, writes = [], []

    def reader(filename, **kwargs):
        reads.append(filename)
        if 'secta1_harvest' in filename:
            raise error
        return pd.DataFrame()

    monkeypatch.setitem(sys.modules, 'nigeria', nigeria)
    monkeypatch.setitem(sys.modules, 'nigeria_ph_plot_features', ph)
    monkeypatch.setattr(nigeria, 'plot_features_for_wave', lambda *a, **kw: pp.copy())
    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda *a, **kw: writes.append(a))
    monkeypatch.chdir(script.parent)
    with pytest.raises(OSError) as caught:
        runpy.run_path(str(script))
    assert caught.value is error and len(reads) == 4 and writes == []


@pytest.mark.parametrize('folder', FOLDERS)
def test_empty_ph_keeps_empty_identity_and_does_not_invent_rows(folder):
    raw = invented(folder).iloc[:0].copy()
    before = deepcopy(raw)
    got = ph.ph_plot_features_for_wave(folder, raw)
    assert got.empty and got.index.names == ['t', 'i', 'plot_id']
    assert got.index.is_unique
    assert got.Area.dtype == pd.Float64Dtype()
    _exact(raw, before)


def test_existing_country_compiler_reads_all_folders_once_and_keeps_new_ph(monkeypatch):
    frames = {folder: _run_wave(folder, monkeypatch) for folder in FOLDERS + (W4,)}
    for folder in ('2023-24',):
        frames[folder] = pd.DataFrame({'Area': pd.array([3.], dtype='Float64')},
            index=pd.MultiIndex.from_tuples([(nigeria.PP_QUARTER[folder], '801', '1')], names=['t', 'i', 'plot_id']))
    expected = pd.concat(list(frames.values()))
    reads = []
    original_writer = local_tools.to_parquet

    def reader(filename, **kwargs):
        assert kwargs == {}
        folder = Path(filename).parts[1]
        reads.append(folder)
        return frames[folder].copy(deep=True)

    monkeypatch.setitem(sys.modules, 'nigeria', nigeria)
    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    monkeypatch.setattr(local_tools, 'to_parquet', original_writer)
    monkeypatch.chdir(NIGERIA / '_')
    runpy.run_path(str(NIGERIA / '_/plot_features.py'))
    assert reads == list(nigeria.Waves)
    got = pd.read_parquet(data_root() / 'Nigeria/var/plot_features.parquet')
    oracle = data_root() / 'expected-country.parquet'
    original_writer(expected, oracle, absolute_path=True)
    _exact(got, pd.read_parquet(oracle))
    assert set(TIMES).issubset(got.index.get_level_values('t'))
    # Issue 1899: W4 serves its fresh PH measurements; W5 stays parked (issue 1900).
    assert (got.index.get_level_values('t') == '2019Q1').sum() == len(W4_KEPT)
    assert '2024Q1' not in set(got.index.get_level_values('t'))


def test_original_pp_executable_source_inverse_and_literal_ph_dependency_closure():
    for folder, sha in zip(FOLDERS, OLD_PP_SHA):
        script = NIGERIA / folder / '_/plot_features.py'
        text = script.read_text(encoding='utf-8')
        start = text.index('\n# GH587: own PH A1 records;')
        end = text.index("\nto_parquet(df, 'plot_features.parquet')", start)
        original = text[:start] + text[end:]
        assert hashlib.sha256(original.encode()).hexdigest() == sha
        refs = local_tools.scan_script_data_refs(script)
        expected = (NIGERIA / ph.ph_plot_source(folder)['path']).resolve()
        assert expected in {(script.parent / p).resolve() for p in refs}
        entry = yaml.safe_load(Path(str(expected) + '.dvc').read_text(encoding='utf-8'))['outs'][0]
        assert entry['md5'] == ph.ph_plot_source(folder)['md5']


def test_w4_pp_statements_are_unchanged_and_ph_dependency_is_literal():
    script = NIGERIA / W4 / '_/plot_features.py'
    text = script.read_text(encoding='utf-8')
    start = text.index('\n# GH587: own PH A1 records;')
    end = text.index("\nto_parquet(df, 'plot_features.parquet')", start)
    original = text[:start] + text[end:]
    body = original[original.index('"""', 3) + 3:]
    assert hashlib.sha256(body.encode()).hexdigest() == OLD_W4_PP_BODY_SHA
    refs = local_tools.scan_script_data_refs(script)
    expected = (NIGERIA / ph.ph_plot_source(W4)['path']).resolve()
    assert expected in {(script.parent / p).resolve() for p in refs}

"""GH #2101 (U9, ruled 2026-12-19) -- Uganda plot_features.MeasuredArea.

``MeasuredArea`` is the GPS parcel area alone, in hectares: NA where the
reading is blank or the > 2500-acre screen rejects it, never filled from the
farmer estimate, and a recorded zero stays zero.  ``Area`` (GPS first, the
estimate where GPS is blank, a recorded zero kept) and ``SelfReportedArea``
are unchanged.  Declared once, optional, in the canonical data_info.yml.

Tiers: synthetic builds (always run), the declarations (always run), and the
held AGSEC2A / 2B (credential gated).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import pytest
import yaml

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

HA = ug.HECTARES_PER_ACRE
COLMAP = {'hhid': 'HHID', 'parcel_id': 'parcelID', 'area_gps': 'q4', 'area_est': 'q5'}
COLUMNS = ['Area', 'AreaUnit', 'Tenure', 'TenureSystem', 'SoilType', 'Irrigated',
           'SelfReportedArea', 'MeasuredArea', 'PlotOwned', 'PlotCertificate',
           'ErosionProtection']


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2101', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC2A/2B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _build(gps, est, colmap=COLMAP, letter='A'):
    src = pd.DataFrame({'HHID': ['1013000201'] * len(est), 'parcelID': range(1, len(est) + 1),
                        'q5': est})
    if gps is not None:
        src['q4'] = gps
    a, b = (src, None) if letter == 'A' else (None, src)
    return ug.plot_features_for_wave('2011-12', a, b, colmap).reset_index(drop=True)


CASES = {
    #  name:            (gps,   est,  Area,   MeasuredArea)
    'two measures':     (2.0,   3.0,  2.0,    2.0),
    'agree':            (1.5,   1.5,  1.5,    1.5),
    'gps blank':        (None,  3.0,  3.0,    None),
    'gps zero':         (0.0,   3.0,  0.0,    0.0),
    'gps screened':     (3000., 3.0,  None,   None),
    'both blank':       (None,  None, None,   None),
}


@pytest.mark.parametrize('letter', ['A', 'B'])
@pytest.mark.parametrize('name', CASES)
def test_measured_area_is_the_gps_reading_alone(name, letter):
    gps, est, area, measured = CASES[name]
    df = _build(pd.array([gps], dtype='Float64'), pd.array([est], dtype='Float64'), letter=letter)
    got = df.loc[0, 'MeasuredArea']
    assert (pd.isna(got) if measured is None else got == pytest.approx(measured * HA)), (name, got)
    want_area = df.loc[0, 'Area']
    assert (pd.isna(want_area) if area is None else want_area == pytest.approx(area * HA)), name
    sr = df.loc[0, 'SelfReportedArea']
    assert (pd.isna(sr) if est is None else sr == pytest.approx(est * HA))
    assert str(df['MeasuredArea'].dtype) == str(df['Area'].dtype) == 'Float64'


def test_a_map_without_a_gps_column_serves_no_measurement():
    colmap = {k: v for k, v in COLMAP.items() if k != 'area_gps'}
    df = _build(pd.array([2.0], dtype='Float64'), pd.array([3.0], dtype='Float64'), colmap=colmap)
    assert df['MeasuredArea'].isna().all()
    assert df.loc[0, 'Area'] == pytest.approx(3.0 * HA)


def test_the_column_set_gains_only_measured_area():
    assert list(_build(None, pd.array([1.0], dtype='Float64')).columns) == COLUMNS
    assert list(ug.plot_features_for_wave('2011-12', None, None, COLMAP).columns) == COLUMNS


def test_declared_once_canonically_and_optional_for_uganda():
    from lsms_library import paths
    canon = yaml.safe_load((Path(paths.__file__).parent / 'data_info.yml').read_text())
    entry = canon['Columns']['plot_features']['MeasuredArea']
    assert entry['type'] == 'float' and entry['optional'] is True
    class _Loader(yaml.SafeLoader):
        pass
    _Loader.add_multi_constructor('!', lambda loader, suffix, node: None)
    scheme = yaml.load((countries_root() / 'Uganda' / '_' / 'data_scheme.yml').read_text(),
                       Loader=_Loader)
    assert scheme['Data Scheme']['plot_features']['MeasuredArea'] == {'type': 'float', 'optional': True}


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

GPS = {'2009-10': ('a2aq4', 'a2bq4'), '2010-11': ('a2aq4', 'a2bq4'),
       '2011-12': ('a2aq4', 'a2bq4'), '2013-14': ('a2aq4', 'a2bq4')}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', GPS)
def test_held_measured_area_is_the_screened_gps_column(wave):
    from lsms_library.local_tools import get_dataframe
    import ast
    script = (countries_root() / 'Uganda' / wave / '_' / 'plot_features.py').read_text()
    maps = {node.targets[0].id: {kw.arg: ast.literal_eval(kw.value) for kw in node.value.keywords}
            for node in ast.parse(script).body
            if isinstance(node, ast.Assign) and len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in ('colmap', 'colmap_2a', 'colmap_2b')}
    key_a = 'colmap_2a' if 'colmap_2a' in maps else 'colmap'   # 2013-14 names it `colmap`
    for letter, key, gps in (('A', key_a, GPS[wave][0]), ('B', 'colmap_2b', GPS[wave][1])):
        src = get_dataframe(str(countries_root() / 'Uganda' / wave / 'Data' / f'AGSEC2{letter}.dta'),
                            convert_categoricals=False)
        cm = maps[key]
        assert cm['area_gps'] == gps
        a, b = (src, None) if letter == 'A' else (None, src)
        df = ug.plot_features_for_wave(wave, a, b, cm)
        raw = pd.to_numeric(src[gps], errors='coerce').astype('Float64')
        want = raw.where(raw <= 2500) * HA
        pd.testing.assert_series_equal(df['MeasuredArea'].reset_index(drop=True),
                                       want.reset_index(drop=True), check_names=False)
        # Wherever there is a usable reading, Area is that reading.
        has = want.notna().to_numpy()
        assert (df['Area'].to_numpy()[has] == df['MeasuredArea'].to_numpy()[has]).all()

"""Synthetic native payloads and declarations for the public Wave source API."""

from base64 import urlsafe_b64encode
import hashlib
import io
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pandas as pd
import pytest
import yaml

import lsms_library as ll
import lsms_library.country as cm
from lsms_library import local_tools as lt
from lsms_library import source_access


def _md5(payload):
    return hashlib.md5(payload, usedforsecurity=False).hexdigest()


def _denied(*args, **kwargs):
    pytest.fail('unexpected source acquisition or feature operation')


@pytest.fixture
def sources(tmp_path, monkeypatch):
    countries = tmp_path / 'lsms_library' / 'countries'
    root = countries / 'Control'
    cache = tmp_path / 'dvc'
    countries.mkdir(parents=True)
    subprocess.run(['git', 'init', '-q', str(countries)], check=True)
    subprocess.run(['git', '-C', str(countries), 'config', 'core.autocrlf', 'false'], check=True)

    def track(path):
        subprocess.run(['git', '-C', str(countries), 'add', '--', str(root / path)], check=True)

    def config(path, value):
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(yaml.safe_dump(value, sort_keys=False), encoding='utf-8')

    config('_/data_scheme.yml', {
        'Country': 'Control',
        'Waves': ['2019', '2020PP', '2020PH', '2021'],
        'wave_folder_map': {'2020PP': '2020', '2020PH': '2020'},
        'Data Scheme': {'facts': {'index': '(t, i)', 'Result': 'float'}},
    })
    monkeypatch.setattr(cm, 'countries_root', lambda: countries)
    monkeypatch.setattr(lt, '_COUNTRIES_DIR', countries)
    monkeypatch.setattr(lt, '_DVC_CACHE_DIR', cache)
    monkeypatch.setattr(lt, '_try_get_data_file', _denied)
    monkeypatch.setattr(cm.Wave, 'grab_data', _denied)
    monkeypatch.setattr(cm.Wave, 'formatting_functions', property(_denied))

    def sidecar(path, payload=None, *, cache_blob=True, layout='legacy',
                tracked=True, output=None):
        target = root / path
        digest = _md5(payload) if payload is not None else '0' * 32
        config(path + '.dvc', {'outs': [{'md5': digest, 'path': output or target.name}]})
        if tracked:
            track(path + '.dvc')
        if payload is not None and cache_blob:
            blob_root = cache / 'files' / 'md5' if layout == 'modern' else cache
            blob = blob_root / digest[:2] / digest[2:]
            blob.parent.mkdir(parents=True, exist_ok=True)
            blob.write_bytes(payload)
        return digest

    def configure(folder, blocks):
        config(f'{folder}/_/data_info.yml', blocks)

    country = ll.Country('Control')
    return SimpleNamespace(country=country, root=root, cache=cache,
                           sidecar=sidecar, configure=configure, track=track, tmp=tmp_path)


def test_discovery_reuses_file_scope_without_reading_data(sources, monkeypatch):
    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    monkeypatch.setattr(lt, '_ensure_dvc_pulled', _denied)
    monkeypatch.setattr(lt, 'DVCFS', SimpleNamespace(open=_denied))
    for name in ['cover.dta', 'Nested/Deep/Cover.DTA', 'unused.csv']:
        sources.sidecar('2020/Data/' + name)
    sources.sidecar('2020/Data/not-a-table.pdf')
    sources.sidecar('2020/Documentation/ignored.dta')
    sources.configure('2020', {
        'facts': {
            'dfs': ['file'],
            'file': {'file': ['cover.dta', {
                'Nested/Deep/Cover.DTA': {'i': 'PanelID', 't': '2020PH',
                                         'Result': 'RegionPanel'},
                'not-used.dta': {'Result': 'NotUsed'},
            }], 'idxvars': {'i': 'hhid', 't': 'Round'},
                     'myvars': {'Result': ['Region', 'District',
                                           {'mapping': {'X': 'Y'}}]}},
            'other_dependency': {'file': 'unused.csv'},
        },
        'other': {'file': 'cover.dta', 'myvars': {'RegionLabel': 'Region'}},
    })
    sources.configure('2021', {
        'sample': {'file': '../../2020/Data/cover.dta', 'myvars': {
            'Interview': {'datetime': 'VisitDate', 'calendar': 'gregorian',
                          'format': '%Y-%m-%d'},
            'Region': 'Region',
        }},
    })
    wave = sources.country['2020PP']
    raw = wave.sources
    assert 'sources' in dir(wave) and 'sources' not in wave.features
    assert 'sources' not in sources.country.features
    assert callable(wave.facts)
    assert raw.files().to_dict('records') == [
        {'file': name, 'checksum': '0' * 32}
        for name in ['Data/Nested/Deep/Cover.DTA', 'Data/cover.dta', 'Data/unused.csv']
    ]
    both = raw.uses(file='COVER.DTA', variable='rEgIoN')
    assert both.equals(raw.uses(file='cover.dta', variable='Region'))
    assert both[['source_wave', 'file', 'variable', 'feature_wave', 'feature', 'output',
                 'role']].values.tolist() == [
        ['2020PP', 'Data/cover.dta', 'Region', '2020PH', 'facts', 'Result', 'column'],
        ['2020PP', 'Data/cover.dta', 'Region', '2020PH', 'other', 'RegionLabel', 'column'],
        ['2020PP', 'Data/cover.dta', 'Region', '2020PP', 'facts', 'Result', 'column'],
        ['2020PP', 'Data/cover.dta', 'Region', '2020PP', 'other', 'RegionLabel', 'column'],
        ['2020PP', 'Data/cover.dta', 'Region', '2021', 'sample', 'Region', 'column'],
    ]
    nested = raw.uses(file='nested/deep/cover.dta')
    assert set(zip(nested.variable, nested.output, nested.role)) == {
        ('PanelID', 'i', 'index'), ('Round', 't', 'index'),
        ('RegionPanel', 'Result', 'column'),
    }
    assert set(raw.uses(file='Data/cover.dta').variable) == {
        'Region', 'hhid', 'Round', 'District', 'VisitDate',
    }
    assert raw.uses(variable='RegionPanel').file.unique().tolist() == [
        'Data/Nested/Deep/Cover.DTA',
    ]
    file_only = raw.uses(file='unused.csv')
    assert file_only.role.tolist() == ['file', 'file']
    assert file_only.variable.isna().all()
    for missing in ['not-used.dta', 'not-a-table.pdf', 'absent.dta']:
        assert raw.uses(file=missing).empty
    assert raw.uses(file='unused.csv', variable='Region').empty
    assert not sources.cache.exists()


def test_root_does_not_win_a_basename_collision_and_no_round_filter(sources):
    sources.sidecar('2020/Data/Module.csv', b'Case,CASE,Round\n1,11,PH\n2,22,PP\n')
    sources.sidecar('2020/Data/Deep/Panel/module.CSV', b'Case,Round\n3,PH\n',
                    layout='modern')
    raw = sources.country['2020PP'].sources
    with pytest.raises(ValueError, match='Data/Deep/Panel/module.CSV.*Data/Module.csv'):
        raw.read('Module.csv')
    assert raw.read('data/module.CSV').to_dict('list') == {
        'Case': [1, 2], 'CASE': [11, 22], 'Round': ['PH', 'PP'],
    }
    assert raw.read('deep/PANEL/Module.csv', columns='case').to_dict('list') == {'Case': [3]}
    assert raw.read('Data/Module.csv', columns=['CASE', 'round']).to_dict('list') == {
        'CASE': [11, 22], 'Round': ['PH', 'PP'],
    }
    with pytest.raises(ValueError, match='Ambiguous source column'):
        raw.read('Data/Module.csv', columns='CaSe')
    with pytest.raises(KeyError, match='absent'):
        raw.read('Data/Module.csv', columns='absent')
    with pytest.raises(FileNotFoundError, match='absent'):
        raw.read('absent.csv')
    with pytest.raises(ValueError, match='Invalid source'):
        raw.read('../2019/Data/Module.csv')


def test_relative_countries_root_is_normalized_in_inventory_and_uses(sources, monkeypatch):
    sources.sidecar('2019/Data/Module.csv', b'VALUE\n1\n')
    sources.sidecar('2019/Data1/Module.csv', b'VALUE\n2\n')
    sources.configure('2019', {
        'facts': {'file': 'Module.csv', 'myvars': {'Result': 'VALUE'}},
        'outside': {'file': '../Data1/Module.csv', 'myvars': {'Result': 'VALUE'}},
    })
    monkeypatch.chdir(sources.root.parent)
    monkeypatch.setattr(cm, 'countries_root', lambda: Path('../countries'))
    raw = sources.country['2019'].sources
    assert raw.files().file.tolist() == ['Data/Module.csv']
    assert raw.uses(variable='VALUE').feature.tolist() == ['facts']
    assert raw.read('Module.csv').to_dict('list') == {'VALUE': [1]}


def test_read_preserves_native_stata_codes_and_row_order(sources):
    original = sources.tmp / 'People.dta'
    pd.DataFrame({'Region': [2, 1], 'HHID': [9, 4]}).to_stata(
        original, write_index=False, version=118,
        value_labels={'Region': {1: 'North', 2: 'South'}},
    )
    checksum = sources.sidecar('2019/Data/HH/People.dta', original.read_bytes())
    raw = sources.country['2019'].sources
    expected = lt.get_dataframe(original, convert_categoricals=False)
    pd.testing.assert_frame_equal(raw.read('people.DTA'), expected)
    pd.testing.assert_frame_equal(
        raw.read('HH/people.dta', ['hhid'], checksum=checksum), expected[['HHID']],
    )
    assert raw.read('people.dta')['Region'].tolist() == [2, 1]


def test_normal_read_cannot_follow_a_workspace_symlink(sources):
    sources.sidecar('2019/Data/Exact.csv', b'VALUE\n10\n')
    outside = sources.tmp / 'untracked.csv'
    outside.write_bytes(b'VALUE\n99\n')
    link = sources.root / '2019/Data/Exact.csv'
    try:
        link.symlink_to(outside)
    except (NotImplementedError, OSError):
        pytest.skip('symlink creation is unavailable')
    with pytest.raises(ValueError, match='workspace symlink'):
        sources.country['2019'].sources.read('Exact.csv')


_DCT = b'dictionary\nvariables\n1 5 R CLUST\n7 5 R POPUL\nendvars\n'


@pytest.mark.parametrize('with_dictionary', [False, True])
def test_dat_reader_keeps_existing_dictionary_behavior(sources, with_dictionary):
    payload = b'CLUST,POPUL\n101,2000\n102,.\n'
    checksum = sources.sidecar('2019/Data/Cover.DAT', payload)
    original = sources.tmp / 'Cover.DAT'
    original.write_bytes(payload)
    if with_dictionary:
        original.with_suffix('.DCT').write_bytes(_DCT)
        sources.sidecar('2019/Data/Cover.DCT', _DCT)
    raw = sources.country['2019'].sources
    expected = lt.get_dataframe(original, convert_categoricals=False)
    pd.testing.assert_frame_equal(raw.read('cover.dat'), expected)
    with pytest.raises(ValueError, match='support .dta and .csv only'):
        raw.read('cover.DAT', checksum=checksum)


def test_corrupt_or_missing_pinned_source_never_uses_namesake(sources, monkeypatch):
    payload = b'VALUE\n10\n20\n'
    checksum = sources.sidecar('2019/Data/Exact.csv', payload)
    sources.sidecar('2019/Data/Panel/Exact.csv', b'VALUE\n30\n')
    sources.sidecar('2019/Data/Missing.csv', payload + b'1\n', cache_blob=False)
    monkeypatch.setattr(lt, '_ensure_dvc_pulled', lambda path: None)

    def missing(path, mode):
        assert Path(path).name == 'Missing.csv' and mode == 'rb'
        raise FileNotFoundError(path)

    monkeypatch.setattr(lt, 'DVCFS', SimpleNamespace(open=missing))
    raw = sources.country['2019'].sources
    original = sources.tmp / 'Exact.csv'
    original.write_bytes(payload)
    expected = lt.get_dataframe(original, convert_categoricals=False)
    pd.testing.assert_frame_equal(raw.read('Data/Exact.csv'), expected)
    pd.testing.assert_frame_equal(raw.read('Data/Exact.csv', checksum=checksum), expected)

    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    with pytest.raises(ValueError, match='Recorded checksum mismatch'):
        raw.read('Data/Exact.csv', checksum='0' * 32)
    blob = sources.cache / checksum[:2] / checksum[2:]
    blob.write_bytes(b'VALUE\n99\n')
    with pytest.raises(ValueError, match='Byte checksum mismatch'):
        raw.read('Data/Exact.csv', checksum=checksum)
    with pytest.raises(FileNotFoundError, match='Missing.csv'):
        raw.read('Missing.csv', checksum=_md5(payload + b'1\n'))


def test_verified_snapshot_is_the_decoder_input(sources, monkeypatch):
    payload = b'VALUE\n10\n'
    checksum = sources.sidecar('2019/Data/stream.csv', payload, cache_blob=False)

    def open_blob(path, mode):
        assert Path(path) == sources.root / '2019/Data/stream.csv' and mode == 'rb'
        return io.BytesIO(payload)

    monkeypatch.setattr(lt, 'DVCFS', SimpleNamespace(open=open_blob))
    monkeypatch.setattr(lt, '_ensure_dvc_pulled', lambda path: None)
    read = lt.get_dataframe

    def decode(path, **kwargs):
        assert path != sources.root / '2019/Data/stream.csv'
        assert path.read_bytes() == payload
        return read(path, **kwargs)

    monkeypatch.setattr(lt, 'get_dataframe', decode)
    assert sources.country['2019'].sources.read('STREAM.CSV', checksum=checksum).to_dict(
        'list',
    ) == {'VALUE': [10]}


def test_line_ending_normalized_digest_is_not_a_raw_pin(sources):
    checksum = sources.sidecar('2019/Data/legacy.csv', b'VALUE\n10\n')
    blob = sources.cache / checksum[:2] / checksum[2:]
    blob.write_bytes(b'VALUE\r\n10\r\n')
    raw = sources.country['2019'].sources
    assert raw.read('legacy.csv')['VALUE'].tolist() == [10]
    with pytest.raises(ValueError, match='Byte checksum mismatch'):
        raw.read('legacy.csv', checksum=checksum)


def test_invalid_sidecar_digest_is_rejected_before_io(sources, monkeypatch):
    sources.sidecar('2019/Data/Module.csv')
    sidecar = sources.root / '2019/Data/Module.csv.dvc'
    sidecar.write_text('outs: [{md5: invalid, path: Module.csv}]', encoding='utf-8')
    sources.track('2019/Data/Module.csv.dvc')
    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    raw = sources.country['2019'].sources
    with pytest.raises(ValueError, match='Invalid DVC file checksum'):
        raw.read('Module.csv')


def test_git_sidecar_admission_binds_path_and_content(sources, monkeypatch):
    sources.sidecar('2019/Data/Trusted.csv')
    sources.sidecar('2019/Data/Local.csv', tracked=False)
    raw = sources.country['2019'].sources
    assert raw.files().file.tolist() == ['Data/Trusted.csv']
    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    monkeypatch.setattr(lt, '_ensure_dvc_pulled', _denied)
    with pytest.raises(FileNotFoundError, match='No tracked source'):
        raw.read('Local.csv')
    sources.sidecar('2019/Data/Trusted.csv', b'VALUE\n8\n', tracked=False)
    with pytest.raises(ValueError, match='does not match its git record'):
        raw.read('Trusted.csv')
    sources.sidecar('2019/Data/Wrong.csv', output='Other.csv')
    with pytest.raises(ValueError, match='DVC output does not match source name'):
        raw.read('Wrong.csv')


@pytest.mark.parametrize('name', ['Trusted.csv', 'Trust\u00e9d.csv'])
def test_installed_record_authority_and_unbacked_config(sources, monkeypatch, name):
    sources.sidecar(f'2019/Data/{name}', b'VALUE\n8\n')
    sources.sidecar('2019/Data/Local.csv', tracked=False)
    package = sources.root.parent.parent
    monkeypatch.setattr(source_access, '__file__', str(package / 'source_access.py'))
    monkeypatch.setattr(source_access, '_git_manifest', lambda _: None)
    info = sources.tmp / 'lsms_library-1.0.dist-info'
    info.mkdir()
    manifest = source_access.metadata.PathDistribution(info)
    monkeypatch.setattr(source_access.metadata, 'distribution', lambda _: manifest)
    raw = sources.country['2019'].sources
    with pytest.raises(RuntimeError, match='No Git index or hashed installed RECORD'):
        raw.files()

    sidecar = sources.root / f'2019/Data/{name}.dvc'
    content = sidecar.read_bytes()
    digest = urlsafe_b64encode(hashlib.sha256(content).digest()).rstrip(b'=').decode('ascii')
    (info / 'RECORD').write_text(
        f'{sidecar.relative_to(sources.tmp).as_posix()},sha256={digest},{len(content)}\n',
        encoding='utf-8',
    )
    assert raw.files().file.tolist() == [f'Data/{name}']
    assert raw.read(name)['VALUE'].tolist() == [8]
    sidecar.write_bytes(content + b'\n')
    with pytest.raises(ValueError, match='does not match its wheel record'):
        raw.files()


@pytest.mark.parametrize('kind', ['local', 'sidecar', 'symlink', 'tracked-symlink'])
def test_unadmitted_dat_companion_is_rejected_before_blob_io(sources, monkeypatch, kind):
    sources.sidecar('2019/Data/Cover.DAT', b'CLUST,POPUL\n1,2\n')
    path = sources.root / '2019/Data/Cover.DCT'
    if kind.endswith('symlink'):
        if kind == 'tracked-symlink':
            sources.sidecar('2019/Data/Cover.DCT', _DCT)
        outside = sources.tmp / 'dictionary.dct'
        outside.write_bytes(_DCT)
        try:
            path.symlink_to(outside)
        except (NotImplementedError, OSError):
            pytest.skip('symlink creation is unavailable')
    elif kind == 'sidecar':
        sources.sidecar('2019/Data/Cover.DCT', _DCT, tracked=False)
    else:
        path.write_bytes(_DCT)
    monkeypatch.setattr(lt, '_ensure_dvc_pulled', _denied)
    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    message = 'workspace symlink' if kind.endswith('symlink') else 'Untracked DAT companion'
    with pytest.raises(ValueError, match=message):
        sources.country['2019'].sources.read('Cover.DAT')


def test_dat_companion_output_and_bytes_must_match(sources, monkeypatch):
    sources.sidecar('2019/Data/Cover.DAT', b'CLUST,POPUL\n1,2\n')
    sources.sidecar('2019/Data/Cover.DCT', _DCT, output='Other.DCT')
    raw = sources.country['2019'].sources
    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    with pytest.raises(ValueError, match='DVC output does not match source name'):
        raw.read('Cover.DAT')

    digest = sources.sidecar('2019/Data/Cover.DCT', _DCT)
    (sources.cache / digest[:2] / digest[2:]).write_bytes(b'changed dictionary')
    with pytest.raises(ValueError, match='DVC checksum mismatch.*Cover.DCT'):
        raw.read('Cover.DAT')


def test_git_sidecar_beneath_symlinked_directory_is_refused(sources, monkeypatch):
    sources.sidecar('2019/Data/Nested/Trusted.csv')
    path = sources.root / '2019/Data/Nested'
    retained = sources.tmp / 'retained'
    path.rename(retained)
    try:
        path.symlink_to(retained, target_is_directory=True)
    except (NotImplementedError, OSError):
        pytest.skip('directory symlink creation is unavailable')
    monkeypatch.setattr(lt, 'get_dataframe', _denied)
    with pytest.raises(ValueError, match='workspace symlink'):
        sources.country['2019'].sources.read('Nested/Trusted.csv')


def test_dat_preserves_dvc_legacy_line_ending_convention(sources):
    data = b'CLUST,POPUL\n101,2000\n102,.\n'
    payload = sources.sidecar('2019/Data/Cover.DAT', data)
    dictionary = sources.sidecar('2019/Data/Cover.DCT', _DCT)
    for digest, content in [(payload, data), (dictionary, _DCT)]:
        (sources.cache / digest[:2] / digest[2:]).write_bytes(content.replace(b'\n', b'\r\n'))
    raw = sources.country['2019'].sources.read('Cover.DAT')
    assert raw['CLUST'].tolist() == [101, 102]
    assert raw['POPUL'].iloc[0] == 2000
    assert pd.isna(raw['POPUL'].iloc[1])

"""Generated two-source Module L, using the actual sanctioned Stata decoder."""

import hashlib
import importlib.util
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys

import numpy as np
import pandas as pd
import pytest


REPO = Path(__file__).resolve().parents[1]
MALAWI = REPO / 'lsms_library/countries/Malawi'
MODULE = MALAWI / '2024-25/_/assets.py'
CODES = [*range(501, 536), 5081]
FIELDS = ['Quantity', 'Age', 'Value', 'Purchased Recently', 'Purchase Price']


@pytest.fixture
def assets(monkeypatch):
    monkeypatch.syspath_prepend(str(MALAWI / '_'))
    spec = importlib.util.spec_from_file_location('malawi_modern_assets_test', MODULE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _rebind_generated_card(path):
    # Pandas writes each selected value-label set using its variable name.
    # Rename only same-width generated metadata names in the attachment
    # directory and dictionary headers. Keep the record bytes identical.
    wire=path.read_bytes()
    for begin,end in ((b'<value_label_names>',b'</value_label_names>'),
                      (b'<value_labels>',b'</value_labels>')):
        left=wire.index(begin)+len(begin)
        right=wire.index(end,left)
        block=wire[left:right]
        for field,labelset in ((b'hh_l02',b'l2_map'),(b'hh_l06',b'l6_map')):
            assert block.count(field+b'\x00')==1
            block=block.replace(field+b'\x00',labelset+b'\x00')
        wire=wire[:left]+block+wire[right:]
    path.write_bytes(wire)


@pytest.fixture
def source(tmp_path, monkeypatch, assets):
    cwd = tmp_path / '_'
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    data = {
        assets.XS_COVER: pd.DataFrame({'case_id': ['xs', 'also-retained']}),
        assets.PN_COVER: pd.DataFrame({
            'y5_hhid': ['panel-copy', 'also-retained'], 'y4_hhid': ['  ', 'prior'],
            'case_id': ['xs', 'baseline-only'],
        }),
        assets.XS_ASSETS: pd.DataFrame({
            'case_id': ['xs'] * 5 + ['also-retained'],
            'hh_l02': [501., 507., 5081., 529., 535., 502.],
            'hh_l03': [np.nan, 2., 1., 4., np.nan, 1.],
            'hh_l04': [np.nan, 3., 6., 5., np.nan, 6.],
            'hh_l05': [np.nan, 11., 3., 6., np.nan, 8.],
            'hh_l06': [2., 1., 2., np.nan, np.nan, 2.],
            'hh_l07': [np.nan, 31., np.nan, 44., np.nan, np.nan],
        }),
        assets.PN_ASSETS: pd.DataFrame({
            'y5_hhid': ['panel-copy', 'panel-copy', 'also-retained', 'also-retained'],
            'hh_l02': [501., 534., 529., 502.],
            'hh_l03': [7., 1., 4., 5.], 'hh_l04': [6., 7., 8., 9.],
            'hh_l05': [99., 88., 12., 8.], 'hh_l06': [1., 2., 1., 2.],
            'hh_l07': [999., np.nan, 99., np.nan],
        }),
    }
    cards = {k: f'Invented asset {k}' for k in CODES}
    pin = {
        assets.XS_ASSETS: {'hh_l02': {**cards, 501: 'Motor cycle', 507: "Radio ('wireless')",
                                    5081: 'Radio (flash-drive)', 529: '  Own literal IHS6 '},
                           'hh_l06': {1: 'Yes', 2: 'No'}},
        assets.PN_ASSETS: {'hh_l02': {**cards, 501: 'MOTOR CYCLE', 529: 'Own literal Panel'},
                           'hh_l06': {1: 'YES', 2: 'NO'}},
    }

    from lsms_library import local_tools
    cache = tmp_path / 'direct-cache'
    monkeypatch.setattr(local_tools, '_DVC_CACHE_DIR', cache / 'dvc-cache')

    def emit():
        generated = {}
        for f, frame in data.items():
            out = tmp_path / 'invented' / f.removeprefix('../')
            out.parent.mkdir(parents=True, exist_ok=True)
            frame.to_stata(out, write_index=False, version=118, value_labels=pin.get(f))
            if f==assets.PN_ASSETS:
                _rebind_generated_card(out)
            _invented_dvc(out, Path(f + '.dvc'), cache)
            generated[f] = out
        return generated

    return data, pin, emit


def test_same_file_literals_and_whole_interview_owner(assets, source):
    _, _, emit = source
    emit()
    out = assets.build_assets()
    assert list(out.columns) == FIELDS
    assert list(out.index.names) == ['t', 'i', 'j']
    assert out.index.is_unique and len(out) == 8
    frame = out.droplevel('t')
    assert set(frame.index.get_level_values('i')) == {'cs-24-xs', 'cs-24-also-retained',
                                                       'also-retained'}
    assert frame.loc[('cs-24-xs', 'Motor cycle'), 'Purchased Recently'] == 'No'
    assert pd.isna(frame.loc[('cs-24-xs', 'Motor cycle'), 'Value'])
    assert ('cs-24-xs', 'Invented asset 534') not in frame.index
    radio = frame.loc[('cs-24-xs', "Radio ('wireless')")]
    assert (radio['Quantity'], radio['Value'], radio['Purchase Price']) == (2, 11, 31)
    assert radio['Purchased Recently'] == 'Yes'
    assert ('cs-24-xs', 'Radio (flash-drive)') in frame.index
    assert pd.isna(frame.loc[('cs-24-xs', '  Own literal IHS6 '), 'Purchased Recently'])
    assert frame.loc[('also-retained', 'Own literal Panel'), 'Purchased Recently'] == 'YES'
    assert frame.loc[('cs-24-xs', 'Invented asset 535')].isna().all()


@pytest.mark.parametrize(
    'defect,reason', [
        ('cover_repeat', 'missing or repeated cover key'),
        ('wrong_refresh_target', 'invalid refresh cover bridge'),
        ('prefix_collision', 'invalid refresh cover bridge'),
        ('wrong_own_cover', 'key outside its own cover'),
        ('duplicate_refresh_key', 'duplicate native household-item'),
        ('unknown_item', 'missing or unknown native item'),
        ('nonintegral_item', 'missing or unknown native item'),
        ('unknown_recode', 'unknown observed purchase recode'),
        ('missing_field', 'missing required Module L columns'),
        ('disallowed_item_code', 'invalid attached Module L item'),
        ('duplicate_literal', 'invalid attached Module L item'),
        ('bad_purchase_card', 'invalid attached purchase recodes'),
    ],
)
def test_rejects_bad_source_without_fallback(assets, source, defect, reason):
    data, pin, emit = source
    xs, panel, covers = (data[k] for k in (assets.XS_ASSETS, assets.PN_ASSETS, assets.PN_COVER))
    if defect == 'cover_repeat':
        covers.loc[1, 'y5_hhid'] = covers.loc[0, 'y5_hhid']
    elif defect == 'wrong_refresh_target':
        covers.loc[0, 'case_id'] = 'not-this-round'
    elif defect == 'prefix_collision':
        covers.loc[1, 'y5_hhid'] = 'cs-24-xs'
    elif defect == 'wrong_own_cover':
        panel.loc[0, 'y5_hhid'] = 'xs'
    elif defect == 'duplicate_refresh_key':
        panel.loc[1, 'hh_l02'] = panel.loc[0, 'hh_l02']
    elif defect in ('unknown_item', 'nonintegral_item'):
        xs.loc[0, 'hh_l02'] = 5801. if defect == 'unknown_item' else 501.5
    elif defect == 'unknown_recode':
        xs.loc[0, 'hh_l06'] = 3.
    elif defect == 'missing_field':
        xs.drop(columns=['hh_l07'], inplace=True)
        del pin[assets.XS_ASSETS]['hh_l06']  # Purchase card does not mask missing L07.
    elif defect == 'disallowed_item_code':
        pin[assets.XS_ASSETS]['hh_l02'].pop(535)
    elif defect == 'duplicate_literal':
        pin[assets.XS_ASSETS]['hh_l02'][535] = pin[assets.XS_ASSETS]['hh_l02'][534]
    elif defect == 'bad_purchase_card':
        pin[assets.XS_ASSETS]['hh_l06'][2] = 'not a yes-no answer'
    emit()
    with pytest.raises(ValueError, match=reason):
        assets.build_assets()


def _invented_dvc(raw, pointer, cache):
    blob = raw.read_bytes()
    digest = hashlib.md5(blob, usedforsecurity=False).hexdigest()
    out = cache / 'dvc-cache' / digest[:2] / digest[2:]
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_bytes(blob)
    pointer.parent.mkdir(parents=True, exist_ok=True)
    pointer.write_text(f'outs:\n- md5: {digest}\n  size: {len(blob)}\n  path: {raw.name}\n')


def _swap_pointer(pointer, replacement, stamp):
    assert len(replacement) == pointer.stat().st_size
    pointer.write_bytes(replacement)
    os.utime(pointer, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    assert pointer.stat().st_mtime_ns == stamp.st_mtime_ns


@pytest.mark.parametrize('role,restore', [('XS_ASSETS', False), ('PN_ASSETS', False),
                                         ('XS_ASSETS', True)])
def test_two_valid_generations_cannot_make_one_row(assets, source, monkeypatch, tmp_path, role, restore):
    data, cards, emit = source
    emit()
    declared = getattr(assets, role)
    path = Path(declared + '.dvc')
    a = path.read_bytes()
    stamp = path.stat()
    card_b = {var: table.copy() for var, table in cards[declared].items()}
    original_label = card_b['hh_l02'][529]
    new_label = 'X' + original_label[1:]
    assert new_label != original_label
    card_b['hh_l02'][529] = new_label
    raw_b = tmp_path / 'replacement' / Path(declared).name
    raw_b.parent.mkdir()
    data[declared].to_stata(raw_b, write_index=False, version=118, value_labels=card_b)
    if declared == assets.PN_ASSETS:
        _rebind_generated_card(raw_b)
    pointer_b = raw_b.with_suffix('.dta.dvc')
    _invented_dvc(raw_b, pointer_b, tmp_path / 'direct-cache')
    b = pointer_b.read_bytes()
    assert a != b and len(a) == len(b)

    normal = assets.get_dataframe
    seen = []

    def read(path_arg, **opts):
        if path_arg != declared:
            return normal(path_arg, **opts)
        if opts == {'convert_categoricals':False}:
            ans = normal(path_arg, **opts)
            assert path.read_bytes() == a
            seen.append('raw_a')
            return ans
        assert opts == {'categories_only':True}
        _swap_pointer(path, b, stamp)
        ans = normal(path_arg, **opts)
        assert ans['hh_l02'][529] == new_label
        seen.append('card_b')
        if restore:
            _swap_pointer(path, a, stamp)
        return ans

    monkeypatch.setattr(assets, 'get_dataframe', read)
    with pytest.raises(ValueError, match='source generation changed'):
        if role == 'XS_ASSETS' and not restore:
            # Also exercise the actual CLI boundary: no writer may be reached
            # after a rejected generation, regardless of its caller.
            from lsms_library import local_tools

            def no_publish(*args, **opts):
                pytest.fail('a rejected mixed generation must not reach the writer')

            monkeypatch.setattr(local_tools, 'get_dataframe', read)
            monkeypatch.setattr(local_tools, 'to_parquet', no_publish)
            runpy.run_path(str(MODULE), run_name='__main__')
        else:
            assets.build_assets()
    assert seen == ['raw_a', 'card_b']
    assert path.read_bytes() == (a if restore else b)
    assert path.stat().st_size == stamp.st_size
    assert path.stat().st_mtime_ns == stamp.st_mtime_ns
    if restore:
        assert path.stat().st_ctime_ns != stamp.st_ctime_ns


@pytest.mark.parametrize('cover', ['XS_COVER', 'PN_COVER'])
def test_cover_generation_changed_during_its_read(assets, source, monkeypatch, cover):
    _, _, emit = source
    emit()
    declared = getattr(assets, cover)
    normal = assets.get_dataframe
    seen = []

    def read(path_arg, **opts):
        ans = normal(path_arg, **opts)
        seen.append(path_arg)
        if path_arg == declared:
            sidecar = Path(declared + '.dvc')
            stamp = sidecar.stat()
            a = sidecar.read_bytes()
            digest = a.splitlines()[1].split(b': ',1)[1]
            _swap_pointer(sidecar, a.replace(digest, b'f'*32, 1), stamp)
        return ans

    monkeypatch.setattr(assets, 'get_dataframe', read)
    with pytest.raises(ValueError, match='source generation changed'):
        assets.build_assets()
    assert seen[-1] == declared
    assert not set(seen).intersection((assets.XS_ASSETS, assets.PN_ASSETS))


def test_final_recheck_detects_earlier_role_drift(assets, source, monkeypatch):
    _, _, emit = source
    emit()
    normal = assets.get_dataframe
    seen = []

    def read(path_arg, **opts):
        ans = normal(path_arg, **opts)
        seen.append(path_arg)
        if path_arg == assets.PN_ASSETS and opts == {'categories_only':True}:
            sidecar = Path(assets.XS_COVER + '.dvc')
            stamp = sidecar.stat()
            a = sidecar.read_bytes()
            digest = a.splitlines()[1].split(b': ',1)[1]
            _swap_pointer(sidecar, a.replace(digest, b'f'*32, 1), stamp)
        return ans

    monkeypatch.setattr(assets, 'get_dataframe', read)
    with pytest.raises(ValueError, match='source generation changed'):
        assets.build_assets()
    assert seen == [assets.XS_COVER, assets.PN_COVER, assets.XS_ASSETS,
                    assets.XS_ASSETS, assets.PN_ASSETS, assets.PN_ASSETS]


def test_requires_all_four_declared_sidecars_before_decoding(assets, source, monkeypatch, tmp_path):
    _, _, emit = source
    emit()
    Path(assets.PN_ASSETS + '.dvc').rename(tmp_path / 'removed-invented-pointer')
    def no_read(*args, **opts):
        pytest.fail('source must not decode without all four required pointers')
    monkeypatch.setattr(assets, 'get_dataframe', no_read)
    with pytest.raises(ValueError, match='unavailable or unstable source sidecar'):
        assets.build_assets()


@pytest.fixture
def mini_public(tmp_path, assets, source):
    """Exact wave script and stock Make with four invented DVC objects."""
    _, _, emit = source
    generated = emit()
    country = tmp_path / 'config/Malawi'
    wave = country / '2024-25'
    old = country / '2019-20'
    for p in (country, wave, old):
        (p / '_').mkdir(parents=True)
    for p in (wave, old):
        (p / 'Documentation').mkdir()
        (p / 'Documentation/SOURCE.org').write_text('Invented local test source')
    for f in ['Makefile', 'malawi.py']:
        shutil.copyfile(MALAWI / '_' / f, country / '_' / f)
    shutil.copyfile(MODULE, wave / '_/assets.py')
    scheme = (MALAWI / '_/data_scheme.yml').read_text().split('  assets:\n', 1)[1]
    scheme = '\n'.join(line for line in scheme.splitlines()[:6])
    (country / '_/data_scheme.yml').write_text('Country: Malawi\nData Scheme:\n  assets:\n' + scheme + '\n')
    (wave / '_/data_info.yml').write_text('Country: Malawi\nWave: 2024-25\n')
    (old / '_/data_info.yml').write_text('Country: Malawi\nWave: 2019-20\n')
    cache = tmp_path / 'cache'
    for f in (assets.XS_COVER, assets.PN_COVER, assets.XS_ASSETS, assets.PN_ASSETS):
        _invented_dvc(generated[f], wave / (f.removeprefix('../') + '.dvc'), cache)

    guard = tmp_path / 'guard'
    guard.mkdir()
    (guard / 'sitecustomize.py').write_text(
        'import sys\n'
        'def guard(event, args):\n'
        '    if event in {"socket.connect", "socket.getaddrinfo"}:\n'
        '        raise RuntimeError("invented test must stay offline")\n'
        'sys.addaudithook(guard)\n'
    )
    users_home = tmp_path / 'config-home'
    users_home.mkdir()
    env = {'PATH': os.environ.get('PATH', os.defpath), 'LANG': 'C.UTF-8',
           'PYTHONPATH': os.pathsep.join((str(REPO), str(guard))),
           'LSMS_COUNTRIES_ROOT': str(country.parent), 'LSMS_DATA_DIR': str(cache),
           'LSMS_SKIP_AUTH': '1', 'LSMS_BUILD_WORKERS': '1', 'OPENBLAS_NUM_THREADS': '1',
           'OMP_NUM_THREADS': '1', 'MKL_NUM_THREADS': '1', 'PYTHONDONTWRITEBYTECODE': '1',
           'XDG_CONFIG_HOME': str(users_home), 'XDG_CACHE_HOME': str(tmp_path / 'xdg-cache')}
    return env, wave, cache


def _run(script, env, cwd):
    result=subprocess.run([sys.executable, '-B', '-c', script], cwd=cwd, env=env,
                          text=True, capture_output=True, timeout=45)
    assert result.returncode==0,result.stderr
    return result


@pytest.mark.skipif(shutil.which('make') is None, reason='GNU Make unavailable')
def test_default_make_and_warm_public_assets(mini_public, tmp_path):
    env, wave, cache = mini_public
    compare = tmp_path / 'invented-cold-frame.pkl'
    env['TEST_COMPARE_PATH'] = str(compare)
    baseline = """
from pathlib import Path
import os
import pandas as pd
import lsms_library as ll
assert Path(ll.__file__).resolve().is_relative_to(Path(os.environ['PYTHONPATH'].split(os.pathsep)[0]))
w=['2024-25']
country=ll.Country('Malawi')
expected=country.assets(waves=w).reorder_levels(['t','i','j']).sort_index()
assert expected.index.is_unique and len(expected)==7
assert ('2024-25','cs-24-xs','Motorcycle') in expected.index
assert ('2024-25','cs-24-xs','  Own literal IHS6 ') in expected.index
assert expected.loc[('2024-25','also-retained','Own literal Panel'),'Purchased Recently']=='YES'
assert expected.loc[('2024-25','cs-24-xs',"Radio ('wireless')"),'Purchase Price']==31
assert ('2024-25','cs-24-xs','Invented asset 535') not in expected.index
"""
    _run(baseline + "\nexpected.to_pickle(os.environ['TEST_COMPARE_PATH'])\n", env, tmp_path)
    assert (cache / 'Malawi/var/assets.parquet').exists()
    assert (cache / 'Malawi/2024-25/_/assets.parquet').exists()
    # The new process cannot read any source payload. It still has sidecars.
    (cache / 'dvc-cache').rename(tmp_path / 'parked-invented-cache')
    warm_or_make = """
pd.testing.assert_frame_equal(expected, pd.read_pickle(os.environ['TEST_COMPARE_PATH']))
also=ll.Feature('assets')(['Malawi'], waves=w, currency=None)
also=also.droplevel('country').reorder_levels(expected.index.names).sort_index()
pd.testing.assert_frame_equal(expected, also, check_dtype=False)
"""
    _run(baseline + warm_or_make, env, tmp_path)
    make_cache = tmp_path / 'make-cache'
    shutil.copytree(tmp_path / 'parked-invented-cache', make_cache / 'dvc-cache')
    make_env = {**env, 'LSMS_DATA_DIR': str(make_cache), 'LSMS_BUILD_BACKEND': 'make'}
    _run(baseline + warm_or_make, make_env, tmp_path)
    assert (make_cache / 'Malawi/2024-25/_/assets.parquet').exists()
    assert not (make_cache / 'Malawi/var/assets.parquet').exists()


def test_own_four_sidecars_move_current_and_country_only(mini_public, tmp_path):
    env, wave, _ = mini_public
    _run("""
from pathlib import Path
import os
from lsms_library import Country
c=Country('Malawi')
w=c['2024-25']
old=c['2019-20']._input_hash('assets')
def signature(): return w._input_hash('assets'), c._table_cache_hash('assets',['2024-25'])
base=signature()
assert all(base)
pointers=sorted((w.file_path/'Data').rglob('*.dvc'))
assert len(pointers)==4
for path in pointers:
    raw=path.read_text()
    before=path.stat()
    digest=raw.splitlines()[1].split(': ',1)[1]
    path.write_text(raw.replace(digest,'f'*32,1))
    os.utime(path,ns=(before.st_atime_ns,before.st_mtime_ns))
    revised=signature()
    assert all(a != b for a,b in zip(base,revised))
    assert c['2019-20']._input_hash('assets')==old
    path.write_text(raw)
    assert signature()==base
""", env, tmp_path)

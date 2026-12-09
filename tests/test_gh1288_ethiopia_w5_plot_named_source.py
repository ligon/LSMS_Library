"""The ordinary W5 plot leaf must execute its configured helper bytes."""
from datetime import datetime
from hashlib import md5
import importlib.util
import io
import json
import os
from pathlib import Path
import py_compile
import shutil
import subprocess
import sys

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library import local_tools as lt
from lsms_library.paths import countries_root, data_root

T, W = 'plot_features', '2021-22'
COUNTRY = 'Ethiopia'
WAVES = ['2011-12', '2013-14', '2015-16', '2018-19', W]
PKG = Path(ll.__file__).resolve().parents[1]
STOCK = PKG / 'lsms_library/countries' / COUNTRY


def digest(body):
    return md5(body, usedforsecurity=False).hexdigest()

def child(config, output_root):
    config = Path(config)
    owner = config / COUNTRY
    assert countries_root() == config
    assert data_root() == Path(output_root)
    model = ll.Country(COUNTRY, preload_panel_ids=False)
    assert model.file_path == owner and model.waves == WAVES
    wave = model[W]
    assert wave.wave_folder == W and T in wave.data_scheme and not wave.resources.get(T)
    keys = [model._table_cache_hash(T, [W]), wave._input_hash(T)]
    assert all(keys)
    assert not model._resolve_materialize_stages(T, [W])
    leaf = data_root(COUNTRY) / W / '_' / f'{T}.parquet'
    assert not leaf.exists() and not (owner / W / '_' / f'{T}.parquet').exists()
    frame = wave.plot_features()
    assert leaf.is_file() and lt.read_parquet_cache_hash(leaf) is None
    assert not (data_root(COUNTRY) / 'var' / f'{T}.parquet').exists()
    assert list(frame.index.names) == ['t', 'i', 'plot_id']
    assert list(frame.index) == [(W, 'Invented-Household', 'A_1_1'), (W, 'Invented-Household', 'B_1_1')]
    assert frame.index.is_unique
    assert frame['PlotSlope'].tolist() == [1.,2.]
    assert frame['Certificate'].tolist() == [True,False]
    assert frame['ErosionProtection'].tolist() == [True,False]
    assert frame['SoilType'].notna().all()
    assert frame['AreaUnit'].astype(str).tolist() == ['hectares','Timad']
    assert pd.isna(frame['Area'].iloc[1])  # W5 farmer estimate has no own factor
    assert {'Latitude', 'Longitude'}.isdisjoint(frame.columns)
    frame.to_pickle(data_root() / 'frame.pickle')
    (data_root()/ 'keys.json').write_text(json.dumps(keys))

@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='uses the ordinary relative GNU Make producer')
def test_stock_ethiopia_w5_plot_wave_uses_declared_source(tmp_path):
    config = tmp_path / 'countries'
    owner = config / COUNTRY

    def member(name):
        return owner / W / 'Data' / name

    for wave in ('', *WAVES):
        orig = STOCK / wave / '_'
        dest = owner / wave / '_'
        dest.mkdir(parents=True)
        for entry in orig.iterdir():
            if entry.is_file() and (entry.suffix in ('.org','.py','.yml','.yaml','.json') or entry.name=='Makefile'):
                shutil.copyfile(entry,dest/entry.name)
        if wave:
            docs=owner/wave/'Documentation'
            docs.mkdir()
            shutil.copyfile(STOCK/wave/'Documentation/SOURCE.org',docs/'SOURCE.org')

    roles = {}
    base = dict(holder_id=['A','B'],household_id=['Invented-Household']*2,parcel_id=[1,1])
    def stage(name, rows):
        data=member(name)
        data.parent.mkdir(parents=True,exist_ok=True)
        assert (STOCK / W / 'Data' / (name+'.dvc')).is_file()
        assert not data.exists()
        buffer=io.BytesIO()
        pd.DataFrame(rows).to_stata(buffer,write_index=False,time_stamp=datetime(2000,1,1))
        body=buffer.getvalue()
        address=digest(body)
        data.with_name(name+'.dvc').write_text(yaml.safe_dump({'outs':[
            {'hash':'md5','md5':address,'path':name,'size':len(body)}]}))
        roles[name]=(address,body)

    stage('sect2_pp_w5.dta',base|dict(s2q05=[1,2],s2q03=[1,2],s2q16=[1,2]))
    stage('sect3_pp_w5.dta',base|dict(field_id=[1,1],s3q08=[2500.,float('nan')],
        s3q02b=[3,3],s3q02a=[10.,2.],s3q17=[1,2],s3q03=[3,1],s3q38=[1,2],
        saq01=[1,1],saq02=[1,1],saq03=[1,1]))
    stage('Pub_ETH_PlotGeovariables_Y5.dta',base|dict(field_id=[1,1],
        plot_srtmslp=[1.,2.],plot_srtm=[1.,2.],plot_twi=[1.,2.],dist_household=[1.,2.]))
    assert len(roles) == 3
    assert not member('ET_local_area_unit_conversion.dta.dvc').exists()

    def invoke(label):
        root = tmp_path / label
        for name,(address,body) in roles.items():
            assert (member(name+'.dvc')).is_file()
            assert not member(name).exists()
            blob=root/'dvc-cache'/address[:2]/address[2:]
            blob.parent.mkdir(parents=True,exist_ok=True)
            blob.write_bytes(body)
            assert digest(blob.read_bytes()) == address
        env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_DATA_DIR': str(root),
               'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
               'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
               'LSMS_MAKE_JOBS': '1', 'PYTHONDONTWRITEBYTECODE': '1'}
        for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                    'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX',
                    '_LSMS_WAVE_RESULT', '_LSMS_WAVE_RESULT_PARENT'):
            env.pop(key, None)
        subprocess.run([sys.executable, '-B', __file__, str(config), str(root)], cwd=PKG,
                       env=env, check=True, timeout=65)
        assert not list(config.rglob('*.parquet'))
        return pd.read_pickle(root/'frame.pickle'),json.loads((root/'keys.json').read_text())

    helper=owner/'_/ethiopia.py'
    source=helper.read_bytes()
    stat=helper.stat()
    pyc=Path(py_compile.compile(str(helper),cfile=importlib.util.cache_from_source(str(helper)),
        doraise=True,invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old=pyc.read_bytes()
    a,ka=invoke('original')
    assert a.Area.iloc[0] == .25
    token=b'area_ha = (area_sqm / 10000.0)'
    edit=b'area_ha = (area_sqm / 20000.0)'
    assert source.count(token)==1 and len(token)==len(edit)
    helper.write_bytes(source.replace(token,edit))
    os.utime(helper,ns=(stat.st_atime_ns,stat.st_mtime_ns))
    now=helper.stat()
    assert (now.st_mtime_ns,now.st_size) == (stat.st_mtime_ns,stat.st_size)
    b,kb=invoke('with-pyc')
    assert all(x!=y for x,y in zip(ka,kb))
    assert pyc.read_bytes()==old
    saved=pyc.with_suffix('.held')
    pyc.rename(saved)
    try:
        c,kc=invoke('without-pyc')
        assert not pyc.exists()
    finally:
        saved.rename(pyc)
    assert kb==kc and pyc.read_bytes()==old
    assert c.Area.iloc[0] == .125
    assert a.attrs == b.attrs == c.attrs
    pd.testing.assert_frame_equal(b.drop(columns='Area'),c.drop(columns='Area'),check_exact=True)
    print('RESULT '+json.dumps({'wave':W,'rows':len(b),'generated_roles':len(roles),
          'areas_original_stale_clean':[float(x.Area.iloc[0]) for x in (a,b,c)],
          'no_factor_neighbor_unchanged':True,'all_other_values_exact':True,
          'stock_wave_output_hashless':True,'same_stat':True,'retained_pyc_untouched':True,
          'keys':{'original':ka,'with_pyc':kb,'without_pyc':kc}},sort_keys=True),flush=True)
    pd.testing.assert_frame_equal(b,c,check_exact=True)


if __name__ == '__main__':
    child(*sys.argv[1:])

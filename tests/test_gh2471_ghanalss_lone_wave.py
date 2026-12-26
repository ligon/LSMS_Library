"""GhanaLSS food, one round at a time (issue 2471).

``Price`` is a required column of ``food_acquired``.  1987-88 and 1988-89 ask what was
spent and no price, and their files had no such column.  Read together with a later round
they gained it; read alone in an empty data folder they stopped with "missing required
declared column(s) ['Price']".
"""
from __future__ import annotations

import os
import runpy
import subprocess
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root

NO_PRICE = ['1987-88', '1988-89']
PRODUCED = 'GhanaLSS::food_acquired::12b-fortnight'


@pytest.mark.parametrize('wave', NO_PRICE)
def test_the_round_file_has_an_empty_price(monkeypatch, wave):
    """The round's own script, run on two made-up answers: no data needed."""
    from lsms_library import local_tools as tools
    here = countries_root() / 'GhanaLSS' / wave / '_'
    monkeypatch.chdir(here)
    # Relative entries mean another country's folder if an earlier test sat there.
    monkeypatch.setattr(sys, 'path', [str(here), str(here.parent.parent / '_'), *sys.path])
    for stale in ('../../_', '../../../_/', '.'):
        monkeypatch.delitem(sys.path_importer_cache, stale, raising=False)
    monkeypatch.delitem(sys.modules, 'mapping', raising=False)

    names = tools.df_from_orgfile('./categorical_mapping.org', name='harmonize_food',
                                  encoding='ISO-8859-1')
    code = {c: float(pd.to_numeric(names[c], errors='coerce').dropna().iloc[0])
            for c in ('Code_12A', 'Code_12B')}
    raw = {'Y12A.DAT': pd.DataFrame({'HID': [101.], 'FOODCD': [code['Code_12A']],
                                     'CFOODBLV': [50.]}),
           'Y12B.DAT': pd.DataFrame({'HID': [101.], 'FOODCD': [code['Code_12B']],
                                     'VFOODCPD': [5.], 'MFOODCLY': [12.], 'TFOODC': [1.],
                                     'UTFOODC': [3.]})}
    written = {}
    monkeypatch.setattr(tools, 'get_dataframe', lambda fn, **kw: raw[Path(fn).name].copy())
    monkeypatch.setattr(tools, 'to_parquet', lambda df, fn, **kw: written.update({fn: df}))
    runpy.run_path(str(here / 'food_acquired.py'), run_name='__main__')
    sys.modules.pop('mapping', None)

    got = written['food_acquired.parquet']
    assert sorted(got.index.get_level_values('s')) == ['produced', 'purchased']
    assert got['Price'].dtype == np.float64 and got['Price'].isna().all()
    assert got['Expenditure'].notna().all()
    assert set(got.index.unique('visit')) == {1}
    assert got.xs('produced', level='s')['Derivation'].tolist() == [PRODUCED]
    assert got.xs('purchased', level='s')['Derivation'].isna().all()


READ = """
import sys, lsms_library as ll
wave, out = sys.argv[1:]
df = ll.Country('GhanaLSS').food_acquired(waves=[wave])
df.attrs = {}
df.to_pickle(out)
"""


def _alone(tmp_path, wave):
    """``food_acquired`` of one round, read by a new process whose data folder has no table in it."""
    from lsms_library.paths import data_root
    root = tmp_path / 'data'
    root.mkdir()
    blobs = data_root() / 'dvc-cache'
    if blobs.is_dir():                       # the raw files only, to save the download
        (root / 'dvc-cache').symlink_to(blobs, target_is_directory=True)
    out = tmp_path / 'alone.pkl'
    top = str(countries_root().parent.parent)
    env = dict(os.environ, LSMS_DATA_DIR=str(root),
               PYTHONPATH=os.pathsep.join([top, os.environ.get('PYTHONPATH', '')]))
    run = subprocess.run([sys.executable, '-c', READ, wave, str(out)], env=env,
                         cwd=top, capture_output=True, text=True)
    assert run.returncode == 0, run.stderr[-3000:]
    return pd.read_pickle(out)


@pytest.fixture(scope='module')
def together():
    """Both rounds, read with one that does record prices."""
    import lsms_library as ll
    df = ll.Country('GhanaLSS').food_acquired(waves=[*NO_PRICE, '2005-06'])
    df.attrs = {}
    assert df['Price'].notna().any()
    return df


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', NO_PRICE)
def test_a_round_read_alone_is_that_round_of_the_table(tmp_path, together, wave):
    alone = _alone(tmp_path, wave)
    whole = together[together.index.get_level_values('t') == wave]
    assert len(alone) == {'1987-88': 71_605, '1988-89': 72_649}[wave]
    assert set(alone.columns) == set(whole.columns)
    assert set(alone.index.unique('t')) == {wave}
    assert alone.index.is_unique and set(alone.index.unique('visit')) == {1}
    assert set(alone.index.unique('s')) == {'purchased', 'produced'}
    assert alone.xs('produced', level='s')['Derivation'].eq(PRODUCED).fillna(False).all()
    assert alone.xs('purchased', level='s')['Derivation'].isna().all()
    text = [c for c in whole.columns if not pd.api.types.is_numeric_dtype(whole[c])]

    def plain(df):
        df = df[list(whole.columns)].reset_index()
        labels = [*whole.index.names, *text]
        df[labels] = df[labels].astype('string')
        return df.sort_values(list(whole.index.names)).reset_index(drop=True)
    pd.testing.assert_frame_equal(plain(alone), plain(whole))
    assert alone['Price'].isna().all()

"""Tanzania's strict Country Make recipe can consume verified Wave files."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from lsms_library.country import _tanzania_private_livestock_make
from lsms_library.paths import countries_root


FLAG = 'LSMS_TANZANIA_LIVESTOCK_PRIVATE_MAKE'
WAVES = ('2019-20', '2020-21')


@pytest.fixture
def livestock(tmp_path, monkeypatch):
    country = tmp_path / 'checkout/Tanzania'
    root = tmp_path / 'managed'
    cwd = country / '_'
    cwd.mkdir(parents=True)
    shutil.copyfile(countries_root()/'Tanzania/_/Makefile', cwd/'Makefile')
    (cwd/'livestock.py').touch()
    known = {Path('Tanzania')/wave/'_'/ 'livestock.parquet': ([wave], False)
             for wave in WAVES}
    paths = [root / p for p in known]
    for wave, path in zip(WAVES, paths):
        script = country/wave/'_'
        script.mkdir(parents=True)
        (script/'livestock.py').touch()
        path.parent.mkdir(parents=True)
        path.touch()
    for name in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        monkeypatch.delenv(name, raising=False)
    return country, root, known, paths


def test_only_exact_prepared_script_owners_enable_private_livestock(livestock, monkeypatch):
    c, root, known, paths = livestock
    assert _tanzania_private_livestock_make(c, root, paths, known)
    assert not _tanzania_private_livestock_make(c, root, paths[:1], known)
    first = next(iter(known))
    wrong_yaml = {**known, first: ([WAVES[0]], True)}
    wrong_visit = {**known, first: ([WAVES[1]], False)}
    assert not _tanzania_private_livestock_make(c, root, paths, wrong_yaml)
    assert not _tanzania_private_livestock_make(c, root, paths, wrong_visit)
    with monkeypatch.context() as alternate:
        alternate.setenv('MAKEFILES', 'injected.mk')
        assert not _tanzania_private_livestock_make(c, root, paths, known)
    (c/'_'/'GNUmakefile').touch()
    assert not _tanzania_private_livestock_make(c, root, paths, known)


@pytest.mark.skipif(shutil.which('make') is None, reason='requires GNU Make')
def test_real_make_only_uses_prepared_livestock_for_private_country(livestock):
    c, root, _, paths = livestock
    managed = root/'Tanzania'
    target = str(managed/'var/livestock.parquet')
    env = dict(os.environ, LC_ALL='C', **{FLAG:'1'})

    def dry_run(target=target, *, private=False):
        cmd = ['make', '-n', f'LSMS_DATA_ROOT={root}', f'VAR_DIR={managed/"var"}']
        if private:
            cmd.append(f'{FLAG}=1')
        return subprocess.run([*cmd, target], cwd=c/'_', env=env,
                              capture_output=True, text=True, timeout=10)

    direct = dry_run()
    prepared = dry_run(private=True)
    assert direct.returncode == prepared.returncode == 0
    assert direct.stdout.count('python livestock.py') == 3
    assert prepared.stdout.strip() == 'python livestock.py'
    leaf = dry_run('../2019-20/_/livestock.parquet')
    assert leaf.returncode == 0 and leaf.stdout.count('python livestock.py') == 1
    paths[1].unlink()
    refused = dry_run(private=True)
    assert refused.returncode != 0 and str(paths[1]) in refused.stderr
    assert 'python livestock.py' not in refused.stdout


@pytest.mark.skipif(shutil.which('make') is None, reason='requires GNU Make')
def test_unreviewed_livestock_leaf_keeps_relative_prerequisites(livestock):
    c, root, _, _ = livestock
    additional = c/'2014-15-EXT/_'
    additional.mkdir(parents=True)
    (additional/'livestock.py').touch()
    managed = root/'Tanzania'
    result = subprocess.run(
        ['make','-n',f'{FLAG}=1',f'LSMS_DATA_ROOT={root}',f'VAR_DIR={managed/"var"}',
         str(managed/'var/livestock.parquet')],
        cwd=c/'_',capture_output=True,text=True,timeout=10)
    assert result.returncode == 0
    assert result.stdout.count('python livestock.py') == 4

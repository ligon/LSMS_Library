"""Only the private Country recipe can use the three prepared shock tables."""
import os
import shutil
import subprocess

from lsms_library.paths import countries_root


def test_shock_prerequisites_require_the_exact_inventory_and_command_line(tmp_path):
    base = tmp_path / 'checkout/Tanzania'
    cwd = base / '_'
    cwd.mkdir(parents=True)
    shutil.copyfile(countries_root() / 'Tanzania/_/Makefile', cwd / 'Makefile')
    (cwd / 'shocks.py').touch()
    root = tmp_path / 'data'
    managed = root / 'Tanzania'
    target = managed / 'var/shocks.parquet'
    selector = 'LSMS_TANZANIA_SHOCKS_PRIVATE_MAKE'
    env = {k: v for k, v in os.environ.items()
           if k not in ('MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS')}
    env.update({selector: '1', 'LC_ALL': 'C'})

    def commands(goal=target, *, private=False):
        args = ['make', '-n', f'LSMS_DATA_ROOT={root}', f'VAR_DIR={managed / "var"}']
        if private:
            args.append(f'{selector}=1')
        return subprocess.run([*args, str(goal)], cwd=cwd, env=env,
                              text=True, capture_output=True, timeout=15)

    folders = ['2008-15', '2019-20', '2020-21']
    for folder in folders:
        script = base / folder / '_' / 'shocks.py'
        script.parent.mkdir(parents=True)
        script.touch()
        prepared = managed / folder / '_' / 'shocks.parquet'
        prepared.parent.mkdir(parents=True)
        if folder != '2020-21':
            prepared.touch()

    missing = commands(private=True)
    assert missing.returncode != 0 and str(prepared) in missing.stderr
    assert 'python shocks.py' not in missing.stdout
    prepared.touch()
    private = commands(private=True)
    assert private.returncode == 0 and private.stdout.strip() == 'python shocks.py'
    direct = commands()  # An environment variable alone cannot opt in.
    assert direct.returncode == 0 and direct.stdout.count('python shocks.py') == 4
    for folder in folders:
        goal = f'../{folder}/_/shocks.parquet'
        assert commands(goal).stdout == commands(goal, private=True).stdout
        assert commands(goal).stdout.strip() == f'(cd ../{folder}/_ && python shocks.py)'

    extra = base / '2014-15-EXT/_'
    extra.mkdir(parents=True)
    (extra / 'shocks.py').touch()
    expanded = commands(private=True)
    assert expanded.returncode == 0 and expanded.stdout.count('python shocks.py') == 5

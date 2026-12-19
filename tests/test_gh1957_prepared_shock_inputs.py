"""Verify the physical and logical inventory before reusing private Wave inputs."""
from pathlib import Path

import pytest

from lsms_library.country import _tanzania_private_shocks_make


@pytest.fixture
def prepared(tmp_path, monkeypatch):
    country = tmp_path / 'checkout/Tanzania'
    (country / '_').mkdir(parents=True)
    flag = 'LSMS_TANZANIA_SHOCKS_PRIVATE_MAKE'
    (country / '_/Makefile').write_text(
        f'ifeq ($(origin {flag}):$({flag}),command line:1)\nendif\n')
    for name in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        monkeypatch.delenv(name, raising=False)
    root = tmp_path / 'private'
    expected = {
        Path('Tanzania/2008-15/_/shocks.parquet'): (
            ['2008-09', '2010-11', '2012-13', '2014-15'], False),
        Path('Tanzania/2019-20/_/shocks.parquet'): (['2019-20'], True),
        Path('Tanzania/2020-21/_/shocks.parquet'): (['2020-21'], True),
    }
    return country, root, [root / path for path in expected], expected


def test_only_the_owned_wave_inputs_may_be_reused(prepared):
    country, root, paths, owners = prepared
    allowed = _tanzania_private_shocks_make
    assert allowed(*prepared)
    assert not allowed(country, root, paths[:-1], owners)
    assert not allowed(country, root, paths + paths[:1], owners)
    assert not allowed(country, root.parent, paths, owners)
    for key, (labels, yaml) in owners.items():
        assert not allowed(country, root, paths, {**owners, key: (labels[:-1], yaml)})
        assert not allowed(country, root, paths, {**owners, key: (labels, not yaml)})


def test_make_selector_requires_an_explicit_opt_in(prepared, monkeypatch):
    country, *_ = prepared
    for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        with monkeypatch.context() as configured:
            configured.setenv(key, 'alternative')
            assert not _tanzania_private_shocks_make(*prepared)
    (country / '_/Makefile').write_text('# direct recipe only\n')
    assert not _tanzania_private_shocks_make(*prepared)


@pytest.mark.parametrize('filename', ['GNUmakefile', 'makefile'])
def test_make_selector_rejects_a_different_default_recipe(prepared, filename):
    country, *_ = prepared
    (country / '_' / filename).touch()
    assert not _tanzania_private_shocks_make(*prepared)

"""Cote d'Ivoire 1985-89 has no food_acquired or shocks: a request for those rounds alone is empty.

Previously these requests failed because the country Makefile still listed two deleted scripts.
"""
import warnings

import pytest
import yaml

from lsms_library import Country
from lsms_library.paths import countries_root

ROUNDS = ['1985-86', '1986-87', '1987-88', '1988-89']


@pytest.mark.parametrize('backend', [None, 'make'])
@pytest.mark.parametrize('waves', [ROUNDS[:1], ROUNDS[-1:], ROUNDS], ids=','.join)
@pytest.mark.parametrize('table', ['food_acquired', 'shocks'])
def test_the_request_is_empty_with_the_declared_shape(table, waves, backend, tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    if backend:
        monkeypatch.setenv('LSMS_BUILD_BACKEND', backend)
    else:
        monkeypatch.delenv('LSMS_BUILD_BACKEND', raising=False)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        served = getattr(Country('CotedIvoire', preload_panel_ids=False), table)(waves=waves)
    scheme = (countries_root() / 'CotedIvoire' / '_' / 'data_scheme.yml').read_text()
    declared = yaml.load(scheme, Loader=yaml.BaseLoader)['Data Scheme'][table]
    index = [level.strip() for level in declared.pop('index').strip('()').split(',')]
    assert len(served) == 0
    assert set(index) <= set(served.index.names)
    assert set(declared) - {'materialize'} <= set(served.columns)


def test_every_country_rule_has_its_script():
    """A rule for a country table whose script is gone turns "no such table" into a failure."""
    folder = countries_root() / 'CotedIvoire' / '_'
    makefile = (folder / 'Makefile').read_text()
    rules = [line for line in makefile.splitlines() if line.startswith('$(VAR_DIR)/')]
    assert not [rule for rule in rules
                if not (folder / f"{rule.split('/')[1].split('.')[0]}.py").exists()]


def test_each_named_wave_rule_has_a_wave_script():
    country = countries_root() / 'CotedIvoire'
    lines = (country / '_' / 'Makefile').read_text().splitlines()
    names = [line.split('/')[3].split('.')[0] for line in lines if line.startswith('../%/_/')]
    assert 'livestock' in names
    assert all(any(country.glob(f'*/_/{name}.py')) for name in names)

"""Only real ECVMA physical absences may join an owned EHCVM plot build.

GH #2187 (2026-12-21) gives both ECVMA visits a producer and drops
``absent_physical_waves`` from the registry, so on the shipped config nothing
is proved absent (``test_shipped_config_proves_no_absence``).  The proof's own
rules stay pinned against the PRE-#2187 config -- the old registry entry
restored and the two ECVMA wave scripts removed from a copy -- until the code
is removed from ``country.py``.
"""
from pathlib import Path
import shutil

import pytest

from lsms_library import Country, country


ROOT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Niger'
TABLE = 'plot_features'
OLD = ('2011-12', '2014-15')
POSITIVE = ('2018-19', '2021-22')
MIXED = [OLD[0], POSITIVE[1]]


@pytest.fixture
def configured_niger(tmp_path, monkeypatch):
    monkeypatch.setattr(country, 'countries_root', lambda: tmp_path)
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    # A Make-driven pytest inherits flags, even for an otherwise stock fixture.
    for name in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        monkeypatch.delenv(name, raising=False)
    config = tmp_path / 'Niger'
    for wave in ('', *OLD, *POSITIVE):
        shutil.copytree(ROOT / wave / '_', config / wave / '_',
                        ignore=shutil.ignore_patterns('__pycache__', '*.parquet', '*.dta'))
    return config


#: The registry entry before GH #2187 (base 8034b77db).
PRE_2187_ENTRY = '''Independent Wave Leaves:
  plot_features:
    make: "59812b5bb240b8b3a72b87e232a071a5c13eab6ecc4c86fb0d0946f48fb6ae10"
    scripts:
      "2018-19": "8056fd228e38b3f0980258c11ad0b3c5184d52474eba941a7508aebb4380daf2"
      "2021-22": "cfb2d41ed96623f17d648364d92294c6549bb21dcf18206935b4aa10745a4fe5"
    absent_physical_waves: ["2011-12", "2014-15"]
'''


@pytest.fixture
def pre_2187(configured_niger):
    registry = configured_niger / '_' / 'data_scheme.yml'
    text = registry.read_text()
    start = text.index('Independent Wave Leaves:\n  plot_features:\n')
    end = text.index('  # GH #1742', start)
    registry.write_text(text[:start] + PRE_2187_ENTRY + text[end:])
    for wave in OLD:
        (configured_niger / wave / '_' / f'{TABLE}.py').unlink()
    return configured_niger


def test_shipped_config_proves_no_absence(configured_niger):
    request = Country('Niger', preload_panel_ids=False)
    for waves in (MIXED, [*OLD, *POSITIVE], list(OLD), list(POSITIVE)):
        assert request._owned_mixed_wave_absences(TABLE, waves) == frozenset()


def test_niger_mixed_positive_only_scope(pre_2187):
    request = Country('Niger', preload_panel_ids=False)
    assert request._owned_mixed_wave_absences(TABLE, MIXED) == frozenset(MIXED[:1])
    assert request._owned_mixed_wave_absences(TABLE, [*OLD, *POSITIVE]) == frozenset(OLD)
    assert not request._owned_mixed_wave_absences(TABLE, OLD)
    assert not request._owned_mixed_wave_absences(TABLE, POSITIVE)
    assert not request._owned_mixed_wave_absences('plot_inputs', MIXED)


@pytest.mark.parametrize('change', ['stage', 'yaml', 'script', 'link', 'logical',
                                    'make-backend', 'no-cache', 'makefiles'])
def test_niger_declines_changed_physical_scope(pre_2187, monkeypatch, change):
    root = pre_2187
    request = Country('Niger', preload_panel_ids=False)
    assert request._owned_mixed_wave_absences(TABLE, MIXED) == frozenset(MIXED[:1])
    # Competing physical declarations are on the intentionally unselected
    # old sibling. A full reviewed graph, not just a hit, is needed.
    sibling = root / OLD[1] / '_'
    if change == 'stage':
        assert not request._resolve_materialize_stages(TABLE, [OLD[1]])
        (root / 'dvc.yaml').write_text(
            'stages:\n  materialize:\n    foreach:\n      introduced:\n'
            '        country: Niger\n        wave: "2014-15"\n'
            '        table: plot_features\n    do:\n      outs:\n'
            '        - 2014-15/_/plot_features.parquet\n')
        assert not request._resolve_materialize_stages(TABLE, [OLD[1]])
        assert ('Niger', OLD[1], TABLE) in country._read_materialize_stage_map(str(root.parent))
    elif change == 'yaml':
        info = sibling / 'data_info.yml'
        info.write_text(info.read_text() + '\nplot_features: !make\n')
    elif change == 'script':
        (sibling / 'plot_features.py').write_text('# Unreviewed fixture declaration.\n')
    elif change == 'link':
        (sibling / 'plot_features.py').symlink_to('fixture-unavailable')
    elif change == 'logical':
        registry = root / '_' / 'data_scheme.yml'
        with registry.open('a') as config:
            config.write('\nLogical Table Waves:\n  plot_features: ["2018-19", "2021-22"]\n')
    elif change == 'make-backend':
        monkeypatch.setenv('LSMS_BUILD_BACKEND', 'make')
    elif change == 'no-cache':
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
    else:
        include = root.parent / 'fixture-include.mk'
        include.write_text('# Harmless explicit Make include.\n')
        monkeypatch.setenv('MAKEFILES', str(include))
    assert not request._owned_mixed_wave_absences(TABLE, MIXED)
    assert not Country('Niger', preload_panel_ids=False)._owned_mixed_wave_absences(TABLE, MIXED)

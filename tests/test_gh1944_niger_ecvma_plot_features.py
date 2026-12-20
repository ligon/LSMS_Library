"""GH #1944: a request for only Niger's ECVMA visits is answered with no rows.

2011-12 and 2014-15 have no ``plot_features`` producer, so the country
compiler (``Niger/_/plot_features.py``) reads only the two EHCVM Wave outputs.
A cold old-only request used to run it against outputs nothing had built and
raise ``CalledProcessError``.  The answer is now the declared empty frame,
proved by the same reviewed physical-absence check the mixed route uses
(``Country._owned_mixed_wave_absences``), and never reaches the orchestrator.
Config-only: the fixture copies the Niger ``_/`` trees and reads no data.
"""
from pathlib import Path
import shutil

import pandas as pd
import pytest

from lsms_library import Country, country
from lsms_library.paths import data_root


ROOT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Niger'
TABLE = 'plot_features'
OLD = ('2011-12', '2014-15')
POSITIVE = ('2018-19', '2021-22')
DECLARED = ['Area', 'AreaUnit', 'AreaSelfReported', 'Tenure', 'TenureSystem',
            'PlotCertificate', 'SoilType', 'SoilFertility', 'Irrigated']


@pytest.fixture
def configured_niger(tmp_path, monkeypatch):
    config_root = tmp_path / 'countries'
    monkeypatch.setattr(country, 'countries_root', lambda: config_root)
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    for name in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        monkeypatch.delenv(name, raising=False)
    config = config_root / 'Niger'
    for wave in ('', *OLD, *POSITIVE):
        shutil.copytree(ROOT / wave / '_', config / wave / '_',
                        ignore=shutil.ignore_patterns('__pycache__', '*.parquet', '*.dta'))
    return config


def _no_orchestrator(monkeypatch):
    def refuse(self, *args, **kwargs):
        raise AssertionError('an ECVMA-only plot_features request reached the builder')
    monkeypatch.setattr(country.Country, '_aggregate_wave_data', refuse)


@pytest.mark.parametrize('waves', [[OLD[0]], [OLD[1]], list(OLD)])
def test_ecvma_only_request_is_the_declared_empty_frame(configured_niger, monkeypatch, waves):
    _no_orchestrator(monkeypatch)
    answer = Country('Niger', preload_panel_ids=False).plot_features(waves=waves)
    assert isinstance(answer, pd.DataFrame) and answer.empty
    assert list(answer.index.names) == ['i', 't', 'v', 'plot_id']
    assert list(answer.columns) == DECLARED
    # An answer, never a cache: nothing is written under the data root.
    assert not list(Path(data_root()).rglob('*.parquet'))


def test_mixed_and_positive_requests_keep_the_ordinary_route(configured_niger):
    request = Country('Niger', preload_panel_ids=False)
    answer = request._niger_ecvma_plot_features_answer
    assert answer([OLD[0]], TABLE, None) is not None
    assert answer([OLD[0], POSITIVE[1]], TABLE, None) is None
    assert answer(list(POSITIVE[:1]), TABLE, None) is None
    assert answer([], TABLE, None) is None
    assert answer(None, TABLE, None) is None
    assert answer([OLD[0]], 'plot_inputs', None) is None
    assert answer([OLD[0]], 'plot_labor', None) is None


@pytest.mark.parametrize('change', ['stage', 'yaml', 'script', 'link', 'logical', 'registry',
                                    'make-backend', 'no-cache', 'makefiles', 'assume',
                                    'compiler', 'compiler-link', 'compiler-missing'])
def test_changed_scope_declines(configured_niger, monkeypatch, change):
    root = configured_niger
    sibling = root / OLD[1] / '_'
    if change == 'stage':
        (root / 'dvc.yaml').write_text(
            'stages:\n  materialize:\n    foreach:\n      introduced:\n'
            '        country: Niger\n        wave: "2014-15"\n'
            '        table: plot_features\n    do:\n      outs:\n'
            '        - 2014-15/_/plot_features.parquet\n')
    elif change == 'yaml':
        info = sibling / 'data_info.yml'
        info.write_text(info.read_text() + '\nplot_features: !make\n')
    elif change == 'script':
        (sibling / 'plot_features.py').write_text('# Unreviewed fixture declaration.\n')
    elif change == 'link':
        (sibling / 'plot_features.py').symlink_to('fixture-unavailable')
    elif change == 'logical':
        with (root / '_' / 'data_scheme.yml').open('a') as config:
            config.write('\nLogical Table Waves:\n  plot_features: ["2018-19", "2021-22"]\n')
    elif change == 'registry':
        registry = root / '_' / 'data_scheme.yml'
        text = registry.read_text()
        old = 'absent_physical_waves: ["2011-12", "2014-15"]'
        assert old in text
        registry.write_text(text.replace(old, 'absent_physical_waves: ["2011-12"]'))
    elif change == 'make-backend':
        monkeypatch.setenv('LSMS_BUILD_BACKEND', 'make')
    elif change == 'no-cache':
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
    elif change in ('compiler', 'compiler-link', 'compiler-missing'):
        # The country compiler is pinned too (review F2): a changed, linked or
        # missing compiler keeps the ordinary route.
        compiler = root / '_' / f'{TABLE}.py'
        if change == 'compiler':
            compiler.write_text(compiler.read_text() + '\n# Unreviewed compiler edit.\n')
        elif change == 'compiler-link':
            target = root.parent / 'compiler.py'
            target.write_bytes(compiler.read_bytes())
            compiler.unlink()
            compiler.symlink_to(target)
        else:
            compiler.unlink()
    elif change == 'makefiles':
        include = root.parent / 'fixture-include.mk'
        include.write_text('# Harmless explicit Make include.\n')
        monkeypatch.setenv('MAKEFILES', str(include))
    kwargs = {'assume_cache_fresh': True} if change == 'assume' else {}
    request = Country('Niger', preload_panel_ids=False, **kwargs)
    # The changed scope covers the requested visit itself.
    assert request._niger_ecvma_plot_features_answer([OLD[1]], TABLE, None) is None


def test_every_requested_visit_must_be_certified(configured_niger, monkeypatch):
    """Both gates are subset tests, not intersections (review F3).

    The real proof certifies both ECVMA visits or neither, so these stubs
    stand in for a proof of one visit, and for a proof that wrongly certified
    an EHCVM visit.
    """
    proof = {'value': frozenset({OLD[0]})}
    monkeypatch.setattr(country.Country, '_owned_mixed_wave_absences',
                        lambda self, method, waves: proof['value'])
    answer = Country('Niger', preload_panel_ids=False)._niger_ecvma_plot_features_answer
    assert answer([OLD[0]], TABLE, None) is not None
    assert answer([OLD[1]], TABLE, None) is None
    assert answer(list(OLD), TABLE, None) is None
    proof['value'] = frozenset({*OLD, POSITIVE[0]})
    assert answer(list(OLD), TABLE, None) is not None
    assert answer([OLD[0], POSITIVE[0]], TABLE, None) is None


def test_warm_answer_matches_the_ordinary_slice():
    """Cache-gated: on a root holding the all-waves table, both routes agree."""
    cache = Path(data_root()) / 'Niger' / 'var' / f'{TABLE}.parquet'
    if not cache.exists():
        pytest.skip('no warm Niger plot_features cache in this data root')
    for waves in ([OLD[0]], [OLD[1]], list(OLD)):
        answer = Country('Niger')._niger_ecvma_plot_features_answer(waves, TABLE, None)
        assert answer is not None
        with pytest.MonkeyPatch.context() as local:
            local.setattr(country.Country, '_niger_ecvma_plot_features_answer',
                          lambda self, *a, **k: None)
            ordinary = Country('Niger').plot_features(waves=waves)
        assert ordinary.empty
        assert list(answer.index.names) == list(ordinary.index.names)
        assert list(answer.columns) == list(ordinary.columns)
        pd.testing.assert_frame_equal(answer, ordinary)

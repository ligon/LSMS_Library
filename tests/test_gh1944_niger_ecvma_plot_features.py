"""GH #1944, as changed by GH #2187: Niger's ECVMA ``plot_features`` visits.

What this file pinned until 2026-12-21: 2011-12 and 2014-15 had no
``plot_features`` producer, and the registry declared them
``absent_physical_waves``.  A request for only those visits was answered with
the declared empty frame, proved by the GH #1831 physical-absence check
(``Country._owned_mixed_wave_absences``), without reaching the orchestrator
(``Country._niger_ecvma_plot_features_answer``).

What it pins now: GH #2187 gives both visits a Section 1 producer and drops the
absence from the registry, so on the shipped config the proof declines and an
ECVMA-only request takes the ordinary route and returns rows (the cache-gated
test compares it with the all-waves slice).  The two methods are still in
``country.py``; until they are removed, the tests of their scope and subset
rules run against the PRE-#2187 config (``pre_2187``: the old registry entry
restored and the two wave scripts removed from a copy), so the code is still
pinned as written.  Config-only: the fixtures copy the Niger ``_/`` trees and
read no data.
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
DECLARED = ['Area', 'AreaUnit', 'AreaSelfReported', 'MeasuredArea', 'GPSMeasured',
            # GH #2361 to #2364
            'AreaCheck', 'CurrentUse', 'NonUseReason', 'RainySeasonUse', 'RainySeasonArea',
            'RainySeasonAreaStatus', 'NotMeasuredReason', 'DistanceFromHome', 'TransportMode',
            'TravelMinutes', 'ParcelSalePrice', 'ParcelSalePriceStatus', 'ParcelRentalValue',
            'ParcelRentalValueStatus', 'ParcelRentOrPledge', 'ParcelRentOrPledgeStatus',
            'SecondVisitLink', 'SecondVisitGPSArea', 'SecondVisitGPSStatus',
            'SecondVisitGPSComparison', 'SecondVisitSurveyedBefore', 'SecondVisitRainySeasonUse',
            'Tenure', 'TenureSystem', 'PlotCertificate', 'SoilType', 'SoilFertility',
            'Irrigated']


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


#: The registry entry before GH #2187 (base 8034b77db).
PRE_2187_ENTRY = '''Independent Wave Leaves:
  plot_features:
    make: "59812b5bb240b8b3a72b87e232a071a5c13eab6ecc4c86fb0d0946f48fb6ae10"
    scripts:
      "2018-19": "8056fd228e38b3f0980258c11ad0b3c5184d52474eba941a7508aebb4380daf2"
      "2021-22": "cfb2d41ed96623f17d648364d92294c6549bb21dcf18206935b4aa10745a4fe5"
    absent_physical_waves: ["2011-12", "2014-15"]
'''


def restore_pre_2187(config):
    """Put the copied Niger config back to its pre-#2187 plot leaves."""
    registry = config / '_' / 'data_scheme.yml'
    text = registry.read_text()
    start = text.index('Independent Wave Leaves:\n  plot_features:\n')
    end = text.index('  # GH #1742', start)
    registry.write_text(text[:start] + PRE_2187_ENTRY + text[end:])
    for wave in OLD:
        (config / wave / '_' / f'{TABLE}.py').unlink()
    return config


@pytest.fixture
def pre_2187(configured_niger):
    return restore_pre_2187(configured_niger)


def test_shipped_config_declines_the_absence_answer(configured_niger):
    """GH #2187: both ECVMA visits are produced, so nothing is proved absent."""
    for wave in OLD:
        assert (configured_niger / wave / '_' / f'{TABLE}.py').is_file()
    request = Country('Niger', preload_panel_ids=False)
    for waves in ([OLD[0]], [OLD[1]], list(OLD), [*OLD, *POSITIVE], [OLD[0], POSITIVE[1]]):
        assert request._owned_mixed_wave_absences(TABLE, waves) == frozenset()
    for waves in ([OLD[0]], [OLD[1]], list(OLD)):
        assert request._niger_ecvma_plot_features_answer(waves, TABLE, None) is None


def _no_orchestrator(monkeypatch):
    def refuse(self, *args, **kwargs):
        raise AssertionError('an ECVMA-only plot_features request reached the builder')
    monkeypatch.setattr(country.Country, '_aggregate_wave_data', refuse)


@pytest.mark.parametrize('waves', [[OLD[0]], [OLD[1]], list(OLD)])
def test_pre_2187_ecvma_only_request_is_the_declared_empty_frame(pre_2187, monkeypatch, waves):
    _no_orchestrator(monkeypatch)
    answer = Country('Niger', preload_panel_ids=False).plot_features(waves=waves)
    assert isinstance(answer, pd.DataFrame) and answer.empty
    assert list(answer.index.names) == ['i', 't', 'v', 'plot_id']
    assert list(answer.columns) == DECLARED
    # An answer, never a cache: nothing is written under the data root.
    assert not list(Path(data_root()).rglob('*.parquet'))


def test_pre_2187_mixed_and_positive_requests_keep_the_ordinary_route(pre_2187):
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
def test_pre_2187_changed_scope_declines(pre_2187, monkeypatch, change):
    root = pre_2187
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


def test_pre_2187_every_requested_visit_must_be_certified(pre_2187, monkeypatch):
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


def test_warm_ecvma_only_request_is_the_ordinary_slice():
    """Cache-gated: on a root holding the all-waves table, an ECVMA-only
    request is the ordinary route, with rows, and equals the slice."""
    import numpy as np
    from lsms_library.local_tools import read_parquet_cache_hash
    cache = Path(data_root()) / 'Niger' / 'var' / f'{TABLE}.parquet'
    if not cache.exists():
        pytest.skip('no warm Niger plot_features cache in this data root')
    niger = Country('Niger')
    if read_parquet_cache_hash(cache) != niger._table_cache_hash(TABLE, niger.waves):
        pytest.skip('warm Niger plot_features cache is stale for this checkout')
    whole = niger.plot_features()
    t = np.asarray(whole.index.get_level_values('t'))
    for waves in ([OLD[0]], [OLD[1]], list(OLD)):
        assert Country('Niger')._niger_ecvma_plot_features_answer(waves, TABLE, None) is None
        ordinary = Country('Niger').plot_features(waves=waves)
        assert len(ordinary) > 0
        pd.testing.assert_frame_equal(ordinary, whole[np.isin(t, waves)])

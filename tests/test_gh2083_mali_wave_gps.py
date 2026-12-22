"""Mali EHCVM ``Wave.cluster_features`` serves numeric GPS on every read (GH #2083).

The coordinates are read with their value labels, so after the GH #1983
decode they arrive as floats and NA in an ``object`` column.  The L2-wave write
(``to_parquet``) stringifies every ``object`` column, so the first ordinary read
and every warm read returned text while ``LSMS_NO_CACHE`` returned floats
(measured cold at ``04325397a``: 362,183 numbers in 2018-19 and 6,119 in
2021-22, none equal to its number on the cached reads).  Each wave's
``mapping.cluster_features`` hook now casts before the write.

The reader is replaced by a frame of the post-decode shape (numbers and NA in
an ``object`` column), so no survey file is needed.  Removing either wave's
hook fails ``test_wave_gps_is_numeric_on_every_read`` for that wave.

A value that is not a number raises the hook's own ``ClusterGpsError``, an
``Exception`` subclass (review of PR #2205, F6, 2026-12-21).  The ``ValueError``
it used to be was caught by ``Country._market_lookup``, which skipped the wave,
so a ``market=`` request served that wave's rows with ``m`` NA and only a
warning.  ``test_market_lookup_raises_rather_than_skipping_the_wave`` fails if
the class subclasses ``ValueError`` again (measured, ledger
``sweep-ehcvm-a-followup-20261221.md``).
"""
import os
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.paths import data_root

_COLUMNS = {
    # wave: (region, milieu, latitude, longitude) source names
    '2018-19': ('region', 'milieu', 'coordonnes_gps__Latitude', 'coordonnes_gps__Longitude'),
    '2021-22': ('s00q01', 's00q04', 'GPS__Latitude', 'GPS__Longitude'),
}
_LAT = [12.5, None, 13.75, 14.0]
_LON = [-8.25, None, -4.5, -1.125]


def _raw(wave, lat=_LAT):
    region, milieu, la, lo = _COLUMNS[wave]
    return pd.DataFrame({
        'grappe': [1, 2, 3, 4], 'menage': [1, 1, 1, 1],
        region: 'Kayes', milieu: 'Rural',
        la: pd.Series(lat, dtype=object), lo: pd.Series(_LON, dtype=object),
    })


@pytest.fixture
def private_root(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()
    yield tmp_path
    data_root.cache_clear()


def _read(wave):
    return ll.Country('Mali', preload_panel_ids=False)[wave].cluster_features()


@pytest.mark.parametrize('wave', sorted(_COLUMNS))
def test_wave_gps_is_numeric_on_every_read(wave, private_root, monkeypatch):
    raw = _raw(wave)
    with patch.object(local_tools, 'get_dataframe', side_effect=lambda *a, **k: raw.copy()):
        frames = {}
        for mode in ('cold', 'warm', 'bypass'):
            if mode == 'bypass':
                monkeypatch.setenv('LSMS_NO_CACHE', '1')
            frames[mode] = _read(wave)
        assert (private_root / 'Mali' / wave / '_' / 'cluster_features.parquet').exists()
    for mode, df in frames.items():
        for col, expected in (('Latitude', _LAT), ('Longitude', _LON)):
            got = df[col]
            assert got.dtype == np.float64, (mode, col, got.dtype)
            want = pd.Series(expected, dtype=float)
            values = got.groupby(level='v').first().sort_index(key=lambda s: s.astype(int))
            np.testing.assert_array_equal(values.to_numpy(), want.to_numpy())
    pd.testing.assert_frame_equal(frames['cold'], frames['warm'])
    pd.testing.assert_frame_equal(frames['cold'], frames['bypass'])


_BAD_LAT = [12.5, 'missing', 13.75, 14.0]
#: What a failed-build or absent-source handler catches somewhere in the
#: library; the refusal must be none of them (GH #1546).
_BUILTIN_FAILURES = (ValueError, TypeError, KeyError, RuntimeError, OSError)


def _assert_refusal(exc):
    assert type(exc).__name__ == 'ClusterGpsError', repr(exc)
    assert type(exc).__bases__ == (Exception,), type(exc).__mro__
    assert not isinstance(exc, _BUILTIN_FAILURES), type(exc).__mro__
    assert 'not a number' in str(exc)


@pytest.mark.parametrize('wave', sorted(_COLUMNS))
def test_an_undecoded_label_raises(wave, private_root):
    raw = _raw(wave, lat=_BAD_LAT)
    with patch.object(local_tools, 'get_dataframe', side_effect=lambda *a, **k: raw.copy()):
        with pytest.raises(Exception) as info:
            _read(wave)
    _assert_refusal(info.value)


class _EhcvmWaves(ll.Country):
    """Mali with its two EHCVM waves only, so no EAC-I source is read."""

    @property
    def waves(self):
        return sorted(_COLUMNS)


def _by_wave(bad):
    """A reader that answers each wave's cover with that wave's frame."""
    frames = {w: _raw(w, lat=_BAD_LAT if w in bad else _LAT) for w in _COLUMNS}

    def read(*a, **k):
        name = str(a[0] if a else k.get('fn'))
        return frames['2021-22' if 'mli2021' in name else '2018-19'].copy()
    return read


def test_market_lookup_serves_both_waves_when_both_are_numbers(private_root):
    with patch.object(local_tools, 'get_dataframe', side_effect=_by_wave(bad=())):
        lookup = _EhcvmWaves('Mali', preload_panel_ids=False)._market_lookup('Region')
    assert sorted(lookup['t'].unique()) == sorted(_COLUMNS)
    assert len(lookup) == 8 and lookup['m'].notna().all()


@pytest.mark.parametrize('wave', sorted(_COLUMNS))
def test_market_lookup_raises_rather_than_skipping_the_wave(wave, private_root):
    """``_market_lookup`` skips a wave on ``ValueError``; the refusal is not one."""
    with patch.object(local_tools, 'get_dataframe', side_effect=_by_wave(bad=(wave,))):
        with pytest.raises(Exception) as info:
            _EhcvmWaves('Mali', preload_panel_ids=False)._market_lookup('Region')
    _assert_refusal(info.value)

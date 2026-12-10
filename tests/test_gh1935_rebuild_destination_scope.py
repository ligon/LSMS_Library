"""Ordinary warnings follow a real managed Country publication destination."""
from pathlib import Path
import warnings

import pytest

from lsms_library import country
from tests.test_gh1831_tanzania_livestock_publication import (
    MODERN, TABLE, _answer, _exact, _receipt, pytestmark, stock,
)

CHOSEN = MODERN[:1]
WARNING = country.CacheRebuildWarning


@pytest.fixture(autouse=True)
def isolated_history(monkeypatch):
    # Test isolation only. Never reset between the two public calls.
    monkeypatch.setattr(country, '_REBUILD_HISTORY', {})


def _invoke(model):
    return model.livestock(waves=CHOSEN)


def _reasons(capture):
    return [x.message.reason for x in capture
            if isinstance(x.message, WARNING)
            and (x.message.country, x.message.table) == ('Tanzania', TABLE)]


def _expected(model):
    return model._table_cache_hash(TABLE, list(model.waves))


def _first(stock):
    with stock.managed('domain-A') as dest:
        assert not dest.exists()
        model = stock.fresh()
        expected = _expected(model)
        with warnings.catch_warnings(record=True) as capture:
            warnings.simplefilter('always', category=WARNING)
            frame = _invoke(model)
        assert not _reasons(capture)
        _answer(frame, CHOSEN)
        receipt = _receipt(dest)
        assert receipt[:2] == (expected, CHOSEN)
    return dest, receipt, frame


@pytest.mark.parametrize('mode', ['ordinary', 'warnings-as-errors'])
def test_independent_cold_destination_is_not_a_repeat(stock, mode):
    first, before, expected = _first(stock)
    with stock.managed('domain-B') as dest:
        assert dest != first and not dest.parent.exists()
        model = stock.fresh()
        assert _expected(model) == before[0]
        with warnings.catch_warnings(record=True) as capture:
            warnings.simplefilter('error' if mode == 'warnings-as-errors' else 'always',
                                  category=WARNING)
            result = _invoke(model)
        _exact(result, expected)
        admitted = _receipt(dest)
        assert admitted[:2] == before[:2] and _receipt(first) == before
        assert not _reasons(capture)
        with warnings.catch_warnings(record=True) as warm:
            warnings.simplefilter('always', category=WARNING)
            _exact(_invoke(stock.fresh()), expected)
        assert not _reasons(warm)
        assert _receipt(dest) == admitted


def test_same_destination_failed_publication_is_still_a_repeat(stock):
    with stock.managed('blocked-destination') as dest:
        # Deny creation of the destination directory for this private fixture
        # without changing permissions or replacing the library's writer.
        dest.parent.parent.mkdir(parents=True)
        dest.parent.write_text('fixture blocks directory creation')
        expected = _expected(stock.fresh())
        for reasons in ([], ['repeat: no parquet']):
            model = stock.fresh()
            assert _expected(model) == expected and not dest.exists()
            with warnings.catch_warnings(record=True) as capture:
                warnings.simplefilter('always', category=WARNING)
                with pytest.raises(FileExistsError) as refused:
                    _invoke(model)
            assert Path(refused.value.filename) == dest.parent
            assert _reasons(capture) == reasons
            assert not dest.exists() and dest.parent.read_text() == 'fixture blocks directory creation'

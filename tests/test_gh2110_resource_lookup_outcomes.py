"""GH #2110: a denied or failed resources lookup is not a missing Stata zip.

Credential-free: ``urllib.request.urlopen`` is replaced, and any socket use
fails the test.
"""
from __future__ import annotations

import io
import json
import logging
import socket
import urllib.error
import urllib.request
from types import SimpleNamespace

import pytest

from lsms_library import data_access as access, local_tools

BASE = "https://microdata.worldbank.org/index.php"
KEY = "invented-test-key-0000"


class _Resp(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def _http(code, body=b""):
    return urllib.error.HTTPError(f"{BASE}/api/resources/X", code, "status",
                                  hdrs=None, fp=io.BytesIO(body))


STATA = {"resources": [{"filename": "TZA_2008_NPS_v03_M_STATA11.zip",
                        "title": "Stata", "_links": {"download": f"{BASE}/dl/1"}}]}
CASES = {  # name: (factory of a fresh answer, outcome, status)
    "denied-400": (lambda: _http(400, json.dumps({"status": "failed", "errors":
                   "Access denied to study resources"}).encode()), "denied", 400),
    "denied-401": (lambda: _http(401), "denied", 401),
    "denied-403": (lambda: _http(403), "denied", 403),
    "unrelated-400": (lambda: _http(400, json.dumps({"errors": "Invalid request parameter"}).encode()),
                      "http", 400),
    "400-no-json": (lambda: _http(400, b"<html>bad request</html>"), "http", 400),
    "server-500": (lambda: _http(500), "http", 500),
    "timeout": (lambda: TimeoutError("timed out"), "transport", None),
    "dns": (lambda: urllib.error.URLError("name resolution failed"), "transport", None),
    "malformed-json": (lambda: b"{not json", "malformed", None),
    "not-a-dict": (lambda: b"[1, 2]", "malformed", None),
    "no-resources-key": (lambda: b'{"status": "success"}', "malformed", None),
    "empty-list": (lambda: b'{"resources": []}', "empty", 200),
    "no-stata": (lambda: json.dumps({"resources": [{"filename": "x_SPSS.zip",
                                                    "title": "SPSS"}]}).encode(), "empty", 200),
}


@pytest.fixture
def no_network(monkeypatch):
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("network"))
    monkeypatch.setattr(socket.socket, "connect", lambda *a, **k: pytest.fail("network"))


def _answer(monkeypatch, factory):
    def urlopen(req, timeout=None):
        assert req.get_header("X-api-key") == KEY
        answer = factory()
        if isinstance(answer, BaseException):
            raise answer
        return _Resp(answer)
    monkeypatch.setattr(urllib.request, "urlopen", urlopen)


@pytest.mark.parametrize("case", sorted(CASES))
def test_each_failure_has_its_own_outcome(case, monkeypatch, no_network):
    answer, outcome, status = CASES[case]
    _answer(monkeypatch, answer)
    miss = access._find_stata_zip_url(BASE, "TZA_2008_NPS_v03_M", KEY)
    assert not miss
    assert (miss.outcome, miss.status) == (outcome, status)


def test_a_stata_resource_is_found(monkeypatch, no_network):
    _answer(monkeypatch, lambda: json.dumps(STATA).encode())
    assert access._find_stata_zip_url(BASE, "X", KEY) == (
        f"{BASE}/dl/1", "TZA_2008_NPS_v03_M_STATA11.zip")


@pytest.mark.parametrize("case", sorted(CASES))
def test_only_an_empty_search_reports_a_missing_archive(case, caplog):
    answer, outcome, status = CASES[case]
    with caplog.at_level(logging.WARNING, logger=access.logger.name):
        access._report_stata_lookup_miss(access._StataLookupMiss(outcome, status),
                                         "76", "TZA_2008_NPS_v03_M",
                                         f"{BASE}/catalog/76")
    text = caplog.text
    assert ("No Stata zip found" in text) == (outcome == "empty")
    if outcome != "empty":
        assert "catalog 76" in text and outcome in text
        assert (f"HTTP {status}" in text) == (status is not None)
        assert KEY not in text and "api/resources" not in text and "errors" not in text


def test_none_keeps_the_pre_2110_message(caplog):
    """A test double that returns None still means an empty search."""
    with caplog.at_level(logging.WARNING, logger=access.logger.name):
        access._report_stata_lookup_miss(None, "76", "X", f"{BASE}/catalog/76")
    assert "No Stata zip found for X" in caplog.text


@pytest.fixture
def routes(tmp_path, monkeypatch, no_network):
    countries = tmp_path / "countries"
    doc = countries / "Tanzania/2008-15/Documentation/SOURCE.org"
    doc.parent.mkdir(parents=True)
    doc.write_text(f"{BASE}/catalog/76\n#+CATALOG_ID: 76\n#+PROVENANCE_SOURCE: worldbank\n")
    monkeypatch.setattr(access, "_COUNTRIES_DIR", countries)
    monkeypatch.setattr(access, "_fetch_destination",
                        lambda path, populate_cache=False: (countries if populate_cache
                                                            else tmp_path / "output") / path)
    monkeypatch.setattr(access, "permissions", lambda *a: {"dvc": "read", "wb_api": "read"})
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled", lambda *a: None)
    monkeypatch.setattr(local_tools, "_dvc_cache_path", lambda *a: None)
    monkeypatch.setattr(local_tools, "DVCFS", SimpleNamespace(exists=lambda *a: False))
    monkeypatch.setattr(access, "_ACQUIRED_RELEASES", {})
    monkeypatch.setattr(access.config, "microdata_api_key", lambda: KEY)
    monkeypatch.setattr(access, "_get_catalog_idno", lambda url: "TZA_2008_NPS_v03_M")
    for name in ("_download_and_extract", "_extract_all_from_zip"):
        monkeypatch.setattr(access, name, lambda *a, **k: pytest.fail("download started"))
    return tmp_path


@pytest.mark.parametrize("populate", [False, True])
@pytest.mark.parametrize("case", ["denied-400", "denied-403", "unrelated-400", "timeout",
                                  "malformed-json", "empty-list"])
def test_a_miss_starts_no_download_and_stamps_nothing(case, populate, routes, monkeypatch, caplog):
    answer, outcome, _ = CASES[case]
    _answer(monkeypatch, answer)
    doc = routes / "countries/Tanzania/2008-15/Documentation/SOURCE.org"
    before = doc.read_text()
    with caplog.at_level(logging.WARNING, logger=access.logger.name):
        got = access.get_data_file("Tanzania/2008-15/Data/HH_SEC_A.dta", populate_cache=populate)
    assert got is None
    assert access._ACQUIRED_RELEASES == {}
    assert doc.read_text() == before
    assert ("No Stata zip found" in caplog.text) == (outcome == "empty")

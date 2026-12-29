"""GH #2024: an L1 blob already on disk is a local hit for ``get_data_file``.

Offline and credential-free: the permission gate, the S3 fetch, DVC and the
network all fail the test if they are reached on a hit.
"""
from __future__ import annotations

import hashlib
import socket
from types import SimpleNamespace

import pytest

from lsms_library import data_access as access, local_tools

REL = "Ethiopia/2011-12/Data/sect5a_hh_w1.dta"
PAYLOAD = b"invented stata bytes \x00\x01"
MD5 = hashlib.md5(PAYLOAD).hexdigest()


@pytest.fixture
def tree(tmp_path, monkeypatch):
    countries = tmp_path / "countries"
    cache = tmp_path / "data" / "dvc-cache"
    out = tmp_path / "data"
    sidecar = countries / (REL + ".dvc")
    sidecar.parent.mkdir(parents=True)
    sidecar.write_text(f"outs:\n- md5: {MD5}\n  size: {len(PAYLOAD)}\n  path: sect5a_hh_w1.dta\n")
    calls = []
    monkeypatch.setattr(access, "_COUNTRIES_DIR", countries)
    monkeypatch.setattr(local_tools, "_COUNTRIES_DIR", countries)
    monkeypatch.setattr(local_tools, "_DVC_CACHE_DIR", cache)
    monkeypatch.setattr(access, "data_root", lambda *a, **k: out)

    def perms(*a):
        calls.append("permissions")
        return {}
    monkeypatch.setattr(access, "permissions", perms)
    monkeypatch.setattr(local_tools, "_ensure_dvc_pulled",
                        lambda *a, **k: pytest.fail("remote fetch on a local hit"))
    monkeypatch.setattr(local_tools, "DVCFS", SimpleNamespace(
        exists=lambda *a: pytest.fail("DVC on a local hit")))
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("network"))
    monkeypatch.setattr(socket.socket, "connect", lambda *a, **k: pytest.fail("network"))
    return SimpleNamespace(countries=countries, cache=cache, out=out, sidecar=sidecar, calls=calls)


def _blob(cache, layout):
    p = (cache / MD5[:2] / MD5[2:] if layout == "flat"
         else cache / "files" / "md5" / MD5[:2] / MD5[2:])
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(PAYLOAD)
    return p


@pytest.mark.parametrize("layout", ["flat", "files/md5"])
def test_a_local_blob_is_served_without_any_remote_step(tree, layout):
    _blob(tree.cache, layout)
    got = access.get_data_file(REL)
    assert got == tree.out / REL
    assert got.name == "sect5a_hh_w1.dta"              # the extension survives
    assert got.read_bytes() == PAYLOAD
    assert tree.calls == []                            # no permission gate
    assert not list(got.parent.glob(".*.part"))       # no partial file left
    assert access.get_data_file(REL) == got            # then an ordinary local hit


def test_a_missing_blob_falls_through_to_the_gate(tree):
    assert access.get_data_file(REL) is None
    assert tree.calls == ["permissions"]
    assert not (tree.out / REL).exists()


@pytest.mark.parametrize("sidecar", [
    "outs:\n- md5: not-an-md5\n",
    "outs:\n- md5: " + MD5.upper() + "\n",
    "outs: []\n",
    "not: a sidecar\n",
    ":::: unparseable",
])
def test_an_unusable_sidecar_is_no_hit(tree, sidecar):
    _blob(tree.cache, "flat")
    tree.sidecar.write_text(sidecar)
    assert access.get_data_file(REL) is None
    assert tree.calls == ["permissions"]


def test_a_sidecar_cannot_point_outside_the_cache(tree, tmp_path):
    """An md5 of '..' + an absolute path makes the flat layout resolve to
    that path; it is no hit, and nothing is copied."""
    secret = tmp_path / "secret.dta"
    secret.write_bytes(b"not a blob")
    tree.cache.mkdir(parents=True)
    tree.sidecar.write_text(f"outs:\n- md5: '..{secret}'\n")
    assert local_tools._dvc_cache_path(tree.countries / REL) is not None  # the hazard is real
    assert access.get_data_file(REL) is None
    assert tree.calls == ["permissions"]
    assert not (tree.out / REL).exists()


def test_a_blob_in_another_root_is_not_seen(tree, tmp_path):
    _blob(tmp_path / "elsewhere" / "dvc-cache", "flat")
    assert access.get_data_file(REL) is None
    assert tree.calls == ["permissions"]


def test_acquisition_keeps_its_route(tree):
    _blob(tree.cache, "flat")
    assert access.get_data_file(REL, populate_cache=True) is None
    assert tree.calls == ["permissions"]
    assert not (tree.countries / REL).exists()


def test_an_untracked_file_is_not_looked_up(tree):
    tree.sidecar.unlink()
    _blob(tree.cache, "flat")
    assert access.get_data_file(REL) is None
    assert tree.calls == ["permissions"]

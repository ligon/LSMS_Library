"""GH #2089: ``_/no_kg_factor.yml`` is part of the L2-country hash where it
exists, so a declaration edit cannot leave a parquet built from the Country
food API (Uganda ``nutrition``) graded fresh."""
from __future__ import annotations

from pathlib import Path

import pytest

from lsms_library import country as C
from lsms_library.paths import countries_root

DECLARING = sorted(p.parent.parent.name
                   for p in Path(countries_root()).glob("*/_/no_kg_factor.yml"))


def test_the_part_follows_the_file(tmp_path):
    assert C._no_kg_factor_hash_parts(tmp_path) == []
    f = tmp_path / "no_kg_factor.yml"
    f.write_text("no_kg_factor: []\n")
    first = C._no_kg_factor_hash_parts(tmp_path)
    assert len(first) == 1 and first[0].startswith("cnokg=")
    f.write_text("no_kg_factor:\n- {item: Egg, reason: test}\n")
    second = C._no_kg_factor_hash_parts(tmp_path)
    assert second != first


def test_the_declaring_countries_are_known():
    assert DECLARING == ["GhanaLSS", "Malawi", "Mali", "Niger", "Uganda"]


def _hash(name, table, monkeypatch, parts):
    monkeypatch.setattr(C, "_no_kg_factor_hash_parts", lambda cdir: list(parts))
    c = C.Country(name)
    return c._own_table_cache_hash(table, list(c.waves))


@pytest.mark.parametrize("country,table", [
    ("Uganda", "nutrition"),
    *[(name, "food_acquired") for name in DECLARING],
])
def test_country_hash_moves_with_the_declaration(monkeypatch, country, table):
    a = _hash(country, table, monkeypatch, ["cnokg=a"])
    b = _hash(country, table, monkeypatch, ["cnokg=b"])
    none = _hash(country, table, monkeypatch, [])
    assert a is not None and len({a, b, none}) == 3


def test_a_country_without_the_file_is_unchanged(monkeypatch):
    c = C.Country("Togo")
    assert not (Path(countries_root()) / "Togo" / "_" / "no_kg_factor.yml").exists()
    assert C._no_kg_factor_hash_parts(c.file_path / "_") == []

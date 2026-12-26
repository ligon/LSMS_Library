"""GH #2203: unfinished EHCVM harvests carry the #1437 ``harvest-to-date`` key.

Burkina Faso 2018-19, Niger 2018-19 and Niger 2021-22 served the quantity harvested so
far on an unfinished crop line without the key Mali (three waves) and Burkina 2014 /
2021-22 already carry.  The rule is #1437's, unchanged: a line whose "finished?" gate is
``Non`` (code 2) and which records a quantity carries the key; the value is served as
recorded.  The gate moved between the two EHCVM instruments: 2018-19 asks it at
``s16cq10`` (``s16cq11`` is the share still to harvest), 2021-22 at ``s16cq11``.

``TestScripts`` and ``TestRegistry`` read no survey file.  ``TestOracle``
(``requires_s3``) builds each wave and derives the expected rows from the s16c file
itself, importing nothing from the country's ``_/``; it pins no count.
"""
from __future__ import annotations

import ast
import warnings
from pathlib import Path

import pandas as pd
import pytest

from lsms_library.derivations import MULTI_SEP, records_for, resolve_callable
from lsms_library.paths import countries_root

ROOT = Path(countries_root())
BURKINA = "Burkina_Faso::crop_production::harvest-to-date"
NIGER = "Niger::crop_production::harvest-to-date"

# (country, wave, s16c file, gate, quantity, key)
CELLS = [
    ("Burkina_Faso", "2018-19", "s16c_me_bfa2018.dta", "s16cq10", "s16cq12a", BURKINA),
    ("Niger", "2018-19", "s16c_me_ner2018.dta", "s16cq10", "s16cq12a", NIGER),
    ("Niger", "2021-22", "s16c_me_ner2021.dta", "s16cq11", "s16cq16a", NIGER),
]


def _script(country, wave):
    return ROOT / country / wave / "_" / "crop_production.py"


def _literals(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    doc = tree.body[0]
    return {n.value for stmt in tree.body if stmt is not doc for n in ast.walk(stmt)
            if isinstance(n, ast.Constant) and isinstance(n.value, str)}


class TestScripts:
    """Each script reads ITS wave's gate, and stamps after the shared tail."""

    @pytest.mark.parametrize("country,wave,source,gate,quantity,key", CELLS)
    def test_the_gate_is_the_waves_own(self, country, wave, source, gate, quantity, key):
        text = _script(country, wave).read_text(encoding="utf-8")
        literals = _literals(_script(country, wave))
        assert gate in literals
        # The 2018-19 share-left variable is 2021-22's gate: it must not be read as one.
        assert f"src['{gate}'].astype('string').str.strip()" in text
        assert "stamp_harvest_to_date(df, " in text
        assert text.index("_finish_crop_production(df, ") < text.index("stamp_harvest_to_date(df, ")

    def test_niger_py_is_not_edited_for_this(self):
        # niger.py is shared with the ECVMA waves; the key is attached in the EHCVM scripts.
        assert "harvest-to-date" not in (ROOT / "Niger" / "_" / "niger.py").read_text(encoding="utf-8")


class TestRegistry:

    def test_burkina_spans_three_waves(self):
        rec = records_for("Burkina_Faso", "crop_production")[BURKINA]
        assert list(rec.waves) == ["2014", "2018-19", "2021-22"]
        assert {"s16cq10", "s16cq12a"} <= set(rec.raw_variables)
        assert callable(resolve_callable(rec.inputs))

    def test_niger_entry(self):
        rec = records_for("Niger", "crop_production")[NIGER]
        assert list(rec.waves) == ["2018-19", "2021-22"]
        assert rec.function == "lsms_library.ehcvm:derive_harvest_to_date"
        assert {"s16cq10", "s16cq12a", "s16cq11", "s16cq16a"} <= set(rec.raw_variables)
        assert callable(resolve_callable(rec.inputs))

    def test_the_constants_are_the_registry_keys(self):
        for country, wave in [("Burkina_Faso", "2018-19"), ("Niger", "2021-22")]:
            text = _script(country, wave).read_text(encoding="utf-8")
            assert ("KEY_HARVEST_TO_DATE" in text) or (NIGER in text)
        assert BURKINA in (ROOT / "Burkina_Faso" / "2018-19" / "_" / "mapping.py").read_text()
        assert NIGER in (ROOT / "Niger" / "2018-19" / "_" / "mapping.py").read_text()


@pytest.mark.requires_s3
class TestOracle:
    """Expected rows from the s16c file; no count is pinned."""

    @staticmethod
    def _keyed(df, key):
        der = df["Derivation"].astype("string")
        return der.str.split(MULTI_SEP, regex=False).map(
            lambda keys: isinstance(keys, list) and key in keys).fillna(False).astype(bool)

    @pytest.fixture(scope="class", params=CELLS, ids=lambda c: f"{c[0]}-{c[1]}")
    def cell(self, request):
        import lsms_library as ll
        from lsms_library.local_tools import get_dataframe
        country, wave, source, gate, quantity, key = request.param
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            c = ll.Country(country)
            served = c.crop_production(waves=[wave]).reset_index()
            inputs = c.derivation_inputs(key, wave=wave)
        path = ROOT / country / wave / "Data" / source
        lab = get_dataframe(str(path), convert_categoricals=True)
        num = get_dataframe(str(path), convert_categoricals=False)
        crop = num["s16cq04"].notna()
        q = pd.to_numeric(num[quantity], errors="coerce")
        g = pd.to_numeric(num[gate], errors="coerce")
        expected = crop & g.eq(2) & q.notna()
        return dict(country=country, wave=wave, key=key, gate=gate, served=served,
                    inputs=inputs, lab=lab, num=num, q=q, g=g, crop=crop, expected=expected)

    def test_the_label_non_is_code_2(self, cell):
        lab = cell["lab"][cell["gate"]].astype("string").str.strip()
        assert (lab.eq("Non").fillna(False).to_numpy() == cell["g"].eq(2).to_numpy()).all()

    def test_every_unfinished_recorded_line_is_keyed_and_nothing_else(self, cell):
        keyed = self._keyed(cell["served"], cell["key"])
        assert int(keyed.sum()) == int(cell["expected"].sum()) > 0

    def test_the_value_is_served_as_recorded(self, cell):
        keyed = self._keyed(cell["served"], cell["key"])
        got = sorted(cell["served"].loc[keyed, "Quantity"].astype(float))
        want = sorted(cell["q"][cell["expected"]].astype(float))
        assert got == want

    def test_a_finished_or_null_harvest_is_never_keyed(self, cell):
        # Code 3 ("Récolte nulle" in 2021-22, unlabelled in 2018-19) is not Non.
        other = cell["crop"] & cell["q"].notna() & ~cell["g"].eq(2)
        keyed = self._keyed(cell["served"], cell["key"])
        on_lines = cell["served"]["plot_id"].ne("Farm-level")
        assert int((on_lines & ~keyed & cell["served"]["Quantity"].notna()).sum()) >= int(other.sum())

    def test_the_inputs_join_the_keyed_rows(self, cell):
        served, inputs = cell["served"], cell["inputs"]
        keyed = served[self._keyed(served, cell["key"])]
        level = "production_obs" if "production_obs" in inputs.index.names else "crop"
        cols = ["t", "i", "plot_id", level]
        got = set(map(tuple, keyed[cols].astype(str).to_numpy()))
        want = set(map(tuple, inputs.reset_index()[cols].astype(str).to_numpy()))
        assert len(inputs) == len(keyed)
        assert got == want

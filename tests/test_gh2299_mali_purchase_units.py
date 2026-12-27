"""GH #2299: Mali's purchase unit in every wave, through Mali's ``u`` table.

- 2014-15 (s2dq09b) and 2017-18 (s7bq09b) Farm-level rows: the one unit every amount line
  of a pair gives, through the table, NA where the lines disagree
  (tests/test_gh2214_mali_farm_level_purchase.py holds both oracles).
- 2018-19 and 2021-22 s16b rows: ruling "Charretée everywhere" (maintainer, 2026-12-23).
  ``Unit_purchased`` (s16bq09b), ``Unit_received_as_gift`` (s16bq07b) and the applied ``u``
  (s16bq03b) share one card, whose code 5 the released files label "Charrette" and the
  printed forms "05=Charretée".  The table gains ``Charrette | Charretée``.  The two
  acquisition units are mapped at build time by ``mali.ehcvm_acquisition_units``.  The
  applied ``u`` is mapped at read time, as before, so its served value changes from
  "Charrette" to "Charretée" on the rows recorded in code 5.

``TestTable``, ``TestHelper`` and ``TestScripts`` read no survey file.  ``TestOracle``
(``requires_s3``) compares the served units with the released codes; it pins no count.
"""
from __future__ import annotations

import ast
import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.paths import countries_root

ROOT = countries_root() / "Mali"
WAVES = {"2018-19": "s16b_me_mli2018.dta", "2021-22": "s16b_me_mli2021.dta"}
FARM = "Farm-level"
SERVED = {"Gramme", "Kg", "Tonne", "Litre", "Charretée"}


@pytest.fixture(scope="module")
def mali():
    from lsms_library.countries.Mali._ import mali as module
    return module


@pytest.fixture
def at_country(monkeypatch):
    # Mali's mappers resolve the u table from the working directory ('./', '../../_/'),
    # as the wave scripts run them; from elsewhere they reach the global table.
    monkeypatch.chdir(ROOT / "_")


@pytest.fixture(scope="module")
def cards():
    spec = importlib.util.spec_from_file_location(
        "mali2299_adapter", ROOT / "_" / "s16b_header_adapter.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.CARDS


@pytest.mark.usefixtures("at_country")
class TestTable:

    def test_charrette_reads_charretee(self, mali):
        got = mali._unit_labels(pd.Series(["Charrette", "Kilogramme", "Charretée",
                                           "Charrette asine", "Gramme", "Tonne", "Litre"]))
        assert got.tolist() == ["Charretée", "Kg", "Charretée", "Cart (donkey)",
                                "Gramme", "Tonne", "Litre"]

    @pytest.mark.parametrize("wave", sorted(WAVES))
    @pytest.mark.parametrize("field", ["s16bq03b", "s16bq07b", "s16bq09b"])
    def test_every_card_label_has_a_row(self, mali, cards, wave, field):
        labels = pd.Series(list(cards[wave][field].values()), dtype="string")
        got = mali._unit_labels(labels)
        assert got.notna().all(), labels[got.isna()].tolist()
        assert set(got) == SERVED


def _frame():
    index = pd.MultiIndex.from_tuples(
        [("2018-19", "1", FARM, "Urea", "(not crop-specific)", "Kilogramme"),
         ("2018-19", "1", FARM, "NPK", "(not crop-specific)", "Charrette"),
         ("2018-19", "2", FARM, "Seed", "Mil", "Unknown")],
        names=["t", "i", "plot_id", "input", "crop", "u"])
    out = pd.DataFrame({
        "Quantity": [1.0, 2.0, None],
        "Unit_purchased": pd.array(["Kilogramme", "Charrette", pd.NA], dtype="string"),
        "Value_purchased": [100.0, None, None],
        "Unit_received_as_gift": pd.array([pd.NA, " Charrette ", "Gramme"], dtype="string"),
    }, index=index)
    out.attrs["kept"] = {"a": 1}
    return out


@pytest.mark.usefixtures("at_country")
class TestHelper:

    def test_maps_both_acquisition_units_and_nothing_else(self, mali):
        before = _frame()
        got = mali.ehcvm_acquisition_units(before, "2018-19")
        assert got["Unit_purchased"].tolist()[:2] == ["Kg", "Charretée"]
        assert got["Unit_purchased"].isna().tolist() == [False, False, True]
        assert got["Unit_received_as_gift"].tolist()[1:] == ["Charretée", "Gramme"]
        assert pd.isna(got["Unit_received_as_gift"].iloc[0])
        assert got["Unit_purchased"].dtype == pd.StringDtype()
        # The index (and so the applied u, mapped at read time) and the amounts are as given.
        assert got.index.equals(before.index)
        pd.testing.assert_frame_equal(got[["Quantity", "Value_purchased"]],
                                      before[["Quantity", "Value_purchased"]])
        assert got.attrs == before.attrs
        pd.testing.assert_frame_equal(before, _frame())       # the input is not modified

    def test_a_label_outside_the_table_is_refused(self, mali):
        frame = _frame()
        frame.loc[frame.index[0], "Unit_received_as_gift"] = "Brouette"
        with pytest.raises(ValueError, match=r"2021-22: Unit_received_as_gift labels \['Brouette'\]"):
            mali.ehcvm_acquisition_units(frame, "2021-22")


class TestScripts:

    @pytest.mark.parametrize("wave", sorted(WAVES))
    def test_the_build_maps_between_the_adapter_and_the_combiner(self, wave):
        tree = ast.parse((ROOT / wave / "_" / "plot_inputs.py").read_text(encoding="utf-8"))
        build = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "build")
        calls = [n.func.id for n in ast.walk(build)
                 if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)]
        order = [c for c in calls if c in ("s16b_plot_inputs_for_wave", "ehcvm_acquisition_units",
                                           "ehcvm_plot_inputs_with_parcels")]
        assert order == ["s16b_plot_inputs_for_wave", "ehcvm_acquisition_units",
                         "ehcvm_plot_inputs_with_parcels"]


@pytest.mark.requires_s3
class TestOracle:

    @pytest.fixture(scope="class", params=sorted(WAVES))
    def cell(self, request, cards):
        import lsms_library as ll
        from lsms_library.local_tools import get_dataframe
        wave = request.param
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = ll.Country("Mali").plot_inputs(waves=[wave]).reset_index()
        raw = get_dataframe(str(ROOT / wave / "Data" / WAVES[wave]), convert_categoricals=False)
        from tests.s16b_oracle import reviewed_answers
        raw = reviewed_answers(raw, "Mali", wave)
        raw = raw[pd.to_numeric(raw["s16bq02"], errors="coerce").eq(1)]
        return dict(wave=wave, farm=served[served["plot_id"].eq(FARM)], raw=raw,
                    card={c: ("Kg" if l == "Kilogramme" else "Charretée" if l == "Charrette" else l)
                          for c, l in cards[wave]["s16bq09b"].items()})

    @pytest.mark.parametrize("column,field", [("Unit_purchased", "s16bq09b"),
                                              ("Unit_received_as_gift", "s16bq07b"),
                                              ("u", "s16bq03b")])
    def test_served_units_are_the_recorded_codes_in_the_table_spelling(self, cell, column, field):
        farm, raw = cell["farm"], cell["raw"]
        assert len(farm) == len(raw)          # one Farm-level row per applied s16b line
        want = pd.to_numeric(raw[field], errors="coerce").map(cell["card"]).dropna()
        got = farm[column].astype("string")
        got = got[got.notna() & got.ne("Unknown")]
        assert got.value_counts().sort_index().to_dict() == \
            want.value_counts().sort_index().to_dict()
        assert set(got) <= SERVED and "Charrette" not in set(got) and "Kilogramme" not in set(got)

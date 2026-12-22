"""GH #2214 (ruling U11, 2026-12-21): the amount paid as ``Value_purchased``.

Uganda's optional ``plot_inputs.Value_purchased`` (PR #2206, monetary) is extended to two
more payments the files record beside a purchase: Niger EHCVM s16bq09c ("16B.09c", the CFA
paid for the input bought, both waves) and Mali 2017-18 s11cq13 ("Montant payé pour ces
semences", seed rows).  Served as recorded: monetary, never masked with the quantity
sentinels, and never a reason to serve a row.  Ruling P8 adds Mali 2017-18 s7bq09c, on the
s7b purchase's own Farm-level rows (tests/test_gh2214_mali_farm_level_purchase.py).

``TestConfig`` and ``TestFinalize`` read no survey file.  ``TestOracle`` (``requires_s3``)
compares the served column with the source files; it pins no count.
"""
from __future__ import annotations

import ast
import warnings

import pandas as pd
import pytest
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root()
CELLS = [("Niger", "2018-19"), ("Niger", "2021-22"), ("Mali", "2017-18")]


def _literals(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
            and isinstance(n.value, str)}


class TestConfig:

    @pytest.mark.parametrize("country", ["Niger", "Mali"])
    def test_declared_optional_float(self, country):
        scheme = load_yaml(ROOT / country / "_" / "data_scheme.yml")
        spec = scheme["Data Scheme"]["plot_inputs"]["Value_purchased"]
        assert spec == {"type": "float", "optional": True}

    def test_monetary(self):
        from lsms_library import currency
        assert "Value_purchased" in currency._DEFAULT_MONETARY["plot_inputs"]

    @pytest.mark.parametrize("wave", ["2018-19", "2021-22"])
    def test_niger_reads_s16bq09c(self, wave):
        assert "s16bq09c" in _literals(ROOT / "Niger" / wave / "_" / "plot_inputs.py")

    def test_mali_reads_s11cq13(self):
        assert "s11cq13" in _literals(ROOT / "Mali" / "2017-18" / "_" / "plot_inputs.py")


@pytest.fixture
def mali(monkeypatch):
    from lsms_library.countries.Mali._ import mali as module
    monkeypatch.setattr(module, "_crop_labels", lambda x: x.astype("string").str.strip())
    monkeypatch.setattr(module, "_unit_labels", lambda x: x.astype("string"))
    monkeypatch.setattr(module, "_input_labels",
                        lambda x: x.astype("string").map({"seed": "Seed", "urea": "Urea"}))
    return module


def _rows(**extra):
    frame = pd.DataFrame({
        "t": "2017-18", "i": ["A", "A", "B", "C"], "plot_id": ["1_1", "1_1", "1_1", "1_1"],
        "input": ["seed", "seed", "seed", "seed"], "crop": ["Mil", "Mil", "Mil", "Mil"],
        "u": ["kg"] * 4, "Quantity": [5.0, 2.0, 3.0, float("nan")],
        "Purchased": pd.array([True, True, False, pd.NA], dtype="boolean"),
        "Quantity_purchased": pd.NA, "Improved": pd.NA})
    return frame.assign(**extra)


class TestFinalize:

    def test_summed_over_the_same_rows_and_not_masked(self, mali):
        out = mali.plot_inputs_finalize(_rows(Value_purchased=[9999.0, 1.0, 0.0, 250.0]))
        assert list(out.columns)[-1] == "Value_purchased"
        a = out.xs("A", level="i")
        assert a["Value_purchased"].tolist() == [10000.0]   # 9999 is money, not a sentinel
        assert out.xs("B", level="i")["Value_purchased"].tolist() == [0.0]

    def test_a_value_admits_no_row(self, mali):
        # C has no quantity, no purchase answer and no improved flag: no row, value or not.
        out = mali.plot_inputs_finalize(_rows(Value_purchased=[1.0, 1.0, 0.0, 250.0]))
        assert "C" not in set(out.index.get_level_values("i"))

    def test_a_wave_without_it_keeps_its_columns(self, mali):
        out = mali.plot_inputs_finalize(_rows())
        assert list(out.columns) == ["Quantity", "u", "Purchased", "Quantity_purchased",
                                     "Improved", "Applied"]


@pytest.mark.requires_s3
class TestOracle:

    @pytest.fixture(scope="class", params=CELLS, ids=lambda c: f"{c[0]}-{c[1]}")
    def cell(self, request):
        import lsms_library as ll
        from lsms_library.local_tools import get_dataframe
        country, wave = request.param
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            served = ll.Country(country).plot_inputs(waves=[wave])
        if country == "Niger":
            name = {"2018-19": "s16b_me_ner2018.dta", "2021-22": "s16b_me_ner2021.dta"}[wave]
            raw = get_dataframe(str(ROOT / country / wave / "Data" / name),
                                convert_categoricals=False)
            gate = pd.to_numeric(raw["s16bq02"], errors="coerce").eq(1) & raw["s16bq01"].notna()
            value = pd.to_numeric(raw["s16bq09c"], errors="coerce")
        else:
            raw = get_dataframe(str(ROOT / country / wave / "Data" / "eaci17_s11cp1.dta"),
                                convert_categoricals=False)
            value = pd.to_numeric(raw["s11cq13"], errors="coerce")
            gate = pd.Series(True, index=raw.index)
            # Ruling P8: the s7b value rides on Farm-level rows, oracled in its own file.
            served = served[served.index.get_level_values("plot_id") != "Farm-level"]
        return dict(country=country, wave=wave, served=served, value=value, gate=gate)

    def test_the_served_total_is_the_recorded_total(self, cell):
        got = cell["served"]["Value_purchased"].astype("float64")
        want = cell["value"][cell["gate"]]
        assert int(got.notna().sum()) == int(want.notna().sum()) > 0
        assert got.sum() == pytest.approx(want.sum())

    def test_only_household_or_seed_rows_carry_it(self, cell):
        served = cell["served"]
        carried = served[served["Value_purchased"].notna()]
        if cell["country"] == "Niger":
            assert carried.index.get_level_values("plot_id").isin(["Farm-level"]).all()
        else:
            assert carried.index.get_level_values("input").isin(["Seed"]).all()

"""GH #2214 (ruling U11, 2026-12-21): the amount paid as ``Value_purchased``.

Uganda's optional ``plot_inputs.Value_purchased`` (PR #2206, monetary) is extended to two
more payments the files record beside a purchase: Niger EHCVM s16bq09c ("16B.09c", the CFA
paid for the input bought, both waves) and Mali 2017-18 s11cq13 ("Montant payé pour ces
semences", seed rows).  Served as recorded: monetary, never masked with the quantity
sentinels, and never a reason to serve a row.  Ruling P8 adds Mali 2017-18 s7bq09c, on the
s7b purchase's own Farm-level rows (tests/test_gh2214_mali_farm_level_purchase.py).  The
maintainer's 2026-12-23 order adds s16bq09c in Mali 2018-19 and 2021-22 and Burkina Faso
2018-19 and 2021-22 (Panel): s16b is household x input with no parcel, so each applied s16b
line is already the Farm-level row that holds the household's purchase, served once.

``TestConfig`` and ``TestFinalize`` read no survey file.  ``TestOracle`` (``requires_s3``)
compares the served column with the source files, on the s16b cells household by household;
it pins no count.
"""
from __future__ import annotations

import ast
import warnings

import pandas as pd
import pytest
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root()
CELLS = [("Niger", "2018-19"), ("Niger", "2021-22"), ("Mali", "2017-18"),
         ("Mali", "2018-19"), ("Mali", "2021-22"),
         ("Burkina_Faso", "2018-19"), ("Burkina_Faso", "2021-22")]
S16B = {("Niger", "2018-19"): "s16b_me_ner2018.dta", ("Niger", "2021-22"): "s16b_me_ner2021.dta",
        ("Mali", "2018-19"): "s16b_me_mli2018.dta", ("Mali", "2021-22"): "s16b_me_mli2021.dta",
        ("Burkina_Faso", "2018-19"): "s16b_me_bfa2018.dta",
        # Panel only: R34 decision 4e (Burkina_Faso/_/CONTENTS.org).
        ("Burkina_Faso", "2021-22"): "Panel/s16b_me_bfa2021.dta"}
# GH #2343: the 2021-22 parcel files whose 16A.24 code 98 blanks an organic total.
GH2343_S16A = {"Niger": "s16a_me_ner2021.dta", "Mali": "s16a_me_mli2021.dta"}


def _literals(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
            and isinstance(n.value, str)}


class TestConfig:

    @pytest.mark.parametrize("country", ["Niger", "Mali", "Burkina_Faso"])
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

    @pytest.mark.parametrize("path", ["Mali/_/s16b_header_adapter.py",
                                      "Burkina_Faso/2018-19/_/plot_inputs.py",
                                      "Burkina_Faso/_/s16b_2021.py"])
    def test_s16b_builders_read_s16bq09c_as_value_purchased(self, path):
        assert {"s16bq09c", "Value_purchased"} <= _literals(ROOT / path)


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


def _oracle_cell(country, wave):
    """The served rows and the recorded s16bq09c / s11cq13 of one cell, read once per process."""
    if (country, wave) in _CACHE:
        return _CACHE[country, wave]
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served = ll.Country(country).plot_inputs(waves=[wave])
    if (country, wave) in S16B:
        raw = get_dataframe(str(ROOT / country / wave / "Data" / S16B[country, wave]),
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
    _CACHE[country, wave] = dict(country=country, wave=wave, served=served, raw=raw,
                                 value=value, gate=gate)
    return _CACHE[country, wave]


_CACHE = {}


def _number(x):
    """A comparable cell: None for missing, else the float rounded to 1e-6."""
    return None if pd.isna(x) else round(float(x), 6)


def _household(lines):
    """A household's lines as one sortable, hashable value (None sorts first)."""
    return tuple(sorted(lines, key=lambda t: tuple((v is not None, v or 0.0) for v in t)))


@pytest.mark.requires_s3
class TestOracle:

    @pytest.fixture(scope="class", params=CELLS, ids=lambda c: f"{c[0]}-{c[1]}")
    def cell(self, request):
        return _oracle_cell(*request.param)

    # The s16b-only tests take their own fixture over the s16b cells, so nothing skips
    # while running (review 8ea10b90 F1; .github/pr_data_shards.json).
    @pytest.fixture(scope="class", params=list(S16B), ids=lambda c: f"{c[0]}-{c[1]}")
    def s16b_cell(self, request):
        return _oracle_cell(*request.param)

    def test_the_served_total_is_the_recorded_total(self, cell):
        got = cell["served"]["Value_purchased"].astype("float64")
        want = cell["value"][cell["gate"]]
        assert int(got.notna().sum()) == int(want.notna().sum()) > 0
        assert got.sum() == pytest.approx(want.sum())

    def test_only_household_or_seed_rows_carry_it(self, cell):
        served = cell["served"]
        carried = served[served["Value_purchased"].notna()]
        if (cell["country"], cell["wave"]) in S16B:
            assert carried.index.get_level_values("plot_id").isin(["Farm-level"]).all()
        else:
            assert carried.index.get_level_values("input").isin(["Seed"]).all()

    def test_no_recorded_amount_is_served_as_zero(self, s16b_cell):
        # Missing stays missing: no file records a zero s16bq09c, so none is served.
        got = s16b_cell["served"]["Value_purchased"].astype("float64")
        assert int(got.eq(0).sum()) == int(s16b_cell["value"][s16b_cell["gate"]].eq(0).sum())

    def test_one_amount_per_household_input(self, s16b_cell):
        # A household payment is served once: on one Farm-level row per (i, input slot).
        served = s16b_cell["served"]
        farm = served[(served.index.get_level_values("plot_id") == "Farm-level")
                      & served["Value_purchased"].notna()]
        assert farm.index.is_unique
        assert int(farm["Value_purchased"].notna().sum()) == int(
            s16b_cell["value"][s16b_cell["gate"]].notna().sum())

    def test_each_household_is_served_its_own_lines(self, s16b_cell):
        """Per household, the amounts sit on the lines that recorded them (review 8ea10b90 F6).

        A household is compared as the sorted list of its paying lines, each line the triple
        (quantity used ``s16bq03a``, quantity bought ``s16bq09a``, amount ``s16bq09c``) on the
        raw side and (``Quantity``, ``Quantity_purchased``, ``Value_purchased``) on the served
        Farm-level rows.  The two collections of households must be equal as multisets, so an
        amount moved to another line or another household fails, with no household id compared
        (the served ``i`` is walked and formatted per country).
        """
        from collections import Counter
        raw, gate, value = s16b_cell["raw"], s16b_cell["gate"], s16b_cell["value"]
        keep = gate & value.notna()
        used = pd.to_numeric(raw["s16bq03a"], errors="coerce")
        if s16b_cell["wave"] == "2021-22" and s16b_cell["country"] in GH2343_S16A:
            # GH #2343 (ruling 2026-12-23): an organic total of 98 beside a plot of the
            # same household coded 98 at 16A.24 is served unknown (Niger 420/3 is the one
            # such line that also records a purchase amount).
            from lsms_library.local_tools import get_dataframe
            s16a = get_dataframe(str(ROOT / s16b_cell["country"] / "2021-22" / "Data"
                                     / GH2343_S16A[s16b_cell["country"]]),
                                 convert_categoricals=False)
            hit = pd.to_numeric(s16a["s16aq24a"], errors="coerce").eq(98)
            coded = set(zip(s16a.loc[hit, "grappe"], s16a.loc[hit, "menage"]))
            unknown = (raw["s16bq01"].isin([1, 2]) & used.eq(98) & pd.Series(
                [k in coded for k in zip(raw["grappe"], raw["menage"])], index=raw.index))
            assert int((unknown & keep).sum()) == {"Niger": 2, "Mali": 0}[s16b_cell["country"]]
            used = used.mask(unknown)
        lines = pd.DataFrame({
            "hh": raw["grappe"].astype("string") + "/" + raw["menage"].astype("string"),
            "line": [(_number(a), _number(b), _number(c)) for a, b, c in zip(
                used,
                pd.to_numeric(raw["s16bq09a"], errors="coerce"), value)]})[keep]
        want = Counter(_household(g) for _, g in lines.groupby("hh")["line"])
        served = s16b_cell["served"]
        farm = served[(served.index.get_level_values("plot_id") == "Farm-level")
                      & served["Value_purchased"].notna()].reset_index()
        farm["line"] = [(_number(a), _number(b), _number(c)) for a, b, c in zip(
            farm["Quantity"], farm["Quantity_purchased"], farm["Value_purchased"])]
        got = Counter(_household(g) for _, g in farm.groupby("i")["line"])
        assert sum(want.values()) > 0
        assert got == want

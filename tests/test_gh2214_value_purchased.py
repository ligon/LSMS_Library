"""GH #2214 (ruling U11, 2026-12-21): the amount paid as ``Value_purchased``.

Uganda's optional ``plot_inputs.Value_purchased`` (PR #2206, monetary) is extended to two
more payments the files record beside a purchase: Niger EHCVM s16bq09c ("16B.09c", the CFA
paid for the input bought, both waves) and Mali 2017-18 s11cq13 ("Montant payé pour ces
semences", seed rows).  Served as recorded: monetary, never masked with the quantity
sentinels, and never a reason to serve a row.  Ruling P8 adds Mali 2017-18 s7bq09c, on the
s7b purchase's own Farm-level rows (tests/test_gh2214_mali_farm_level_purchase.py).  The
maintainer's 2026-12-23 order adds s16bq09c in Mali 2018-19 and 2021-22 and Burkina Faso
2018-19 and 2021-22 (Panel): s16b is household x input with no parcel, so each applied s16b
line is already the Farm-level row that holds the household's purchase, served once.  The
order of 2026-12-23 (later the same day) adds s16bq09c in the remaining EHCVM cells that serve
plot_inputs: Togo 2018 and 2021-22, Cote d'Ivoire, Benin and Senegal 2018-19 and 2021-22, and
Guinea-Bissau 2018-19.  Their plot_inputs has no plot_id level (one row per household x input
line); Feature supplies the structural plot_id 'Farm-level'.  A payment of exactly 9,999 is
decoded to missing at the read, on both sides of the oracle: Senegal 2021-22 since GH #2161, and
Togo 2018, Benin 2021-22 and Senegal 2018-19 since the maintainer's ruling of 2026-12-24 (tier B
in each country's missing_codes.yml; the purchase, its quantity and unit stay).  Cote d'Ivoire's
seventeen corrected purchase lines (maintainer, 2026-12-24; two registered derivations) are applied
to the recorded side of the oracle, from the country module's own pins; the lines themselves are
pinned in tests/test_gh2214_civ_purchase_corrections.py.  Cote d'Ivoire 2021-22's
38 damaged households, whose file lost which input each line is (_/CONTENTS.org), are compared
on their own (test_damaged_households_keep_only_their_own_amounts).

``TestConfig`` and ``TestFinalize`` read no survey file.  ``TestOracle`` (``requires_s3``)
compares the served column with the source files, on the s16b cells household by household;
it pins the 9,999 payments the rulings name (NINES). The comparison applies
the separate decisions on sacks, unit codes and the hundredfold payment to
the recorded answers by position before grouping by household.
"""
from __future__ import annotations

import ast
import warnings

import pandas as pd
import pytest
from lsms_library.paths import countries_root
from lsms_library.yaml_utils import load_yaml

ROOT = countries_root()
# s16b file of each cell, relative to the wave directory.
S16B = {("Niger", "2018-19"): "Data/s16b_me_ner2018.dta", ("Niger", "2021-22"): "Data/s16b_me_ner2021.dta",
        ("Mali", "2018-19"): "Data/s16b_me_mli2018.dta", ("Mali", "2021-22"): "Data/s16b_me_mli2021.dta",
        ("Burkina_Faso", "2018-19"): "Data/s16b_me_bfa2018.dta",
        # Panel only: R34 decision 4e (Burkina_Faso/_/CONTENTS.org).
        ("Burkina_Faso", "2021-22"): "Data/Panel/s16b_me_bfa2021.dta",
        # Togo's 2018 wave directory is `2018`, its sources in Data1/ (Togo/_/CONTENTS.org).
        ("Togo", "2018"): "Data1/s16b_me_tgo2018.dta", ("Togo", "2021-22"): "Data/s16b_me_tgo2021.dta",
        ("CotedIvoire", "2018-19"): "Data/Menage/s16b_me_CIV2018.dta",
        ("CotedIvoire", "2021-22"): "Data/s16b_me_civ2021.dta",
        ("Benin", "2018-19"): "Data/s16b_me_ben2018.dta", ("Benin", "2021-22"): "Data/s16b_me_ben2021.dta",
        ("Senegal", "2018-19"): "Data/s16b_me_sen2018.dta", ("Senegal", "2021-22"): "Data/s16b_me_sen2021.dta",
        ("Guinea-Bissau", "2018-19"): "Data/s16b_me_gnb2018.dta"}
CELLS = [("Niger", "2018-19"), ("Niger", "2021-22"), ("Mali", "2017-18"),
         ("Mali", "2018-19"), ("Mali", "2021-22"),
         ("Burkina_Faso", "2018-19"), ("Burkina_Faso", "2021-22"),
         *[cell for cell in S16B if cell[0] not in ("Niger", "Mali", "Burkina_Faso")]]
# The cells with no plot_id level: one row per household x input line.
NO_PLOT = {"Togo", "CotedIvoire", "Benin", "Senegal", "Guinea-Bissau"}
# GH #2343: the 2021-22 parcel files whose 16A.24 code 98 blanks an organic total, and the
# number of those blanked lines that also record a purchase amount.
GH2343_S16A = {"Niger": ("s16a_me_ner2021.dta", 2), "Mali": ("s16a_me_mli2021.dta", 0),
               "Togo": ("s16a_me_tgo2021.dta", 0), "Benin": ("s16a_me_ben2021.dta", 0),
               "Senegal": ("s16a_me_sen2021.dta", 0)}
# The applied s16b lines whose payment s16bq09c is exactly 9,999 in the native file, decoded to
# missing (tier B): Senegal 2021-22 by GH #2161, the rest by the maintainer's ruling of 2026-12-24
# (GH #2214).  In the other no-plot cells there is none.
NINES = {("Togo", "2018"): 2, ("Benin", "2021-22"): 2, ("Senegal", "2018-19"): 9,
         ("Senegal", "2021-22"): 16}
# Cote d'Ivoire 2021-22's served household id (CotedIvoire/_/cotedivoire.py `i`, wave prefix E2_).
CIV21_ID = "E2_{}{:03d}"


def _literals(path):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {n.value for n in ast.walk(tree) if isinstance(n, ast.Constant)
            and isinstance(n.value, str)}


class TestConfig:

    @pytest.mark.parametrize("country", ["Niger", "Mali", "Burkina_Faso", *sorted(NO_PLOT)])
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
                                      "Burkina_Faso/_/s16b_2021.py",
                                      "Togo/2018/_/plot_inputs.py", "Togo/2021-22/_/plot_inputs.py",
                                      "CotedIvoire/2018-19/_/plot_inputs.py",
                                      "CotedIvoire/2021-22/_/plot_inputs.py",
                                      "Benin/2018-19/_/plot_inputs.py", "Benin/2021-22/_/plot_inputs.py",
                                      "Senegal/2018-19/_/plot_inputs.py", "Senegal/_/s16b_2021.py",
                                      "Guinea-Bissau/2018-19/_/plot_inputs.py"])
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
    damaged = set()
    if (country, wave) in S16B:
        raw = get_dataframe(str(ROOT / country / wave / S16B[country, wave]),
                            convert_categoricals=False)
        gate = pd.to_numeric(raw["s16bq02"], errors="coerce").eq(1) & raw["s16bq01"].notna()
        recorded = pd.to_numeric(raw["s16bq09c"], errors="coerce")
        if country == "CotedIvoire":
            raw = _civ_corrected(raw, wave)
        from tests.s16b_oracle import reviewed_answers
        raw = reviewed_answers(raw, country, wave)
        value = pd.to_numeric(raw["s16bq09c"], errors="coerce")
        if (country, wave) == ("CotedIvoire", "2021-22"):
            # The script's own rule: fewer than 24 distinct input codes in a household.
            codes = raw[raw["s16bq01"].notna()].groupby(["grappe", "menage"])["s16bq01"].nunique()
            damaged = set(codes.index[codes < 24])
            pair = pd.Series(list(zip(raw["grappe"], raw["menage"])), index=raw.index)
            ids = {CIV21_ID.format(int(g), int(m)) for g, m in damaged}
            mine = served.index.get_level_values("i").isin(ids)
            _DAMAGED["CotedIvoire", wave] = dict(
                country=country, wave=wave, raw=raw, value=value, n=len(damaged),
                gate=gate & pair.isin(damaged), served=served[mine], recorded=recorded)
            gate, served = gate & ~pair.isin(damaged), served[~mine]
    else:
        raw = get_dataframe(str(ROOT / country / wave / "Data" / "eaci17_s11cp1.dta"),
                            convert_categoricals=False)
        value = recorded = pd.to_numeric(raw["s11cq13"], errors="coerce")
        gate = pd.Series(True, index=raw.index)
        # Ruling P8: the s7b value rides on Farm-level rows, oracled in its own file.
        served = served[served.index.get_level_values("plot_id") != "Farm-level"]
    _CACHE[country, wave] = dict(country=country, wave=wave, served=served, raw=raw,
                                 value=value, gate=gate, recorded=recorded)
    return _CACHE[country, wave]


def _civ_corrected(raw, wave):
    """Cote d'Ivoire's s16b with the two registered corrections applied to their pinned lines
    (GH #2214, maintainer 2026-12-24): the herbicide's s16bq09a and s16bq09c divided by 1,000,
    the fertilizer payments s16bq09c by 50.  The pins are the country module's own."""
    from lsms_library.derivations import resolve_callable
    names = resolve_callable("lsms_library.countries.CotedIvoire._.cotedivoire:"
                             "derive_herbicide_purchase_thousandfold").__globals__
    applied = pd.to_numeric(raw["s16bq02"], errors="coerce").eq(1).to_numpy()
    out = raw.copy()
    for pins, divisors in ((names["HERBICIDE_PURCHASES"], {"s16bq09a": 1000, "s16bq09c": 1000}),
                           (names["SACK_PRICE_PAYMENTS"], {"s16bq09c": 50})):
        mask = names["_pinned_lines"](raw[applied], pins.get(wave, ()), wave, "oracle")
        rows = raw.index[applied][mask]
        for column, divisor in divisors.items():
            out.loc[rows, column] = pd.to_numeric(raw.loc[rows, column], errors="coerce") / divisor
    return out


_CACHE = {}
_DAMAGED = {}


def _farm(served):
    """The rows that hold a household's s16b lines: Farm-level, or every row of a no-plot cell."""
    if "plot_id" not in served.index.names:
        return served
    return served[served.index.get_level_values("plot_id") == "Farm-level"]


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
        if cell["country"] in NO_PLOT:
            assert "plot_id" not in served.index.names and len(carried) > 0
        elif (cell["country"], cell["wave"]) in S16B:
            assert carried.index.get_level_values("plot_id").isin(["Farm-level"]).all()
        else:
            assert carried.index.get_level_values("input").isin(["Seed"]).all()

    def test_no_recorded_amount_is_served_as_zero(self, s16b_cell):
        # Missing stays missing: no file records a zero s16bq09c, so none is served.
        got = s16b_cell["served"]["Value_purchased"].astype("float64")
        assert int(got.eq(0).sum()) == int(s16b_cell["value"][s16b_cell["gate"]].eq(0).sum())

    def test_one_amount_per_household_input(self, s16b_cell):
        # A household payment is served once: on one Farm-level row per (i, input slot).
        farm = _farm(s16b_cell["served"])
        farm = farm[farm["Value_purchased"].notna()]
        assert farm.index.is_unique
        assert int(farm["Value_purchased"].notna().sum()) == int(
            s16b_cell["value"][s16b_cell["gate"]].notna().sum())

    def test_each_household_is_served_its_own_lines(self, s16b_cell):
        """Per household, the amounts sit on the lines that recorded them (review 8ea10b90 F6).

        A household is compared as the sorted list of its paying lines, each line the triple
        (quantity used ``s16bq03a``, quantity bought ``s16bq09a``, amount ``s16bq09c``) on the
        raw side and (``Quantity``, ``Quantity_purchased``, ``Value_purchased``) on the served
        Farm-level rows (every row, in a cell with no plot_id).  The two collections of
        households must be equal as multisets, so an amount moved to another line or another
        household fails, with no household id compared (the served ``i`` is walked and
        formatted per country).
        """
        from collections import Counter
        lines = _lines(s16b_cell)
        want = Counter(_household(g) for _, g in lines.groupby("hh")["line"])
        served = _served_lines(s16b_cell["served"])
        got = Counter(_household(g) for _, g in served.groupby("i")["line"])
        assert sum(want.values()) > 0
        assert got == want

    def test_damaged_households_keep_only_their_own_amounts(self):
        """Cote d'Ivoire 2021-22's 38 damaged households: the file lost which input each line is.

        Their lines collide on the served key and core's audited collapse keeps one row per key
        (GrainCollapseWarning), so not every amount is served.  Each amount that IS served must be
        one of that household's own recorded lines, never another household's, and none is
        invented.
        """
        from collections import Counter
        _oracle_cell("CotedIvoire", "2021-22")
        cell = _DAMAGED["CotedIvoire", "2021-22"]
        assert cell["n"] == 38
        want = {hh: Counter(g) for hh, g in _lines(cell).groupby("hh")["line"]}
        ids = {CIV21_ID.format(*(int(x) for x in hh.split("/"))): hh for hh in want}
        served = _served_lines(cell["served"])
        assert set(served["i"]) <= set(ids)
        got = {ids[i]: Counter(g) for i, g in served.groupby("i")["line"]}
        assert got
        for hh, kept in got.items():
            assert not (kept - want[hh]), hh
        assert sum(map(sum, (c.values() for c in got.values()))) < sum(
            map(sum, (c.values() for c in want.values())))

    def test_a_payment_does_not_choose_the_kept_row(self):
        """Cote d'Ivoire 2021-22: core keeps the most complete row of a repeated key, and a
        payment must not change which.  E2_887008 files three lines on (Seed, Autre tubercule,
        Kg): a 1 kg gift, a 50 kg purchase (1 Sac(50kg), 16,000 CFA) and a 5 kg gift.  Without
        the payment they tie and core keeps the first; the script keeps it so."""
        _oracle_cell("CotedIvoire", "2021-22")
        served = _DAMAGED["CotedIvoire", "2021-22"]["served"]
        row = served.xs(("E2_887008", "Seed", "Autre tubercule", "Kg"),
                        level=["i", "input", "crop", "u"])
        assert len(row) == 1
        assert row["Quantity"].tolist() == [1.0] and row["Received_as_gift"].tolist() == [True]
        assert row["Purchased"].tolist() == [False] and row["Value_purchased"].isna().all()

    def test_a_repeated_key_keeps_the_payment_of_the_row_core_keeps(self):
        """Cote d'Ivoire 2021-22: the damaged households repeat 32 keys, on 88 rows of the wave's
        own parquet (written before core's collapse).  On each, the payment of the row core keeps
        is served: 24 payments, CFA 832,000.  The tests above check that nothing foreign is
        served; this one checks that the kept rows keep theirs (review of #2463, finding 6)."""
        from lsms_library.paths import data_root
        _oracle_cell("CotedIvoire", "2021-22")
        wave = pd.read_parquet(data_root("CotedIvoire") / "2021-22" / "_" / "plot_inputs.parquet")
        repeats = wave.index.duplicated(keep=False)
        keys = wave.index[repeats].unique()
        assert (int(repeats.sum()), len(keys)) == (88, 32)
        served = _DAMAGED["CotedIvoire", "2021-22"]["served"]
        on = served.reset_index().set_index(list(wave.index.names)).index.isin(keys)
        assert int(on.sum()) == 32
        paid = served["Value_purchased"][on].astype("float64")
        assert int(paid.notna().sum()) == 24
        assert paid.sum() == pytest.approx(832_000)

    def test_benin_2021_serves_the_unit_bought(self):
        """Benin 2021-22: ``Unit_purchased`` is 16B.09b, the unit of the quantity bought, not
        16B.03b, the unit used (review of #2463, finding 6).  A unit is served exactly where the
        file answers 16B.09b, and per household the purchase lines (quantity bought, its unit)
        are the file's ``(s16bq09a, s16bq09b)``, the label spelled as served."""
        from collections import Counter
        from lsms_library.ehcvm import served_unit_labels
        from lsms_library.local_tools import get_dataframe
        cell = _oracle_cell("Benin", "2021-22")
        raw, gate, served = cell["raw"], cell["gate"], cell["served"]
        labels = get_dataframe(str(ROOT / "Benin" / "2021-22" / S16B["Benin", "2021-22"]),
                               convert_categoricals=True)

        from tests.s16b_oracle import reviewed_answers
        labels = reviewed_answers(labels, "Benin", "2021-22", labels=True)

        def spelled(column):
            text = labels[column].astype("string").str.strip().str.replace(
                r"^(\d+)\.0$", r"\1", regex=True)
            known = text.dropna().unique()
            return text.map(dict(zip(known, served_unit_labels("Benin", known))))[gate]

        unit, used = spelled("s16bq09b"), spelled("s16bq03b")
        # The two questions differ often enough for the comparison to tell them apart.
        assert int((unit.notna() & used.notna() & unit.ne(used).fillna(False)).sum()) > 0
        assert int((unit.isna() & used.notna()).sum()) > 0
        assert int(served["Unit_purchased"].notna().sum()) == int(unit.notna().sum()) > 0

        def line(quantity, label):
            return (_number(quantity), None if pd.isna(label) else str(label))

        bought = gate & pd.to_numeric(raw["s16bq08"], errors="coerce").eq(1)
        hh = (raw["grappe"].astype("Int64").astype("string") + "/"
              + raw["menage"].astype("Int64").astype("string"))
        want = pd.DataFrame({"hh": hh[bought], "line": [line(q, u) for q, u in zip(
            pd.to_numeric(raw["s16bq09a"], errors="coerce")[bought], unit[bought[gate]])]})
        rows = served[served["Purchased"].astype("boolean").fillna(False).to_numpy()].reset_index()
        got = pd.DataFrame({"i": rows["i"], "line": [line(q, u) for q, u in zip(
            rows["Quantity_purchased"], rows["Unit_purchased"])]})
        want = Counter(_household(g) for _, g in want.groupby("hh")["line"])
        got = Counter(_household(g) for _, g in got.groupby("i")["line"])
        assert sum(want.values()) > 0
        assert got == want

    @pytest.fixture(scope="class", params=[c for c in S16B if c[0] in NO_PLOT],
                    ids=lambda c: f"{c[0]}-{c[1]}")
    def no_plot_cell(self, request):
        return _oracle_cell(*request.param)

    def test_a_payment_of_9999_is_missing_and_still_retrievable(self, no_plot_cell):
        """Only the 9,999s move at the read: decoded to missing, every other payment as stored,
        and the stored 9,999 is returned by ``missing_codes=False`` (NINES pins how many)."""
        from lsms_library.local_tools import get_dataframe
        cell = no_plot_cell
        key = (cell["country"], cell["wave"])
        native = get_dataframe(str(ROOT / key[0] / key[1] / S16B[key]),
                               convert_categoricals=False, missing_codes=False)
        stored = pd.to_numeric(native["s16bq09c"], errors="coerce")
        nines = stored.eq(9999) & cell["gate"]
        assert int(nines.sum()) == NINES.get(key, 0)
        assert cell["recorded"][nines].isna().all()
        rest = cell["gate"] & ~nines
        pd.testing.assert_series_equal(cell["recorded"][rest].astype("float64"),
                                       stored[rest].astype("float64"), check_names=False)
        assert not cell["served"]["Value_purchased"].astype("float64").eq(9999).any()

    def test_the_purchase_stays_where_the_payment_is_missing(self, no_plot_cell):
        """A purchase whose payment is missing (a decoded 9,999, or none recorded) is still
        served, with its quantities: per household, the lines (quantity used, quantity bought)
        that bought and paid nothing recorded, raw against served."""
        from collections import Counter
        cell = no_plot_cell
        bought = pd.to_numeric(cell["raw"]["s16bq08"], errors="coerce").eq(1) & cell["gate"]
        served = cell["served"]
        assert int(bought.sum()) == int(served["Purchased"].astype("boolean").fillna(False).sum())
        lines = _lines(cell, keep=bought & cell["value"].isna())
        want = Counter(_household(g) for _, g in lines.groupby("hh")["line"])
        got = Counter(_household(g) for _, g in
                      _served_lines(served, paid=False).groupby("i")["line"])
        assert got == want
        if NINES.get((cell["country"], cell["wave"])):
            assert sum(want.values()) > 0

    def test_senegal_2021_serves_the_payment_twice(self):
        """Senegal 2021-22: the raw ``s16bq09c`` that the transport serves equals
        ``Value_purchased`` row for row, its 9,999s missing in both."""
        served = _oracle_cell("Senegal", "2021-22")["served"]
        pd.testing.assert_series_equal(served["Value_purchased"].astype("float64"),
                                       served["s16bq09c"].astype("float64"), check_names=False)


def _lines(cell, keep=None):
    """A cell's recorded paying lines (or the ``keep`` lines): household ``grappe/menage`` and
    (used, bought, paid)."""
    raw, gate, value = cell["raw"], cell["gate"], cell["value"]
    paid = gate & value.notna()
    keep = paid if keep is None else keep
    used = pd.to_numeric(raw["s16bq03a"], errors="coerce")
    if cell["wave"] == "2021-22" and cell["country"] in GH2343_S16A:
        # GH #2343 (ruling 2026-12-23): an organic total of 98 beside a plot of the same
        # household coded 98 at 16A.24 is served unknown.
        from lsms_library.local_tools import get_dataframe
        source, paying = GH2343_S16A[cell["country"]]
        s16a = get_dataframe(str(ROOT / cell["country"] / "2021-22" / "Data" / source),
                             convert_categoricals=False)
        hit = pd.to_numeric(s16a["s16aq24a"], errors="coerce").eq(98)
        coded = set(zip(s16a.loc[hit, "grappe"], s16a.loc[hit, "menage"]))
        unknown = (raw["s16bq01"].isin([1, 2]) & used.eq(98) & pd.Series(
            [k in coded for k in zip(raw["grappe"], raw["menage"])], index=raw.index))
        assert int((unknown & paid).sum()) == paying
        used = used.mask(unknown)
    hh = (raw["grappe"].astype("Int64").astype("string") + "/"
          + raw["menage"].astype("Int64").astype("string"))
    return pd.DataFrame({"hh": hh, "line": [
        (_number(a), _number(b), _number(c)) for a, b, c in zip(
            used, pd.to_numeric(raw["s16bq09a"], errors="coerce"), value)]})[keep]


def _served_lines(served, paid=True):
    """The served paying lines (with ``paid=False``, the purchases with no payment): ``i`` and
    (Quantity, Quantity_purchased, Value_purchased)."""
    farm = _farm(served)
    pick = farm["Value_purchased"].notna() if paid else (
        farm["Value_purchased"].isna() & farm["Purchased"].astype("boolean").fillna(False))
    farm = farm[pick.astype(bool)].reset_index()
    farm["line"] = [(_number(a), _number(b), _number(c)) for a, b, c in zip(
        farm["Quantity"], farm["Quantity_purchased"], farm["Value_purchased"])]
    return farm

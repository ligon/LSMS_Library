"""``plot_labor`` registry keys for Mali, Burkina Faso and Niger (GH #2142).

The follow-up to PR #2200 (ledger ``sweep-plot-labor-keys-20261221.md``):

* ruling U3 (#2142): a family row that sums the members' day cells carries
  ``::plot_labor::member-day-sum`` -- the EHCVM waves of all three countries
  (16A.33 / 35 / 37 over three phases) and Niger's ECVMA (per member, and per
  category of non-family workers, over the two passages).  A Niger ECVMA
  line a gate's No sets to 0 over blank cells is not a sum: it carries
  ``::plot_labor::gate-zero`` alone (ruling G8); a No beside recorded days
  serves them, keyed ``gate-overruled`` too (ruling Q2, 2026-12-21).
* ruling G9 Q1: the EHCVM non-family ("hired") rows, and every row of Mali's
  EAC-I 2017-18, are a sum of workers x days against a printed form that
  asks the category's total days; they carry
  ``::plot_labor::workers-times-days``.

Builders combine several LINES (passages, phases, a repeated parcel) onto one
served row, so each line is keyed (``labor_days.line_keys``) and the summed
row takes the union of its contributing lines' keys
(``labor_days.union_line_keys``), after the collapse and beside it: the
origin keys alone do not move served numbers. Niger's #2249 pre-harvest
mean is a separate operation beside those origins.

Two tiers:

* data-free: the two helpers, each builder on synthetic rows through the
  real country helpers and wave scripts, the registry and the dispatcher;
* served (``requires_s3``): ``Country(C).derivation_inputs`` and the
  registered functions reproduce every keyed row of each country, and every
  row the inputs key is served with that key.

Mutants this file kills are listed in the ledger, with the test that kills
each.
"""
import importlib.util
from importlib import import_module
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.paths import countries_root
from tests._section2a_checks import private_section2a_check

# Modules by name: the package exports a FUNCTION called ``derivations``.
D = import_module("lsms_library.derivations")
L = import_module("lsms_library.labor_days")

NAN = np.nan
MDS, GZ, GO = L.MEMBER_DAY_SUM, L.GATE_ZERO, L.GATE_OVERRULED
WTD = L.WORKERS_TIMES_DAYS
#: Mali EAC-I waves whose a x b lines carry WTD (2014-15: the coordinator's
#: extension of ruling G9 Q1, 2026-12-21).
EACI_WTD_WAVES = ("2014-15", "2017-18")
#: ... and whose block gates key a No beside a product (GH #2007, G9 Q3).
EACI_GATED_WAVES = ("2017-18",)
COUNTRIES = ("Burkina_Faso", "Mali", "Niger")
ROOT = Path(countries_root())
requires_s3 = pytest.mark.requires_s3   # registered marker: -m "not requires_s3" deselects


def _module(country, name):
    repo = Path(__file__).resolve().parents[1]
    assert Path(ll.__file__).resolve().is_relative_to(repo), ll.__file__
    source = ROOT / country / "_" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"plk_{name}_actual_source", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def mali_module():
    return _module("Mali", "mali")


@pytest.fixture
def mali(mali_module, monkeypatch):
    monkeypatch.chdir(ROOT / "Mali" / "_")      # _labor_source_labels reads the mapping here
    return mali_module


@pytest.fixture(scope="module")
def niger():
    return _module("Niger", "niger")


def _script(country, wave, stop):
    """A wave script's definitions: its source up to *stop* (the first data
    read), executed with the country module importable."""
    path = ROOT / country / wave / "_" / "plot_labor.py"
    text = path.read_text()
    head = text[:text.index(stop)]
    country_dir = str(ROOT / country / "_")
    name = {"Burkina_Faso": "burkina_faso", "Mali": "mali", "Niger": "niger"}[country]
    saved = sys.modules.pop(name, None)
    sys.path.insert(0, country_dir)
    try:
        namespace = {"__name__": f"plk_script_{name}_{wave}", "__file__": str(path)}
        exec(compile(head, str(path), "exec"), namespace)
    finally:
        sys.path.remove(country_dir)
        sys.modules.pop(name, None)
        if saved is not None:
            sys.modules[name] = saved
    return namespace


def _s16a(rows):
    """A synthetic EHCVM s16a frame: two family slots per phase, two categories."""
    cols = ["grappe", "menage", "s16aq02", "s16aq03"]
    cols += ["s16aq32", "s16aq34", "s16aq36", "s16aq38", "s16aq40", "s16aq42"]
    for q in ("33", "35", "37"):
        cols += [f"s16aq{q}a_{k}" for k in (1, 2)] + [f"s16aq{q}b_{k}" for k in (1, 2)]
    for q in ("39", "41", "43"):
        for x in "abc":
            cols += [f"s16aq{q}{x}_{k}" for k in (1, 2)]
    base = {c: NAN for c in cols}
    df = pd.DataFrame([dict(base, **r) for r in rows], columns=cols, dtype="float64")
    return df.astype({"grappe": "int64", "menage": "int64"})


def _keys(frame):
    """{(plot_id, source): Derivation or None} of a served-shaped frame."""
    flat = frame.reset_index()
    return {(p, s): (None if pd.isna(d) else d)
            for p, s, d in zip(flat["plot_id"], flat["source"], flat["Derivation"])}


# ---------------------------------------------------------------------------
# the two helpers (data-free)
# ---------------------------------------------------------------------------

def test_line_keys_keys_only_served_lines_and_joins_in_union_order():
    served = pd.Series([True, False, True, True, True], index=[0, 0, 1, 1, 2])
    got = L.line_keys(served, {MDS: True, GO: [False, True, True, False, False]},
                      gate_zero=[False, False, False, False, True])
    assert str(got.dtype) == "string"
    assert list(got.index) == [0, 0, 1, 1, 2]       # positional; labels repeat
    assert got.iloc[0] == MDS
    assert pd.isna(got.iloc[1])                      # an NA line is never keyed
    assert got.iloc[2] == D.union_keys([GO, MDS]) == f"{GO}+{MDS}"
    assert got.iloc[3] == MDS
    assert got.iloc[4] == GZ                          # a gate zero is not a sum
    assert L.line_keys(served).isna().all()           # no marks, no keys


def _lines():
    rows = [
        # plot, source, PersonDays, Derivation
        ("a", "hired", 3.0, MDS), ("a", "hired", 4.0, MDS),        # both summed
        ("b", "hired", 0.0, GZ), ("b", "hired", 5.0, MDS),         # a No beside days
        ("c", "hired", 0.0, GZ), ("c", "hired", 0.0, GZ),          # No in both passages
        ("d", "hired", NAN, MDS), ("d", "hired", 2.0, None),       # NA lines add nothing
        ("e", "hired", NAN, None),                                  # nothing keyed
        ("f", "hired", 1.0, f"{GO}+{MDS}"), ("f", "hired", 1.0, MDS),
        (None, "hired", 1.0, MDS),                                  # an NA plot is a group
        ("g", "family", NAN, GZ), ("g", "family", 6.0, MDS),       # NA gate zero: inert
    ]
    df = pd.DataFrame(rows, columns=["plot_id", "source", "PersonDays", "Derivation"])
    df["t"], df["i"] = "w", "h"
    return df.astype({"plot_id": "string", "Derivation": "string"})


def test_union_line_keys_follows_the_builders_groupby():
    lines = _lines()
    by = ["t", "i", "plot_id", "source"]
    got = L.union_line_keys(lines, by)
    sums = lines.groupby(by, dropna=False, sort=True)["PersonDays"].sum(min_count=1)
    assert got.index.equals(sums.index)               # assignable by position
    want = {"a": MDS, "b": MDS, "c": GZ, "d": None, "e": None,
            "f": f"{GO}+{MDS}", None: MDS, "g": MDS}
    have = {(None if pd.isna(k[2]) else k[2]): (None if pd.isna(v) else v)
            for k, v in got.items()}
    assert have == want
    assert str(got.dtype) == "string"


# ---------------------------------------------------------------------------
# Mali: plot_labor_finalize carries the lines' keys
# ---------------------------------------------------------------------------

def _pieces(with_derivation=True):
    rows = [
        # t, i, plot_id, source, PersonDays, Wage, Derivation
        ("2017-18", "h", "1_1", "family", 4.0, NAN, "k"),
        ("2017-18", "h", "1_1", "family", 6.0, NAN, MDS),
        ("2017-18", "h", "1_2", "hired", 99.0, 500.0, "k"),   # raw sentinel, no computed-day instruction
        ("2017-18", "h", "1_2", "hired", 2.0, NAN, MDS),
        ("2017-18", "h", "1_3", "hired", 99.0, 700.0, "k"),   # blanked; the Wage keeps the row
        ("2017-18", "h", "1_4", "other", 0.0, NAN, "k"),      # no content: dropped
        ("2017-18", "h", "1_4", "other", 3.0, NAN, MDS),
    ]
    df = pd.DataFrame(rows, columns=["t", "i", "plot_id", "source", "PersonDays", "Wage",
                                     "Derivation"])
    return df if with_derivation else df.drop(columns="Derivation")


def test_mali_finalize_carries_the_keys_of_the_lines_it_serves(mali):
    got = mali.plot_labor_finalize(_pieces())
    assert list(got.columns) == ["PersonDays", "Wage", "Derivation"]
    plain = mali.plot_labor_finalize(_pieces(with_derivation=False))
    pd.testing.assert_frame_equal(got[["PersonDays", "Wage"]], plain)   # numbers untouched
    keys = _keys(got)
    assert keys[("1_1", "family")] == D.union_keys(["k", MDS])
    assert keys[("1_2", "hired")] == MDS          # the blanked 99 adds no key
    assert keys[("1_3", "hired")] is None         # PersonDays NA: no key
    assert keys[("1_4", "other")] == MDS          # the dropped 0 adds no key
    assert pd.isna(got.loc[("2017-18", "h", "1_3", "hired"), "PersonDays"])


def test_mali_finalize_without_keys_serves_none(mali):
    got = mali.plot_labor_finalize(_pieces(with_derivation=False))
    assert list(got.columns) == ["PersonDays", "Wage"]


# ---------------------------------------------------------------------------
# Niger and Burkina Faso EHCVM
# ---------------------------------------------------------------------------

_EHCVM_ROWS = [
    # parcel 1_1: two members at preparation, one at harvest; 2 men x 3 days hired
    dict(grappe=7, menage=2, s16aq02=1, s16aq03=1, s16aq33b_1=10, s16aq33b_2=5, s16aq37b_1=3,
         s16aq39a_1=2, s16aq39b_1=3, s16aq39c_1=900),
    # parcel 1_1 again (a repeated parcel row): one more family day
    dict(grappe=7, menage=2, s16aq02=1, s16aq03=1, s16aq35b_1=1),
    # parcel 2_1: hired pay only, no family day
    dict(grappe=7, menage=2, s16aq02=2, s16aq03=1, s16aq41c_1=0),
    # parcel 3_1: nothing
    dict(grappe=7, menage=2, s16aq02=3, s16aq03=1),
]


def _ehcvm_expected(family_1_1=19.0):
    return {("1_1", "family"): (family_1_1, MDS), ("1_1", "hired"): (6.0, WTD),
            ("2_1", "hired"): (NAN, None)}


def _check_ehcvm(got, want):
    keys = _keys(got)
    assert set(keys) == set(want)
    for k, (days, key) in want.items():
        row = got.xs(k, level=["plot_id", "source"])
        value = row["PersonDays"].astype(float).iloc[0]
        assert (np.isnan(days) and np.isnan(value)) or value == days, k
        assert keys[k] == key, k


def test_niger_ehcvm_family_rows_are_member_day_sums(niger):
    src = _s16a(_EHCVM_ROWS)
    got = niger._finish_plot_labor(niger.plot_labor_ehcvm(src, "2018-19"), "2018-19")
    assert "Derivation" in got.columns
    _check_ehcvm(got, _ehcvm_expected())


_EHCVM_GO_ROWS = [
    # 1_1: a family phase answered No beside a day of its own grid, and a
    # non-family phase answered No beside workers x days: overruled, served
    dict(grappe=7, menage=2, s16aq02=1, s16aq03=1, s16aq32=2, s16aq33b_1=4, s16aq34=1,
         s16aq35b_1=2, s16aq38=2, s16aq39a_1=2, s16aq39b_1=3, s16aq40=1, s16aq41a_1=1,
         s16aq41b_1=1),
    # 2_1: No beside nothing (the interview's skip); another phase reports
    dict(grappe=7, menage=2, s16aq02=2, s16aq03=1, s16aq32=2, s16aq34=1, s16aq35b_1=5,
         s16aq38=2, s16aq40=1, s16aq41a_1=1, s16aq41b_1=2),
    # 3_1: No beside recorded zeros, and a No beside days of ANOTHER phase's grid
    dict(grappe=7, menage=2, s16aq02=3, s16aq03=1, s16aq32=2, s16aq33b_1=0, s16aq36=2,
         s16aq35b_1=3, s16aq38=2, s16aq39a_1=0, s16aq39b_1=3, s16aq42=9, s16aq43a_1=1,
         s16aq43b_1=2),
]
_EHCVM_GO_WANT = {
    ("1_1", "family"): (6.0, f"{GO}+{MDS}"), ("1_1", "hired"): (7.0, f"{GO}+{WTD}"),
    ("2_1", "family"): (5.0, MDS), ("2_1", "hired"): (2.0, WTD),
    ("3_1", "family"): (3.0, MDS), ("3_1", "hired"): (2.0, WTD),   # code 9 is not No
}


def test_niger_ehcvm_overruled_gate_is_keyed(niger):
    got = niger._finish_plot_labor(niger.plot_labor_ehcvm(_s16a(_EHCVM_GO_ROWS), "2018-19"),
                                   "2018-19")
    _check_ehcvm(got, _EHCVM_GO_WANT)


def test_mali_ehcvm_overruled_gate_is_keyed(mali):
    _check_ehcvm(mali.ehcvm_plot_labor(_s16a(_EHCVM_GO_ROWS), "2018-19"), _EHCVM_GO_WANT)


def test_said_no_beside_reads_codes_and_positive_amounts():
    gate = pd.Series([2, 2, 2, 1, NAN, 9, 2.0])
    amounts = pd.DataFrame({"a": [3, NAN, 0, 3, 3, 3, NAN], "b": [NAN, NAN, 0, 0, 0, 0, 0.5]})
    got = L.said_no_beside(gate, amounts)
    assert got.tolist() == [True, False, False, False, False, False, True]
    assert L.said_no_beside(gate, amounts.iloc[:, :0]).tolist() == [False] * 7
    with pytest.raises(ValueError, match="rows"):
        L.said_no_beside(gate[:3], amounts)


def test_burkina_ehcvm_family_rows_are_member_day_sums():
    ns = _script("Burkina_Faso", "2018-19", "src = get_dataframe(")
    src = _s16a(_EHCVM_ROWS)
    got = ns["_finish_plot_labor"](ns["plot_labor_ehcvm"](src, "2018-19"), "2018-19")
    _check_ehcvm(got, _ehcvm_expected())


# ---------------------------------------------------------------------------
# Niger ECVMA: the wave scripts' lines
# ---------------------------------------------------------------------------

def _ecvma_2011(rows):
    cols = ["hid", "as01q03", "as01q05", "as02aq27a", "as02aq27b", "as02aq27c", "as02aq27d",
            "as02aq27e", "as02aq20b", "as02aq21b"]
    base = {c: NAN for c in cols}
    return pd.DataFrame([dict(base, **r) for r in rows], columns=cols, dtype="float64")


def test_niger_ecvma_line_keys_follow_rule_c():
    ns = _script("Niger", "2011-12", "pp = get_dataframe(")
    df = _ecvma_2011([
        dict(hid=101, as01q03=1, as01q05=1, as02aq27a=1, as02aq27b=3, as02aq27d=2, as02aq27e=50,
             as02aq20b=4, as02aq21b=5),                              # Yes: a sum
        dict(hid=101, as01q03=1, as01q05=2, as02aq27a=2),            # No, blank: a gate zero
        dict(hid=101, as01q03=1, as01q05=3, as02aq27a=2, as02aq27c=6),   # No beside a day
        dict(hid=101, as01q03=1, as01q05=4, as02aq27a=2, as02aq27b=0),   # No beside a zero
        dict(hid=101, as01q03=1, as01q05=5, as02aq27b=7),            # unanswered: a sum
        dict(hid=101, as01q03=1, as01q05=6, as02aq27a=1, as02aq27b=99),  # 99 is blank
        dict(hid=101, as01q03=1, as01q05=7, as02aq27a=9),            # 9 (manquant) is not No
        dict(hid=101, as01q03=1, as01q05=8, as02aq27a=9, as02aq27b=2),
    ])
    hired = ns["_rows"](df, "hired", ["as02aq27b", "as02aq27c", "as02aq27d"],
                        gate_col="as02aq27a", wage_col="as02aq27e")
    family = ns["_rows"](df, "family", ["as02aq20b", "as02aq21b"])
    got = dict(zip(hired["plot_id"], zip(hired["PersonDays"], hired["Derivation"])))
    assert got["1_1"] == (5.0, MDS)
    assert got["1_2"] == (0.0, GZ)                            # ruling G8
    assert got["1_3"] == (6.0, D.union_keys([GO, MDS]))     # reported days win (Q2)
    assert got["1_4"] == (0.0, MDS)
    assert got["1_5"] == (7.0, MDS)
    assert pd.isna(got["1_6"][0]) and pd.isna(got["1_6"][1])
    assert pd.isna(got["1_7"][0]) and pd.isna(got["1_7"][1])
    assert got["1_8"] == (2.0, MDS)
    fam = dict(zip(family["plot_id"], zip(family["PersonDays"], family["Derivation"])))
    assert fam["1_1"] == (9.0, MDS) and pd.isna(fam["1_2"][1])


def test_niger_ecvma_rows_union_their_passages(niger):
    ns = _script("Niger", "2011-12", "pp = get_dataframe(")
    pp = _ecvma_2011([dict(hid=101, as01q03=1, as01q05=1, as02aq27a=2),
                      dict(hid=101, as01q03=1, as01q05=2, as02aq27a=2),
                      dict(hid=101, as01q03=1, as01q05=3, as02aq27a=2, as02aq27b=2)])
    ph = _ecvma_2011([dict(hid=101, as01q03=1, as01q05=1, as02aq27a=1, as02aq27b=4),
                      dict(hid=101, as01q03=1, as01q05=3, as02aq27a=2)])
    lines = pd.concat([ns["_rows"](pp, "hired", ["as02aq27b", "as02aq27c", "as02aq27d"],
                                   gate_col="as02aq27a"),
                       ns["_rows"](ph, "hired", ["as02aq27b", "as02aq27c", "as02aq27d"],
                                   gate_col="as02aq27a")], ignore_index=True)
    got = niger._finish_plot_labor(lines, "2011-12")
    keys = _keys(got)
    assert keys[("1_1", "hired")] == MDS                     # 0 (No) + 4: a sum
    assert got.xs(("1_1", "hired"), level=["plot_id", "source"])["PersonDays"].iloc[0] == 4.0
    assert keys[("1_2", "hired")] == GZ                      # the No's 0 alone
    assert keys[("1_3", "hired")] == D.union_keys([GO, MDS])  # a gate zero beside a Q2 line
    assert got.xs(("1_3", "hired"), level=["plot_id", "source"])["PersonDays"].iloc[0] == 2.0



@pytest.mark.parametrize("wave", ["2011-12", "2014-15"])
def test_niger_ecvma_scripts_fill_zero_only_over_blank_cells(wave):
    """Ruling Q2 (2026-12-21): both ECVMA scripts follow rule (c) -- a No
    fills 0 only where the line's cells are all blank; "the No wins" is gone."""
    text = (ROOT / "Niger" / wave / "_" / "plot_labor.py").read_text()
    assert text.count("days = days.mask(gate.eq(2) & days.isna(), 0)") == 1
    assert "gate != 2" not in text

def test_workers_times_days_is_the_builders_sum():
    a = pd.DataFrame({"m": [2, NAN, 3, NAN], "f": [1, 4, NAN, NAN]}, index=[9, 9, 8, 7])
    b = pd.DataFrame({"x": [3, 5, 2, 1], "y": [NAN, 2, NAN, NAN]})   # aligned by position
    got = L.workers_times_days(a, b)
    assert list(got.index) == [9, 9, 8, 7]
    assert got.iloc[0] == 6.0          # 2 x 3; the women's pair lacks days
    assert got.iloc[1] == 8.0          # the men's pair lacks a head count
    assert got.iloc[2] == 6.0
    assert pd.isna(got.iloc[3])        # no pair: blank, not 0
    with pytest.raises(ValueError, match="shape"):
        L.workers_times_days(a, b[["x"]])


@pytest.mark.parametrize("wave", EACI_WTD_WAVES)
def test_mali_eaci_script_keys_every_line(wave):
    text = (ROOT / "Mali" / wave / "_" / "plot_labor.py").read_text()
    assert text.count("'Derivation': _keys(") == 6
    ns = {}
    head = text[text.index("def _keys"):text.index("pieces = []")]
    exec("from lsms_library.labor_days import GATE_OVERRULED, WORKERS_TIMES_DAYS, line_keys\n"
         + head, ns)
    got = ns["_keys"](pd.Series([4.0, NAN, 0.0]))
    assert got[0] == WTD and pd.isna(got[1]) and got[2] == WTD


@pytest.mark.parametrize("wave", EACI_WTD_WAVES)
def test_mali_eaci_masks_worker_and_day_answers_before_the_passage_sum(mali, wave):
    """An answer of 99 is missing. A passage with 7 × 12 + 3 × 5 contributes 99."""
    path = ROOT / "Mali" / wave / "_" / "plot_labor.py"
    script = path.read_text()
    ns = _script("Mali", wave, "pieces = []")
    _, ids, files = mali._EACI_PLOT_LABOR[wave]
    frames = {}
    for passage, (filename, (field, parcel), blocks) in enumerate(files):
        raw = pd.DataFrame({ids[0]: 1, ids[1]: 1, field: 1, parcel: [1, 2, 3, 4]})
        for source, gate, pairs, wages in blocks:
            raw[gate] = 1
            for workers, days in pairs:
                raw[workers] = raw[days] = NAN
            for wage in wages:
                raw[wage] = NAN
        # The same exercise covers the family, hired and other grids.
        for source, gate, pairs, wages in blocks[:3]:
            (a, b), (c, d) = pairs[:2]
            if passage == 0:
                raw[a], raw[b] = [7, 99, 2, 25], [12, 4, 999, 39]
                raw[c], raw[d] = [3, 2, NAN, 3], [5, 7, NAN, 8]
                if wages:
                    raw[wages[0]] = [10, 999999, 5, NAN]
            else:
                raw[a], raw[b] = [NAN, 2, NAN, NAN], [NAN, 3, NAN, NAN]
        frames[filename] = raw

    saved = {}
    ns["get_dataframe"] = lambda name, **kw: frames[Path(name).name].copy()
    ns["to_parquet"] = lambda df, name: saved.update(result=df)
    exec(compile(script[script.index("pieces = []"):], str(path), "exec"), ns)
    result = saved["result"].reset_index().set_index(["source", "plot_id"])
    assert len(result) == 10
    for source in ("family", "hired", "other"):
        rows = result.loc[source].loc[["1_1", "1_2", "1_4"]]
        assert rows.PersonDays.tolist() == [99, 20, 999]
        assert rows.Derivation.eq(WTD).all()
    assert result.loc[("hired", "1_1"), "Wage"] == 10
    assert pd.isna(result.loc[("hired", "1_2"), "Wage"])
    paid = result.loc[("hired", "1_3")]
    assert paid.Wage == 5 and pd.isna(paid.PersonDays) and pd.isna(paid.Derivation)


def test_mali_2017_block_gate_no_beside_a_product_is_overruled():
    """#2007 (ruling G9 Q3): the grid is served, the contradiction keyed."""
    ns = _script("Mali", "2017-18", "pieces = []")
    pp = pd.DataFrame({
        "s11eq08":   [2,   2,   1,   9,   2,   2,   NAN],
        "s11eq09a1": [2,   0,   2,   2,   NAN, 99,  2],
        "s11eq09a2": [3,   3,   3,   3,   NAN, 3,   3],
        "s11eq09b1": [NAN, NAN, NAN, NAN, NAN, NAN, NAN],
        "s11eq09b2": [NAN, NAN, NAN, NAN, NAN, NAN, NAN],
        "s11eq09c1": [NAN, NAN, NAN, NAN, NAN, NAN, NAN],
        "s11eq09c2": [NAN, NAN, NAN, NAN, NAN, NAN, NAN],
    })
    oth = ns["_sumcols"](*[ns["_prod"](pp, f"s11eq09{c}1", f"s11eq09{c}2") for c in "abc"])
    got = ns["_keys"](oth, ns["_overruled"](pp, pp, ("s11eq08", "s11eq09")))
    want = [f"{GO}+{WTD}",   # No beside 2 x 3: served 6, overruled
            WTD,             # No beside 0 x 3: a recorded zero, not overruled
            WTD, WTD,        # Yes; code 9 (Manquant) is not No
            None,            # No over blank cells: no line
            None,            # 99 is a code: the product is blank
            WTD]             # no answer is not No
    assert [None if pd.isna(k) else k for k in got] == want
    assert list(oth.astype(float).fillna(-1)) == [6.0, 0.0, 6.0, 6.0, -1, -1, 6.0]


def test_mali_2017_ph_blocks_each_answer_to_their_own_gate():
    ns = _script("Mali", "2017-18", "pieces = []")
    ph = pd.DataFrame({"s7eq06": [2, 1], "s7eq12": [1, 2],
                       "s7eq07a1": [1, 1], "s7eq07a2": [4, 4],
                       "s7eq13a1": [NAN, 1], "s7eq13a2": [NAN, NAN]})
    go = ns["_overruled"](ph, ph, ("s7eq06", "s7eq07"), ("s7eq12", "s7eq13"))
    assert go.tolist() == [True, False]   # 7E.12's No sits over a blank product


def test_mali_2017_each_piece_checks_the_gates_of_its_own_grids():
    """At the call sites: every (gate, grid) pair is a question and the grid
    that follows it, and each piece is checked against exactly the gates of
    the grids it sums -- 11E.04/06/08 and 7E.04 to 7E.14."""
    import re
    text = (ROOT / "Mali" / "2017-18" / "_" / "plot_labor.py").read_text()
    calls = re.findall(r"_keys\((\w+), _overruled\(\s*(\w+_codes), (\w+),((?:\s*\('\w+', '\w+'\),?)+)\)\)",
                       text)
    assert len(calls) == 6, len(calls)
    seen = []
    for var, codes, frame, blocks in calls:
        assert codes == f"{frame}_codes", (var, codes, frame)
        pairs = re.findall(r"\('(s(?:11|7)eq)(\d\d)', '(s(?:11|7)eq)(\d\d)'\)", blocks)
        for p1, g, p2, q in pairs:
            assert p1 == p2 and int(q) == int(g) + 1, (var, g, q)
        assignment = re.search(rf"\n{var} = _sumcols\((.*?)\)\n", text, re.S).group(1)
        summed = set(re.findall(r"'(s(?:11|7)eq\d\d)[abc]1'", assignment))
        assert {p + q for p, _g, _p, q in pairs} == summed, (var, summed, pairs)
        seen += [p + g for p, g, _p, _q in pairs]
    assert sorted(seen) == sorted(["s11eq04", "s11eq06", "s11eq08"]
                                  + [f"s7eq{q:02d}" for q in range(4, 15, 2)])



def test_niger_2014_script_keys_its_lines_too():
    text = (ROOT / "Niger" / "2014-15" / "_" / "plot_labor.py").read_text()
    assert "ecvma_labor_line_keys(" in text and "'Derivation': key" in text


# ---------------------------------------------------------------------------
# registry and dispatcher
# ---------------------------------------------------------------------------

def test_member_day_sum_names_the_three_countries():
    rec = D.framework_records()[MDS]
    assert set(COUNTRIES) <= set(rec.countries)
    for country in COUNTRIES:
        assert MDS in D.records_for(country)


def test_workers_times_days_is_registered_for_its_countries_only():
    rec = D.framework_records()[WTD]
    assert list(rec.countries) == [
        "Benin", "Burkina_Faso", "CotedIvoire", "Ethiopia", "GhanaSPS", "Guinea-Bissau",
        "Mali", "Niger", "Nigeria", "Senegal", "Togo",
    ]
    assert rec.table == "plot_labor" and list(rec.columns) == ["PersonDays"]
    assert rec.function == "lsms_library.labor_days:workers_times_days"
    assert rec.inputs == "lsms_library.labor_days:plot_labor_inputs"
    assert D.resolve_callable(rec.function) is L.workers_times_days
    assert "CONFLICTS with the printed forms" in rec.rule
    for country in COUNTRIES:
        assert WTD in D.records_for(country)
    for country in ("Tanzania", "Uganda", "Malawi"):
        assert WTD not in D.records_for(country)


@pytest.mark.parametrize("country", COUNTRIES)
def test_each_country_defines_its_reader(country):
    module = f"lsms_library.countries.{country}._.{country.lower()}"
    reader = D.resolve_callable(f"{module}:plot_labor_inputs")
    assert callable(reader)
    with pytest.raises(KeyError):
        reader(wave="1999-00")


@pytest.mark.parametrize("country", COUNTRIES)
def test_country_derivation_inputs_hands_the_country_to_the_dispatcher(monkeypatch, country):
    seen = []
    frame = pd.DataFrame({"x": [1.0]}, index=pd.MultiIndex.from_tuples(
        [("2018-19", "not-a-household", "1_1")], names=["t", "i", "plot_id"]))

    def reader(country, wave=None):
        seen.append((country, wave))
        return frame.copy()

    monkeypatch.setattr(L, "plot_labor_inputs", reader)
    model = ll.Country(country, preload_panel_ids=False)
    keys = [k for k, rec in D.framework_records().items()
            if rec.table == "plot_labor" and country in (rec.countries or ())]
    assert MDS in keys
    for key in keys:
        assert model.derivation_inputs(key)["x"].tolist() == [1.0]
    assert seen == [(country, None)] * len(keys)


# ---------------------------------------------------------------------------
# served: the inputs reproduce every keyed row
# ---------------------------------------------------------------------------

LEVELS = ["t", "i", "plot_id", "source"]
EHCVM_FAMILY = ("s16aq33b_", "s16aq35b_", "s16aq37b_")
EHCVM_WORKERS = ("s16aq39a_", "s16aq41a_", "s16aq43a_")


def _served(country):
    df = ll.Country(country).plot_labor()
    if "v" in df.index.names:
        df = df.droplevel("v")
    return df.reorder_levels(LEVELS)


def _num(frame):
    return frame.apply(lambda s: pd.to_numeric(s, errors="coerce")).astype(float)


def _union(rows):
    """Per (t, i, plot_id, source): the lines' days summed (min_count=1) and
    their keys' union, a gate zero counting only where every served line is one."""
    rows = rows[rows["PersonDays"].notna()]
    out = {}
    for k, g in rows.groupby(LEVELS, sort=True):
        keys = [x for x in g["Derivation"] if isinstance(x, str)]
        if keys and all(x == GZ for x in keys) and len(keys) == len(g):
            key = GZ
        else:
            key = D.union_keys([x for x in keys if x != GZ])
        out[k] = (g["PersonDays"].sum(), key)
    frame = pd.DataFrame.from_dict(out, orient="index", columns=["PersonDays", "Derivation"])
    frame.index = pd.MultiIndex.from_tuples(frame.index, names=LEVELS)
    return frame


def _ehcvm_lines(flat, gates=True):
    """The EHCVM waves' lines (one per s16a row and source) from the inputs:
    family member-day sums, non-family workers x days, and (Mali, Niger:
    ruling G8) a phase gate's No beside a positive count of its own grid."""
    fam = [c for c in flat.columns if c.startswith(EHCVM_FAMILY)]
    days = L.member_day_sum(_num(flat[fam]))
    workers = [c for c in flat.columns if c.startswith(EHCVM_WORKERS)]
    days_cols = [c[:7] + "b" + c[8:] for c in workers]      # s16aq39a_1 -> s16aq39b_1
    days_cells = pd.DataFrame({c: flat[c] if c in flat.columns else NAN for c in days_cols},
                              index=flat.index)
    hired_days = L.workers_times_days(flat[workers], days_cells)
    products = pd.DataFrame(_num(flat[workers]).to_numpy() * _num(days_cells).to_numpy(),
                            columns=workers, index=flat.index)
    fam_go = np.zeros(len(flat), dtype=bool)
    hired_go = np.zeros(len(flat), dtype=bool)
    if gates:
        for gate, grid in zip(("s16aq32", "s16aq34", "s16aq36"), EHCVM_FAMILY):
            no = pd.to_numeric(flat[gate], errors="coerce").eq(2).fillna(False).to_numpy(bool)
            fam_go |= no & (_num(flat[[c for c in fam if c.startswith(grid)]]) > 0).any(axis=1).to_numpy()
        for gate, grid in zip(("s16aq38", "s16aq40", "s16aq42"), EHCVM_WORKERS):
            no = pd.to_numeric(flat[gate], errors="coerce").eq(2).fillna(False).to_numpy(bool)
            hired_go |= no & (products[[c for c in workers if c.startswith(grid)]] > 0).any(axis=1).to_numpy()

    def key(served, base, go):
        out = np.where(served, base, None).astype(object)
        out[served & go] = D.union_keys([GO, base])
        return out
    family = flat[["t", "i", "plot_id"]].assign(
        source="family", PersonDays=days.to_numpy(),
        Derivation=key(days.notna().to_numpy(), MDS, fam_go))
    hired = flat[["t", "i", "plot_id"]].assign(
        source="hired", PersonDays=hired_days.to_numpy(),
        Derivation=key(hired_days.notna().to_numpy(), WTD, hired_go))
    return pd.concat([family, hired], ignore_index=True)


def _niger_ecvma_lines(niger, flat):
    pieces = []
    for t, files in niger._ECVMA_PLOT_LABOR.items():
        g = flat[flat["t"] == t]
        for _fn, _plot, lines in files:
            for source, gate, cells, _wage in lines:
                block = _num(g[[f"{c}_summed" for c in cells]])
                days = L.member_day_sum(block)
                no = (pd.to_numeric(g[gate], errors="coerce").eq(2).fillna(False).to_numpy(bool)
                      if gate else np.zeros(len(g), dtype=bool))
                blank = block.isna().all(axis=1).to_numpy()
                positive = (block > 0).any(axis=1).to_numpy()
                # rule (c) (ruling Q2): a No fills 0 only over blank cells
                served = np.where(no & blank, 0.0, days.to_numpy(dtype=float, na_value=NAN))
                key = np.where(~np.isnan(served), MDS, None).astype(object)
                key[~np.isnan(served) & no & positive] = D.union_keys([GO, MDS])
                key[no & blank] = GZ                             # ruling G8
                pieces.append(g[["t", "i", "plot_id"]].assign(
                    source=source, PersonDays=served, Derivation=key))
    return pd.concat(pieces, ignore_index=True)


def _mali_eaci_lines(mali, flat):
    """Mali's EAC-I lines as the wave scripts form them: per file and source,
    the a x b products of every block summed (min_count=1) over the summed
    cells. The source answers are already masked. Keep their products and
    sums, apply the wage mask, and require positive days or a positive wage."""
    sentinels = mali._LABOR_SENTINELS
    pieces = []
    for t, (_id, _cols, files) in mali._EACI_PLOT_LABOR.items():
        if t not in EACI_WTD_WAVES:
            continue
        g = flat[flat["t"] == t]
        for _fn, _plot, lines in files:
            by_source = {}
            for source, gate, pairs, wages in lines:
                by_source.setdefault(source, []).append((gate, pairs, wages))
            for source, blocks in by_source.items():
                pairs = [p for _g, ps, _w in blocks for p in ps]
                wages = [w for _g, _p, ws in blocks for w in ws]
                days = L.workers_times_days(g[[f"{a}_summed" for a, _b in pairs]],
                                            g[[f"{b}_summed" for _a, b in pairs]])
                wage = (_num(g[[f"{w}_summed" for w in wages]]).sum(axis=1, min_count=1)
                        if wages else pd.Series(NAN, index=g.index))
                wage = wage.mask(wage.isin(sentinels))
                keep = (days.fillna(0).gt(0) | wage.fillna(0).gt(0)).to_numpy()
                go = np.zeros(len(g), dtype=bool)
                if t in EACI_GATED_WAVES:                      # GH #2007, ruling G9 Q3
                    for gate, block_pairs, _w in blocks:
                        no = pd.to_numeric(g[gate], errors="coerce").eq(2).fillna(False)
                        prod = (_num(g[[f"{a}_summed" for a, _b in block_pairs]]).to_numpy()
                                * _num(g[[f"{b}_summed" for _a, b in block_pairs]]).to_numpy())
                        go |= no.to_numpy(bool) & (prod > 0).any(axis=1)
                key = np.where(days.notna(), WTD, None).astype(object)
                key[days.notna().to_numpy() & go] = D.union_keys([GO, WTD])
                line = g[["t", "i", "plot_id"]].assign(
                    source=source, PersonDays=days.to_numpy(), Derivation=key)
                pieces.append(line[keep])
    return pd.concat(pieces, ignore_index=True)


def _niger_preharvest(expected, flat):
    """Adjust the historical sum by exactly the excess in 2A.28–35 (#2249)."""
    ph = flat[flat["t"] == "2014-15"]
    pieces = []
    for source, question in (("family", None), ("other", 34), ("hired", 35)):
        cells = ([f"AS02AQ{q}B_summed" for q in range(28, 34)] if question is None
                 else [f"AS02AQ{question}{x}_summed" for x in "BCD"])
        days = _num(ph[cells]).sum(axis=1, min_count=1)
        if question is not None:
            no = ph[f"AS02AQ{question}A"].eq(2).fillna(False)
            days = days.mask(no & days.isna(), 0)
        pay = ph["AS02AQ35E_summed"] if source == "hired" else NAN
        pieces.append(ph[["t", "i", "plot_id"]].assign(source=source, days=days, pay=pay))
    grouped = pd.concat(pieces).groupby(LEVELS)
    repeated = grouped[["days", "pay"]].count().ge(2).any(axis=1)
    excess = grouped.days.sum(min_count=1) - grouped.days.mean()
    expected["PersonDays"] -= excess.reindex(expected.index).fillna(0)
    mask = expected.index.isin(repeated.index[repeated])
    expected.loc[mask, "Derivation"] = expected.loc[mask, "Derivation"].map(
        lambda k: D.union_keys([k, "Niger::plot_labor::preharvest-parcel-mean"]))


def _expected(country, inp):
    flat = inp.reset_index()
    ehcvm = flat[flat["t"].isin(["2018-19", "2021-22"])]
    pieces = [_ehcvm_lines(ehcvm, gates=country in ("Mali", "Niger"))]
    if country == "Niger":
        pieces.append(_niger_ecvma_lines(_module("Niger", "niger"),
                                         flat[flat["t"].isin(["2011-12", "2014-15"])]))
    if country == "Mali":
        pieces.append(_mali_eaci_lines(_module("Mali", "mali"),
                                       flat[flat["t"].isin(EACI_WTD_WAVES)]))
    expected = _union(pd.concat(pieces, ignore_index=True))
    if country == "Niger":
        _niger_preharvest(expected, flat)
    return expected


def _keyed(frame, key):
    d = frame["Derivation"].astype("string")
    return frame[d.str.split("+").apply(lambda ks: isinstance(ks, list) and key in ks)
                 .astype(bool)]


def _modelled(country, frame):
    """The served waves the expected frame models."""
    waves = {"Burkina_Faso": ("2018-19",), "Niger": ("2011-12", "2014-15", "2018-19", "2021-22"),
             "Mali": ("2018-19", "2021-22") + EACI_WTD_WAVES}[country]
    return frame[frame.index.get_level_values("t").isin(waves)]


@pytest.fixture(scope="module", params=COUNTRIES)
@private_section2a_check
def country_frames(request):
    country = request.param
    model = ll.Country(country)
    keys = [k for k, rec in D.framework_records().items()
            if rec.table == "plot_labor" and country in (rec.countries or ())]
    frames = [model.derivation_inputs(k) for k in keys]
    for other in frames[1:]:
        pd.testing.assert_frame_equal(other, frames[0])
    served = _served(country)
    return country, served, frames[0], _expected(country, frames[0])


#: (country, key) pairs that must serve rows; every other pair must serve none
#: and model none (G8: no EHCVM gate's No sits beside a count).
NONEMPTY = ({(c, k) for c in COUNTRIES for k in (MDS, WTD)}
            | {("Niger", GZ), ("Niger", GO), ("Mali", GO)})


@requires_s3
@pytest.mark.parametrize("key", [MDS, WTD, GZ, GO])
@private_section2a_check
def test_inputs_reproduce_every_keyed_row(country_frames, key):
    country, served, _inp, expected = country_frames
    got = _keyed(served, key)
    want = _keyed(expected, key)
    if (country, key) not in NONEMPTY:
        assert got.empty and want.empty, (country, key, len(got), len(want))
        return
    assert len(got), f"{country}: no served row carries {key}"
    missing = got.index.difference(want.index)
    assert missing.empty, f"{country}: {len(missing)} served {key} rows not reproduced"
    extra = want.index.difference(got.index)
    assert extra.empty, f"{country}: {len(extra)} {key} rows not served"
    a = got["PersonDays"].astype(float)
    b = want.loc[got.index, "PersonDays"].astype(float)
    bad = ~np.isclose(a.to_numpy(), b.to_numpy(), rtol=0, atol=1e-9)
    assert not bad.any(), f"{country}: {int(bad.sum())} {key} rows differ"


@requires_s3
@private_section2a_check
def test_every_modelled_row_is_served_with_the_inputs_key(country_frames):
    """The keys themselves, row by row: every served row with days in a
    modelled wave carries exactly the key the inputs give it (NA included)."""
    country, served, _inp, expected = country_frames
    with_days = _modelled(country, served)
    with_days = with_days[with_days["PersonDays"].notna()]
    assert with_days.index.is_unique
    missing = with_days.index.difference(expected.index)
    assert missing.empty, f"{country}: {len(missing)} served rows not modelled"
    extra = expected.index.difference(with_days.index)
    assert extra.empty, f"{country}: {len(extra)} modelled rows not served"
    got = with_days["Derivation"].astype(object).where(with_days["Derivation"].notna(), None)
    want = expected.loc[with_days.index, "Derivation"].astype(object)
    want = want.where(want.notna(), None)
    bad = got.to_numpy() != want.to_numpy()
    assert not bad.any(), f"{country}: {int(bad.sum())} rows differ in key"


@requires_s3
@private_section2a_check
def test_the_ehcvm_rows_all_carry_their_key(country_frames):
    country, served, _inp, _exp = country_frames
    ehcvm = served[served.index.get_level_values("t").isin(["2018-19", "2021-22"])]
    fam = ehcvm.xs("family", level="source")
    assert len(fam) and fam["PersonDays"].notna().all()
    assert (fam["Derivation"].astype("string") == MDS).all(), country
    hired = ehcvm.xs("hired", level="source")
    with_days = hired["PersonDays"].notna()
    assert with_days.any()
    assert (hired.loc[with_days, "Derivation"].astype("string") == WTD).all(), country
    assert hired.loc[~with_days, "Derivation"].isna().all(), country


#: Each gate a builder compares with 2, by wave and file (read as codes).
GATE_FILES = {
    "Mali": {t: (f"s16a_me_mli{t[:4]}.dta", ("s16aq32", "s16aq34", "s16aq36", "s16aq38",
                                              "s16aq40", "s16aq42"))
             for t in ("2018-19", "2021-22")},
    "Niger": {t: (f"s16a_me_ner{t[:4]}.dta", ("s16aq32", "s16aq34", "s16aq36", "s16aq38",
                                               "s16aq40", "s16aq42"))
              for t in ("2018-19", "2021-22")},
}
GATE_FILES["Mali"].update({
    ("2017-18", "pp"): ("eaci17_s11ep1.dta", ("s11eq04", "s11eq06", "s11eq08")),
    ("2017-18", "ph"): ("eaci17_s7ep2.dta", tuple(f"s7eq{q:02d}" for q in range(4, 15, 2))),
})


@requires_s3
@pytest.mark.parametrize("country", sorted(GATE_FILES))
@private_section2a_check
def test_gate_code_two_is_no(country):
    """The builders read the gates as codes and take 2 for No: pin the label."""
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    files = dict(GATE_FILES[country])
    if country == "Niger":
        niger = _module("Niger", "niger")
        for t, parts in niger._ECVMA_PLOT_LABOR.items():
            for fn, _plot, lines in parts:
                files[(t, fn)] = (fn, tuple(g for _s, g, _c, _w in lines if g))
    for t, (fn, gates) in files.items():
        wave = t[0] if isinstance(t, tuple) else t
        path = str(Path(countries_root()) / country / wave / "Data" / fn)
        codes = get_dataframe(path, convert_categoricals=False)[list(gates)]
        labels = get_dataframe(path)[list(gates)]
        answered_no = 0
        for gate in gates:
            pairs = pd.DataFrame({"code": pd.to_numeric(codes[gate], errors="coerce"),
                                  "label": labels[gate].astype("string")}).dropna()
            no = pairs.loc[pairs["code"].eq(2), "label"].str.strip().str.lower().unique()
            # a gate nobody answered No (Mali 7E.04 / 7E.10) has nothing to pin
            assert len(no) <= 1 and all("non" in x.split()[-1] for x in no), (country, t, gate, no)
            answered_no += len(no)
        assert answered_no, (country, t, "no gate of the file holds a code 2")

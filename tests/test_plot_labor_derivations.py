"""The plot_labor derivations: framework scope, the shared rule, the stamps.

GH #2142 ruling U3 (the member-day sum) and GH #2115 ruling A1 / U17 (c)
(the hire gate), maintainer 2026-12-19.  Data-free; the served-table checks
live in the country test files.
"""
import textwrap
from importlib import import_module

import numpy as np
import pandas as pd
import pytest

D = import_module("lsms_library.derivations")
L = import_module("lsms_library.labor_days")

NAN = np.nan

ENTRY = """rule: invented rule
function: invented.module:derive
inputs: invented.module:inputs
raw_variables: [native_a]
assumptions:
  - text: invented assumption
    basis: modelling-choice
"""


@pytest.fixture(autouse=True)
def clear_registry_caches():
    D.derivation_records.cache_clear(); D.framework_records.cache_clear()
    yield
    D.derivation_records.cache_clear(); D.framework_records.cache_clear()


def _framework(tmp_path, monkeypatch, entries):
    path = tmp_path / "framework.yml"
    path.write_text("".join(f"{key}:\n" + textwrap.indent(body, "  ")
                            for key, body in entries.items()), encoding="utf-8")
    monkeypatch.setattr(D, "framework_yml_path", lambda: path)
    monkeypatch.setattr(D, "derivations_yml_path", lambda _: tmp_path / "absent.yml")
    return path


# ---------------------------------------------------------------------------
# countries: scope
# ---------------------------------------------------------------------------

def test_a_scoped_entry_reaches_only_the_countries_it_names(tmp_path, monkeypatch):
    _framework(tmp_path, monkeypatch, {
        "::table::scoped": ENTRY + "countries: [Alpha]\n",
        "::table::empty": ENTRY + "countries: []\n",
        "::table::everyone": ENTRY,
    })
    assert set(D.records_for("Alpha", "table")) == {"::table::scoped", "::table::everyone"}
    assert set(D.records_for("Beta", "table")) == {"::table::everyone"}
    frame = pd.DataFrame({"x": [1]})
    assert set(D.summary_for_frame(frame, "Beta", "table")) == {"::table::everyone"}
    assert D.summary_for_frame(frame, "Alpha", "table")["::table::scoped"]["rows"] == 0
    # The corpus table lists every entry; a named country lists its own scope.
    table = D.derivations_table()
    assert table.loc["::table::scoped", "countries"] == "Alpha"
    assert table.loc["::table::empty", "countries"] == "none"
    assert pd.isna(table.loc["::table::everyone", "countries"])


def test_an_unscoped_entry_behaves_as_before(tmp_path, monkeypatch):
    _framework(tmp_path, monkeypatch, {"::table::everyone": ENTRY})
    rec = D.framework_records()["::table::everyone"]
    assert "countries" not in rec and rec.countries is None
    assert rec.applies_to("Anywhere")


def test_the_shipped_unscoped_entries_still_reach_every_country():
    for country in ("Malawi", "Tanzania", "Uganda"):
        keys = set(D.records_for(country))
        assert {"::interview_date::date-day-imputed",
                "::food_expenditures::purchase-gap-median"} <= keys


@pytest.mark.parametrize("value, match", [
    ("Alpha", "list of country names"),
    ("[Alpha, '']", "list of country names"),
    ("[Alpha, Alpha]", "twice"),
])
def test_a_malformed_scope_is_refused(tmp_path, monkeypatch, value, match):
    _framework(tmp_path, monkeypatch, {"::table::bad": ENTRY + f"countries: {value}\n"})
    with pytest.raises(ValueError, match=match):
        D.framework_records()


def test_a_country_file_may_not_scope(tmp_path):
    path = tmp_path / "derivations.yml"
    path.write_text("Alpha::table::one:\n" + textwrap.indent(ENTRY + "countries: [Alpha]\n", "  "))
    with pytest.raises(ValueError, match="framework-entry field"):
        D._load(path, "Alpha")


def test_call_inputs_passes_the_country(tmp_path, monkeypatch):
    calls = []

    def reader(country, wave=None):
        calls.append((country, wave))
        return pd.DataFrame({"country": [country], "wave": [wave]})

    monkeypatch.setattr(D, "resolve_callable", lambda spec: reader)
    _framework(tmp_path, monkeypatch, {"::table::scoped": ENTRY + "countries: [Alpha]\n"})
    rec = D.framework_records()["::table::scoped"]
    D.call_inputs(rec, country="Alpha")
    D.call_inputs(rec, wave="2019-20", country="Alpha")
    assert calls == [("Alpha", None), ("Alpha", "2019-20")]
    with pytest.raises(ValueError, match="pass country"):
        D.call_inputs(rec)
    with pytest.raises(KeyError, match="not stamped in Beta"):
        D.call_inputs(rec, country="Beta")


def test_the_three_plot_labor_entries_are_registered_and_resolve():
    fr = D.framework_records()
    keys = {L.MEMBER_DAY_SUM, L.GATE_ZERO, L.GATE_OVERRULED}
    assert keys <= set(fr)
    for key in keys:
        rec = fr[key]
        assert rec.table == "plot_labor" and rec.countries is not None
        assert rec.inputs == "lsms_library.labor_days:plot_labor_inputs"
        D.resolve_callable(rec.function); D.resolve_callable(rec.inputs)


# ---------------------------------------------------------------------------
# the shared rule (data-free)
# ---------------------------------------------------------------------------

def _hired():
    """One row per case of the hire gate.  Gate: 1 Yes, 2 No, NA unanswered."""
    rows = {
        "yes-days":          (1,   [2, 3, NAN]),
        "yes-blank":         (1,   [NAN, NAN, NAN]),
        "no-blank":          (2,   [NAN, NAN, NAN]),
        "no-positive":       (2,   [NAN, 4, NAN]),
        "no-zeros":          (2,   [0, 0, 0]),
        "no-zero-and-blank": (2,   [0, NAN, NAN]),
        "no-over-clamp":     (2,   [NAN, 900, NAN]),
        "unanswered-days":   (NAN, [5, NAN, NAN]),
        "unanswered-blank":  (NAN, [NAN, NAN, NAN]),
    }
    gate = pd.Series({k: v[0] for k, v in rows.items()}, dtype="Float64")
    raw = pd.DataFrame({k: v[1] for k, v in rows.items()}, index=["a", "b", "c"]).T
    clamped = raw.where((raw >= 0) & (raw <= 730))
    return gate, raw, clamped


def test_reported_days_win_and_the_gate_fills_only_blank_rows():
    gate, raw, clamped = _hired()
    days, gate_zero, overruled = L.gate_days(clamped, gate.eq(2), raw=raw)
    expected = {
        "yes-days": 5.0, "yes-blank": NAN, "no-blank": 0.0, "no-positive": 4.0,
        "no-zeros": 0.0, "no-zero-and-blank": 0.0,
        "no-over-clamp": NAN,          # the clamp drops a cell the No does not fill
        "unanswered-days": 5.0, "unanswered-blank": NAN,
    }
    pd.testing.assert_series_equal(days, pd.Series(expected), check_names=False)
    assert set(gate_zero[gate_zero].index) == {"no-blank"}
    assert set(overruled[overruled].index) == {"no-positive", "no-over-clamp"}


def test_the_keys_name_each_branch():
    gate, raw, clamped = _hired()
    days, gate_zero, overruled = L.gate_days(clamped, gate.eq(2), raw=raw)
    keys = L.derivation_keys(days.notna(), summed=True, gate_zero=gate_zero,
                             overruled=overruled)
    assert str(keys.dtype) == "string"
    expected = {
        "yes-days": L.MEMBER_DAY_SUM, "no-blank": L.GATE_ZERO,
        "no-positive": f"{L.GATE_OVERRULED}+{L.MEMBER_DAY_SUM}",
        "no-zeros": L.MEMBER_DAY_SUM, "no-zero-and-blank": L.MEMBER_DAY_SUM,
        "unanswered-days": L.MEMBER_DAY_SUM,
    }
    assert keys.dropna().to_dict() == expected
    # A served NA never carries a key: it would rescue the row from dropna(how='all').
    assert keys[days.isna()].isna().all()
    # The joined value is the canonical union, so _key_counts counts each part.
    assert D.union_keys([L.MEMBER_DAY_SUM, L.GATE_OVERRULED]) == expected["no-positive"]
    # A single-cell question is not a sum: only the gate keys remain.
    single = L.derivation_keys(days.notna(), summed=False, gate_zero=gate_zero,
                               overruled=overruled)
    assert single.dropna().to_dict() == {"no-blank": L.GATE_ZERO,
                                         "no-positive": L.GATE_OVERRULED}


def test_member_day_sum_leaves_an_all_blank_row_blank():
    cells = pd.DataFrame({"a": [1, NAN, NAN, "3"], "b": [2, 0, NAN, NAN]})
    out = L.member_day_sum(cells)
    assert out.tolist()[:2] == [3.0, 0.0] and pd.isna(out.iloc[2]) and out.iloc[3] == 3.0


def test_the_dispatcher_names_the_country_module(monkeypatch):
    seen = []
    monkeypatch.setattr(D, "resolve_callable",
                        lambda spec: (seen.append(spec), lambda wave: wave)[1])
    assert L.plot_labor_inputs("Tanzania", "2020-21") == "2020-21"
    assert seen == ["lsms_library.countries.Tanzania._.tanzania_nps_labor:plot_labor_inputs"]
    assert L.plot_labor_inputs("Uganda", "2019-20") == "2019-20"
    assert seen[-1] == "lsms_library.countries.Uganda._.uganda:plot_labor_inputs"


# ---------------------------------------------------------------------------
# the builders (synthetic rows through the real country helpers; no data)
# ---------------------------------------------------------------------------

def test_the_gate_keys_are_scoped_to_the_countries_that_stamp_them():
    fr = D.framework_records()
    # Niger and Mali EHCVM by ruling G8 (keys only): Niger's ECVMA stamps the
    # gate zero, the EHCVM builders and Mali's EAC-I the overruled No.
    # Nigeria and Ethiopia by GH #2142: a hired worker count of 0.
    expected = {L.GATE_ZERO: ["Ethiopia", "Niger", "Nigeria", "Tanzania", "Uganda"],
                L.GATE_OVERRULED: ["Mali", "Niger", "Tanzania", "Uganda"]}
    for key, countries in expected.items():
        assert list(fr[key].countries) == countries
        for country in countries:
            assert key in D.records_for(country)
        assert key not in D.records_for("Malawi")
        assert key not in D.records_for("Burkina_Faso")


def _tanzania_helper():
    from tests.test_gh905_tanzania_vectorised_sums import load_helper, source_case
    return load_helper(), source_case


# Tanzania hired cases (GH #2115, ruling A1 (c)): gate ag3a_73, one day cell
# ag3a_74_1a (clamped to 0..730) and its wage ag3a_74_1d.
_TZ_CASES = {
    # hh:            (gate, day,  wage)   -> (PersonDays, Wage, Derivation)
    "yes-days":      ((1,   3.0,  20.0),  (3.0, 20.0, L.MEMBER_DAY_SUM)),
    "no-positive":   ((2,   4.0,  100.0), (4.0, 100.0, f"{L.GATE_OVERRULED}+{L.MEMBER_DAY_SUM}")),
    "no-zero":       ((2,   0.0,  NAN),   (0.0, NAN, L.MEMBER_DAY_SUM)),
    "no-blank":      ((2,   NAN,  NAN),   (0.0, 0.0, L.GATE_ZERO)),
    "no-blank-wage": ((2,   NAN,  50.0),  (0.0, 50.0, L.GATE_ZERO)),
    "no-over-clamp": ((2,   900.0, NAN),  (NAN, NAN, None)),
}


@pytest.mark.parametrize("wave", ["2019-20", "2020-21"])
def test_tanzania_reported_hired_days_win_over_the_gate(wave):
    helper, source_case = _tanzania_helper()
    t, template, colmap = source_case("plot_labor", wave=wave)
    rows = []
    for hh, ((gate, day, wage), _) in _TZ_CASES.items():
        row = dict.fromkeys(template.columns, pd.NA)
        row.update({colmap["hhid"]: hh, colmap["plot"]: 1, "ag3a_73": gate,
                    "ag3a_74_1a": day, "ag3a_74_1d": wage})
        rows.append(row)
    raw = pd.DataFrame(rows, columns=template.columns)
    out = helper.plot_labor_for_wave(t, raw, colmap).xs("hired", level="source")
    for hh, (_, (days, wage, key)) in _TZ_CASES.items():
        got = out.xs(hh, level="i").iloc[0]
        for col, want in (("PersonDays", days), ("Wage", wage), ("Derivation", key)):
            if want is None or (isinstance(want, float) and np.isnan(want)):
                assert pd.isna(got[col]), (hh, col, got.tolist())
            else:
                assert got[col] == want, (hh, col, got.tolist())


def test_tanzania_a_duplicate_plot_unions_its_keys():
    helper, source_case = _tanzania_helper()
    t, template, colmap = source_case("plot_labor", wave="2020-21")
    rows = []
    for gate, day in ((2, NAN), (2, 4.0)):
        row = dict.fromkeys(template.columns, pd.NA)
        row.update({colmap["hhid"]: "dup", colmap["plot"]: 1, "ag3a_73": gate,
                    "ag3a_74_1a": day})
        rows.append(row)
    out = helper.plot_labor_for_wave(t, pd.DataFrame(rows, columns=template.columns), colmap)
    got = out.xs(("dup", "hired"), level=("i", "source")).iloc[0]
    assert got["PersonDays"] == 4.0
    assert got["Derivation"] == D.union_keys(
        [L.GATE_ZERO, f"{L.GATE_OVERRULED}+{L.MEMBER_DAY_SUM}"])


# Tanzania family task gates (GH #2115, ruling Q5, 2026-12-20): ag3a_72a
# prep / 72e weeding / 72i harvest over the slots ag3a_72c / g / k.  The
# gate is the three tasks all answered No; a missing answer is not No.
_TZ_FAMILY_CASES = {
    # hh:                 (gates,           slots c, g, k)      -> (PersonDays, Derivation) or None (no row)
    "all-no-blank":       ((2, 2, 2),       (NAN, NAN, NAN)),   # 0, gate zero
    "all-no-days":        ((2, 2, 2),       (5.0, NAN, NAN)),   # 5, overruled + sum
    "all-no-zero":        ((2, 2, 2),       (0.0, NAN, NAN)),   # a recorded 0: sum only
    "two-no-one-missing": ((2, 2, NAN),     (NAN, NAN, NAN)),   # not all No: no row
    "two-no-one-yes":     ((2, 2, 1),       (NAN, NAN, NAN)),   # not all No: no row
    "yes-days":           ((1, 2, 2),       (3.0, NAN, NAN)),   # 3, sum
    "unanswered":         ((NAN, NAN, NAN), (NAN, NAN, NAN)),   # no row
}
_TZ_FAMILY_WANT = {
    "all-no-blank": (0.0, L.GATE_ZERO),
    "all-no-days": (5.0, f"{L.GATE_OVERRULED}+{L.MEMBER_DAY_SUM}"),
    "all-no-zero": (0.0, L.MEMBER_DAY_SUM),
    "yes-days": (3.0, L.MEMBER_DAY_SUM),
}


def _tanzania_family_frame(drop=()):
    helper, source_case = _tanzania_helper()
    t, template, colmap = source_case("plot_labor", wave="2020-21")
    gates = ["ag3a_72a", "ag3a_72e", "ag3a_72i"]
    slots = ["ag3a_72c_1", "ag3a_72g_1", "ag3a_72k_1"]
    columns = list(template.columns) + [c for c in gates + slots if c not in template.columns]
    rows = []
    for hh, (gate_values, slot_values) in _TZ_FAMILY_CASES.items():
        row = dict.fromkeys(columns, pd.NA)
        row.update({colmap["hhid"]: hh, colmap["plot"]: 1, "ag3a_73": 1})
        row.update(zip(gates, gate_values))
        row.update(zip(slots, slot_values))
        rows.append(row)
    raw = pd.DataFrame(rows, columns=columns).drop(columns=list(drop))
    return helper, t, raw, colmap


def test_tanzania_three_family_task_gates_all_no_imply_a_family_zero():
    helper, t, raw, colmap = _tanzania_family_frame()
    fam = helper.plot_labor_for_wave(t, raw, colmap).xs("family", level="source")
    got = {i: (r.PersonDays, r.Derivation)
           for (_, i, _), r in fam.iterrows()}
    assert got == _TZ_FAMILY_WANT
    assert fam["Wage"].isna().all()


@pytest.mark.parametrize("drop", [["ag3a_72i"], ["ag3a_72a", "ag3a_72e", "ag3a_72i"]],
                         ids=["one-gate-dropped", "all-gates-dropped"])
def test_tanzania_family_day_slots_without_all_three_gates_are_refused(drop):
    """Review of PR 2200, F1: a frame with family day slots and none of the
    three gates used to apply no gate, and ruling Q5's gate zeros (80 in
    2020-21) vanished without a word.  Any missing gate is now refused."""
    helper, t, raw, colmap = _tanzania_family_frame(drop=drop)
    with pytest.raises(KeyError, match="without the family task gates"):
        helper.plot_labor_for_wave(t, raw, colmap)


def test_tanzania_renamed_family_gates_are_refused():
    helper, t, raw, colmap = _tanzania_family_frame()
    raw = raw.rename(columns={g: g.upper() for g in ("ag3a_72a", "ag3a_72e", "ag3a_72i")})
    with pytest.raises(KeyError, match="without the family task gates"):
        helper.plot_labor_for_wave(t, raw, colmap)


@pytest.mark.parametrize("gate", ["ag3a_72a", "ag3a_72e", "ag3a_72i", "ag3a_73"])
def test_tanzania_value_labelled_gates_are_refused(gate):
    """A gate read with its value labels ('yes' / 'no') would coerce to NA,
    read as unanswered, and drop the rows it decides.  Refused, for the three
    family gates and the hire gate alike; blank answers are still fine."""
    helper, t, raw, colmap = _tanzania_family_frame()
    raw[gate] = raw[gate].map({1: "YES", 2: "NO", 1.0: "YES", 2.0: "NO"}).astype(object)
    assert raw[gate].notna().any()
    with pytest.raises(ValueError, match=f"answer\\(s\\) to {gate} are not codes"):
        helper.plot_labor_for_wave(t, raw, colmap)


def test_tanzania_unanswered_family_gates_apply_no_gate():
    """All three gates present and blank on every plot: no gate zero, and
    the plots with recorded days keep their sums."""
    helper, t, raw, colmap = _tanzania_family_frame()
    for gate in ("ag3a_72a", "ag3a_72e", "ag3a_72i"):
        raw[gate] = float("nan")
    fam = helper.plot_labor_for_wave(t, raw, colmap).xs("family", level="source")
    assert sorted(fam.index.get_level_values("i")) == ["all-no-days", "all-no-zero", "yes-days"]
    assert (fam["Derivation"] == L.MEMBER_DAY_SUM).all()


def _uganda():
    from lsms_library.paths import countries_root
    import importlib.util
    spec = importlib.util.spec_from_file_location(
        "_uganda_plot_labor_keys", countries_root() / "Uganda/_/uganda.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_uganda_reported_days_win_over_the_hire_and_the_family_gate():
    """Rule (c) on both 2009-10 gates: the hire question (2 = No, ruling A1,
    2026-12-19) and the family worker count q38 (0 = nobody, ruling Q1 (b),
    2026-12-20).  The family question has one day cell, so its keys are the
    gate's alone."""
    u = _uganda()
    nan = NAN
    cols = ["HHID", "a3aq1", "a3aq3", "a3aq38", "a3aq39", "a3aq41",
            "a3aq42a", "a3aq42b", "a3aq42c", "a3aq43"]
    rows = [
        # family "No" (worker count 0) beside 9 days, hire "No" beside 2 + 3
        # days: both served as reported and keyed overruled.
        ("1013000301", 1.0, 1.0, 0.0, 9.0, 2.0, 2.0, 3.0, nan, 400.0),
        # hire "No" over blank cells: the gate's zero, the wage as reported;
        # a family count of 1 with 4 days: reported, no key.
        ("1013000301", 1.0, 2.0, 1.0, 4.0, 2.0, nan, nan, nan, 300.0),
        # hire "No" with a recorded zero: a reported 0, not the gate's
        ("1013000301", 1.0, 3.0, nan, nan, 2.0, 0.0, nan, nan, nan),
        # family "No" over a blank day cell: the gate's zero
        ("1013000301", 1.0, 4.0, 0.0, nan, nan, nan, nan, nan, nan),
        # family "No" with a recorded zero: a reported 0, no key
        ("1013000301", 1.0, 5.0, 0.0, 0.0, nan, nan, nan, nan, nan),
        # family count missing with days: served as reported (GH #1250)
        ("1013000301", 1.0, 6.0, nan, 3.0, nan, nan, nan, nan, nan),
    ]
    df = u.plot_labor_for_wave("2009-10", pd.DataFrame(rows, columns=cols), None,
                               u.LABOR_COLMAPS["2009-10"]).droplevel("labor_obs")
    hh = "1013000301"

    def row(plot, source):
        return df.loc[("2009-10", hh, f"{hh}-1-{plot}", source, "A")]

    assert row(1, "family").tolist()[::2] == [9.0, L.GATE_OVERRULED]
    assert row(1, "hired").tolist() == [5.0, 400.0, f"{L.GATE_OVERRULED}+{L.MEMBER_DAY_SUM}"]
    assert row(2, "hired").tolist() == [0.0, 300.0, L.GATE_ZERO]
    assert row(2, "family")["PersonDays"] == 4.0 and pd.isna(row(2, "family")["Derivation"])
    # A recorded zero over three cells: a member-day sum, not the gate's zero.
    assert row(3, "hired").tolist()[::2] == [0.0, L.MEMBER_DAY_SUM]
    assert row(4, "family").tolist()[::2] == [0.0, L.GATE_ZERO]
    assert row(5, "family")["PersonDays"] == 0.0 and pd.isna(row(5, "family")["Derivation"])
    assert row(6, "family")["PersonDays"] == 3.0 and pd.isna(row(6, "family")["Derivation"])
    assert df.xs("family", level="source")["Wage"].isna().all()


def test_uganda_2010_family_gate_is_the_worker_count():
    """2010-11 names the plot prcid / pltid; the family gate is q38 == 0."""
    u = _uganda()
    nan = NAN
    df = pd.DataFrame({
        "HHID": ["h"] * 3, "prcid": [1, 1, 1], "pltid": [1, 2, 3],
        "a3aq38": [0.0, 0.0, 2.0], "a3aq39": [nan, 7.0, nan],
        "a3aq41": [nan] * 3, "a3aq42a": [nan] * 3, "a3aq42b": [nan] * 3,
        "a3aq42c": [nan] * 3, "a3aq43": [nan] * 3,
    })
    out = u.plot_labor_for_wave("2010-11", df, None, u.LABOR_COLMAPS["2010-11"]) \
        .droplevel("labor_obs").xs("family", level="source").reset_index()
    got = {r.plot_id: (r.PersonDays, r.Derivation) for r in out.itertuples()}
    assert got == {"h-1-1": (0.0, L.GATE_ZERO), "h-1-2": (7.0, L.GATE_OVERRULED)}


def test_uganda_the_reducer_keys_the_served_maximum():
    u = _uganda()
    nan = NAN
    cols = ["HHID", "a3aq1", "a3aq3", "a3aq38", "a3aq39", "a3aq41",
            "a3aq42a", "a3aq42b", "a3aq42c", "a3aq43"]
    # Two source rows on one plot-visit: the max (6, reported) is served, so
    # the gate zero of the other row must not ride along.
    rows = [("1013000401", 1.0, 1.0, nan, nan, 2.0, nan, nan, nan, nan),
            ("1013000401", 1.0, 1.0, nan, nan, 1.0, 6.0, nan, nan, nan),
            ("1013000402", 1.0, 1.0, nan, nan, 2.0, nan, nan, nan, nan),
            ("1013000402", 1.0, 1.0, nan, nan, 2.0, 0.0, nan, nan, nan)]
    df = u.plot_labor_for_wave("2009-10", pd.DataFrame(rows, columns=cols), None,
                               u.LABOR_COLMAPS["2009-10"]).droplevel("labor_obs")
    a = df.loc[("2009-10", "1013000401", "1013000401-1-1", "hired", "A")]
    assert a["PersonDays"] == 6.0 and a["Derivation"] == L.MEMBER_DAY_SUM
    # A tie at 0 between the gate's zero and a recorded zero: the union of
    # the tied rows' keys.
    b = df.loc[("2009-10", "1013000402", "1013000402-1-1", "hired", "A")]
    assert b["PersonDays"] == 0.0
    assert b["Derivation"] == D.union_keys([L.GATE_ZERO, L.MEMBER_DAY_SUM])


# ---------------------------------------------------------------------------
# U3 (GH #2142): which rows are a member-day sum
# ---------------------------------------------------------------------------

def test_uganda_a_single_cell_question_is_not_a_sum():
    """2011-12: family q32 is one cell (not keyed); exchange labour q47-49 and
    hired man / woman / child are three (keyed wherever a count is served)."""
    u = _uganda()
    nan = NAN
    df = pd.DataFrame({
        "HHID": ["h"] * 3, "parcelID": [1, 1, 1], "plotID": [1, 2, 3],
        "a3aq32": [6.0, nan, 0.0],
        "a3aq34": [1, 2, 1], "a3aq35a": [2.0, nan, nan], "a3aq35b": [nan] * 3,
        "a3aq35c": [nan] * 3, "a3aq36": [50.0, nan, nan],
        "A3AQ47": [1.0, nan, nan], "A3AQ48": [nan, 0.0, nan], "A3AQ49": [nan] * 3,
    })
    out = u.plot_labor_for_wave("2011-12", df, None, u.LABOR_COLMAPS["2011-12"]) \
        .droplevel("labor_obs").reset_index()
    got = {(r.plot_id, r.source): (r.PersonDays, r.Derivation) for r in out.itertuples()}
    mds = L.MEMBER_DAY_SUM
    assert got[("h-1-1", "family")][0] == 6.0 and pd.isna(got[("h-1-1", "family")][1])
    assert got[("h-1-3", "family")][0] == 0.0 and pd.isna(got[("h-1-3", "family")][1])
    assert got[("h-1-1", "hired")] == (2.0, mds)
    assert got[("h-1-2", "hired")] == (0.0, L.GATE_ZERO)
    assert got[("h-1-1", "other")] == (1.0, mds)
    assert got[("h-1-2", "other")] == (0.0, mds)    # a recorded zero, summed


def test_uganda_2019_roster_sums_are_keyed_and_an_unknown_total_is_not():
    from tests.test_gh2142_uganda_2019_family_roster import _build, _roster
    out = _build({"A": _roster("s3aq", "fam_labour__id")})
    fam = out.xs("family", level="source").reset_index().set_index("plot_id")
    served = fam["PersonDays"].notna()
    # All members said No (ruling Q2 (b), 2026-12-20): the sum of their
    # gate-implied zeros is 0 and carries both keys.
    assert fam.loc["h1-1-2", "PersonDays"] == 0.0
    assert fam.loc["h1-1-2", "Derivation"] == D.union_keys([L.GATE_ZERO, L.MEMBER_DAY_SUM])
    assert fam.loc["h1-1-2", "Derivation"] == f"{L.GATE_ZERO}+{L.MEMBER_DAY_SUM}"
    others = fam.index[served & (fam.index != "h1-1-2")]
    assert (fam.loc[others, "Derivation"] == L.MEMBER_DAY_SUM).all()
    # A "Yes, worked" with no day count anywhere on the plot: NA, never keyed.
    assert fam.loc[~served, "Derivation"].isna().all()
    assert sorted(fam.index[~served]) == ["h1-1-6", "h1-1-8"]


def test_uganda_2019_roster_gate_follows_rule_c_per_member():
    """Rulings Q2 (b) and Q6 (2026-12-20): the gate key marks a served plot
    whose 0 is made of gate zeros alone: every member said No over a blank
    day cell (Q2), or the No members sit beside members with neither an
    answer nor days (Q6).  A member's No beside positive days is served at
    them (rule (c); none in the held release); a No beside a recorded 0 is a
    reported 0."""
    from tests.test_gh2142_uganda_2019_family_roster import _build, _roster
    nan = NAN
    members = {
        1: [(2, nan), (2, nan), (2, nan)],        # all No: gate zero + sum
        2: [(2, 6.0), (2, nan)],                  # a No beside 6 days: 6, overruled
        3: [(2, nan), (nan, nan)],                # No + unanswered: gate zero + sum (Q6)
        4: [(2, 0.0), (2, nan)],                  # a No beside a recorded 0: 0, sum only
        5: [(2, 3.0), (1, nan)],                  # a No's days are days: 3, not unknown
        6: [(2, nan), (nan, 0.0)],                # No + an unanswered recorded 0: sum only
    }
    out = _build({"A": _roster("s3aq", "fam_labour__id", members)})
    fam = out.xs("family", level="source").reset_index().set_index("plot_id")
    got = {p: (r.PersonDays, r.Derivation) for p, r in fam.iterrows()}
    mds = L.MEMBER_DAY_SUM
    assert got == {"h1-1-1": (0.0, f"{L.GATE_ZERO}+{mds}"),
                   "h1-1-2": (6.0, f"{L.GATE_OVERRULED}+{mds}"),
                   "h1-1-3": (0.0, f"{L.GATE_ZERO}+{mds}"),
                   "h1-1-4": (0.0, mds),
                   "h1-1-5": (3.0, f"{L.GATE_OVERRULED}+{mds}"),
                   "h1-1-6": (0.0, mds)}

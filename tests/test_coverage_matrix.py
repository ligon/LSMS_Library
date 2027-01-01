"""Tests for the country × feature × wave coverage/readiness matrix.

Two layers:

- **Unit** — drive ``coverage.grade_feature`` with fake Country/Wave/env objects
  so every tier in the ladder is exercised deterministically, no builds.
- **Integration** — the cheap, auth-free coverage layer
  (``build_matrix(readiness=False)``) and the ``ll.coverage()`` reader / snapshot
  round-trip.

The unit layer uses the *real* ``Check`` / ``SanityReport`` dataclasses so the
builds↔sane boundary (``SanityReport.ok``) is the genuine one.
"""
from __future__ import annotations

import os
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import coverage_matrix as cov
from lsms_library.diagnostics import Check, SanityReport


# ---------------------------------------------------------------------------
# Fakes for the unit layer
# ---------------------------------------------------------------------------
class _FakeWave:
    def __init__(self, tables):
        self.data_scheme = list(tables)


class _FakeCountry:
    """``co[wave]`` -> a fake Wave with a chosen ``data_scheme``."""
    def __init__(self, wave_tables):
        self._wt = wave_tables

    def __getitem__(self, w):
        return _FakeWave(self._wt.get(w, []))


def _env(load_result, report=None, derived=None):
    """Build the env dict ``grade_feature`` consumes.

    ``load_result`` is the DataFrame returned by ``load_feature``; pass an
    ``Exception`` instance to simulate a build failure.
    """
    def load_feature(_co, _feature):
        if isinstance(load_result, Exception):
            raise load_result
        return load_result

    def is_sane(_df, _c, _f, **_kw):
        # **_kw absorbs ``extra_optional=`` (the populated-column set the
        # wave-slice grader passes; see coverage_matrix.grade_feature).
        return report

    return {
        "DERIVED_SOURCE": derived or {},
        "load_feature": load_feature,
        "is_this_feature_sane": is_sane,
    }


def _df_with_t(waves_rows):
    """A frame indexed by (t, i) with the given {wave: nrows}."""
    tuples = []
    for w, n in waves_rows.items():
        tuples += [(w, f"hh{j}") for j in range(n)]
    idx = pd.MultiIndex.from_tuples(tuples, names=["t", "i"])
    return pd.DataFrame({"x": range(len(tuples))}, index=idx)


def _ok_report():
    return SanityReport("C", "foo", [Check("not_empty", "pass")])


def _fail_report():
    return SanityReport("C", "foo",
                        [Check("not_empty", "pass"), Check("dup_index", "fail")])


def _tiers(cells):
    return {(c["feature"], c["wave"]): c["tier"] for c in cells}


# ---------------------------------------------------------------------------
# Unit: the tier ladder
# ---------------------------------------------------------------------------
def test_coverage_only_declared_vs_absent():
    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co, _env(None),
                              readiness=False)
    t = _tiers(cells)
    assert t[("foo", "w1")] == "declared"
    assert t[("foo", "w2")] == "absent"


def test_readiness_sane_dropped_absent():
    # w1 declared+built(sane); w2 declared but missing from t-index -> dropped;
    # w3 not declared -> absent.
    co = _FakeCountry({"w1": ["foo"], "w2": ["foo"], "w3": []})
    df = _df_with_t({"w1": 3})
    cells = cov.grade_feature("C", "foo", ["w1", "w2", "w3"], co,
                              _env(df, _ok_report()), readiness=True)
    t = _tiers(cells)
    assert t[("foo", "w1")] == "sane"
    assert t[("foo", "w2")] == "dropped"
    assert t[("foo", "w3")] == "absent"


def test_readiness_builds_when_sanity_fails():
    co = _FakeCountry({"w1": ["foo"]})
    df = _df_with_t({"w1": 2})
    cells = cov.grade_feature("C", "foo", ["w1"], co,
                              _env(df, _fail_report()), readiness=True)
    assert _tiers(cells)[("foo", "w1")] == "builds"


def test_readiness_dropped_on_zero_row_slice():
    # wave present in t-index but with 0 rows is a drop, not a sane cell.
    co = _FakeCountry({"w1": ["foo"], "w2": ["foo"]})
    df = _df_with_t({"w1": 2, "w2": 0})  # w2 contributes no tuples
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(df, _ok_report()), readiness=True)
    assert _tiers(cells)[("foo", "w2")] == "dropped"


def test_readiness_broken_when_build_raises():
    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(RuntimeError("boom"), _ok_report()),
                              readiness=True)
    t = _tiers(cells)
    assert t[("foo", "w1")] == "broken"   # declared -> broken
    assert t[("foo", "w2")] == "absent"   # not declared -> absent (not broken)


def test_readiness_broken_when_empty_frame():
    co = _FakeCountry({"w1": ["foo"]})
    empty = _df_with_t({})  # 0 rows
    cells = cov.grade_feature("C", "foo", ["w1"], co,
                              _env(empty, _ok_report()), readiness=True)
    assert _tiers(cells)[("foo", "w1")] == "broken"


def test_blessed_promotes_sane():
    co = _FakeCountry({"w1": ["foo"]})
    df = _df_with_t({"w1": 2})
    blessed = {("C", "foo", "w1")}
    cells = cov.grade_feature("C", "foo", ["w1"], co,
                              _env(df, _ok_report()), readiness=True,
                              blessed=blessed)
    assert _tiers(cells)[("foo", "w1")] == "blessed"


def test_no_t_axis_grades_country_level_na_per_wave():
    co = _FakeCountry({"w1": ["foo"], "w2": ["foo"]})
    # frame without a 't' index level
    df = pd.DataFrame({"x": [1, 2]},
                      index=pd.Index(["a", "b"], name="i"))
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(df, _ok_report()), readiness=True)
    t = _tiers(cells)
    assert t[("foo", "w1")] == "n/a"
    assert t[("foo", "w2")] == "n/a"
    # plus a wave=None country-level summary row carrying the real grade
    summary = [c for c in cells if c["wave"] == ""]
    assert len(summary) == 1 and summary[0]["tier"] == "sane"


def test_derived_lift_makes_derived_feature_covered():
    # 'food_expenditures' is covered at a wave iff its source 'food_acquired' is.
    co = _FakeCountry({"w1": ["food_acquired"], "w2": ["household_roster"]})
    derived = {"food_expenditures": "food_acquired"}
    cells = cov.grade_feature("C", "food_expenditures", ["w1", "w2"], co,
                              _env(None, derived=derived), readiness=False)
    t = _tiers(cells)
    assert t[("food_expenditures", "w1")] == "declared"
    assert t[("food_expenditures", "w2")] == "absent"


def test_tier_from_report_boundary():
    assert cov.tier_from_report(_ok_report()) == "sane"
    assert cov.tier_from_report(_fail_report()) == "builds"


# ---------------------------------------------------------------------------
# Unit: blessing + snapshot round-trip
# ---------------------------------------------------------------------------
def test_load_blessed_roundtrip(tmp_path):
    p = tmp_path / "blessed.csv"
    p.write_text("country,feature,wave\nUganda,food_prices,2013-14\nMali,assets,\n")
    b = cov.load_blessed(p)
    assert ("Uganda", "food_prices", "2013-14") in b
    assert ("Mali", "assets", "") in b


def test_load_blessed_missing_file_is_empty(tmp_path):
    assert cov.load_blessed(tmp_path / "nope.csv") == set()


def test_save_and_read_snapshot(tmp_path):
    df = pd.DataFrame(
        [{"country": "C", "feature": "foo", "wave": "w1", "tier": "sane",
          "coverage": "declared", "n_rows": 5, "detail": "ok"}],
        columns=cov.COLUMNS,
    )
    df["tier"] = pd.Categorical(df["tier"], categories=cov.TIER_ORDER, ordered=True)
    snap = tmp_path / "latest.csv"
    cov.save_snapshot(df, snap)
    back = ll.coverage(snapshot=snap)
    assert list(back.columns) == cov.COLUMNS
    assert back.iloc[0]["tier"] == "sane"
    assert str(back.iloc[0]["wave"]) == "w1"


def test_coverage_reader_missing_snapshot_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        ll.coverage(snapshot=tmp_path / "absent.csv")


def test_coverage_reader_rejects_unknown_refresh():
    # A typo'd refresh mode must raise, not silently read a stale snapshot.
    with pytest.raises(ValueError):
        ll.coverage(refresh="readyness")


def test_guide_compares_csv_counts_with_live_readiness(tmp_path, monkeypatch):
    """Run the #2040 example against a mixed CSV and in-memory counts (#2094)."""
    guide = Path(__file__).resolve().parents[1] / "docs/guide/coverage.md"
    section = guide.read_text(encoding="utf-8").split("### Checking counts after a coverage change")[1]
    example = compile(section.split("```python\n")[1].split("```")[0], str(guide), "exec")

    def matrix(counts):
        rows = [
            cov._cell("Tanzania", "food_prices", wave, "absent", "absent")
            if n is None else
            cov._cell("Tanzania", "food_prices", wave, "sane", "declared", n_rows=n)
            for wave, n in counts.items()
        ]
        frame = pd.DataFrame(rows, columns=cov.COLUMNS)
        frame["tier"] = pd.Categorical(frame.tier, categories=cov.TIER_ORDER, ordered=True)
        return frame

    snapshot = tmp_path / "latest.csv"
    monkeypatch.setenv("LSMS_COVERAGE_SNAPSHOT", str(snapshot))
    fixed = {"count": 17, "absent": None, "tier": 5, "detail": 6}
    published = matrix({**fixed, "gain": None, "loss": 0, "change": 2**53, "removed": 1})
    cov.save_snapshot(published, snapshot, merge=False)
    built = matrix({**fixed, "gain": 0, "loss": None, "change": 2**53 + 1, "added": 1})
    built.loc[built.wave.eq("tier"), "tier"] = "builds"
    built.loc[built.wave.eq("detail"), "detail"] = "new warning"

    def refresh(countries, features, *, readiness):
        assert readiness and "Tanzania" in countries and "food_prices" in features
        return built

    monkeypatch.setattr(cov, "build_matrix", refresh)
    namespace = {}
    exec(example, namespace)
    old, new = namespace["old"], namespace["new"]
    changes = old.compare(new).droplevel(["country", "feature"])
    assert set(changes.index) == {"gain", "loss", "change", "added", "removed", "tier", "detail"}
    assert changes.at["gain", ("n_rows", "other")] == 0
    assert changes.at["loss", ("n_rows", "self")] == 0
    assert changes.at["change", ("n_rows", "other")] == 2**53 + 1

    cov.save_snapshot(matrix({"count": "invalid", "absent": None}), snapshot, merge=False)
    with pytest.raises(ValueError):
        exec(example, {})


# ---------------------------------------------------------------------------
# Integration: the auth-free coverage layer over real config
# ---------------------------------------------------------------------------
def test_coverage_layer_is_auth_free_and_nonempty(monkeypatch):
    """The coverage layer must work with no data access (config only)."""
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    df = ll.coverage(refresh="coverage", countries=["Uganda"])
    assert len(df) > 0
    assert set(df.columns) == set(cov.COLUMNS)
    tiers = set(df["tier"].astype(str))
    # coverage-only run yields only declared / absent / undeclared / n/a.
    # `undeclared` (GH #724) belongs in the CHEAP layer by construction: it is
    # a pure config fact -- the country does not declare a feature the corpus
    # vocabulary grades everyone on -- so it needs no build and no auth.
    assert tiers <= {"declared", "absent", "undeclared", "n/a"}
    assert "declared" in tiers
    # every cell is a real (Uganda) wave
    uga_waves = set(ll.Country("Uganda").waves)
    wave_cells = df[df["wave"] != ""]
    assert set(wave_cells["wave"]).issubset(uga_waves)

    # GH #724 asserted positively, not merely tolerated above: Uganda declares
    # 17 of the 22 vocabulary features, so the auth-free layer must SEE the
    # other five rather than omit them.  Before #724 they produced no row at
    # all and Uganda's denominator quietly excluded them.
    und = df[df["tier"].astype(str) == "undeclared"]
    assert not und.empty, "coverage layer emitted no `undeclared` rows"
    assert (und["wave"] == "").all(), (
        "`undeclared` is a country-level fact -- no per-wave information "
        "exists, because nobody has looked")
    vocab = set(cov.feature_vocabulary())
    declared = set(ll.Country("Uganda", preload_panel_ids=False).data_scheme)
    assert set(und["feature"]) == vocab - declared


def test_build_matrix_covers_declared_features(monkeypatch):
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    df = cov.build_matrix(["Uganda"], readiness=False)
    feats = set(df["feature"])
    # household_roster is declared for Uganda; food_expenditures is derived-surfaced
    assert "household_roster" in feats
    assert "food_expenditures" in feats


# ---------------------------------------------------------------------------
# Wave-slice grading must not apply the COUNTRY-level all-null-column check
# to a single wave (the 2026-07-12 regrade; 128 of 138 `builds` cells).
# ---------------------------------------------------------------------------
def test_wave_slice_exempts_columns_populated_elsewhere_in_the_country():
    """A column not fielded in ONE wave must not fail that wave.

    ``_check_no_all_null_columns`` is a country-level check.  Grading a wave by
    slicing the country frame on ``t`` made any question that a given wave did
    not ask look like a defect, because it is legitimately all-null *within
    that slice*.  ``grade_feature`` must exempt columns that are populated
    somewhere in the parent frame.
    """
    from lsms_library.diagnostics import is_this_feature_sane

    # Wave A fields `Latitude`; wave B does not.  Country-wide it IS populated.
    idx = pd.MultiIndex.from_tuples(
        [("A", "hh1"), ("A", "hh2"), ("B", "hh3"), ("B", "hh4")],
        names=["t", "i"],
    )
    df = pd.DataFrame({"Latitude": [1.5, 2.5, None, None]}, index=idx)

    sl_b = df[df.index.get_level_values("t") == "B"]        # the all-null slice
    populated = {c for c in df.columns if df[c].notna().any()}
    assert populated == {"Latitude"}

    # Without the exemption the slice fails; with it, it passes.
    naive = is_this_feature_sane(sl_b, "Uganda", "household_roster")
    fixed = is_this_feature_sane(sl_b, "Uganda", "household_roster",
                                 extra_optional=populated)
    naive_null = [c for c in naive.checks if c.name == "no_all_null_columns"]
    fixed_null = [c for c in fixed.checks if c.name == "no_all_null_columns"]
    assert naive_null and naive_null[0].status == "fail"   # the old, wrong grade
    assert fixed_null and fixed_null[0].status == "pass"   # the corrected grade


def test_column_all_null_country_wide_still_fails():
    """We relaxed the SLICE, not the country.  A truly dead column still fails."""
    from lsms_library.diagnostics import is_this_feature_sane

    idx = pd.MultiIndex.from_tuples(
        [("A", "hh1"), ("A", "hh2"), ("B", "hh3")], names=["t", "i"]
    )
    df = pd.DataFrame({"Latitude": [None, None, None]}, index=idx)   # never populated
    populated = {c for c in df.columns if df[c].notna().any()}
    assert populated == set()                                # nothing to exempt

    rep = is_this_feature_sane(df, "Uganda", "household_roster",
                               extra_optional=populated)
    null_check = [c for c in rep.checks if c.name == "no_all_null_columns"]
    assert null_check and null_check[0].status == "fail"


def test_extra_optional_default_preserves_historical_behaviour():
    """Omitting ``extra_optional`` must grade exactly as before (back-compat)."""
    from lsms_library.diagnostics import is_this_feature_sane

    idx = pd.MultiIndex.from_tuples([("A", "hh1"), ("A", "hh2")], names=["t", "i"])
    df = pd.DataFrame({"Latitude": [None, None]}, index=idx)

    a = is_this_feature_sane(df, "Uganda", "household_roster")
    b = is_this_feature_sane(df, "Uganda", "household_roster", extra_optional=None)
    pick = lambda r: [(c.name, c.status) for c in r.checks]
    assert pick(a) == pick(b)


# ---------------------------------------------------------------------------
# Absent-cell verdicts (GH #593) -- the four-way split of the `absent` tier.
# ---------------------------------------------------------------------------
def _verdicts_file(tmp_path, rows):
    p = tmp_path / "absent_verdicts.csv"
    hdr = "country,feature,wave,verdict,checks_run,evidence,adjudicated_by,date\n"
    p.write_text(hdr + "".join(rows))
    return p


def test_not_asked_closes_the_cell(tmp_path):
    p = _verdicts_file(tmp_path, [
        "C,foo,w2,not-asked,C1;C2;C4,no module in questionnaire s3,sue,2026-07-12\n"])
    v = cov.load_verdicts(p)
    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(_df_with_t({"w1": 3}), _ok_report()),
                              readiness=True, verdicts=v)
    assert _tiers(cells)[("foo", "w2")] == "not-asked"


def test_asked_not_distributed_is_its_own_tier(tmp_path):
    """The state the pilot found: instrument asked, extract does not carry it.

    Neither `todo` (nothing to configure) nor `not-asked` (it WAS asked) --
    it is an ACQUISITION problem and routes to a different queue.
    """
    p = _verdicts_file(tmp_path, [
        "C,foo,w2,asked-not-distributed,C1;C2;C4,"
        "questionnaire MODULE 2 lists it; vars absent from shipped dta,sue,2026-07-12\n"])
    v = cov.load_verdicts(p)
    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(_df_with_t({"w1": 3}), _ok_report()),
                              readiness=True, verdicts=v)
    assert _tiers(cells)[("foo", "w2")] == "asked-not-distributed"


@pytest.mark.parametrize("verdict", ["todo", "unsure"])
def test_todo_and_unsure_stay_in_the_queue(tmp_path, verdict):
    """`todo` and `unsure` are OPEN work -- they must NOT close the cell."""
    p = _verdicts_file(tmp_path, [
        f"C,foo,w2,{verdict},C1,found s08q01 in EACIACT_p1.dta,sue,2026-07-12\n"])
    v = cov.load_verdicts(p)
    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(_df_with_t({"w1": 3}), _ok_report()),
                              readiness=True, verdicts=v)
    cell = [c for c in cells if c["wave"] == "w2"][0]
    assert cell["tier"] == "absent"              # still in the queue
    assert verdict in cell["detail"]             # but the evidence is carried


def test_closing_verdict_without_evidence_is_REFUSED(tmp_path):
    """The load-bearing rule.

    A closing verdict is a permanent, unsupervised write.  An unevidenced
    negative is unfalsifiable and therefore permanent whether or not it is
    true -- exactly the failure already sitting in Albania's data_scheme.yml
    ("earlier waves have no shocks module"; Albania 2005 in fact carries
    m6e_q00 = 'Type of Shock Code').  So we refuse it.
    """
    p = _verdicts_file(tmp_path, ["C,foo,w2,not-asked,C1,,sue,2026-07-12\n"])
    with pytest.warns(UserWarning, match="unevidenced negative|REQUIRES"):
        v = cov.load_verdicts(p)
    assert v == {}                               # the row is dropped, not honoured

    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(_df_with_t({"w1": 3}), _ok_report()),
                              readiness=True, verdicts=v)
    assert _tiers(cells)[("foo", "w2")] == "absent"   # stays red. good.


def test_todo_without_evidence_is_allowed(tmp_path):
    """Only CLOSING verdicts need evidence; `todo` keeps the cell open anyway."""
    p = _verdicts_file(tmp_path, ["C,foo,w2,todo,C1,,sue,2026-07-12\n"])
    v = cov.load_verdicts(p)
    assert ("C", "foo", "w2") in v


def test_unknown_verdict_is_refused(tmp_path):
    p = _verdicts_file(tmp_path, ["C,foo,w2,definitely-not,C1,x,sue,2026-07-12\n"])
    with pytest.warns(UserWarning, match="unknown verdict"):
        assert cov.load_verdicts(p) == {}


def test_verdicts_missing_file_is_empty(tmp_path):
    assert cov.load_verdicts(tmp_path / "nope.csv") == {}


def test_absent_stays_absent_with_no_verdicts():
    """Back-compat: no verdicts file -> the historical grading, unchanged."""
    co = _FakeCountry({"w1": ["foo"], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(_df_with_t({"w1": 3}), _ok_report()),
                              readiness=True)
    assert _tiers(cells)[("foo", "w2")] == "absent"


# ---------------------------------------------------------------------------
# Dropped-cell verdicts (GH #781) -- the same file, keyed by the cell's TIER.
# ---------------------------------------------------------------------------
# `dropped` ("declared for the wave, empty in the build") was one label doing
# three jobs: the silent-drop bug, a wave whose instrument cannot support the
# feature (`correctly-empty`, closing), and a wave computable in principle
# whose construction is not built (`empty-pending-machinery`, open).  Ruling
# @ligon 2026-10-18.  Every test below fails on the pre-#781 grader, which
# refused both verdicts as unknown and graded every such cell `dropped`.
def _dropped_cell(verdicts, *, built=None):
    """Grade `foo` for C: w1 builds, w2 is declared and (by default) empty."""
    co = _FakeCountry({"w1": ["foo"], "w2": ["foo"], "w3": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2", "w3"], co,
                              _env(_df_with_t(built or {"w1": 3}), _ok_report()),
                              readiness=True, verdicts=verdicts)
    return {c["wave"]: c for c in cells}


def test_correctly_empty_closes_a_dropped_cell(tmp_path):
    p = _verdicts_file(tmp_path, [
        "C,foo,w2,correctly-empty,C1;C4,"
        "s12 asks AMOUNT spent only; no quantity column,sue,2026-10-19\n"])
    cell = _dropped_cell(cov.load_verdicts(p))["w2"]
    assert cell["tier"] == "correctly-empty"
    assert cell["detail"].startswith("correctly-empty: s12 asks AMOUNT")


def test_empty_pending_machinery_keeps_the_cell_dropped(tmp_path):
    """Open work: still `dropped`, but now says WHY and still says HOW."""
    p = _verdicts_file(tmp_path, [
        "C,foo,w2,empty-pending-machinery,C1;C4,"
        "Q and P recorded; Q x P derivation not wired,sue,2026-10-19\n"])
    cell = _dropped_cell(cov.load_verdicts(p))["w2"]
    assert cell["tier"] == "dropped"
    assert "empty-pending-machinery: Q and P recorded" in cell["detail"]
    assert "absent from built t-index" in cell["detail"]


def test_correctly_empty_without_evidence_is_REFUSED(tmp_path):
    """Inherits the `not-asked` rule: a closing verdict needs evidence."""
    p = _verdicts_file(tmp_path, ["C,foo,w2,correctly-empty,C4,,sue,2026-10-19\n"])
    with pytest.warns(UserWarning, match="REQUIRES"):
        v = cov.load_verdicts(p)
    assert v == {}
    cell = _dropped_cell(v)["w2"]
    assert cell["tier"] == "dropped"             # stays red.  good.
    assert cell["detail"] == "declared for wave but absent from built t-index"


def test_a_padded_verdict_is_stored_stripped_and_closes(tmp_path):
    """Validation strips the verdict; grading must see the same spelling, or a
    padded `correctly-empty` passes the loader and then grades INERT."""
    p = _verdicts_file(tmp_path, [
        "C,foo,w2, correctly-empty ,C4,some evidence,sue,2026-10-19\n"])
    v = cov.load_verdicts(p)
    assert v[("C", "foo", "w2")]["verdict"] == "correctly-empty"
    cell = _dropped_cell(v)["w2"]
    assert cell["tier"] == "correctly-empty" and "INERT" not in cell["detail"]


def test_empty_pending_machinery_without_evidence_is_allowed(tmp_path):
    """Only CLOSING verdicts need evidence; this one keeps the cell open."""
    p = _verdicts_file(tmp_path, [
        "C,foo,w2,empty-pending-machinery,C1,,sue,2026-10-19\n"])
    v = cov.load_verdicts(p)
    assert ("C", "foo", "w2") in v
    assert _dropped_cell(v)["w2"]["tier"] == "dropped"


@pytest.mark.parametrize("verdict", ["correctly-empty", "empty-pending-machinery"])
def test_a_dropped_verdict_is_INERT_on_an_absent_cell(tmp_path, verdict):
    """Keyed by tier: a `dropped` verdict cannot close a cell nobody declared.

    `correctly-empty` on w3 (declared for no wave) would otherwise map
    straight onto a closing tier via ``_VERDICT_TO_TIER``.
    """
    p = _verdicts_file(tmp_path, [
        f"C,foo,w3,{verdict},C4,some evidence,sue,2026-10-19\n"])
    cell = _dropped_cell(cov.load_verdicts(p))["w3"]
    assert cell["tier"] == "absent"
    assert "INERT" in cell["detail"] and verdict in cell["detail"]


@pytest.mark.parametrize("verdict",
                         ["not-asked", "asked-not-distributed", "todo", "unsure"])
def test_an_absent_verdict_is_INERT_on_a_dropped_cell(tmp_path, verdict):
    """The other direction.  Declare a feature for a wave once adjudicated
    `not-asked`, and the build comes back empty: that cell is a live
    `dropped` defect, and the stale `not-asked` must not hide it."""
    p = _verdicts_file(tmp_path, [
        f"C,foo,w2,{verdict},C4,some evidence,sue,2026-10-19\n"])
    cell = _dropped_cell(cov.load_verdicts(p))["w2"]
    assert cell["tier"] == "dropped"
    assert "INERT" in cell["detail"] and verdict in cell["detail"]


def test_a_dropped_verdict_cannot_close_an_undeclared_cell():
    verdicts = {("C", "foo", ""): {"verdict": "correctly-empty",
                                   "evidence": "x"}}
    tier, detail = cov._absent_tier("C", "foo", None, verdicts,
                                    default_tier="undeclared",
                                    default_detail="not declared")
    assert tier == "undeclared"
    assert "INERT" in detail


def test_correctly_empty_goes_inert_once_the_wave_builds(tmp_path):
    """The property that makes a close safe to leave in place: when machinery
    later populates the wave (GH #562 3b, say), the cell grades on its rows
    and nobody has to remember to withdraw the verdict."""
    p = _verdicts_file(tmp_path, [
        "C,foo,w2,correctly-empty,C4,value only,sue,2026-10-19\n"])
    cell = _dropped_cell(cov.load_verdicts(p), built={"w1": 3, "w2": 2})["w2"]
    assert cell["tier"] == "sane"


def test_verdict_vocabulary_is_partitioned_by_tier():
    halves = list(cov.VERDICTS_BY_TIER.values())
    assert set(cov.VERDICTS_BY_TIER) == {"absent", "dropped"}
    assert not (halves[0] & halves[1]), "a verdict may adjudicate ONE tier"
    assert cov.VERDICTS == set().union(*halves)
    # every closing verdict lands on a tier the ladder, the roll-up and the
    # adjudicated set all know -- a closing tier missing from one of them is
    # the GH #797 drift (a tier the renderer cannot draw)
    for closing in cov._VERDICT_TO_TIER.values():
        assert closing in cov.TIER_ORDER
        assert closing in cov.ROLLUP_PRIORITY
        assert closing in cov.ADJUDICATED_TIERS
    # and the quiet end: a closed `dropped` cell outranks nothing actionable
    rank = cov.ROLLUP_PRIORITY.index
    assert rank("correctly-empty") > rank("dropped")
    assert rank("correctly-empty") > rank("absent")


def test_the_committed_verdicts_file_loads_without_refusals():
    """Every row in the git-tracked file is honoured: no unknown verdict, no
    closing verdict without evidence (each would be silently ignored, with
    only a warning to say so)."""
    import warnings
    path = cov.default_verdicts_path()
    if not path.exists():
        pytest.skip("no committed absent_verdicts.csv")
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        v = cov.load_verdicts(path)
    assert len(v) == len(raw)


#: The three GhanaLSS GLSS1-3 rows the #781 ruling authorises, and the verdict
#: each one's evidence supports.  GLSS1/GLSS2 record food purchases and home
#: production by VALUE only; GLSS3's purchases are value-only too, but its
#: Section 8H records a quantity and a per-unit price for own produce -- so a
#: price is computable there in principle, and that wave is NOT closed.
GHANALSS_FOOD_PRICES_VERDICTS = {
    "1987-88": "correctly-empty",
    "1988-89": "correctly-empty",
    "1991-92": "empty-pending-machinery",
}


def test_ghanalss_glss1_3_food_prices_verdicts_are_on_file_with_evidence():
    v = cov.load_verdicts()
    got = {w: v[("GhanaLSS", "food_prices", w)]
           for w in GHANALSS_FOOD_PRICES_VERDICTS
           if ("GhanaLSS", "food_prices", w) in v}
    assert {w: r["verdict"] for w, r in got.items()} == GHANALSS_FOOD_PRICES_VERDICTS
    for w, r in got.items():
        assert r["checks_run"].strip(), w
        assert len(r["evidence"]) > 200, f"{w}: evidence a reader cannot re-run"
        assert "food_prices" in r["evidence"], w
    for w, verdict in GHANALSS_FOOD_PRICES_VERDICTS.items():
        tier, _ = cov._dropped_tier("GhanaLSS", "food_prices", w, v,
                                    default_detail="x")
        assert tier == ("correctly-empty" if verdict == "correctly-empty"
                        else "dropped"), w


@pytest.mark.requires_s3
@pytest.mark.slow
# nightly: a cold build of GhanaLSS food_prices to grade three verdict rows (115 s). Per pull
# request: how a verdict turns into a tier is tested on an invented matrix above, and
# test_currency_denominated_units.py pins the waves GhanaLSS food_prices serves
# (GHANALSS_FOOD_PRICES_WAVES).
@pytest.mark.nightly
def test_ghanalss_food_prices_grades_against_its_verdicts():
    """The verdicts match the BUILT table: the three adjudicated waves are the
    waves `food_prices()` serves nothing for, the two value-only waves close,
    GLSS3 stays in the queue, and the four priced waves are untouched.

    If GLSS3's Section 8H gets its Q x P valuation (see GhanaLSS CONTENTS.org,
    "1991-92 is deliberately NOT wired"), 1991-92 will grade `sane` and this
    test will say so -- retire that verdict row in the same PR.
    """
    df = cov.build_matrix(["GhanaLSS"], ["food_prices"], readiness=True)
    tiers = dict(zip(df["wave"].astype(str), df["tier"].astype(str)))
    assert {w: tiers[w] for w in GHANALSS_FOOD_PRICES_VERDICTS} == {
        "1987-88": "correctly-empty", "1988-89": "correctly-empty",
        "1991-92": "dropped"}
    assert "empty-pending-machinery" in df.loc[
        df["wave"].astype(str) == "1991-92", "detail"].iloc[0]
    assert {t for w, t in tiers.items()
            if w not in GHANALSS_FOOD_PRICES_VERDICTS} <= {"sane", "blessed",
                                                          "builds"}


# ---------------------------------------------------------------------------
# `unconfigured` + known-no-microdata (Defects 4 and 6)
# ---------------------------------------------------------------------------
def test_unconfigured_countries_finds_data_without_config(tmp_path):
    """A country dir with microdata but no _/data_scheme.yml must be REPORTED.

    `catalog.countries()` requires a data_scheme.yml, so these were invisible to
    the whole library -- 10 in-remit countries and ~35 waves of already-
    downloaded data that the matrix simply never mentioned.  A denominator that
    omits the work you have not started is not a denominator.
    """
    root = tmp_path / "countries"
    # configured country -> NOT unconfigured
    (root / "Uganda" / "_").mkdir(parents=True)
    (root / "Uganda" / "_" / "data_scheme.yml").write_text("Country: Uganda\n")
    (root / "Uganda" / "2019-20" / "Data").mkdir(parents=True)
    # data, no config -> unconfigured
    (root / "Peru" / "1994" / "Data").mkdir(parents=True)
    (root / "Peru" / "1991" / "Data").mkdir(parents=True)
    # no Data/ at all -> not a country dir; must be ignored
    (root / "stray").mkdir()

    got = cov.unconfigured_countries(lambda: root)
    assert got == {"Peru": 2}


def test_a_build_failure_in_a_normal_country_is_still_broken():
    """Superseded test.

    This used to assert Armenia/Nepal grade `n/a` via `countries_without_microdata`.
    Both entries turned out to be MISCLASSIFIED (2026-07-12): Nepal is `blocked`
    (data exists, NSO site down), and Armenia is not missing at all -- its 18 ILCS
    waves sit under repositoryid='central', invisible to discover_waves(
    collection='lsms').  The map is now empty; see test_countries_without_microdata_is_now_empty
    and the `blocked` tests.  What survives is the invariant that a REAL build
    failure still reports `broken`.
    """
    co = _FakeCountry({"1996": ["household_roster"]})
    env = _env(RuntimeError("boom"), _ok_report())
    cells = cov.grade_feature("Uganda", "household_roster", ["1996"], co, env,
                              readiness=True)
    assert cells[0]["tier"] == "broken"


def test_new_tiers_are_registered_in_the_ladder():
    for t in ("not-asked", "asked-not-distributed", "unconfigured"):
        assert t in cov.TIER_ORDER, t
        assert t in cov.ROLLUP_PRIORITY, t
    # every tier the model can emit must be rankable by the rollup
    assert set(cov.TIER_ORDER) == set(cov.ROLLUP_PRIORITY)


def test_scoped_snapshot_MERGES_and_does_not_destroy_other_cells(tmp_path):
    """A partial measurement must never erase a complete one.

    `make matrix C="Uganda"` grades only Uganda.  Writing that wholesale wiped
    every other country -- and docs/guide/coverage.md documented exactly that as
    the "spot refresh" procedure, followed by `git add latest.csv && commit`.
    Following the guide verbatim replaced the authoritative 1849-cell snapshot
    with a 67-cell one.  (Observed 2026-07-12.)
    """
    snap = tmp_path / "latest.csv"
    full = pd.DataFrame(
        [{"country": "Uganda", "feature": "housing", "wave": "2019-20",
          "tier": "builds", "coverage": "declared", "n_rows": "10", "detail": "old"},
         {"country": "Malawi", "feature": "housing", "wave": "2016-17",
          "tier": "sane", "coverage": "declared", "n_rows": "99", "detail": "keep me"}],
        columns=cov.COLUMNS)
    cov.save_snapshot(full, snap, merge=False)

    # a SCOPED re-run: only Uganda was graded
    scoped = pd.DataFrame(
        [{"country": "Uganda", "feature": "housing", "wave": "2019-20",
          "tier": "sane", "coverage": "declared", "n_rows": "10", "detail": "new"}],
        columns=cov.COLUMNS)
    cov.save_snapshot(scoped, snap)

    got = pd.read_csv(snap, dtype=str, keep_default_na=False)
    assert len(got) == 2, "the un-graded country was destroyed"
    uga = got[got.country == "Uganda"].iloc[0]
    mwi = got[got.country == "Malawi"].iloc[0]
    assert uga["tier"] == "sane" and uga["detail"] == "new"    # upserted
    assert mwi["tier"] == "sane" and mwi["detail"] == "keep me" # untouched


def test_save_snapshot_merge_false_still_replaces(tmp_path):
    snap = tmp_path / "latest.csv"
    cov.save_snapshot(pd.DataFrame(
        [{"country": "Malawi", "feature": "housing", "wave": "w", "tier": "sane",
          "coverage": "declared", "n_rows": "1", "detail": ""}],
        columns=cov.COLUMNS), snap, merge=False)
    cov.save_snapshot(pd.DataFrame(
        [{"country": "Uganda", "feature": "housing", "wave": "w", "tier": "sane",
          "coverage": "declared", "n_rows": "1", "detail": ""}],
        columns=cov.COLUMNS), snap, merge=False)
    got = pd.read_csv(snap, dtype=str)
    assert list(got.country) == ["Uganda"]


# ---------------------------------------------------------------------------
# `blocked` — WANTED, KNOWN, UNOBTAINABLE (Nepal NSO down; Albania 1996)
# ---------------------------------------------------------------------------
def _blocked_file(tmp_path, rows):
    p = tmp_path / "blocked_sources.csv"
    hdr = ("country,wave,catalog_id,blocker,probe,last_checked,unblock,"
           "recorded_by\n")
    p.write_text(hdr + "".join(rows))
    return p


def test_blocked_beats_na_for_a_country_with_no_local_data(tmp_path):
    """A blocked source must stay VISIBLE, not be buried under `n/a`.

    Nepal was graded `n/a` (2026-07-12, my error).  `n/a` means "no readiness
    applies" -- it reads as *nothing to see here*, and it hid a gap we actively
    want: the data EXISTS, we KNOW its catalog id, and the NSO site is simply
    down.  `blocked` says "we want this and cannot get it", which is the truth.
    """
    p = _blocked_file(tmp_path, [
        "Nepal,2003-04,74,NSO site unreachable,https://microdata.nsonepal.gov.np/,"
        "2026-07-12,a human at NSO,ligon\n"])
    blocked = cov.load_blocked(p)
    co = _FakeCountry({"2003-04": ["household_roster"]})
    env = _env(FileNotFoundError("PathMissingError"), _ok_report())

    cells = cov.grade_feature("Nepal", "household_roster", ["2003-04"], co, env,
                              readiness=True, blocked=blocked)
    cell = cells[0]
    assert cell["tier"] == "blocked"                 # not `n/a`, not `broken`
    assert "NSO site unreachable" in cell["detail"]
    assert "probe" in cell["detail"]                 # carries the retry URL


def test_blocked_row_without_a_probe_is_REFUSED(tmp_path):
    """No probe -> it can never be rechecked -> it silently becomes permanent.

    A blocker is a CONDITION THAT CHANGES.  "We hope we'll find it someday" is
    not a plan; a scheduled recheck is.  A row with no probe is just a nicer
    word for `forgotten`, so we refuse it.
    """
    p = _blocked_file(tmp_path, [
        "Nepal,2003-04,74,NSO site unreachable,,2026-07-12,a human,ligon\n"])
    with pytest.warns(UserWarning, match="never be rechecked"):
        assert cov.load_blocked(p) == {}


def test_blocked_row_without_a_blocker_is_REFUSED(tmp_path):
    """An unexplained block is indistinguishable from neglect."""
    p = _blocked_file(tmp_path, [
        "Nepal,2003-04,74,,https://example.org,2026-07-12,a human,ligon\n"])
    with pytest.warns(UserWarning, match="no `blocker`"):
        assert cov.load_blocked(p) == {}


def test_a_genuinely_broken_country_still_reports_broken(tmp_path):
    """We relaxed the BLOCKED countries, not error reporting generally."""
    co = _FakeCountry({"2019-20": ["household_roster"]})
    env = _env(RuntimeError("boom"), _ok_report())
    cells = cov.grade_feature("Uganda", "household_roster", ["2019-20"], co, env,
                              readiness=True, blocked=cov.load_blocked(
                                  tmp_path / "nope.csv"))
    assert cells[0]["tier"] == "broken"


def test_countries_without_microdata_is_now_empty():
    """Both former entries were misclassified live gaps.

    Nepal -> `blocked`.  Armenia -> not missing at all: its 18 ILCS waves sit
    under repositoryid='central', invisible to discover_waves(collection='lsms').
    """
    assert cov.countries_without_microdata() == {}


def test_blocked_source_appears_even_when_not_modelled_as_a_wave(tmp_path, monkeypatch):
    """`Albania/1996` has a directory and a WB catalog entry -- and no `_/`.

    So `Country.waves` never enumerates it and every per-wave loop skips it in
    silence.  The blocked list is AUTHORITATIVE about sources we want; it does
    not defer to whether the model happens to know about them.  Otherwise the
    denominator quietly omits exactly the waves we most want and cannot get.
    """
    p = _blocked_file(tmp_path, [
        "Albania,1996,2311,acquisition never completed,"
        "https://microdata.worldbank.org/index.php/catalog/2311,2026-07-12,"
        "confirm WB serves it,ligon\n"])
    blocked = cov.load_blocked(p)
    df = cov.build_matrix(["Albania"], readiness=False, blocked=blocked)
    hit = df[(df["wave"].astype(str) == "1996") & (df["tier"] == "blocked")]
    assert len(hit) == 1, "a blocked, un-modelled wave vanished from the matrix"
    assert "NOT MODELLED as a wave" in hit.iloc[0]["detail"]


# ---------------------------------------------------------------------------
# Country-level-vs-per-wave is a DECLARATION test, not a feature-name allowlist
# (GH #818).
#
# `community_prices` is per-wave in seven countries and country-level in exactly
# one (EthiopiaRHS), so no set of feature NAMES can express the distinction.
# Under the old `COUNTRY_LEVEL_ONLY = frozenset(JSON_CACHE_METHODS) |
# {"nutrition"}` allowlist, EthiopiaRHS's country-level `_/community_prices.py`
# -- 2,691 rows over six of its eight waves -- graded `absent` ("source not
# declared for wave") eight times, i.e. a built, working cell sat in the LIVE
# WORK QUEUE.  `nutrition` avoided that only because someone had hand-added it.
# ---------------------------------------------------------------------------
def test_country_level_only_is_graded_per_wave_from_its_t_values():
    """The built `t` level IS the coverage statement for a country-level table.

    No wave declares `foo` (the country-level script is the only builder), yet
    the build serves w1 and w3.  Those must be graded; w2 must NOT be.
    """
    co = _FakeCountry({"w1": [], "w2": [], "w3": []})
    df = _df_with_t({"w1": 3, "w3": 5})
    cells = cov.grade_feature("C", "foo", ["w1", "w2", "w3"], co,
                              _env(df, _ok_report()), readiness=True,
                              country_level=True)
    t = _tiers(cells)
    assert t[("foo", "w1")] == "sane"
    assert t[("foo", "w3")] == "sane"
    # w2 is `absent`, NOT `dropped`.  `dropped` means "declared for the wave but
    # missing from the build"; a wave that declares nothing cannot have dropped
    # anything, and grading it `dropped` would invent a defect.
    assert t[("foo", "w2")] == "absent"
    assert "not declared" in [c for c in cells if c["wave"] == "w2"][0]["detail"]
    # n_rows come from the wave slice, not the country total.
    by_wave = {c["wave"]: c["n_rows"] for c in cells}
    assert (by_wave["w1"], by_wave["w3"]) == (3, 5)


def test_without_the_flag_the_same_table_is_the_818_BUG():
    """Pin the bug itself, so a regression is a red test and not a silent regrade."""
    co = _FakeCountry({"w1": [], "w2": [], "w3": []})
    df = _df_with_t({"w1": 3, "w3": 5})
    cells = cov.grade_feature("C", "foo", ["w1", "w2", "w3"], co,
                              _env(df, _ok_report()), readiness=True,
                              country_level=False)
    assert set(_tiers(cells).values()) == {"absent"}


def test_country_level_build_failure_stays_visible_as_broken():
    """A country-level build that RAISES must not read as `absent`.

    `absent` says "nobody wrote the config"; a broken build is the opposite
    claim.  Seeding `covered` all-True is what keeps the existing `broken`
    branch reachable for this class.
    """
    co = _FakeCountry({"w1": [], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(RuntimeError("boom"), _ok_report()),
                              readiness=True, country_level=True)
    assert set(_tiers(cells).values()) == {"broken"}
    assert "boom" in cells[0]["detail"]


def test_country_level_without_a_t_axis_keeps_the_na_plus_summary_shape():
    """No `t` to slice -> the pre-existing t-less branch, unchanged."""
    co = _FakeCountry({"w1": [], "w2": []})
    df = pd.DataFrame({"x": [1, 2]}, index=pd.Index(["a", "b"], name="i"))
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co,
                              _env(df, _ok_report()), readiness=True,
                              country_level=True)
    t = _tiers(cells)
    assert t[("foo", "w1")] == t[("foo", "w2")] == "n/a"
    summary = [c for c in cells if c["wave"] == ""]
    assert len(summary) == 1 and summary[0]["tier"] == "sane"


def test_country_level_coverage_only_run_is_declared_not_absent():
    """The cheap layer cannot know WHICH waves, but it does know it is declared.

    Config alone cannot say which waves a country-level script serves (that is
    read off the built `t`), so the auth-free layer reports the fact it does
    have: the country declares the table.  `absent` would repeat the #818 lie in
    the cheap layer.
    """
    co = _FakeCountry({"w1": [], "w2": []})
    cells = cov.grade_feature("C", "foo", ["w1", "w2"], co, _env(None),
                              readiness=False, country_level=True)
    assert set(_tiers(cells).values()) == {"declared"}


def test_is_country_level_only_requires_BOTH_halves(monkeypatch):
    """Script present AND declared by no wave.  Either half alone is wrong."""
    avail = {"w1": {"bar"}, "w2": {"bar", "baz"}}

    monkeypatch.setattr(cov, "_has_country_level_feature",
                        lambda c, f, r: f in {"foo", "bar"})
    root = (lambda: None)

    # both halves -> country-level
    assert cov._is_country_level_only("C", "foo", avail, root) is True
    # script exists BUT a wave declares it -> per-wave (Nigeria ships country
    # scripts for some tables and wave declarations for others)
    assert cov._is_country_level_only("C", "bar", avail, root) is False
    # declared by no wave BUT no country script -> genuinely `absent`; nobody
    # wrote the config (Nepal / Peru / Uganda `fct`).  This half is what keeps
    # the fix from laundering un-started work into a graded cell.
    assert cov._is_country_level_only("C", "baz", avail, root) is False
    assert cov._is_country_level_only("C", "quux", avail, root) is False


def test_the_name_list_is_now_ONLY_the_wave_axis_less_features():
    """`COUNTRY_LEVEL_ONLY` may name only features with no wave axis at all.

    `panel_ids` / `updated_ids` are `@property` dicts, not DataFrames: there is
    no `t` to slice, so a NAME is the right key for them and only for them.
    """
    from lsms_library.country import JSON_CACHE_METHODS
    assert cov._env()["COUNTRY_LEVEL_ONLY"] == frozenset(JSON_CACHE_METHODS)
    assert "nutrition" not in cov._env()["COUNTRY_LEVEL_ONLY"]


def test_grade_country_level_still_grades_a_json_cache_method():
    """The path the name list still routes to is unchanged."""
    env = {"load_feature": lambda _co, _f: {"a": "b", "c": "d"}}
    cell = cov.grade_country_level("C", "panel_ids", object(), env)
    assert (cell["tier"], cell["wave"], cell["n_rows"]) == ("sane", "", 2)

    env_broken = {"load_feature": _raise(RuntimeError("nope"))}
    cell = cov.grade_country_level("C", "panel_ids", object(), env_broken)
    assert cell["tier"] == "broken"


def _raise(exc):
    def _f(*_a, **_k):
        raise exc
    return _f


def test_ethiopiarhs_community_prices_is_country_level_and_ethiopia_is_not(monkeypatch):
    """The real config, over the two countries the issue contrasts (config only).

    EthiopiaRHS builds `community_prices` from a country-level
    `_/community_prices.py` declared by no wave; Ethiopia's waves each carry
    their own script.  Same feature NAME, opposite classification -- which is
    precisely why the name allowlist could not work.
    """
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    from lsms_library.paths import countries_root

    def _avail(country):
        co = ll.Country(country, preload_panel_ids=False)
        derived = dict(cov._env()["DERIVED_SOURCE"])
        return {w: cov.wave_available_features(co[w], derived) for w in co.waves}

    assert cov._is_country_level_only(
        "EthiopiaRHS", "community_prices", _avail("EthiopiaRHS"), countries_root)
    assert not cov._is_country_level_only(
        "Ethiopia", "community_prices", _avail("Ethiopia"), countries_root)


def test_live_crop_cost_coverage_includes_earlier_input_rounds(monkeypatch):
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    shared = {"2018-19", "2021-22"}
    expected = {
        "Burkina_Faso": shared,
        "Mali": shared | {"2014-15", "2017-18"},
        "Niger": shared | {"2011-12", "2014-15"},
    }
    matrix = ll.coverage(refresh="coverage", countries=[*expected, "Uganda"],
                         features=["crop_expenditures"])
    live = matrix[matrix.feature.eq("crop_expenditures")]
    declared = live[live.coverage.eq("declared")]
    assert declared.groupby("country")["wave"].agg(set).to_dict() == expected
    assert not live.duplicated(["country", "wave"]).any()
    assert live.loc[live.country.eq("Burkina_Faso") & live.wave.eq("2014"),
                    "coverage"].tolist() == ["absent"]


def test_crop_costs_require_both_wave_inputs_and_country_rules():
    from types import SimpleNamespace

    def available(name, *inputs):
        wave = SimpleNamespace(country=SimpleNamespace(name=name), data_scheme=inputs)
        return "crop_expenditures" in cov.wave_available_features(wave, {})

    assert available("Niger", "plot_inputs", "cluster_features")
    assert not available("Niger", "plot_inputs")
    assert not available("Niger", "cluster_features")
    assert not available("Uganda", "plot_inputs", "cluster_features")


def test_a_country_script_for_an_UNDECLARED_feature_emits_no_phantom_broken_row(monkeypatch):
    """Guatemala and Panama ship `_/nutrition.py` but declare no `nutrition`.

    The old name allowlist made `build_matrix` call `grade_country_level` for
    any country holding the *script*, regardless of whether the country declares
    the feature -- so `load_feature` raised
    ``AttributeError: 'Country' object has no attribute 'nutrition'`` and the
    matrix filed a `broken` cell.  That is not a broken build; nothing was ever
    wired.  Worse, the #724 loop had already emitted an `undeclared` row on the
    SAME ``(country, feature, wave)`` key, so the snapshot carried two rows that
    contradicted each other and `save_snapshot`'s upsert could not tell them
    apart.  (2 of the corpus's 8 `broken` cells were this artefact.)

    Asserted as the KEY-UNIQUENESS invariant rather than "the tier is
    `undeclared`", so the test keeps its meaning if either country later
    declares the feature for real.
    """
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    df = cov.build_matrix(["Guatemala", "Panama"], ["nutrition"], readiness=True)
    dup = df.duplicated(subset=["country", "feature", "wave"], keep=False)
    assert not dup.any(), (
        "duplicate (country, feature, wave) rows:\n"
        f"{df[dup][['country', 'feature', 'wave', 'tier', 'detail']]}")
    assert "broken" not in set(df["tier"].astype(str)), (
        "a country-level SCRIPT for a feature the country never declares must "
        "not be built, and so cannot be `broken`")


# ---------------------------------------------------------------------------
# GH #830: cross-wave scale check on monetary columns (warn-only)
# ---------------------------------------------------------------------------
# Every per-slice sanity check is a SHAPE check; Uganda 2015-16 shipped its crop
# sale value divided by 100 (GH #829) and graded `sane`.  The grader now compares
# each wave's monetary medians to its comparable neighbours' and attaches a
# `warn: scale_ratio[...]` note.  It never changes a tier.
def _money_frame(wave_levels: dict, *, n=60, items=("maize", "beans", "coffee"),
                 col="Value_sold"):
    """A (t, i, j) frame; ``wave_levels`` is {wave: scale multiplier}.

    Each item has its own base price (so a per-item ratio is meaningful) and
    every wave's values are the base times the wave's multiplier.
    """
    base = {j: 1000.0 * (k + 1) for k, j in enumerate(items)}
    tuples, vals = [], []
    for w, mult in wave_levels.items():
        for j in items:
            for i in range(n):
                tuples.append((w, f"hh{i}", j))
                vals.append(base[j] * mult * (0.8 + 0.4 * (i % 5) / 4))
    idx = pd.MultiIndex.from_tuples(tuples, names=["t", "i", "j"])
    return pd.DataFrame({col: vals, "Quantity": 1.0}, index=idx)


def test_scale_check_flags_a_100x_wave_and_leaves_the_tier_alone():
    df = _money_frame({"w1": 1.0, "w2": 0.01, "w3": 1.0})
    breaks = cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                       ["w1", "w2", "w3"])
    assert [b["wave"] for b in breaks] == ["w2"]
    assert breaks[0]["column"] == "Value_sold"
    assert breaks[0]["ratio"] == pytest.approx(0.01, rel=1e-6)
    assert breaks[0]["form"].startswith("per-item")
    assert {nb for nb, _, _ in breaks[0]["neighbours"]} == {"w1", "w3"}

    co = _FakeCountry({"w1": ["crop_production"], "w2": ["crop_production"],
                       "w3": ["crop_production"]})
    cells = cov.grade_feature("Uganda", "crop_production", ["w1", "w2", "w3"], co,
                              _env(df, _ok_report()), readiness=True)
    by_wave = {c["wave"]: c for c in cells}
    # The grade is NOT changed -- it reports.
    assert {c["tier"] for c in cells} == {"sane"}
    assert "warn: scale_ratio[Value_sold" in by_wave["w2"]["detail"]
    assert "GH #830" in by_wave["w2"]["detail"]
    assert "scale_ratio" not in by_wave["w1"]["detail"]
    assert "scale_ratio" not in by_wave["w3"]["detail"]


def test_scale_check_does_not_flag_a_1_2x_wave():
    df = _money_frame({"w1": 1.0, "w2": 1.2, "w3": 1.5})
    assert cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                     ["w1", "w2", "w3"]) == []
    co = _FakeCountry({w: ["crop_production"] for w in ("w1", "w2", "w3")})
    cells = cov.grade_feature("Uganda", "crop_production", ["w1", "w2", "w3"], co,
                              _env(df, _ok_report()), readiness=True)
    assert all("scale_ratio" not in c["detail"] for c in cells)


def test_scale_check_two_wave_frame_flags_both_and_names_the_pair():
    """With one neighbour each the grader cannot say WHICH wave is wrong."""
    df = _money_frame({"w1": 1.0, "w2": 100.0})
    breaks = cov.monetary_scale_breaks(df, "Uganda", "crop_production", ["w1", "w2"])
    assert sorted(b["wave"] for b in breaks) == ["w1", "w2"]
    r = {b["wave"]: b["ratio"] for b in breaks}
    assert r["w1"] == pytest.approx(0.01, rel=1e-6)
    assert r["w2"] == pytest.approx(100.0, rel=1e-6)


def test_scale_check_skips_a_redenomination_boundary():
    """GhanaLSS 2005-06 (GHC) vs 2012-13 (GHS): 1 GHS = 10,000 GHC.

    The pair is incommensurable by `data_info.yml`'s `Currency: overrides`, so
    it is not compared; the same 10,000x on two same-currency waves IS.
    """
    from lsms_library.currency import currency_for
    assert currency_for("GhanaLSS", "2005-06") != currency_for("GhanaLSS", "2012-13")
    df = _money_frame({"2005-06": 10_000.0, "2012-13": 1.0})
    assert cov.monetary_scale_breaks(df, "GhanaLSS", "crop_production",
                                     ["2005-06", "2012-13"]) == []
    # Same shape, same currency on both sides -> reported.
    assert currency_for("GhanaLSS", "2012-13") == currency_for("GhanaLSS", "2016-17")
    df2 = _money_frame({"2012-13": 10_000.0, "2016-17": 1.0})
    assert len(cov.monetary_scale_breaks(df2, "GhanaLSS", "crop_production",
                                         ["2012-13", "2016-17"])) == 2


def test_scale_check_ignores_non_monetary_columns_and_tables():
    # Quantity is not monetary: a 100x jump in it is not this check's business.
    df = _money_frame({"w1": 1.0, "w2": 1.0, "w3": 1.0})
    t = df.index.get_level_values("t") == "w2"
    df.loc[t, "Quantity"] = 100.0
    assert cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                     ["w1", "w2", "w3"]) == []
    # household_roster has no monetary column at all.
    assert cov.monetary_scale_breaks(df.rename(columns={"Value_sold": "Age"}),
                                     "Uganda", "household_roster",
                                     ["w1", "w2", "w3"]) == []


def test_scale_check_uses_the_monetary_registry_not_a_yaml_scan():
    """`crop_production.Value_sold` carries NO `monetary: true` flag in
    data_info.yml -- it is monetary only through `currency._DEFAULT_MONETARY`.
    The #829 column must be in scope, so the registry is the source."""
    from lsms_library.currency import _monetary_columns
    assert "Value_sold" in _monetary_columns("crop_production", "Uganda")


def test_scale_check_requires_support_and_tolerates_zeros_and_na():
    df = _money_frame({"w1": 1.0, "w2": 0.01, "w3": 1.0}, n=5)   # 15 rows/wave < 30
    assert cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                     ["w1", "w2", "w3"]) == []
    df = _money_frame({"w1": 1.0, "w2": 0.01, "w3": 1.0}).astype({"Value_sold": "Float64"})
    df.iloc[::7, 0] = pd.NA
    df.iloc[1::7, 0] = 0.0
    breaks = cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                       ["w1", "w2", "w3"])
    assert [b["wave"] for b in breaks] == ["w2"]


def test_scale_check_falls_back_to_pooled_without_a_j_level():
    df = _money_frame({"w1": 1.0, "w2": 0.01, "w3": 1.0}).droplevel("j")
    breaks = cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                       ["w1", "w2", "w3"])
    assert [(b["wave"], b["form"]) for b in breaks] == [("w2", "pooled")]


def test_scale_check_per_item_form_is_robust_to_an_item_mix_shift():
    """w2 sells only the dear item (10x the cheap one): the POOLED median
    jumps ~5x, every item's own median is unchanged.  Not a scale break."""
    df = _money_frame({"w1": 1.0, "w2": 1.0, "w3": 1.0},
                      items=("beans", "b2", "b3", "coffee"))
    # make coffee 10x and drop the cheap items from w2
    j = df.index.get_level_values("j"); t = df.index.get_level_values("t")
    df.loc[j == "coffee", "Value_sold"] *= 10
    df = df[~((t == "w2") & (j != "coffee"))]
    # with the per-item form unavailable (one shared item) the pooled form fires
    # -- that is the fallback's known cost; with >=3 shared items it does not.
    pooled = cov.monetary_scale_breaks(df, "Uganda", "crop_production",
                                       ["w1", "w2", "w3"])
    assert [b["form"] for b in pooled] == ["pooled"]
    df2 = _money_frame({"w1": 1.0, "w2": 1.0, "w3": 1.0},
                       items=("beans", "b2", "b3", "coffee", "c2", "c3"))
    j = df2.index.get_level_values("j"); t = df2.index.get_level_values("t")
    df2.loc[j.isin(["coffee", "c2", "c3"]), "Value_sold"] *= 10
    df2 = df2[~((t == "w2") & ~j.isin(["coffee", "c2", "c3"]))]
    assert cov.monetary_scale_breaks(df2, "Uganda", "crop_production",
                                     ["w1", "w2", "w3"]) == []


def test_scale_check_failure_is_not_fatal_to_the_grade(monkeypatch):
    def boom(*a, **k):
        raise ValueError("synthetic")
    monkeypatch.setattr(cov, "monetary_scale_breaks", boom)
    df = _money_frame({"w1": 1.0, "w2": 0.01})
    co = _FakeCountry({"w1": ["crop_production"], "w2": ["crop_production"]})
    with pytest.warns(RuntimeWarning, match="monetary scale check failed"):
        cells = cov.grade_feature("Uganda", "crop_production", ["w1", "w2"], co,
                                  _env(df, _ok_report()), readiness=True)
    assert {c["tier"] for c in cells} == {"sane"}


@pytest.mark.requires_s3
def test_scale_check_positive_control_uganda_2015_16_value_sold():
    """GH #829 as the positive control: undo the wave script's x100 guard in
    memory and the grader must name 2015-16; the served frame must be clean."""
    import numpy as np
    try:
        u = ll.Country("Uganda")
        df = u.crop_production()
    except Exception as e:  # noqa: BLE001
        pytest.skip(f"Uganda crop_production unavailable: {e}")
    waves = list(u.waves)
    assert cov.monetary_scale_breaks(df, "Uganda", "crop_production", waves) == []
    d2 = df.copy()
    m = np.asarray(d2.index.get_level_values("t").astype(str) == "2015-16")
    d2.loc[m, "Value_sold"] = d2.loc[m, "Value_sold"] / 100
    breaks = cov.monetary_scale_breaks(d2, "Uganda", "crop_production", waves)
    assert [(b["column"], b["wave"]) for b in breaks] == [("Value_sold", "2015-16")]
    assert breaks[0]["ratio"] < 1 / cov.SCALE_RATIO_TOLERANCE


def test_scale_check_country_without_a_currency_entry_is_still_checked():
    """`currency_for` returns pd.NA for a country absent from `Currency:`
    (Afghanistan today), and `pd.NA != pd.NA` RAISES.  Two unknown codes must
    read as the same unit, so the check still runs rather than going inert."""
    from lsms_library.currency import currency_for
    assert pd.isna(currency_for("NoSuchCountry", "w1"))
    df = _money_frame({"w1": 1.0, "w2": 0.01, "w3": 1.0})
    breaks = cov.monetary_scale_breaks(df, "NoSuchCountry", "crop_production",
                                       ["w1", "w2", "w3"])
    assert [b["wave"] for b in breaks] == ["w2"]
    assert cov.monetary_scale_breaks(_money_frame({"w1": 1.0, "w2": 1.2}),
                                     "NoSuchCountry", "crop_production",
                                     ["w1", "w2"]) == []


def test_scale_check_reports_each_neighbours_ratio_form():
    """The left pair shares three items; the right pair shares only one."""
    df = _money_frame({"w1": 1.0, "w2": 0.01, "w3": 1.0})
    keep = ((df.index.get_level_values("t") != "w3") |
            (df.index.get_level_values("j") == "maize"))
    df = df[keep]
    breaks = cov.monetary_scale_breaks(df, "Uganda", "crop_production")
    assert [b["wave"] for b in breaks] == ["w2"]
    assert breaks[0]["form"] == "mixed"
    assert breaks[0]["neighbour_forms"] == {"w1": "per-item[3]", "w3": "pooled"}
    ratios = {w: ratio for w, _, ratio in breaks[0]["neighbours"]}
    assert ratios == pytest.approx({"w1": 0.01, "w3": 0.02})
    detail = cov._scale_notes(breaks)["w2"]
    assert "w1=2,000 (per-item[3])" in detail
    assert "w3=1,000 (pooled)" in detail

"""Senegal plot_labor in both EHCVM waves (GH #2774).

Pay of 16A.39 / 41 / 43 is a total for the worker category and is summed once;
an answer of exactly 9,999 in 2021-22, of pay or of family days, is missing, and
so is the total it belongs to.  Hired days are workers times days in both waves
(maintainer rulings of 2026-12-31).
"""
from __future__ import annotations

import importlib.util
import sys
import warnings
from importlib import import_module
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

D = import_module("lsms_library.derivations")
SENEGAL = Path(countries_root()) / "Senegal"
W18, W21 = "2018-19", "2021-22"
MDS = "::plot_labor::member-day-sum"
WTD = "::plot_labor::workers-times-days"
PAY = "Senegal::plot_labor::pay-9999-missing"
DAYS = "Senegal::plot_labor::family-days-9999-missing"
LEVELS = ["t", "i", "plot_id", "source"]
NAN = np.nan
HIRED = {x: [f"s16aq{q}{x}_{k}" for q in (39, 41, 43) for k in (1, 2, 3, 4)] for x in "abc"}


@pytest.fixture(scope="module")
def sen():
    source = SENEGAL / "_" / "senegal.py"
    spec = importlib.util.spec_from_file_location("senegal_gh2774", source)
    module = importlib.util.module_from_spec(spec)
    path = list(sys.path)
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path[:] = path
    return module


def _form(rows, members=2):
    cols = ["grappe", "menage", "s16aq02", "s16aq03"]
    cols += [f"s16aq{q}b_{k}" for q in (33, 35, 37) for k in range(1, members + 1)]
    cols += [c for x in "abc" for c in HIRED[x]]
    base = {**dict.fromkeys(cols, NAN), "grappe": 7, "menage": 3, "s16aq02": 1}
    return pd.DataFrame([{**base, "s16aq03": n + 1, **r} for n, r in enumerate(rows)],
                        columns=cols, dtype="float64")


def _rows(frame):
    return {(r.plot_id, r.source): (None if pd.isna(r.PersonDays) else r.PersonDays,
                                    None if pd.isna(r.Wage) else r.Wage,
                                    None if pd.isna(r.Derivation) else r.Derivation)
            for r in frame.reset_index().itertuples()}


def _product(src):
    """Hired days, written out apart from the library."""
    a, b = (src[HIRED[x]].to_numpy(dtype=float) for x in "ab")
    return pd.DataFrame(a * b).sum(axis=1, min_count=1)


# --- data-free ---------------------------------------------------------------

@pytest.mark.parametrize("wave", [W18, W21])
def test_hired_days_are_workers_times_days_and_pay_is_summed_once(sen, wave):
    df = _form([
        # three men, 6 days in all; two women, 1 day in all (fewer days than workers)
        {"s16aq39a_1": 3, "s16aq39b_1": 6, "s16aq39c_1": 9000,
         "s16aq43a_2": 2, "s16aq43b_2": 1, "s16aq43c_2": 500},
        {"s16aq41b_1": 5, "s16aq41c_1": 100000},     # days with no worker count
        {"s16aq41a_1": 2, "s16aq41c_1": 750},        # pay and no days
        {"s16aq41a_1": 2, "s16aq41b_1": 4, "s16aq41c_1": 0},   # unpaid work
        {"s16aq41a_1": 2},                           # a count alone is no row
        {"s16aq39a_1": 1, "s16aq39b_1": 0},          # a recorded 0 stays
    ])
    days = [20, None, None, 8, None, 0]
    pay = [9500, 100000, 750, 0, None, None]
    assert _rows(sen.plot_labor_for_wave(wave, df)) == {
        (f"1_{n}", "hired"): (d, p, WTD if d is not None else None)
        for n, (d, p) in enumerate(zip(days, pay), 1) if (d, p) != (None, None)}


def test_every_member_slot_and_phase_counts_for_the_family(sen):
    df = _form([{"s16aq33b_1": 2, "s16aq35b_43": 3, "s16aq37b_9": 4}], members=43)
    assert _rows(sen.plot_labor_for_wave(W18, df)) == {("1_1", "family"): (9.0, None, MDS)}
    # the answers are matched by name, so column order does not matter
    shuffled = df[list(reversed(df.columns))]
    pd.testing.assert_frame_equal(sen.plot_labor_for_wave(W18, shuffled),
                                  sen.plot_labor_for_wave(W18, df))


def test_a_missing_pay_answer_marks_the_hired_row_only(sen):
    work = {"s16aq39a_1": 1, "s16aq39b_1": 2}
    df = _form([{"s16aq33b_1": 1, **work}, {**work, "s16aq41c_1": 50}, {**work, "s16aq41c_1": 9}])
    got = _rows(sen.plot_labor_for_wave(W21, df, pd.Series([True, True, False])))
    both = D.union_keys([WTD, PAY])
    assert got == {("1_1", "family"): (1.0, None, MDS),
                   ("1_1", "hired"): (2.0, None, both),
                   ("1_2", "hired"): (2.0, None, both),       # not 50, the known part
                   ("1_3", "hired"): (2.0, 9.0, WTD)}


def test_a_missing_family_answer_leaves_no_partial_total(sen):
    work = {"s16aq39a_1": 1, "s16aq39b_1": 2, "s16aq39c_1": 5}
    df = _form([{"s16aq33b_1": 60, **work}, {}, {"s16aq33b_1": 60}])
    got = _rows(sen.plot_labor_for_wave(W21, df, days_missing=pd.Series([True, True, False])))
    assert got == {("1_1", "family"): (None, None, DAYS),       # not 60, the known part
                   ("1_1", "hired"): (2.0, 5.0, WTD),
                   ("1_2", "family"): (None, None, DAYS),
                   ("1_3", "family"): (60.0, None, MDS)}


def test_the_frame_has_the_declared_types(sen):
    out = sen.plot_labor_for_wave(W18, _form([{"s16aq33b_1": 1, "s16aq39c_1": 2}]))
    assert list(out.index.names) == LEVELS
    assert [str(t) for t in out.dtypes] == ["Float64", "Float64", "string"]
    assert out.index.get_level_values("i").unique().tolist() == ["7003"]


@pytest.mark.parametrize("spoil,message", [
    (lambda d: d.drop(columns="s16aq41b_3"), "unexpected non-family"),
    (lambda d: d.drop(columns="s16aq43c_4"), "unexpected non-family"),
    (lambda d: d.assign(s16aq39a_5=1.0), "unexpected non-family"),
    (lambda d: d[[c for c in d if not c.startswith("s16aq35b_")]], "no family day cells"),
    (lambda d: d.assign(s16aq03=1.0), "two 16A rows"),
    (lambda d: d.assign(s16aq02=NAN), "lacks a household or plot"),
])
def test_a_changed_layout_or_key_is_refused(sen, spoil, message):
    df = _form([{"s16aq39b_1": 1}, {"s16aq39b_1": 2}])
    with pytest.raises(ValueError, match=message):
        sen.plot_labor_for_wave(W21, spoil(df))


def test_the_registry_names_senegal_under_the_keys_it_stamps():
    framework = D.framework_records()
    assert "Senegal" in framework[MDS].countries
    assert "Senegal" in framework[WTD].countries and "Senegal" in framework[WTD].rule
    assert any("sen2018 / sen2021" in v for v in framework[WTD].raw_variables)
    cells = pd.DataFrame({"a": [9999, 9999, 100, NAN], "b": [NAN, 50, 200, NAN]})
    for key, column in ((PAY, "Wage"), (DAYS, "PersonDays")):
        record = D.records_for("Senegal")[key]
        assert list(record.waves) == [W21] and list(record.columns) == [column]
        got = D.resolve_callable(record.function)(cells)
        assert got.iloc[2] == 300 and got.iloc[[0, 1, 3]].isna().all()


@pytest.mark.parametrize("reader", ["inputs_pay_9999", "inputs_family_days_9999"])
def test_the_readers_refuse_the_other_wave(sen, reader):
    with pytest.raises(KeyError):
        getattr(sen, reader)(W18)


# --- held data ---------------------------------------------------------------

FILES = {W18: "Senegal/2018-19/Data/s16a_me_sen2018.dta",
         W21: "Senegal/2021-22/Data/s16a_me_sen2021.dta"}


@pytest.fixture(scope="module")
def served():
    return ll.Country("Senegal").plot_labor()


@pytest.fixture(scope="module")
def raw():
    return {t: get_dataframe(path, convert_categoricals=False, missing_codes=False)
            for t, path in FILES.items()}


def _keyed(frame):
    return frame.reset_index().set_index(LEVELS).sort_index()


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave,family,hired,days,totals,wage", [
    (W18, (7420, 1127774), 3027, (3025, 229737), 56183, 83112235.49),
    (W21, (5875, 1060416), 2086, (2085, 156305), 41663, 79149615.0),
])
def test_lines_days_and_pay_by_wave(served, raw, wave, family, hired, days, totals, wage):
    s = served.xs(wave, level="t")
    fam, hir = s.xs("family", level="source"), s.xs("hired", level="source")
    assert (len(fam), fam.PersonDays.sum()) == family and fam.Wage.isna().all()
    assert len(hir) == hired
    assert (hir.PersonDays.count(), hir.PersonDays.sum()) == days
    assert hir.Wage.sum() == pytest.approx(wage, abs=0.01)
    # independently of the builder, from the file
    src = raw[wave].apply(pd.to_numeric, errors="coerce")
    assert (_product(src).count(), _product(src).sum()) == days
    assert src[HIRED["b"]].sum().sum() == totals        # the other reading, in CONTENTS.org


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", [W18, W21])
def test_every_hired_row_replays_from_the_file(served, raw, wave):
    src = raw[wave].apply(pd.to_numeric, errors="coerce")
    key = pd.DataFrame({
        "i": src.grappe.astype(int).astype(str) + "0" + src.menage.astype(int).astype(str).str.zfill(2),
        "plot_id": src.s16aq02.astype(int).astype(str) + "_" + src.s16aq03.astype(int).astype(str),
        "t": wave, "source": "hired"})
    pay = src[HIRED["c"]]
    coded = pay.eq(9999).any(axis=1)
    want = key.assign(PersonDays=_product(src).to_numpy(),
                      Wage=pay.sum(axis=1, min_count=1).mask(coded)).set_index(LEVELS)
    want = want[want.notna().any(axis=1) | coded.to_numpy()]
    want = ll.local_tools.id_walk(want, ll.Country("Senegal").updated_ids, state="raw")
    got = _keyed(served.xs("hired", level="source", drop_level=False)
                 .xs(wave, level="t", drop_level=False))
    assert got.index.is_unique and set(got.index) == set(want.index)
    want = want.loc[got.index]
    for col in ("PersonDays", "Wage"):
        assert np.allclose(got[col].astype("float64"), want[col], equal_nan=True, rtol=1e-12), col


@pytest.mark.requires_s3
def test_the_9999_pay_is_missing_and_reachable(served, raw):
    assert not raw[W18][HIRED["c"]].eq(9999).any(axis=None)
    assert int(raw[W21][HIRED["c"]].eq(9999).sum().sum()) == 35
    rows = _keyed(served[served.Derivation.str.contains(PAY, regex=False, na=False)])
    assert len(rows) == 17 and rows.PersonDays.notna().all()
    assert rows.Wage.isna().all()
    inputs = ll.Country("Senegal").derivation_inputs(PAY)
    assert set(inputs.index) == set(rows.index)
    cells = inputs[HIRED["c"]]
    assert int(cells.eq(9999).sum().sum()) == 35
    assert D.resolve_callable(D.records_for("Senegal")[PAY].function)(cells).isna().all()
    # the known part of the four totals that are not served
    known = cells.mask(cells.eq(9999)).sum(axis=1, min_count=1).dropna()
    assert sorted(known) == [0, 50000, 100000, 100000]


@pytest.mark.requires_s3
def test_days_fewer_than_workers_are_still_on_record(raw):
    """The counts CONTENTS.org records beside the ruling."""
    found = {}
    for wave, frame in raw.items():
        a, b = (frame[HIRED[x]].apply(pd.to_numeric).to_numpy() for x in "ab")
        both = ~np.isnan(a) & ~np.isnan(b)
        found[wave] = (int((both & (b < a)).sum()), int(both.sum()))
    assert found == {W18: (2503, 6555), W21: (1576, 4633)}


@pytest.mark.requires_s3
def test_the_9999_family_answer_is_missing_and_reachable(served, raw):
    phases = ("s16aq33b_", "s16aq35b_", "s16aq37b_")
    for wave, coded in ((W18, 0), (W21, 1)):
        days = raw[wave][[c for c in raw[wave] if c.startswith(phases)]]
        assert int(days.eq(9999).sum().sum()) == coded
    assert days.mask(days.eq(9999)).max().max() == 90
    rows = _keyed(served[served.Derivation.str.contains(DAYS, regex=False, na=False)])
    assert list(rows.index) == [(W21, "70006", "1_3", "family")]
    assert rows.PersonDays.isna().all() and rows.Derivation.tolist() == [DAYS]
    inputs = ll.Country("Senegal").derivation_inputs(DAYS)
    assert list(inputs.index) == list(rows.index)
    cells = inputs[[c for c in inputs if c.startswith(phases)]]
    assert cells.sum(axis=1).tolist() == [10059]
    assert D.resolve_callable(D.records_for("Senegal")[DAYS].function)(cells).isna().all()


@pytest.mark.requires_s3
@pytest.mark.parametrize("wave", [W18, W21])
def test_one_wave_is_a_slice_and_a_warm_read_agrees(served, wave):
    alone = ll.Country("Senegal").plot_labor(waves=[wave])      # warm: `served` built it
    whole = served[served.index.get_level_values("t") == wave]
    pd.testing.assert_frame_equal(alone, whole)
    summary = alone.attrs["derivations"]["Senegal"]
    served_keys = {k for k, entry in summary.items() if entry["rows"]}
    assert served_keys == {MDS, WTD} | ({PAY, DAYS} if wave == W21 else set())
    coded = alone.attrs.get("missing_codes", {}).get("Senegal", {}).get("cells", 0)
    assert coded == (36 if wave == W21 else 0)


@pytest.mark.requires_s3
def test_feature_serves_the_same_rows(served):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pooled = ll.Feature("plot_labor")(["Senegal"])
    cols = ["PersonDays", "Wage", "Derivation"]
    pd.testing.assert_frame_equal(_keyed(pooled)[cols], _keyed(served)[cols],
                                  check_index_type=False)


@pytest.mark.requires_s3
def test_each_labour_plot_is_a_listed_plot(served):
    plots = ll.Country("Senegal").plot_features().reset_index()
    listed = set(map(tuple, plots[["t", "i", "plot_id"]].to_numpy()))
    worked = set(map(tuple, served.reset_index()[["t", "i", "plot_id"]].drop_duplicates().to_numpy()))
    assert worked and worked <= listed

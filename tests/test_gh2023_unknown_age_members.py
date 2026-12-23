"""GH #2023: ``household_characteristics`` says whom it left out for want of an age.

The counts themselves never change.  Synthetic and data-free: an invented
roster is handed to the real Country and Feature methods.
"""
import json
import sys
import traceback
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import unknown_age_audit as U
from lsms_library.transformations import roster_to_characteristics

C = sys.modules["lsms_library.country"]
KEY = "unknown_age_members"
WAVES = ["2014-15", "2018-19"]

#: (wave, household, person, sex, age, months present)
PEOPLE = [
    # A: one adult with an age, one present member without (the issue's case).
    ("2014-15", "A", "1", "F", 30.0, 12.0),
    ("2014-15", "A", "2", "M", None, 12.0),
    # B: nobody can be counted, so the household is not served at all.
    ("2014-15", "B", "1", "M", None, 6.0),
    ("2014-15", "B", "2", None, None, 6.0),
    # C: the member without an age was away all year; the residence filter
    # leaves that person out, not the blank age.
    ("2014-15", "C", "1", "F", 40.0, 12.0),
    ("2014-15", "C", "2", "F", None, 0.0),
    ("2014-15", "C", "3", "F", None, None),
    # The other wave is complete; D's second member has an age and no sex.
    ("2018-19", "D", "1", "F", 25.0, 12.0),
    ("2018-19", "D", "2", None, 20.0, 12.0),
]
EXPECTED = {
    "2014-15": {"members": 5, "left_out": 3, "sex_unknown_too": 1,
                "households": 2, "households_not_served": 1},
}


def _roster(people=PEOPLE):
    df = pd.DataFrame(people, columns=["t", "i", "pid", "Sex", "Age", "MonthsSpent"])
    df["Sex"] = df["Sex"].astype("string")
    df["Age"] = pd.to_numeric(df["Age"]).astype("Float64")
    df["v"] = "V0"
    return df.set_index(["t", "v", "i", "pid"])


@pytest.fixture
def served(monkeypatch):
    state = {"Niger": _roster(), "Mali": _roster()}

    def aggregate(self, waves, name, **kwargs):
        assert name == "household_roster"
        df = state[self.name]
        if waves is not None:
            df = df[df.index.get_level_values("t").isin(waves)]
        return df.copy()

    monkeypatch.setattr(C.Country, "_aggregate_wave_data", aggregate)
    monkeypatch.delenv("LSMS_AGE_STRICT", raising=False)
    U._clear_unknown_age_reports()
    yield state
    U._clear_unknown_age_reports()


def _call(fn):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = fn()
    return out, [w for w in caught if issubclass(w.category, U.UnknownAgeWarning)]


def test_the_report_counts_them_and_changes_no_count(served):
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    pd.testing.assert_frame_equal(
        hc, roster_to_characteristics(_roster(), final_index=["t", "v", "i"]))
    assert hc.attrs[KEY] == {"Niger": EXPECTED}
    json.dumps(hc.attrs)                                   # to_parquet needs it
    assert set(hc.index.get_level_values("i")) == {"A", "C", "D"}
    assert len(caught) == 1
    text = str(caught[0].message)
    assert "2014-15: 3 in 2 household(s)" in text and "2018-19" not in text
    assert "1 of these households" in text


def test_the_reports_list_each_household(served):
    _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    [report] = U.unknown_age_reports(country="Niger")      # a repeat files nothing
    assert report["households"] == [{"t": "2014-15", "i": "A", "left_out": 1},
                                    {"t": "2014-15", "i": "B", "left_out": 2}]
    assert report["waves"] == EXPECTED
    assert U.unknown_age_reports(country="Mali") == []


def test_a_complete_wave_is_silent(served):
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(
        waves=["2018-19"]))
    assert caught == [] and U.unknown_age_reports() == []
    assert KEY not in hc.attrs


def test_age_cuts_do_not_change_the_report(served):
    hc, _ = _call(lambda: ll.Country("Niger").household_characteristics(
        waves=WAVES, age_cuts=(18,)))
    assert hc.attrs[KEY] == {"Niger": EXPECTED}


def test_feature_carries_every_countrys_counts(served):
    served["Mali"] = _roster(PEOPLE[:2])
    out, caught = _call(lambda: ll.Feature("household_characteristics")(["Niger", "Mali"]))
    assert out.attrs[KEY] == {"Niger": EXPECTED, "Mali": {"2014-15": {
        "members": 2, "left_out": 1, "sex_unknown_too": 0,
        "households": 1, "households_not_served": 0}}}
    assert sorted(str(w.message).split("/")[0] for w in caught) == ["Mali", "Niger"]


@pytest.mark.parametrize("value", ["1", "true", "YES"])
def test_the_lever_is_fatal_and_is_not_read_as_a_failed_build(served, monkeypatch, value):
    monkeypatch.setenv("LSMS_AGE_STRICT", value)
    with pytest.raises(U.UnknownAgeError):
        _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    hc, _ = _call(lambda: ll.Country("Niger").household_characteristics(waves=["2018-19"]))
    assert len(hc) == 1
    assert not issubclass(U.UnknownAgeError, (RuntimeError, ValueError, KeyError))


def test_the_other_levers_do_not_reach_it(served, monkeypatch):
    for name in ("LSMS_READ_STRICT", "LSMS_GRAIN_STRICT", "LSMS_QUANTITY_STRICT"):
        monkeypatch.setenv(name, "1")
    _, caught = _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    assert len(caught) == 1


PRIVATE = "household-77-private"


def _broken(members):
    raise KeyError(PRIVATE)


def test_a_count_that_cannot_be_made_says_so_and_does_not_break_the_read(
        served, monkeypatch):
    monkeypatch.setattr(U, "count_unknown_ages", _broken)
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    assert len(hc) == 3 and KEY not in hc.attrs and U.unknown_age_reports() == []
    [warned] = caught
    assert "could not run (KeyError)" in str(warned.message)
    assert PRIVATE not in str(warned.message)


def test_the_lever_refuses_a_table_whose_count_could_not_run(served, monkeypatch):
    monkeypatch.setattr(U, "count_unknown_ages", _broken)
    monkeypatch.setenv("LSMS_AGE_STRICT", "1")
    with pytest.raises(U.UnknownAgeError, match="could not run") as refused:
        _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    # Neither the error nor anything chained to it quotes the failure's text.
    assert refused.value.__cause__ is None and refused.value.__context__ is None
    assert PRIVATE not in "".join(traceback.TracebackException.from_exception(
        refused.value, capture_locals=True).format())
    # Nobody is left out for want of an age here, but nobody could check.
    with pytest.raises(U.UnknownAgeError, match="could not run"):
        _call(lambda: ll.Country("Niger").household_characteristics(waves=["2018-19"]))


def test_the_harness_marks_a_failed_count_as_failed_not_expected(served, monkeypatch):
    from bench.feature_audit import scan
    call = lambda: ll.Country("Niger").household_characteristics(waves=WAVES)
    find = lambda caught: scan._warnings_to_findings(
        "1a-sanity", "household_characteristics", caught, {}, country="Niger")
    [ran] = find(_call(call)[1])
    assert ran.check == KEY and ran.expected is True and ran.metrics == {}
    monkeypatch.setattr(U, "count_unknown_ages", _broken)
    [failed] = find(_call(call)[1])
    assert failed.check == KEY and failed.expected is False
    assert failed.metrics == {"audit_failed": True}
    assert "left out" not in failed.detail
    assert PRIVATE not in json.dumps(failed.to_record())


def test_the_warning_names_no_household(served):
    served["Niger"] = _roster([(t, f"{PRIVATE}-{i}", *rest) for t, i, *rest in PEOPLE])
    hc, [warned] = _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    assert PRIVATE not in str(warned.message) and PRIVATE not in json.dumps(hc.attrs)
    assert "cannot tell which" in str(warned.message)


def _by_attribute(country):
    return country.household_characteristics(waves=WAVES)


def _by_getattr(country):
    return getattr(country, "household_characteristics")(waves=WAVES)


@pytest.mark.parametrize("user", [_by_attribute, _by_getattr])
@pytest.mark.parametrize("fails", [False, True])
def test_the_warning_points_at_the_users_line(served, monkeypatch, user, fails):
    """The line itself: the frames above and below it are one line off or another file."""
    if fails:
        monkeypatch.setattr(U, "count_unknown_ages", _broken)
    _, [warned] = _call(lambda: user(ll.Country("Niger")))
    assert (warned.filename, warned.lineno) == (__file__, user.__code__.co_firstlineno + 1)


def test_a_failed_count_does_not_mark_the_next_call_on_the_same_object(served, monkeypatch):
    niger = ll.Country("Niger")
    with monkeypatch.context() as broken:
        broken.setattr(U, "count_unknown_ages", _broken)
        first, [failed] = _call(lambda: niger.household_characteristics(waves=WAVES))
    assert KEY not in first.attrs and "could not run" in str(failed.message)
    second, [warned] = _call(lambda: niger.household_characteristics(waves=WAVES))
    assert second.attrs[KEY] == {"Niger": EXPECTED}
    assert "could not run" not in str(warned.message)
    # Nor does a count carry over to a wave that leaves nobody out.
    third, caught = _call(lambda: niger.household_characteristics(waves=["2018-19"]))
    assert KEY not in third.attrs and caught == []


def test_one_object_carries_no_old_record_and_files_a_report_per_wave_set(served):
    served["Niger"] = _roster(PEOPLE + [("2018-19", "E", "1", "F", None, 12.0)])
    niger = ll.Country("Niger")
    first, _ = _call(lambda: niger.household_characteristics(waves=["2014-15"]))
    second, _ = _call(lambda: niger.household_characteristics(waves=["2018-19"]))
    assert list(first.attrs[KEY]["Niger"]) == ["2014-15"]
    assert list(second.attrs[KEY]["Niger"]) == ["2018-19"]
    assert [list(r["waves"]) for r in U.unknown_age_reports("Niger")] == [
        ["2014-15"], ["2018-19"]]


def test_the_market_route_reports_too(served, monkeypatch):
    monkeypatch.setattr(C.Country, "_add_market_index",
                        lambda self, df, column=None, table=None: df)
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(
        waves=WAVES, market="Region"))
    assert hc.attrs[KEY] == {"Niger": EXPECTED} and len(caught) == 1


def test_a_person_with_no_wave_is_counted_under_no_wave():
    counted = U.count_unknown_ages(
        _roster([(None, "A", "1", "F", None, 12.0)]).rename(columns=str.lower))
    assert counted["households"] == [{"t": "(no wave)", "i": "A", "left_out": 1}]
    assert counted["waves"]["(no wave)"]["left_out"] == 1


def test_a_member_with_an_age_and_no_sex_is_left_out_and_not_counted(served):
    """Pins the documented gap: the maintainer decides whether to count them."""
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(
        waves=["2018-19"]))
    assert hc["log HSize"].tolist() == [0.0]             # D has two members, one counted
    assert caught == [] and KEY not in hc.attrs

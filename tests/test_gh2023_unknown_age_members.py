"""GH #2023: ``household_characteristics`` says whom it left out for want of an age.

The counts themselves never change.  Synthetic and data-free: an invented
roster is handed to the real Country and Feature methods.
"""
import json
import sys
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
    "2018-19": {"members": 2, "left_out": 0, "sex_unknown_too": 0,
                "households": 0, "households_not_served": 0},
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


def test_a_complete_wave_is_silent_and_still_carries_its_zero(served):
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(
        waves=["2018-19"]))
    assert caught == [] and U.unknown_age_reports() == []
    assert hc.attrs[KEY] == {"Niger": {"2018-19": EXPECTED["2018-19"]}}
    json.dumps(hc.attrs)


def test_age_cuts_do_not_change_the_report(served):
    hc, _ = _call(lambda: ll.Country("Niger").household_characteristics(
        waves=WAVES, age_cuts=(18,)))
    assert hc.attrs[KEY] == {"Niger": EXPECTED}


def test_feature_carries_every_countrys_counts(served):
    served["Mali"] = _roster(PEOPLE[-2:])
    out, caught = _call(lambda: ll.Feature("household_characteristics")(["Niger", "Mali"]))
    assert out.attrs[KEY] == {"Niger": EXPECTED,
                              "Mali": {"2018-19": EXPECTED["2018-19"]}}
    assert len(caught) == 1 and str(caught[0].message).startswith("Niger/")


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


def test_a_count_that_cannot_be_made_says_so_and_does_not_break_the_read(
        served, monkeypatch):
    def broken(members):
        raise KeyError("no such level")
    monkeypatch.setattr(U, "count_unknown_ages", broken)
    hc, caught = _call(lambda: ll.Country("Niger").household_characteristics(waves=WAVES))
    assert len(hc) == 3 and KEY not in hc.attrs
    assert "could not run" in str(caught[0].message)

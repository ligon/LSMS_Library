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
    keys = {L.MEMBER_DAY_SUM, L.HIRE_GATE_ZERO, L.HIRE_GATE_OVERRULED}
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
    days, gate_zero, overruled = L.hire_gate_days(clamped, gate.eq(2), raw=raw)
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
    days, gate_zero, overruled = L.hire_gate_days(clamped, gate.eq(2), raw=raw)
    keys = L.derivation_keys(days.notna() & ~gate_zero, gate_zero, overruled)
    assert str(keys.dtype) == "string"
    expected = {
        "yes-days": L.MEMBER_DAY_SUM, "no-blank": L.HIRE_GATE_ZERO,
        "no-positive": f"{L.HIRE_GATE_OVERRULED}+{L.MEMBER_DAY_SUM}",
        "no-zeros": L.MEMBER_DAY_SUM, "no-zero-and-blank": L.MEMBER_DAY_SUM,
        "unanswered-days": L.MEMBER_DAY_SUM,
    }
    assert keys.dropna().to_dict() == expected
    # A served NA never carries a key: it would rescue the row from dropna(how='all').
    assert keys[days.isna()].isna().all()
    # The joined value is the canonical union, so _key_counts counts each part.
    assert D.union_keys([L.MEMBER_DAY_SUM, L.HIRE_GATE_OVERRULED]) == expected["no-positive"]


def test_member_day_sum_leaves_an_all_blank_row_blank():
    cells = pd.DataFrame({"a": [1, NAN, NAN, "3"], "b": [2, 0, NAN, NAN]})
    out = L.member_day_sum(cells)
    assert out.tolist()[:2] == [3.0, 0.0] and pd.isna(out.iloc[2]) and out.iloc[3] == 3.0


def test_the_dispatcher_names_the_country_module(monkeypatch):
    seen = []
    monkeypatch.setattr(D, "resolve_callable",
                        lambda spec: (seen.append(spec), lambda wave: wave)[1])
    assert L.plot_labor_inputs("Tanzania", "2020-21") == "2020-21"
    assert seen == ["lsms_library.countries.Tanzania._.tanzania:plot_labor_inputs"]

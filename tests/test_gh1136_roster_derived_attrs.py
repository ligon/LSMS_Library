"""GH #1136 (FIX-1): ``household_characteristics`` keeps the roster's records.

The roster-derived branch of ``Country.__getattr__`` builds the table with
``roster_to_characteristics`` and never calls ``_finalize_result``, so it
served ``attrs == {}``: the ``population``, ``sampling`` and ``recall``
records the roster carries were lost, and so was ``attrs['country']``, which
``demands.prepare_demand_inputs`` compares with ``food_expenditures``' (the
documented demand recipe raised "inputs must identify the same single
country").  The fix attaches each per-wave record from the derived frame's
own ``t`` and carries the roster's derivations summary.

Synthetic and data-free: an invented Niger roster (Niger's ``sampling.yml``
declares the ECVMA -> EHCVM ``redefined`` boundary at 2014-15 -> 2018-19) is
served through the ``assume_cache_fresh`` read gate, so the REAL
``_finalize_result`` runs on ``household_roster`` and the comparison is with
what the roster actually carries, not with a copy of Niger's config.
"""
import copy
import json
import sys
import warnings

import pandas as pd
import pytest

import lsms_library as ll

C = sys.modules["lsms_library.country"]
S = sys.modules["lsms_library.sampling"]
M = sys.modules["lsms_library.missing_codes"]

COUNTRY = "Niger"
WAVES = ["2014-15", "2018-19"]
DERIVATION = f"{COUNTRY}::household_roster::invented"

#: Carried ``attrs`` keys this table has no occasion to hold, each with its
#: reason.  Every other key in ``feature._CARRIED_ATTRS_KEYS``, and every key
#: the finalized roster carries, must arrive on ``household_characteristics``
#: equal to the roster's -- so a new carrier, or a new key ``_finalize_result``
#: writes, fails this file until the derived path attaches it or it is listed.
NOT_CARRIED = {
    "labels_unmatched": "the labels= pass-through report on a `j` level; this table has no `j`",
    "labels_ambiguous": "the labels= ambiguity report on a `j` level; this table has no `j`",
    "labels_collisions": (
        "the labels= crop-relabel merge record (GH #1964), attached only to "
        "crop_production and plot_inputs"),
    "unit_kg": "declared unit masses, attached only to crop_production and plot_inputs",
    "iu_coverage": "counts of converted acquisition reports, attached only to IU food totals",
    "period": "period= is refused on this table before anything is read",
    "conversion": (
        "the rate record belongs to converted monetary tables (GH #2221). "
        "Neither the roster nor household characteristics has monetary amounts"),
    "recall": "the record describes the food questions (recall.TABLES_WITH_RECORD)",
    "market_fallback": "written by market= (_add_market_index) after the derivation",
    "coordinates_withheld": (
        "written only on a table carrying Latitude and Longitude (GH #1943); "
        "the roster carries neither"),
    "crop_disposition_valuation": (
        "counts of a crop_disposition(valuation=) call (GH #2015), attached only "
        "to that table"),
    "crop_disposition_uses": (
        "the uses each wave's crop-disposition section asks (GH #2264), attached "
        "only to crop_disposition"),
    "consumption_harmonised": (
        "the report of consumption(harmonised=True) (GH #2212), written only "
        "on the consumption table; the roster is never harmonised"),
    "farm_participation": (
        "screen-question counts, attached only when the table served is "
        "farm_participation (GH #2211)"),
    "unknown_age_members": (
        "members this table leaves out for want of an age (GH #2023), counted "
        "while it is derived; the roster leaves nobody out"),
    # GH #2084, ruling Q-2084r-F (2026-12-21): the valuation= records of the
    # derived food tables.
    "valuation_sources": "written by food valuation= only; the roster has no valuation",
    "valuation_withheld_candidates": (
        "written by food valuation= only; the roster has no valuation"),
    "valuation_prior_donors": "written by food valuation= only; the roster has no valuation",
    "crop_expenditures": "counts by step and note (GH #2395), attached only to that table",
    "fies_coverage": (
        "FIES answered-item coverage counts (GH #2075), attached only to food_security"),
}


def _sources(waves=WAVES, sexless=(), derivation=False):
    """Invented roster, sample, market lookup and food_acquired for *waves*.

    A wave in *sexless* has no member with a recorded ``Sex``, so it is in the
    roster and absent from ``household_characteristics``.  With *derivation*,
    each wave's first person carries the invented key :data:`DERIVATION` in
    the roster's (declared, optional) ``Derivation`` column.
    """
    rk, rr, sk, sr, fk, fr, lk = [], [], [], [], [], [], []
    for k, w in enumerate(waves):
        sex = (pd.NA, pd.NA, pd.NA) if w in sexless else ("F", "M", "M")
        rk += [(w, f"HH{k}A", "1"), (w, f"HH{k}A", "2"), (w, f"HH{k}B", "1")]
        rr += [(sex[0], 30.0, 12.0), (sex[1], 5.0, 12.0), (sex[2], 40.0, 12.0)]
        for h in (f"HH{k}A", f"HH{k}B"):
            sk.append((h, w))
            sr.append((f"V{k}", 1.0, 1.0, "Niamey"))
            for j in ("Mil", "Riz"):
                fk.append((w, f"V{k}", h, j, "Kg", "purchased"))
                fr.append((2.0, 500.0))
        lk.append((w, f"V{k}", "Niamey"))
    roster = pd.DataFrame(rr, columns=["Sex", "Age", "MonthsSpent"],
                          index=pd.MultiIndex.from_tuples(rk, names=["t", "i", "pid"]))
    if derivation:
        roster["Derivation"] = pd.array(
            [DERIVATION if n % 3 == 0 else pd.NA for n in range(len(roster))],
            dtype="string")
    return {
        "household_roster": roster,
        "sample": pd.DataFrame(
            sr, columns=["v", "weight", "panel_weight", "Region"],
            index=pd.MultiIndex.from_tuples(sk, names=["i", "t"])),
        "food_acquired": pd.DataFrame(
            fr, columns=["Quantity", "Expenditure"],
            index=pd.MultiIndex.from_tuples(
                fk, names=["t", "v", "i", "j", "u", "s"])),
        "_market": pd.DataFrame(lk, columns=["t", "v", "m"]),
    }


@pytest.fixture
def served(monkeypatch):
    """Serve invented source tables through the assumed-fresh read gate."""
    state = {"src": _sources()}
    original = C.Country._read_assumed_fresh_cache

    def read(self, method_name, waves):
        src = state["src"]
        if self.name == COUNTRY and method_name in src:
            # GH #1983: what the real gate's stamp replay files for this call.
            for report in state.get("codes", {}).get(method_name, ()):
                M.file_report(dict(report), emit=False)
            df = src[method_name].copy()
            if waves is not None:
                df = df[df.index.get_level_values("t").isin(waves)]
            return df
        return original(self, method_name, waves)

    monkeypatch.setattr(C.Country, "_read_assumed_fresh_cache", read)
    monkeypatch.setattr(C.Country, "_market_lookup",
                        lambda self, column="Region": state["src"]["_market"].copy())
    S._clear_sampling_reports()
    M._clear_missing_code_reports()
    yield state
    S._clear_sampling_reports()
    M._clear_missing_code_reports()


#: An invented missing-code report (GH #1983) for the roster's source read.
CODE_REPORT = {"country": COUNTRY, "table": "household_roster", "wave": WAVES[0],
               "file": f"{WAVES[0]}/Data/invented.dta", "variable": "age",
               "code": 99, "meanings": ["missing"], "tier": "A", "cells": 3,
               "site": "decode"}


def _call(fn):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = fn()
    return out, [w for w in caught if issubclass(w.category, S.ClusterIdentityWarning)]


def _waves_named(attrs, key):
    return sorted((attrs.get(key) or {}).get(COUNTRY, {}))


def test_two_waves_carry_what_the_roster_carries(served):
    """Every carried key, and every key the finalized roster carries."""
    from lsms_library.feature import _CARRIED_ATTRS_KEYS
    served["src"] = _sources(derivation=True)
    # GH #1983: an invented decode, replayed by the roster's read.
    served["codes"] = {"household_roster": [CODE_REPORT]}
    roster, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=WAVES))
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    # Non-vacuity: the roster really carries a curated sampling record and the
    # invented derivation here.
    assert _waves_named(roster.attrs, "sampling") == WAVES
    assert DERIVATION in roster.attrs["derivations"][COUNTRY]
    assert len(hc) == 4
    for key, reason in NOT_CARRIED.items():
        assert key in _CARRIED_ATTRS_KEYS, f"stale exclusion {key!r}: no such carrier"
        assert key not in roster.attrs and key not in hc.attrs, (key, reason)
    for key in sorted((set(_CARRIED_ATTRS_KEYS) | set(roster.attrs)) - set(NOT_CARRIED)):
        assert key in roster.attrs, (
            f"{key!r}: the roster carries nothing to compare; attach it on the "
            "roster-derived path or list it in NOT_CARRIED with a reason")
        assert hc.attrs.get(key) == roster.attrs[key], key
    assert hc.attrs["country"] == COUNTRY
    assert hc.attrs["sampling_resolution"] == {COUNTRY: "exact"}


def test_an_uncurated_first_wave_alone_resolves_exact(served, monkeypatch):
    """Burkina Faso's ``waves=['2014']`` shape (GH #793 red team r1): a curated
    country leaves its first wave uncurated, and a one-wave frame of it must
    resolve ``exact`` with an ``unrecorded`` placeholder, not fall back to every
    OTHER wave's record.  That needs ``known_waves``.  Niger's own records
    minus its first wave stand in for Burkina's, so the test does not depend on
    Burkina 2014 staying uncurated."""
    real = S.sampling_records(COUNTRY)
    first = ll.Country(COUNTRY).waves[0]
    assert first in real and len(real) > 1, "the stand-in needs a curated first wave to drop"
    recs = {w: r for w, r in real.items() if w != first}
    monkeypatch.setattr(S, "sampling_records", lambda c: recs if c == COUNTRY else {})
    monkeypatch.setattr(C, "sampling_records", lambda c: recs if c == COUNTRY else {})
    served["src"] = _sources(waves=[first])
    roster, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=[first]))
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=[first]))
    assert roster.attrs["sampling_resolution"] == {COUNTRY: "exact"}
    assert hc.attrs["sampling_resolution"] == {COUNTRY: "exact"}
    assert _waves_named(hc.attrs, "sampling") == [first]
    assert hc.attrs["sampling"] == roster.attrs["sampling"]


def test_the_records_survive_json_deepcopy_and_parquet(served, tmp_path):
    """New for this table: its attrs used to be empty.  pandas writes attrs
    through json on to_parquet and deep-copies them on propagation."""
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    json.dumps(hc.attrs)
    assert copy.deepcopy(hc).attrs == hc.attrs
    path = tmp_path / "hc.parquet"
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        hc.to_parquet(path)
    back = pd.read_parquet(path)
    assert _waves_named(back.attrs, "sampling") == WAVES
    assert back.attrs["population"] == json.loads(json.dumps(hc.attrs["population"]))


def test_a_wave_subset_names_only_its_wave(served):
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(
        waves=["2018-19"]))
    for key in ("population", "sampling"):
        assert _waves_named(hc.attrs, key) == ["2018-19"], key


def test_a_wave_lost_in_derivation_is_not_named(served):
    """Attached from the derived frame's ``t``, not copied from the roster."""
    served["src"] = _sources(sexless={"2014-15"})
    roster, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=WAVES))
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    assert _waves_named(roster.attrs, "sampling") == WAVES
    assert set(hc.index.get_level_values("t")) == {"2018-19"}
    for key in ("population", "sampling"):
        assert _waves_named(hc.attrs, key) == ["2018-19"], key


def test_an_uncurated_country_gets_no_sampling_record(served, monkeypatch):
    """Absence is silence, as on every finalized table."""
    monkeypatch.setattr(S, "sampling_records", lambda country: {})
    monkeypatch.setattr(C, "sampling_records", lambda country: {})
    hc, caught = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    assert "sampling" not in hc.attrs and "sampling_resolution" not in hc.attrs
    assert _waves_named(hc.attrs, "population") == WAVES
    assert caught == []


def test_market_keeps_the_records_and_the_demand_adapter_accepts_both(served):
    from lsms_library.demands import prepare_demand_inputs
    c = ll.Country(COUNTRY)
    d, _ = _call(lambda: c.household_characteristics(waves=WAVES, market="Region"))
    x, _ = _call(lambda: c.food_expenditures(waves=WAVES, market="Region"))
    assert "m" in d.index.names
    assert _waves_named(d.attrs, "sampling") == WAVES
    assert d.attrs["country"] == x.attrs["country"] == COUNTRY
    y, d2 = prepare_demand_inputs(x, d)   # raised "same single country" before
    assert len(y) == 8 and len(d2) == 4   # 4 households x 2 foods


def test_feature_carries_the_records(served):
    out, _ = _call(lambda: ll.Feature("household_characteristics")([COUNTRY]))
    assert _waves_named(out.attrs, "sampling") == WAVES
    assert _waves_named(out.attrs, "population") == WAVES


def test_site_c_still_reports_once_per_call(served):
    """Only the roster's own audit reports; the fix adds no second check."""
    _, caught = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    assert len(caught) == 1, [str(w.message)[:200] for w in caught]
    assert "2014-15 -> 2018-19" in str(caught[0].message)


def test_the_roster_derivations_summary_is_carried(monkeypatch):
    """This table has no Derivation column to count; it carries the roster's,
    which names the table it counted."""
    roster = _sources()["household_roster"]
    roster = roster.assign(v="V0").set_index("v", append=True).reorder_levels(
        ["t", "v", "i", "pid"])
    summary = {COUNTRY: {"Niger::household_roster::invented": {
        "rows": 2, "columns": ["MonthsSpent"], "in": "household_roster"}}}
    roster.attrs = {"derivations": summary}

    def aggregate(self, waves, name, **kwargs):
        assert name == "household_roster"
        return roster.copy()

    monkeypatch.setattr(C.Country, "_aggregate_wave_data", aggregate)
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    assert hc.attrs["derivations"] == summary
    assert _waves_named(hc.attrs, "population") == WAVES


def test_a_frame_summarises_its_own_call_not_the_process(served):
    """GH #1983 (decision 2026-12-18): ``attrs['missing_codes']`` describes
    the reads of the call that served the frame.  A report filed earlier in
    the process, by another call, must not reach it -- in either table."""
    served["src"] = _sources()
    M.file_report(dict(CODE_REPORT, cells=1000), emit=False)   # an earlier read
    roster, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=WAVES))
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    assert M.ATTRS_KEY not in roster.attrs and M.ATTRS_KEY not in hc.attrs
    # The call's own replay counts, once, and a repeat call is the same.
    served["codes"] = {"household_roster": [CODE_REPORT]}
    first, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=WAVES))
    again, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=WAVES))
    assert first.attrs[M.ATTRS_KEY] == again.attrs[M.ATTRS_KEY]
    assert first.attrs[M.ATTRS_KEY][COUNTRY]["cells"] == 3

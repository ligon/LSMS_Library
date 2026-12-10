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

COUNTRY = "Niger"
WAVES = ["2014-15", "2018-19"]
RECORDS = ("population", "population_resolution", "sampling",
           "sampling_resolution", "recall", "country")


def _sources(waves=WAVES, sexless=()):
    """Invented roster, sample, market lookup and food_acquired for *waves*.

    A wave in *sexless* has no member with a recorded ``Sex``, so it is in the
    roster and absent from ``household_characteristics``.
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
    return {
        "household_roster": pd.DataFrame(
            rr, columns=["Sex", "Age", "MonthsSpent"],
            index=pd.MultiIndex.from_tuples(rk, names=["t", "i", "pid"])),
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
            df = src[method_name].copy()
            if waves is not None:
                df = df[df.index.get_level_values("t").isin(waves)]
            return df
        return original(self, method_name, waves)

    monkeypatch.setattr(C.Country, "_read_assumed_fresh_cache", read)
    monkeypatch.setattr(C.Country, "_market_lookup",
                        lambda self, column="Region": state["src"]["_market"].copy())
    S._clear_sampling_reports()
    yield state
    S._clear_sampling_reports()


def _call(fn):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        out = fn()
    return out, [w for w in caught if issubclass(w.category, S.ClusterIdentityWarning)]


def _waves_named(attrs, key):
    return sorted((attrs.get(key) or {}).get(COUNTRY, {}))


def test_two_waves_carry_what_the_roster_carries(served):
    roster, _ = _call(lambda: ll.Country(COUNTRY).household_roster(waves=WAVES))
    hc, _ = _call(lambda: ll.Country(COUNTRY).household_characteristics(waves=WAVES))
    # Non-vacuity: the roster really carries a curated sampling record here.
    assert _waves_named(roster.attrs, "sampling") == WAVES
    assert len(hc) == 4
    for key in RECORDS:
        assert hc.attrs.get(key) == roster.attrs.get(key), key
    assert hc.attrs["country"] == COUNTRY
    assert hc.attrs["sampling_resolution"] == {COUNTRY: "exact"}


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
    for key in ("population", "sampling", "recall"):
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

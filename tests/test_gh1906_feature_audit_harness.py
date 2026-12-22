"""Source-free tests for the GH #1906 Feature-audit harness gaps.

Invented countries, tables and frames throughout; nothing reads a Country
build or a cached parquet.
"""
from __future__ import annotations

import json
from types import SimpleNamespace
import warnings

import pandas as pd
import pytest

from bench.feature_audit import cluster, scan


# ---------------------------------------------------------------------------
# Item 1 -- country attribution of runtime warnings
# ---------------------------------------------------------------------------

_CANDIDATES = ["Ethiopia", "EthiopiaRHS", "Tanzania", "Tanzania_Kegera",
               "Serbia", "Serbia and Montenegro", "Albania"]


@pytest.mark.parametrize("msg,expected", [
    # The audit sites and the v-join begin `Country/table` or `Country:`.
    ("Ethiopia/sample: required declared column 'Rural' is 100% NULL", "Ethiopia"),
    ("EthiopiaRHS/sample: required declared column 'Rural' is 100% NULL", "EthiopiaRHS"),
    ("Tanzania_Kegera/household_roster(market='Region'): 3 of 9 row(s)", "Tanzania_Kegera"),
    ("Tanzania: served without `v`: sample() has no `v` column.", "Tanzania"),
    ("Serbia and Montenegro/housing/2003: declared index (t, i) is NOT UNIQUE.",
     "Serbia and Montenegro"),
    ("Serbia/housing: declared index (t, i) is NOT UNIQUE.", "Serbia"),
    # Feature.__call__'s per-country catch and kwarg filter.
    ("Failed to load shocks for Ethiopia: TypeError: boom", "Ethiopia"),
    ("Failed to load shocks for EthiopiaRHS: TypeError: boom", "EthiopiaRHS"),
    ("No data for shocks in Tanzania", "Tanzania"),
    ("No data for shocks in Tanzania_Kegera", "Tanzania_Kegera"),
    ("shocks: Serbia's method does not accept 'units'; ignored for this country",
     "Serbia"),
    # A wave-qualified name after a space (Wave.grab_data's scheme warning).
    ("Data scheme does not contain cluster_features for Albania/2008", "Albania"),
    ("Data scheme does not contain cluster_features for EthiopiaRHS/2011", "EthiopiaRHS"),
    # A path naming the country directory.
    ("Makefile not found in /x/lsms_library/countries/Albania/_. Unable to generate",
     "Albania"),
    # Cross-country warnings name no single country.
    ("household_roster: this result pools 2 materially different population "
     "universes", None),
    ("food_prices: labels='Aggregate' unavailable for 2 country(ies) "
     "['Ethiopia', 'Tanzania']", None),
    # Two countries named -> ambiguous, never guessed.
    ("Ethiopia/sample: see also Failed to load x for Tanzania: y", None),
    # A country name inside prose is not an anchor.
    ("an Albania-like survey layout", None),
])
def test_attribute_country_is_delimiter_anchored(msg, expected):
    assert scan._attribute_country(msg, _CANDIDATES) == expected


def test_attribution_needs_candidates():
    assert scan._attribute_country("Albania/sample: x", None) is None
    assert scan._attribute_country("Albania/sample: x", []) is None
    assert scan._attribute_country("Albania/sample: x", ["Benin"]) is None


@pytest.fixture
def three_phase(monkeypatch):
    """Patch the build so every phase emits the same warnings."""
    frame = pd.DataFrame({"Quantity": [1.0]})
    messages = [
        "Invented/sample: required declared column 'Rural' is 100% NULL",
        "Makefile not found in /x/countries/Invented/_. Unable to generate",
        "Failed to load shocks for Other: KeyError: 'x'",
        "shocks: this result pools 2 materially different population universes",
    ]

    def build(*args, **kwargs):
        for m in messages:
            warnings.warn(m, UserWarning)
        return frame

    monkeypatch.setattr(scan.ll, "Country", lambda name: name)
    monkeypatch.setattr(scan, "load_feature", build)
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    monkeypatch.setattr(scan, "is_this_feature_sane",
                        lambda *a, **kw: SimpleNamespace(checks=[]))
    monkeypatch.setattr(scan, "_null_read_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_scale_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_assembly_invariants", lambda *a, **kw: [])
    return messages


def test_phase_1a_attributes_every_warning_to_the_built_country(three_phase):
    findings, _, _ = scan._scan_one_country("shocks", "Invented")
    runtime = [f for f in findings if f.check == "runtime_warning"]
    assert len(runtime) == len(three_phase)
    # Even a message naming another country: the build was Invented's.
    assert {f.country for f in runtime} == {"Invented"}
    assert {f.fingerprint for f in runtime} == {"shocks|Invented||runtime_warning"}


@pytest.mark.parametrize("phase", ["1b", "2"])
def test_assembly_phases_attribute_only_what_the_message_names(three_phase, phase):
    countries = ["Invented", "Other"]
    if phase == "1b":
        findings, _ = scan.phase1b_assembly("shocks", countries, {})
    else:
        findings = scan._scan_one_kwarg("shocks", countries, {"market": "Region"},
                                        {}, {}, None, {})
    runtime = [f for f in findings if f.check == "runtime_warning"]
    assert [f.country for f in runtime] == ["Invented", "Invented", "Other", None]
    records = [f.to_record() for f in runtime]
    clustered = cluster.cluster(records)
    # Attributed records feed cluster.py's country set, so country names in
    # the detail normalise to <C> and the same cause clusters across countries.
    assert {c for g in clustered for c in g["countries"]} == {"Invented", "Other"}


# ---------------------------------------------------------------------------
# Item 2 -- `v` joined from sample() is not an "extra" index level
# ---------------------------------------------------------------------------

def _roster(levels):
    keys = [tuple(f"{lvl}{k}" for lvl in levels) for k in range(2)]
    return pd.DataFrame({"Age": [30.0, 40.0]},
                        index=pd.MultiIndex.from_tuples(keys, names=levels))


@pytest.fixture
def invented_scheme(monkeypatch, tmp_path):
    """Point the real diagnostics checks at an invented data_scheme, and the
    L2-country parquet at a path in tmp_path (absent unless a test writes it)."""
    cache = tmp_path / "var" / "invented.parquet"
    monkeypatch.setattr(scan, "_l2_cache_path", lambda country, feature: cache)

    def install(scheme, no_join=frozenset({"shocks"}), cached_levels=None):
        monkeypatch.setattr(scan.diagnostics, "_load_scheme", lambda country: scheme)
        monkeypatch.setattr(scan._country_module, "_no_v_join_tables", lambda: no_join)
        if cached_levels is not None:      # what the build wrote, before finalize
            cache.parent.mkdir(parents=True, exist_ok=True)
            _roster(cached_levels).to_parquet(cache)
    return install


def _sanity_findings(monkeypatch, frame, feature, check="index_levels_match_scheme"):
    monkeypatch.setattr(scan.ll, "Country", lambda name: name)
    monkeypatch.setattr(scan, "load_feature", lambda c, f: frame)
    monkeypatch.setattr(scan, "_null_read_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_scale_findings", lambda *a: [])
    findings, _, rows = scan._scan_one_country(feature, "Invented")
    assert rows.raw == len(frame)
    return [f for f in findings if f.check == check]


_HH = {"index": ["t", "i", "pid"], "columns": {"Age": "float"}, "optional": set()}


@pytest.mark.parametrize("cached_levels,v_source", [
    (["i", "t", "pid"], "joined"),        # the parquet has no v: _finalize_result joined it
    (None, "unverified"),                 # no parquet to look at: gate alone, said so
])
def test_joined_v_alone_is_an_info_record_not_a_warning(
        monkeypatch, invented_scheme, cached_levels, v_source):
    invented_scheme({"household_roster": _HH, "sample": {"index": ["t", "i"]}},
                    cached_levels=cached_levels)
    frame = _roster(["i", "t", "v", "pid"])
    # The real diagnostics check still warns; the harness re-grades it.
    raw = scan.diagnostics._check_index_levels(
        frame, scan.diagnostics._load_scheme("Invented"), "household_roster")
    assert raw.status == "warn" and "['v']" in raw.message
    assert _sanity_findings(monkeypatch, frame, "household_roster") == []
    info, = _sanity_findings(monkeypatch, frame, "household_roster", "index_levels_v_joined")
    assert (info.status, info.severity) == ("pass", None)
    assert info.metrics == {"v_source": v_source}


def test_v_baked_into_the_cached_parquet_still_warns(monkeypatch, invented_scheme):
    invented_scheme({"household_roster": _HH, "sample": {"index": ["t", "i"]}},
                    cached_levels=["i", "t", "v", "pid"])
    frame = _roster(["i", "t", "v", "pid"])
    found, = _sanity_findings(monkeypatch, frame, "household_roster")
    assert found.status == "warn" and found.metrics == {"v_source": "cached"}
    assert "['v']" in found.detail and "baked in" in found.detail
    assert _sanity_findings(monkeypatch, frame, "household_roster",
                            "index_levels_v_joined") == []


def test_another_extra_level_still_warns_without_v(monkeypatch, invented_scheme):
    invented_scheme({"household_roster": _HH, "sample": {"index": ["t", "i"]}},
                    cached_levels=["i", "t", "pid", "visit"])
    found, = _sanity_findings(monkeypatch, _roster(["i", "t", "v", "pid", "visit"]),
                              "household_roster")
    assert found.status == "warn"
    assert found.metrics == {"extra": ["visit"], "v_joined": True, "v_source": "joined"}
    assert "['visit']" in found.detail and "`v` excused" in found.detail


@pytest.mark.parametrize("scheme,no_join,feature,levels", [
    # No sample declared: the framework never joins v, so a v was baked in.
    ({"household_roster": _HH}, frozenset(), "household_roster", ["i", "t", "v", "pid"]),
    # A table exempt from the join (index_info without v / skip_extra).
    ({"shocks": {"index": ["t", "i", "Shock"]}, "sample": {}},
     frozenset({"shocks"}), "shocks", ["i", "t", "v", "Shock"]),
    # No `i` in the frame: the join cannot have run.
    ({"plot_x": {"index": ["t", "plot_id"]}, "sample": {}},
     frozenset(), "plot_x", ["t", "v", "plot_id"]),
])
def test_v_the_framework_would_not_join_still_warns(
        monkeypatch, invented_scheme, scheme, no_join, feature, levels):
    invented_scheme(scheme, no_join)
    found, = _sanity_findings(monkeypatch, _roster(levels), feature)
    assert found.status == "warn" and "'v'" in found.detail
    assert found.metrics == {}


def test_missing_declared_level_is_untouched(monkeypatch, invented_scheme):
    invented_scheme({"household_roster": _HH, "sample": {}})
    found, = _sanity_findings(monkeypatch, _roster(["i", "t", "v"]), "household_roster")
    assert found.status == "fail" and "Missing declared levels ['pid']" in found.detail


# ---------------------------------------------------------------------------
# Item 3 -- Site I, Site C and grain ledgers, drained and typed
# ---------------------------------------------------------------------------

_PRIVATE = "invented-private-hh"          # stands in for a survey row identity


@pytest.fixture
def fresh_ledgers(monkeypatch):
    """Empty process-wide ledgers, swapped in (never cleared) so nothing from
    another test leaks in or out under --dist=loadfile."""
    from lsms_library import country as c, null_index_audit as nia, sampling as s
    index_ledger: dict = {}
    monkeypatch.setattr(nia, "_NULL_INDEX_LEDGER", index_ledger)
    monkeypatch.setattr(c, "_NULL_INDEX_LEDGER", index_ledger)   # market-index files here
    monkeypatch.setattr(c, "_GRAIN_LEDGER", {})
    monkeypatch.setattr(s, "_CLUSTER_LEDGER", {})
    return SimpleNamespace(country=c, nia=nia, sampling=s)


def _nan_key_frame():
    idx = pd.MultiIndex.from_tuples(
        [("2020", "a"), ("2020", None), ("2021", None)], names=["t", "i"])
    return pd.DataFrame({"x": [1.0, 2.0, 3.0]}, index=idx)


def _conflicting_frame():
    idx = pd.MultiIndex.from_tuples(
        [("2020", f"{_PRIVATE}-1"), ("2020", f"{_PRIVATE}-1"), ("2020", f"{_PRIVATE}-2")],
        names=["t", "i"])
    return pd.DataFrame({"Region": ["North", "South", "East"]}, index=idx)


def _cluster_report(country, table):
    return {
        "country": country, "table": table, "waves": ["2008", "2010"],
        "boundaries": [{
            "from": "2008", "to": "2010", "cluster_id_continuity": "wave-scoped",
            "household_continuity": "panel", "source_type": "local-documentation",
            "confidence": "high", "locator": f"{_PRIVATE} locator",
            "note": f"{_PRIVATE} curated note. More.", "in_frame": True,
            "measurement": {"clusters_renumbered": 3, "linked_households": 40,
                            "households_changed": 12, "note": f"{_PRIVATE}",
                            "source_type": "derived-from-data", "confidence": "high"},
        }],
    }


def _file_everything(lib, country, table):
    """File one report of each kind through the library's own functions."""
    from lsms_library import build_transforms
    lib.nia.check_index_levels(_nan_key_frame(), ["t", "i"],
                               country=country, table=table)
    build_transforms.reduce_to_agreed(_conflicting_frame(), on_conflict="na",
                                      country=country, table=table, wave="2020")
    blanked = lib.country.grain_reports(country, table)[-1]
    # A warm read replays the stamped report as a GrainCollapseWarning whose
    # text carries the examples.
    lib.country._replay_grain_audit([blanked], country, table)
    collapse = lib.country._audit_index_collapse(_conflicting_frame(), ["t", "i"])
    collapse.update(country=country, table=table, wave="2020",
                    site="_normalize_dataframe_index")
    lib.country._record_grain_report(collapse)
    lib.sampling.check_cluster_identity(
        pd.DataFrame({"v": ["1", "2"]}, index=pd.Index(["2008", "2010"], name="t")),
        country=country, table=table, waves=["2008", "2010"])


def test_phase_1a_types_the_warnings_and_drains_the_reports(monkeypatch, fresh_ledgers):
    monkeypatch.setattr(fresh_ledgers.sampling, "audit_cluster_identity",
                        lambda df, *, country, table, waves: _cluster_report(country, table))
    frame = pd.DataFrame({"x": [1.0]})

    def build(*args):
        _file_everything(fresh_ledgers, "Invented", "shocks")
        return frame

    monkeypatch.setattr(scan.ll, "Country", lambda name: name)
    monkeypatch.setattr(scan, "load_feature", build)
    monkeypatch.setattr(scan, "is_this_feature_sane",
                        lambda *a, **kw: SimpleNamespace(checks=[]))
    monkeypatch.setattr(scan, "_null_read_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_scale_findings", lambda *a: [])
    findings, _, _ = scan._scan_one_country("shocks", "Invented")
    by_check = {}
    for f in findings:
        by_check.setdefault(f.check, []).append(f)

    # Warnings: typed, fixed detail, never runtime_warning.
    assert "runtime_warning" not in by_check
    assert [f.severity for f in by_check["null_index_key"]] == ["C"]
    # GH #2039: the blanked cell is graded by its report's kind, cold and
    # replayed alike; only the Site 1 collapse is grain_collapse B.
    assert [f.severity for f in by_check["grain_conflict"]] == ["C", "C"]  # cold + replay
    assert [f.severity for f in by_check["grain_collapse"]] == ["B"]  # Site 1
    assert [f.severity for f in by_check["cluster_identity"]] == ["C"]
    # reduce_to_agreed's own message does not open with `Country/table`; the
    # cold finding takes its table from the report the build filed.
    tables = {"null_index_key": "shocks", "grain_conflict": "shocks",
              "grain_collapse": "shocks", "cluster_identity": "shocks"}
    for check, table in tables.items():
        for f in by_check[check]:
            kind = {"kind": "cells_blanked"} if check == "grain_conflict" else {}
            assert f.country == "Invented" and f.metrics == {"table": table} | kind
            assert f.detail == next(d for _, c, _, d in scan._LEDGER_WARNING_TAXONOMY
                                    if c == check)

    # Reports: one record per filed report, whitelisted metrics.
    index_report, = by_check["null_index_report"]
    assert index_report.metrics["levels"] == [
        {"level": "i", "n_nan": 2, "waves": {"2020": 1, "2021": 1}, "households": None}]
    assert index_report.metrics["rows"] == 3 and index_report.severity == "C"
    assert "carried 2 NaN key(s) in 2 wave(s)" in index_report.detail

    blanked = {f.metrics["from_cache"]: f for f in by_check["grain_conflict_report"]}
    assert set(blanked) == {False, True}               # cold and replayed copies
    assert {f.severity for f in blanked.values()} == {"C"}
    assert blanked[True].metrics["cells_blanked"] == 1
    assert blanked[True].metrics["columns"] == {"Region": 1}
    collapsed, = by_check["grain_report"]
    assert collapsed.metrics["kind"] is None
    assert collapsed.metrics["destroyed"] == 1 and collapsed.metrics["wave"] == "2020"
    assert collapsed.severity == "B" and "destroyed 1 of 3 row(s)" in collapsed.detail

    cluster_rec, = by_check["cluster_identity_report"]
    b, = cluster_rec.metrics["boundaries"]
    assert (b["from"], b["to"], b["cluster_id_continuity"]) == ("2008", "2010", "wave-scoped")
    assert b["measurement"]["clusters_renumbered"] == 3
    assert "note" not in b and "locator" not in b and "note" not in b["measurement"]

    # The ledgers still hold the identities; nothing written out does.
    assert any(_PRIVATE in repr(r) for r in fresh_ledgers.country.grain_reports())
    records = [f.to_record() for f in findings]
    packed = json.dumps([records, cluster.cluster(records)])
    assert _PRIVATE not in packed


def test_drains_return_nothing_for_an_unknown_cell(fresh_ledgers):
    _file_everything_without_site_c(fresh_ledgers, "Invented", "shocks")
    assert scan._ledger_findings("1a-sanity", "shocks", country="Other") == []
    assert scan._ledger_findings("1a-sanity", "assets", country="Invented") == []
    assert scan._ledger_findings("1a-sanity", "shocks", country=None) == []
    # Phase 1a never drains the assembly-only sites ...
    assert {f.check for f in scan._ledger_findings("1a-sanity", "shocks",
                                                   country="Invented")} == {
        "null_index_report", "grain_report"}


def _file_everything_without_site_c(lib, country, table):
    collapse = lib.country._audit_index_collapse(_conflicting_frame(), ["t", "i"])
    collapse.update(country=country, table=table, site="_normalize_dataframe_index")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        lib.nia.check_index_levels(_nan_key_frame(), ["t", "i"], country=country,
                                   table=table)
        lib.country._record_grain_report(collapse)


def _market_and_feature_reports(lib, country, table):
    """The two assembly-only sites, through the library's own code."""
    flat = pd.DataFrame({"i": ["h1", "h2", "h3"], "t": ["2020", "2020", "2021"]})
    unlabelled = pd.Series([True, False, True])
    lib.country.Country._report_unlabelled_markets(
        SimpleNamespace(name=country), flat, unlabelled, column="Region", table=table)
    feature_level = lib.country._audit_index_collapse(_conflicting_frame(), ["t", "i"])
    feature_level.update(country=country, table=table, wave=None,
                         site="Feature._harmonize_country_frame", additive=False)
    lib.country._record_grain_report(feature_level)


def test_assembly_drains_only_new_assembly_site_reports(fresh_ledgers):
    lib = fresh_ledgers
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        _file_everything_without_site_c(lib, "Invented", "household_roster")
        snapshot = scan._ledger_snapshot()
        _market_and_feature_reports(lib, "Invented", "household_roster")
        # Per-country reports re-filed by the assembly's warm reads are not
        # assembly findings: they were drained in 1a.
        _file_everything_without_site_c(lib, "Invented", "household_roster")
    found = scan._ledger_findings("2-kwargs", "household_roster", snapshot=snapshot,
                                  kwargs={"market": "Region"})
    by_site = {f.metrics["site"]: f for f in found}
    assert set(by_site) == {"market-index", "Feature._harmonize_country_frame"}
    market = by_site["market-index"]
    assert market.check == "null_index_report" and market.country == "Invented"
    assert market.kwargs == {"market": "Region"}
    assert market.metrics["column"] == "Region"
    assert market.metrics["levels"][0]["households"] == {"2020": 1, "2021": 1}
    assert "2 of 3 row(s) kept with m NA" in market.detail
    assert by_site["Feature._harmonize_country_frame"].check == "grain_report"

    # Phase 1a never drains them; and an unchanged report is not drained twice.
    assert not any(f.metrics.get("site") in {"market-index", "Feature._harmonize_country_frame"}
                   for f in scan._ledger_findings("1a-sanity", "household_roster",
                                                  country="Invented"))
    again = scan._ledger_snapshot()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        _market_and_feature_reports(lib, "Invented", "household_roster")
    assert scan._ledger_findings("2-kwargs", "household_roster", snapshot=again) == []


def test_audit_failure_warning_is_flagged_without_its_text(monkeypatch, fresh_ledgers):
    def explode(*args, **kwargs):
        raise RuntimeError(f"{_PRIVATE} in an exception")

    monkeypatch.setattr(fresh_ledgers.nia, "audit_index_levels", explode)

    def build():
        fresh_ledgers.nia.check_index_levels(_nan_key_frame(), ["t"],
                                             country="Invented", table="shocks")

    _, captured, err, _ = scan._build(build)
    assert err is None
    found, = scan._warnings_to_findings("1a-sanity", "shocks", captured, {},
                                        country="Invented")
    assert found.check == "null_index_key"
    assert found.metrics == {"table": "shocks", "audit_failed": True}
    assert _PRIVATE not in json.dumps(found.to_record())
    assert fresh_ledgers.nia.null_index_reports() == []


@pytest.fixture
def default_grain_conflict(monkeypatch):
    """A country whose build hits reduce_to_agreed's DEFAULT on_conflict='raise'
    (no strict lever set), through the real Feature."""
    from lsms_library import Feature, build_transforms

    class FixtureCountry:
        def shocks(self, **kwargs):
            return build_transforms.reduce_to_agreed(_conflicting_frame(),
                                                     country="Invented", table="shocks")

    def feature(table):
        f = Feature(table)
        f._countries = ["Invented"]
        return f

    monkeypatch.delenv("LSMS_GRAIN_STRICT", raising=False)
    monkeypatch.setattr(scan.ll, "Country", lambda *a, **kw: FixtureCountry())
    monkeypatch.setattr(scan.ll, "Feature", feature)
    monkeypatch.setattr(scan, "load_feature", lambda c, f: c.shocks())
    with pytest.raises(build_transforms.GrainConflict, match=_PRIVATE):
        FixtureCountry().shocks()                     # the text does carry them


@pytest.mark.parametrize("phase", ["1a", "1b", "2"])
def test_default_grain_conflict_text_never_reaches_a_result(default_grain_conflict, phase):
    if phase == "1a":
        findings, _, rows = scan._scan_one_country("shocks", "Invented")
        failure, = [f for f in findings if f.check == "build"]
        assert rows is None and failure.status == "error"
    else:
        if phase == "1b":
            findings, _ = scan.phase1b_assembly("shocks", ["Invented"], {"Invented": scan._CountryRows(3, 3)})
        else:
            findings = scan._scan_one_kwarg("shocks", ["Invented"], {"market": "Region"},
                                            {}, {}, None, {"Invented": 3})
        failure, = [f for f in findings if f.check == "runtime_warning"
                    and f.detail.startswith("Failed to load")]
        assert failure.country == "Invented"
        assert failure.detail.startswith("Failed to load shocks for Invented: GrainConflict:")
    assert "GrainConflict" in failure.detail and scan._WITHHELD_NOTE in failure.detail
    records = [f.to_record() for f in findings]
    assert _PRIVATE not in json.dumps([records, cluster.cluster(records)])


def test_withholding_leaves_other_text_alone():
    plain = "Failed to load shocks for Invented: KeyError: 'Region'"
    assert scan._withhold_guard_text(plain) == plain
    warned = "GrainConflictWarning: grain conflict ... e.g. [('x',)]"
    assert scan._withhold_guard_text(warned) == warned   # a class name, not ': '


def _grain_conflict():
    from lsms_library import build_transforms
    try:
        build_transforms.reduce_to_agreed(_conflicting_frame(), country="Invented",
                                          table="cluster_features")
    except build_transforms.GrainConflict as exc:
        return exc
    raise AssertionError("expected a GrainConflict")


def test_the_repr_form_is_withheld_too():
    exc = _grain_conflict()
    text = f"Invented/x: cluster_features is unavailable ({exc!r}), so the ladder ..."
    assert _PRIVATE in text
    out = scan._withhold_guard_text(text)
    assert _PRIVATE not in out
    assert out == f"Invented/x: cluster_features is unavailable (GrainConflict: {scan._WITHHELD_NOTE}"
    # Through the generic runtime_warning route as well.
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        warnings.warn(text, UserWarning)
    found, = scan._warnings_to_findings("2-kwargs", "food_expenditures", captured, {})
    assert found.check == "runtime_warning" and _PRIVATE not in found.detail


def _valuation_geo_findings(cluster_features, expect_error=False):
    from lsms_library import Country
    fake = SimpleNamespace(name="Invented", cluster_features=cluster_features)
    _, captured, err, _ = scan._build(lambda: Country._valuation_geo(fake, None))
    assert (err is not None) == expect_error
    findings = scan._warnings_to_findings(
        "2-kwargs", "food_expenditures", captured,
        {"basis": "total", "valuation": "median_price"}, candidates=["Invented"])
    return (findings, err) if expect_error else findings


def test_valuation_ladder_warning_for_a_missing_source_is_typed():
    def unavailable(waves=None):
        raise FileNotFoundError(f"{_PRIVATE}.dta")

    found, = _valuation_geo_findings(unavailable)
    assert (found.check, found.severity, found.country) == ("valuation_ladder", "C", "Invented")
    assert found.metrics == {"table": "food_expenditures", "variant": "geo_unavailable",
                             "exception": "FileNotFoundError"}
    assert _PRIVATE not in json.dumps(found.to_record())


def test_a_grain_conflict_from_cluster_features_is_an_error_and_withheld():
    """GH #2157: a refusal propagates instead of becoming a coarser ladder, and
    the harness still withholds its row identities."""
    def unavailable(waves=None):
        raise _grain_conflict()

    findings, err = _valuation_geo_findings(unavailable, expect_error=True)
    assert findings == []
    assert err == f"GrainConflict: {scan._WITHHELD_NOTE}" and _PRIVATE not in err


def test_valuation_ladder_degraded_names_the_missing_rungs():
    idx = pd.MultiIndex.from_tuples([("2020", "1")], names=["t", "v"])
    found, = _valuation_geo_findings(
        lambda waves=None: pd.DataFrame({"Region": ["North"]}, index=idx))
    assert found.check == "valuation_ladder"
    assert found.metrics == {"table": "food_expenditures", "variant": "ladder_degraded",
                             "missing_rungs": ["District"]}


# ---------------------------------------------------------------------------
# Item 4 -- --out-dir: one file per feature, a completion marker, resume
# ---------------------------------------------------------------------------

@pytest.fixture
def fake_features(monkeypatch):
    calls: list[str] = []

    def one(feature, country_filter, phases, limit_countries, include_no_microdata,
            build_timeout):
        calls.append(feature)
        return {"feature": feature, "n_countries": 1, "elapsed": 0.25,
                "skips": [(feature, "Nowhere: known no-source-data country")],
                "findings": [
                    scan.Finding(phase="1a-sanity", feature=feature, check="build",
                                 status="error", country="Invented", severity="A",
                                 detail="KeyError: 'x'"),
                    scan.Finding(phase="2-kwargs", feature=feature, check="market_adds_m",
                                 status="pass")]}

    monkeypatch.setattr(scan, "_scan_one_feature", one)
    monkeypatch.setitem(scan.KWARG_GRID, "fa_one", [{"market": "Region"}])
    return calls


def _lines(path):
    return [json.loads(x) for x in path.read_text().splitlines() if x.strip()]


def _run_dir(out_dir, features=("fa_one", "fa_two"), countries=None):
    scan.run(list(features), countries, {"1", "2"}, None, None, out_dir=str(out_dir))


def test_out_dir_writes_one_marked_file_per_feature(tmp_path, fake_features):
    _run_dir(tmp_path)
    assert fake_features == ["fa_one", "fa_two"]
    assert sorted(p.name for p in tmp_path.iterdir()) == ["fa_one.jsonl", "fa_two.jsonl"]
    *body, marker = _lines(tmp_path / "fa_one.jsonl")
    assert [r["status"] for r in body] == ["skip", "error", "pass"]
    assert marker["phase"] == scan.COMPLETE_PHASE and marker["status"] == "complete"
    assert (marker["feature"], marker["records"], marker["skips"]) == ("fa_one", 2, 1)
    assert marker["scope"] == {"countries": None, "phases": ["1", "2"],
                               "limit_countries": None, "include_no_microdata": False,
                               "kwarg_grid": [{"market": "Region"}]}
    # cluster.py reads the directory and ignores markers, skips and passes.
    records = cluster.load_records(str(tmp_path))
    assert len(records) == 8
    groups = cluster.cluster(records)
    assert [(g["check"], g["count"]) for g in groups] == [("build", 2)]


def test_rerun_skips_complete_features_and_reruns_the_rest(tmp_path, fake_features):
    _run_dir(tmp_path)
    _run_dir(tmp_path)
    assert fake_features == ["fa_one", "fa_two"]           # nothing re-run

    # A file without its marker is an incomplete feature: rerun, truncated.
    two = tmp_path / "fa_two.jsonl"
    two.write_text(two.read_text().splitlines()[0] + "\n")
    (tmp_path / "fa_one.jsonl.partial").write_text("stale garbage\n")
    _run_dir(tmp_path, features=("fa_two",))
    assert fake_features[2:] == ["fa_two"]
    assert _lines(two)[-1]["status"] == "complete" and len(_lines(two)) == 4
    assert (tmp_path / "fa_one.jsonl.partial").exists()     # untouched: fa_one complete
    assert not (tmp_path / "fa_two.jsonl.partial").exists()


@pytest.mark.parametrize("change", ["countries", "grid"])
def test_a_scope_change_reruns_rather_than_skips(tmp_path, fake_features, monkeypatch, change):
    _run_dir(tmp_path)
    if change == "countries":
        _run_dir(tmp_path, countries=["Invented"])
        assert fake_features[2:] == ["fa_one", "fa_two"]
    else:
        monkeypatch.setitem(scan.KWARG_GRID, "fa_one", [{"market": "District"}])
        _run_dir(tmp_path)
        assert fake_features[2:] == ["fa_one"]


def test_out_mode_is_unchanged(tmp_path, fake_features):
    out = tmp_path / "results.jsonl"
    scan.run(["fa_one", "fa_two"], None, {"1", "2"}, None, str(out))
    statuses = [r["status"] for r in _lines(out)]
    assert statuses == ["skip", "error", "pass"] * 2       # no completion markers
    assert not any(p.suffix == ".partial" for p in tmp_path.iterdir())


@pytest.mark.parametrize("check", ["kwarg_timeout", "build_timeout", "assembly_timeout", "worker"])
def test_a_feature_that_lost_a_cell_is_not_marked_complete(tmp_path, monkeypatch,
                                                            fake_features, check):
    real = scan._scan_one_feature

    def lossy(feature, *args):
        res = real(feature, *args)
        if feature == "fa_one":
            res["findings"].append(scan.Finding(
                phase="2-kwargs", feature=feature, check=check, status="error",
                severity="C", kwargs={"market": "Region"}, detail="killed"))
        return res

    monkeypatch.setattr(scan, "_scan_one_feature", lossy)
    _run_dir(tmp_path)
    *body, marker = _lines(tmp_path / "fa_one.jsonl")
    assert (marker["phase"], marker["status"]) == (scan.INCOMPLETE_PHASE, "incomplete")
    assert marker["incomplete_reasons"] == {check: 1} and marker["records"] == 3
    assert body[-1]["check"] == check                      # records kept
    assert _lines(tmp_path / "fa_two.jsonl")[-1]["status"] == "complete"
    _run_dir(tmp_path)                                      # same scope, same timeout
    assert fake_features == ["fa_one", "fa_two", "fa_one"]


def test_an_ordinary_build_error_still_completes(tmp_path, fake_features):
    _run_dir(tmp_path)                       # fake_features carries a `build` error
    assert all(_lines(p)[-1]["status"] == "complete" for p in tmp_path.iterdir())


def test_cluster_marker_phases_match_scan():
    assert (cluster.COMPLETE_PHASE, cluster.INCOMPLETE_PHASE) == (
        scan.COMPLETE_PHASE, scan.INCOMPLETE_PHASE)


def test_cluster_refuses_to_pool_different_scopes(tmp_path, fake_features, capsys):
    _run_dir(tmp_path, features=("fa_one",))
    _run_dir(tmp_path, features=("fa_two",), countries=["Invented"])
    with pytest.raises(cluster.MixedScopeError, match="2 different scopes"):
        cluster.load_records(str(tmp_path))
    assert cluster.main(["--in", str(tmp_path)]) == 2
    assert "--allow-mixed-scope" in capsys.readouterr().err
    pooled = cluster.load_records(str(tmp_path), allow_mixed_scope=True)
    assert len(pooled) == 8 and "WARNING" in capsys.readouterr().err
    assert cluster.main(["--in", str(tmp_path), "--allow-mixed-scope"]) == 0


def test_cluster_ignores_kwarg_grid_when_comparing_scopes(tmp_path, fake_features):
    _run_dir(tmp_path)           # fa_one and fa_two record different kwarg grids
    scopes = [_lines(p)[-1]["scope"]["kwarg_grid"] for p in sorted(tmp_path.iterdir())]
    assert scopes[0] != scopes[1]
    assert len(cluster.load_records(str(tmp_path))) == 8


def test_cluster_skips_unmarked_files_and_names_incomplete_ones(tmp_path, fake_features,
                                                                capsys):
    _run_dir(tmp_path)
    one = tmp_path / "fa_one.jsonl"
    one.write_text("\n".join(one.read_text().splitlines()[:-1]) + "\n")   # marker lost
    (tmp_path / "fa_three.jsonl.partial").write_text("{}\n")
    two = tmp_path / "fa_two.jsonl"
    *body, marker = _lines(two)
    marker.update(phase=scan.INCOMPLETE_PHASE, status="incomplete",
                  incomplete_reasons={"kwarg_timeout": 1})
    two.write_text("".join(json.dumps(r) + "\n" for r in [*body, marker]))
    records = cluster.load_records(str(tmp_path))
    assert {r["feature"] for r in records} == {"fa_two"} and len(records) == 4
    err = capsys.readouterr().err
    assert "skipped fa_one.jsonl: no completion marker" in err
    assert "skipped fa_three.jsonl.partial" in err
    assert "fa_two.jsonl is INCOMPLETE" in err


def test_out_dir_resumes_through_main(tmp_path, fake_features):
    argv = ["--features", "fa_one", "fa_two", "--out-dir", str(tmp_path)]
    assert scan.main(argv) == 0 and scan.main(argv) == 0
    assert fake_features == ["fa_one", "fa_two"]


def test_out_and_out_dir_are_exclusive(tmp_path):
    with pytest.raises(SystemExit):
        scan.main(["--features", "x", "--out", str(tmp_path / "a"),
                   "--out-dir", str(tmp_path / "b")])


# ---------------------------------------------------------------------------
# Item 5 -- every KWARG_GRID entry is inside the method-body gate it targets
# ---------------------------------------------------------------------------

def _gate_refusal(table: str, kw: dict) -> str | None:
    """Mirror of the generated method's kwarg gates, read from the library's
    own constants.  None when the call would get past them."""
    from lsms_library import Country
    from lsms_library.conversion import conversion_targets
    from lsms_library.currency import is_monetary_table
    from lsms_library.recall import PERIOD_DAYS, PERIOD_TABLES
    from lsms_library.transformations import PURCHASE_GAP_RUNGS, VALUATION_RUNGS
    food_units = {"food_prices", "food_quantities"}
    for key, val in kw.items():
        if key == "market":
            levels = set(scan._canonical_index_levels(table))
            # sample and food_expenditures have no Feature grain override.
            if levels and ("t" not in levels or not levels.intersection({"i", "v"})):
                return key
        if key == "age_cuts" and table not in Country._ROSTER_DERIVED:
            return key
        if key in ("units", "volume_as_mass") and table not in food_units:
            return key
        if key in ("basis", "valuation") and table != "food_expenditures":
            return key
        if key == "valuation":
            # GH #2147: per rung.  A non-purchase rung needs basis='total'; a
            # purchase-gap rung runs under either basis.
            rungs = (val,) if isinstance(val, str) else tuple(val)
            if any(r not in VALUATION_RUNGS + PURCHASE_GAP_RUNGS for r in rungs):
                return key
            if kw.get("basis") != "total" and any(r in VALUATION_RUNGS for r in rungs):
                return key
        if key == "period" and (table not in PERIOD_TABLES or val not in PERIOD_DAYS):
            return key
        if key == "numeraire" and (not is_monetary_table(table)
                                   or val not in conversion_targets()):
            return key
        if key == "labels" and table not in ("food_acquired", "food_expenditures",
                                             "food_prices", "food_quantities",
                                             "assets", "community_prices"):
            return key   # scalar labels relabel `j` from the FOOD crosswalk
    return None


@pytest.mark.parametrize("table,kw", [(t, kw) for t, grid in scan.KWARG_GRID.items()
                                      for kw in grid])
def test_every_grid_entry_passes_its_gate(table, kw):
    assert _gate_refusal(table, kw) is None


def test_grid_entries_are_distinct_and_json_safe():
    for table, grid in scan.KWARG_GRID.items():
        keys = [json.dumps(kw, sort_keys=True) for kw in grid]
        assert len(keys) == len(set(keys)), table


def test_grid_covers_every_canonical_table_and_cluster_price_markets():
    assert all(scan.KWARG_GRID.get(table) for table in scan.CANONICAL_FEATURES)
    assert {"market": "Region"} in scan.KWARG_GRID["community_prices"]


def test_the_gate_mirror_refuses_what_the_method_refuses():
    assert _gate_refusal("shocks", {"units": "kgs"}) == "units"
    assert _gate_refusal("food_expenditures", {"valuation": "median_price"}) == "valuation"
    assert _gate_refusal("food_prices", {"period": "week"}) == "period"
    assert _gate_refusal("household_roster", {"numeraire": "PPP-2017"}) == "numeraire"
    assert _gate_refusal("crop_production", {"labels": "Aggregate"}) == "labels"


_DUP = [("A", "2020", "North"), ("A", "2020", "North"), ("A", "2020", "South")]


@pytest.mark.parametrize("keys,base_unique,base_index,flagged", [
    (_DUP, True, ["country", "t", "v"], 2),
    (_DUP, True, ["country", "t", "i"], 2),
    (_DUP, None, ["country", "t", "v"], 0),      # unknown baseline: not the kwarg's to own
    (_DUP, False, ["country", "t", "v"], 0),     # already duplicated: not market's doing
    (_DUP[1:], True, ["country", "t", "v"], 0),
])
def test_market_that_leaves_a_duplicated_index_is_flagged(monkeypatch, keys, base_unique,
                                                          base_index, flagged):
    frame = pd.DataFrame({"Region": ["x"] * len(keys)},
                         index=pd.MultiIndex.from_tuples(keys, names=["country", "t", "m"]))
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: lambda *a, **kw: frame)
    findings = scan._scan_one_kwarg("cluster_features", ["A"], {"market": "Region"},
                                    {}, {}, len(keys), {"A": len(keys)},
                                    base_unique=base_unique, base_index=base_index)
    found = [f for f in findings if f.check == "market_index_unique"]
    if not flagged:
        assert found == []
        return
    f, = found
    assert (f.status, f.severity) == ("warn", "B")
    assert f.metrics["rows_on_duplicated_index"] == flagged
    assert f.metrics["names"] == ["country", "t", "m"]
    had_v = "v" in base_index
    assert f.metrics["baseline_had_v"] is had_v
    assert ("`v` was dropped" in f.detail) is had_v
    assert ("carried no `v`" in f.detail) is (not had_v)


def test_phase2_passes_the_baseline_index_to_each_kwarg(monkeypatch):
    seen = []
    monkeypatch.setitem(scan.KWARG_GRID, "invented", [{"market": "Region"}, {"labels": "X"}])
    monkeypatch.setattr(scan, "_scan_one_kwarg",
                        lambda *a, **kw: seen.append(kw) or [])
    baseline = _assembled({"A": {"x": [1.0, 2.0]}})
    scan.phase2_kwargs("invented", ["A"], baseline, {"A": 2})
    assert seen == [{"base_unique": True, "base_index": ["country", "t", "i"]}] * 2


@pytest.mark.parametrize("kwargs,check", [
    ({"units": "kgs"}, "units_all_nan"),
    ({"numeraire": "PPP-2017"}, "kwarg_all_nan"),
    ({"period": "week"}, "kwarg_all_nan"),
    ({"basis": "total", "valuation": "median_price"}, "kwarg_all_nan"),
    ({"market": "Region"}, None),
    ({"labels": "Aggregate"}, None),
])
def test_value_kwargs_flag_a_column_gone_nan(monkeypatch, kwargs, check):
    idx = pd.MultiIndex.from_tuples([("A", "2020", "h1"), ("A", "2020", "h2")],
                                    names=["country", "t", "i"])
    frame = pd.DataFrame({"Expenditure": [float("nan")] * 2, "Quantity": [1.0, 2.0]},
                         index=idx)
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: lambda *a, **kw: frame)
    findings = scan._scan_one_kwarg("food_expenditures", ["A"], kwargs, {},
                                    {"Expenditure": 0.0, "Quantity": 0.0}, 2, {"A": 2})
    flagged = [f for f in findings if f.check in ("units_all_nan", "kwarg_all_nan")]
    if check is None:
        assert flagged == []
        return
    found, = flagged
    assert found.check == check and found.metrics["column"] == "Expenditure"
    assert found.detail.startswith(", ".join(f"{k}={v!r}" for k, v in kwargs.items()))


# ---------------------------------------------------------------------------
# Item 6 -- Phase 1c cross-country comparability on the baseline frame
# ---------------------------------------------------------------------------

def _assembled(per_country: dict[str, dict[str, list]], extra_levels=("t", "i")):
    frames = []
    for country, cols in per_country.items():
        n = len(next(iter(cols.values())))
        idx = pd.MultiIndex.from_tuples(
            [(country, "2020", f"h{k}") for k in range(n)],
            names=["country", *extra_levels])
        frames.append(pd.DataFrame(cols, index=idx))
    return pd.concat(frames)


def _by_check(findings):
    out = {}
    for f in findings:
        out.setdefault(f.check, []).append(f)
    return out


def test_vocabulary_flags_values_outside_the_canonical_set_per_country():
    df = _assembled({
        "A": {"Sex": ["M", "F", "Male", None]},        # 'Male' is a declared variant
        "B": {"Sex": ["M", "F", "0", "0"]},
        "C": {"Sex": ["F", "Homme", "?", "F"]},
    })
    found = _by_check(scan.phase1c_comparability("household_roster", df))
    vocab = {f.country: f for f in found["comparability_vocabulary"]}
    assert set(vocab) == {"B", "C"}
    assert vocab["B"].metrics["offending"] == {"0": 2} and vocab["B"].metrics["n_nonnull"] == 4
    assert vocab["C"].metrics["offending"] == {"?": 1}
    assert vocab["B"].metrics["vocabulary"] == ["F", "M"] and vocab["B"].phase == "1c-comparability"
    assert all((f.status, f.severity) == ("warn", "C") for f in vocab.values())
    # One cause, several countries -> one cluster.
    groups = cluster.cluster([f.to_record() for f in vocab.values()])
    assert len(groups) == 1 and groups[0]["countries"] == ["B", "C"]


def test_vocabulary_needs_two_countries_and_reads_index_levels():
    one = _assembled({"A": {"Sex": ["0", "0"]}, "B": {"Age": [1.0, 2.0]}})
    assert "comparability_vocabulary" not in _by_check(
        scan.phase1c_comparability("household_roster", one))
    on_level = _assembled({"A": {"x": [1.0]}, "B": {"x": [2.0]}}, ("t", "Sex"))
    on_level = on_level.rename(index={"h0": "zz"}, level="Sex")
    flagged = _by_check(scan.phase1c_comparability("household_roster", on_level))
    assert {f.country for f in flagged["comparability_vocabulary"]} == {"A", "B"}


def _area(per_country_scale, col="Area"):
    return _assembled({c: {col: [s * v for v in (1.0, 2.0, 3.0, 0.0, -1.0)]}
                       for c, s in per_country_scale.items()})


def test_scale_flags_a_country_far_from_the_median_of_medians():
    df = _area({"A": 1, "B": 1.5, "C": 0.8, "D": 2500})   # D serves square metres
    flagged, = _by_check(scan.phase1c_comparability("plot_features", df))["comparability_scale"]
    assert flagged.country == "D" and flagged.metrics["direction"] == "high"
    assert flagged.metrics["country_median"] == 5000.0     # positives only: 2500, 5000, 7500
    assert flagged.metrics["n_positive"]["D"] == 3
    assert flagged.metrics["ratio"] > 10 and "GH #879" in flagged.detail
    assert set(flagged.metrics["medians"]) == {"A", "B", "C", "D"}


def test_scale_within_tolerance_monetary_coordinates_and_bools_are_quiet():
    assert scan.phase1c_comparability("plot_features", _area({"A": 1, "B": 5, "C": 9})) == []
    # Monetary columns are in local currency: never compared.
    money = _area({"A": 1, "B": 1, "C": 3000}, col="Expenditure")
    assert scan.phase1c_comparability("food_expenditures", money) == []
    coords = _area({"A": 0.1, "B": 9, "C": 13}, col="Latitude")
    assert scan.phase1c_comparability("cluster_features", coords) == []
    flags = _assembled({c: {"Owned": [True, False]} for c in "ABC"})
    assert scan.phase1c_comparability("plot_features", flags) == []


@pytest.mark.parametrize("label_as", ["index", "column"])
def test_currency_compares_declared_labels_by_wave_not_nominal_amounts(label_as):
    rows = [
        ("GhanaLSS", "2005-06", "GHC", 5000.0),
        ("GhanaLSS", "2005-06", "GHS", 4000.0),
        ("GhanaLSS", "2005-06", pd.NA, 5000.0),
        ("GhanaLSS", "2016-17", "GHS", 3.0),
        ("Uganda", "2019-20", "UGX", 100000.0),
        ("Unknown country", "2020", pd.NA, 20.0),
    ]
    frame = pd.DataFrame(
        rows, columns=["country", "t", "currency", "Expenditure"],
    ).set_index(["country", "t"])
    if label_as == "index":
        frame = frame.set_index("currency", append=True)
    result = scan.phase1c_comparability("food_expenditures", frame)
    finding, = result
    assert (finding.check, finding.country) == ("comparability_currency", "GhanaLSS")
    assert finding.metrics == {"wave": "2005-06", "expected_currency": "GHC", "rows": 3,
                               "missing_currency_rows": 1, "wrong_currency_rows": 1}


def test_missing_currency_axis_is_only_a_finding_for_a_known_monetary_scope():
    frame = _assembled({"Uganda": {"Expenditure": [2.0]}, "Unknown": {"Expenditure": [1.0]}})
    finding, = scan.phase1c_comparability("food_expenditures", frame)
    assert finding.check == "comparability_currency" and finding.country == "Uganda"
    assert finding.metrics["missing_currency_rows"] == 1
    assert scan.phase1c_comparability("household_roster", frame) == []


@pytest.mark.parametrize("u_as", ["level", "column"])
def test_scale_leaves_out_unit_native_measures(u_as):
    scales = {"A": 1, "B": 1.5, "C": 0.8, "D": 2500}
    df = _assembled({c: {"Quantity": [s * v for v in (1.0, 2.0, 3.0)],
                         "KgFactor": [s * v for v in (1.0, 2.0, 3.0)],
                         "Quantity_kg": [s * v for v in (1.0, 2.0, 3.0)],
                         "u": ["Piece", "Tas (Petit)", "kg"]}
                     for c, s in scales.items()})
    if u_as == "level":
        df = df.set_index("u", append=True)
    flagged = _by_check(scan.phase1c_comparability("crop_production", df))
    # Quantity / KgFactor are in each row's own unit: left out.  Quantity_kg
    # states its unit and still compares.
    assert [(f.metrics["column"], f.country) for f in flagged["comparability_scale"]] == [
        ("Quantity_kg", "D")]
    # The same columns in a frame with no `u` are compared.
    no_u = _by_check(scan.phase1c_comparability(
        "crop_production", df.reset_index("u", drop=True) if u_as == "level"
        else df.drop(columns="u")))
    assert {f.metrics["column"] for f in no_u["comparability_scale"]} == {
        "Quantity", "KgFactor", "Quantity_kg"}


def test_scale_with_two_countries_compares_the_pair():
    flagged, = _by_check(scan.phase1c_comparability(
        "plot_features", _area({"A": 1, "B": 40})))["comparability_scale"]
    assert flagged.country is None and flagged.metrics["ratio"] == 40.0
    assert "only two countries" in flagged.detail


def test_phase_1c_runs_on_the_baseline_without_building(monkeypatch):
    baseline = _area({"A": 1, "B": 1, "C": 900})
    calls = []
    monkeypatch.setattr(scan, "declaring_countries", lambda f, flt: ["A", "B", "C"])
    monkeypatch.setattr(scan, "phase1a_country_sanity",
                        lambda *a: ([], {"A": 5, "B": 5, "C": 5}))
    monkeypatch.setattr(scan, "phase1b_assembly", lambda *a: ([], baseline))
    monkeypatch.setattr(scan, "_build", lambda fn: calls.append(fn))
    res = scan._scan_one_feature("plot_features", None, {"1"}, None, False, 60)
    assert calls == []
    flagged, = res["findings"]
    assert (flagged.phase, flagged.check, flagged.country) == (
        "1c-comparability", "comparability_scale", "C")


def test_phase_1c_failure_is_an_error_record_without_data(monkeypatch):
    def boom(*a):
        raise ValueError(f"{_PRIVATE} value in an exception")

    monkeypatch.setattr(scan, "_vocabulary_findings", boom)
    found, = scan.phase1c_comparability("household_roster", _area({"A": 1, "B": 1}))
    assert (found.check, found.status) == ("comparability", "error")
    assert _PRIVATE not in found.detail
    assert scan.phase1c_comparability("household_roster", None) == []
    assert scan.phase1c_comparability("household_roster", pd.DataFrame()) == []




# --- GH #1909: market= excuses a missing `v` on household tables only -------

def _market_frame(names):
    idx = pd.MultiIndex.from_tuples([tuple(f"{n}{k}" for n in names) for k in range(2)],
                                    names=names)
    return pd.DataFrame({"x": [1.0, 2.0]}, index=idx)


@pytest.mark.parametrize("canon,served,flag", [
    (["t", "v"], ["country", "t", "m"], True),            # cluster-grain lost v
    (["t", "v"], ["country", "t", "v", "m"], False),      # cluster-grain kept v
    (["t", "v", "i"], ["country", "t", "i", "m"], False), # household: v excused
])
def test_market_excuses_missing_v_only_on_household_tables(monkeypatch, canon, served, flag):
    monkeypatch.setattr(scan, "_canonical_index_levels", lambda feature: list(canon))
    out = scan._assembly_invariants("2-kwargs", "tbl", _market_frame(served), {},
                                    {"market": "Region"}, check_rows=False)
    missing = [f for f in out if f.check == "missing_canonical_level"]
    assert bool(missing) is flag, [f.detail for f in missing]
    if flag:
        assert missing[0].metrics["missing"] == ["v"]


@pytest.mark.skipif(not hasattr(scan.signal, "setitimer"), reason="POSIX timer")
def test_cli_timeout_marks_country_incomplete_and_keeps_scanning(monkeypatch, tmp_path):
    import time

    calls = []

    def scan_country(feature, name):
        calls.append(name)
        if name == "Slow":
            time.sleep(3)
            pytest.fail("CLI did not interrupt an overlong cell")
        return [], name, scan._CountryRows(1, 1)

    monkeypatch.setattr(scan, "declaring_countries", lambda *args: ["Slow", "Fast"])
    monkeypatch.setattr(scan, "_scan_one_country", scan_country)
    monkeypatch.setattr(scan, "phase1b_assembly", lambda *a: ([], None))
    monkeypatch.setattr(scan, "phase1c_comparability", lambda *a: [])
    old_handler = scan.signal.getsignal(scan.signal.SIGALRM)
    assert scan.main(["--features", "shocks", "--phases", "1", "--build-timeout", "1",
                      "--out-dir", str(tmp_path)]) == 0
    assert calls == ["Slow", "Fast"]
    rows = [json.loads(line) for line in (tmp_path / "shocks.jsonl").read_text().splitlines()]
    timeouts = [row for row in rows if row.get("check") == "build_timeout"]
    assert len(timeouts) == 1 and timeouts[0]["country"] == "Slow"
    assert rows[-1]["phase"] == scan.INCOMPLETE_PHASE
    assert scan.signal.getsignal(scan.signal.SIGALRM) is old_handler
    assert scan.signal.getitimer(scan.signal.ITIMER_REAL) == (0.0, 0.0)


@pytest.mark.skipif(not hasattr(scan.signal, "setitimer"), reason="POSIX timer")
@pytest.mark.parametrize("phases,timeout_phase", [
    ("1", "1b-assembly"),
    ("2", "2-kwargs"),
    ("1,2", "1b-assembly"),
])
def test_cli_bounds_baseline_and_keeps_feature_retryable(
    monkeypatch, tmp_path, phases, timeout_phase,
):
    import time

    baseline_calls = []
    kwarg_calls = []

    def baseline(countries):
        baseline_calls.append(countries)
        time.sleep(1.5)
        return pd.DataFrame()

    def kwargs_scan(feature, countries, result, *args):
        kwarg_calls.append(result is None)
        return []

    monkeypatch.setattr(scan, "declaring_countries", lambda *args: ["Available"])
    monkeypatch.setattr(scan, "phase1a_country_sanity", lambda *args: ([], {}))
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: baseline)
    monkeypatch.setattr(scan, "phase2_kwargs", kwargs_scan)
    assert scan.main(["--features", "shocks", "--phases", phases,
                      "--build-timeout", "1", "--out-dir", str(tmp_path)]) == 0
    assert baseline_calls == [["Available"]]
    assert kwarg_calls == ([True] if "2" in phases else [])
    rows = [json.loads(line) for line in (tmp_path / "shocks.jsonl").read_text().splitlines()]
    timeout, = [row for row in rows if row.get("check") == "assembly_timeout"]
    assert timeout["phase"] == timeout_phase
    assert rows[-1]["phase"] == scan.INCOMPLETE_PHASE
    assert rows[-1]["incomplete_reasons"] == {"assembly_timeout": 1}


@pytest.mark.skipif(not hasattr(scan.signal, "setitimer"), reason="POSIX timer")
def test_serial_kwarg_timeout_reports_variant_and_continues(monkeypatch):
    import time

    calls = []
    slow, fast = {"market": "Slow"}, {"market": "Fast"}

    def scan_kwarg(feature, countries, kwargs, *args, **metadata):
        calls.append(kwargs)
        if kwargs == slow:
            time.sleep(3)
            pytest.fail("kwarg timer did not interrupt the cell")
        return []

    monkeypatch.setitem(scan.KWARG_GRID, "shocks", [slow, fast])
    monkeypatch.setattr(scan, "_scan_one_kwarg", scan_kwarg)
    timeout, = scan.phase2_kwargs("shocks", ["Invented"], None, {}, build_timeout=0.1)
    assert calls == [slow, fast]
    assert timeout.check == "kwarg_timeout" and timeout.kwargs == slow


def test_cli_rejects_nonpositive_timeout():
    with pytest.raises(SystemExit) as exc:
        scan.main(["--build-timeout", "0"])
    assert exc.value.code == 2

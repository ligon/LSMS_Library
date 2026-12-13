"""Generated Niger roster/date parity through the actual YAML Wave path."""
import inspect
import warnings
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, _build_registry, datetime_parse, local_tools


@pytest.mark.parametrize("wave,tag,pid", [
    ("2018-19", "2018", "s01q00a"),
    ("2021-22", "2021", "membres__id"),
])
def test_roster_clock_uses_own_visit_one_grammar(monkeypatch, tmp_path, request, wave, tag, pid):
    from lsms_library.paths import data_root

    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)
    start = f"{tag}-07-04T10:00:00"
    ambiguous = f"04/07/{tag}"
    native_sentinel = "##N/A##" if tag == "2018" else ""
    cover = pd.DataFrame({
        "grappe": [9]*4, "menage": [1,2,3,4],
        "s00q23a": [start, ambiguous, native_sentinel, start],
        "s00q23b": [f"{tag}-07-04T12:00:00"]*4,
        "s00q24a": [""]*4, "s00q24b": [""]*4,
        "s00q25a": [""]*4, "s00q25b": [""]*4,
    })
    people = pd.DataFrame({
        "grappe": [9]*4, "menage": [1,2,3,4], pid: [1]*4,
        "s01q01": ["Homme"]*4, "s01q02": ["Chef de ménage"]*4,
        "s01q04a": [None,None,None,50],
        "s01q03a": [1]*4, "s01q03b": ["Janvier" if tag == "2018" else "1"]*4,
        "s01q03c": [2000]*4, "s01q12": ["Oui"]*4,
    })
    files = {f"s01_me_ner{tag}.dta": people, f"s00_me_ner{tag}.dta": cover}
    reads = []
    def reader(path, **kwargs):
        name = Path(path).name
        assert name in files, name
        reads.append(name)
        return files[name].copy(deep=True)
    monkeypatch.setattr(local_tools, "get_dataframe", reader)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", datetime_parse.DatetimeParseWarning)
        w = Country("Niger", preload_panel_ids=False)[wave]
        roster = w.grab_data("household_roster").sort_index(level="i")
        date = w.grab_data("interview_date").xs(1, level="visit").sort_index(level="i")
    assert reads.count(f"s01_me_ner{tag}.dta") == 1
    assert reads.count(f"s00_me_ner{tag}.dta") == 2
    assert len(roster) == len(date) == 4
    assert date["Interview start"].iloc[0] == pd.Timestamp(start)
    assert pd.isna(date["Interview start"].iloc[1])
    assert pd.isna(date["Interview start"].iloc[2])
    born = pd.Timestamp("2000-01-01")
    elapsed = lambda date: round((pd.Timestamp(date) - born).days / 365.25, 2)
    ages = roster["Age"].tolist()
    assert ages == [elapsed(start), int(tag)-2000, int(tag)-2000, 50], ages
    assert "interview_date" not in roster
    roster_reports = datetime_parse.datetime_reports("Niger", "household_roster")
    assert len(roster_reports) == 1
    assert roster_reports[0]["column"] == "interview_date" and roster_reports[0]["unparsed"] == 1
    assert roster_reports[0]["sentinel"] == int(tag == "2018")
    assert roster_reports[0]["missing"] == int(tag == "2021")
    reports = datetime_parse.datetime_reports("Niger", "interview_date")
    report = next(r for r in reports if r["column"] == "int_start")
    assert report["unparsed"] == 1
    assert report["sentinel"] == int(tag == "2018")
    assert report["missing"] == int(tag == "2021")
    def no_raw(*a, **kw):
        pytest.fail("unexpected warm raw read")
    monkeypatch.setattr(local_tools, "get_dataframe", no_raw)
    monkeypatch.setattr(datetime_parse, "_DATETIME_LEDGER", {})
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", datetime_parse.DatetimeParseWarning)
        fresh = Country("Niger", preload_panel_ids=False)[wave]
        warm_roster = fresh.grab_data("household_roster").sort_index(level="i")
        warm_date = fresh.grab_data("interview_date").xs(1, level="visit").sort_index(level="i")
    pd.testing.assert_frame_equal(warm_roster, roster, check_exact=True)
    pd.testing.assert_series_equal(warm_date["Interview start"], date["Interview start"])
    roster_reports = datetime_parse.datetime_reports("Niger", "household_roster")
    assert len(roster_reports) == 1
    assert roster_reports[0]["column"] == "interview_date" and roster_reports[0]["unparsed"] == 1
    assert roster_reports[0]["from_cache"]
    assert next(r for r in datetime_parse.datetime_reports("Niger", "interview_date")
                if r["column"] == "int_start")["from_cache"]


def test_parser_source_dependency_is_owned_by_only_the_bound_roster_waves(monkeypatch):
    countries = {c: Country(c, preload_panel_ids=False)
                 for c in ("Niger", "Mali", "Burkina_Faso", "Uganda")}
    modern = ("2018-19", "2021-22", "country")
    ehcvm = ("Niger", "Mali", "Burkina_Faso")
    owned = {(c, w, "household_roster") for c in ehcvm for w in modern}
    targets = {
        *owned,
        *(("Niger", w, "household_roster") for w in ("2011-12", "2014-15")),
        *(("Mali", w, "household_roster") for w in ("2014-15", "2017-18")),
        ("Burkina_Faso", "2014", "household_roster"),
        ("Uganda", "country", "household_roster"),
        *((c, w, "sample") for c in ehcvm for w in modern),
    }
    public = {(c, w, "interview_date") for c in ehcvm for w in modern}

    def fingerprints():
        result = {}
        for c, w, table in sorted(targets | public):
            country = countries[c]
            result[c, w, table] = (
                country._table_cache_hash(table, country.waves) if w == "country"
                else country[w]._input_hash(table))
        assert all(result.values())
        return result

    registry = _build_registry
    registry.clear_caches()
    try:
        before = fingerprints()
        getsource = inspect.getsource

        def edited(fn):
            source = getsource(fn)
            # A real AST edit to this one function, not a comment, while
            # preserving runtime behavior during the key-only experiment.
            return source + "\n    pass\n" if fn is datetime_parse.parse_datetime else source

        with monkeypatch.context() as patch:
            patch.setattr(inspect, "getsource", edited)
            registry.clear_caches()
            after = fingerprints()
        assert {cell for cell in before if after[cell] != before[cell]} == owned | public
    finally:
        registry.clear_caches()

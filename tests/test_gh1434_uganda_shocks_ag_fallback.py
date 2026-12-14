"""GH #1434: Uganda 2015-16 ``shocks`` keeps households only ``AGSEC1`` records.

``GSEC16``'s one id column is NAMED ``HHID`` but holds ``gsec1.hh`` values, so a
row reaches the sample's ``HHID`` only through a cover's ``hh -> HHID`` pair.  The
script used to inner-merge on ``gsec1.hh`` and delete the rows of households only
``AGSEC1`` records.  ``AGSEC1`` is now the fallback, on the #1290 housing rules.

The script runs for real with its reader replaced by invented frames, so the
rules need no data.  The ``requires_s3`` oracle reads the source files directly
and imports nothing from ``Uganda/_/``.
"""
from __future__ import annotations

import json
import runpy
import shutil
import sys
import textwrap
import warnings
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import country as C, datetime_parse as DP, local_tools
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

UGANDA = countries_root() / "Uganda"
SCRIPT = UGANDA / "2015-16" / "_" / "shocks.py"


def _shock_rows(keys, year=2015, answer="No"):
    # Invented occurrence answer No by default (GH #1917), so the stock year
    # gate alone decides the rows these bridge tests are about.
    n = len(keys)
    return pd.DataFrame({
        "HHID": list(keys),
        "h16q00": [f"Shock {k}" for k in keys],
        "h16q01": [answer] * n,
        "h16q02a": ["March"] * n,
        "h16q2y": [year] * n,
        "h16q02b": [2.0] * n,
        "h16q3a": ["Yes"] * n,
        "h16q3b": ["No"] * n,
        "h16q3c": ["Yes"] * n,
        "h16q3d": ["No"] * n,
        "h16q4a": ["Coped"] * n,
        "h16q4b": ["Coped"] * n,
        "h16q4c": ["Coped"] * n,
    })


def _cover(hh, target, year=2016.0, month=1.0):
    return pd.DataFrame({"hh": list(hh), "HHID": list(target),
                         "year": [year] * len(hh), "month": [month] * len(hh)})


def _run(monkeypatch, shocks, cover, agriculture):
    """Run the shipped script on invented frames; return what it would write."""
    frames = {"GSEC16.dta": shocks, "gsec1.dta": cover, "AGSEC1.dta": agriculture}
    written = {}

    reads = []

    def reader(path, **kwargs):
        assert kwargs.get("convert_categoricals", True)
        path = str(path)
        assert path in ("../Data/GSEC16.dta", "../Data/gsec1.dta", "../Data/AGSEC1.dta")
        reads.append(path)
        return frames[Path(path).name].copy(deep=True)

    def writer(df, name, **kwargs):
        assert not written
        written[name] = df

    with monkeypatch.context() as patch:
        patch.setattr(sys, "path", sys.path.copy())
        patch.setattr(local_tools, "get_dataframe", reader)
        patch.setattr(local_tools, "to_parquet", writer)
        runpy.run_path(str(SCRIPT))
    assert reads == ["../Data/GSEC16.dta", "../Data/gsec1.dta", "../Data/AGSEC1.dta"]
    return written["shocks.parquet"]


def _i(frame):
    return sorted(frame.index.get_level_values("i"))


def test_a_household_only_agsec1_records_keeps_its_row(monkeypatch):
    out = _run(monkeypatch, _shock_rows(["cov", "ag"]),
               _cover(["cov"], ["COV"]), _cover(["ag"], ["AG"]))
    assert _i(out) == ["AG", "COV"]


def test_the_fallback_row_takes_onset_from_agsec1s_own_interview_month(monkeypatch):
    out = _run(monkeypatch, _shock_rows(["ag"]), _cover(["other"], ["OTHER"]),
               _cover(["ag"], ["AG"], year=2015.0, month=9.0))
    assert out["Onset"].tolist() == [6]  # March to September


def test_the_household_cover_stays_primary(monkeypatch):
    out = _run(monkeypatch, _shock_rows(["both"]),
               _cover(["both"], ["SAME"], year=2015.0, month=6.0),
               _cover(["both"], ["SAME"], year=2015.0, month=9.0))
    assert _i(out) == ["SAME"]
    assert out["Onset"].tolist() == [3]  # the household cover's June


def test_conflicting_recorded_targets_refuse(monkeypatch):
    with pytest.raises(ValueError, match="conflicting"):
        _run(monkeypatch, _shock_rows(["both"]), _cover(["both"], ["ONE"]),
             _cover(["both"], ["TWO"]))


def test_one_hh_with_two_targets_refuses(monkeypatch):
    with pytest.raises(ValueError, match="ambiguous"):
        _run(monkeypatch, _shock_rows(["ag"]), _cover(["other"], ["OTHER"]),
             _cover(["ag", "ag"], ["ONE", "TWO"]))


def test_a_key_neither_cover_records_is_kept_loudly(monkeypatch):
    with pytest.warns(UserWarning, match="unresolved hh/HHID bridge for 1 of 2"):
        out = _run(monkeypatch, _shock_rows(["cov", "lost"]), _cover(["cov"], ["COV"]),
                   _cover(["other"], ["OTHER"]))
    assert _i(out) == ["COV", "lost"]
    assert out["Onset"].isna().sum() == 1


def test_a_no_year_row_with_follow_ups_is_served_and_a_bare_no_is_not(monkeypatch):
    # GH #1917 (THE RULE, 2026-12-10): a No with any follow-up recorded is a row
    # (with no Year and no Onset); a No with none is not.
    shocks = _shock_rows(["cov", "none", "bare"]).astype({"h16q2y": "float"})
    shocks.loc[shocks["HHID"].isin(["none", "bare"]), "h16q2y"] = float("nan")
    bare = shocks["HHID"] == "bare"
    shocks.loc[bare, [c for c in shocks if c not in ("HHID", "h16q00", "h16q01")]] = None
    out = _run(monkeypatch, shocks, _cover(["cov", "none", "bare"], ["COV", "NONE", "BARE"]),
               _cover(["other"], ["OTHER"]))
    assert _i(out) == ["COV", "NONE"]
    row = out.xs("NONE", level="i")
    assert row["Year"].isna().all() and row["Onset"].isna().all()
    assert row["Month"].tolist() == [3]


def _cook_cover(rows):
    return pd.DataFrame(rows, columns=["hh", "HHID", "year", "month"])


def test_bridge_and_signed_months_preserve_order_types_and_primary_blank(monkeypatch):
    keys = ["ag-only", "primary-blank", "unresolved", "same", "negative",
            "year-edge", "missing-shock-month", "no-year", "reported-year",
            "primary-target-missing"]
    shocks = _shock_rows(keys)
    # GH #1917: the no-year row records follow-ups, so it is served and its
    # month is admitted like any other (an unadmitted label would refuse).
    shocks["h16q02a"] = pd.Categorical([
        "March", "May", "June", "March", "mAy", "December", None, "July",
        "JaNuArY", "March",
    ])
    shocks["h16q2y"] = pd.Categorical(["2015"] * 7 + [None, "2104", "2015"])
    shocks["h16q02b"] = [2.0, 2.0, 2.0, 0.0, 14.0, 2.0, None, 3.0, 2.0, 1.0]
    cover = _cook_cover([
        ("same", "SAME", 2015, 3), ("negative", "NEGATIVE", 2015, 4),
        ("primary-blank", "PRIMARY-BLANK", 2015, None),
        ("year-edge", "YEAR-EDGE", 2016, 1),
        ("missing-shock-month", "MISSING", 2015, 6), ("no-year", "NO-YEAR", 2015, 7),
        ("reported-year", "REPORTED", 2104, 1),
        ("primary-target-missing", None, 2015, 8),
    ])
    agriculture = _cook_cover([
        ("primary-target-missing", "VALID-AG-TARGET", 2015, 5),
        ("primary-blank", "PRIMARY-BLANK", 2015, 9),
        ("ag-only", "AG-ONLY", 2015, 9),
        ("ag-only", "AG-ONLY", 2015, 9),  # an exact duplicate is harmless
    ])
    originals = [f.copy(deep=True) for f in (shocks, cover, agriculture)]
    with pytest.warns(UserWarning, match="unresolved hh/HHID bridge for 1 of 10"):
        out = _run(monkeypatch, shocks, cover, agriculture)
    for frame, original in zip((shocks, cover, agriculture), originals):
        pd.testing.assert_frame_equal(frame, original, check_exact=True)

    expected_keys = [
        "AG-ONLY", "PRIMARY-BLANK", "unresolved", "SAME", "NEGATIVE",
        "YEAR-EDGE", "MISSING", "NO-YEAR", "REPORTED", "VALID-AG-TARGET",
    ]
    expected_labels = [f"Shock {key}" for key in keys]
    idx = pd.MultiIndex.from_arrays(
        [pd.Index(expected_keys), pd.Index(["2015-16"] * 10), pd.Categorical(expected_labels)],
        names=["i", "t", "Shock"],
    )
    pd.testing.assert_index_equal(out.index, idx, exact=True)
    pd.testing.assert_series_equal(out["Year"], pd.Series(
        pd.array([2015] * 7 + [None, None, 2015], dtype="Int64"), index=idx, name="Year"))
    # GH #1957 supersedes the synthetic 2104 pass-through, even when the
    # cover happens to use the same year. The independent month survives.
    assert any(r["wave"] == "2015-16" and r["column"] == "Year"
               and r["n"] == 10 and r["out_of_range"] == 1
               for r in DP.datetime_reports("Uganda", "shocks"))
    pd.testing.assert_series_equal(out["Month"], pd.Series(
        pd.array([3, 5, 6, 3, 5, 12, None, 7, 1, 3], dtype="Int64"), index=idx, name="Month"))
    pd.testing.assert_series_equal(out["Onset"], pd.Series(
        pd.array([6, None, None, 0, -1, 1, None, None, None, 2], dtype="Int64"),
        index=idx, name="Onset"))
    pd.testing.assert_series_equal(out["Duration"], pd.Series(
        [2.0, 2.0, 2.0, 0.0, 14.0, 2.0, float("nan"), 3.0, 2.0, 1.0],
        index=idx, name="Duration"))
    assert list(out.columns) == [
        "Year", "Month", "Onset", "Duration", "AffectedIncome", "AffectedAssets",
        "AffectedProduction", "AffectedConsumption", "HowCoped0", "HowCoped1", "HowCoped2",
        "Experienced",
    ]
    for col, value in zip(out.columns[4:8], (True, False, True, False)):
        assert out[col].dtype.name == "boolean" and bool(out[col].eq(value).all())
    assert out["Experienced"].dtype.name == "boolean" and bool(out["Experienced"].eq(False).all())
    for col in out.columns[8:11]:
        assert isinstance(out[col].dtype, pd.CategoricalDtype) and bool(out[col].eq("Coped").all())


@pytest.mark.parametrize("bad", ["Mar", "mars", " March ", 3, "holiday"])
def test_retained_unmatched_row_still_refuses_bad_cooked_month(monkeypatch, bad):
    shocks = _shock_rows(["key-with-no-cover"])
    shocks["h16q02a"] = pd.Categorical([bad])
    with pytest.raises(ValueError):
        _run(monkeypatch, shocks, _cover(["other"], ["OTHER"]),
             _cover(["yet-another"], ["AG"]))


def test_ambiguous_month_for_same_target_still_refuses_before_parsing(monkeypatch):
    shocks = _shock_rows(["key"])
    shocks["h16q02a"] = pd.Categorical(["not a month"])
    cover = _cook_cover([("key", "SAME", 2015, 3), ("key", "SAME", 2015, 4)])
    with pytest.raises(ValueError, match="ambiguous hh/HHID bridge"):
        _run(monkeypatch, shocks, cover, _cover(["other"], ["OTHER"]))


def test_present_invalid_primary_cover_month_does_not_fall_back(monkeypatch):
    with pytest.raises(ValueError):
        _run(monkeypatch, _shock_rows(["key"]), _cover(["key"], ["SAME"], month=13),
             _cover(["key"], ["SAME"], month=10))


@pytest.mark.skipif(shutil.which("make") is None, reason="needs GNU Make")
def test_w15_internal_month_stock_writer_and_replay(tmp_path, monkeypatch):
    # Only the raw reader is substituted. The actual producer, writer,
    # ordinary Country cache and same-wave report replay are exercised.
    config = tmp_path / "countries"
    country_config = config / "Uganda"
    wave_config = country_config / "2015-16" / "_"
    wave_config.mkdir(parents=True)
    (country_config / "_").mkdir()
    (country_config / "_/data_scheme.yml").write_text(textwrap.dedent("""\
        Country: Uganda
        Waves: ['2015-16']
        Data Scheme:
          shocks:
            index: (i, t, Shock)
            Year: int
            Onset: int
            Duration: float
        """))
    (wave_config / "data_info.yml").write_text("shocks: null\n")
    # Include the wave's existing script route, not a country Make compiler.
    (country_config / "_/Makefile").write_text(
        "LSMS_DATA_ROOT ?= $(LSMS_DATA_DIR)\n"
        f"PYTHON ?= {sys.executable}\n"
        "../%/_/shocks.parquet: ../%/_/shocks.py\n"
        "\tcd ../$*/_/ && $(PYTHON) shocks.py\n"
        "$(LSMS_DATA_ROOT)/Uganda/%/_/shocks.parquet: ../%/_/shocks.py\n"
        "\tcd ../$*/_/ && $(PYTHON) shocks.py\n")
    read_count = tmp_path / "fixture-reads.log"
    read_count.write_text("")
    shocks = _shock_rows(["ag", "primary", "no-shock-month"])
    shocks["h16q02a"] = ["May", "March", None]
    frames = {
        "../Data/GSEC16.dta": shocks,
        "../Data/gsec1.dta": _cook_cover([
            ("primary", "PRIMARY", 2015, None), ("no-shock-month", "NO-MONTH", 2015, 9)]),
        "../Data/AGSEC1.dta": _cook_cover([
            ("ag", "AG", 2015, 3), ("primary", "PRIMARY", 2015, 9)]),
    }
    # JSON fixture is generated only from the invented in-memory frames.
    payload = {key: f.to_json() for key, f in frames.items()}
    seam = textwrap.dedent(f"""\
        import os
        from pathlib import Path
        from io import StringIO
        import pandas as pd
        from lsms_library import local_tools
        from lsms_library.paths import data_root

        def _invented(path, **kwargs):
            assert kwargs.get("convert_categoricals", True)
            assert data_root().resolve() == Path(os.environ["LSMS_DATA_DIR"]).resolve()
            assert data_root().resolve().is_relative_to(Path(__file__).resolve().parents[4])
            frame = pd.read_json(StringIO({payload!r}[path]))
            with open({str(read_count)!r}, "a") as log:
                log.write(path + "\\n")
            return frame

        local_tools.get_dataframe = _invented
        """)
    (wave_config / "shocks.py").write_text(seam + SCRIPT.read_text())
    # The occurrence rule the script loads by path (GH #1917).
    (country_config / "_/uganda_shocks.py").write_bytes(
        (UGANDA / "_" / "uganda_shocks.py").read_bytes())
    private_data = tmp_path / "data"
    private_data.mkdir()
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(config))
    monkeypatch.setenv("LSMS_DATA_DIR", str(private_data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_MAKE_JOBS", "1")
    for key in ("LSMS_NO_CACHE", "VAR_DIR", "LSMS_DATA_ROOT", "LSMS_MAKE_BUILD_STACK"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setattr(C, "_REBUILD_HISTORY", {})
    ledger = {}
    monkeypatch.setattr(C, "_DATETIME_LEDGER", ledger)
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", ledger)
    countries_root.cache_clear()
    C.data_root.cache_clear()
    try:
        c = C.Country("Uganda", preload_panel_ids=False)
        cold = c.shocks()
        assert len(cold) == 3
        assert not {"Derivation", "h16q02a", "start_date", "end_date"} & set(cold.columns)
        own = cold.reset_index().set_index("i")["Onset"]
        assert own["AG"] == -2 and pd.isna(own["PRIMARY"]) and pd.isna(own["NO-MONTH"])
        wave_file = private_data / "Uganda/2015-16/_/shocks.parquet"
        country_file = private_data / "Uganda/var/shocks.parquet"
        reports = local_tools.read_parquet_datetime_audit(wave_file)
        attached, year = reports
        assert (year["column"], year["parsed"], year["out_of_range"]) == ("Year", 3, 0)
        assert (attached["country"], attached["table"], attached["wave"],
                attached["column"], attached["kind"]) == (
                    "Uganda", "shocks", "2015-16", "h16q02a", "month")
        assert (attached["n"], attached["parsed"], attached["missing"],
                attached["imputed_month"], attached["imputed_day"]) == (3, 2, 1, 0, 0)
        assert not attached.get("from_cache", False)
        # Ordinary Country aggregation replays the Wave stamp when it reads
        # the produced Wave parquet, even in this cold Country call.
        replayed = [{**r, "from_cache": True} for r in reports]
        assert local_tools.read_parquet_datetime_audit(country_file) == replayed
        assert DP.partial_date_inputs().empty
        assert read_count.read_text().splitlines() == list(frames)
        paths = (wave_file, country_file, read_count)
        snapshots = {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in paths}
        DP._clear_datetime_reports()
        C._replay_wave_stamp(wave_file, "Uganda", "shocks", "2013-14")
        assert not DP.datetime_reports("Uganda", "shocks")
        pd.testing.assert_frame_equal(
            C.Country("Uganda", preload_panel_ids=False).shocks(), cold, check_exact=True)
        assert DP.datetime_reports("Uganda", "shocks") == replayed
        assert {p: (p.read_bytes(), p.stat().st_mtime_ns) for p in paths} == snapshots
    finally:
        countries_root.cache_clear()
        C.data_root.cache_clear()


@pytest.mark.requires_s3
def test_every_valid_source_row_is_served_under_a_covers_id():
    """Oracle: the source files, read directly, against ``Country.shocks()``."""
    import lsms_library as ll

    data = UGANDA / "2015-16" / "Data"
    shocks = get_dataframe(str(data / "GSEC16.dta"), convert_categoricals=False)
    # A row is a reported shock (h16q01 code 1, Yes) or carries a year (GH #1917).
    valid = shocks[shocks["h16q2y"].notna() | shocks["h16q01"].eq(1)]
    pairs = pd.concat(
        get_dataframe(str(data / name), convert_categoricals=False)[["hh", "HHID"]]
        for name in ("gsec1.dta", "AGSEC1.dta")).drop_duplicates()
    assert not pairs["hh"].duplicated().any()
    target = valid["HHID"].map(pairs.set_index("hh")["HHID"])
    assert target.notna().all(), "a valid shock row names a key no cover records"

    walk = json.loads((UGANDA / "_" / "updated_ids.json").read_text()).get("2015-16", {})
    expected = target.map(lambda x: walk.get(x, x)).value_counts().sort_index()
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        country = ll.Country("Uganda")
        served = country.shocks(waves=["2015-16"]).reset_index()
        members = set(country.sample(waves=["2015-16"]).reset_index()["i"])
    got = served["i"].value_counts().sort_index()
    pd.testing.assert_series_equal(got, expected, check_names=False)
    assert set(served["i"]) <= members

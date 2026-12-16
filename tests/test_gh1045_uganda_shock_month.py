"""GH #1045: keep the Uganda 2013-14 shock-month semantics during migration.

Use the shipped script's reader/writer seam, as in the separate 2015-16
GH #1434 bridge test. Fixtures stand in for cooked, labelled source frames.
No survey file or cache is needed.
"""
from __future__ import annotations

import runpy
import shutil
import textwrap
import sys

import pandas as pd
import pytest

from lsms_library import country as C, datetime_parse as DP, local_tools
from lsms_library.paths import countries_root
from lsms_library.shock_events import ShockDateWarning


SCRIPT = countries_root() / "Uganda" / "2013-14" / "_" / "shocks.py"
MONTHS = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)


def _shocks(rows):
    frame = pd.DataFrame(rows, columns=["HHID", "h16q00", "h16q2y",
                                        "h16q02a", "h16q02b"])
    frame = frame.astype({"h16q2y": "category", "h16q02a": "category"})
    # Invented occurrence answer No with recorded follow-ups (GH #1917): THE
    # RULE serves every row; the stock path emits the dated rows that reach the
    # cover and the rest are appended (test_gh1917_uganda_shocks_occurrence.py).
    return frame.assign(
        h16q01="No", h16q3a="Yes", h16q3b="No", h16q3c=None, h16q3d="Yes",
        h16q4a="Used savings", h16q4b="Nothing else", h16q4c=None,
    )


def _cover(rows):
    return pd.DataFrame(rows, columns=["HHID", "year", "month"])


@pytest.fixture(autouse=True)
def _isolated_parse_reports(monkeypatch):
    ledger = {}
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", ledger)
    monkeypatch.setattr(C, "_DATETIME_LEDGER", ledger)


def _run(monkeypatch, shocks, cover, *, receipt=None):
    frames = {"../Data/GSEC16.dta": shocks, "../Data/GSEC1.dta": cover}
    written = []

    def reader(path, convert_categoricals=True, **kwargs):
        assert convert_categoricals, "the fixture supplies cooked value labels"
        return frames[str(path)].copy(deep=True)

    def writer(frame, name, **kwargs):
        written.append((name, frame.copy(deep=True)))
        if receipt is not None:
            receipt.update(kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(local_tools, "get_dataframe", reader)
        patch.setattr(local_tools, "to_parquet", writer)
        # The legacy script appends a relative directory at import time.
        patch.setattr(sys, "path", sys.path.copy())
        runpy.run_path(str(SCRIPT))

    ((name, frame),) = written
    assert name == "shocks.parquet"
    return frame


def test_reported_year_month_precision_and_native_frame(monkeypatch):
    rows = [
        (f"hh-{i:02d}", f"shock-{i:02d}", "2013" if i == 12 else "2014",
         month, 0.0 if i == 1 else 14.0 if i == 2 else 2.0)
        for i, month in enumerate(MONTHS, 1)
    ]
    rows.insert(1, ("hh-no-year", "excluded-year", None, "April", 3.0))
    rows.insert(6, ("hh-no-cover", "excluded-cover", "2014", "June", 4.0))
    rows.extend([
        ("hh-01", "month-not-reported", "2014", None, None),
        ("hh-blank-cover-month", "cover-month-not-reported", "2014", "May", 1.0),
    ])
    covers = [
        (f"hh-{i:02d}", 2014, 1 if i in (1, 2, 12) else 12)
        for i in range(1, 13)
    ]
    covers.extend([("hh-no-year", 2014, 6), ("hh-blank-cover-month", 2014, None)])
    out = _run(monkeypatch, _shocks(rows), _cover(list(reversed(covers))))

    keys = [(f"hh-{i:02d}", f"shock-{i:02d}") for i in range(1, 13)]
    keys += [("hh-01", "month-not-reported"),
             ("hh-blank-cover-month", "cover-month-not-reported"),
             # GH #1917: served after the stock rows, with no Onset.
             ("hh-no-year", "excluded-year"), ("hh-no-cover", "excluded-cover")]
    n = len(keys)
    expected = pd.DataFrame({
        "i": [i for i, _ in keys],
        "t": ["2013-14"] * n,
        "Shock": pd.Categorical([shock for _, shock in keys]),
        "Year": pd.array([2014] * 11 + [2013, 2014, 2014, pd.NA, 2014], dtype="Int64"),
        "Month": pd.array(list(range(1, 13)) + [pd.NA, 5, 4, 6], dtype="Int64"),
        # Same month, month after interview, year boundary and two blanks
        # are all distinct. Duration is the source answer, not this offset.
        "Onset": pd.array([0, -1, 9, 8, 7, 6, 5, 4, 3, 2, 1, 1,
                           pd.NA, pd.NA, pd.NA, pd.NA], dtype="Int64"),
        "Duration": pd.Series([0.0, 14.0] + [2.0] * 10 + [None, 1.0, 3.0, 4.0],
                              dtype="float64"),
        "AffectedIncome": pd.array([True] * n, dtype="boolean"),
        "AffectedAssets": pd.array([False] * n, dtype="boolean"),
        "AffectedProduction": pd.array([pd.NA] * n, dtype="boolean"),
        "AffectedConsumption": pd.array([True] * n, dtype="boolean"),
        "HowCoped0": pd.Categorical(["Used savings"] * n),
        "HowCoped1": pd.Categorical(["Nothing else"] * n),
        "HowCoped2": pd.Categorical.from_codes(
            [-1] * n, categories=pd.Index([], dtype="object")),
        "Experienced": pd.array([False] * n, dtype="boolean"),
    }).set_index(["i", "t", "Shock"])
    pd.testing.assert_frame_equal(out, expected, check_exact=True)


@pytest.mark.parametrize("token", ["Jan", "Janvier", " March ", 1, "Christmas"])
def test_noncanonical_month_token_does_not_silently_parse(monkeypatch, token):
    # The shared month parser accepts all four inputs. The current cooked
    # producer requires full English labels, and malformed is not missing.
    shocks = _shocks([("hh-01", "shock-01", "2014", token, 2.0)])
    cover = _cover([("hh-01", 2014, 6)])
    receipt = {}
    with pytest.raises(ValueError):
        _run(monkeypatch, shocks, cover, receipt=receipt)
    assert receipt == {} and DP.datetime_reports() == []

def test_actual_wave_report_is_internal_and_replays_only_for_its_wave(monkeypatch, tmp_path):
    shocks = _shocks([
        ("hh-01", "negative", "2014", "FEBRUARY", 0.0),
        ("hh-01", "no-month", "2014", None, 2.0),
        ("hh-02", "reported-year", "2104", "JanUaRy", 14.0),
        ("hh-03", "own-cover-month-missing", "2014", "March", None),
    ])
    cover = _cover([("hh-01", 2014, 1), ("hh-02", 2104, 1), ("hh-03", 2014, None)])
    receipt = {}
    before = [f.copy(deep=True) for f in (shocks, cover)]
    result = _run(monkeypatch, shocks, cover, receipt=receipt)
    for original, snapshot in zip((shocks, cover), before):
        pd.testing.assert_frame_equal(original, snapshot, check_exact=True)
    pd.testing.assert_series_equal(result["Onset"].reset_index(drop=True),
        pd.Series(pd.array([-1, pd.NA, pd.NA, pd.NA], dtype="Int64"), name="Onset"))
    # GH #1957 supersedes the invented 2104 pass-through. The month survives.
    assert result["Year"].tolist() == [2014, 2014, pd.NA, 2014]
    assert result["Month"].tolist() == [2, pd.NA, 1, 3]
    assert not {"Derivation", "start_date", "end_date", "h16q02a"} & set(result.columns)
    reports = receipt["datetime_audit"]
    report, year = reports
    assert (year["column"], year["n"], year["parsed"], year["out_of_range"]) == ("Year", 4, 3, 1)
    assert (report["country"], report["wave"], report["table"], report["column"],
            report["kind"]) == ("Uganda", "2013-14", "shocks", "h16q02a", "month")
    assert (report["n"], report["parsed"], report["missing"],
            report["imputed_day"], report["imputed_month"]) == (4, 3, 1, 0, 0)
    assert DP.partial_date_inputs().empty
    path = tmp_path / "invented-shocks.parquet"
    local_tools.to_parquet(result.copy(deep=True), path, absolute_path=True, **receipt)
    assert local_tools.read_parquet_datetime_audit(path) == reports
    DP._clear_datetime_reports()
    C._replay_wave_stamp(path, "Uganda", "shocks", "2015-16")
    assert DP.datetime_reports() == []
    with pytest.warns(ShockDateWarning, match="1 recorded year"):
        C._replay_wave_stamp(path, "Uganda", "shocks", "2013-14")
    assert DP.datetime_reports() == [{**r, "from_cache": True} for r in reports]
    assert DP.wave_datetime_audit("Uganda", "shocks", "2013-14") is None
    assert DP.partial_date_inputs().empty


@pytest.mark.skipif(shutil.which("make") is None, reason="GNU Make required for both script paths")
def test_stock_country_backends_carry_wave_report_through_cold_and_warm(tmp_path, monkeypatch):
    # A stand-alone Uganda-shaped fixture. It feeds invented inputs into the
    # actual changed script and lets stock Country, Wave and GNU Make run.
    # The fake country concatenator deliberately does not stamp diagnostics.
    config = tmp_path / "countries"
    u = config / "Uganda"
    u.mkdir(parents=True)
    (u / "_").mkdir()
    for wave in ("2013-14", "2015-16"):
        (u / wave / "_").mkdir(parents=True)
        (u / wave / "_/data_info.yml").write_text("shocks: null\n")
    schema = """Country: Uganda
Waves: ['2013-14', '2015-16']
Data Scheme:
  shocks:
    index: (i, t, Shock)
    Year: int
    Onset: int
    Duration: float
    materialize: make
"""
    (u / "_/data_scheme.yml").write_text(schema)
    intro = textwrap.dedent("""
        import pandas as pd
        from lsms_library import local_tools
        def invented(path, **kwargs):
            assert kwargs.get("convert_categoricals", True)
            if path == "../Data/GSEC1.dta":
                return pd.DataFrame({"HHID": ["h"], "year": [2014], "month": [1]})
            assert path == "../Data/GSEC16.dta", path
            return pd.DataFrame({
                "HHID": ["h", "h"], "h16q00": ["Drought", "Flood"], "h16q01": ["No", "No"],
                "h16q2y": pd.Categorical(["2014", "2014"]),
                "h16q02a": pd.Categorical(["February", None]),
                "h16q02b": [0.0, 2.0], "h16q3a": ["Yes", "Yes"],
                "h16q3b": ["No", "No"], "h16q3c": ["Yes", "Yes"], "h16q3d": ["No", "No"],
                "h16q4a": ["Used savings", "Used savings"],
                "h16q4b": [None, None], "h16q4c": [None, None]})
        local_tools.get_dataframe = invented
    """)
    (u / "2013-14/_/shocks.py").write_text(intro + SCRIPT.read_text())
    # The occurrence rule the script loads by path (GH #1917).
    (u / "_/uganda_shocks.py").write_bytes((SCRIPT.parents[2] / "_/uganda_shocks.py").read_bytes())
    (u / "2015-16/_/shocks.py").write_text(textwrap.dedent("""
        import pandas as pd
        from lsms_library.local_tools import to_parquet
        out = pd.DataFrame({"i": ["h2"], "t": ["2015-16"], "Shock": ["Drought"],
                            "Year": pd.array([2015], dtype="Int64"),
                            "Onset": pd.array([1], dtype="Int64"), "Duration": [2.0]})
        to_parquet(out.set_index(["i", "t", "Shock"]), "shocks.parquet")
    """))
    (u / "_/shocks.py").write_text(textwrap.dedent("""
        import pandas as pd
        from pathlib import Path
        from lsms_library.paths import data_root
        from lsms_library.local_tools import to_parquet
        root = data_root("Uganda")
        assert root.is_relative_to(Path(__file__).resolve().parents[3])
        f = pd.concat([pd.read_parquet(root / w / "_/shocks.parquet")
                       for w in ("2013-14", "2015-16")])
        to_parquet(f, root / "var/shocks.parquet", absolute_path=True)
    """))
    (u / "_/Makefile").write_text(
        "LSMS_DATA_ROOT ?= $(LSMS_DATA_DIR)\n"
        "VAR_DIR ?= $(LSMS_DATA_ROOT)/Uganda/var\n"
        f"PYTHON ?= {sys.executable}\n"
        "../%/_/shocks.parquet: ../%/_/shocks.py\n"
        "\tcd ../$*/_/ && $(PYTHON) shocks.py\n"
        "$(LSMS_DATA_ROOT)/Uganda/%/_/shocks.parquet: ../%/_/shocks.py\n"
        "\tcd ../$*/_/ && $(PYTHON) shocks.py\n"
        "$(VAR_DIR)/shocks.parquet: shocks.py "
        "$(LSMS_DATA_ROOT)/Uganda/2013-14/_/shocks.parquet "
        "$(LSMS_DATA_ROOT)/Uganda/2015-16/_/shocks.parquet\n"
        "\t$(PYTHON) shocks.py\n")
    frozen = {p: p.read_bytes() for p in config.rglob("*") if p.is_file()}
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(config))
    countries_root.cache_clear()
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_MAKE_JOBS", "1")
    for key in ("LSMS_NO_CACHE", "VAR_DIR", "LSMS_DATA_ROOT", "LSMS_MAKE_BUILD_STACK"):
        monkeypatch.delenv(key, raising=False)
    outputs = {}
    monkeypatch.setattr(C, "_REBUILD_HISTORY", {})
    for backend in ("dvc", "make"):
        C._REBUILD_HISTORY.clear()
        data = tmp_path / backend
        data.mkdir()
        monkeypatch.setenv("LSMS_DATA_DIR", str(data))
        monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
        C.data_root.cache_clear()
        DP._clear_datetime_reports()
        c = C.Country("Uganda", preload_panel_ids=False)
        cold = c.shocks()
        path = data / "Uganda/var/shocks.parquet"
        assert path.is_file()
        dates, year = local_tools.read_parquet_datetime_audit(path)
        assert (year["column"], year["parsed"], year["out_of_range"]) == ("Year", 2, 0)
        assert (dates["country"], dates["table"], dates["wave"], dates["column"],
                dates["kind"], dates["parsed"], dates["missing"]) == (
                    "Uganda", "shocks", "2013-14", "h16q02a", "month", 1, 1)
        assert dates["imputed_day"] == dates["imputed_month"] == 0
        assert not {"Derivation", "h16q02a", "start_date", "end_date"} & set(cold.columns)
        assert len(cold) == 3
        assert any(r["wave"] == "2013-14" for r in DP.datetime_reports("Uganda", "shocks"))
        assert DP.partial_date_inputs().empty
        def file_state():
            info = path.stat()
            return info.st_ino, info.st_mtime_ns, path.read_bytes()

        frozen_output = file_state()
        DP._clear_datetime_reports()
        pd.testing.assert_frame_equal(c.shocks(), cold, check_exact=True)
        warm, warm_year = DP.datetime_reports("Uganda", "shocks")
        assert warm_year == {**year, "from_cache": True}
        assert warm["from_cache"] is True and warm["wave"] == "2013-14"
        DP._clear_datetime_reports()
        assert len(c.shocks(waves=["2015-16"])) == 1
        assert not DP.datetime_reports("Uganda", "shocks")
        assert file_state() == frozen_output
        outputs[backend] = cold
    pd.testing.assert_frame_equal(outputs["dvc"].sort_index(axis=1), outputs["make"].sort_index(axis=1),
                                  check_exact=True)
    assert {p: p.read_bytes() for p in config.rglob("*") if p.is_file()} == frozen

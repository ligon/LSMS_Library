"""Ordinary Tanzania plot publication using stock producers and invented Stata."""

from contextlib import contextmanager
from contextvars import Context
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _country_publication, country, local_tools
from lsms_library.paths import countries_root, data_root
from tests.test_gh1196_parquet_index_policy import _exact
from tests.test_gh1831_tanzania_livestock_publication import _receipt

MODERN = ["2019-20", "2020-21"]
OLD = ["2008-09", "2010-11", "2012-13", "2014-15"]
TABLES = ["plot_inputs", "plot_labor"]
SOURCE = Path(ll.__file__).resolve().parent / "countries/Tanzania"
pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("make") is None,
    reason="requires the existing Linux publication gate and GNU Make",
)


def _stata(tz, wave, member, data):
    dst = tz / wave / "Data" / member
    dst.parent.mkdir(exist_ok=True)
    pd.DataFrame(data).to_stata(dst, version=118, write_index=False,
                               time_stamp=datetime(2000, 1, 1))


@pytest.fixture
def stock(tmp_path, monkeypatch):
    configs = tmp_path / "countries"
    tz = configs / "Tanzania"
    for folder in ("", "2008-15", *MODERN):
        target = tz / folder / "_"
        target.mkdir(parents=True)
        for file in (SOURCE / folder / "_").iterdir():
            # The four-round leaf reads pinned NPS members. The mixed
            # test installs an independent generated UPD leaf in its place.
            if folder == "2008-15" and file.name in ("plot_inputs.py", "plot_labor.py"):
                continue
            if file.is_file() and (file.suffix in {".py", ".org", ".yml"} or file.name == "Makefile"):
                shutil.copyfile(file, target / file.name)

    # Sample remains on its actual all-wave public join path. These covers
    # are generated prerequisites, not old plot evidence or new weight rules.
    _stata(tz, "2008-15", "upd4_hh_a.dta", {
        "r_hhid": [f"fixture-upd-{i}" for i in (1, 2, 3, 4)],
        "round": [1, 2, 3, 4], "clusterid": [101, 102, 103, 104],
        "weight": [2., 3., 4., 5.], "strataid": [1, 1, 2, 2],
        "urb_rur": ["RURAL"] * 4,
    })
    _stata(tz, "2019-20", "HH_SEC_A.dta", {
        "sdd_hhid": ["fixture-sdd"], "clusterid": ["cluster-sdd"],
        "sdd_cluster": ["frame-sdd"], "y4_hhid": ["fixture-parent-sdd"],
        "sdd_weights": [2.], "strataid": ["East"], "sdd_rural": ["RURAL"],
    })
    _stata(tz, "2020-21", "hh_sec_a.dta", {
        "y5_hhid": ["fixture-y5"], "y5_cluster": ["cluster-y5"],
        "y5_crossweight": [3.], "y5_panelweight": [4.],
        "strataid": ["West"], "y5_rural": ["URBAN"],
    })

    crosswalk = {w: {} for w in [*OLD, *MODERN]}
    for k, (wave, native_i, native_plot, suffix, stem) in enumerate((
        ("2019-20", "sdd_hhid", "plotnum", "sdd", "AG_SEC_"),
        ("2020-21", "y5_hhid", "plot_id", "y5", "ag_sec_"),
    )):
        raw_i = f"fixture-{suffix}"
        plot = 7 + k
        crosswalk[wave][raw_i] = f"fixture-panel-{suffix}"
        # Two applications of the same product in 3A exercise the crop-null
        # reduction key. Plot 2 is a singleton with a recorded liquid unit.
        a = {
            native_i: [raw_i, raw_i], native_plot: [plot, plot + 10],
            "ag3a_41": [2, 2], "ag3a_42": [0, 0], "ag3a_43": [2, 2], "ag3a_44": [0, 0],
            "ag3a_45": [0, 0],
            "ag3a_47": [1, 2], "ag3a_48": [2, 0], "ag3a_49": [2 + k, 0], "ag3a_51": [0, 0],
            "ag3a_54": [1, 2], "ag3a_55": [2, 0], "ag3a_56": [5 + k, 0], "ag3a_58": [51, 0],
            "ag3a_60": [2, 1], "ag3a_62_1": [0, 250 + k], "ag3a_62_2": [1, 3],
            "ag3a_63": [0, 0], "ag3a_65a": [2, 2], "ag3a_65b_1": [0, 0],
            "ag3a_65b_2": [1, 1], "ag3a_65c": [0, 0],
            "ag3a_73": [1, 2],
        }
        for task in (1, 2, 3):
            for slot in "abcd":
                a[f"ag3a_74_{task}{slot}"] = [float("nan"), float("nan")]
        a.update({"ag3a_74_1a": [2 + k, 31], "ag3a_74_3c": [3, 32],
                  "ag3a_74_2b": [900, 33],  # clamped, not added to the days
                  "ag3a_74_1d": [101 + k, 34], "ag3a_74_3d": [13, 35]})
        if k == 0:
            # The SDD family block as released: 3 task gates and 30 worker
            # roster-ID slots, repeated in the time file below.
            a.update({"ag3a_72a": [1, 1], "ag3a_72e": [1, 1], "ag3a_72i": [1, 1]})
            for task in "bfj":
                for slot in range(2, 11):
                    a[f"ag3a_72{task}_{slot}"] = [float("nan"), float("nan")]
            a.update({"ag3a_72b_1": [51, 52], "ag3a_72f_1": [53, 54],
                      "ag3a_72j_1": [55, 56]})
        else:
            # The Y5 family block as released: 3 task gates, 30 worker-ID
            # slots and 30 day slots in the one file (the 2020-21 script
            # refuses anything else, review of PR 2200, F1).
            a.update({"ag3a_72a": [1, 1], "ag3a_72e": [1, 1], "ag3a_72i": [1, 1]})
            for task in "bfjcgk":
                for slot in range(1, 11):
                    a[f"ag3a_72{task}_{slot}"] = [float("nan"), float("nan")]
            a.update({"ag3a_72c_1": [4., float("nan")],
                      "ag3a_72g_2": [2., float("nan")],
                      "ag3a_72k_1": [3., float("nan")]})
        _stata(tz, wave, stem + ("3A.dta" if k == 0 else "3a.dta"), a)
        if k == 0:
            # GH #2003: SDD's family DAYS are in the companion time file, in
            # another row order and plot-key dtype, beside hours-per-day slots
            # that are never summed. Plot 17's listed members report zero
            # days, which is served (a listed member without days is refused).
            t = {native_i: [raw_i, raw_i], native_plot: [plot + 10.0, float(plot)],
                 "ag3a_72a": [1, 1], "ag3a_72e": [1, 1], "ag3a_72i": [1, 1],
                 "ag3a_72b_1": [52, 51], "ag3a_72f_1": [54, 53], "ag3a_72j_1": [56, 55]}
            for task in "bfjcgkdhl":
                for slot in range(2 if task in "bfj" else 1, 11):
                    t[f"ag3a_72{task}_{slot}"] = [float("nan"), float("nan")]
            t.update({"ag3a_72c_1": [0., 5.], "ag3a_72g_1": [0., 2.],
                      "ag3a_72k_1": [0., 4.], "ag3a_72d_1": [float("nan"), 600.],
                      "ag3a_72h_1": [float("nan"), 600.], "ag3a_72l_1": [float("nan"), 600.]})
            _stata(tz, wave, "AG_SEC_3A_time.dta", t)
        _stata(tz, wave, stem + ("4A.dta" if k == 0 else "4a.dta"), {
            native_i: [raw_i, raw_i], native_plot: [plot, plot], "cropid": [31, 32],
            "ag4a_10_1": [7 + k, 13 + k], "ag4a_10_2": [2, 5],
            "ag4a_10c_1": [2., float("nan")], "ag4a_10c_2": [3., float("nan")],
            "ag4a_12": [11., float("nan")], "ag4a_08": [1, 2],
        })
        # The short rains (GH #2097): the same plot, products and crop code again, so
        # adding the two seasons would show.
        short = {c.replace("ag3a_", "ag3b_"): v for c, v in a.items()
                 if not c.startswith(("ag3a_72", "ag3a_73", "ag3a_74"))}
        short.update({"ag3b_49": [100 + k, 0], "ag3b_54": [2, 2], "ag3b_55": [0, 0],
                      "ag3b_56": [0, 0], "ag3b_58": [0, 0], "ag3b_51": [401, 0], "ag3b_60": [2, 2],
                      "ag3b_62_1": [0, 0]})
        blank = float("nan")
        short.update({"ag3b_72a": [1, blank], "ag3b_72e": [2, blank],
                      "ag3b_72i": [2, blank], "ag3b_73": [1, blank]})
        for task in "bfj":
            for slot in range(1, 11):
                short[f"ag3b_72{task}_{slot}"] = [blank, blank]
        short["ag3b_72b_1"] = [4, blank]
        for task in (1, 2, 3):
            for suffix in "abcd":
                short[f"ag3b_74_{task}{suffix}"] = [0., blank]
        short.update({"ag3b_74_1a": [7., blank], "ag3b_74_3d": [725., blank]})
        days = {f"ag3b_72{task}_{slot}": [blank, blank]
                for task in "cgkdhl" for slot in range(1, 11)}
        days["ag3b_72c_1"] = [19., blank]
        if k == 0:
            time = {c: v for c, v in short.items()
                    if c.startswith("ag3b_72") or c in (native_i, native_plot)}
            _stata(tz, wave, "AG_SEC_3B_time.dta", {**time, **days})
            for question in ("03", "10", "18", "15", "25", "28a", "28d"):
                short[f"ag3b_{question}"] = [1., blank]
        else:
            short.update(days)
            short["ag3b_00"] = [1, 2]
        _stata(tz, wave, stem + ("3B.dta" if k == 0 else "3b.dta"), short)
        _stata(tz, wave, stem + ("4B.dta" if k == 0 else "4b.dta"), {
            native_i: [raw_i], native_plot: [plot], "cropid": [31],
            "ag4b_10_1": [21 + k], "ag4b_10_2": [2], "ag4b_10c_1": [4.], "ag4b_10c_2": [3.],
            "ag4b_12": [12.], "ag4b_08": [2],
        })

    (tz / "_/panel_ids.json").write_text("{}")
    (tz / "_/updated_ids.json").write_text(json.dumps(crosswalk))
    for name in ("LSMS_NO_CACHE", "LSMS_DATE_STRICT", "MAKEFILES",
                 "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS", "VAR_DIR", "LSMS_DATA_ROOT",
                 "_LSMS_WAVE_RESULT", "_LSMS_WAVE_RESULT_PARENT"):
        monkeypatch.delenv(name, raising=False)
    for key, val in {
        "LSMS_COUNTRIES_ROOT": str(configs), "LSMS_DATA_DIR": str(tmp_path / "initial"),
        "LSMS_ALLOW_INTREE_SOURCES": "1", "LSMS_SKIP_AUTH": "1",
        "LSMS_BUILD_WORKERS": "1", "LSMS_MAKE_JOBS": "1", "LSMS_BUILD_BACKEND": "dvc",
        "LSMS_ISSUES_LOG": str(tmp_path / "issues.log"),
    }.items():
        monkeypatch.setenv(key, val)
    monkeypatch.setenv("PATH", os.pathsep.join(map(str, [
        Path(sys.executable).parent, Path(shutil.which("make")).parent, "/usr/bin", "/bin",
    ])))
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        yield configs, tz
        assert not list(configs.rglob("*.parquet"))
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


@contextmanager
def _managed(tmp_path, monkeypatch, table, name):
    root = tmp_path / name
    with monkeypatch.context() as local:
        local.setenv("LSMS_DATA_DIR", str(root))
        data_root.cache_clear()
        try:
            yield root / "Tanzania/var" / f"{table}.parquet"
        finally:
            data_root.cache_clear()


def _fresh():
    return ll.Country("Tanzania", preload_panel_ids=False)


def _call(table, waves, model=None):
    return getattr(_fresh() if model is None else model, table)(waves=waves, currency=None)


def _answer(frame, table, waves):
    names = ["i", "t", "v", "plot_id"]
    cells = []
    for wave in waves:
        k = MODERN.index(wave)
        suffix = ("sdd", "y5")[k]
        plot = str(7 + k)
        other = str(17 + k)
        prefix = (f"fixture-panel-{suffix}", wave, f"cluster-{suffix}")
        if table == "plot_inputs":
            columns = ["Quantity", "Purchased", "Quantity_purchased", "Unit_purchased", "Improved",
                       "Value_purchased", "Derivation", "SourceMember", "season_year",
                       "VoucherReceipt", "VoucherReceipt1", "VoucherReceipt2"]
            names_tail = ["input", "crop", "u", "season", "input_obs"]
            long, short = "long rains", "short rains"
            rows = [
                ((plot, "Seed", "Pulses", "20l Bucket", long, "reported:4A:31"),
                 (7. + k, True, 2., "Small Cup", True, 11., None)),
                ((plot, "Seed", "Pulses", "Unknown", long, "reported:4A:32"),
                 (13. + k, False, None, None, False, None, None)),
                ((plot, "Urea", "(not crop-specific)", "Kg", long, "unresolved_observation"),
                 (7. + 2 * k, True, None, None, None, 51., None)),
                ((other, "Herbicide", "(not crop-specific)", "Millilitre", long, "unresolved_observation"),
                 (250. + k, False, None, None, None, 0., None)),
                ((plot, "Seed", "Pulses", "20l Bucket", short, "reported:4B:31"),
                 (21. + k, True, 4., "Small Cup", False, 12., None)),
                ((plot, "Urea", "(not crop-specific)", "Kg", short, "unresolved_observation"),
                 (100. + k, True, None, None, None, 401., None)),
            ]
            def source(index):
                part = "4" if index[1] == "Seed" else "3"
                part += "A" if index[4] == long else "B"
                return f"3885/AG_SEC_{part}.dta" if k == 0 else f"5639/ag_sec_{part.lower()}.dta"
            rows = [(key, (*observed, source(key), None, "unasked", None, None))
                    for key, observed in rows]
        else:
            # GH #2115, ruling A1 (c) (2026-12-19): the fixture's plot 17
            # answers the hire question No beside 31 + 32 + 33 recorded days
            # and 34 + 35 TSH.  Reported days win, so it serves 96 days and
            # 69 TSH (it served 0 and 0 while the gate won), and Derivation
            # names the contradiction (GH #2115 / #2142 added the column).
            columns = ["PersonDays", "Wage", "Derivation", "SourceMember", "season_year"]
            names_tail = ["source", "season"]
            # Every served day count is a member-day sum (GH #2142, U3).
            mds = "::plot_labor::member-day-sum"
            rows = [((plot, "hired"), (5. + k, 114. + k, mds)),
                    ((other, "hired"), (96., 69., "::plot_labor::gate-overruled+" + mds))]
            # 2019-20's family days come from AG_SEC_3A_time (GH #2003).
            rows.append(((plot, "family"), ((11., 9.)[k], None, mds)))
            if k == 0:
                # Plot 17's listed members recorded zero days: served as 0.
                rows.append(((other, "family"), (0., None, mds)))
            a = "3885/AG_SEC_3A.dta" if k == 0 else "5639/ag_sec_3a.dta"
            family = a.replace(".dta", "_time.dta") if k == 0 else a
            rows = [((*key, "long rains"), (*values, family if key[1] == "family" else a, None))
                    for key, values in rows]
            b = "3885/AG_SEC_3B.dta" if k == 0 else "5639/ag_sec_3b.dta"
            family = b.replace(".dta", "_time.dta") if k == 0 else b
            rows += [((plot, "family", "short rains"), (19., None, mds, family, None)),
                     ((plot, "hired", "short rains"), (7., 725., mds, b, None))]
        cells.extend((prefix + key, values) for key, values in rows)
    assert frame.index.names == names + names_tail and frame.index.is_unique
    assert list(frame.columns) == columns
    # A literal, source-role-derived oracle for all observed keys, values,
    # missingness and scalar kinds, independent of the tested builders.
    assert len(frame) == len(cells)
    for key, values in cells:
        for col, val in zip(columns, values):
            item = frame.at[key, col]
            if val is None:
                assert pd.isna(item)
            else:
                assert item == val, (key, col, item, val)


def _trace(table, target, monkeypatch, checkpoint):
    trace = {"descriptors": [], "make": [], "writes": [], "leaf": []}
    consume = country._OwnedWaveScope.consumed
    run = country.subprocess.run
    write = country.to_parquet

    def consumed(self, wave, name, retained, opened):
        result = consume(self, wave, name, retained, opened)
        if name == table and result is not None:
            trace["descriptors"].append((result.folder, result.opening_key))
        return result

    def command(args, *pos, **kwargs):
        if isinstance(args, (list, tuple)):
            if Path(args[0]).name == "make" and "-n" not in args and str(args[-1]).endswith(f"/{table}.parquet"):
                trace["make"].append(str(args[-1]))
            elif len(args) >= 2 and os.fspath(args[1]).endswith(f"/_/{table}.py"):
                trace["leaf"].append(Path(args[1]).parent.parent.name)
        return run(args, *pos, **kwargs)

    def serialize(frame, path, *args, **kwargs):
        if Path(path) == target:
            attempt = (kwargs["cache_hash"], list(kwargs["cache_waves"]),
                       "_publish_prepared_country" in kwargs)
            trace["writes"].append(attempt)
            assert frame.index.names == (["t", "i", "plot_id"]
                                         + (["input", "crop", "u", "season", "input_obs"]
                                            if table == "plot_inputs" else ["source", "season"]))
            assert frame.attrs.get("id_converted") is True
            checkpoint(attempt)
        return write(frame, path, *args, **kwargs)

    monkeypatch.setattr(country._OwnedWaveScope, "consumed", consumed)
    monkeypatch.setattr(country.subprocess, "run", command)
    monkeypatch.setattr(country, "to_parquet", serialize)
    return trace


def _assert_warm(table, target, monkeypatch, cold_wide):
    before = _receipt(target)

    def descend(self, *args, **kwargs):
        pytest.fail(f"wide warm read descended to Wave {self.year}")

    def write(*args, **kwargs):
        pytest.fail("wide warm read tried to write")

    with monkeypatch.context() as local:
        local.setattr(country.Wave, "grab_data", descend)
        local.setattr(country, "to_parquet", write)
        _exact(_call(table, MODERN), cold_wide)
    assert _receipt(target) == before


@pytest.mark.parametrize("table", TABLES)
@pytest.mark.parametrize("earlier_wave", MODERN)
@pytest.mark.parametrize("with_repo", [False, True], ids=["manual", "no-stage"])
def test_late_singleton_preserves_exact_wider_stock_file(
    stock, tmp_path, monkeypatch, caplog, with_repo, earlier_wave, table,
):
    assert _country_publication.supports_cooperative_publication()
    configs, tz = stock
    if with_repo:
        (configs / ".dvc").mkdir()
        (configs / ".dvc/config").write_text("[core]\n    no_scm = true\n    analytics = false\n")
    model = _fresh()
    assert model.file_path == tz and model.waves == OLD + MODERN
    assert [model[w].wave_folder for w in model.waves] == ["2008-15"] * 4 + MODERN
    assert [w for w in model.waves if table in model[w].data_scheme] == MODERN
    assert all(not model[w].resources.get(table) for w in MODERN)
    assert not model._resolve_materialize_stages(table, MODERN)
    assert (tz / "_" / f"{table}.py").is_file()

    narrow_waves = [earlier_wave]
    with _managed(tmp_path, monkeypatch, table, "isolated-narrow"):
        cold_narrow = _call(table, narrow_waves)
    with _managed(tmp_path, monkeypatch, table, "isolated-wide") as cold_target:
        cold_wide = _call(table, MODERN)
        _assert_warm(table, cold_target, monkeypatch, cold_wide)
    _answer(cold_narrow, table, narrow_waves)
    _answer(cold_wide, table, MODERN)

    caplog.clear()
    with _managed(tmp_path, monkeypatch, table, "overlap") as target:
        earlier = _fresh()
        key = earlier._table_cache_hash(table, narrow_waves)
        assert key and key == earlier._table_cache_hash(table, MODERN)
        incumbent = None

        def checkpoint(attempt):
            nonlocal incumbent
            if attempt[1] == narrow_waves:
                assert not target.exists() and incumbent is None
                wide = Context().run(_call, table, MODERN)
                _exact(wide, cold_wide)
                incumbent = _receipt(target)
                assert incumbent[:2] == (key, MODERN)
                _assert_warm(table, target, monkeypatch, cold_wide)

        trace = _trace(table, target, monkeypatch, checkpoint)
        narrow = _call(table, narrow_waves, earlier)
        _exact(narrow, cold_narrow)
        first, second = trace["writes"]
        assert first[:2] == (key, narrow_waves) and second[:2] == (key, MODERN)
        assert first[2] == second[2]
        assert ("Falling back to manual aggregation" in caplog.text) is not with_repo
        physical = [earlier_wave, *MODERN]
        if first[2]:
            assert trace["descriptors"] == [(w, key) for w in physical]
            assert trace["leaf"] == physical
            assert not trace["make"]
        else:
            assert not trace["descriptors"] and not trace["leaf"]
            assert trace["make"] == [f"../{w}/_/{table}.parquet" for w in physical]

        after = _receipt(target)
        warm_failure = None
        try:
            _assert_warm(table, target, monkeypatch, cold_wide)
        except pytest.fail.Exception as exc:
            warm_failure = str(exc)
        print(f"{table}/{earlier_wave}/{with_repo}: exact callers {len(narrow)}/{len(cold_wide)}; "
              f"key={key}; cooperative={first[2]}; "
              f"wider={incumbent[1]} sha256={hashlib.sha256(incumbent[3]).hexdigest()}; "
              f"after={after[1]} sha256={hashlib.sha256(after[3]).hexdigest()}; "
              f"same_inode={after[2] == incumbent[2]}; warm_descent={warm_failure}; "
              f"make={trace['make']}; leaves={trace['leaf']}")
        assert after[:2] == incumbent[:2], "late singleton discarded same-key wider coverage"
        assert after == incumbent and warm_failure is None and first[2]

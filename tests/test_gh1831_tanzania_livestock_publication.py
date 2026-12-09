"""Stock Tanzania livestock publication, using only invented Stata inputs."""

from contextlib import contextmanager
from contextvars import Context
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _country_publication, country, local_tools
from lsms_library.paths import countries_root, data_root
from tests.test_gh1196_parquet_index_policy import _exact


TABLE = "livestock"
MODERN = ["2019-20", "2020-21"]
ALL = ["2008-09", "2010-11", "2012-13", "2014-15", *MODERN]
SOURCE = Path(ll.__file__).resolve().parent / "countries/Tanzania"
ROWS = {
    "2019-20": ("fixture-panel-19", (7., 2., 1.)),
    "2020-21": ("fixture-panel-20", (17., 5., 3.)),
}
pytestmark = pytest.mark.skipif(
    sys.platform != "linux" or shutil.which("make") is None,
    reason="requires the existing Linux publication gate and GNU Make",
)


@pytest.fixture
def stock(tmp_path, monkeypatch):
    configs = tmp_path / "countries"
    tz = configs / "Tanzania"
    for folder in ("", "2008-15", *MODERN):
        target = tz / folder / "_"
        target.mkdir(parents=True)
        for file in (SOURCE / folder / "_").iterdir():
            if file.is_file() and (file.suffix in {".py", ".org", ".yml"} or file.name == "Makefile"):
                shutil.copyfile(file, target / file.name)
    crosswalks = {w: {} for w in ALL}
    for wave, member, hhid, raw_id, counts in (
        ("2019-20", "LF_SEC_02.dta", "sdd_hhid", "fixture-sdd", (4, 3, 2, 1)),
        ("2020-21", "lf_sec_02.dta", "y5_hhid", "fixture-y5", (11, 6, 5, 3)),
    ):
        raw = tz / wave / "Data" / member
        raw.parent.mkdir()
        indigenous, exotic, bought, sold = counts
        pd.DataFrame({
            hhid: [raw_id], "lvstckid": [7], "lf02_01": [1],
            "lf02_04_1": [indigenous], "lf02_04_2": [exotic],
            "lf02_07": [bought], "lf02_25": [sold],
        }).to_stata(raw, version=118, write_index=False, time_stamp=datetime(2000, 1, 1))
        crosswalks[wave][raw_id] = ROWS[wave][0]
    (tz / "_/panel_ids.json").write_text("{}")
    (tz / "_/updated_ids.json").write_text(json.dumps(crosswalks))

    for name in ("LSMS_NO_CACHE", "LSMS_DATE_STRICT", "MAKEFILES",
                 "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS",
                 "_LSMS_WAVE_RESULT", "_LSMS_WAVE_RESULT_PARENT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(configs))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")
    monkeypatch.setenv("LSMS_SKIP_AUTH", "1")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_MAKE_JOBS", "1")
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    make_dir = Path(shutil.which("make")).parent
    monkeypatch.setenv("PATH", os.pathsep.join(map(str, [
        Path(sys.executable).parent, make_dir, "/usr/bin", "/bin",
    ])))
    countries_root.cache_clear()

    def fresh():
        return ll.Country("Tanzania", preload_panel_ids=False)

    def forbid_sample(*args, **kwargs):
        pytest.fail("livestock must not obtain v from Sample")

    monkeypatch.setattr(country.Country, "_join_v_from_sample", forbid_sample)

    @contextmanager
    def managed(name):
        root = tmp_path / name
        with monkeypatch.context() as local:
            local.setenv("LSMS_DATA_DIR", str(root))
            data_root.cache_clear()
            try:
                yield root / "Tanzania/var/livestock.parquet"
                assert not list(root.rglob("sample.parquet"))
                assert not list(configs.rglob("*.parquet"))
            finally:
                data_root.cache_clear()

    def init_repo():
        # The no-SCM, no-stage Repo setup from the ordinary generation test.
        directory = configs / ".dvc"
        directory.mkdir()
        (directory / "config").write_text("[core]\n    no_scm = true\n    analytics = false\n")

    model = fresh()
    assert model.file_path == tz and model.waves == ALL
    assert [model[w].wave_folder for w in ALL] == ["2008-15"] * 4 + MODERN
    assert [w for w in ALL if TABLE in model[w].data_scheme] == MODERN
    assert all(not model[w].resources.get(TABLE) for w in MODERN)
    assert not model._resolve_materialize_stages(TABLE, MODERN)
    try:
        yield SimpleNamespace(fresh=fresh, managed=managed, tz=tz, init_repo=init_repo)
    finally:
        countries_root.cache_clear()


def _answer(frame, waves):
    assert frame.index.names == ["i", "t", "animal"] and frame.index.is_unique
    assert list(frame.columns) == ["HeadCount", "HeadAcquired", "HeadSold"]
    assert list(frame.index) == [(ROWS[w][0], w, "Goats") for w in waves]
    assert list(frame.itertuples(index=False, name=None)) == [ROWS[w][1] for w in waves]


def _receipt(path):
    return (local_tools.read_parquet_cache_hash(path), local_tools.read_parquet_cache_waves(path),
            path.stat().st_ino, path.read_bytes())


def _trace(target, monkeypatch, checkpoint=None):
    trace = {"owned": [], "commands": [], "writers": [], "prepared_make": []}
    consume, run, write = country._OwnedWaveScope.consumed, country.subprocess.run, country.to_parquet

    def consume_result(self, wave, table, retained, opened):
        result = consume(self, wave, table, retained, opened)
        if table == TABLE and result is not None:
            trace["owned"].append((result.folder, result.opening_key))
        return result

    def command(args, *pos, **kwargs):
        if isinstance(args, (list, tuple)) and Path(args[0]).name == "make" and "-n" not in args:
            if str(args[-1]).endswith("/livestock.parquet"):
                trace["commands"].append(str(args[-1]))
                if "LSMS_TANZANIA_LIVESTOCK_PRIVATE_MAKE=1" in args:
                    trace["prepared_make"].append(str(args[-1]))
        return run(args, *pos, **kwargs)

    def write_country(frame, path, *args, **kwargs):
        if Path(path) == target:
            attempt = (kwargs["cache_hash"], list(kwargs["cache_waves"]),
                       bool(kwargs.get("_publish_prepared_country")))
            trace["writers"].append(attempt)
            if checkpoint is not None:
                checkpoint(attempt)
        return write(frame, path, *args, **kwargs)

    monkeypatch.setattr(country._OwnedWaveScope, "consumed", consume_result)
    monkeypatch.setattr(country.subprocess, "run", command)
    monkeypatch.setattr(country, "to_parquet", write_country)
    return trace


def _assert_warm(stock, monkeypatch, target, wide):
    receipt = _receipt(target)

    def descend(self, *args, **kwargs):
        pytest.fail(f"wide warm read descended to Wave {self.year}")

    def write(*args, **kwargs):
        pytest.fail("wide warm read tried to write")

    with monkeypatch.context() as local:
        local.setattr(country.Wave, "grab_data", descend)
        local.setattr(country, "to_parquet", write)
        _exact(stock.fresh().livestock(waves=MODERN), wide)
    assert _receipt(target) == receipt


@pytest.mark.parametrize("with_repo", [False, True], ids=["manual", "no-stage"])
def test_late_singleton_preserves_exact_wider_stock_file(stock, monkeypatch, caplog, with_repo):
    assert _country_publication.supports_cooperative_publication()
    if with_repo:
        stock.init_repo()
    with stock.managed("isolated-narrow"):
        cold_narrow = stock.fresh().livestock(waves=MODERN[:1])
    with stock.managed("isolated-wide"):
        cold_wide = stock.fresh().livestock(waves=MODERN)
    _answer(cold_narrow, MODERN[:1])
    _answer(cold_wide, MODERN)

    with stock.managed("overlap") as target:
        earlier = stock.fresh()
        key = earlier._table_cache_hash(TABLE, MODERN[:1])
        assert key and key == earlier._table_cache_hash(TABLE, MODERN)
        incumbent = None

        def checkpoint(attempt):
            nonlocal incumbent
            # The earlier writer is paused after building its frame and before
            # serializing. Release the independently planned wide writer here.
            if attempt[1] == MODERN[:1]:
                assert not target.exists() and incumbent is None
                wide = Context().run(stock.fresh().livestock, waves=MODERN)
                _exact(wide, cold_wide)
                incumbent = _receipt(target)
                assert incumbent[:2] == (key, MODERN)
                _assert_warm(stock, monkeypatch, target, cold_wide)

        trace = _trace(target, monkeypatch, checkpoint)
        narrow = earlier.livestock(waves=MODERN[:1])
        _exact(narrow, cold_narrow)
        singleton, wide = trace["writers"]
        assert singleton[:2] == (key, MODERN[:1]) and wide[:2] == (key, MODERN)
        assert singleton[2] == wide[2]
        assert not trace["prepared_make"]
        assert ("Falling back to manual aggregation" in caplog.text) is not with_repo
        if singleton[2]:
            assert trace["owned"] == [(w, key) for w in [MODERN[0], *MODERN]]
            assert not trace["commands"]
        else:
            assert not trace["owned"]
            assert trace["commands"] == [f"../{w}/_/livestock.parquet" for w in [MODERN[0], *MODERN]]

        after = _receipt(target)
        warm_failure = None
        try:
            _assert_warm(stock, monkeypatch, target, cold_wide)
        except pytest.fail.Exception as exc:
            warm_failure = str(exc)
        print(f"typed answers matched; key={key}; cooperative={singleton[2]}; "
              f"wider={incumbent[1]} sha256={hashlib.sha256(incumbent[3]).hexdigest()}; "
              f"after={after[1]} sha256={hashlib.sha256(after[3]).hexdigest()}; "
              f"same_inode={after[2] == incumbent[2]}; warm_descent={warm_failure}; "
              f"make={trace['commands']}; owned={[w for w, _ in trace['owned']]}")
        assert after[:2] == incumbent[:2], "late singleton discarded same-key wider coverage"
        assert after == incumbent
        assert warm_failure is None
        assert singleton[2]


def test_serial_stock_subsets_build_union(stock, monkeypatch):
    with stock.managed("serial") as target:
        _answer(stock.fresh().livestock(waves=MODERN[:1]), MODERN[:1])
        key = stock.fresh()._table_cache_hash(TABLE, MODERN)
        assert _receipt(target)[:2] == (key, MODERN[:1])
        _answer(stock.fresh().livestock(waves=MODERN[1:]), MODERN[1:])
        assert _receipt(target)[:2] == (key, MODERN)
        wide = stock.fresh().livestock(waves=MODERN)
        _answer(wide, MODERN)
        _assert_warm(stock, monkeypatch, target, wide)


@pytest.mark.parametrize("mode", ["unknown-leaf", "custom-make", "no-cache"])
def test_unreviewed_or_bypassed_stock_path_does_not_enroll(stock, monkeypatch, mode):
    with stock.managed("unowned") as target:
        if mode == "unknown-leaf":
            path = stock.tz / MODERN[0] / "_/livestock.py"
            path.write_bytes(path.read_bytes() + b"\n# Different script digest.\n")
        elif mode == "custom-make":
            # GNU Make selects this alternate even though its recipes agree.
            shutil.copyfile(stock.tz / "_/Makefile", stock.tz / "_/GNUmakefile")
        else:
            _answer(stock.fresh().livestock(waves=MODERN), MODERN)
            assert _receipt(target)[1] == MODERN
            monkeypatch.setenv("LSMS_NO_CACHE", "1")

        trace = _trace(target, monkeypatch)
        _answer(stock.fresh().livestock(waves=MODERN[:1]), MODERN[:1])
        key = stock.fresh()._table_cache_hash(TABLE, MODERN)
        assert _receipt(target)[:2] == (key, MODERN[:1])
        assert trace["writers"] == [(key, MODERN[:1], False)]
        assert trace["commands"] == [f"../{MODERN[0]}/_/livestock.parquet"]
        assert not trace["owned"] and not trace["prepared_make"]


def test_explicit_stock_make_keeps_prepared_country_recipe(stock, monkeypatch):
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "make")
    with stock.managed("explicit-make") as target:
        trace = _trace(target, monkeypatch)
        _answer(stock.fresh().livestock(waves=MODERN[:1]), MODERN[:1])
        assert not trace["owned"] and not trace["writers"]
        assert len(trace["prepared_make"]) == 1
        assert trace["commands"][-1] == trace["prepared_make"][0]
        assert _receipt(target)[:2] == (stock.fresh()._table_cache_hash(TABLE, ALL), ALL)


@pytest.mark.parametrize("with_repo", [False, True], ids=["manual", "no-stage"])
def test_default_wide_then_late_mixed_writer(stock, monkeypatch, with_repo):
    requested = [ALL[0], MODERN[0]]
    if with_repo:
        stock.init_repo()
    with stock.managed("isolated-default") as target:
        expected_wide = stock.fresh().livestock()
        _answer(expected_wide, MODERN)
        assert _receipt(target)[1] == ALL
    with stock.managed("isolated-narrow"):
        expected_narrow = stock.fresh().livestock(waves=requested)
        _answer(expected_narrow, MODERN[:1])
    with stock.managed("race") as target:
        caller = stock.fresh()
        narrow_key = caller._table_cache_hash(TABLE, requested)
        assert narrow_key and narrow_key == caller._table_cache_hash(TABLE, ALL)
        incumbent = None

        def pause_small_writer(attempt):
            nonlocal incumbent
            if attempt[1] == requested:
                assert not target.exists()
                _exact(Context().run(stock.fresh().livestock), expected_wide)
                incumbent = _receipt(target)
                assert incumbent[:2] == (narrow_key, ALL)

        trace = _trace(target, monkeypatch, pause_small_writer)
        narrow = caller.livestock(waves=requested)
        _exact(narrow, expected_narrow)
        after = _receipt(target)
        print("coverage before", incumbent[1], "after", after[1],
              "unchanged", after == incumbent, "writer plans", trace['writers'])
        assert after == incumbent, "late ordinary mixed request lost a six-visit incumbent"
        assert trace["writers"] == [(narrow_key, requested, True), (narrow_key, ALL, True)]
        assert {folder for folder, key in trace["owned"] if key == narrow_key} == set(MODERN)
        assert not trace["commands"]

        with monkeypatch.context() as local:
            def decline(*args, **kwargs):
                pytest.fail("fresh default request should not build or write")
            local.setattr(country.Wave, "grab_data", decline)
            local.setattr(country, "to_parquet", decline)
            _exact(stock.fresh().livestock(), expected_wide)
        assert _receipt(target) == incumbent

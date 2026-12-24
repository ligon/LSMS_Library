"""Positive modern Tanzania plot_features publication on generated Stata."""

from contextvars import Context
import hashlib
import json
import os
from pathlib import Path
import sys
import shutil
import subprocess

import pandas as pd
import pytest

from lsms_library import _country_publication, country, local_tools
from lsms_library.paths import countries_root, data_root
from lsms_library.yaml_utils import load_yaml
from tests.test_gh1196_parquet_index_policy import _exact
from tests.test_gh1831_tanzania_livestock_publication import _receipt
from tests.test_gh1831_tanzania_plot_publication import (
    MODERN, OLD, SOURCE, _assert_warm, _call, _fresh, _managed, _stata, pytestmark,
)


TABLE = "plot_features"
COLUMNS = [
    "Area", "AreaUnit", "SelfReportedArea", "Tenure", "TenureSystem", "SoilType",
    "Irrigated", "Owned", "Certificate", "ErosionProtection", "Fallow",
    "SourceMember", "Derivation", "season_year",
    "SeasonUse", "StillHeld", "NoLongerHeldReason",
]
INDEX = ["t", "i", "plot_id", "season"]
AREA_KEY = "Tanzania::plot_features::area-farmer-estimate"
# Catalogue, area roster and short-rains module of each modern wave (GH #2097).
MEMBERS = {"2019-20": ("3885", "AG_SEC_02.dta", "AG_SEC_3B.dta"),
           "2020-21": ("5639", "ag_sec_02.dta", "ag_sec_3b.dta")}


@pytest.fixture
def stock(tmp_path, monkeypatch):
    configs = tmp_path / "countries"
    tz = configs / "Tanzania"
    for folder in ("", "2008-15", *MODERN):
        target = tz / folder / "_"
        target.mkdir(parents=True)
        for file in (SOURCE / folder / "_").iterdir():
            # GH #2097: 2008-15/_/plot_features.py reads checksum-pinned NPS
            # release members, which generated Stata cannot stand in for.
            # Without it these tests exercise the two modern leaves alone.
            if (folder, file.name) == ("2008-15", "plot_features.py"):
                continue
            if file.is_file() and (file.suffix in {".py", ".org", ".yml"} or file.name == "Makefile"):
                shutil.copyfile(file, target / file.name)
    # The real public v join uses all Sample covers, not plot data from UPD.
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
    crosswalk = {wave: {} for wave in OLD + MODERN}
    for k, (wave, native_i, native_plot, suffix, area, detail, short) in enumerate((
        ("2019-20", "sdd_hhid", "plotnum", "sdd", "AG_SEC_02.dta", "AG_SEC_3A.dta", "AG_SEC_3B.dta"),
        ("2020-21", "y5_hhid", "plot_id", "y5", "ag_sec_02.dta", "ag_sec_3a.dta", "ag_sec_3b.dta"),
    )):
        raw_i = f"fixture-{suffix}"
        crosswalk[wave][raw_i] = f"fixture-panel-{suffix}"
        _stata(tz, wave, area, {
            native_i: [raw_i] * 3, native_plot: [7 + k, 17 + k, 27 + k],
            "ag2a_04": [4. + k, 6. + k, 0. if k else -1.],
            "ag2a_09": [2. + k, 2501. if k else float("nan"), -2. if k else 0.],
            # The roster's short-rains question (GH #2097).
            "ag2a_05a": [1, 2, 2],
            **({"ag2a_05": ["M1", "", "M3"]} if k else {}),
        })
        # One short-rains plot per wave, which both instruments name (GH #2097).
        _stata(tz, wave, short, {
            native_i: [raw_i], native_plot: [7 + k], "ag3b_00": [1],
            "ag3b_03": [1], "ag3b_10": [2], "ag3b_18": [2], "ag3b_15": [1],
            "ag3b_25": [7], "ag3b_28a": [3], "ag3b_28d": [0],
        })
        # Reverse the source rows. The join is on the native key, not position.
        _stata(tz, wave, detail, {
            native_i: [raw_i] * 3, native_plot: [27 + k, 17 + k, 7 + k],
            "ag3a_03": [4, 2 + k, 1], "ag3a_10": [3, 2, 1],
            "ag3a_18": [2, 9, 1], "ag3a_15": [2, 9, 1],
            "ag3a_25": [5, 7, 1], "ag3a_28a": [3, 2, 1],
            "ag3a_28d": [5, 1, 0],
            **({"prevplot_id": ["M3", "", "M1"]} if k else {}),
        })
    # 2020-21's plot history (GH #2427): two earlier plots still held, one new.
    _stata(tz, "2020-21", "ag_sec_01.dta", {
        "y5_hhid": ["fixture-y5"] * 3, "plot_id": [8, 18, 28], "ag01_01": ["M1", "", "M3"],
        "ag01_04": [1., float("nan"), 1.], "ag01_11": [float("nan")] * 3,
    })
    (tz / "_/panel_ids.json").write_text("{}")
    (tz / "_/updated_ids.json").write_text(json.dumps(crosswalk))
    for name in ("LSMS_NO_CACHE", "MAKEFILES", "MAKEFLAGS", "GNUMAKEFLAGS", "MFLAGS",
                 "VAR_DIR", "LSMS_DATA_ROOT", "_LSMS_WAVE_RESULT", "_LSMS_WAVE_RESULT_PARENT"):
        monkeypatch.delenv(name, raising=False)
    for key, value in {
        "LSMS_COUNTRIES_ROOT": str(configs), "LSMS_DATA_DIR": str(tmp_path / "initial"),
        "LSMS_ALLOW_INTREE_SOURCES": "1", "LSMS_SKIP_AUTH": "1",
        "LSMS_BUILD_WORKERS": "1", "LSMS_MAKE_JOBS": "1", "LSMS_BUILD_BACKEND": "dvc",
        "LSMS_ISSUES_LOG": str(tmp_path / "issues.log"),
    }.items():
        monkeypatch.setenv(key, value)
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


def _answer(frame, waves):
    assert frame.index.names == ["i", "t", "v", "plot_id", "season"] and frame.index.is_unique
    assert list(frame.columns) == COLUMNS
    assert [str(dtype) for dtype in frame.dtypes] == [
        "Float64", "string", "Float64", "string", "string", "string",
        "boolean", "boolean", "boolean", "boolean", "boolean", "string", "string", "Int64",
        "string", "boolean", "string",
    ]
    assert frame.attrs.get("id_converted") is True
    ha_per_acre = 1.0 / 2.471053814671653
    expected = {}
    for wave in waves:
        k = MODERN.index(wave)
        suffix = ("sdd", "y5")[k]
        prefix = (f"fixture-panel-{suffix}", wave, f"cluster-{suffix}")
        catalog, roster, short = MEMBERS[wave]
        expected[prefix + (str(7 + k), "long rains")] = (
            (2. + k) * ha_per_acre, "acres", (4. + k) * ha_per_acre,
            "inherited", "granted_right_of_occupancy", "sandy", True, True, True, True, False,
            f"{catalog}/{roster}", None, None, "cultivated", (None, True)[k], None,
        )
        expected[prefix + (str(17 + k), "long rains")] = (
            (6. + k) * ha_per_acre, "acres", (6. + k) * ha_per_acre,
            "rented_out", "customary", "loam", None, False, False, None, False,
            f"{catalog}/{roster}", AREA_KEY, None, ("rented_out", "given_out")[k], None, None,
        )
        expected[prefix + (str(27 + k), "long rains")] = (
            None, None, None, "owned", None, "clay", False, True, True, False, True,
            f"{catalog}/{roster}", None, None, "fallow", (None, True)[k], None,
        )
        # Short rains: 3B's answers, no area (the roster measured it once).
        expected[prefix + (str(7 + k), "short rains")] = (
            None, None, None, "rented_in", None, "loam", False, False, False, True, False,
            f"{catalog}/{roster}+{catalog}/{short}", None, None, None, None, None,
        )
    assert set(frame.index) == set(expected)
    for key, values in expected.items():
        for column, val in zip(COLUMNS, values):
            item = frame.at[key, column]
            if val is None:
                assert pd.isna(item), (key, column, item)
            else:
                assert item == val, (key, column, item, val)


def _trace(target, monkeypatch, checkpoint=None):
    trace = {"owned": [], "make": [], "leaf": [], "writes": []}
    consume, run, write = country._OwnedWaveScope.consumed, country.subprocess.run, country.to_parquet

    def consumed(self, wave, name, retained, opened):
        result = consume(self, wave, name, retained, opened)
        if name == TABLE and result is not None:
            trace["owned"].append((result.folder, result.opening_key))
        return result

    def command(args, *pos, **kwargs):
        if isinstance(args, (list, tuple)) and len(args) >= 2:
            if Path(args[0]).name == "make" and "-n" not in args:
                if str(args[-1]).endswith(f"/{TABLE}.parquet"):
                    trace["make"].append(str(args[-1]))
            elif os.fspath(args[1]).endswith(f"/_/{TABLE}.py"):
                trace["leaf"].append(Path(args[1]).parent.parent.name)
        return run(args, *pos, **kwargs)

    def serialize(frame, path, *args, **kwargs):
        if Path(path) == target:
            assert frame.index.names == INDEX and frame.index.is_unique
            assert list(frame.columns) == COLUMNS
            assert frame.attrs.get("id_converted") is True
            attempt = (kwargs["cache_hash"], list(kwargs["cache_waves"]),
                       "_publish_prepared_country" in kwargs)
            trace["writes"].append(attempt)
            if checkpoint is not None:
                checkpoint(attempt)
        return write(frame, path, *args, **kwargs)

    monkeypatch.setattr(country._OwnedWaveScope, "consumed", consumed)
    monkeypatch.setattr(country.subprocess, "run", command)
    monkeypatch.setattr(country, "to_parquet", serialize)
    return trace


def _record(receipt):
    key, waves, inode, content = receipt
    return dict(key=key, coverage=waves, inode=inode, size=len(content),
                sha256=hashlib.sha256(content).hexdigest())


@pytest.mark.parametrize("with_repo", [False, True], ids=["manual", "no-stage"])
@pytest.mark.parametrize("earlier_wave", MODERN)
def test_late_singleton_preserves_exact_wider_stock_file(
    stock, tmp_path, monkeypatch, caplog, with_repo, earlier_wave,
):
    assert _country_publication.supports_cooperative_publication()
    configs, tz = stock
    if with_repo:
        (configs / ".dvc").mkdir()
        (configs / ".dvc/config").write_text("[core]\n    no_scm = true\n    analytics = false\n")
        from dvc.repo import Repo
        with Repo(configs) as repo:
            assert not repo.index.stages
    else:
        assert not (configs / ".dvc").exists()
    model = _fresh()
    assert model.file_path == tz and model.waves == OLD + MODERN
    assert [model[w].wave_folder for w in model.waves] == ["2008-15"] * 4 + MODERN
    assert [w for w in model.waves if TABLE in model[w].data_scheme] == MODERN
    assert all(not model[w].resources.get(TABLE) for w in MODERN)
    assert not model._resolve_materialize_stages(TABLE, MODERN)
    assert (tz / "_" / f"{TABLE}.py").is_file()

    narrow_waves = [earlier_wave]
    with _managed(tmp_path, monkeypatch, TABLE, "isolated-narrow"):
        cold_narrow = _call(TABLE, narrow_waves)
    with _managed(tmp_path, monkeypatch, TABLE, "isolated-wide") as cold_target:
        cold_wide = _call(TABLE, MODERN)
        _assert_warm(TABLE, cold_target, monkeypatch, cold_wide)
    _answer(cold_narrow, narrow_waves)
    _answer(cold_wide, MODERN)

    caplog.clear()
    with _managed(tmp_path, monkeypatch, TABLE, "overlap") as target:
        earlier = _fresh()
        key = earlier._table_cache_hash(TABLE, narrow_waves)
        assert key and key == earlier._table_cache_hash(TABLE, MODERN)
        incumbent = None

        def checkpoint(attempt):
            nonlocal incumbent
            # Exact #1831 serializer ordering, not a timing race. Hold the
            # singleton just before serialization, then publish the wider call.
            if attempt[1] == narrow_waves:
                assert not target.exists() and incumbent is None
                wide = Context().run(_call, TABLE, MODERN)
                _exact(wide, cold_wide)
                incumbent = _receipt(target)
                assert incumbent[:2] == (key, MODERN)
                assert local_tools.cache_freshness(target, key) == "fresh"
                _assert_warm(TABLE, target, monkeypatch, cold_wide)

        trace = _trace(target, monkeypatch, checkpoint)
        narrow = _call(TABLE, narrow_waves, earlier)
        _exact(narrow, cold_narrow)
        first, second = trace["writes"]
        assert first[:2] == (key, narrow_waves) and second[:2] == (key, MODERN)
        assert first[2] == second[2]
        assert ("Falling back to manual aggregation" in caplog.text) is not with_repo
        physical = [earlier_wave, *MODERN]
        if first[2]:
            assert trace["owned"] == [(w, key) for w in physical]
            assert trace["leaf"] == physical
            assert not trace["make"]
        else:
            assert not trace["owned"] and not trace["leaf"]
            assert trace["make"] == [f"../{w}/_/{TABLE}.parquet" for w in physical]

        after = _receipt(target)
        warm_failure = None
        try:
            _assert_warm(TABLE, target, monkeypatch, cold_wide)
        except pytest.fail.Exception as exc:
            warm_failure = str(exc)
        print("publication", json.dumps({
            "repo": with_repo, "earlier": earlier_wave, "narrow_rows": len(narrow),
            "wide_rows": len(cold_wide), "incumbent": _record(incumbent), "after": _record(after),
            "identical_bytes": after[3] == incumbent[3], "trace": trace, "warm_failure": warm_failure,
        }, sort_keys=True))
        assert after[:2] == incumbent[:2], "late singleton discarded same-key wider coverage"
        assert after == incumbent and warm_failure is None and first[2]


def test_no_cache_keeps_stock_relative_make(stock, tmp_path, monkeypatch):
    with _managed(tmp_path, monkeypatch, TABLE, "no-cache") as target:
        wide = _call(TABLE, MODERN)
        _answer(wide, MODERN)
        incumbent = _receipt(target)
        monkeypatch.setenv("LSMS_NO_CACHE", "1")
        trace = _trace(target, monkeypatch)
        narrow = _call(TABLE, MODERN[:1])
        _answer(narrow, MODERN[:1])
        after = _receipt(target)
        assert incumbent[:2] == (after[0], MODERN)
        assert after[1] == MODERN[:1]
        assert trace == {
            "owned": [], "leaf": [], "make": ["../2019-20/_/plot_features.parquet"],
            "writes": [(after[0], MODERN[:1], False)],
        }
        print("no-cache", json.dumps({"before": _record(incumbent), "after": _record(after),
                                      "trace": trace}))


def test_failed_declared_leaf_is_not_credited(stock, tmp_path, monkeypatch):
    _, tz = stock
    # Both modules remain readable, but a duplicate detail key makes the
    # unchanged stock producer fail its uniqueness assertion before writing.
    _stata(tz, "2019-20", "AG_SEC_3A.dta", {
        "sdd_hhid": ["fixture-sdd"] * 2, "plotnum": [7, 7],
        "ag3a_03": [1, 1], "ag3a_10": [1, 1], "ag3a_18": [1, 1],
        "ag3a_25": [1, 1], "ag3a_28a": [1, 1],
    })
    with _managed(tmp_path, monkeypatch, TABLE, "failed-leaf") as target:
        trace = _trace(target, monkeypatch)
        with pytest.raises(subprocess.CalledProcessError):
            _call(TABLE, MODERN)
        assert trace == {"owned": [], "leaf": [MODERN[0]], "make": [], "writes": []}
        assert not target.exists()
        print("failed-leaf", json.dumps({"trace": trace, "country_file": target.exists()}))


def test_direct_make_keeps_stock_country_collector(stock, tmp_path, monkeypatch):
    _, tz = stock
    with _managed(tmp_path, monkeypatch, TABLE, "direct-make") as target:
        make = subprocess.run(
            ["make", "-j1", "-C", str(tz / "_"), str(target)],
            capture_output=True, text=True, check=True,
        )
        assert all(f"(cd ../{w}/_ && python {TABLE}.py)" in make.stdout for w in MODERN)
        assert f"\npython {TABLE}.py\n" in make.stdout
        raw = local_tools.get_dataframe(target)
        assert raw.index.names == INDEX
        assert list(raw.columns) == COLUMNS and raw.index.is_unique
        assert raw.attrs.get("id_converted") is True
        assert _receipt(target)[:2] == (None, None)
        model = _fresh()
        public = model._finalize_result(raw, model._materialization_entry(TABLE), TABLE, currency=None)
        _answer(public, MODERN)
        print("direct-make", make.stdout, json.dumps(_record(_receipt(target))))


# GH #2097: plot_features is an independent leaf in all three physical folders,
# 2008-15 included, where one script produces four logical rounds.  The real
# 2008-15 leaf reads checksum-pinned release members, so these tests pin a
# generated stand-in for it in place of the real script's digest.
DTYPES = dict(zip(COLUMNS, ["Float64", "string", "Float64", "string", "string", "string", "boolean",
                            "boolean", "boolean", "boolean", "boolean", "string", "string", "Int64",
                            "string", "boolean", "string"]))
UPD_LEAF = f'''"""Generated stand-in for the four-round 2008-15 plot_features leaf."""
import pandas as pd
from lsms_library.local_tools import to_parquet

keys = [(t, f"fixture-upd-{{k}}", "1", s) for k, t in enumerate({OLD!r}, 1)
        for s in ("long rains", "short rains")]
values = dict(Area=1.0, AreaUnit="acres", SelfReportedArea=1.0, Tenure="owned", TenureSystem=None,
              SoilType="loam", Irrigated=False, Owned=True, Certificate=False,
              ErosionProtection=False, Fallow=False, SourceMember="3814/fixture.dta", Derivation=None,
              season_year=None, SeasonUse=None, StillHeld=None, NoLongerHeldReason=None)
df = pd.DataFrame({{c: [values[c]] * len(keys) for c in {COLUMNS!r}}},
                  index=pd.MultiIndex.from_tuples(keys, names={INDEX!r})).astype({DTYPES!r})
to_parquet(df, "{TABLE}.parquet")
'''


def _upd_leaf(tz):
    script = tz / "2008-15" / "_" / f"{TABLE}.py"
    script.write_text(UPD_LEAF)
    scheme = tz / "_" / "data_scheme.yml"
    text = scheme.read_text()
    # Re-pin the shipped 2008-15 leaf to the stand-in.  Without a shipped pin
    # nothing is re-pinned, and the stand-in is an unadmitted producer.
    shipped = load_yaml(scheme)["Independent Wave Leaves"][TABLE]["scripts"].get("2008-15")
    if shipped is not None:
        assert text.count(shipped) == 1
        scheme.write_text(text.replace(shipped, hashlib.sha256(script.read_bytes()).hexdigest()))


def test_shipped_leaves_pin_every_plot_features_script():
    registry = load_yaml(SOURCE / "_/data_scheme.yml")
    entry = registry["Independent Wave Leaves"][TABLE]
    assert "absent_alias_groups" not in entry
    assert entry["make"] == registry["Independent Wave Leaves"]["plot_inputs"]["make"]
    assert entry["make"] == country._wave_leaf_make_digest(SOURCE / "_/Makefile")
    assert entry["scripts"] == {
        folder: hashlib.sha256((SOURCE / folder / "_" / f"{TABLE}.py").read_bytes()).hexdigest()
        for folder in ("2008-15", *MODERN)}


@pytest.mark.parametrize("narrow", [OLD[:1], [OLD[0], MODERN[0]]], ids=["old", "mixed"])
def test_late_request_keeps_wider_file_with_the_upd_leaf(stock, tmp_path, monkeypatch, narrow):
    assert _country_publication.supports_cooperative_publication()
    _, tz = stock
    _upd_leaf(tz)
    every = OLD + MODERN
    model = _fresh()
    assert [w for w in model.waves if TABLE in model[w].data_scheme] == every
    with _managed(tmp_path, monkeypatch, TABLE, "upd-narrow"):
        cold_narrow = _call(TABLE, narrow)
    with _managed(tmp_path, monkeypatch, TABLE, "upd-wide") as cold_target:
        cold_wide = _call(TABLE, every)
        assert _receipt(cold_target)[1] == every
    assert sorted(set(cold_wide.index.get_level_values("t"))) == every
    assert sorted(set(cold_narrow.index.get_level_values("t"))) == narrow

    with _managed(tmp_path, monkeypatch, TABLE, "upd-race") as target:
        caller = _fresh()
        key = caller._table_cache_hash(TABLE, narrow)
        assert key and key == caller._table_cache_hash(TABLE, every)
        incumbent = None

        def checkpoint(attempt):
            nonlocal incumbent
            # Hold the narrower request at its write; publish the wider one.
            if attempt[1] == narrow:
                assert not target.exists() and incumbent is None
                _exact(Context().run(_call, TABLE, every), cold_wide)
                incumbent = _receipt(target)
                assert incumbent[:2] == (key, every)

        trace = _trace(target, monkeypatch, checkpoint)
        _exact(_call(TABLE, narrow, caller), cold_narrow)
        assert [w[1:] for w in trace["writes"]] == [(narrow, True), (every, True)]
        # The 2008-15 leaf ran as an owned leaf, never through make.
        assert "2008-15" in trace["leaf"] and not trace["make"]
        assert ("2008-15", key) in trace["owned"]
        after = _receipt(target)
        print("upd-leaf", json.dumps({"narrow": narrow, "incumbent": _record(incumbent),
                                      "after": _record(after), "trace": trace}, sort_keys=True))
        assert after == incumbent, "late request discarded the wider plot_features file"

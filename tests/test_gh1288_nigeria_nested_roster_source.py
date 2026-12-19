"""Ordinary Nigeria W4 roster across two quarters, with generated Stata only."""
from datetime import datetime
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import py_compile
import shutil
import struct
import subprocess
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.paths import countries_root, data_root

TABLE = "household_roster"
PHYSICAL = "2018-19"
QUARTERS = ["2018Q3", "2019Q1"]
FOLDERS = ["2010-11", "2012-13", "2015-16", PHYSICAL, "2023-24"]
ALL = ["2010Q3", "2011Q1", "2012Q3", "2013Q1", "2015Q3", "2016Q1",
       *QUARTERS, "2023Q3", "2024Q1"]
PACKAGE_ROOT = Path(ll.__file__).resolve().parents[1]
STOCK = PACKAGE_ROOT / "lsms_library" / "countries" / "Nigeria"
HH = 910011


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def configure(config):
    country = config / "Nigeria"
    for folder in ("", *FOLDERS):
        target = country / folder / "_"
        target.mkdir(parents=True)
        for file in (STOCK / folder / "_").iterdir():
            if file.is_file() and (file.suffix in {".yml", ".py", ".org"} or file.name == "Makefile"):
                shutil.copyfile(file, target / file.name)
    (country / "_" / "panel_ids.json").write_text("{}")
    (country / "_" / "updated_ids.json").write_text(json.dumps({w: {} for w in ALL}))
    raw = country / PHYSICAL / "Data"
    raw.mkdir()
    opts = dict(version=118, write_index=False, time_stamp=datetime(2000, 1, 1))
    common = {"hhid": [HH], "indiv": [1], "s1q2": ["1. MALE"], "s1q3": ["1. HEAD"]}
    pd.DataFrame({**common, "ea": [21], "s1q6": [42], "s1q7_year": [1990]}).to_stata(
        raw / "sect1_plantingw4.dta", **opts)
    pd.DataFrame({**common, "ea": [22], "s1q4": [float("nan")],
                  "s1q6_day": ["unused"], "s1q6_month": ["unused"],
                  "s1q6_year": [1990]}).to_stata(raw / "sect1_harvestw4.dta", **opts)
    return country


def seed_sample(root, model):
    path = root / "Nigeria/var/sample.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(
        {"v": ["invented-pp-cluster", "invented-ph-cluster"], "weight": [1., 1.],
         "panel_weight": [1., 1.], "strata": ["invented", "invented"],
         "Rural": ["Rural", "Urban"], "InterviewResult": ["Complete", "Complete"]},
        index=pd.MultiIndex.from_tuples([(str(HH), t) for t in QUARTERS], names=["i", "t"]),
    )
    local_tools.to_parquet(frame, path, absolute_path=True,
                           cache_hash=model._table_cache_hash("sample", ALL), cache_waves=ALL)
    return path


def roster(model):
    frame = model.household_roster(waves=QUARTERS)
    assert list(frame.index.get_level_values("t")) == QUARTERS
    assert frame.index.get_level_values("i").tolist() == [str(HH)] * 2
    assert frame.index.get_level_values("pid").tolist() == ["1"] * 2
    assert frame.index.is_unique and str(frame.Age.dtype) == "Float64"
    return frame


def ages(frame):
    return frame["Age"].tolist()


def expected(model):
    return [model._table_cache_hash(TABLE, QUARTERS),
            *(model[t]._input_hash(TABLE) for t in QUARTERS)]


def cache_files(root):
    return [root / "Nigeria/var/household_roster.parquet",
            root / f"Nigeria/{PHYSICAL}/_/household_roster.parquet"]


def check_footers(root, expected):
    country, physical = cache_files(root)
    assert local_tools.read_parquet_cache_hash(country) == expected[0]
    assert local_tools.read_parquet_cache_waves(country) == QUARTERS
    assert local_tools.read_parquet_cache_hash(physical) is None
    source = pd.read_parquet(physical)
    assert set(source.index.get_level_values("t")) == set(QUARTERS)
    assert len(source) == 2 and source.index.is_unique
    return [float(source.xs(t, level="t")["Age"].iloc[0]) for t in QUARTERS]


@pytest.mark.skipif(sys.platform != "linux" or shutil.which("make") is None,
                    reason="exercises the ordinary pooled native GNU Make route")
def test_public_nigeria_w4_roster_uses_current_nested_age_source(
        fresh_process_fingerprints, tmp_path, monkeypatch):
    config = tmp_path / "config"
    root = tmp_path / "managed"
    nigeria = configure(config)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(config))
    monkeypatch.setenv("LSMS_DATA_DIR", str(root))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")  # generated fixture only
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        helper = nigeria / "_" / "_age_helpers.py"
        native = nigeria / PHYSICAL / "_" / "household_roster.py"
        initial = helper.read_bytes()
        native_sha = sha(native)
        source_stat = helper.stat()
        pyc = Path(importlib.util.cache_from_source(str(helper)))
        py_compile.compile(str(helper), doraise=True,
                           invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
        pyc_sha = sha(pyc)
        magic, flags, when, size = struct.unpack("<4sIII", pyc.read_bytes()[:16])
        assert magic == importlib.util.MAGIC_NUMBER and flags == 0
        assert when == int(source_stat.st_mtime) and size == source_stat.st_size

        hold = ll.Country("Nigeria", preload_panel_ids=False)
        assert hold.waves == ALL and all(hold[t].wave_folder == PHYSICAL for t in QUARTERS)
        seed_sample(root, hold)
        keys_a = expected(hold)
        a = roster(hold)
        assert ages(a) == [42, 28] and check_footers(root, keys_a) == [42, 28]

        # An invented marker changes the fixture's nominal fallback only.
        old = b"return tools.age_handler(age=a, y=y, interview_year=interview_year)"
        new = b"return tools.age_handler(age=a,y=y,interview_year=interview_year+1)"
        assert len(old) == len(new) and initial.count(old) == 1
        helper.write_bytes(initial.replace(old, new, 1))
        os.utime(helper, ns=(source_stat.st_atime_ns, source_stat.st_mtime_ns))
        assert helper.stat().st_mtime_ns == source_stat.st_mtime_ns
        assert helper.stat().st_size == source_stat.st_size
        changed_sha = sha(helper)
        assert changed_sha != hashlib.sha256(initial).hexdigest() and sha(pyc) == pyc_sha

        sample_path = seed_sample(root, hold)
        keys_b = expected(hold)
        assert all(a != b for a, b in zip(keys_a, keys_b))
        b = roster(hold)
        physical_b = check_footers(root, keys_b)
        assert physical_b == ages(b)

        clean_config = tmp_path / "config-clean"
        shutil.copytree(config, clean_config, ignore=shutil.ignore_patterns("__pycache__"))
        assert not list(clean_config.rglob("*.pyc"))
        assert sha(clean_config / "Nigeria/_/_age_helpers.py") == changed_sha
        code = """
import json, sys
from pathlib import Path
import lsms_library as ll
assert Path(ll.__file__).resolve().is_relative_to(Path.cwd())
c=ll.Country("Nigeria", preload_panel_ids=False)
quarters=["2018Q3","2019Q1"]
frame=c.household_roster(waves=quarters)
assert list(frame.index.get_level_values("t"))==quarters and frame.index.is_unique
frame.to_pickle(sys.argv[1])  # only this test's two invented household rows
print(json.dumps([c._table_cache_hash("household_roster",quarters),
                  *(c[t]._input_hash("household_roster") for t in quarters)]))
"""
        def fresh(config, where, label):
            output = tmp_path / (label + "-generated.pkl")
            if where != root:
                dest = where / "Nigeria/var/sample.parquet"
                dest.parent.mkdir(parents=True)
                shutil.copy2(sample_path, dest)
            child = subprocess.run([sys.executable, "-B", "-c", code, str(output)],
                                   cwd=PACKAGE_ROOT, check=True, text=True, capture_output=True,
                                   env=dict(os.environ, LSMS_COUNTRIES_ROOT=str(config),
                                            LSMS_DATA_DIR=str(where)))
            assert json.loads(child.stdout.splitlines()[-1]) == keys_b
            answer = pd.read_pickle(output)
            assert check_footers(where, keys_b) == ages(answer)
            return answer

        def snapshot():
            return [(p.stat().st_ino, p.stat().st_mtime_ns, sha(p)) for p in cache_files(root)]
        before_warm = snapshot()
        warm = fresh(config, root, "warm")
        assert snapshot() == before_warm
        stale_cold = fresh(config, tmp_path / "other-old-pyc", "stale-cold")
        clean = fresh(clean_config, tmp_path / "other-clean", "clean-cold")
        assert ages(clean) == [42, 29]
        assert sha(helper) == changed_sha and sha(pyc) == pyc_sha and sha(native) == native_sha
        assert ages(b) == ages(warm) == ages(stale_cold) == [42, 29], (
            "Nigeria W4 roster rebuilt two quarters with current keys but old timestamp Age bytecode")
        for frame in (b, warm, stale_cold):
            pd.testing.assert_frame_equal(frame, clean, check_exact=True)
            assert frame.attrs == clean.attrs
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()

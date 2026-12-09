"""Actual ESS3 public roster and nested Age loader, invented inputs only."""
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

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.paths import countries_root, data_root

WAVE = "2015-16"
TABLE = "household_roster"
ALL = ["2011-12", "2013-14", WAVE, "2018-19", "2021-22"]
PACKAGE_ROOT = Path(ll.__file__).resolve().parents[1]
STOCK_ETH = PACKAGE_ROOT / "lsms_library" / "countries" / "Ethiopia"
HOUSEHOLD = "invented-ess3-01"
PERSON = "invented-ess3-person-01"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def configure(config):
    target = config / "Ethiopia"
    for folder in ("", *ALL):
        out = target / folder / "_"
        out.mkdir(parents=True)
        for path in (STOCK_ETH / folder / "_").iterdir():
            if path.is_file() and (path.suffix in {".yml", ".py", ".org"}
                                   or path.name == "Makefile"):
                shutil.copyfile(path, out / path.name)
    (target / "_" / "panel_ids.json").write_text("{}")
    (target / "_" / "updated_ids.json").write_text(json.dumps({w: {} for w in ALL}))
    raw = target / WAVE / "Data"
    raw.mkdir()
    pd.DataFrame({
        "household_id2": [HOUSEHOLD], "individual_id2": [PERSON],
        "hh_s1q03": ["Male"], "hh_s1q04a": [float("nan")], "hh_s1q04b": [24],
        "hh_s1q02": ["Head"], "hh_s1q05": [0],
    }).to_stata(raw / "sect1_hh_w3.dta", version=118, write_index=False,
                time_stamp=datetime(2000, 1, 1))
    return target


def public_roster(model):
    frame = model.household_roster(waves=[WAVE])
    assert len(frame) == 1, frame
    assert frame.index.get_level_values("t").tolist() == [WAVE]
    assert frame.index.get_level_values("i").tolist() == [HOUSEHOLD]
    assert frame.index.get_level_values("pid").tolist() == [PERSON]
    assert frame.index.get_level_values("v").tolist() == ["invented-cluster"]
    return frame


def seed_sample(root, model):
    path = root / "Ethiopia" / "var" / "sample.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(
        {"v": ["invented-cluster"], "weight": [1.], "panel_weight": [1.],
         "Rural": ["Rural"], "strata": ["invented-stratum"]},
        index=pd.MultiIndex.from_tuples([(HOUSEHOLD, WAVE)], names=["i", "t"]),
    )
    local_tools.to_parquet(frame, path, absolute_path=True,
                           cache_hash=model._table_cache_hash("sample", ALL),
                           cache_waves=ALL)
    return path


def expected(model):
    return [model._table_cache_hash(TABLE, [WAVE]), model[WAVE]._input_hash(TABLE)]


def cache_files(root):
    return [root / "Ethiopia/var/household_roster.parquet",
            root / f"Ethiopia/{WAVE}/_/household_roster.parquet"]


def opened_keys(root):
    return [local_tools.read_parquet_cache_hash(path) for path in cache_files(root)]


def test_public_ess3_nested_age_uses_current_declared_source(
        fresh_process_fingerprints, tmp_path, monkeypatch):
    config = tmp_path / "config"
    root = tmp_path / "managed"
    eth = configure(config)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(config))
    monkeypatch.setenv("LSMS_DATA_DIR", str(root))
    monkeypatch.setenv("LSMS_ALLOW_INTREE_SOURCES", "1")  # only generated raw fixture
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        helper = eth / "_" / "_age_helpers.py"
        wrapper = eth / WAVE / "_" / "mapping.py"
        initial_bytes = helper.read_bytes()
        a_sha = sha(helper)
        source_stat = helper.stat()
        assert initial_bytes == (STOCK_ETH / "_" / "_age_helpers.py").read_bytes()
        wrapper_sha = sha(wrapper)
        pyc = Path(importlib.util.cache_from_source(str(helper)))
        py_compile.compile(str(helper), doraise=True,
                           invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
        pyc_sha = sha(pyc)
        magic, flags, when, size = struct.unpack("<4sIII", pyc.read_bytes()[:16])
        assert magic == importlib.util.MAGIC_NUMBER and flags == 0
        assert when == int(source_stat.st_mtime) and size == source_stat.st_size
        hold = ll.Country("Ethiopia", preload_panel_ids=False)
        assert hold.waves == ALL
        seed_sample(root, hold)
        keys_a = expected(hold)
        a = public_roster(hold)
        assert a["Age"].tolist() == [2] and opened_keys(root) == keys_a

        # Only a generated source copy gets the unmistakable marker. No
        # scientific change is proposed to the true months-per-year rule.
        old, new = b"return months // 12", b"return months // 24"
        assert len(old) == len(new) and initial_bytes.count(old) == 1
        helper.write_bytes(initial_bytes.replace(old, new, 1))
        os.utime(helper, ns=(source_stat.st_atime_ns, source_stat.st_mtime_ns))
        same_stat = helper.stat()
        assert (same_stat.st_size, same_stat.st_mtime_ns) == (source_stat.st_size, source_stat.st_mtime_ns)
        b_sha = sha(helper)
        assert b_sha != a_sha and sha(pyc) == pyc_sha
        sample_path = seed_sample(root, hold)
        keys_b = expected(hold)
        assert all(x != y for x, y in zip(keys_a, keys_b))
        b = public_roster(hold)
        assert opened_keys(root) == keys_b

        clean_config = tmp_path / "config-clean"
        shutil.copytree(config, clean_config, ignore=shutil.ignore_patterns("__pycache__"))
        assert not list(clean_config.rglob("*.pyc"))
        assert sha(clean_config / "Ethiopia" / "_" / "_age_helpers.py") == b_sha
        code = """
import json, sys
from pathlib import Path
import lsms_library as ll
assert Path(ll.__file__).resolve().is_relative_to(Path.cwd())
c=ll.Country("Ethiopia", preload_panel_ids=False)
w="2015-16"
frame=c.household_roster(waves=[w])
assert len(frame)==1 and frame.index.get_level_values("t").tolist()==[w]
frame.to_pickle(sys.argv[1])  # public frame from this test's own generated data
print(json.dumps([c._table_cache_hash("household_roster",[w]),
                  c[w]._input_hash("household_roster")]))
"""
        def fresh(config, where, label):
            output = tmp_path / (label + "-generated.pkl")
            if where != root:
                dest = where / "Ethiopia/var/sample.parquet"
                dest.parent.mkdir(parents=True)
                shutil.copy2(sample_path, dest)
            proc = subprocess.run([sys.executable, "-B", "-c", code, str(output)],
                                  env=dict(os.environ, LSMS_COUNTRIES_ROOT=str(config),
                                           LSMS_DATA_DIR=str(where)), cwd=PACKAGE_ROOT,
                                  check=True, text=True, capture_output=True)
            assert json.loads(proc.stdout.splitlines()[-1]) == opened_keys(where) == keys_b
            return pd.read_pickle(output)

        def snapshot():
            return [(p.stat().st_ino, p.stat().st_mtime_ns, sha(p)) for p in cache_files(root)]
        before_warm = snapshot()
        warm = fresh(config, root, "warm")
        assert snapshot() == before_warm
        stale_cold = fresh(config, tmp_path / "other-cold-old-pyc", "stale-cold")
        clean = fresh(clean_config, tmp_path / "other-cold-clean", "clean-cold")
        assert clean["Age"].tolist() == [1]
        assert sha(helper) == b_sha and sha(pyc) == pyc_sha and sha(wrapper) == wrapper_sha
        assert "_ethiopia_age_helpers" not in sys.modules
        assert b["Age"].tolist() == warm["Age"].tolist() == stale_cold["Age"].tolist() == [1], (
            "ordinary roster stamped B keys while executing the nested helper's old timestamp pyc")
        for value in (b, warm, stale_cold):
            pd.testing.assert_frame_equal(value, clean, check_exact=True)
            assert value.attrs == clean.attrs
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()

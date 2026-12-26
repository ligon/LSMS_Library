"""Generated evidence for a stable, hashed local helper change in Country.shocks."""
from datetime import datetime
import importlib.util
import hashlib
import json
import os
import py_compile
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import _formatting_leaf, local_tools
from tests.test_gh1831_tanzania_crop_publication import ALL, MODERN, crop

WAVE = MODERN[0]
OLD = "2014-15"
SELECTED = [OLD, WAVE]
TABLE = "shocks"
PACKAGE_ROOT = Path(ll.__file__).resolve().parents[1]


def test_leaf_reads_same_size_edit_with_stale_timestamp_bytecode(tmp_path):
    path = tmp_path / "leaf.py"
    path.write_text("def marker(): return 10\n")
    stat = path.stat()
    py_compile.compile(str(path), doraise=True,
                       invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
    assert Path(importlib.util.cache_from_source(str(path))).is_file()
    first = _formatting_leaf.load_callable(path, "marker")
    assert first() == 10
    path.write_text("def marker(): return 20\n")
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert path.stat().st_size == stat.st_size
    assert path.stat().st_mtime_ns == stat.st_mtime_ns
    assert _formatting_leaf.load_callable(path, "marker")() == 20
    assert first() == 10


def test_leaf_uses_two_explicit_roots_without_global_module_registration(tmp_path):
    name = "fixture_shock_leaf"
    source = "def marker(): return __file__\nother = 2\n"
    paths = [tmp_path / root / (name + ".py") for root in ("a", "b")]
    module_before = sys.modules.get(name)
    path_before = list(sys.path)
    for p in paths:
        p.parent.mkdir()
        p.write_text(source)
    assert [_formatting_leaf.load_callable(p, "marker")() for p in paths] == [
        str(p.resolve()) for p in paths
    ]
    assert _formatting_leaf.load_callable(paths[0], "marker")() == str(paths[0].resolve())
    assert sys.modules.get(name) is module_before and sys.path == path_before
    with pytest.raises(AttributeError, match="no formatting leaf"):
        _formatting_leaf.load_callable(paths[1], "unknown")
    with pytest.raises(TypeError, match="not callable"):
        _formatting_leaf.load_callable(paths[1], "other")


def get_frame(model):
    frame = model.shocks(waves=SELECTED)
    assert len(frame) == 2, frame
    assert set(frame.index.get_level_values("t")) == set(SELECTED)
    assert "HowCoped2" in frame and int(frame.xs(OLD, level="t")["Rank"].iloc[0]) == 2
    return frame


def rank(frame):
    return int(frame.xs(WAVE, level="t")["Rank"].iloc[0])


@pytest.mark.skipif(sys.platform != "linux" or shutil.which("make") is None,
                    reason="the generated pooled script route needs GNU Make on Linux")
def test_shocks_rebuild_after_same_size_helper_edit(fresh_process_fingerprints, crop, monkeypatch):
    monkeypatch.setattr(sys, "dont_write_bytecode", True)
    monkeypatch.setenv("PYTHONDONTWRITEBYTECODE", "1")
    ambient = sys.modules.get("tanzania_shocks")
    raw = crop.tz / WAVE / "Data" / "HH_SEC_R.dta"
    pd.DataFrame({
        "sdd_hhid": ["fixture-hh-0"], "shock_id": ["Drought"],
        "hh_r01": ["YES"], "hh_r02": ["MOST SEVERE"], "hh_r03": ["INCOME LOSS"],
        "hh_r04_1": ["SOLD ASSETS"], "hh_r04_2": ["DID NOT DO ANYTHING"],
    }).to_stata(raw, version=118, write_index=False, time_stamp=datetime(2000, 1, 1))

    old_dir = crop.tz / "2008-15" / "Data"
    old_dir.mkdir()
    pd.DataFrame({
        "r_hhid": ["9999-001"], "round": [4], "hr_00": ["Floods"],
        "hr_01": ["YES"], "hr_02": ["SECOND MOST SEVERE"], "hr_03": ["INCOME LOSS"],
        "hr_06_1": ["SOLD ASSETS"], "hr_06_2": ["DID NOT DO ANYTHING"],
        "hr_06_3": ["DID NOT DO ANYTHING"],
        # GH #1917: unserved follow-ups the script reads raw (here unanswered).
        "hr_04": [float("nan")], "hr_05_1": [float("nan")], "hr_05_2": [float("nan")],
    }).to_stata(old_dir / "upd4_hh_r.dta", version=118, write_index=False,
                time_stamp=datetime(2000, 1, 1))
    live = crop.target.parents[2]
    def sample_for_round():
        crop.seed_sample()
        path = live / "Tanzania" / "var" / "sample.parquet"
        recent = pd.read_parquet(path)
        old = recent.iloc[[0]].copy()
        old.index = pd.MultiIndex.from_tuples([(OLD, "9999-001")], names=["t", "i"])
        local_tools.to_parquet(pd.concat([recent, old]), path, absolute_path=True,
                               cache_hash=crop.fresh()._table_cache_hash("sample", ALL),
                               cache_waves=ALL)
    sample_for_round()

    helper = crop.tz / "_" / "tanzania_shocks.py"
    initial = crop.fresh()
    initial_key = initial._table_cache_hash(TABLE, SELECTED)
    initial_wave = initial[WAVE]._input_hash(TABLE)
    before = rank(get_frame(initial))
    assert before == 1
    stat = helper.stat()
    text = helper.read_text()
    old, new = "'MOST SEVERE': 1", "'MOST SEVERE': 3"
    assert text.count(old) == 1
    helper.write_text(text.replace(old, new))
    os.utime(helper, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert helper.stat().st_size == stat.st_size
    assert helper.stat().st_mtime_ns == stat.st_mtime_ns
    # The rank change is an invented marker, not a scientific proposed rule.
    # The synthetic Sample's key includes all local Python helpers too.
    sample_for_round()
    source_b = hashlib.sha256(helper.read_bytes()).hexdigest()
    assert not Path(importlib.util.cache_from_source(str(helper))).exists()
    held = crop.fresh()  # fresh Country in the original Python process
    new_key = held._table_cache_hash(TABLE, SELECTED)
    new_wave = held[WAVE]._input_hash(TABLE)
    assert new_key != initial_key and new_wave != initial_wave
    after = get_frame(held)
    country_file = live / "Tanzania" / "var" / "shocks.parquet"
    wave_file = live / "Tanzania" / WAVE / "_" / "shocks.parquet"
    def check_file(path, key):
        actual = local_tools.read_parquet_cache_hash(path)
        assert actual in (key, key.encode())
    check_file(country_file, new_key)
    check_file(wave_file, new_wave)
    public_repeat = get_frame(crop.fresh())

    fresh_root = crop.scratch / "fresh-managed"
    dest = fresh_root / "Tanzania" / "var"
    dest.mkdir(parents=True)
    shutil.copy2(live / "Tanzania" / "var" / "sample.parquet", dest / "sample.parquet")
    code = """
import json, sys
from pathlib import Path
import lsms_library as ll
from lsms_library import local_tools

assert Path(ll.__file__).resolve().is_relative_to(Path.cwd())
one = ll.Country("Tanzania", preload_panel_ids=False)
wave = "2019-20"
selected = ["2014-15", wave]
out = one.shocks(waves=selected)
assert len(out) == 2 and set(out.index.get_level_values("t")) == set(selected)
assert int(out.xs("2014-15", level="t")["Rank"].iloc[0]) == 2
out.to_pickle(sys.argv[1])  # only the invented data generated by this test
print(json.dumps([one._table_cache_hash("shocks", selected),
                  one[wave]._input_hash("shocks")]))
"""
    def fresh_process(root):
        output = crop.scratch / f"{root.name}-shocks-generated.pkl"
        child = subprocess.run([sys.executable, "-B", "-c", code, str(output)],
                               cwd=PACKAGE_ROOT,
                               env=dict(os.environ, LSMS_DATA_DIR=str(root)),
                               check=True, text=True, capture_output=True)
        key, wave = json.loads(child.stdout.splitlines()[-1])
        return pd.read_pickle(output), key, wave
    def snapshot():
        return [(f.stat().st_ino, f.stat().st_mtime_ns, hashlib.sha256(f.read_bytes()).hexdigest())
                for f in (country_file, wave_file)]
    before_warm = snapshot()
    warm, warm_key, warm_wave = fresh_process(live)
    assert warm_key == new_key and warm_wave == new_wave and snapshot() == before_warm
    fresh, fresh_key, fresh_wave = fresh_process(fresh_root)
    assert hashlib.sha256(helper.read_bytes()).hexdigest() == source_b
    assert not Path(importlib.util.cache_from_source(str(helper))).exists()
    assert rank(fresh) == 3 and fresh_key == new_key and fresh_wave == new_wave
    check_file(dest / "shocks.parquet", new_key)
    check_file(fresh_root / "Tanzania" / WAVE / "_" / "shocks.parquet", new_wave)
    assert (rank(after), rank(public_repeat), rank(warm)) == (3, 3, 3)
    for frame in (after, public_repeat, warm):
        pd.testing.assert_frame_equal(frame, fresh, check_exact=True)
        assert frame.attrs == fresh.attrs
    assert sys.modules.get("tanzania_shocks") is ambient

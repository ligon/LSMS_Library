"""A direct wave producer owns the result it just published (GH #1748)."""
import os
from pathlib import Path
import subprocess

import pandas as pd
import pytest
import yaml

from lsms_library import country as C, local_tools as L
from lsms_library.paths import countries_root, data_root


@pytest.mark.parametrize("outcome", ["publication", "zero", "missing", "error"])
def test_direct_wave_fallback_keeps_its_produced_snapshot(tmp_path, monkeypatch, outcome):
    """Release the other reader's normal eviction before discovering outputs."""
    config, data = tmp_path / "countries", tmp_path / "data"
    name, first, second = "WaveReceipt1748", "2000", "2001"
    country = config / name
    (country / "_").mkdir(parents=True)
    for wave in (first, second):
        (country / wave / "_").mkdir(parents=True)
    (country / "_/data_scheme.yml").write_text(yaml.safe_dump({
        "Country": name,
        "Waves": [first, second],
        "Data Scheme": {"facts": {"index": "(i, t)", "x": "float"}},
    }))

    writer = """
import pandas as pd
from lsms_library.local_tools import to_parquet
frame = pd.DataFrame({"x": [1.0]}, index=pd.Index(["invented"], name="i"))
"""
    regular = writer + 'to_parquet(frame, "facts.parquet")\n'
    first_script = country / first / "_/facts.py"
    first_script.write_text({
        "publication": regular + 'to_parquet(frame, "sibling.parquet")\n',
        "zero": writer + 'to_parquet(frame.iloc[:0], "facts.parquet")\n',
        "missing": "# Successful exit without a wave output.\n",
        "error": regular + "raise SystemExit(7)\n",
    }[outcome])
    (country / second / "_/facts.py").write_text(regular)
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(config))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_ISSUES_LOG", str(tmp_path / "issues.log"))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()

    class NoStageRepo:
        def __init__(self, path):
            assert Path(path) == config
        def close(self):
            pass

    monkeypatch.setattr(C, "Repo", NoStageRepo)
    monkeypatch.setattr(L, "_warm_dvc_cache_for_feature", lambda *args, **kw: None)
    original = subprocess.run
    public = data / name / first / "_/facts.parquet"
    composite = data / name / "var/facts.parquet"
    intervened = []

    def run(argv, *args, **kwargs):
        result = original(argv, *args, **kwargs)
        if outcome == "publication" and len(argv) == 2 and argv[1] == str(first_script):
            assert public.is_file() and L.read_parquet_cache_hash(public) is None
            other = C.Country(name, preload_panel_ids=False)
            other._evict_hashless_wave_caches("facts")
            assert public.exists()  # current: not evicted any more (GH #1748)
            public.unlink()  # the snapshot still has to survive any other loss
            intervened.append(True)
        return result

    monkeypatch.setattr(C.subprocess, "run", run)
    c = C.Country(name, preload_panel_ids=False)
    try:
        if outcome == "error":
            with pytest.raises(subprocess.CalledProcessError) as failure:
                c._aggregate_wave_data(None, "facts")
            assert failure.value.returncode == 7
            assert public.is_file() and not composite.exists()
        elif outcome == "missing":
            with pytest.raises(C.LostWaveError, match=first):
                c._aggregate_wave_data(None, "facts")
            assert L.read_parquet_cache_waves(composite) == [second]
        else:
            got = c._aggregate_wave_data(None, "facts")
            assert intervened == ([True] if outcome == "publication" else [])
            assert set(got.index.get_level_values("t")) == (
                {first, second} if outcome == "publication" else {second})
            assert L.read_parquet_cache_waves(composite) == [first, second]
            if outcome == "publication":
                assert (public.parent / "sibling.parquet").is_file()
        assert not list(data.rglob(".lsms-wave-handoff-*"))
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


@pytest.mark.parametrize("stamped", [False, True])
@pytest.mark.parametrize("copy", [False, True])
def test_writer_preserves_only_its_bound_wave_output(tmp_path, monkeypatch, stamped, copy):
    wave = tmp_path / "country/2000/_"
    retained = wave / ".lsms-wave-handoff-test" / "facts.parquet"
    retained.parent.mkdir(parents=True)
    public = wave / "facts.parquet"
    sibling = wave / "other.parquet"
    monkeypatch.setenv("_LSMS_WAVE_RESULT", str(retained))
    monkeypatch.setenv("_LSMS_WAVE_RESULT_PARENT", str(os.getppid()))

    if copy:
        def no_link(*args):
            raise OSError("synthetic filesystem without hard links")
        monkeypatch.setattr(L.os, "link", no_link)

    frame = pd.DataFrame({"x": [1.0]}, index=pd.Index(["invented"], name="i"))
    options = {"cache_hash": "example", "cache_waves": ["2000"]} if stamped else {}
    L.to_parquet(frame, public, absolute_path=True, **options)
    assert retained.read_bytes() == public.read_bytes()
    assert L.read_parquet_cache_waves(retained) == (["2000"] if stamped else None)
    before = retained.read_bytes()
    L.to_parquet(frame * 2, sibling, absolute_path=True)
    assert sibling.is_file() and retained.read_bytes() == before

    # A child of the selected producer must not replace its parent's snapshot.
    monkeypatch.setenv("_LSMS_WAVE_RESULT_PARENT", str(os.getpid()))
    L.to_parquet(frame * 3, public, absolute_path=True)
    assert retained.read_bytes() == before
    public.unlink()
    pd.testing.assert_frame_equal(pd.read_parquet(retained), frame)


def test_cache_stamp_and_nested_launch_are_not_producer_handoffs(tmp_path, monkeypatch):
    wave = tmp_path / "country/2000/_"
    retained = wave / ".lsms-wave-handoff-test" / "facts.parquet"
    retained.parent.mkdir(parents=True)
    public = wave / "facts.parquet"
    frame = pd.DataFrame({"x": [1.0]}, index=pd.Index(["invented"], name="i"))
    L.to_parquet(frame, public, absolute_path=True)
    monkeypatch.setenv("_LSMS_WAVE_RESULT", str(retained))
    monkeypatch.setenv("_LSMS_WAVE_RESULT_PARENT", str(os.getppid()))

    assert L.stamp_parquet_hash(public, "migration")
    assert L.read_parquet_cache_hash(public) == "migration"
    assert not retained.exists()
    env = C._script_subprocess_env()
    assert "_LSMS_WAVE_RESULT" not in env
    assert "_LSMS_WAVE_RESULT_PARENT" not in env

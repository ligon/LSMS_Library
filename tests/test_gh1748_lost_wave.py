"""A requested wave that was lost during the build is never silence (GH #1748).

The invented country has a ``_/Makefile`` with a rule for its wave files and
none for the country file, as Nigeria ``sample`` and CotedIvoire
``people_last7days`` have.  Another process deletes one wave's file after Make
wrote it and before this process reads it.  ``run_make_target`` then asks Make
for the wave file by its data-root name (no rule, exit 2) and for the existing
``var/facts.parquet`` (no rule either, but "up to date", exit 0), and takes
that country file for the wave's output.

The assertions do not choose between the possible repairs: a call may return
the wave's own rows or raise, but it may not return a table without the wave,
nor the wave's rows from an earlier build.
"""
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pytest
import yaml

from lsms_library import country as C, local_tools as L
from lsms_library.paths import countries_root, data_root

NAME, A, B = "LostWave1748", "2000", "2001"
SCRIPT = """
import pandas as pd
from lsms_library.local_tools import to_parquet
index = pd.MultiIndex.from_tuples([("{wave}", "invented")], names=["t", "i"])
to_parquet(pd.DataFrame({{"x": [{value}]}}, index=index), "facts.parquet")
"""


@pytest.fixture
def survey(tmp_path, monkeypatch):
    config, data = tmp_path / "countries", tmp_path / "data"
    root = config / NAME
    for folder in ("_", f"{A}/_", f"{B}/_"):
        (root / folder).mkdir(parents=True)
    (root / "_/data_scheme.yml").write_text(yaml.safe_dump({
        "Country": NAME, "Waves": [A, B],
        "Data Scheme": {"facts": {"index": "(t, i)", "x": "float"}}}))
    (root / "_/Makefile").write_text(
        "../%/_/facts.parquet: ../%/_/facts.py\n"
        f"\t(cd $(@D) && {sys.executable} ./facts.py)\n")
    for wave in (A, B):
        (root / wave / "_/facts.py").write_text(SCRIPT.format(wave=wave, value=1.0))
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(config))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_BUILD_WORKERS", "1")
    monkeypatch.setenv("LSMS_ISSUES_LOG", str(tmp_path / "issues.log"))
    for name in ("LSMS_NO_CACHE", "VAR_DIR", "MAKEFLAGS"):
        monkeypatch.delenv(name, raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()

    class NoStageRepo:
        def __init__(self, path):
            assert Path(path) == config

        def close(self):
            pass

    monkeypatch.setattr(C, "Repo", NoStageRepo)
    monkeypatch.setattr(L, "_warm_dvc_cache_for_feature", lambda *args, **kw: None)

    class Survey:
        script = root / B / "_/facts.py"
        country_file = data / NAME / "var/facts.parquet"
        wave_file = data / NAME / B / "_/facts.parquet"
        lost, make = 0, []

        def country(self):
            return C.Country(NAME, preload_panel_ids=False)

        def lose(self, how):
            """Delete B's file once, right after the Make run that wrote it."""
            original = subprocess.run

            def run(argv, *args, **kwargs):
                try:
                    done = original(argv, *args, **kwargs)
                except subprocess.CalledProcessError as error:
                    self.make.append((argv[-1], error.returncode))
                    raise
                if argv[0] == "make":
                    self.make.append((argv[-1], done.returncode))
                    if argv[-1] == f"../{B}/_/facts.parquet" and not self.lost:
                        self.lost += 1
                        assert self.wave_file.is_file()
                        if how == "eviction":
                            self.country()._evict_hashless_wave_caches("facts")
                        else:
                            self.wave_file.unlink()
                return done
            monkeypatch.setattr(C.subprocess, "run", run)

    try:
        yield Survey()
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


def _values(call):
    """``{wave: x}`` as served, or ``None`` if the call refused."""
    try:
        frame = call()
    except Exception as error:  # which class it is belongs to the repair
        assert B in str(error), error
        return None
    return dict(zip(frame.index.get_level_values("t"), frame["x"]))


@pytest.mark.parametrize("how", ["eviction", "unlink"])
@pytest.mark.parametrize("request_waves", [[B], None], ids=["one-wave", "all-waves"])
def test_a_lost_wave_is_rebuilt_or_refused(survey, how, request_waves):
    assert _values(lambda: survey.country().facts(waves=[A])) == {A: 1.0}
    survey.lose(how)
    got = _values(lambda: survey.country().facts(waves=request_waves))
    assert survey.lost == 1
    want = {B: 1.0} if request_waves else {A: 1.0, B: 1.0}
    assert got in (None, want), f"served {got}; Make calls {survey.make}"


def test_an_earlier_build_is_not_served_as_the_lost_wave(survey):
    """The country file on disk holds B, but from B's script before an edit."""
    assert _values(lambda: survey.country().facts()) == {A: 1.0, B: 1.0}
    survey.script.write_text(SCRIPT.format(wave=B, value=2.0))
    survey.lose("unlink")
    got = _values(lambda: survey.country().facts())
    assert survey.lost == 1
    assert got in (None, {A: 1.0, B: 2.0}), f"served {got}; Make calls {survey.make}"


def test_with_no_country_file_the_wave_script_recovers_the_wave(survey):
    """The control: without ``var/facts.parquet`` Make has nothing to hand back."""
    survey.lose("unlink")
    assert _values(lambda: survey.country().facts()) == {A: 1.0, B: 1.0}
    assert survey.lost == 1


def test_a_script_that_writes_no_rows_is_an_answer(survey):
    survey.script.write_text(SCRIPT.format(wave=B, value=1.0).replace(
        "index=index)", "index=index).iloc[:0]"))
    assert _values(lambda: survey.country().facts(waves=[A])) == {A: 1.0}
    assert _values(lambda: survey.country().facts(waves=[B])) == {}
    assert _values(lambda: survey.country().facts()) == {A: 1.0}
    assert L.read_parquet_cache_waves(survey.country_file) == [A, B]

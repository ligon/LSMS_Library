"""A requested wave that was lost during the build is never silence (GH #1748).

The invented country has a ``_/Makefile`` with a rule for its wave files and
none for the country file, as Nigeria ``sample`` and CotedIvoire
``people_last7days`` have.  Another process deletes one wave's file after Make
wrote it and before this process reads it.  ``run_make_target`` then asks Make
for the wave file by its data-root name (no rule, exit 2) and for the existing
``var/facts.parquet`` (no rule either, but "up to date", exit 0), and takes
that country file for the wave's output.

Two repairs are pinned here.  The other process's eviction leaves a wave file
alone if its launch stamp names the current inputs, and a call whose rebuild
has no answer for a requested wave raises ``LostWaveError``.  The third part,
not taking an unproduced country file for the wave's output, moves every cache
key and is not built yet: its test is a strict expected failure.
"""
from pathlib import Path
import pickle
import subprocess
import sys

import pandas as pd
import pytest
import yaml

from lsms_library import country as C, local_tools as L
from lsms_library.errors import LostWaveError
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
    except LostWaveError as error:
        assert (error.country, error.table, error.waves) == (NAME, "facts", (B,))
        assert all(s in str(error) for s in (NAME, "facts", B, "LSMS_DATA_DIR"))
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
    # The eviction no longer removes the file; a plain delete is refused.
    assert got == (want if how == "eviction" else None), f"Make calls {survey.make}"
    # Nothing was recorded for the lost wave: the next call builds it.
    assert _values(lambda: survey.country().facts()) == {A: 1.0, B: 1.0}


@pytest.mark.xfail(strict=True, reason="GH #1748 part 3 (run_make_target) is not built")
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


def test_a_script_that_succeeds_without_its_file_is_refused(survey):
    good = survey.script.read_text()
    assert _values(lambda: survey.country().facts(waves=[A])) == {A: 1.0}
    survey.script.write_text("# exits 0 and writes nothing\n")
    for _ in range(2):  # a second call does not read the first as an answer
        assert _values(lambda: survey.country().facts(waves=[B])) is None
        assert _values(lambda: survey.country().facts()) is None
    assert _values(lambda: survey.country().facts(waves=[A])) == {A: 1.0}
    survey.script.write_text(good)
    assert _values(lambda: survey.country().facts()) == {A: 1.0, B: 1.0}


@pytest.mark.parametrize("warm", [False, True])
def test_a_script_that_cannot_read_its_source_fails_as_before(survey, warm):
    """A machine without the wave's file gets the script's failure, not this error."""
    if warm:
        assert _values(lambda: survey.country().facts(waves=[A])) == {A: 1.0}
    survey.script.write_text("raise FileNotFoundError('../Data/not_here.dta')\n")
    for waves in ([B], None):
        with pytest.raises(subprocess.CalledProcessError):
            survey.country().facts(waves=waves)
    assert _values(lambda: survey.country().facts(waves=[A])) == {A: 1.0}


def test_eviction_keeps_only_a_file_with_the_current_stamp(survey, monkeypatch):
    survey.country().facts()
    first = survey.wave_file.stat().st_ino
    survey.country()._evict_hashless_wave_caches("facts")
    assert survey.wave_file.stat().st_ino == first
    # A table that declares sibling tables: the stamp does not cover those.
    c = survey.country()
    with monkeypatch.context() as patch:
        patch.setattr(C.Country, "_country_cache_dependencies", {"facts": ["other"]})
        assert not c._wave_file_is_current(survey.wave_file, "facts")
    # The lever: a country with a Makefile leaves it to the Wave gate.
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    assert survey.country()._wave_file_is_current(survey.wave_file, "facts")
    monkeypatch.delenv("LSMS_NO_CACHE")
    survey.script.write_text(SCRIPT.format(wave=B, value=2.0))
    survey.country()._evict_hashless_wave_caches("facts")
    assert not survey.wave_file.exists()


def test_no_cache_still_runs_the_scripts(survey, monkeypatch):
    survey.country().facts()
    before = survey.wave_file.stat().st_mtime_ns
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    monkeypatch.setattr(C, "_WAVE_STAMP_SESSION", "another process")
    assert _values(lambda: survey.country().facts()) == {A: 1.0, B: 1.0}
    assert survey.wave_file.stat().st_mtime_ns != before


@pytest.mark.parametrize("rows", [0, 1])
def test_a_concurrent_writer_with_less_coverage(survey, monkeypatch, rows):
    """Another process replaces the country parquet before this call is judged.

    B's own current file says which it is: no rows is B's answer, rows that
    the frame does not hold are a loss."""
    if not rows:
        survey.script.write_text(SCRIPT.format(wave=B, value=1.0).replace(
            "index=index)", "index=index).iloc[:0]"))
    whole = survey.country().facts()
    only_a = whole[whole.index.get_level_values("t") == A]
    c = survey.country()
    L.to_parquet(only_a, survey.country_file, absolute_path=True,
                 cache_hash="another writer", cache_waves=[A])

    def judge(frame):
        c.__dict__["_wave_watch"] = {(C.threading.get_ident(), "facts"):
                                     {"asked": [A, B], "rebuilt": True}}
        c._refuse_lost_waves(frame, "facts")
    judge(whole)
    if rows:
        with pytest.raises(LostWaveError):
            judge(only_a)
    else:
        judge(only_a)
    # A call that did not rebuild is not judged.
    c._refuse_lost_waves(only_a, "facts")


def test_the_error_crosses_a_process_boundary():
    error = LostWaveError("text", country=NAME, table="facts", waves=[B])
    copy = pickle.loads(pickle.dumps(error))
    assert (str(copy), copy.country, copy.table, copy.waves) == ("text", NAME, "facts", (B,))
    # Not one of the builtins the derived-table paths read as a failed build.
    assert not isinstance(error, (OSError, KeyError, ValueError, RuntimeError))


# -- what the kept file's stamp proves (GH #479) ------------------------------

READER = """
from pathlib import Path
import sys
sys.path.append("../../_/")
import pandas as pd
import helper
import country_helper
from lsms_library.local_tools import to_parquet
here = Path(".").resolve().parent
source = "../Data/literal.dta"  # named in one literal
built = f"../Data/{{'built'}}.dta"  # not seen by the key
with open(here / "_/runs.log", "a") as log:
    log.write("run\\n")
index = pd.MultiIndex.from_tuples([("{wave}", "invented")], names=["t", "i"])
to_parquet(pd.DataFrame({{"x": [helper.X + country_helper.X]}}, index=index), "facts.parquet")
"""
TABLE = "#+name: harmonize_food\n| Code | Preferred Label |\n|------+-----------------|\n| 1    | {} |\n"
SIDECAR = "outs:\n- md5: {}\n  size: 1\n  hash: md5\n  path: {}\n"


@pytest.fixture
def reader(survey):
    """B's script imports a wave and a country helper and names a source."""
    wave, country = survey.script.parent, survey.script.parents[2] / "_"
    (wave.parent / "Data").mkdir()
    survey.files = {
        "wave script": survey.script,
        "wave helper": wave / "helper.py",
        "country helper": country / "country_helper.py",
        "wave org table": wave / "categorical_mapping.org",
        "country org table": country / "categorical_mapping.org",
        "conversion table": country / "conversions.csv",
        "Makefile": country / "Makefile",
        "data_scheme.yml": country / "data_scheme.yml",
        "source sidecar": wave.parent / "Data/literal.dta.dvc",
        "sidecar of a built path": wave.parent / "Data/built.dta.dvc",
    }
    survey.script.write_text(READER.format(wave=B))
    for helper in ("wave helper", "country helper"):
        survey.files[helper].write_text("X = 0.5\n")
    for org in ("wave org table", "country org table"):
        survey.files[org].write_text(TABLE.format("Maize"))
    survey.files["conversion table"].write_text("u,kg\nbag,50\n")
    for name in ("literal", "built"):
        (wave.parent / f"Data/{name}.dta.dvc").write_text(SIDECAR.format("a" * 32, f"{name}.dta"))
    log = wave / "runs.log"
    survey.runs = lambda: log.read_text().count("run") if log.exists() else 0
    return survey


def _edit(path):
    """A change of content; the mtime is set back so Make sees no newer file."""
    import os
    before = path.stat()
    text = path.read_text()
    new = {".py": text + "\n# edited\n", ".org": text.replace("Maize", "Rice"),
           ".csv": text.replace("50", "60"), ".dvc": text.replace("a" * 32, "b" * 32),
           ".yml": text + "# edited\n", "": text + "# edited\n"}[path.suffix]
    assert new != text
    path.write_text(new)
    os.utime(path, ns=(before.st_atime_ns, before.st_mtime_ns))


INPUTS = ["wave script", "wave helper", "country helper", "wave org table",
          "country org table", "conversion table", "Makefile", "data_scheme.yml",
          "source sidecar"]


@pytest.mark.parametrize("route", ["warm", "var missing", "no cache", "no cache, var missing"])
@pytest.mark.parametrize("name", INPUTS)
def test_an_edit_to_any_hashed_input_runs_the_script_again(reader, monkeypatch, name, route):
    assert _values(lambda: reader.country().facts()) == {A: 1.0, B: 1.0}
    assert reader.runs() == 1
    _edit(reader.files[name])
    if "var missing" in route:
        reader.country_file.unlink()
    if "no cache" in route:
        monkeypatch.setenv("LSMS_NO_CACHE", "1")
    assert _values(lambda: reader.country().facts()) == {A: 1.0, B: 1.0}
    assert reader.runs() == 2


def test_an_edited_value_is_the_one_served(reader):
    reader.country().facts()
    reader.files["wave helper"].write_text("X = 7.5\n")
    reader.country_file.unlink()
    assert _values(lambda: reader.country().facts()) == {A: 1.0, B: 8.0}


def test_no_cache_runs_the_script_again_without_an_edit(reader, monkeypatch):
    reader.country().facts()
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    reader.country().facts()
    assert reader.runs() == 2


def test_without_an_edit_a_missing_country_file_runs_no_script(reader):
    reader.country().facts()
    reader.country_file.unlink()
    assert _values(lambda: reader.country().facts()) == {A: 1.0, B: 1.0}
    assert reader.runs() == 1


def test_a_source_whose_path_is_built_is_not_seen(reader, monkeypatch):
    """The stated limit of the key: no read notices this sidecar.  Clearing the
    table, or LSMS_NO_CACHE, still runs the script."""
    from lsms_library.cli import app
    from typer.testing import CliRunner
    reader.country().facts()
    _edit(reader.files["sidecar of a built path"])
    reader.country().facts()
    reader.country_file.unlink()
    reader.country().facts()
    assert reader.runs() == 1
    done = CliRunner().invoke(app, ["cache", "clear", "--country", NAME, "--method", "facts"])
    assert done.exit_code == 0, done.output
    assert not reader.wave_file.exists()
    reader.country().facts()
    assert reader.runs() == 2
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    reader.country().facts()
    assert reader.runs() == 3

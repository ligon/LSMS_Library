"""A rebuild does not delete a wave file that another process is using (GH #1748).

The invented country has a ``_/Makefile`` with a rule for its wave files and
none for the country file, as Nigeria ``sample`` and CotedIvoire
``people_last7days`` have.  Another process deletes one wave's file after Make
wrote it and before this process reads it.  ``run_make_target`` then asks Make
for the wave file by its data-root name (no rule, exit 2) and for the existing
``var/facts.parquet`` (no rule either, but "up to date", exit 0), and takes
that country file for the wave's output: the wave is missing from the table.

The other process's rebuild now sees that this one is under way and leaves the
file.  With nobody else there a rebuild deletes and builds again, as before:
the stamp in a file names its inputs, not what its script managed to read.
"""
import contextvars
import fcntl
import multiprocessing
import os
from pathlib import Path
import subprocess
import sys

import pytest
import yaml

from lsms_library import _build_turns as T, country as C, local_tools as L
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
        lock = data / NAME / "var/facts.build.lock"

        def country(self):
            return C.Country(NAME, preload_panel_ids=False)

        def facts(self, waves=None):
            """``{wave: x}`` as served."""
            frame = self.country().facts(waves=waves)
            return dict(zip(frame.index.get_level_values("t"), frame["x"]))

        def evict_elsewhere(self):
            """What another process's rebuild deletes, in its own context."""
            contextvars.Context().run(
                lambda: self.country()._evict_hashless_wave_caches("facts"))

        def after_make(self, action):
            """Run *action* once, right after Make wrote B's file."""
            original, done = subprocess.run, []

            def run(argv, *args, **kwargs):
                result = original(argv, *args, **kwargs)
                if argv[0] == "make" and argv[-1] == f"../{B}/_/facts.parquet" and not done:
                    done.append(True)
                    assert self.wave_file.is_file()
                    action()
                return result
            monkeypatch.setattr(C.subprocess, "run", run)
            return done

    try:
        yield Survey()
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


def _free(path):
    """Is nobody rebuilding?"""
    with open(path) as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return False
        return True


@pytest.mark.parametrize("waves", [[B], None], ids=["one-wave", "all-waves"])
def test_a_rebuild_elsewhere_leaves_the_file_being_used(survey, waves):
    assert survey.facts([A]) == {A: 1.0}
    done = survey.after_make(survey.evict_elsewhere)
    assert survey.facts(waves) == ({B: 1.0} if waves else {A: 1.0, B: 1.0})
    assert done and _free(survey.lock)


def test_a_direct_wave_read_is_protected_too(survey):
    survey.facts([A])
    done = survey.after_make(survey.evict_elsewhere)
    assert survey.country()[B].grab_data("facts")["x"].tolist() == [1.0]
    assert done and _free(survey.lock)


@pytest.mark.parametrize("earlier", [False, True])
@pytest.mark.xfail(strict=True, reason="GH #1748: needs a change to the wave loader")
def test_a_file_removed_by_other_means_is_still_silence(survey, earlier):
    """``cache clear`` or ``rm`` during a build takes no lock.  The table lacks
    the wave, or serves it from before an edit of its script."""
    survey.facts(None if earlier else [A])
    survey.script.write_text(SCRIPT.format(wave=B, value=2.0))
    survey.after_make(survey.wave_file.unlink)
    assert survey.facts() == {A: 1.0, B: 2.0}


# -- a file made while a source was missing (PR #2473 review, 2) ---------------

TOLERANT = """
from pathlib import Path
import pandas as pd
from lsms_library.local_tools import get_dataframe, to_parquet
try:
    x = float(get_dataframe({source!r})["x"].iloc[0])
except Exception:  # as 21 Uganda scripts do
    x = 0.0
index = pd.MultiIndex.from_tuples([("{wave}", "invented")], names=["t", "i"])
to_parquet(pd.DataFrame({{"x": [x]}}, index=index), "facts.parquet")
"""


@pytest.fixture
def gap(survey, tmp_path):
    survey.source = tmp_path / "source.csv"
    survey.script.write_text(TOLERANT.format(source=str(survey.source), wave=B))
    assert survey.facts([B]) == {B: 0.0}
    survey.source.write_text("x\n5\n")
    return survey


@pytest.mark.parametrize("how", ["one more wave", "var deleted", "no cache"])
def test_the_next_rebuild_reads_the_source_that_is_back(gap, monkeypatch, how):
    if how == "var deleted":
        gap.country_file.unlink()
    elif how == "no cache":
        monkeypatch.setenv("LSMS_NO_CACHE", "1")
    assert gap.facts() == {A: 1.0, B: 5.0}


def test_a_killed_process_does_not_keep_the_file(gap):
    holder = _holder(gap.lock)
    holder.kill()
    holder.wait()
    assert gap.facts() == {A: 1.0, B: 5.0}


def test_a_failed_rebuild_does_not_keep_the_file(gap):
    """The failed call's lock is gone although its exception is still held."""
    script = gap.script.parents[2] / A / "_/facts.py"
    good = script.read_text()
    script.write_text("raise SystemExit(7)\n")
    with pytest.raises(subprocess.CalledProcessError) as failure:
        gap.facts()
    assert failure.value is not None and _free(gap.lock)
    script.write_text(good)
    assert gap.facts() == {A: 1.0, B: 5.0}


# -- no call is refused, whatever another process publishes (review, 1 and 3) --

def test_a_narrower_country_file_from_elsewhere_changes_no_answer(survey):
    """Two processes ask for different waves; B correctly has no rows."""
    survey.script.write_text(SCRIPT.format(wave=B, value=1.0).replace(
        "index=index)", "index=index).iloc[:0]"))

    def publish():
        contextvars.Context().run(lambda: survey.facts([A]))
    done = survey.after_make(publish)
    assert survey.facts([B]) == {}
    assert done and survey.facts() == {A: 1.0}


# -- the lock -----------------------------------------------------------------

HOLDER = """
import sys, time
from pathlib import Path
from lsms_library import _build_turns as T
def work():
    with T.rebuild(Path(sys.argv[1])) as others:
        assert not others
    print("held", flush=True)
    time.sleep(120)
T.table_call(work)()
"""


def _holder(lock):
    process = subprocess.Popen([sys.executable, "-c", HOLDER, str(lock)],
                               stdout=subprocess.PIPE, text=True)
    assert process.stdout.readline() == "held\n"
    return process


def test_only_a_current_file_is_spared_and_only_while_it_is_used(survey):
    survey.facts()
    holder = _holder(survey.lock)
    try:
        survey.evict_elsewhere()
        assert survey.wave_file.exists()
        good = survey.script.read_text()
        survey.script.write_text(good + "# edited\n")
        survey.evict_elsewhere()
        assert not survey.wave_file.exists()  # its stamp names other inputs
        survey.script.write_text(good)
        assert survey.facts() == {A: 1.0, B: 1.0}
    finally:
        holder.kill()
        holder.wait()
    survey.evict_elsewhere()
    assert not survey.wave_file.exists()


def test_a_table_with_sibling_dependencies_is_never_spared(survey, monkeypatch):
    survey.facts()
    assert survey.country()._wave_file_is_current(survey.wave_file, "facts")
    monkeypatch.setattr(C.Country, "_country_cache_dependencies", {"facts": ["other"]})
    assert not survey.country()._wave_file_is_current(survey.wave_file, "facts")


def test_a_folder_is_spared_only_if_current_for_all_its_waves(survey, monkeypatch):
    """One folder can hold several waves, each with its own inputs."""
    survey.facts()

    def spared():
        country = survey.country()
        assert country.waves == [A, B]
        country.wave_folder_map = {A: B, B: B}
        return country._wave_file_is_current(survey.wave_file, "facts")

    monkeypatch.setattr(C, "_wave_stamp_refusal", lambda *args, **kwargs: None)
    assert spared()
    monkeypatch.setattr(C, "_wave_stamp_refusal", lambda footer, wave, *args, **kwargs:
                        "another key" if wave.year == B else None)
    assert not spared()


def test_no_cache_deletes_where_no_makefile_applies_it(survey, monkeypatch):
    """GH #479: without a Makefile, the deletion is what makes the lever rebuild."""
    survey.facts()
    monkeypatch.setattr(C, "_wave_stamp_refusal", lambda *args, **kwargs: None)
    monkeypatch.setenv("LSMS_NO_CACHE", "1")
    assert survey.country()._wave_file_is_current(survey.wave_file, "facts")
    (survey.script.parents[2] / "_/Makefile").unlink()
    assert not survey.country()._wave_file_is_current(survey.wave_file, "facts")
    monkeypatch.delenv("LSMS_NO_CACHE")
    assert survey.country()._wave_file_is_current(survey.wave_file, "facts")


def test_a_build_that_runs_the_script_itself_does_not_spare_its_file(survey):
    """GH #1831: it reads a private copy, and a file from elsewhere would let
    it write the country file without the publication guard."""
    survey.facts()
    country = survey.country()
    scope = C._OwnedWaveScope(country, "facts", "key", "make", {B: "digest"}, {})
    token = C._OWNED_WAVE_SCOPE.set(scope)
    try:
        assert not country._wave_file_is_current(survey.wave_file, "facts")
        other = survey.wave_file.parents[2] / A / "_/facts.parquet"
        assert country._wave_file_is_current(other, "facts")
    finally:
        C._OWNED_WAVE_SCOPE.reset(token)


def test_without_file_locks_everything_is_as_before(survey, monkeypatch):
    def refuse(*args):
        raise OSError("no locks here")
    monkeypatch.setattr(fcntl, "flock", refuse)
    assert survey.facts() == {A: 1.0, B: 1.0}
    survey.evict_elsewhere()
    assert not survey.wave_file.exists()


@pytest.mark.parametrize("fail", [False, True])
def test_the_lock_lasts_until_the_outermost_call_returns(tmp_path, fail):
    path = tmp_path / "var/facts.build.lock"

    @T.table_call
    def nested():
        with T.rebuild(path) as others:
            assert not others  # our own caller is not another process
        assert not _free(path)

    @T.table_call
    def outer():
        for _ in range(2):  # a second descent of the same call
            with T.rebuild(path) as others:
                assert not others
        nested()
        assert not _free(path)
        if fail:
            raise ValueError

    if fail:
        with pytest.raises(ValueError):
            outer()
    else:
        outer()
    assert _free(path)


def test_a_child_does_not_take_its_ancestor_for_another_process(tmp_path):
    """A Make recipe's script that asks for a table its caller is serving."""
    path = tmp_path / "var/facts.build.lock"
    code = ("import sys; from pathlib import Path; from lsms_library import _build_turns as T\n"
            "with T.rebuild(Path(sys.argv[1])) as others: print(others)")

    @T.table_call
    def outer():
        with T.rebuild(path):
            pass
        env = dict(os.environ)
        seen = [subprocess.check_output([sys.executable, "-c", code, str(path)], env=env, text=True)]
        C._stamp_child_env(env)
        return seen + [subprocess.check_output([sys.executable, "-c", code, str(path)],
                                               env=env, text=True)]
    assert outer() == ["True\n", "False\n"]


def test_a_forked_worker_shares_the_lock_and_does_not_keep_it(tmp_path):
    path = tmp_path / "var/facts.build.lock"

    def worker():
        with T.rebuild(path) as others:
            os._exit(1 if others else 0)

    @T.table_call
    def outer():
        with T.rebuild(path):
            pass
        process = multiprocessing.get_context("fork").Process(target=worker)
        process.start()
        process.join()
        assert process.exitcode == 0 and not _free(path)
    outer()
    assert _free(path)


def test_a_warm_read_and_a_read_only_root_make_no_lock_file(survey):
    assert survey.facts() == {A: 1.0, B: 1.0}
    survey.lock.unlink()
    assert survey.facts() == {A: 1.0, B: 1.0}
    assert not survey.lock.exists()
    var = survey.lock.parent
    var.chmod(0o555)
    try:
        assert survey.facts() == {A: 1.0, B: 1.0}  # warm
        with T.rebuild(survey.lock) as others:
            assert others is False
        assert not survey.lock.exists()
    finally:
        var.chmod(0o755)


def test_cache_clear_leaves_the_lock_file_and_works_during_a_build(survey):
    from typer.testing import CliRunner
    from lsms_library.cli import app
    survey.facts()
    holder = _holder(survey.lock)
    try:
        done = CliRunner().invoke(app, ["cache", "clear", "--country", NAME])
        assert done.exit_code == 0, done.output
        assert not survey.wave_file.exists() and not survey.country_file.exists()
        assert survey.lock.exists() and not _free(survey.lock)
    finally:
        holder.kill()
        holder.wait()
    assert survey.facts() == {A: 1.0, B: 1.0}

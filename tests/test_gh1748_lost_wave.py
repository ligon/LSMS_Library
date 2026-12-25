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
import multiprocessing
import pickle
import os
from pathlib import Path
import subprocess
from concurrent.futures import ThreadPoolExecutor
import sys

import pytest
import yaml

from lsms_library import _build_turns as T, country as C, local_tools as L
from lsms_library.paths import countries_root, data_root

fcntl = pytest.importorskip("fcntl", reason="requires POSIX file locks")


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
def test_a_file_removed_externally_does_not_make_the_country_file_a_wave(survey, earlier):
    """The old country snapshot can be narrower or contain an outdated B.
    The script fallback must produce its own B after Make loses its output.
    """
    survey.facts(None if earlier else [A])
    survey.script.write_text(SCRIPT.format(wave=B, value=2.0))
    done = survey.after_make(survey.wave_file.unlink)
    assert survey.facts() == {A: 1.0, B: 2.0}
    assert done and _free(survey.lock)
    assert survey.facts([B]) == {B: 2.0}


@pytest.mark.parametrize("backend", ["dvc", "make"])
@pytest.mark.parametrize("warm", [False, True])
def test_an_unproductive_script_refuses_a_short_result_and_retries(survey, monkeypatch, backend, warm):
    if warm:
        assert survey.facts([A]) == {A: 1.0}
    monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
    good = survey.script.read_text()
    survey.script.write_text("# exits 0 and writes nothing\n")
    c = survey.country()
    for waves in (None, [B]):
        with pytest.raises(C.LostWaveError, match=B) as exc:
            c.facts(waves=waves)
        copy = pickle.loads(pickle.dumps(exc.value))
        assert str(copy) == str(exc.value)
        assert (copy.country, copy.table, copy.waves) == (NAME, "facts", (B,))
        assert not isinstance(copy, (OSError, KeyError, ValueError, RuntimeError))
        assert _free(survey.lock)
        if survey.country_file.exists():
            assert B not in L.read_parquet_cache_waves(survey.country_file)
    assert c.facts(waves=[A]).x.to_list() == [1.0]  # no lingering failure
    survey.script.write_text(good)
    assert set(c.facts().index.get_level_values("t")) == {A, B}


def test_exhausted_wave_error_keeps_the_materialization_diagnostic(survey):
    for wave in (A, B):
        script = survey.script.parents[2] / wave / "_" / "facts.py"
        script.write_text("# exits successfully without writing a file\n")
    with pytest.raises(C.LostWaveError) as exc:
        survey.facts()
    assert exc.value.waves == (A, B)
    assert f"Could not materialize {NAME}/facts" in str(exc.value)
    assert str(survey.country_file) in str(exc.value)
    assert not survey.country_file.exists()
    assert _free(survey.lock)


@pytest.mark.parametrize("backend", ["dvc", "make"])
def test_existing_country_rows_cannot_answer_for_a_changed_script(survey, monkeypatch, backend):
    assert survey.facts() == {A: 1.0, B: 1.0}
    monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
    survey.script.write_text("# exits 0 without an updated B\n")
    with pytest.raises(C.LostWaveError, match=B):
        survey.facts([B])


@pytest.mark.parametrize("backend", ["dvc", "make", "no-cache"])
def test_peer_publication_during_a_no_output_script_is_not_its_result(
        survey, monkeypatch, backend):
    (survey.script.parents[2] / "_/Makefile").rename(survey.script.parents[2] / "_/disabled")
    survey.script.write_text("# exits 0 without publishing B\n")
    if backend == "no-cache":
        monkeypatch.setenv("LSMS_NO_CACHE", "1")
    else:
        monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
    original, hits = subprocess.run, []

    def publish_a(argv, *args, **kwargs):
        completed = original(argv, *args, **kwargs)
        if len(argv) > 1 and argv[1] == str(survey.script) and not hits:
            hits.append(True)
            with monkeypatch.context() as peer:
                peer.setenv("LSMS_BUILD_BACKEND", "dvc")
                peer.delenv("LSMS_NO_CACHE", raising=False)
                assert contextvars.Context().run(survey.facts, [A]) == {A: 1.0}
                assert L.read_parquet_cache_waves(survey.country_file) == [A]
        return completed

    monkeypatch.setattr(C.subprocess, "run", publish_a)
    with pytest.raises(C.LostWaveError, match=B):
        survey.facts()
    assert hits and L.read_parquet_cache_waves(survey.country_file) == [A]


def test_a_failed_make_output_cannot_satisfy_an_unrelated_noop(survey):
    (survey.script.parents[2] / "_/Makefile").rename(survey.script.parents[2] / "_/disabled")
    survey.script.with_name("failed.py").write_text(SCRIPT.format(wave=B, value=717.0))
    survey.script.with_name("Makefile").write_text(
        f"{survey.wave_file}:\n\t{sys.executable} ./failed.py\n\t@false\n"
        f"{survey.country_file}:\n\t@true\n")
    with pytest.warns(UserWarning, match="Makefile execution failed"):
        assert survey.facts() == {A: 1.0, B: 1.0}
    assert survey.facts([B]) == {B: 1.0}


@pytest.mark.parametrize("backend", ["dvc", "make"])
def test_private_empty_direct_output_is_an_answer(survey, monkeypatch, backend):
    monkeypatch.setenv("LSMS_BUILD_BACKEND", backend)
    (survey.script.parents[2] / "_/Makefile").rename(survey.script.parents[2] / "_/disabled")
    survey.script.write_text(SCRIPT.format(wave=B, value=1.0).replace(
        "index=index)", "index=index).iloc[:0]"))
    frame = survey.country().facts(waves=[B])
    assert len(frame) == 0 and "x" in frame and not survey.country_file.exists()
    assert survey.facts() == {A: 1.0}
    assert survey.facts([B]) == {}


def test_a_lost_unrequested_wave_is_not_part_of_the_question(survey):
    # Seed a country covering B. A subsequent expansion to A may try B too.
    assert survey.facts([B]) == {B: 1.0}
    survey.script.write_text("# no B on a later build\n")
    assert survey.facts([A]) == {A: 1.0}


def test_a_script_that_cannot_read_its_source_fails_as_before(survey):
    survey.script.write_text("raise FileNotFoundError('missing source')\n")
    with pytest.raises(subprocess.CalledProcessError):
        survey.facts()


def test_conversion_does_not_impute_a_date_after_a_lost_wave(monkeypatch):
    import lsms_library as ll
    from lsms_library.conversion import _interview_dates
    error = C.LostWaveError("missing", NAME, "interview_date", (B,))

    class NoDate:
        data_scheme = ["interview_date"]
        waves = [A, B]

        def interview_date(self, **kwargs):
            raise error

    monkeypatch.setattr(ll, "Country", lambda *a, **kw: NoDate())
    _interview_dates.cache_clear()
    try:
        with pytest.raises(C.LostWaveError) as exc:
            _interview_dates(NAME, (B,))
        assert exc.value is error
    finally:
        _interview_dates.cache_clear()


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


def test_reject_a_stale_file_without_unlinking_a_concurrent_publication(survey):
    survey.facts()
    survey.script.write_text(SCRIPT.format(wave=B, value=2.0))
    holder = _holder(survey.lock)
    try:
        # A stale name may refer to a different inode by the time we unlink.
        survey.evict_elsewhere()
        assert survey.wave_file.is_file()
        assert not survey.country()._wave_file_is_current(survey.wave_file, "facts")
        assert survey.facts() == {A: 1.0, B: 2.0}
        assert survey.country()._wave_file_is_current(survey.wave_file, "facts")
        survey.evict_elsewhere()
        assert survey.wave_file.is_file()
    finally:
        holder.kill()
        holder.wait()
    survey.evict_elsewhere()
    assert not survey.wave_file.exists()


@pytest.mark.parametrize("direct", [False, True])
def test_an_exclusive_eviction_never_allows_an_unlocked_launch(survey, monkeypatch, direct):
    # File locking works here. A slow exclusive holder is different from a
    # filesystem that does not support locking.
    survey.lock.parent.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(T, "_WAIT", 0)
    with survey.lock.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        with pytest.raises(TimeoutError, match="evict"):
            if direct:
                survey.country()[B].grab_data("facts")
            else:
                survey.facts([B])
        assert not survey.wave_file.exists()
    assert survey.facts([B]) == {B: 1.0}


def test_recovery_cannot_delete_a_file_during_its_replacement(survey, monkeypatch):
    monkeypatch.setattr(T, "_WAIT", 0)
    survey.wave_file.parent.mkdir(parents=True, exist_ok=True)
    survey.wave_file.write_bytes(b"old unreadable output")

    def read():
        return survey.country()[B].grab_data("facts")

    with C._launch_wave_stamp(survey.country()[B], "facts"):
        with pytest.raises(TimeoutError, match="repair"):
            contextvars.Context().run(read)
        assert survey.wave_file.read_bytes() == b"old unreadable output"
    with pytest.warns(UserWarning, match="Unreadable managed cache"):
        assert read().x.tolist() == [1.0]


def test_repair_rechecks_and_unlinks_before_any_concurrent_launch(survey, monkeypatch):
    monkeypatch.setattr(T, "_WAIT", 0)
    survey.wave_file.parent.mkdir(parents=True, exist_ok=True)
    survey.wave_file.write_bytes(b"old unreadable output")
    unlink = Path.unlink
    reached = []

    def before_unlink(path, *args, **kwargs):
        if path == survey.wave_file and not reached:
            reached.append(True)
            with pytest.raises(TimeoutError, match="repair"):
                contextvars.Context().run(survey.facts, [B])
        return unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", before_unlink)
    with pytest.warns(UserWarning, match="Unreadable managed cache"):
        assert survey.country()[B].grab_data("facts").x.tolist() == [1.0]
    assert reached and survey.facts([B]) == {B: 1.0}


def test_private_producer_cannot_remove_an_ordinary_readers_output(survey):
    @T.table_call
    def private_call():
        country = survey.country()
        scope = C._OwnedWaveScope(country, "facts", "key", "make", {B: "digest"}, {})
        token = C._OWNED_WAVE_SCOPE.set(scope)
        try:
            country._evict_hashless_wave_caches("facts")
            # The private producer must still build, even though this public
            # file is current. It cannot claim credit for the reader's file.
            assert country[B]._fresh_script_parquet("facts", [survey.wave_file])[:2] == (None, None)
        finally:
            C._OWNED_WAVE_SCOPE.reset(token)

    called = survey.after_make(lambda: contextvars.Context().run(private_call))
    frame = survey.country()[B].grab_data("facts")
    assert called and frame.x.tolist() == [1.0]


def test_a_publication_after_eviction_cannot_replace_a_private_build(survey):
    @T.table_call
    def private_call():
        country = survey.country()
        scope = C._OwnedWaveScope(country, "facts", "key", "make", {B: "digest"}, {})
        token = C._OWNED_WAVE_SCOPE.set(scope)
        try:
            country._evict_hashless_wave_caches("facts")
            assert not survey.wave_file.exists()
            contextvars.Context().run(lambda: survey.country()[B].grab_data("facts"))
            assert survey.wave_file.is_file()
            assert country[B]._fresh_script_parquet("facts", [survey.wave_file]) == (None, None, True)
        finally:
            C._OWNED_WAVE_SCOPE.reset(token)

    private_call()


def test_deferred_eviction_is_local_to_the_rebuild(survey, monkeypatch):
    survey.facts()
    country = survey.country()
    holder = _holder(survey.lock)
    monkeypatch.setattr(C.Country, "_country_cache_dependencies", {"facts": ["other"]})
    try:
        @T.table_call
        def rebuild():
            country._evict_hashless_wave_caches("facts")
            assert survey.wave_file.is_file()
            path, frame, force = country[B]._fresh_script_parquet("facts", [survey.wave_file])
            assert path is None and frame is None and force

        rebuild()
        path, frame, _ = country[B]._fresh_script_parquet("facts", [survey.wave_file])
        assert path == survey.wave_file and frame.x.tolist() == [1.0]
    finally:
        holder.kill()
        holder.wait()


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


def test_a_probe_before_rebuild_releases_only_its_own_lock(tmp_path):
    path = tmp_path / "facts.build.lock"

    @T.table_call
    def check():
        with T.launch(path):
            with T.launch(path):
                assert not _free(path)
            assert not _free(path)
        assert _free(path)
        with T.rebuild(path) as peer:
            assert not peer and T.deferred(path) is None
        with T.launch(path):
            assert not _free(path)
        assert not _free(path)

    check()
    assert _free(path)


def test_an_unsupported_first_launch_does_not_discard_a_later_lease(tmp_path, monkeypatch):
    path = tmp_path / "facts.build.lock"

    @T.table_call
    def check():
        with monkeypatch.context() as once:
            once.setattr(T, "_wait", lambda *a, **kw: False)
            with T.launch(path):
                once.undo()
                with T.rebuild(path):
                    pass
        assert not _free(path)

    check()
    assert _free(path)


def test_a_copied_context_starts_a_new_call_after_its_owner_returns(tmp_path):
    path = tmp_path / "facts.build.lock"
    other = tmp_path / "other.build.lock"

    @T.table_call
    def capture():
        with T.rebuild(path):
            pass
        assert not _free(path)
        return contextvars.copy_context()

    @T.table_call
    def later():
        with T.rebuild(path), T.launch(other):
            assert not _free(path) and not _free(other)

    context = capture()
    assert _free(path)
    for _ in range(2):
        with (tmp_path / "unrelated").open("w") as unrelated:
            context.run(later)
            assert _free(path) and _free(other) and _free(unrelated.name)


def test_a_concurrent_thread_with_a_copied_context_is_a_peer(tmp_path):
    path = tmp_path / "facts.build.lock"

    @T.table_call
    def peer():
        with T.rebuild(path) as other:
            assert other

    @T.table_call
    def outer():
        with T.rebuild(path):
            pass
        with ThreadPoolExecutor(max_workers=1) as workers:
            workers.submit(contextvars.copy_context().run, peer).result(timeout=10)
        assert not _free(path)
        assert T.deferred(path) is None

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


def test_a_physical_integer_year_matches_a_logical_string_wave(survey):
    code = SCRIPT.format(wave=B, value=3.0)
    survey.script.write_text(code.replace(f'"{B}"', B))
    direct = survey.country()[B].grab_data("facts")
    assert direct.index.get_level_values("t").tolist() == [B]
    assert direct.x.tolist() == [3.0]
    assert survey.facts() == {A: 1.0, B: 3.0}
    assert survey.facts([B]) == {B: 3.0}


@pytest.mark.parametrize("no_cache", [False, True])
def test_a_peer_cannot_turn_an_unchanged_stale_wave_into_new_output(
        survey, monkeypatch, no_cache):
    # Without a Makefile the fallback runs the script directly. A shared
    # rebuild lock leaves the old file in place, even when its stamp fails.
    (survey.script.parents[2] / "_/Makefile").unlink()
    assert survey.facts() == {A: 1., B: 1.}
    previous = L.read_parquet_cache_hash(survey.country_file)
    assert previous
    survey.script.write_text("# no output for this wave\n")
    assert not survey.country()._wave_file_is_current(survey.wave_file, "facts")
    if no_cache:
        monkeypatch.setenv("LSMS_NO_CACHE", "1")
    holder = _holder(survey.lock)
    try:
        with pytest.raises(C.LostWaveError) as lost:
            survey.facts()
        assert lost.value.waves == (B,)
        assert survey.wave_file.exists()
        # The successful wave may earn its own entry under the new key.
        if (survey.country_file.exists()
                and L.read_parquet_cache_hash(survey.country_file) != previous):
            assert L.read_parquet_cache_waves(survey.country_file) == [A]
            assert set(L.get_dataframe(survey.country_file).index.unique("t")) == {A}
        survey.script.write_text(SCRIPT.format(wave=B, value=99.))
        assert survey.facts() == {A: 1., B: 99.}
    finally:
        holder.kill()
        holder.wait()
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    assert survey.facts() == {A: 1., B: 99.}


@pytest.mark.parametrize("producer", ["make", "script"])
@pytest.mark.parametrize("peer", ["short", "foreign", "unverifiable", "current"])
def test_last_country_fallback_checks_the_result_it_would_publish(
        survey, monkeypatch, producer, peer):
    """An unrelated publication can land *during* the last no-op fallback."""
    import pandas as pd

    country_dir = survey.script.parents[2] / "_"
    country_script = country_dir / "facts.py"
    survey.script.write_text("# no output from B\n")
    if producer == "script":
        (country_dir / "Makefile").rename(country_dir / "disabled")
        country_script.write_text("# no output from the country script\n")
    own_key = survey.country()._table_cache_hash("facts", [A, B])
    assert own_key
    original, calls = subprocess.run, []

    def run(argv, *args, **kwargs):
        if len(argv) < 2:
            return original(argv, *args, **kwargs)
        if argv[1] == str(survey.script):
            calls.append("wave")
        elif calls == ["wave"] and (
                (argv[0] == "make" and argv[-1] == str(survey.country_file))
                or argv[1] == str(country_script)):
            # Make sees a file and exits without running a rule. The
            # script variant also exits successfully without writing.
            calls.append("country")
            assert not survey.country_file.exists()
            visit = A if peer == "short" else B
            frame = pd.DataFrame({"t": [visit], "i": ["peer"], "x": [88.0]})
            survey.country_file.parent.mkdir(exist_ok=True, parents=True)
            key = {"foreign": "different-inputs", "unverifiable": None}.get(peer, own_key)
            L.to_parquet(frame.set_index(["t", "i"]), survey.country_file,
                         absolute_path=True, cache_hash=key,
                         cache_waves=[A, B] if peer == "current" else [visit])
        return original(argv, *args, **kwargs)

    monkeypatch.setattr(C.subprocess, "run", run)
    if peer == "current":
        assert survey.facts([B]) == {B: 88.0}
        # The peer also covered an empty A. Keep that publication intact.
        assert L.read_parquet_cache_waves(survey.country_file) == [A, B]
        assert survey.facts([B]) == {B: 88.0}
    else:
        with pytest.raises(C.LostWaveError) as failure:
            survey.facts([B])
        assert failure.value.waves == (B,)
        if L.read_parquet_cache_hash(survey.country_file) == own_key:
            assert B not in L.read_parquet_cache_waves(survey.country_file)
    assert calls == ["wave", "country"]


@pytest.mark.parametrize("publication", ["wave", "country"])
@pytest.mark.parametrize("fault", ["footer", "payload"])
def test_unreadable_output_is_not_a_legacy_publication(survey, monkeypatch, publication, fault):
    """A failed metadata read is distinct from a file with no markers."""
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    survey.script.write_text("# a successful script with no output\n")
    original_run, read_schema = subprocess.run, pq.read_schema
    target = survey.country_file
    published = failed = False

    def run(argv, *args, **kwargs):
        nonlocal published
        if len(argv) >= 2 and not published:
            wave = argv[1] == str(survey.script)
            country = argv[0] == "make" and argv[-1] == str(target)
            if (wave and publication == "wave") or (country and publication == "country"):
                target.parent.mkdir(exist_ok=True, parents=True)
                if fault == "payload":
                    target.write_bytes(b"broken producer output")
                else:
                    frame = pd.DataFrame({"t": [B], "i": ["peer"], "x": [88.0]})
                    L.to_parquet(frame.set_index(["t", "i"]), target,
                                 absolute_path=True, cache_hash="different-inputs", cache_waves=[B])
                published = True
        return original_run(argv, *args, **kwargs)

    def transient(stream, *args, **kwargs):
        nonlocal failed
        if published and not failed and getattr(stream, "name", None) == str(target):
            failed = True
            raise OSError("temporary failure reading a concurrent publication")
        return read_schema(stream, *args, **kwargs)

    monkeypatch.setattr(C.subprocess, "run", run)
    if fault == "payload":
        with pytest.raises(pa.ArrowInvalid):
            survey.facts([B])
        assert published
        return

    monkeypatch.setattr(pq, "read_schema", transient)
    with pytest.raises(C.LostWaveError) as failure:
        survey.facts([B])
    assert failure.value.waves == (B,)
    assert failed
    assert L.read_parquet_cache_hash(target) in (None, "different-inputs")

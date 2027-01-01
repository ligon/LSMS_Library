"""Pytest plugin: run one whole-file shard of the suite and account for it.

Used only by ``.github/workflows/pr-data-validation.yml``::

    pytest -p scripts.pr_data_shards --data-shard 2/4 --data-shard-receipt=PATH \
        -n 2 --dist=loadfile ...

Every shard collects the WHOLE suite, exactly as the unsplit run did, and then
deselects the files another shard owns.  So a new test file cannot be missed
through a stale list: pytest finds it, :func:`plan` gives it to exactly one
shard, and the receipt states both what this shard ran and what the whole
collection held.  The gate job adds the four receipts up.

A file that skips itself at collection (a module-level ``importorskip``) has no
tests to give to a shard, so it is in no shard's list and not in the totals.
Every shard skips it, and the receipt names it under ``collection_skips``.

Some files check a table only if another file has already built it, and skip
otherwise.  In a shard that other file may be elsewhere, so ``builds`` in the
configuration names the tables such a file reads, and this plugin builds them
just before the file starts, through the ordinary API, once per shard.  A build
that fails, takes over ``BUILD_LIMIT`` seconds or leaves no rows fails the shard.

A skip that nobody declared fails the shard.  This is about skips decided while
the test runs (``pytest.skip`` or ``importorskip`` in a test or fixture).  A
``skip`` or ``skipif`` mark is settled before any test runs, the same in every
shard, so it is only counted.  If your PR fails here:

* the file reads a table or source file that is not there: add it to ``builds``
  (and to ``build_seconds``), as ``Country/table`` or a path below ``countries/``;
* the skip is intended: add the line the failure prints to ``skips``, with a
  reason.  ``most`` is the most tests the file may skip; ``run`` is the fewest it
  must run, for a file whose skips grow with every new table or country.

``private_ci_check.py`` enforces this from counts, never from the skip message.
To refresh a number, copy it from the public log of a passing shard ("shard file
X skipped N of T tests"); a limit above the real count can hide a skip.  Keep one
line per file, sorted: ``python scripts/pr_data_shards.py --format``.

The receipt also counts the tests marked ``nightly`` in the whole collection
(``nightly_marked``) and those of them this route left out
(``nightly_deselected``: the rule is ``runs_nightly`` in the root conftest.py).
What was left out is in none of the other counts.  ``nightly`` in the
configuration file says how many may be marked (``most``); the wrapper refuses
a shard of a collection with more, on every route, so a new mark edits that line.

The receipt holds checked-in test file names and counts.  It never holds a
test's parameters, output or outcome: parameter ids can carry survey values
(ledger 1294).  ``scripts/private_ci_check.py`` validates it before any of it
becomes public.

Weights are seconds per file from a recorded run, in
``.github/pr_data_shards.json``.  They only balance the shards; a stale or
missing weight costs time, never coverage.  Refresh them from JUnit files::

    python scripts/pr_data_shards.py --weights results1.xml [results2.xml ...]
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

import pytest

CONFIG = Path(__file__).resolve().parents[1] / ".github" / "pr_data_shards.json"
BUILD_LIMIT = 1800      # seconds; the slowest took 577 on a busy node, 9 times slower than a runner
_SHARD = re.compile(r"([1-9][0-9]?)/([1-9][0-9]?)")


def load_config(path: Path = CONFIG) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def plan(files, shards: int, config: dict) -> dict[str, int]:
    """``{file: shard}`` for every file: heaviest first, to the lightest shard.

    Deterministic in the SET of files: no clock, hash seed or input order
    enters.  Files listed together in a ``together`` group move as one unit.
    A file with no recorded weight gets ``default_seconds``.  A unit also costs
    the tables it has built for it, each counted once.
    """
    weights, default = config["seconds"], config["default_seconds"]
    files = sorted(set(files))
    leader = {}
    for group in config["together"]:
        present = sorted(set(group) & set(files))
        for name in present:
            leader[name] = present[0]
    units: dict[str, list[str]] = {}
    for name in files:
        units.setdefault(leader.get(name, name), []).append(name)
    cost = {unit: sum(weights.get(name, default) for name in names)
            + sum(config["build_seconds"][need] for need in
                  {need for name in names for need in config["builds"].get(name, ())})
            for unit, names in units.items()}
    load = [0.0] * shards
    owner = {}
    for unit in sorted(units, key=lambda u: (-cost[u], u)):
        shard = min(range(shards), key=lambda k: (load[k], k))
        load[shard] += cost[unit]
        for name in units[unit]:
            owner[name] = shard + 1
    return owner


def _present(need: str) -> bool:
    """Whether the table has rows, or the source file its blob, in this data root."""
    from lsms_library.paths import countries_root, data_root
    if need.count("/") > 1:
        from lsms_library.local_tools import _dvc_cache_path
        blob = _dvc_cache_path(str(countries_root() / need))
        return blob is not None and blob.stat().st_size > 0
    from pyarrow import parquet
    country, table = need.split("/")
    try:
        return parquet.read_metadata(data_root() / country / "var" / f"{table}.parquet").num_rows > 0
    except FileNotFoundError:
        return False


def build(need: str) -> None:
    """Build ``Country/table``, or fetch the source file a longer path names.

    The lock makes the second worker of this data root wait, then find it done.
    Fails unless the table or file is there afterwards.
    """
    import fcntl
    import lsms_library as ll
    from lsms_library.paths import countries_root, data_root
    marks = data_root() / ".pr-data-shards"
    marks.mkdir(parents=True, exist_ok=True)
    with open(marks / need.replace("/", "-"), "a+") as mark:
        fcntl.flock(mark, fcntl.LOCK_EX)
        mark.seek(0)
        if mark.read() and _present(need):
            return
        if need.count("/") == 1:
            country, table = need.split("/")
            getattr(ll.Country(country), table)()
        else:
            from lsms_library.local_tools import get_dataframe
            get_dataframe(str(countries_root() / need))
        if not _present(need):
            raise RuntimeError(f"{need} was built but is absent or empty")
        mark.write("done")


def names_digest(files) -> str:
    return hashlib.sha256("\n".join(sorted(files)).encode()).hexdigest()


def _file(nodeid: str) -> str:
    return nodeid.split("::", 1)[0]     # the scope --dist=loadfile groups by


def _skipped_by_mark(item) -> bool:
    """A mark settled at import.  A string condition is evaluated during the run."""
    if item.get_closest_marker("skip"):
        return True
    conditions = [c for mark in item.iter_markers("skipif")
                  for c in (mark.args or (mark.kwargs.get("condition"),))]
    return any(not isinstance(c, str) and bool(c) for c in conditions)


def _parse(value: str) -> tuple[int, int]:
    match = _SHARD.fullmatch(value)
    if match is None or int(match[1]) > int(match[2]):
        raise pytest.UsageError("--data-shard expects K/N with 1 <= K <= N")
    return int(match[1]), int(match[2])


def pytest_addoption(parser):
    group = parser.getgroup("data-shard")
    group.addoption("--data-shard", metavar="K/N",
                    help="run only the test files of shard K of N")
    group.addoption("--data-shard-receipt", metavar="PATH",
                    help="write what this shard ran, and the full collection's size")


def pytest_configure(config):
    if config.getoption("--data-shard"):
        _parse(config.getoption("--data-shard"))
        config.pluginmanager.register(_Shard(config), "data-shard-run")


class _Shard:
    def __init__(self, config):
        self.config = config
        self.shard, self.shards = _parse(config.getoption("--data-shard"))
        self.collected = []         # one record per worker; they must agree
        self.finished, self.skipped, self.marked = set(), set(), set()
        self.config_file = load_config()
        self.prepared, self.failed_builds = set(), set()
        self.collection_skips = set()

    def pytest_collectreport(self, report):
        if report.skipped:          # a whole module, before it had any test
            self.collection_skips.add(report.nodeid)

    @pytest.hookimpl(tryfirst=True)
    def pytest_collection_modifyitems(self, config, items):
        files = {_file(item.nodeid) for item in items}
        owner = plan(files, self.shards, self.config_file)
        total = len(items)
        # The tests marked `nightly`.  The rule in the root conftest.py (a wrapper
        # that acts before this hook) has left them out of `items`, or kept them:
        # `nightly_deselected` is what it left out, `nightly_marked` all of them,
        # run here or not.  Both are of the whole collection, the same in every shard.
        left_out = len(config.__dict__.get("_nightly_deselected", ()))
        marked = left_out + sum(1 for item in items if item.get_closest_marker("nightly"))
        mine = [item for item in items if owner[_file(item.nodeid)] == self.shard]
        others = [item for item in items if owner[_file(item.nodeid)] != self.shard]
        items[:] = mine
        if others:
            config.hook.pytest_deselected(items=others)
        self.collected.append({
            "files": sorted({_file(item.nodeid) for item in mine}), "tests": len(mine),
            "all_files": len(files), "all_tests": total, "all_names": names_digest(files),
            "collection_skips": sorted(self.collection_skips),
            "nightly_marked": marked, "nightly_deselected": left_out})

    # tryfirst: xdist sends ``workeroutput`` from its own sessionfinish wrapper.
    @pytest.hookimpl(tryfirst=True)
    def pytest_sessionfinish(self, session):
        if hasattr(self.config, "workeroutput"):
            self.config.workeroutput["data_shard"] = self.collected

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node, error):
        self.collected += getattr(node, "workeroutput", {}).get("data_shard", [])

    @pytest.hookimpl(wrapper=True, tryfirst=True)       # outside the test's own time limit
    def pytest_runtest_protocol(self, item):
        name = _file(item.nodeid)
        if name not in self.prepared:
            self.prepared.add(name)
            for need in self.config_file["builds"].get(name, ()):
                # Its own process, so the worker's state stays as it was.  A failed
                # build must be recorded: the skip it causes can fit in ``skips``.
                try:
                    subprocess.run([sys.executable, "-m", "scripts.pr_data_shards", "--build", need],
                                   cwd=CONFIG.parents[1], stdin=subprocess.DEVNULL, check=True,
                                   timeout=BUILD_LIMIT)
                except (OSError, subprocess.SubprocessError):
                    self.failed_builds.add(need)
        return (yield)

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item):
        report = yield
        if report.skipped and _skipped_by_mark(item):
            report.skipped_by_mark = True       # xdist carries it to the controller
        report.failed_builds = sorted(self.failed_builds)
        return report

    def pytest_runtest_logreport(self, report):
        self.failed_builds.update(getattr(report, "failed_builds", ()))
        if report.skipped and not hasattr(report, "wasxfail"):
            marked = getattr(report, "skipped_by_mark", False)
            (self.marked if marked else self.skipped).add(report.nodeid)
        if report.when == "teardown":       # setup, call and teardown all reported
            self.finished.add(report.nodeid)

    def pytest_unconfigure(self, config):
        path = config.getoption("--data-shard-receipt")
        if not path or hasattr(config, "workeroutput"):
            return
        # No receipt unless every worker that finished saw the same collection.
        if not self.collected or any(c != self.collected[0] for c in self.collected):
            return
        ran = Counter(map(_file, self.finished))
        skips = {name: [count, ran[name]] for name, count in Counter(map(_file, self.skipped)).items()}
        Path(path).write_text(json.dumps({
            "shard": self.shard, "shards": self.shards, **self.collected[0],
            "executed": len(self.finished), "skips": skips,
            "failed_builds": sorted(self.failed_builds), "marked_skips": len(self.marked)}), encoding="utf-8")

    @pytest.hookimpl(optionalhook=True)
    def pytest_xdist_make_scheduler(self, config, log):
        if config.getvalue("dist") == "loadfile":
            return _scheduler(config, log)


def _scheduler(config, log):
    from xdist.scheduler import LoadFileScheduling

    class CrashSafeLoadFile(LoadFileScheduling):
        """``loadfile`` that does not stall after a worker dies.

        A test at pytest-timeout's limit kills its worker (``os._exit``).
        xdist 3.8.0 then queues EVERY file that worker ever held, finished
        ones included.  A finished file is an empty assignment: the worker it
        goes to reports nothing back, so nothing asks for its next file.  Near
        the end of the queue each worker holds its last test waiting for more
        work, and the session never ends.  It also queues the killing test
        again, so a test that always times out kills up to four workers per
        ``-n`` slot, ten minutes each.

        Here only unfinished files go back, without the killing test.  xdist
        has already reported that test as a failure, so the run still fails.

        xdist also hands files to a replacement worker that is still collecting.
        That is a ``KeyError`` which ends the session, with every unstarted test
        lost, as soon as two workers die close together.  Such a worker now waits
        until its collection arrives.
        """

        def _reschedule(self, node):
            if self.workqueue and node not in self.registered_collections:
                return
            super()._reschedule(node)
            # One pending test is held, not run, until more work or a shutdown
            # arrives, so never leave a worker with one while files wait.
            while (self.workqueue and not node.shutting_down
                   and self._pending_of(self.assigned_work[node]) < 2):
                self._assign_work_unit(node)

        def remove_node(self, node):
            workload = self.assigned_work.pop(node)
            crashed = None
            for scope, unit in workload.items():
                pending = [nodeid for nodeid, done in unit.items() if not done]
                if pending and crashed is None:
                    crashed = pending.pop(0)
                    unit[crashed] = True
                if pending:
                    self.workqueue[scope] = unit
            if self.workqueue:
                for other in self.assigned_work:
                    self._reschedule(other)
            return crashed

    return CrashSafeLoadFile(config, log)


def _weights(paths) -> dict[str, int]:
    """Seconds per test file, the mean over the JUnit files given."""
    import xml.etree.ElementTree as ET
    total: dict[str, float] = {}
    for path in paths:
        for case in ET.parse(path).iter("testcase"):
            parts = case.get("classname", "").split(".")
            stem = next((i for i, part in enumerate(parts) if part.startswith("test_")), None)
            if stem is not None:
                name = "/".join(parts[:stem + 1]) + ".py"
                total[name] = total.get(name, 0.0) + float(case.get("time", 0)) / len(paths)
    return total


def format_config(config: dict) -> str:
    """JSON with one line per entry, sorted, so that merges rarely conflict."""
    parts = []
    for key, value in config.items():
        if isinstance(value, (dict, list)) and value:
            opening, closing = "{}" if isinstance(value, dict) else "[]"
            entries = ([f"{json.dumps(k)}: {json.dumps(v)}" for k, v in sorted(value.items())]
                       if isinstance(value, dict) else [json.dumps(v) for v in value])
            text = opening + "\n  " + ",\n  ".join(entries) + "\n " + closing
        else:
            text = json.dumps(value)
        parts.append(f" {json.dumps(key)}: {text}")
    return "{\n" + ",\n".join(parts) + "\n}\n"


def main(argv) -> int:
    if argv == ["--format"]:
        CONFIG.write_text(format_config(load_config()), encoding="utf-8")
        return 0
    if len(argv) == 2 and argv[0] == "--build":
        build(argv[1])
        return 0
    if len(argv) < 2 or argv[0] != "--weights":
        print(__doc__)
        return 2
    config = load_config()
    total = _weights(argv[1:])
    floor = config["listed_from_seconds"]
    light = [value for value in total.values() if value < floor]
    config["seconds"] = {name: round(total[name]) for name in sorted(total) if total[name] >= floor}
    config["default_seconds"] = round(sum(light) / max(len(light), 1), 1)
    CONFIG.write_text(format_config(config), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

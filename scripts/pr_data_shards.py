"""Pytest plugin: run one whole-file shard of the suite and account for it.

Used only by ``.github/workflows/pr-data-validation.yml``::

    pytest -p scripts.pr_data_shards --data-shard 2/4 --data-shard-receipt=PATH \
        -n 2 --dist=loadfile ...

Every shard collects the WHOLE suite, exactly as the unsplit run did, and then
deselects the files another shard owns.  So a new test file cannot be missed
through a stale list: pytest finds it, :func:`plan` gives it to exactly one
shard, and the receipt states both what this shard ran and what the whole
collection held.  The gate job adds the four receipts up.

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

import hashlib
import json
from pathlib import Path
import re
import sys

import pytest

CONFIG = Path(__file__).resolve().parents[1] / ".github" / "pr_data_shards.json"
_SHARD = re.compile(r"([1-9][0-9]?)/([1-9][0-9]?)")


def load_config(path: Path = CONFIG) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def plan(files, shards: int, config: dict) -> dict[str, int]:
    """``{file: shard}`` for every file: heaviest first, to the lightest shard.

    Deterministic in the SET of files: no clock, hash seed or input order
    enters.  Files listed together in a ``together`` group move as one unit.
    A file with no recorded weight gets ``default_seconds``.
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
            for unit, names in units.items()}
    load = [0.0] * shards
    owner = {}
    for unit in sorted(units, key=lambda u: (-cost[u], u)):
        shard = min(range(shards), key=lambda k: (load[k], k))
        load[shard] += cost[unit]
        for name in units[unit]:
            owner[name] = shard + 1
    return owner


def names_digest(files) -> str:
    return hashlib.sha256("\n".join(sorted(files)).encode()).hexdigest()


def _file(nodeid: str) -> str:
    return nodeid.split("::", 1)[0]     # the scope --dist=loadfile groups by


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
        self.finished = set()

    @pytest.hookimpl(tryfirst=True)
    def pytest_collection_modifyitems(self, config, items):
        files = {_file(item.nodeid) for item in items}
        owner = plan(files, self.shards, load_config())
        total = len(items)
        mine = [item for item in items if owner[_file(item.nodeid)] == self.shard]
        others = [item for item in items if owner[_file(item.nodeid)] != self.shard]
        items[:] = mine
        if others:
            config.hook.pytest_deselected(items=others)
        self.collected.append({
            "files": sorted({_file(item.nodeid) for item in mine}), "tests": len(mine),
            "all_files": len(files), "all_tests": total, "all_names": names_digest(files)})

    # tryfirst: xdist sends ``workeroutput`` from its own sessionfinish wrapper.
    @pytest.hookimpl(tryfirst=True)
    def pytest_sessionfinish(self, session):
        if hasattr(self.config, "workeroutput"):
            self.config.workeroutput["data_shard"] = self.collected

    @pytest.hookimpl(optionalhook=True)
    def pytest_testnodedown(self, node, error):
        self.collected += getattr(node, "workeroutput", {}).get("data_shard", [])

    def pytest_runtest_logreport(self, report):
        if report.when == "teardown":       # setup, call and teardown all reported
            self.finished.add(report.nodeid)

    def pytest_unconfigure(self, config):
        path = config.getoption("--data-shard-receipt")
        if not path or hasattr(config, "workeroutput"):
            return
        # No receipt unless every worker that finished saw the same collection.
        if not self.collected or any(c != self.collected[0] for c in self.collected):
            return
        Path(path).write_text(json.dumps({
            "shard": self.shard, "shards": self.shards, **self.collected[0],
            "executed": len(self.finished)}), encoding="utf-8")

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
        """

        def _reschedule(self, node):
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


def main(argv) -> int:
    if len(argv) < 2 or argv[0] != "--weights":
        print(__doc__)
        return 2
    config = load_config()
    total = _weights(argv[1:])
    floor = config["listed_from_seconds"]
    light = [value for value in total.values() if value < floor]
    config["seconds"] = {name: round(total[name]) for name in sorted(total) if total[name] >= floor}
    config["default_seconds"] = round(sum(light) / max(len(light), 1), 1)
    CONFIG.write_text(json.dumps(config, indent=1) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

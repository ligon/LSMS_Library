"""Run a credentialed CI command without publishing its output.

The hosted Windows runner supplies its user-temp/profile ACL. On POSIX we also
set explicit owner-only modes. This is an Actions output boundary, not isolation
from other processes running as the same user (ledger #1294, sections 3-4).

Public output is a fixed stage label and exit status, plus three opt-in
classes: numeric JUnit counts (--junit), checked-in test file/function
locators (--public-test-failures; GH #2145 adds, per failing case, the line
in that checked-in file where it failed and the exception's class name, each
published only when validated against the checked-in source: a line number
within the blob, a builtin exception or a class the revision's Python
sources define; and the ten slowest tests, by the same file/function
locators, in whole seconds), and, for the Windows script build only,
pin results (--public-pins, GH #1716; ledger 1294 addendum). A pin line
repeats an entry of the workflow's own EXPECT variable, which is checked in
and already public, and adds two things about the child's RESULT line for
that table: its row count, and whether its digest equals the expected one.

The actual digest is never published. The digest is a sum of per-row hashes
under pandas' fixed, public hash key, so it is additive: the actual digest
minus the public expected digest is the hash-sum of exactly the rows that
changed, and for a one-row change that is one survey row's hash. Publishing
it would be a survey-derived value, not a count. A re-pin is measured on
Linux in any case, never copied from the Windows log.

Only a decimal row count and a 12-digit hex digest are read from the child,
and only from a line that matches windows_build_check.py's RESULT format in
full, exactly once per pinned table.

--public-shard-receipt (ledger ci-split-validation) publishes one more thing:
which checked-in test files this shard of the PR suite ran, and how many tests
that was out of the whole collection, and which files skipped themselves at
collection and so ran nowhere, and how many tests each file skipped.  File names are published only when the
tested commit holds them; everything else is an integer or a SHA.  It also
goes to the step output ``receipt_K`` for the gate job.  A child that
succeeds without a valid receipt is a failure, and a fixed phrase says why.

The separate --private-uganda-windows-pins mode never accepts caller-owned
child argv or the public EXPECT value. It runs only the reviewed Windows
child for the fixed Uganda pair and handles only row counts and match flags.
No private worker output is retained in a file.
"""
from __future__ import annotations

import argparse
import ast
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import warnings
import xml.etree.ElementTree as ET


_STAGES = ("data-prebuild", "data-tests", "windows-script-build")
_MAX_XML_BYTES = 16 * 1024 * 1024
_MAX_SOURCE_BYTES = 1024 * 1024
_MAX_PUBLIC_LOCATIONS = 32
_PUBLIC_TEST_PATH = re.compile(r"tests/(?:[A-Za-z0-9_]+/)*test_[A-Za-z0-9_-]+\.py")
_PUBLIC_NAME = re.compile(r"test[A-Za-z0-9_]*")
_CLASSNAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*")
# GH #2145: an exception's (possibly module-qualified) class name as pytest
# prints it, read from the private JUnit text only to be validated.
_EXCEPTION_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,127}(?:\.[A-Za-z_][A-Za-z0-9_]{0,127}){0,15}")
_MAX_EXCEPTION_LOOKUPS = 8
_JUNIT_SECONDS = re.compile(r"[0-9]{1,6}(?:\.[0-9]{1,9})?")
_SLOWEST_TESTS = 10
# GH #1716 pins: EXPECT="Country:table=rows:digest,..." and the child's line
# f"RESULT {spec} rows=... cols=... waves=... digest={digest:012x} ({secs:.0f}s)".
_PIN_STAGE = "windows-script-build"
_PIN_SPEC = re.compile(r"[A-Z][A-Za-z_-]{0,63}:[a-z][a-z_]{0,63}")
_PIN_ROWS = re.compile(r"[0-9]{1,9}")
_PIN_DIGEST = re.compile(r"[0-9a-f]{12}")
_PIN_RESULT = re.compile(r"RESULT (?P<spec>\S{1,129}) rows=(?P<rows>[0-9]{1,9}) cols=[0-9]{1,6} "
                         r"waves=[0-9]{1,4} digest=(?P<digest>[0-9a-f]{12}) \([0-9]{1,7}s\)")
_MAX_PINS = 16
# Shard receipt written by scripts/pr_data_shards.py.
_MAX_RECEIPT_BYTES = 256 * 1024
# A diagnostic may give up on a slow runner; a call that decides the shard may not.
_RECEIPT_GIT_SECONDS = 60
_SHARD_CONFIG = ".github/pr_data_shards.json"
_RECEIPT_COUNTS = ("shard", "shards", "tests", "executed", "marked_skips", "all_files", "all_tests",
                   "nightly_marked", "nightly_deselected")
_RUNNER_FILES = ("GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_PATH", "GITHUB_STATE", "GITHUB_STEP_SUMMARY")
_MAX_PIN_LINE = 4096
_MAX_PIN_LOG_BYTES = 256 * 1024 * 1024
# Both complete Uganda comparisons include the panel identifiers (#2425).
# Only the historical --public-pins mode accepts an EXPECT value.
_PRIVATE_WINDOWS_FLAG = "--private-uganda-windows-pins"
_PRIVATE_WINDOWS_REFERENCE = "LSMS_UGANDA_WINDOWS_V3"
_PRIVATE_WINDOWS_ROWS = {"Uganda:shocks": 14557, "Uganda:assets": 116808}
# Superseded public shocks comparator: GH #1917 moved it from 14459:e5ccef565a6d to
# 14547:0be66a3b9f14 (every reported shock, with Experienced), then to
# 14557:7daa8b5f99c6 (one membership rule, Month, Derivation); the
# measurements are in ci.yml.
_OLD_SHOCKS_REFERENCE = "7daa8b5f99c6"
_OLD_ASSETS_REFERENCE = "9202ed542a14"
_PRIVATE_RESULT = re.compile(
    rb"PRIVATE_RESULT (?P<spec>Uganda:(?:shocks|assets)) rows=(?P<rows>[0-9]{1,9}) "
    rb"digest_match=(?P<digest_match>true|false)\r?\n"
)


class _PrivateParser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # argparse's normal error includes caller-controlled argument text.
        raise ValueError("invalid arguments")


def _junit_root(path: Path):
    """Bound private XML parsing; never forward content or parse exceptions."""
    try:
        if path.is_symlink() or path.stat().st_size > _MAX_XML_BYTES:
            return None
        with path.open("rb") as source:
            content = source.read(_MAX_XML_BYTES + 1)
        if len(content) > _MAX_XML_BYTES or b"<!DOCTYPE" in content.upper():
            return None
        root = ET.fromstring(content)
        if root.tag not in ("testsuite", "testsuites"):
            return None
        return root
    except (OSError, ValueError, ET.ParseError):
        return None


def _junit_counts(path: Path) -> dict[str, int] | None:
    """Read numeric outcomes; arbitrary XML identifiers/text remain private."""
    root = _junit_root(path)
    if root is None:
        return None
    try:
        counts = dict(tests=0, passed=0, failures=0, errors=0, skipped=0)
        for case in root.iter("testcase"):
            counts["tests"] += 1
            outcome = "passed"
            for tag, category in (("error", "errors"), ("failure", "failures"),
                                  ("skipped", "skipped")):
                if case.find(tag) is not None:
                    outcome = category
                    break
            counts[outcome] += 1
        return counts
    except (OSError, ValueError, ET.ParseError):
        return None


def _junit_collection_skips(path: Path) -> list[str] | None:
    """Dotted names of the files JUnit records as skipped at collection.

    pytest writes one test case for such a file although it holds no test.  The
    case has an empty class name; a real test's is never empty.
    """
    root = _junit_root(path)
    if root is None:
        return None
    return [case.get("name", "") for case in root.iter("testcase")
            if not case.get("classname")
            and any(skip.get("message") == "collection skipped" for skip in case.findall("skipped"))]


def _junit_skips(path: Path) -> int | None:
    """Cases JUnit records as skipped, without the expected failures (xfail)."""
    root = _junit_root(path)
    if root is None:
        return None
    return sum(any(skip.get("type") != "pytest.xfail" for skip in case.findall("skipped"))
               for case in root.iter("testcase"))


def _git(root: Path, *args: str, timeout: int = 2) -> bytes | None:
    """Read local Git metadata without hooks, output forwarding or network."""
    try:
        result = subprocess.run(
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false",
             "-C", str(root), *args], stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=timeout, check=False)
        return result.stdout if result.returncode == 0 else None
    except (OSError, subprocess.TimeoutExpired):
        return None


def _source_head(root: Path) -> str | None:
    raw = _git(root, "rev-parse", "--verify", "HEAD^{commit}", timeout=_RECEIPT_GIT_SECONDS)
    if raw is None:
        return None
    value = raw.decode("ascii", errors="replace").strip()
    return value if re.fullmatch(r"[0-9a-f]{40}", value) else None


def _checked_in_tests(root: Path, revision: str, path: str):
    """Only regular committed test blobs supply printable names, never imports."""
    source = _checked_in_source(root, revision, path)
    return None if source is None else source[0]


def _checked_in_source(root: Path, revision: str, path: str):
    """``(declared test names, line count)`` of a regular committed test blob."""
    if not _PUBLIC_TEST_PATH.fullmatch(path) or len(path) > 240:
        return None
    entry = _git(root, "ls-tree", "-z", revision, "--", path)
    if entry is None:
        return None
    records = entry.split(b"\0")
    if len(records) != 2 or records[1]:
        return None
    fields, separator, found_path = records[0].partition(b"\t")
    parts = fields.split()
    if (not separator or len(parts) != 3 or parts[0] not in (b"100644", b"100755")
            or parts[1] != b"blob" or found_path != path.encode("ascii")
            or not re.fullmatch(b"[0-9a-f]{40}", parts[2])):
        return None
    blob = parts[2].decode("ascii")
    size = _git(root, "cat-file", "-s", blob)
    if size is None or not size.strip().isdigit() or int(size) > _MAX_SOURCE_BYTES:
        return None
    content = _git(root, "cat-file", "blob", blob)
    if content is None or len(content) != int(size):
        return None
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            module = ast.parse(content)
    except (SyntaxError, ValueError, RecursionError):
        return None
    declared = set()
    def collect(body, classes=()):
        for item in body:
            if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if len(item.name) <= 128 and _PUBLIC_NAME.fullmatch(item.name):
                    declared.add((classes, item.name))
            elif isinstance(item, ast.ClassDef):
                collect(item.body, (*classes, item.name))
    collect(module.body)
    return declared, content.count(b"\n") + (0 if content.endswith(b"\n") else 1)


#: pytest's own outcome for ``pytest.fail`` / ``pytest.raises`` / pytest-timeout.
_PYTEST_FAILURES = frozenset({"Failed"})


def _known_exception(name: str) -> bool:
    """A builtin exception, pytest's ``Failed``, or ``module.Name`` of the
    standard library (imported here, never from the checkout)."""
    import builtins
    import importlib
    module, _, bare = name.rpartition(".")
    if bare in _PYTEST_FAILURES and module.split(".")[0] in ("", "_pytest", "pytest"):
        return True
    if not module:
        value = getattr(builtins, bare, None)
    elif module.split(".")[0] in getattr(sys, "stdlib_module_names", ()):
        try:
            value = getattr(importlib.import_module(module), bare, None)
        except Exception:                               # noqa: BLE001
            return False
    else:
        return False
    return isinstance(value, type) and issubclass(value, BaseException)


def _defined_class(root: Path, revision: str, name: str) -> bool:
    """Whether the revision's checked-in Python sources define class *name*."""
    pattern = rf"^[[:space:]]*class[[:space:]]+{name}[[:space:]]*[(:]"
    return _git(root, "grep", "-q", "-E", pattern, revision, "--", "*.py") is not None


def _failure_line(text: str, path: str, n_lines: int) -> int | None:
    """The deepest frame of the checked-in test file in a private trace: a
    line number, checked against the blob's length, and nothing else."""
    found = re.findall(r"(?:^|[/\\])" + re.escape(path) + r":([0-9]{1,7}):", text, re.M)
    line = int(found[-1]) if found else None
    return line if line is not None and 1 <= line <= n_lines else None


def _failure_exception_name(node) -> str | None:
    """The failing exception's (dotted) class name as pytest printed it, unvalidated.

    Long tracebacks end with ``path:line: Name``; ``--tb=short`` traces give it
    at the head of the last ``E`` block; otherwise the JUnit ``message`` leads
    with ``Name:``.  Only a bare identifier survives (validated by the caller).
    """
    text = node.text or ""
    candidates = re.findall(r"^\S+:[0-9]{1,7}: ([^\s:]+)$", text, re.M)
    if not candidates:
        blocks = re.split(r"^\S+:[0-9]{1,7}: in \S+$", text, flags=re.M)
        head = re.search(r"^E +([^\s:]+)(?::|$)", blocks[-1], re.M)
        candidates = [head.group(1)] if head else []
    if not candidates:
        head = re.match(r"([^\s:]+)(?::|$)", node.get("message", ""))
        candidates = [head.group(1)] if head else []
    name = candidates[-1] if candidates else None
    if name is None or len(name) > 512 or not _EXCEPTION_NAME.fullmatch(name):
        return None
    return name


def _checked_in_place(case, root: Path, revision: str | None, cache: dict) -> tuple[str, str] | None:
    """``(file, function)`` of a JUnit case, only as the revision declares them.

    The parameter ID is cut off first.  ``cache`` holds the sources already
    read, at most ``_MAX_PUBLIC_LOCATIONS`` of them.
    """
    name = case.get("name", "").partition("[")[0]
    classname = case.get("classname", "")
    file = case.get("file")
    if not (revision is not None and re.fullmatch(r"[0-9a-f]{40}", revision)
            and len(name) <= 128 and _PUBLIC_NAME.fullmatch(name)
            and len(classname) <= 512
            and (not classname or _CLASSNAME.fullmatch(classname))
            and (file is None or (len(file) <= 240 and _PUBLIC_TEST_PATH.fullmatch(file)))):
        return None
    components = classname.split(".") if classname else []
    candidates = ([file] if file is not None else [
        "/".join(components[:i]) + ".py" for i in range(1, min(len(components), 16) + 1)
        if components[i - 1].startswith("test_")])
    for candidate in candidates:
        if not _PUBLIC_TEST_PATH.fullmatch(candidate):
            continue
        module = candidate[:-3].split("/")
        if components and components[:len(module)] != module:
            continue
        classes = tuple(components[len(module):]) if components else ()
        if candidate not in cache and len(cache) < _MAX_PUBLIC_LOCATIONS:
            cache[candidate] = _checked_in_source(root, revision, candidate)
        if (classes, name) in (cache.get(candidate) or ((), 0))[0]:
            return candidate, name
    return None


def _junit_slowest(path: Path, root: Path, revision: str | None) -> list[tuple[int, str]]:
    """``(whole seconds, file::function)`` of the slowest tests, slowest first.

    A test's time is that of its slowest case, set-up included, because
    ``--timeout`` limits each case.  Tests under one second are left out.  The
    name passes the check a failure's name passes; all tests that do not pass it
    share one ``(unnamed)`` line, so a slow one is still seen.
    """
    document = _junit_root(path)
    if document is None:
        return []
    timed = [(float(case.get("time")), number, case)
             for number, case in enumerate(document.iter("testcase"))
             if _JUNIT_SECONDS.fullmatch(case.get("time", ""))]
    cache, slowest = {}, {}
    for seconds, _, case in sorted(timed, key=lambda item: (-item[0], item[1])):
        if seconds < 1 or len(slowest) == _SLOWEST_TESTS:
            break
        place = _checked_in_place(case, root, revision, cache)
        slowest.setdefault("(unnamed)" if place is None else "::".join(place), int(seconds))
    return [(seconds, name) for name, seconds in slowest.items()]


def _junit_failure_locations(path: Path, root: Path, revision: str | None):
    """Return only source-validated file/function identifiers and numeric counts.

    Parameter IDs, classnames and all XML text are lookup inputs only. Missing,
    ambiguous, dynamic, oversized or uncommitted identities are count-only.
    """
    report = _junit_failure_report(path, root, revision)
    return None if report is None else report[:2]


def _junit_failure_report(path: Path, root: Path, revision: str | None):
    """``(locations, unmapped, details)``: :func:`_junit_failure_locations` plus,
    per mapped failing case, ``(outcome, file, function, line, exception)``
    counts (GH #2145).  ``line`` is a number within the checked-in blob,
    ``exception`` a builtin exception or a class the revision's Python sources
    define, ``None`` otherwise; the trace and message are lookup inputs only.
    """
    document = _junit_root(path)
    if document is None:
        return None
    cache, locations, details, exceptions = {}, {}, {}, {}
    unmapped = {"failures": 0, "errors": 0}
    for case in document.iter("testcase"):
        outcome = "errors" if case.find("error") is not None else (
            "failures" if case.find("failure") is not None else None)
        if outcome is None:
            continue
        place = _checked_in_place(case, root, revision, cache)
        matched = None if place is None else (outcome, *place)
        if matched is None or (matched not in locations and len(locations) >= _MAX_PUBLIC_LOCATIONS):
            unmapped[outcome] += 1
        else:
            locations[matched] = locations.get(matched, 0) + 1
            node = case.find("error" if outcome == "errors" else "failure")
            line = _failure_line(node.text or "", matched[1], cache[matched[1]][1])
            exception = _failure_exception_name(node)
            if exception is not None and not _known_exception(exception):
                bare = exception.rpartition(".")[2]
                if bare not in exceptions and len(exceptions) < _MAX_EXCEPTION_LOOKUPS:
                    exceptions[bare] = _defined_class(root, revision, bare)
                exception = exception if exceptions.get(bare) else None
            if exception is not None:
                exception = exception.rpartition(".")[2]
            key = (*matched, line, exception)
            if key in details or len(details) < _MAX_PUBLIC_LOCATIONS:
                details[key] = details.get(key, 0) + 1
    return locations, unmapped, details


def _shard_config(root: Path, revision: str) -> dict:
    return json.loads(_git(root, "show", f"{revision}:{_SHARD_CONFIG}", timeout=_RECEIPT_GIT_SECONDS) or b"{}")


def _shard_receipt(path: Path, root: Path, revision: str | None, counts,
                   skipped_cases, skips_seen) -> dict | str:
    """The child's receipt, rebuilt from validated values only.

    A refusal is a fixed phrase: it is printed, so it never quotes the receipt.
    A failed build is named only as the tested commit's configuration spells it.

    ``executed`` must equal the wrapper's own count of JUnit test cases, so a
    receipt cannot claim tests the JUnit file does not show.  The one kind of
    case that is no test, a file skipped at collection (``skipped_cases``), is
    counted apart, and must name exactly the files the receipt names.  The
    receipt's skips per file must add up to JUnit's (``skips_seen``).
    """
    try:
        if revision is None:
            return "tested commit unknown"
        if counts is None or skipped_cases is None or skips_seen is None:
            return "no JUnit counts"
        if path.is_symlink() or not path.is_file():
            return "none written"       # e.g. the workers collected different suites
        if path.stat().st_size > _MAX_RECEIPT_BYTES:
            return "malformed"
        record = json.loads(path.read_text(encoding="ascii"))
        if set(record) != {*_RECEIPT_COUNTS, "files", "collection_skips", "skips", "all_names",
                           "failed_builds"}:
            return "malformed"
        if any(type(record[key]) is not int or not 0 <= record[key] < 10**7
               for key in _RECEIPT_COUNTS):
            return "malformed"
        files, skips = record["files"], record["collection_skips"]
        for names in (files, skips):
            if (type(names) is not list or any(type(name) is not str for name in names)
                    or names != sorted(set(names))):
                return "malformed"
        if (set(files) & set(skips) or type(record["all_names"]) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", record["all_names"])):
            return "malformed"
        per_file = record["skips"]
        if type(per_file) is not dict or not set(per_file) <= set(files) or any(
                type(pair) is not list or [type(n) for n in pair] != [int, int]
                or not 0 < pair[0] <= pair[1] < 10**7 for pair in per_file.values()):
            return "malformed"
        if failed := record["failed_builds"]:
            declared = {need for needs in _shard_config(root, revision)["builds"].values() for need in needs}
            if type(failed) is not list or failed != sorted(set(failed)) or not set(failed) <= declared:
                return "malformed"
            return "build failed: " + ", ".join(failed)
        tree = _git(root, "ls-tree", "-r", "-z", "--name-only", revision, "--", "tests",
                    timeout=_RECEIPT_GIT_SECONDS)
        committed = set((tree or b"").decode("utf-8", errors="replace").split("\0"))
        if any(len(name) > 240 or not _PUBLIC_TEST_PATH.fullmatch(name) or name not in committed
               for name in files + skips):
            return "a file name is not publishable"
        if sorted(skipped_cases) != sorted(name[:-3].replace("/", ".") for name in skips):
            return "files skipped at collection differ from JUnit"
        if counts["tests"] - len(skipped_cases) != record["executed"]:
            return "executed tests differ from JUnit"
        if (sum(pair[0] for pair in per_file.values()) + record["marked_skips"]
                != skips_seen - len(skipped_cases)):
            return "skipped tests differ from JUnit"
    except (OSError, LookupError, ValueError, TypeError, AttributeError, RecursionError):
        return "malformed"
    return {"merge": revision, **{key: record[key] for key in _RECEIPT_COUNTS},
            "all_names": record["all_names"], "collection_skips": skips,
            "skips": dict(sorted(per_file.items())), "files": files}


def _undeclared_skips(receipt: dict, root: Path) -> list[str]:
    """Files that skipped more than the tested commit's configuration allows."""
    config = _shard_config(root, receipt["merge"])
    rules = config.get("skips", {})
    over = []
    # Tests marked `nightly` in the whole collection, run on this route or not.
    # A caller with a receipt that does not count them (an older tree) is not held to it.
    marked, most = receipt.get("nightly_marked", 0), config.get("nightly", {}).get("most", 0)
    if marked > most:
        over.append(f"{marked} tests are marked nightly, {most} allowed. A new mark is recorded under "
                    f"\"nightly\" in {_SHARD_CONFIG}: {json.dumps({'most': marked, 'why': 'the reason'})}")
    for name, (skipped, total) in receipt["skips"].items():
        rule = rules.get(name, {})
        allowed = total - rule["run"] if "run" in rule else rule.get("most", 0)
        if skipped > allowed:
            line = {"run": total - skipped} if "run" in rule else {"most": skipped}
            over.append(f"shard file {name} skipped {skipped} of {total} tests while running, "
                        f"{max(allowed, 0)} allowed. If it needs a table, add that to \"builds\" in "
                        f"{_SHARD_CONFIG}; if the skip is intended, put this under \"skips\" there: "
                        f"{json.dumps(name)}: {json.dumps({**line, 'why': 'the reason'})}")
    return over


def _publish_receipt(receipt: dict) -> list[str]:
    """Hand the receipt to the gate job and describe it in the public log."""
    if output := os.environ.get("GITHUB_OUTPUT"):
        with open(output, "a", encoding="ascii") as stream:
            stream.write(f"receipt_{receipt['shard']}={json.dumps(receipt, separators=(',', ':'))}\n")
    return [f"shard {receipt['shard']}/{receipt['shards']} files={len(receipt['files'])} "
            f"tests={receipt['tests']} executed={receipt['executed']} of the full collection "
            f"files={receipt['all_files']} tests={receipt['all_tests']}",
            f"shard skips by a skip or skipif mark: {receipt['marked_skips']}",
            f"tests marked nightly: {receipt['nightly_marked']}, of them deselected and not run on this "
            f"route: {receipt['nightly_deselected']}",
            *(f"shard file {name} skipped {skipped} of {total} tests, as declared"
              for name, (skipped, total) in receipt["skips"].items()),
            *(f"shard file skipped at collection, not run: {name}" for name in receipt["collection_skips"]),
            *(f"shard file {name}" for name in receipt["files"])]


def _expected_pins(text: str) -> dict[str, tuple[int, str]] | None:
    """Parse EXPECT strictly; anything unexpected means no pin output at all."""
    pins: dict[str, tuple[int, str]] = {}
    for item in text.split(","):
        spec, equals, want = item.partition("=")
        rows, colon, digest = want.partition(":")
        if (not equals or not colon or spec in pins or not _PIN_SPEC.fullmatch(spec)
                or not _PIN_ROWS.fullmatch(rows) or not _PIN_DIGEST.fullmatch(digest)):
            return None
        pins[spec] = (int(rows), digest)
    return pins if 0 < len(pins) <= _MAX_PINS else None


def _pin_results(log: Path, expect: str):
    """Pair each EXPECT pin with the child's unique, fully matching RESULT line.

    Returns None when EXPECT is unusable; otherwise (spec, expected, actual)
    triples in EXPECT order. actual is (rows, digest_matches): the child's
    digest is compared here and dropped, so no caller can publish it. actual
    is None if the child printed no such line, more than one, or the log
    could not be read within its bounds.
    """
    pins = _expected_pins(expect)
    if pins is None:
        return None
    found: dict[str, list[tuple[int, str]]] = {spec: [] for spec in pins}
    readable = True
    try:
        if log.is_symlink() or log.stat().st_size > _MAX_PIN_LOG_BYTES:
            raise ValueError("pin log outside bounds")
        with log.open("rb") as source:
            while True:
                raw = source.readline(_MAX_PIN_LINE)
                if not raw:
                    break
                if not raw.endswith(b"\n"):
                    # Overlong or unterminated: skip the rest of this line.
                    while raw and not raw.endswith(b"\n"):
                        raw = source.readline(_MAX_PIN_LINE)
                    continue
                try:
                    line = raw.decode("ascii").rstrip("\r\n")
                except UnicodeDecodeError:
                    continue
                match = _PIN_RESULT.fullmatch(line)
                if match is not None and match["spec"] in found:
                    found[match["spec"]].append((int(match["rows"]), match["digest"]))
    except (OSError, ValueError):
        readable = False
    results = []
    for spec, want in pins.items():
        actual = None
        if readable and len(found[spec]) == 1:
            rows, digest = found[spec][0]
            actual = (rows, digest == want[1])
        results.append((spec, want, actual))
    return results


def _private_windows_expect(env):
    """Require the paired post-#2425 shock and asset references before a build."""
    pair = env.get(_PRIVATE_WINDOWS_REFERENCE, "").split(":")
    if len(pair) != 3 or pair[0] != "2425":
        return None
    _, shocks, assets = pair
    if (not _PIN_DIGEST.fullmatch(shocks) or not _PIN_DIGEST.fullmatch(assets)
            or shocks == assets or shocks == _OLD_SHOCKS_REFERENCE
            or assets == _OLD_ASSETS_REFERENCE):
        return None
    return {
        "Uganda:shocks": (_PRIVATE_WINDOWS_ROWS["Uganda:shocks"], shocks),
        "Uganda:assets": (_PRIVATE_WINDOWS_ROWS["Uganda:assets"], assets),
    }


def _private_windows_results(source):
    """Keep only the fixed records, reading the anonymous child pipe in bounds."""
    records = {}
    valid = True
    scanned = 0
    continued = False
    try:
        while raw := source.readline(_MAX_PIN_LINE + 1):
            scanned += len(raw)
            if scanned > _MAX_PIN_LOG_BYTES:
                valid = False
                while source.read(65536):
                    pass  # drain before waiting, without keeping child payload
                break
            if not continued and raw.startswith(b"PRIVATE_RESULT"):
                match = _PRIVATE_RESULT.fullmatch(raw) if len(raw) <= _MAX_PIN_LINE else None
                if match is None:
                    valid = False
                else:
                    spec = match["spec"].decode("ascii")
                    if spec in records:
                        valid = False
                    records[spec] = (int(match["rows"]), match["digest_match"] == b"true")
            continued = not raw.endswith(b"\n")
    except (OSError, ValueError):
        valid = False
    return records if valid else {}


def _run_private_windows():
    env = os.environ.copy()
    if _private_windows_expect(env) is None:
        return 125, None  # before the child, its imports, and the native work
    env.pop("EXPECT", None)
    script = Path(__file__).resolve().with_name("windows_build_check.py")
    command = [sys.executable, str(script), _PRIVATE_WINDOWS_FLAG, *_PRIVATE_WINDOWS_ROWS]
    with subprocess.Popen(command, env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT) as child:
        with child.stdout as source:
            results = _private_windows_results(source)
        status = _exit_status(child.wait())
    passed = all(results.get(spec) == (rows, True)
                 for spec, rows in _PRIVATE_WINDOWS_ROWS.items())
    return status or (0 if passed else 1), results


def _exit_status(returncode: int) -> int:
    # subprocess uses negative signal numbers on POSIX; shells use 128+signal.
    return 128 - returncode if os.name == "posix" and returncode < 0 else returncode


def _report_private_windows(stage, status, results):
    print(f"private-ci-check stage={stage} exit={status}")
    if results is None:
        print("private pin unavailable")
    else:
        for spec, rows in _PRIVATE_WINDOWS_ROWS.items():
            prefix = f"private pin {spec} expected rows={rows} actual "
            if (actual := results.get(spec)) is None:
                print(prefix + "unavailable")
            else:
                actual_rows, digest_matches = actual
                row_flag = "true" if actual_rows == rows else "false"
                digest_flag = "true" if digest_matches else "false"
                print(prefix + f"rows={actual_rows} rows_match={row_flag} digest_match={digest_flag}")
    return status


def main(argv: list[str] | None = None) -> int:
    stage = "ci-check"
    counts = None
    wants_junit = False
    wants_locations = False
    diagnostics = None
    slowest = []
    wants_receipt = False
    receipt = "wrapper stopped early"
    undeclared = []
    wants_pins = False
    pins = None
    wants_private_windows = False
    private_windows = None
    status = 125
    try:
        parser = _PrivateParser(prog="private-ci-check", allow_abbrev=False)
        parser.add_argument("--stage", required=True, choices=_STAGES)
        parser.add_argument("--junit", metavar="FILENAME")
        parser.add_argument("--public-test-failures", action="store_true")
        parser.add_argument("--public-shard-receipt", action="store_true")
        pin_mode = parser.add_mutually_exclusive_group()
        pin_mode.add_argument("--public-pins", action="store_true")
        pin_mode.add_argument(_PRIVATE_WINDOWS_FLAG, action="store_true")
        parser.add_argument("command", nargs=argparse.REMAINDER)
        args = parser.parse_args(argv)
        stage = args.stage
        command = args.command
        if command[:1] == ["--"]:
            command = command[1:]
        wants_private_windows = args.private_uganda_windows_pins
        if wants_private_windows:
            if stage != _PIN_STAGE or command or args.junit is not None or args.public_test_failures \
                    or args.public_shard_receipt:
                raise ValueError("private Windows mode owns a fixed command and report")
            status, private_windows = _run_private_windows()
            return _report_private_windows(stage, status, private_windows)
        if not command:
            raise ValueError("command required")
        wants_junit = args.junit is not None
        if args.public_test_failures and not wants_junit:
            raise ValueError("public test locations require JUnit")
        wants_locations = args.public_test_failures
        if args.public_pins and stage != _PIN_STAGE:
            raise ValueError("public pins belong to the Windows script build")
        wants_pins = args.public_pins
        if args.public_shard_receipt and (stage != "data-tests" or not wants_junit):
            raise ValueError("a shard receipt belongs to the data tests and requires JUnit")
        wants_receipt = args.public_shard_receipt
        if any("{receipt}" in arg for arg in command) != wants_receipt:
            raise ValueError("receipt placeholder and --public-shard-receipt go together")
        if wants_junit and (Path(args.junit).name != args.junit
                            or args.junit in ("", ".", "..")
                            or "/" in args.junit or "\\" in args.junit):
            raise ValueError("JUnit filename must be a single path segment")
        if not wants_junit and any("{junit}" in arg for arg in command):
            raise ValueError("JUnit placeholder requires --junit")
        source_root = Path(__file__).resolve().parents[1]
        source_head = _source_head(source_root) if wants_locations or wants_receipt else None
        # One private directory contains both streams and optional XML. Never
        # forward child output, even on startup/parse/cleanup failures (§4).
        with tempfile.TemporaryDirectory(prefix="lsms-private-ci-") as private:
            private_dir = Path(private)
            if os.name == "posix":
                private_dir.chmod(0o700)
            junit = private_dir / args.junit if wants_junit else None
            if junit is not None:
                command = [arg.replace("{junit}", str(junit)) for arg in command]
            child_env = None
            if wants_receipt:
                command = [arg.replace("{receipt}", str(private_dir / "receipt.json")) for arg in command]
                # This job has step outputs that the gate publishes. Test code
                # must not reach them, so the child gets no runner files.
                child_env = {k: v for k, v in os.environ.items() if k not in _RUNNER_FILES}
            with (private_dir / "output.log").open("xb") as output:
                if os.name == "posix":
                    os.fchmod(output.fileno(), 0o600)
                result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT,
                                        stdin=subprocess.DEVNULL, check=False, env=child_env)
            status = _exit_status(result.returncode)
            if wants_pins:
                pins = _pin_results(private_dir / "output.log", os.environ.get("EXPECT", ""))
            if junit is not None:
                if os.name == "posix" and junit.is_file() and not junit.is_symlink():
                    junit.chmod(0o600)
                counts = _junit_counts(junit)
                if wants_locations:
                    diagnostics = _junit_failure_report(junit, source_root, source_head)
            if wants_receipt:
                receipt = _shard_receipt(private_dir / "receipt.json", source_root, source_head, counts,
                                         _junit_collection_skips(junit), _junit_skips(junit))
                if isinstance(receipt, dict):
                    undeclared = _undeclared_skips(receipt, source_root)
            if wants_locations:         # last: it decides nothing
                slowest = _junit_slowest(junit, source_root, source_head)
    except KeyboardInterrupt:
        status = 130
    except Exception:
        # Includes startup, XML permissions, invalid arguments and cleanup.
        # If the command finished, its actual status remains authoritative.
        pass
    if wants_private_windows:
        return _report_private_windows(stage, status, private_windows)
    summary = [f"private-ci-check stage={stage} exit={status}"]
    if counts is not None:
        summary.append("junit " + " ".join(f"{key}={value}" for key, value in counts.items()))
    elif wants_junit:
        summary.append("junit unavailable")
    if diagnostics is not None:
        locations, unmapped, details = diagnostics
        for (outcome, path, function), count in sorted(locations.items()):
            summary.append(f"junit {outcome} {path}::{function} count={count}")
        # GH #2145: where in the checked-in file, and which exception class.
        for (outcome, path, function, line, exception), count in sorted(
                details.items(), key=lambda item: tuple(map(str, item[0]))):
            if line is not None or exception is not None:
                summary.append(f"junit {outcome} {path}::{function} line={line or '?'} "
                               f"exception={exception or '?'} count={count}")
        summary.append("junit unmapped " + " ".join(f"{key}={value}" for key, value in unmapped.items()))
    shard_lines = []
    if wants_receipt:
        try:
            if undeclared:
                receipt = f"undeclared skips, see {_SHARD_CONFIG}"
            if isinstance(receipt, dict):
                shard_lines = _publish_receipt(receipt)
        except OSError:
            receipt = "step output not writable"
        if isinstance(receipt, str):
            if status == 0:
                status = 1
                summary[0] = f"private-ci-check stage={stage} exit={status}"
            # In the summary, so that the public annotation below carries it.
            summary += [f"shard receipt unavailable: {receipt}", *undeclared]
    # Not in the summary: the public annotation below is about failures.
    slow_lines = [f"junit slowest {seconds}s {name}" for seconds, name in slowest]
    print("\n".join(summary + slow_lines + shard_lines))
    if (wants_locations and stage == "data-tests" and status != 0
            and os.environ.get("GITHUB_ACTIONS") == "true"):
        # The check metadata gets exactly the existing public lines, not child
        # output or JUnit fields. One line/notice avoids runner annotation caps.
        print("::notice title=LSMS protected test summary::"
              + json.dumps(summary, separators=(",", ":")))
    if wants_pins and pins is None:
        print("pin unavailable")
    for spec, (rows, digest), actual in pins or ():
        line = f"pin {spec} expected rows={rows} digest={digest} actual "
        if actual is None:
            print(line + "unavailable")
        else:
            actual_rows, digest_matches = actual
            print(line + f"rows={actual_rows} digest {'match' if digest_matches else 'mismatch'}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())

"""Project-level pytest configuration.

Three-tier test strategy
------------------------
- **Fast tier** (default ``pytest``): reads valid configured caches and uses
  the source credential gate for data-dependent tests. Uganda's former automatic
  session purge was retired on 2026-09-22; the library checks content hashes.
- **Compatibility option** (``pytest --no-purge``): accepted as a no-op.
  Uganda invariance coverage is reported separately; skipped comparisons do not
  certify a complete baseline check.
- **Soft rebuild** (``pytest --rebuild`` or ``LSMS_NO_CACHE=1 pytest``):
  sets ``LSMS_NO_CACHE=1``.  The framework bypasses L1 reads and L2
  reads on the YAML path, but **script-path L2 parquets** (written by
  ``_/{table}.py`` scripts via ``local_tools.to_parquet()``) are read
  through ``run_make_target`` which does not consult the env var, so
  stale wave parquets can still shadow source-script fixes.  Use this
  tier when you want a moderately cold rebuild but trust the L2 wave
  caches to be fresh.
- **Hard rebuild** (``pytest --rebuild-caches``): physically deletes
  every ``data_root()`` cache file for every country we have a checkout
  for, then sets ``LSMS_NO_CACHE=1``.  This is the only tier that
  catches the failure mode where a source script fix has shipped but
  the wave-level L2 parquet predates it (Nigeria/Senegal age sentinel
  case, 2026-04-25).

Use ``make test`` for the fast tier and ``make test-full`` (now passes
``--rebuild-caches``) for a fully cold rebuild.

Nightly-only tests
------------------
A test marked ``@pytest.mark.nightly`` (a function, a class, or one
``pytest.param(..., marks=pytest.mark.nightly)``) is DESELECTED by default, so
on GitHub's pull-request routes: the four data shards and the ``unit`` job.
:func:`runs_nightly` is the one rule.  It runs them when

* ``--run-nightly`` is given, or
* ``LSMS_RUN_NIGHTLY`` is ``1`` / ``true`` / ``yes``, or
* ``GITHUB_EVENT_NAME`` is ``schedule``: GitHub runs a scheduled workflow from
  the DEFAULT branch's copy of the workflow file, on this branch's tests, so a
  flag added to the workflow here would not reach the nightly run until the
  next release.  The nightly shards of ``ci.yml`` (``nightly-shard``: the
  pull-request shards with ``--run-nightly``) pass the flag as well, so that a
  manual run of them includes these tests.

The local whole-suite job (``bin/local_suite_full.sbatch``, the run a
certificate attests) sets ``LSMS_RUN_NIGHTLY=1`` for its run and for both of
its collection records, so it runs them; ``--no-nightly`` there leaves them out.

The mark is for an expensive test whose guard is not needed on every pull
request: an audit snapshot off the build path, or a real-data confirmation of a
rule that cheaper tests in the pull-request run still cover.  It is not a way
to retire a test: say in a comment beside the mark what still covers the code
per pull request.  A deselected test is reported as deselected (the summary
line and a ``nightly-only`` line), never as skipped or passed.  ``pytest
--run-nightly -m nightly`` runs only the demoted tests.

The deselection happens before the shard plugin (``scripts/pr_data_shards.py``)
counts the collection, so its receipt's ``tests``, ``all_tests`` and
``executed`` are the set this route runs and still have to be equal.  The
receipt counts the marked tests (``nightly_marked``) and those left out
(``nightly_deselected``): both are in each shard's public lines and in the
certifier's output, and a collection with more marked tests than
``nightly.most`` in ``.github/pr_data_shards.json`` fails its shard on every
route.  The mark is written ``pytest.mark.nightly`` and in no other way, and
the number of marked tests per file is pinned
(tests/test_nightly_only_rule.py), so a new mark is an edited line that a
reviewer sees.

**Collection is a dry run** (GH #719).  Under ``--collect-only`` / ``--co`` no
purge of any tier runs, because such an invocation executes no tests and must
therefore have no side effects.  This matters beyond tidiness: the purge target
resolves through ``data_root()``, which is a *shared* scratch path, so asking
"what tests exist?" used to evict parquets belonging to other sessions -- and
under ``--rebuild-caches`` it took every country, not just Uganda.  An explicit hard rebuild still purges; ordinary runs do not.
"""

from __future__ import annotations

import os
import shutil
import warnings
import pytest


_UGANDA_TEST_ID = "test_uganda_invariance.py::test_parquet_matches_baseline["


NIGHTLY_MARK = "nightly"
NIGHTLY_ENV = "LSMS_RUN_NIGHTLY"
_NIGHTLY = "_nightly_deselected"


def runs_nightly(config) -> bool:
    """THE rule: whether this session runs the tests marked ``nightly``.

    Every route reads it here and nowhere else (see the module docstring).
    """
    if config.getoption("--run-nightly", default=False):
        return True
    if os.environ.get(NIGHTLY_ENV, "").strip().lower() in ("1", "true", "yes"):
        return True
    return os.environ.get("GITHUB_EVENT_NAME") == "schedule"


# A wrapper, and first: everything before ``yield`` runs before every other
# implementation of the hook, whatever order the plugins were registered in.
# The shard plugin's own (``tryfirst``, registered later than this file) counts
# ``all_tests`` there, and must count what this route runs.
@pytest.hookimpl(wrapper=True, tryfirst=True)
def pytest_collection_modifyitems(config, items):
    if not runs_nightly(config):
        nightly = [item for item in items if item.get_closest_marker(NIGHTLY_MARK)]
        if nightly:
            items[:] = [item for item in items if not item.get_closest_marker(NIGHTLY_MARK)]
            config.__dict__.setdefault(_NIGHTLY, set()).update(item.nodeid for item in nightly)
            config.hook.pytest_deselected(items=nightly)
    return (yield)


def pytest_itemcollected(item):
    """Remember actual collection before -k/-m deselection, without cache IO."""
    if _UGANDA_TEST_ID in item.nodeid:
        scope = item.config.__dict__.setdefault("_uganda_invariance_collected", set())
        scope.add(item.nodeid)


def pytest_deselected(items):
    for item in items:
        if _UGANDA_TEST_ID in item.nodeid:
            scope = item.config.__dict__.setdefault("_uganda_invariance_deselected", set())
            scope.add(item.nodeid)


def pytest_sessionfinish(session, exitstatus):
    # Xdist does not send deselected Items as TestReports. Its native worker
    # output carries collection evidence even when no Uganda test executes.
    if hasattr(session.config, "workeroutput"):
        # The same goes for the nightly-only tests this worker deselected.
        session.config.workeroutput["nightly_deselected"] = sorted(
            getattr(session.config, _NIGHTLY, ()))
        session.config.workeroutput["uganda_invariance_scope"] = {
            name: sorted(getattr(session.config, "_uganda_invariance_" + name, ()))
            for name in ("collected", "deselected")
        }


@pytest.hookimpl(optionalhook=True)
def pytest_testnodedown(node, error):
    node.config.__dict__.setdefault("_nightly_from_workers", set()).update(
        getattr(node, "workeroutput", {}).get("nightly_deselected", ()))
    scope = getattr(node, "workeroutput", {}).get("uganda_invariance_scope", {})
    for name in ("collected", "deselected"):
        # Every worker collects the same items; union rather than count them.
        node.config.__dict__.setdefault("_uganda_invariance_" + name, set()).update(scope.get(name, ()))


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    """Report missing Uganda comparisons without reading/building any cache."""
    _report_nightly(terminalreporter, config)
    # Standalone copies of this conftest need no repository helper, and normal
    # unrelated selections should not acquire a report (ledger1480 §§2–4).
    collected = getattr(config, "_uganda_invariance_collected", ())
    if not collected and not any(_UGANDA_TEST_ID in
               getattr(report, "nodeid", "")
               for reports in terminalreporter.stats.values() for report in reports):
        return
    import json
    from pathlib import Path
    from tests.uganda_invariance_reporting import pytest_coverage, summary_lines

    path = Path(__file__).parent / "tests/fixtures/uganda_baseline.json"
    baseline = json.loads(path.read_text())
    summary = pytest_coverage(terminalreporter, baseline, collected=collected,
                              deselected=getattr(config, "_uganda_invariance_deselected", ()))
    terminalreporter.section("Uganda baseline comparison coverage")
    for line in summary_lines(summary):
        terminalreporter.write_line(line)


def _report_nightly(terminalreporter, config):
    """Say how many nightly-only tests this session left out, as DESELECTED.

    Without xdist pytest has counted them already.  With xdist each worker
    deselects and the controller never hears of it, so the count its summary
    line shows is completed here from what the workers sent back.
    """
    own = getattr(config, _NIGHTLY, set())
    relayed = getattr(config, "_nightly_from_workers", set()) - own
    if relayed:
        terminalreporter.stats.setdefault("deselected", []).extend(sorted(relayed))
    total = len(own | relayed)
    if total:
        terminalreporter.write_line(
            f"nightly-only: {total} tests deselected, not run and not counted as passed; "
            f"the nightly shards run them, and so does --run-nightly or {NIGHTLY_ENV}=1")


def _addoption_once(parser, *names, **kwargs):
    """``parser.addoption`` that tolerates a second registration (GH #734).

    Inside a git worktree the main checkout's ``lsms_library.pth`` puts the
    main checkout on ``sys.path`` too, so pytest loads BOTH root
    ``conftest.py`` files under the same module name and this hook runs
    twice -- the second ``addoption`` raised ``ValueError: option names
    {'--rebuild'} already added`` and no test could run from a worktree.
    The option already exists with the same meaning, so the duplicate is a
    no-op.  Only the duplicate-name ValueError is swallowed; the message is
    checked so a genuine argparse error still propagates.
    """
    try:
        parser.addoption(*names, **kwargs)
    except ValueError as e:
        if "already added" not in str(e):
            raise


def pytest_addoption(parser):
    _addoption_once(
        parser,
        "--rebuild",
        action="store_true",
        default=False,
        help="Soft cold-cache rebuilds (sets LSMS_NO_CACHE=1; does not "
             "delete script-path L2 wave parquets).",
    )
    _addoption_once(
        parser,
        "--rebuild-caches",
        action="store_true",
        default=False,
        help="Hard cold-cache rebuilds: physically delete every L1 and "
             "L2 parquet under data_root() before the session, then set "
             "LSMS_NO_CACHE=1.  Use this when a source-script fix has "
             "shipped but cached parquets predate it.",
    )
    _addoption_once(
        parser,
        "--run-nightly",
        action="store_true",
        default=False,
        help="Also run the tests marked `nightly`, which are deselected by "
             "default (on every pull-request route).  LSMS_RUN_NIGHTLY=1 does "
             "the same; a GitHub `schedule` run does it by itself.",
    )
    _addoption_once(
        parser,
        "--no-purge",
        action="store_true",
        default=False,
        help="NO-OP since 2026-09-22.  The default-mode Uganda auto-purge it "
             "suppressed has been retired (v0.8.0's content hash and GH #803 "
             "do both of its jobs, and it silently excluded Uganda from "
             "tests/test_table_structure.py and hollowed out "
             "tests/test_uganda_invariance.py).  Still accepted so existing "
             "invocations keep working.  --rebuild-caches still purges.",
    )


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "rebuild: mark test as requiring a cold-cache rebuild from source.",
    )
    config.addinivalue_line(
        "markers",
        "slow: mark test as slow (requires network or full data loading).  "
        "Descriptive only: it deselects nothing.",
    )
    config.addinivalue_line(
        "markers",
        "nightly: expensive, and not needed on every pull request; deselected "
        "unless --run-nightly, LSMS_RUN_NIGHTLY=1 or a scheduled GitHub run "
        "(see conftest.runs_nightly).",
    )

    if getattr(config.option, "collectonly", False):
        # GH #719: collection is a DRY RUN.  ``--collect-only`` (and ``--co``)
        # answers "what tests exist?" and executes none of them, so it must
        # have no side effects -- yet every branch below deletes cached
        # parquets out of ``data_root()``.
        #
        # That path is resolved from *config*, so on a shared checkout it is
        # shared state: since the 2026-08-22 migration it points at the FCA
        # scratch cache used by other sessions and other `fc_jevons` members,
        # not at a private `~/.local/share`.  A `--collect-only` run would
        # evict their warm parquets, and with `--rebuild-caches` it would take
        # *every country*, not just Uganda.
        #
        # The purge itself is right and is deliberately left alone (stale
        # parquets predating the v0.7.1 extraction fixes really do mask them --
        # GH #196 / #197 / #161).  Only the TRIGGER is wrong.  `--no-purge` is
        # not the answer here: it asks the operator to opt out of a correct
        # default to dodge an incorrect side effect.
        #
        # Markers are registered above, before this return, because collection
        # needs them.
        return

    rebuild_caches = config.getoption("--rebuild-caches", default=False)
    if rebuild_caches:
        _purge_data_root_caches()
        os.environ["LSMS_NO_CACHE"] = "1"
    elif config.getoption("--rebuild", default=False):
        os.environ["LSMS_NO_CACHE"] = "1"
    elif config.getoption("--no-purge", default=False):
        # Iterative-diagnosis escape hatch.  Skip the Uganda auto-purge
        # when the operator knows the failure under investigation is not
        # Uganda-extraction-related.  Restore (re-run without the flag)
        # before merging to master / cutting a release.
        pass
    else:
        # RETIRED 2026-09-22.  This branch used to run
        # ``_purge_country_caches("Uganda")`` on every session.
        #
        # Its two jobs are both done by the library now:
        #
        #   1. "cached parquets predating an extraction-time change mask the
        #      fix" (v0.7.1, GH #196/#197/#161) -- v0.8.0's content hash does
        #      this for EVERY country automatically.  ``Country._table_cache_hash``
        #      folds the country module, so editing ``Uganda/_/uganda.py`` moves
        #      the hash and the parquet grades stale.  Measured 2026-09-22:
        #      58feecca8a82 -> 745cc5a5f599 on a one-line edit.
        #   2. deleting in-tree ``Uganda/var/*.parquet`` -- GH #803 made the
        #      library refuse to read an in-tree parquet at all
        #      (``InTreeParquetWarning``, country.py:645).  There are none.
        #
        # What it cost, which its own comment never stated and
        # ``Uganda/_/CONTENTS.org`` recorded as a TODO on 2026-08-20: the purge
        # runs in ``pytest_configure``, BEFORE collection, and
        # ``tests/test_table_structure.py`` parametrizes over the
        # ``var/<table>.parquet`` files that exist at collection time.  So
        # Uganda -- 18 script-path tables, the most idiosyncratic country in the
        # corpus -- was absent from that module on every run.  Worse,
        # ``tests/test_uganda_invariance.py`` only READS parquets, so the purge
        # left all 53 of its entries skipping unless some alphabetically earlier
        # module happened to rebuild the table it pins.  A regression net whose
        # coverage depends on test ordering is not a regression net.
        #
        # ``--rebuild-caches`` still purges everything: that is an explicit
        # request, not a default.  ``--no-purge`` is kept as an accepted no-op
        # so existing invocations do not start erroring.
        pass


def _purge_country_caches(country_name: str) -> None:
    """Targeted single-country variant of :func:`_purge_data_root_caches`.

    Used as a session-start hook to flush parquets that predate a
    recently-shipped extraction-layer change.  Idempotent on a clean
    tree.  Failures are warnings, not errors --- a missing data tree
    or import failure shouldn't stop the test session.
    """
    try:
        from lsms_library.paths import countries_root
        country_dir = countries_root() / country_name
        if not (country_dir / "_" / "data_scheme.yml").exists():
            return
        from lsms_library import Country
        Country(country_name, verbose=False).clear_cache()
        # Also delete any **in-tree** ``{country}/var/*.parquet`` build
        # artefacts.  These are gitignored legacy outputs from before
        # the data_root migration; ``test_uganda_invariance.py`` (and a
        # handful of others) read in-tree first and only fall through to
        # ``data_root()`` when in-tree is missing, so a stale in-tree
        # parquet masks the data_root rebuild that
        # ``Country.clear_cache()`` just primed.  Surfaced as the
        # housing.parquet ``[27741, 2] != [24290, 2]`` shape mismatch.
        # Files are gitignored (``lsms_library/countries/*/var/*``) --
        # safe to delete.
        intree_var = country_dir / "var"
        if intree_var.is_dir():
            for parquet in intree_var.glob("*.parquet"):
                parquet.unlink()
    except Exception as exc:  # noqa: BLE001
        warnings.warn(
            f"_purge_country_caches({country_name!r}) failed ({exc!r}); "
            f"tests may see stale parquets.  Run "
            f"`lsms-library cache clear --country {country_name}` "
            f"and "
            f"`rm -f lsms_library/countries/{country_name}/var/*.parquet` "
            f"manually."
        )


def _purge_data_root_caches() -> None:
    """Delete every parquet/json under ``data_root()`` for every cached
    country.

    Uses ``Country.clear_cache`` per country so the L2 wave-level
    sweep (and the existing CLI logic) stays in one place.  Falls back
    to a recursive parquet/json glob if the Country construction fails
    (avoids a bad-config ever blocking a rebuild).

    Skips non-country directories that may live alongside real
    countries under ``data_root()`` — e.g. ``TestCountry`` fixtures
    or ``dvc-cache`` artefacts — by checking for the canonical
    ``data_scheme.yml`` under ``lsms_library/countries/{name}/_/``.
    """
    from lsms_library.paths import countries_root, data_root

    root = data_root()
    if not root.exists():
        return

    purged = 0
    for country_dir in sorted(p for p in root.iterdir() if p.is_dir()):
        country_name = country_dir.name
        # Skip directories that aren't real LSMS countries.
        if not (countries_root() / country_name / "_" / "data_scheme.yml").exists():
            continue

        try:
            from lsms_library import Country  # lazy: heavy import

            removed = Country(country_name, verbose=False).clear_cache()
            purged += len(removed)
        except Exception as exc:  # noqa: BLE001
            warnings.warn(
                f"--rebuild-caches: Country({country_name!r}).clear_cache "
                f"failed ({exc!r}); falling back to recursive parquet sweep."
            )
            for path in country_dir.rglob("*.parquet"):
                path.unlink()
                purged += 1
            for path in country_dir.rglob("*.json"):
                path.unlink()
                purged += 1

    if purged:
        print(f"\n[--rebuild-caches] purged {purged} cache files under {root}")

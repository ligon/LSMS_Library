"""Shared test configuration.

## Why this file exists

The CI ``unit-tests`` job runs deliberately **data-free**: `LSMS_SKIP_AUTH=1`,
no S3 secrets (only the `data-tests` job carries them).  Any test that builds a
real country therefore hits DVC -> S3 and raises
``botocore.exceptions.NoCredentialsError`` — regardless of whether its logic is
correct.

Most data-dependent tests already guard for this, but each one grew its own
private copy of the same `_aws_creds_available()` helper
(`test_canonical_shape_via_cache_miss.py`, `test_declared_spellings.py`,
`test_nigeria_cluster_identity.py`, ...).  A newly added test module that
*forgets* the guard does not skip — it turns the PR red with an error that has
nothing to do with the change under review.  That has now happened on at least
four PRs in one day (#625, #641, #644, #632), each costing a diagnosis cycle to
establish that the failure was environmental.

So: one helper, and one net that catches the modules which forget it.

## What this does NOT do

It does not make a genuine failure disappear.  The conversion applies **only**
when credentials are actually absent — when they are present and an S3 call
still fails, that is a real failure and is reported as one.  A test that is
silently skipped everywhere is worse than a test that is red somewhere, so the
guard is deliberately conditioned on the environment rather than on the
exception alone.
"""
import os
import sys
import warnings
from pathlib import Path

import pytest


def aws_creds_available() -> bool:
    """True iff DVC could perform an S3 pull right now.

    The single source of truth for this question.

    **Do NOT import this from a test module.**  Both obvious spellings are
    broken in CI and were shipped broken in the first cut of this file:

      * ``from conftest import aws_creds_available`` resolves to the REPO-ROOT
        ``conftest.py`` (which exists, and has no such function), not to this
        one;
      * ``from tests.conftest import ...`` fails as ``tests.tests`` under
        pytest's import mode here.

    Use the marker instead -- no import, no path ambiguity::

        pytestmark = pytest.mark.requires_s3

    A module-scoped fixture that builds a country is the usual shape, so the
    mark is normally applied at module level like that.

    (Kept as a plain function rather than a fixture so it can be used at module
    scope in a ``pytest.mark.skipif``, which is where most callers need it.)

    Where it looks, in order (GH #1001):

      1. exported ``AWS_ACCESS_KEY_ID`` + ``AWS_SECRET_ACCESS_KEY``;
      2. the library's own reader-credentials file,
         ``lsms_library.config.s3_creds_path()`` (``$LSMS_S3_CREDS`` ->
         ``<config dir>/s3_creds``) -- the file ``DVCFileSystem`` is
         actually handed, so a user-config-only setup runs these tests.

    The in-tree ``lsms_library/countries/.dvc/s3_creds`` is NOT consulted
    (GH #1031).  ``DVCFileSystem`` never reads it (``local_tools._build_dvcfs``
    overrides ``credentialpath``), so a file there opened this gate on
    credentials the reader never sees; CI now writes (2), as a user has it.
    ``data_access._check_remote_access`` no longer counts it either (GH #1064,
    ruling 2026-12-21).

    ``s3_creds_path`` is loaded from ``lsms_library/config.py`` BY FILE, not
    imported: ``import lsms_library.config`` runs the package ``__init__``
    and its auth flow at collection time, which this check must not do.
    ``config.py`` imports nothing from the package, so the by-file load is
    the real resolver rather than a copy of it.

    Under ``LSMS_SKIP_AUTH=1`` on a fresh runner (the CI ``unit-tests``
    job) neither exists, so this still reflects CI's real state.
    Note that on a developer machine the auto-unlock writes (2) on the first
    ordinary import, so a checkout looks credential-free only until then.
    """
    if os.environ.get("AWS_ACCESS_KEY_ID") and os.environ.get("AWS_SECRET_ACCESS_KEY"):
        return True
    config = _lsms_config()
    if config is None:
        return False
    creds_file = config.s3_creds_path()
    try:
        return creds_file.exists() and "aws_access_key_id" in creds_file.read_text()
    except OSError:
        return False


def _lsms_config():
    """``lsms_library/config.py`` loaded by path (see ``aws_creds_available``).

    ``None`` when this file is not inside a checkout -- ``test_conftest_net``
    runs a COPY of it in a pytester tmp root, where neither the package nor
    any credential file exists, and that copy must see no credentials.
    """
    import importlib.util

    path = Path(__file__).parent.parent / "lsms_library" / "config.py"
    if not path.is_file():
        return None
    spec = importlib.util.spec_from_file_location("_conftest_lsms_config", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


requires_s3 = pytest.mark.skipif(
    not aws_creds_available(),
    reason="needs S3 credentials to build country data; the unit-tests job is "
           "deliberately data-free (see the data-tests job for the "
           "credentialed run)",
)

class UnmarkedS3TestWarning(UserWarning):
    """A data-dependent test skipped via the run-time net, not a mark.

    Emitted by ``pytest_runtest_makereport`` below.  Every instance names a
    test that should carry ``requires_s3`` (GH #907).
    """


_SKIP_REASON = (
    "needs S3 credentials to build country data; the unit-tests job is "
    "deliberately data-free (see the data-tests job for the credentialed run)"
)


_ROOT_KEYED_RECORD_CACHES = (
    ("lsms_library.derivations", "derivation_records"),
    ("lsms_library.derivations", "framework_records"),
    ("lsms_library.population", "population_records"),
    ("lsms_library.recall", "recall_records"),
    ("lsms_library.sampling", "sampling_records"),
)


def _clear_root_caches():
    paths = sys.modules.get("lsms_library.paths")
    if paths is None:       # not imported yet, so nothing is cached
        return
    for name in ("data_root", "countries_root"):
        clear = getattr(getattr(paths, name, None), "cache_clear", None)
        if clear is not None:
            clear()
    # Country-keyed loaders of a yml under countries_root().  They outlive a
    # repointed LSMS_COUNTRIES_ROOT the same way (#1503: a Niger registry read
    # from test_gh1091's fake tree failed test_gh823 with 17 KeyErrors, but only
    # when an xdist worker happened to run the two files in that order).
    for module, name in _ROOT_KEYED_RECORD_CACHES:
        clear = getattr(getattr(sys.modules.get(module), name, None), "cache_clear", None)
        if clear is not None:
            clear()


@pytest.fixture(autouse=True)
def _root_caches_do_not_cross_tests():
    """``data_root()`` and ``countries_root()`` are ``lru_cache``d, so neither
    outlives its environment unless something clears it.

    A test that ``monkeypatch.setenv``s ``LSMS_DATA_DIR`` and calls the library
    leaves its private path cached after the variable is restored; later tests
    on that xdist worker then read and write there, so they pass or fail with
    worker scheduling (``test_gh1447`` -> ``test_ethiopia_food_sources``, #1432).
    The reverse also bites: if the path was cached first, that ``setenv`` is
    silently ignored.  Autouse fixtures are set up first and torn down last, so
    this clears after a test's own ``monkeypatch`` has been undone.  The record
    loaders in ``_ROOT_KEYED_RECORD_CACHES`` go with them, because each reads a
    yml under ``countries_root()`` and is keyed by country alone.
    """
    _clear_root_caches()
    yield
    _clear_root_caches()


@pytest.fixture(autouse=True, scope="module")
def _build_keys_end_with_the_file():
    """Forget the memoized build keys when a test file ends (GH #2300).

    ``_build_registry`` computes a key once per process.  A file that computes
    one while a reader is replaced leaves a wrong key for every later file on
    its worker.  If another worker rewrites the same wave file between that
    worker's build and its read, the read refuses it (``_UnprovedScriptWave``).
    Being autouse, this is set up first and torn down last, after the file's
    own fixtures have put the readers back.  Once per file, not per test: a
    recomputed key costs time, and one file's tests share its replacements.
    """
    yield
    registry = sys.modules.get("lsms_library._build_registry")
    if registry is not None:
        registry.clear_caches()


@pytest.fixture(autouse=True)
def _pending_missing_code_reports_end_with_the_test():
    """Forget the missing-code reports a test left waiting for a write.

    A wave script run as ``__main__`` inside a test files its reports in
    ``missing_codes._PENDING``, for the parquet it is about to write.  Where the
    test replaces ``to_parquet``, nothing collects them, and the next parquet any
    later test on that worker writes for the same country is stamped with them:
    its warm read then has a ``missing_codes`` record that its cold read lacks
    (``test_gh2361`` -> ``test_gh1091``, on PR #2404).
    """
    yield
    codes = sys.modules.get("lsms_library.missing_codes")
    if codes is not None:
        codes._PENDING.clear()


@pytest.fixture
def site_q_detail(monkeypatch):
    """Row detail in Site Q's messages, for a test of that text (GH #2354)."""
    monkeypatch.setenv("LSMS_QUANTITY_DETAIL", "1")


@pytest.fixture
def fresh_process_fingerprints():
    """Align a worker's framework fingerprint inputs with a fresh child.

    Opt in where the test compares keys against a real subprocess. Another
    fixture on the same worker may have memoized a temporary framework reader
    or normalized source. Restoring the mocked callable is not enough to
    restore its cached fingerprint. ``_build_keys_end_with_the_file`` clears them
    between files, not between tests. Do not clear on every test or in library
    code: both sides here intend to measure the unmodified framework.
    """
    from lsms_library import _build_registry

    _build_registry.clear_caches()
    try:
        yield
    finally:
        _build_registry.clear_caches()


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "requires_s3: test needs S3 credentials to build real country data; "
        "skipped automatically in the data-free unit-tests job",
    )


def pytest_collection_modifyitems(config, items):
    """Skip ``@pytest.mark.requires_s3`` items when there are no credentials.

    This is the import-free half of the guard.  A test module declares
    ``pytestmark = pytest.mark.requires_s3`` and needs to import nothing from
    this file -- which matters because neither spelling of that import works
    here (see ``aws_creds_available``).
    """
    if aws_creds_available():
        return
    skip = pytest.mark.skip(reason=_SKIP_REASON)
    for item in items:
        if "requires_s3" in item.keywords:
            item.add_marker(skip)


def _mentions_missing_credentials(exc: BaseException | None) -> bool:
    """Whether *exc*, or anything it was raised from, is a missing-creds error.

    Walks ``__cause__`` / ``__context__`` because the failure usually surfaces
    wrapped: ``CalledProcessError`` from a ``make`` subprocess, or a test's own
    ``pytest.fail(...)`` re-raise.  The string check is the pragmatic half of
    that -- a test that catches ``NoCredentialsError`` and re-raises it as its
    own message (as `test_gh323_ethiopia_config.py` does, reporting it as a
    column-spelling problem) leaves nothing else to match on.
    """
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if type(exc).__name__ == "NoCredentialsError":
            return True
        if "NoCredentialsError" in str(exc) or "Unable to locate credentials" in str(exc):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):
    """Convert a missing-credentials failure into a skip, and ONLY that.

    Covers the ``setup`` phase too, because the common shape is a module-scoped
    fixture that builds a country -- so the error lands in fixture setup and
    every test in the module errors at once.
    """
    outcome = yield
    report = outcome.get_result()

    if report.outcome != "failed" or call.excinfo is None:
        return
    if aws_creds_available():
        return  # creds ARE present: a genuine failure, report it as one
    if not _mentions_missing_credentials(call.excinfo.value):
        return

    report.outcome = "skipped"
    report.longrepr = (
        str(item.path),
        item.location[1],
        "Skipped: no S3 credentials, so this test cannot build country data. "
        "Add `requires_s3` from tests/conftest.py to skip it explicitly.",
    )
    # The net is the EXPENSIVE skip path (GH #907): the test ran, reached
    # DVC -> S3 and waited out a network failure to arrive at a skip that a
    # `requires_s3` mark decides for free at collection time.  Say so in the
    # warnings summary, naming the test, so the list of unmarked files
    # cannot silently regrow.  Deliberately a warning and not a failure: the
    # net exists because four PRs in one day went red for environmental
    # reasons (#625/#641/#644/#632), and turning the net itself into a
    # failure would reinstate exactly that.
    # pytest's recorder wraps the whole runtest protocol, this hook included,
    # and applies the item's `filterwarnings` marks inside it -- so under a
    # `filterwarnings("error")` this warn would RAISE here and the net would
    # crash instead of converting.  The inner catch_warnings restores the
    # filters afterwards and, being non-recording, leaves pytest's outer
    # recorder in place, so the warning still reaches the summary.
    with warnings.catch_warnings():
        warnings.simplefilter("always", UnmarkedS3TestWarning)
        warnings.warn(
            f"{item.nodeid} reached a credential-less skip at RUN time; add "
            "`pytestmark = pytest.mark.requires_s3` (or mark the test) so it "
            "is skipped at collection time instead (GH #907)",
            UnmarkedS3TestWarning,
            stacklevel=1,
        )

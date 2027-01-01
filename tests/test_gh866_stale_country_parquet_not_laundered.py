"""GH #866 -- a STALE country parquet must not be handed back by ``make``.

``run_make_target(method_name, wave=None)`` runs ``make`` on
``<data_root>/<C>/var/<table>.parquet`` and returns the first candidate that
``exists()``.  With the target already on disk make has two ways to do nothing
and still exit 0 -- no rule for it, or a rule that mtime-skips -- and both were
read as a successful build.  ``try_script`` (the only caller of a country's
``_/<table>.py``) was never reached, the stale frame was served, and the
descent wrote it back stamped with the CURRENT expected hash.  That re-stamp is
what makes the defect permanent: every later read grades ``fresh``.

Reproduced before the fix: ``Nigeria/livestock`` 23,196 rows -> 5 rows served
and re-stamped with the correct hash.

Two tiers, as in ``test_gh809_hashless_country_parquet.py``: source guards that
cost nothing, then cache-gated delivered tests.
"""

import ast
import os
import shutil
from pathlib import Path

import pytest

from lsms_library.country import Country, JSON_CACHE_METHODS
from lsms_library.local_tools import (
    _atomic_write_table, data_root, read_parquet_cache_hash,
)

SRC = Path(Country.__module__.replace('.', '/') + '.py')
if not SRC.exists():                                  # installed, not in-tree
    import lsms_library.country as _c
    SRC = Path(_c.__file__)
SOURCE = SRC.read_text()


# --------------------------------------------------------------------------
# The live surface, measured per-target with `make -n` against a root where
# the target is absent.  BOTH forms are country-only -- the country fallback
# is reached only when no wave produced rows -- which is what keeps the
# removal away from the 13 Make rules that consume a var/ parquet as a
# PREREQUISITE (deleting Tanzania's rule-less `cluster_features.parquet` would
# brick that country's whole food chain).
# --------------------------------------------------------------------------
RULE_LESS = [                       # make: "... is up to date", exit 0
    ("Nigeria", "crop_production"),
    ("Nigeria", "livestock"),
    ("Nigeria", "people_last7days"),
    ("Nigeria", "plot_inputs"),
    ("Nigeria", "plot_labor"),
]
MTIME_SKIP = [                      # a rule exists; make judges it current
    ("Ethiopia", "nutrition"),
    ("EthiopiaRHS", "community_prices"),
    ("GhanaLSS", "nutrition"),
    ("Nigeria", "anthropometry"),
]
SURFACE = RULE_LESS + MTIME_SKIP


# ==========================================================================
# Tier 1 -- source guards
# ==========================================================================

def _load_from_waves_node():
    tree = ast.parse(SOURCE)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "load_from_waves":
            return node
    raise AssertionError("load_from_waves not found")


def test_load_from_waves_takes_the_flag_and_defaults_it_off():
    node = _load_from_waves_node()
    names = [a.arg for a in node.args.kwonlyargs]
    assert "evict_country_cache" in names, (
        "the eviction must be opt-in per call site, not inferred inside "
        "load_from_waves: LSMS_NO_CACHE skips the read gate entirely, so no "
        "freshness value is in scope there to key off."
    )
    default = node.args.kw_defaults[names.index("evict_country_cache")]
    assert isinstance(default, ast.Constant) and default.value is False, (
        "default must be False -- the JSON tier and the LSMS_BUILD_BACKEND=make "
        "routes call load_from_waves too and must never delete a var/ parquet."
    )


def _country_make_fallback(node):
    """Locate the live country call independently of its result tuple (#1748)."""
    calls = [call for call in ast.walk(node)
             if isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
             and call.func.id == "run_make_target"
             and ast.unparse(call) == "run_make_target(method_name, wave=None, _with_output=True)"]
    assert len(calls) == 1
    return calls[0]


def test_the_eviction_precedes_the_country_fallback():
    """Order is the whole fix.  After the call, make cannot report the target
    up to date and cannot mtime-skip it, because it is not there."""
    node = _load_from_waves_node()
    fallback = _country_make_fallback(node)
    # The owned script has a separate route. The eviction must guard this
    # Make call on the same path, immediately before the assignment.
    (guard,) = [prev for branch in node.body if isinstance(branch, ast.If)
                for prev, stmt in zip(branch.orelse, branch.orelse[1:])
                if isinstance(stmt, ast.Assign) and stmt.value is fallback]
    assert isinstance(guard, ast.If) and ast.unparse(guard.test) == "evict_country_cache"
    assert [ast.unparse(stmt) for stmt in guard.body] == [
        "self._evict_stale_country_cache(method_name)"]
    assert not guard.orelse


def test_exactly_the_country_tier_call_sites_pass_the_flag():
    """Pins the call-site table.  `load_dataframe_with_dvc` is the only place
    that has decided not to serve `var/<t>.parquet`; the JSON tier targets
    `_/<t>.json`, and LSMS_BUILD_BACKEND=make writes no L2-country parquet, so
    deleting one there would destroy a valid default-backend cache and
    replace it with nothing.  (GH #1039's no-builder route passes
    `country_builder=` on an existing line instead: it never asks the
    country fallback at all, so there is nothing to evict.)"""
    tree = ast.parse(SOURCE)
    ancestry = {child: parent for parent in ast.walk(tree)
                for child in ast.iter_child_nodes(parent)}

    def scope(call):
        names = []
        while call in ancestry:
            call = ancestry[call]
            if isinstance(call, ast.FunctionDef):
                names.append(call.name)
        return names

    def calls_to(name):
        return [node for node in ast.walk(tree)
                if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id == name]

    calls = calls_to("load_from_waves")
    passing = [call for call in calls
               if any(k.arg == "evict_country_cache" for k in call.keywords)]
    assert len(calls) == 4 and len(passing) == 2
    # Both ordinary routes now share one bridge. The legacy configured-stage
    # fallback is the only direct forwarder. Neither JSON nor non-DVC
    # routing can gain eviction authority.
    assert sorted(scope(call)[0] for call in passing) == [
        "load_dataframe_with_dvc", "load_ordinary_waves"]
    assert all("load_dataframe_with_dvc" in scope(call) for call in passing)
    # GH #1748 puts a coverage check after publication on both routes.
    for name in ("load_ordinary_waves", "finish_ordinary_waves"):
        assert [scope(call)[0] for call in calls_to(name)] == ["serve_ordinary_waves"]
    bridges = calls_to("serve_ordinary_waves")
    assert len(bridges) == 2
    assert all(scope(call)[0] == "load_dataframe_with_dvc" for call in bridges)
    assert sorted(ast.unparse(call) for call in bridges) == [
        "serve_ordinary_waves()", "serve_ordinary_waves(manual=True)"]
    json_backend = SOURCE.split(
        "if not use_dvc and method_name in JSON_CACHE_METHODS:", 1)[1].split("else:", 1)[0]
    assert "df = load_json_cache(method_name)" in json_backend
    assert "load_from_waves(" not in json_backend


def test_the_rebuild_failure_is_still_raised_not_swallowed():
    """Loud, not silent.  With the stale file gone, a country whose script is
    missing or broken now fails instead of serving stale data -- that is the
    intended outcome and must not be softened into an empty frame."""
    node = _load_from_waves_node()
    fallback = _country_make_fallback(node)
    terminal = node.body[-1]
    assert terminal.lineno > fallback.lineno
    assert ast.unparse(terminal) == "raise _rebuild_failure_error(self.name, method_name)"


@pytest.fixture
def private_helper_root(tmp_path):
    """Scope only synthetic helpers; the delivered poison test uses
    ``private_country_root`` (below), a warm COPY, so it never mutates the
    shared root either (GH #778).

    Reuse the before/finally discipline from the GH970 fixture (ledger #1003
    §§2–4). Restoring an environment variable does not clear its cached paths.
    """
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("LSMS_DATA_DIR", str(tmp_path))
        data_root.cache_clear()
        try:
            yield tmp_path
        finally:
            data_root.cache_clear()


def test_the_helper_never_deletes_a_json_tier_cache(private_helper_root):
    """`panel_ids.json` is a committed SOURCE (GH #914).  No JSON-tier caller
    passes the flag today, but reachability arguments are how #914 got broken
    once already -- so assert *never deletes*, not *never reached*."""
    victim = private_helper_root / "Uganda" / "var" / "panel_ids.parquet"
    victim.parent.mkdir(parents=True)
    victim.write_bytes(b"not really a parquet")
    for name in sorted(JSON_CACHE_METHODS):
        Country("Uganda")._evict_stale_country_cache(name)
    assert victim.exists(), "a JSON_CACHE_METHODS name must never be evicted here"


def test_the_helper_is_a_noop_on_an_absent_parquet(private_helper_root):
    Country("Uganda")._evict_stale_country_cache("livestock")   # must not raise


@pytest.mark.parametrize("exceptional_exit", [False, True], ids=["normal", "exception"])
def test_helper_root_preserves_other_root_and_restores_paths(tmp_path, monkeypatch,
                                                           exceptional_exit):
    """A cached B cannot be deleted by a helper in A or replaced at teardown."""
    root_a, root_b = tmp_path / "helper", tmp_path / "previous"
    root_a.mkdir()
    sentinel = root_b / "Uganda" / "var" / "livestock.parquet"
    sentinel.parent.mkdir(parents=True)
    sentinel.write_bytes(b"unrelated private sentinel, not survey data")
    monkeypatch.setenv("LSMS_DATA_DIR", str(root_b))
    data_root.cache_clear()
    assert data_root() == root_b
    assert data_root("Uganda") == root_b / "Uganda"

    # Drive the real fixture's lifetime so both sides of its teardown can be
    # observed. Its private MonkeyPatch restores B before these assertions.
    lifecycle = private_helper_root.__wrapped__(root_a)
    try:
        assert next(lifecycle) == root_a
        test_the_helper_is_a_noop_on_an_absent_parquet(root_a)
        assert sentinel.exists(), "helper in A deleted the previously cached B parquet"
        assert data_root() == root_a
        assert data_root("Uganda") == root_a / "Uganda"
        if exceptional_exit:
            with pytest.raises(RuntimeError, match="synthetic helper failure"):
                lifecycle.throw(RuntimeError("synthetic helper failure"))
        else:
            lifecycle.close()
        assert os.environ["LSMS_DATA_DIR"] == str(root_b)
        assert data_root() == root_b, "no-argument root survived fixture teardown"
        assert data_root("Uganda") == root_b / "Uganda", "country root survived teardown"
        assert sentinel.exists()
    finally:
        lifecycle.close()
        data_root.cache_clear()


# ==========================================================================
# Tier 2 -- delivered
# ==========================================================================

@pytest.fixture
def private_country_root(tmp_path):
    """A private ``LSMS_DATA_DIR`` holding a COPY of one country's warm cache.

    The poison test below writes a 5-row slice into ``var/<table>.parquet``.
    Done in the shared root, every other xdist worker that reads that cell raw
    or with ``assume_cache_fresh=True`` -- a different file, so
    ``--dist=loadfile`` does not separate them -- is served the poison
    (GH #778: Nigeria ``crop_production``, raw readers 12/315 wrong).  So copy
    the country's subtree into ``tmp_path``, symlink ``dvc-cache`` to the real
    blob store (L1 is read-only here), and flip the root with the same
    before/finally ``data_root.cache_clear()`` discipline as
    ``private_helper_root``.  Yields ``isolate(country, table) -> Path``, the
    private parquet, skipping before any copy if the shared cell is cold.
    """
    shared = data_root()
    root = tmp_path / "data"
    root.mkdir()
    with pytest.MonkeyPatch.context() as patch:
        def isolate(country: str, table: str) -> Path:
            src = shared / country / "var" / f"{table}.parquet"
            if not src.exists():
                pytest.skip(f"{country}/{table} not warm")
            blobs = shared / "dvc-cache"
            if blobs.exists() and not (root / "dvc-cache").exists():
                (root / "dvc-cache").symlink_to(blobs.resolve(), target_is_directory=True)
            shutil.copytree(shared / country, root / country)
            patch.setenv("LSMS_DATA_DIR", str(root))
            data_root.cache_clear()
            assert data_root() == root
            return root / country / "var" / f"{table}.parquet"
        try:
            yield isolate
        finally:
            patch.undo()
            data_root.cache_clear()
            shutil.rmtree(root, ignore_errors=True)


# nightly: four of Nigeria's five rule-less cells.  The eviction does not depend
# on the table, and all five go through one Makefile with no rule for the
# target.  Per pull request: one rule-less cell (Nigeria/crop_production) and
# all four mtime-skip cells, one per country Makefile that has such a rule.
POISONED_NIGHTLY = set(RULE_LESS[1:])


@pytest.mark.parametrize("country,table", [
    pytest.param(c, t, marks=pytest.mark.nightly) if (c, t) in POISONED_NIGHTLY else (c, t)
    for c, t in SURFACE], ids=[f"{c}/{t}" for c, t in SURFACE])
def test_a_poisoned_country_parquet_is_REBUILT_not_served(country, table,
                                                          private_country_root):
    """The repro, inverted.

    Poison the CONTENT as well as the hash, so a row count alone cannot pass:
    the assertion is that the frame served after the poisoning equals the
    frame served before it, which is only true if the country script actually
    re-ran.  Before the fix the poisoned 5-row frame came back and was
    re-stamped with the correct hash.
    """
    import pyarrow.parquet as pq

    p = private_country_root(country, table)

    ref = getattr(Country(country), table)()
    backup = p.with_suffix(".parquet.gh866bak")
    shutil.copyfile(p, backup)
    try:
        tbl = pq.read_table(str(p))
        md = dict(tbl.schema.metadata or {})
        md[b"lsms_cache_hash"] = b"BOGUSHASH866"
        _atomic_write_table(tbl.slice(0, 5).replace_schema_metadata(md), p)
        assert read_parquet_cache_hash(p) == "BOGUSHASH866"
        assert pq.read_table(str(p)).num_rows == min(5, tbl.num_rows)

        served = getattr(Country(country), table)()
        assert served.equals(ref), (
            "the poisoned frame was served (or a different one was): make "
            "handed back the file the gate refused instead of rebuilding"
        )

        stamped = read_parquet_cache_hash(p)
        assert stamped not in (None, "BOGUSHASH866"), (
            "the rebuild did not re-stamp -> every later read rebuilds forever"
        )
        again = getattr(Country(country), table)()
        assert again.equals(ref)
        assert read_parquet_cache_hash(p) == stamped, "hash churns between reads"
    finally:
        shutil.move(str(backup), str(p))


def test_a_wave_produced_table_is_never_evicted(monkeypatch, private_country_root):
    """Scoped by control flow, not by luck.

    `Togo/plot_features` is rule-less too, but its waves produce rows, so the
    country fallback -- and therefore the eviction -- is unreachable.  That is
    what keeps the removal away from the 13 Make rules that consume a var/
    parquet as a prerequisite.
    """
    private_country_root("Togo", "plot_features")

    evicted = []
    original = Country._evict_stale_country_cache

    def spy(self, method_name):
        evicted.append((self.name, method_name))
        return original(self, method_name)

    monkeypatch.setattr(Country, "_evict_stale_country_cache", spy)
    monkeypatch.setenv("LSMS_NO_CACHE", "1")          # force the descent
    Country("Togo").plot_features()
    assert ("Togo", "plot_features") not in evicted, (
        "a wave-produced table reached the country fallback -- the predicate "
        "that keeps this fix away from prerequisite parquets has broken"
    )

"""Red-tests for the build-path transform cache fingerprint (cache step 2).

Guards the two genuinely hard sub-problems behind
``lsms_library/_build_registry.py`` (see
``SkunkWorks/build_transform_cache_hash.org``):

- *resolution* -- the closure walk must not silently drop a referenced
  ``lsms_library`` object via the function-level-import (cycle-dodge) idiom;
- *serialization* -- no referenced constant may leak a ``0x`` identity address
  into the fingerprint (which would make it non-deterministic).

Plus drift (the tagged-entry-point set is pinned), determinism, per-table
scoping, the no-wrapper tag invariant, and that the fingerprint is actually
folded into both hash methods.
"""
import os
import re
import sys

import pytest

import lsms_library  # noqa: F401  (ensure package import side effects)
import lsms_library.country  # noqa: F401
import lsms_library.build_transforms  # noqa: F401
from lsms_library import _build_registry as R


EXPECTED_ENTRY_POINTS = {
    "lsms_library.build_transforms.food_acquired_to_canonical",
    "lsms_library.build_transforms._finalize_canonical_food_acquired",
    "lsms_library.build_transforms.fill_v_with_coord_bin",
    "lsms_library.build_transforms.apply_derived",
    # GH #323: stamps the constant `visit` (recall-occasion) level on the
    # single-recall waves of a country whose food_acquired index carries one.
    # food_acquired-scoped, like its sibling food_acquired_to_canonical.
    #
    # NOT tagged, deliberately: build_transforms.reduce_to_agreed /
    # .collapse_to_cluster_grain.  They are table-GENERIC, so the only honest
    # tag is the all-tables one -- which would fold them into every table's
    # fingerprint in every country and invalidate the whole library's cache on
    # any edit, for a helper most countries never call.  Their build-path code
    # is already versioned precisely by framework_imports_fingerprint, which
    # folds the import closure of each wave's _/ *.py (mapping.py included) --
    # i.e. of exactly the waves that call them.  See the CACHE NOTE in
    # build_transforms.py.
    "lsms_library.build_transforms.add_visit_level",
    "lsms_library.country._normalize_dataframe_index",
    "lsms_library.country.Wave.grab_data",
    # GH #871: SITE 2 (the household -> cluster projection) reached no
    # fingerprint before this tag; scoped to the one table it builds.
    "lsms_library.country.Wave.cluster_features",
    # GH #1078: the producer-dependent food compatibility route changes
    # cached content and must heal already-corrupt current-hash country food.
    "lsms_library.country.Wave.food_acquired",
    "lsms_library.country.Country._aggregate_wave_data",
    # GH1288: isolated child dispatch is not a static callable edge.
    "lsms_library.country.Country._materialize_make_yaml",
    "lsms_library.country.Country._materialize_make_other",
    "lsms_library.local_tools.df_data_grabber",
    # GH #1045: the build-time calendar parser, tagged for exactly the tables
    # that carry a calendar column (datetime_parse.CALENDAR_TABLES) and
    # excluded from recursion so grab_data does not fold it into every table.
    "lsms_library.datetime_parse.parse_datetime",
    "lsms_library.datetime_parse.assign_datetime",
    "lsms_library.datetime_parse.spec_source_vars",
    "lsms_library.datetime_parse.apply_datetime_specs",
    "lsms_library.datetime_parse.is_datetime_spec",
}


def _all_parts():
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    return parts


def test_entry_point_set_is_pinned():
    """Drift guard: a new/removed build-path tag must be a conscious change."""
    assert R.registered_entry_points() == EXPECTED_ENTRY_POINTS


def test_no_unresolved_build_imports():
    """Resolution red-test: every referenced function-level import resolves.

    This is the GH #514 class -- ``getattr(own_module, name)`` misses the
    ``from .feature import _ADDITIVE_MEASURE_COLUMNS`` cycle-dodge import.  If a
    future edit adds such an import and the AST walk can't resolve it, the
    closure would silently drop a build dependency -> stale cache.  Fail loudly.
    """
    unresolved = []
    for qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        fn = R._unwrap(fn)
        co = R._all_co_names(fn.__code__)   # nested scopes too (the #522-class fix)
        for name, obj in R._import_map(fn).items():
            if name in co and obj is None:
                unresolved.append(f"{qn} -> {name}")
    assert not unresolved, f"unresolved build imports (closure would drop them): {unresolved}"


def test_additive_measure_columns_is_in_the_closure():
    """The motivating symbol: reached via a function-level import, its VALUE
    (not just its name) must be folded in, so editing it invalidates."""
    joined = "\x1f".join(_all_parts())
    assert "_ADDITIVE_MEASURE_COLUMNS" in joined
    assert "country._ADDITIVE_MEASURE_COLUMNS=" in joined  # value serialized, not just referenced


def test_no_identity_address_leak():
    """Serialization red-test: a default repr of any referenced object embeds an
    identity address ('<X object at 0x..>' / '<function .. at 0x..>') and makes
    the fingerprint non-deterministic.  Match the identity-repr signature ' at
    0x' specifically -- a stray '0x' in a source string literal is deterministic
    source, not a runtime leak (and docstrings are stripped in _norm anyway)."""
    leaks = [p[:120] for p in _all_parts() if re.search(r"at 0x[0-9a-fA-F]+", p)]
    assert not leaks, f"identity-repr leak in fingerprint parts: {leaks}"


def test_orchestrator_versioned_but_read_path_is_not():
    """Round-6 fix: the build orchestrator _aggregate_wave_data bakes cross-wave
    alignment+concat (nested safe_concat_dataframe_dict) into the parquet, NOT
    re-applied on read, so it must be versioned.  But _finalize_result and its
    read-path subtree (kinship/spellings), re-applied on every read, must NOT be
    in the closure (else read-path edits over-invalidate the warm cache)."""
    seen, parts = set(), []
    for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    joined = "\x1f".join(parts)
    assert any("_aggregate_wave_data=" in p for p in parts), "orchestrator not versioned"
    assert "safe_concat_dataframe_dict" in joined, "nested cross-wave concat not folded"
    leaked = [q for q in seen if q.endswith("._finalize_result") or "_expand_kinship" in q
              or "enforce_canonical_spellings" in q or q.endswith("._join_v_from_sample")]
    assert not leaked, f"read-path transforms leaked into the build closure: {leaked}"


def test_self_method_build_calls_are_versioned():
    """Round-5 fix (GH #522): a build METHOD called on self from a tagged
    transform -- Wave.column_mapping / formatting_functions, which drive
    YAML-route extraction -- is resolved against the module's classes, not just
    module globals.  Their source must be folded; the hash MECHANISM methods
    (_input_hash, _table_cache_hash) must NOT (self-reference)."""
    seen, parts = set(), []
    for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    assert any("Wave.column_mapping=" in p for p in parts), "column_mapping not versioned"
    assert any("formatting_functions=" in p for p in parts), "formatting_functions not versioned"
    leaked_mech = [q for q in seen if q.endswith("._input_hash") or q.endswith("._table_cache_hash")
                   or "build_transforms_fingerprint" in q or "framework_imports_fingerprint" in q]
    assert not leaked_mech, f"hash mechanism leaked into the closure (self-reference): {leaked_mech}"


def test_fingerprint_is_deterministic():
    R.clear_caches()
    a = R.build_transforms_fingerprint("food_acquired")
    R.clear_caches()
    b = R.build_transforms_fingerprint("food_acquired")
    assert a == b


def test_per_table_scoping():
    """food_acquired folds in its food-specific tags; household_roster does
    not -- so their fingerprints differ."""
    fa = R.build_transforms_fingerprint("food_acquired")
    hr = R.build_transforms_fingerprint("household_roster")
    assert fa != hr


def test_tags_do_not_wrap():
    """@build_transform must return the function unchanged (no wrapper)."""
    assert lsms_library.build_transforms.apply_derived.__name__ == "apply_derived"
    assert lsms_library.build_transforms.food_acquired_to_canonical.__qualname__ == \
        "food_acquired_to_canonical"
    assert lsms_library.country._normalize_dataframe_index.__code__ is not None


def test_serialiser_rejects_unknown_types():
    """_ser must raise on an un-serialisable type rather than leak an identity
    repr (the else-reject branch)."""
    class Weird:
        pass
    with pytest.raises(TypeError):
        R._ser(Weird(), set(), [])


@pytest.mark.parametrize("country_name", ["Uganda"])
def test_fingerprint_is_wired_into_table_cache_hash(country_name, monkeypatch):
    """The country-level hash must fold in the build-transform fingerprint:
    perturbing the fingerprint (simulating a build-code edit) must change
    _table_cache_hash without any data/config change."""
    c = lsms_library.country.Country(country_name)
    waves = c.waves
    base = c._table_cache_hash("food_acquired", waves)
    if base is None:
        pytest.skip("table not introspectable for this country")
    monkeypatch.setattr(R, "build_transforms_fingerprint", lambda table=None: "PERTURBED")
    # country.py imported the name, so patch there too
    monkeypatch.setattr(lsms_library.country, "build_transforms_fingerprint",
                        lambda table=None: "PERTURBED")
    perturbed = c._table_cache_hash("food_acquired", waves)
    assert perturbed != base, "build-transform fingerprint is NOT folded into _table_cache_hash"


@pytest.mark.parametrize("country_name", ["Uganda"])
def test_fingerprint_is_wired_into_input_hash(country_name, monkeypatch):
    """Wave-level fold (red-team #5): perturbing the fingerprint must change
    Wave._input_hash, else a refactor could drop the wave-level fold and serve
    stale L2-wave parquets with every other test still green."""
    c = lsms_library.country.Country(country_name)
    w = c[c.waves[0]]
    base = w._input_hash("food_acquired")
    if base is None:
        pytest.skip("wave input hash not introspectable")
    monkeypatch.setattr(lsms_library.country, "build_transforms_fingerprint",
                        lambda table=None: "PERTURBED")
    assert w._input_hash("food_acquired") != base, \
        "build-transform fingerprint is NOT folded into Wave._input_hash"


def test_nested_scope_references_are_walked():
    """Red-team #1/#2 regression -- NON-VACUOUS: a name referenced ONLY inside a
    nested def must be ABSENT from the flat top-level co_names yet PRESENT in the
    recursive _all_co_names.  (round-2 caught the earlier version putting the
    sentinel in a comprehension iterable, which leaks into the enclosing
    co_names and made the test pass even with the co_consts recursion removed.)"""
    def outer():
        def inner():
            return _SENTINEL_NESTED_NAME()   # referenced ONLY in this nested def
        return inner
    flat = set(outer.__code__.co_names)
    assert "_SENTINEL_NESTED_NAME" not in flat, "test vacuous: name leaked into flat co_names"
    assert "_SENTINEL_NESTED_NAME" in R._all_co_names(outer.__code__), \
        "nested-scope name not captured -> co_consts recursion is broken (GH #522 reopens)"


def test_grab_data_body_is_versioned():
    """Round-2 fix: Wave.grab_data's inline content logic (check_adding_t, the
    >1e99 sentinel filter, the dfs merge) and map_index (the j->i swap) must be
    folded into the closure, else editing them serves a stale L2-wave parquet."""
    seen, parts = set(), []
    for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    joined = "\x1f".join(parts)
    assert "country.Wave.grab_data=" in joined, "grab_data body not versioned"
    assert any("map_index" in p for p in parts), "map_index (j->i swap) not versioned"


def test_cache_mechanism_is_excluded_but_to_parquet_is_not():
    """Round-2 fix: re-tagging grab_data must NOT drag the pure hash/freshness
    mechanism into the content fingerprint (self-referential over-invalidation)
    -- BUT to_parquet mutates content on write (astype/reset_index/replace), so
    it MUST stay versioned (excluding it would be a new under-invalidation)."""
    seen = set()
    for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        R._closure_parts(fn, seen)
    for prim in ("lsms_library.local_tools.cache_freshness",
                 "lsms_library.local_tools.source_fingerprint"):
        assert prim not in seen, f"pure hash primitive {prim} leaked into the content closure"
    assert "lsms_library.local_tools.to_parquet" in seen, \
        "to_parquet mutates content on write and MUST be versioned"


@pytest.mark.parametrize("country,table,helper", [
    # script route, framework helper imported by a wave script (2013-14):
    ("Malawi", "food_acquired", "get_categorical_mapping"),
    # script route, framework helper reached via a spec_from_file_location LOCAL
    # helper (Nigeria _age_helpers.py -> age_handler) -- round-4 finding:
    ("Nigeria", "household_roster", "age_handler"),
    # YAML route, framework helper reached via a df_edit hook in the country
    # module (Malawi interview_date -> melt_visit_intervals) -- round-4 finding:
    ("Malawi", "interview_date", "melt_visit_intervals"),
])
def test_dynamically_dispatched_framework_helpers_are_versioned(monkeypatch, country, table, helper):
    """GH #522, dynamic-dispatch routes (rounds 3-4): a framework content helper
    reached out-of-process / via a local helper module / via a df_edit hook must
    still invalidate its table's L2 hash when edited.  We fold the lsms_library
    closures of every build module in the wave + country _/ dirs, so perturbing
    the helper's source changes _table_cache_hash."""
    import inspect
    import lsms_library.local_tools as lt
    c = lsms_library.country.Country(country)
    base = c._table_cache_hash(table, c.waves)
    if base is None:
        pytest.skip(f"{country}.{table} not introspectable")
    target = inspect.unwrap(getattr(lt, helper))
    real = inspect.getsource
    try:
        with monkeypatch.context() as probe:
            probe.setattr(inspect, "getsource",
                          lambda o: real(o) + "\n_redteam_probe = 1\n" if o is target else real(o))
            R.clear_caches()  # _source/_norm must see the simulated edit
            after = c._table_cache_hash(table, c.waves)
            assert base != after, \
                f"editing framework helper {helper} did NOT invalidate {country}.{table} (#522 reopened)"
    finally:
        # Restore inspect.getsource before clearing its memoized probe output.
        # A subsequent warm subprocess computes the real, unmodified key.
        R.clear_caches()


@pytest.mark.parametrize("country_name", ["Nigeria", "Uganda"])
def test_local_helper_module_body_is_versioned(country_name, monkeypatch):
    """Round-7 fix (GH #522): a LOCAL helper module loaded by spec_from_file_location
    (e.g. _age_helpers.py: _clean_year / apply_age_handler bake DOB->Age into
    household_roster) must have its OWN body file-hashed.  framework_imports_fingerprint
    folds only its lsms_library-import closure (age_handler), not its own logic; the
    all-_/*.py file-hash closes that.  Perturb the helper's content hash -> table hash changes."""
    c = lsms_library.country.Country(country_name)
    helper = c.file_path / "_" / "_age_helpers.py"
    if not helper.exists():
        pytest.skip(f"no _age_helpers.py for {country_name}")
    base = c._table_cache_hash("household_roster", c.waves)
    if base is None:
        pytest.skip("household_roster not introspectable")
    real = lsms_library.country.cached_file_hash
    monkeypatch.setattr(lsms_library.country, "cached_file_hash",
                        lambda p, _r=real, _h=str(helper): ((_r(p) or "") + "X") if str(p) == _h else _r(p))
    assert c._table_cache_hash("household_roster", c.waves) != base, \
        f"{country_name} _age_helpers.py body not file-hashed -> editing it serves stale cache"


def test_local_data_file_build_input_is_versioned(monkeypatch):
    """Round-8 fix (GH #522): a .csv/.json data table in a _/ dir (Malawi
    ihs3_conversions.csv -> cfactor -> Quantity_kg, baked and not re-applied on
    read) must be content-hashed like the .py helper bodies."""
    c = lsms_library.country.Country("Malawi")
    csv = c.file_path / "2010-11" / "_" / "ihs3_conversions.csv"
    if not csv.exists():
        pytest.skip("no ihs3_conversions.csv")
    base = c._table_cache_hash("food_acquired", c.waves)
    if base is None:
        pytest.skip("food_acquired not introspectable")
    real = lsms_library.country.cached_file_hash
    monkeypatch.setattr(lsms_library.country, "cached_file_hash",
                        lambda p, _r=real, _h=str(csv): ((_r(p) or "") + "X") if str(p) == _h else _r(p))
    assert c._table_cache_hash("food_acquired", c.waves) != base, \
        "ihs3_conversions.csv not content-hashed -> editing it serves stale Quantity_kg"


def test_excluded_callables_are_write_or_hash_only():
    """Guard the _EXCLUDED_CALLABLES list: every excluded callable must be free
    of content-mutating ops, so the exclusion can never become a stale-cache."""
    import inspect
    from lsms_library import local_tools as lt
    mutators = ("astype(", "reset_index(", "set_index(", "rename(", "fillna(",
                "replace(", "dropna(", "groupby(", "merge(", "reindex(")
    # GH #1069: a FILESYSTEM call that shares a mutator's spelling.  The
    # pre-warm's one ``rename(`` moves a fetched blob into the L1 cache
    # (``tmp.rename(dst)``, a pathlib call).  Every occurrence must keep that
    # exact spelling, so a DataFrame ``.rename(`` added later still fails.
    filesystem_only = {
        "lsms_library.local_tools._warm_dvc_cache_for_feature": ("rename(", "tmp.rename(dst)"),
    }
    for qn in R._EXCLUDED_CALLABLES:
        if ".local_tools." not in qn:
            continue  # country hash methods are excluded for self-reference, not content
        fn = getattr(lt, qn.rsplit(".", 1)[1], None)
        assert fn is not None, f"excluded callable {qn} not found"
        src = inspect.getsource(inspect.unwrap(fn))
        allowed = filesystem_only.get(qn)
        if allowed is not None:
            op, spelling = allowed
            assert src.count(op) == src.count(spelling) > 0, \
                f"excluded {qn}: every {op!r} must be the filesystem call {spelling!r}"
            src = src.replace(spelling, "")
        bad = [m for m in mutators if m in src]
        assert not bad, f"excluded {qn} contains content-mutating ops {bad} -> unsafe to exclude"


# ---------------------------------------------------------------------------
# GH #1045 r1 F3: the WAVE-tier stamp replay is reporting, like the gate
# ---------------------------------------------------------------------------

def test_editing_the_wave_stamp_replay_moves_no_hash(monkeypatch):
    """``country._replay_wave_stamp`` replays a wave parquet's grain and date
    stamps at every wave-tier read; it writes nothing a build serves.  Before
    the exclusion a no-op edit to it alone moved every hash (measured on the
    whole corpus: btf 39/39, ``_table_cache_hash`` 549/549, ``_input_hash``
    2,109/2,139).  Structural and measured, as for the #908 gate above;
    positive control ``_union_waves``."""
    qn = "lsms_library.country._replay_wave_stamp"
    assert qn in R._EXCLUDED_CALLABLES
    R.clear_caches()
    leaked = [p.split("=")[0] for p in _all_parts() if p.split("=")[0] == qn]
    assert not leaked, f"wave-stamp replay leaked into the build fingerprint: {leaked}"

    btf0, tch0 = _gate_probe_hashes()
    _probe_edit(monkeypatch, lsms_library.country._replay_wave_stamp)
    btf1, tch1 = _gate_probe_hashes()
    moved_btf = [t for t in btf0 if btf0[t] != btf1[t]]
    moved_tch = [k for k in tch0 if tch0[k] != tch1[k]]
    assert not moved_btf and not moved_tch, (
        f"editing _replay_wave_stamp moved {len(moved_btf)}/{len(btf0)} fingerprints "
        f"and {len(moved_tch)}/{len(tch0)} table hashes: {moved_btf} {moved_tch[:5]}")

    monkeypatch.undo()
    _probe_edit(monkeypatch, lsms_library.country.Country._union_waves)
    btf2, _tch2 = _gate_probe_hashes()
    assert any(btf0[t] != btf2[t] for t in btf0), \
        "positive control failed: the probe cannot see an edit to a closure callable"
    monkeypatch.undo()
    R.clear_caches()


def test_df_data_grabber_is_versioned():
    """Red-team #6 positive-coverage: the core extraction transform's SOURCE
    must be a folded closure part (so editing it invalidates)."""
    seen, parts = set(), []
    for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    joined = "\x1f".join(parts)
    assert "local_tools.df_data_grabber=" in joined, \
        "df_data_grabber not folded into the closure -> extraction edits would not invalidate"


def test_no_absolute_path_or_dunder_leak():
    """Red-team #3: __file__ resolves to the package's ABSOLUTE path; folding it
    as a constant makes the hash machine/install-dependent.  Assert the package's
    absolute path never appears in any part, and no dunder name=value constant
    leaks.  (AST *source* dumps legitimately contain the literal string
    'lsms_library' -- that is source, not a runtime path, so we match the real
    absolute install path instead.)"""
    seen, parts = set(), []
    for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    pkg_abs = os.path.dirname(lsms_library.__file__)        # /.../lsms_library (runtime, machine-specific)
    def module_dunder(part):
        owner, _, name = part.partition("=")[0].rpartition(".")
        return owner in sys.modules and re.fullmatch(r"__\w+__", name) is not None

    bad = [p[:120] for p in parts if pkg_abs in p or module_dunder(p)]
    assert not bad, f"absolute-path / dunder constant leak: {bad}"


def test_fingerprint_stable_across_pythonhashseed():
    """Red-team #7: set/dict ordering must not depend on PYTHONHASHSEED.  Compute
    the fingerprint in two subprocesses with different seeds and compare."""
    import os
    import subprocess
    import sys
    code = ("import lsms_library.country, lsms_library.build_transforms, lsms_library.local_tools;"
            "from lsms_library import _build_registry as R;"
            "print(R.build_transforms_fingerprint('food_acquired'))")
    outs = []
    for seed in ("0", "1"):
        env = dict(os.environ, PYTHONHASHSEED=seed)
        r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env)
        assert r.returncode == 0, r.stderr
        outs.append(r.stdout.strip())
    assert outs[0] == outs[1], f"fingerprint depends on PYTHONHASHSEED: {outs}"


# ---------------------------------------------------------------------------
# GH #850: transformations.py is READ-PATH and must stay out of every
# fingerprint
# ---------------------------------------------------------------------------

def test_no_transformations_symbol_reaches_any_fingerprint():
    """The derived food tables (and ``harvest_kg``) must cost no rebuild.

    ``food_quantities`` / ``food_prices`` are derived at RUNTIME from
    ``food_acquired`` (``Country._FOOD_DERIVED``) and are never written to a
    parquet, and ``harvest_kg`` is applied to ``crop_production`` at analysis
    time rather than stored as a column.  So an edit to the kg inference --
    ``conversion_to_kgs``, ``_get_kg_factors``, ``food_kg_factors``, or the
    metric VOCABULARY that seeds them -- changes what a user is served
    without invalidating anything they have cached.

    That is a load-bearing property, not a happy accident: GH #850 moved the
    corpus's kilograms substantially and shipped with no re-warm on the
    strength of it.  This test is the assertion form of
    ``slurm_logs/gh850_design/probe_hash_reach.py``, so a future refactor
    that quietly moves a derived transform onto the build path goes red here
    instead of silently serving stale numbers from every warm parquet in the
    corpus.

    Scoped to the CLOSURE, which is what the fingerprint hashes -- not to
    imports: ``transformations`` may be imported by build-path code (it is,
    for ``validate_acquisition_source``) as long as no kg-inference symbol is
    reachable from a tagged entry point.

    It is a statement about ``build_transforms_fingerprint`` ONLY.  A country
    whose ``_/*.py`` imports a kg-inference transform folds it through
    ``framework_imports_fingerprint`` instead, and a kg edit re-warms that
    whole country: GhanaLSS, Uganda and Ethiopia, whose ``nutrition.py``
    scripts read the kilogram ladder at build time (GH #1509, "Make the
    dependency visible"; ``test_gh1509_build_time_food_api_dependency.py``).
    """
    seen = set()
    for _qn, (fn, _tables) in sorted(R._BUILD_TRANSFORMS.items()):
        R._closure_parts(fn, seen)
    kg_symbols = {
        "lsms_library.transformations.conversion_to_kgs",
        "lsms_library.transformations._get_kg_factors",
        "lsms_library.transformations._seeded_kg_factors",
        "lsms_library.transformations.food_kg_factors",
        "lsms_library.transformations._apply_kg_conversion",
        "lsms_library.transformations._parse_explicit_metric",
        "lsms_library.transformations.food_quantities_from_acquired",
        "lsms_library.transformations.food_prices_from_acquired",
        "lsms_library.transformations.harvest_kg",
        "lsms_library.transformations.harvest_kg_factors",
        "lsms_library.transformations._kg_factor_series",
        "lsms_library.transformations.KNOWN_METRIC",
        "lsms_library.transformations._EXPLICIT_METRIC_PATTERNS",
        "lsms_library.transformations.FOOD_KG_MIN_BASELINE",
        "lsms_library.transformations.FOOD_KG_TIGHT_TOLERANCE",
        # GH #1450: the size pool behind both inferred rungs is read-path too.
        "lsms_library.transformations._UNIT_SIZE_WORDS",
        "lsms_library.transformations._unit_size_base",
        "lsms_library.transformations._size_pooled_frame",
        "lsms_library.transformations._inferred_kg_rungs",
        # GH #1254: analysis-time wave pooling must not rebuild native caches.
        "lsms_library.transformations.median_price_valuation",
    }
    joined = "\x1f".join(_all_parts())
    reached = sorted(s for s in kg_symbols if s in seen)
    named = sorted(s for s in kg_symbols if s.rsplit('.', 1)[-1] + "=" in joined)
    assert not reached, (
        f"kg-inference symbols reached a build fingerprint: {reached}.  "
        f"If this is deliberate, the derived food tables are now cached and "
        f"every kg change needs a corpus re-warm -- say so explicitly.")
    assert not named, f"kg-inference constants serialised into a fingerprint: {named}"


@pytest.mark.parametrize('pattern', [r'kg\b', rb'kg\b'])
def test_pattern_serialization_is_stable_and_sensitive(pattern):
    """GH #780: matching text, flags and str/bytes identity are build inputs."""
    plain = R._ser(re.compile(pattern), set(), [])
    re.purge()
    assert R._ser(re.compile(pattern), set(), []) == plain
    assert R._ser(re.compile(pattern, re.I), set(), []) != plain
    other = pattern.replace(b'kg', b'lb') if isinstance(pattern, bytes) else pattern.replace('kg', 'lb')
    assert R._ser(re.compile(other), set(), []) != plain
    # ASCII avoids the default UNICODE flag obscuring this type distinction.
    assert R._ser(re.compile('kg', re.A), set(), []) != R._ser(re.compile(b'kg', re.A), set(), [])
    assert ' at 0x' not in plain
    assert plain in R._ser({'nested': [re.compile(pattern)]}, set(), [])


def test_standalone_pattern_is_in_closure(monkeypatch):
    """Serialization alone misses patterns not nested inside a container."""
    import sys
    module = sys.modules[__name__]
    monkeypatch.setattr(module, '_GH780_PATTERN', re.compile('kg'), raising=False)

    def uses_pattern(value):
        return _GH780_PATTERN.search(value)

    before = R._closure_parts(uses_pattern, set())
    assert any('._GH780_PATTERN=' in part for part in before)
    monkeypatch.setattr(module, '_GH780_PATTERN', re.compile('kg', re.I))
    assert R._closure_parts(uses_pattern, set()) != before


# GH1218: nullable types are actual build constants after empty-only enforcement.
@pytest.mark.parametrize('factory', ['BooleanDtype', 'Int64Dtype', 'Float64Dtype', 'StringDtype'])
def test_nullable_dtype_serialization_is_stable_and_nested(factory):
    import pandas as pd

    make = getattr(pd, factory)
    value = make()
    encoded = R._ser(value, set(), [])
    assert encoded == R._ser(make(), set(), [])
    assert factory in encoded and ' at 0x' not in encoded
    assert encoded in R._ser({'declared': [value]}, set(), [])
    assert encoded != R._ser(value.name, set(), [])


def test_string_dtype_storage_and_missing_semantics_are_distinct():
    import pandas as pd

    encodings = {}
    for storage in ('python', 'pyarrow'):
        for missing_name, missing in (('NA', pd.NA), ('NaN', float('nan'))):
            value = pd.StringDtype(storage=storage, na_value=missing)
            encoded = R._ser(value, set(), [])
            encodings[storage, missing_name] = encoded
            assert encoded == R._ser(pd.StringDtype(storage=storage, na_value=missing), set(), [])
    assert len(set(encodings.values())) == 4


@pytest.mark.parametrize('before_spec,after_spec', [
    ('BooleanDtype', 'Int64Dtype'),
    ('Int64Dtype', 'Float64Dtype'),
    ('Float64Dtype', 'BooleanDtype'),
    ('string-python-NA', 'string-pyarrow-NA'),
    ('string-python-NA', 'string-python-NaN'),
])
def test_standalone_nullable_dtype_changes_reach_closure(monkeypatch, before_spec, after_spec):
    import sys
    import pandas as pd

    def make(spec):
        if spec.startswith('string-'):
            _, storage, missing = spec.split('-')
            return pd.StringDtype(storage=storage, na_value=pd.NA if missing == 'NA' else float('nan'))
        return getattr(pd, spec)()

    module = sys.modules[__name__]
    monkeypatch.setattr(module, '_GH1218_DTYPE', make(before_spec), raising=False)

    def uses_dtype():
        return _GH1218_DTYPE

    before = R._closure_parts(uses_dtype, set())
    assert any('._GH1218_DTYPE=' in part for part in before)
    monkeypatch.setattr(module, '_GH1218_DTYPE', make(after_spec))
    assert R._closure_parts(uses_dtype, set()) != before


# The READ-path dtype code PR #1221 pulled into every closure through
# ``_empty_declared_frame`` (measured on 326b6e3de against 60aa81e9e).
_EMPTY_FRAME_READ_PATH = (
    "lsms_library.country._empty_declared_frame",
    "lsms_library.country._enforce_declared_dtypes",
    "lsms_library.country._coerce_datetime_column",
    "lsms_library.country._to_datetime_mixed",
    "lsms_library.country._coerce_to_boolean",
    "lsms_library.country._SCHEME_DTYPE_MAP",
    "lsms_library.country._SCHEME_SKIP_KEYS",
    "lsms_library.country._STR_TO_BOOL",
    "lsms_library.country._YEAR_LAST_DATE",
)


def test_empty_constructor_dtype_code_is_not_in_any_build_closure(monkeypatch):
    """GH #1218 / PR #1221 follow-up: the constructed empty frame is served,
    never written, so neither it nor the read-path dtype code it calls may
    reach a build fingerprint.  Until the exclusion they did, and every hash
    depended on ``mode.string_storage`` (through ``_SCHEME_DTYPE_MAP``'s
    ``StringDtype``) and on the text of the read-time date cast.

    Structural (no part names any of them, from any entry point), then
    measured: re-typing a ``_SCHEME_DTYPE_MAP`` entry, or a no-op edit to the
    helper or to ``_coerce_datetime_column``, moves no fingerprint."""
    import pandas as pd
    from lsms_library import country

    # The build code still reaches it (else the checks below pass vacuously).
    import inspect
    assert "_empty_declared_frame(" in inspect.getsource(
        country.Country._aggregate_wave_data)
    R.clear_caches()
    try:
        names = {p.split('=', 1)[0] for p in _all_parts()}
        leaked = sorted(names & set(_EMPTY_FRAME_READ_PATH))
        assert not leaked, f"read-path dtype code leaked into the build closure: {leaked}"
        assert "lsms_library.country._empty_declared_frame" in R._EXCLUDED_CALLABLES
        tables = sorted({t for _q, (_f, ts) in R._BUILD_TRANSFORMS.items() for t in ts}
                        | {'household_roster', 'interview_date', 'plot_inputs'})
        before = {t: R.build_transforms_fingerprint(t) for t in tables + [None]}
        with monkeypatch.context() as patch:
            patch.setitem(country._SCHEME_DTYPE_MAP, 'bool', pd.Int64Dtype())
            patch.setitem(country._SCHEME_DTYPE_MAP, 'str',
                          pd.StringDtype(storage='python'))
            R.clear_caches()
            assert {t: R.build_transforms_fingerprint(t) for t in before} == before
        for target in (country._empty_declared_frame, country._coerce_datetime_column):
            with monkeypatch.context() as patch:
                real = inspect.getsource
                patch.setattr(inspect, "getsource",
                              lambda o, _t=target, _r=real: _r(o) + "\n_redteam_probe = 1\n"
                              if inspect.unwrap(o) is _t else _r(o))
                R.clear_caches()
                assert {t: R.build_transforms_fingerprint(t) for t in before} == before, \
                    target.__name__
    finally:
        R.clear_caches()


def test_hashes_do_not_depend_on_pandas_string_storage(tmp_path):
    """GH #1218 / PR #1221 follow-up, in fresh processes: the fingerprint and
    three small countries' ``_table_cache_hash`` values are identical with
    ``mode.string_storage`` set to ``'python'`` BEFORE the library is imported
    (``_SCHEME_DTYPE_MAP`` snapshots ``pd.StringDtype()`` at import) and left at
    its default.  On 326b6e3de every hash moved."""
    import json
    import subprocess
    import sys

    code = """
import json, os, sys, warnings
import pandas as pd
if sys.argv[1] != 'default':
    pd.set_option('mode.string_storage', sys.argv[1])
import lsms_library
from lsms_library import _build_registry as R
from lsms_library.country import Country, _SCHEME_DTYPE_MAP
warnings.simplefilter('ignore')
out = {'storage': _SCHEME_DTYPE_MAP['str'].storage, 'file': lsms_library.__file__,
       'btf': {str(t): R.build_transforms_fingerprint(t)
               for t in (None, 'household_roster', 'interview_date', 'plot_inputs')},
       'tch': {}}
for name in ('Kosovo', 'Guyana', 'Tajikistan'):
    c = Country(name, preload_panel_ids=False)
    for t in sorted(c.data_scheme)[:3]:
        out['tch'][name + '/' + t] = c._table_cache_hash(t, c.waves)
print(json.dumps(out))
"""
    env = dict(os.environ, LSMS_DATA_DIR=str(tmp_path / 'data'))
    results = {}
    for storage in ('default', 'python'):
        proc = subprocess.run([sys.executable, '-B', '-c', code, storage],
                              capture_output=True, text=True, env=env)
        assert proc.returncode == 0, proc.stderr[-2000:]
        results[storage] = json.loads(proc.stdout.strip().splitlines()[-1])
    pkg = os.path.dirname(lsms_library.__file__)
    for r in results.values():
        assert os.path.dirname(r['file']) == pkg, r['file']
    # The option took effect, so the comparison below can fail.
    assert results['python']['storage'] == 'python'
    assert results['default']['storage'] != 'python', results['default']['storage']
    assert len(results['default']['tch']) >= 3
    assert results['python']['btf'] == results['default']['btf']
    assert results['python']['tch'] == results['default']['tch']


@pytest.mark.parametrize('factory', ['Int32Dtype', 'Float32Dtype', 'CategoricalDtype'])
def test_nullable_dtype_serialiser_rejects_other_families(factory):
    import pandas as pd

    with pytest.raises(TypeError, match='un-serialisable type'):
        R._ser(getattr(pd, factory)(), set(), [])


def test_nullable_dtype_serialiser_rejects_custom_subclasses(monkeypatch):
    import sys
    import pandas as pd

    class CustomStringDtype(pd.StringDtype):
        pass

    value = CustomStringDtype(storage='python')
    with pytest.raises(TypeError, match='CustomStringDtype'):
        R._ser(value, set(), [])
    monkeypatch.setattr(sys.modules[__name__], '_GH1218_CUSTOM_DTYPE', value, raising=False)

    def uses_custom_dtype():
        return _GH1218_CUSTOM_DTYPE

    with pytest.raises(TypeError, match='CustomStringDtype'):
        R._closure_parts(uses_custom_dtype, set())


def test_nullable_dtype_serialization_stable_across_hashseeds(tmp_path):
    import json
    import subprocess
    import sys
    import time

    code = """
import json, os, sys, time
from pathlib import Path
boot = dict(pid=os.getpid(), ppid=os.getppid(), time_ns=time.time_ns(),
            cwd=os.getcwd(), executable=sys.executable, prefix=sys.prefix,
            maps={kind: Path('/proc/self/'+kind+'_map').read_text()
                  if Path('/proc/self/'+kind+'_map').exists() else None
                  for kind in ('uid', 'gid')})
Path(sys.argv[1]).write_text(json.dumps(boot))
import pandas as pd
from lsms_library import _build_registry as R
values = [pd.BooleanDtype(), pd.Int64Dtype(), pd.Float64Dtype()] + [
    pd.StringDtype(storage=s, na_value=n) for s in ('python', 'pyarrow')
    for n in (pd.NA, float('nan'))]
print(R._ser({'nested': values}, set(), []))
"""
    outputs = []
    records = []
    for seed in ('0', '1'):
        boot_path = tmp_path / ('hashseed-'+seed+'-boot.json')
        command = [sys.executable, '-B', '-c', code, str(boot_path)]
        before = time.time_ns()
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   text=True, env=dict(os.environ, PYTHONHASHSEED=seed))
        stdout, stderr = process.communicate()
        after = time.time_ns()
        boot = json.loads(boot_path.read_text()) if boot_path.exists() else None
        records.append(dict(seed=seed, parent_pid=os.getpid(), child_pid=process.pid,
                            before_Popen_ns=before, after_wait_ns=after, command=command,
                            returncode=process.returncode, stdout=stdout, stderr=stderr,
                            original_child_boot=boot))
        (tmp_path / 'dtype-hashseed-process-records.json').write_text(json.dumps(records))
        assert process.returncode == 0, stderr
        assert boot['pid'] == process.pid and boot['ppid'] == os.getpid()
        assert before <= boot['time_ns'] <= after
        outputs.append(stdout.strip())
    assert outputs[0] == outputs[1] and ' at 0x' not in outputs[0]


def test_country_framework_closures_are_serializable():
    """The real Ghana nutrition closure failed on its metric pattern tuple."""
    from lsms_library.paths import countries_root
    checked = {}
    for root in sorted(countries_root().iterdir()):
        if not (root / '_' / 'data_scheme.yml').exists():
            continue
        paths = tuple(sorted(str(p) for p in (root / '_').glob('*.py')))
        checked[root.name] = R.framework_imports_fingerprint(paths)
    assert checked['GhanaLSS'], 'Ghana nutrition must contribute a framework fingerprint'


@pytest.mark.parametrize('gate', ['wave', 'country'])
def test_framework_fingerprint_failure_warns_and_degrades(monkeypatch, gate):
    """Both existing best-effort gates retain a hash and expose lost protection."""
    c = lsms_library.country.Country('GhanaLSS')
    w = c[c.waves[0]]

    def fail(paths):
        raise TypeError('GH780 unsupported build constant')

    monkeypatch.setattr(lsms_library.country, 'framework_imports_fingerprint', fail)
    with pytest.warns(RuntimeWarning, match='Framework import fingerprint unavailable.*GhanaLSS.*cache invalidation is degraded.*GH780'):
        result = (w._input_hash('household_roster') if gate == 'wave' else
                  c._table_cache_hash('household_roster', c.waves))
    assert isinstance(result, str) and len(result) == 64


def test_ghana_framework_fingerprint_stable_across_pythonhashseed():
    """The repaired real closure, including its pattern tuple, is reproducible."""
    import subprocess
    import sys
    code = (
        "from lsms_library import _build_registry as R;"
        "from lsms_library.paths import countries_root;"
        "p=countries_root()/'GhanaLSS'/'_';"
        "print(R.framework_imports_fingerprint(tuple(sorted(str(f) for f in p.glob('*.py')))))"
    )
    outputs = []
    for seed in ('0', '1'):
        result = subprocess.run([sys.executable, '-c', code], capture_output=True,
                                text=True, env=dict(os.environ, PYTHONHASHSEED=seed))
        assert result.returncode == 0, result.stderr
        outputs.append(result.stdout.strip())
    assert len(outputs[0]) == 64 and outputs[0] == outputs[1]


@pytest.mark.parametrize('gate', ['wave', 'country'])
def test_framework_fingerprint_failure_respects_strict_warnings(monkeypatch, gate):
    """Caller-selected warnings-as-errors overrides the normal partial hash."""
    import warnings
    c = lsms_library.country.Country('GhanaLSS')
    w = c[c.waves[0]]

    def fail(paths):
        raise TypeError('GH780 unsupported build constant')

    monkeypatch.setattr(lsms_library.country, 'framework_imports_fingerprint', fail)
    with warnings.catch_warnings():
        warnings.simplefilter('error', RuntimeWarning)
        if gate == 'wave':
            with pytest.raises(RuntimeWarning, match='Framework import fingerprint unavailable'):
                w._input_hash('household_roster')
        else:
            # Country hashing already catches all errors and returns None.
            assert c._table_cache_hash('household_roster', c.waves) is None


# ---------------------------------------------------------------------------
# GH #908: the L2-country READ GATE is mechanism, not content
# ---------------------------------------------------------------------------

# ~35 (country, table) cells across seven countries and both build paths.
_GATE_PROBE_CELLS = [
    (c, t)
    for c in ("Albania", "Uganda", "Nigeria", "Malawi", "GhanaLSS", "Niger", "Tanzania")
    for t in ("household_roster", "sample", "food_acquired", "cluster_features", "housing")
]


def _gate_probe_hashes():
    import warnings as _w
    R.clear_caches()
    btf = {t: R.build_transforms_fingerprint(t)
           for t in sorted({t for _q, (_f, ts) in R._BUILD_TRANSFORMS.items() for t in (ts or ())}
                           | {t for _c, t in _GATE_PROBE_CELLS})}
    tch = {}
    with _w.catch_warnings():
        _w.simplefilter("ignore")
        for c, t in _GATE_PROBE_CELLS:
            co = lsms_library.country.Country(c, preload_panel_ids=False)
            if t in co.data_scheme:
                tch[(c, t)] = co._table_cache_hash(t, co.waves)
    return btf, tch


def _probe_edit(monkeypatch, target):
    import inspect
    real = inspect.getsource
    monkeypatch.setattr(inspect, "getsource",
                        lambda o: real(o) + "\n_redteam_probe = 1\n"
                        if inspect.unwrap(o) is target else real(o))


def test_l2_country_read_gate_is_not_folded_into_any_build_fingerprint():
    """GH #908, structurally: no fingerprint part is the read gate's source.

    Until #908 the gate was closure text inside the tagged
    ``_aggregate_wave_data``, so a logic edit to it moved every table's
    fingerprint.  Asserted structurally (as the null_read_audit pin is) so it
    keeps its meaning after any legitimate hash change elsewhere."""
    qn = "lsms_library.country.Country._read_l2_country_cache"
    assert qn in R._EXCLUDED_CALLABLES
    leaked = [p.split("=")[0] for p in _all_parts() if p.split("=")[0] == qn]
    assert not leaked, f"read gate leaked into the build fingerprint: {leaked}"


def test_editing_the_read_gate_moves_no_hash(monkeypatch):
    """GH #908, measured: a no-op edit to the extracted gate moves 0 of the
    ``build_transforms_fingerprint`` values and 0 of ~35 probed
    ``Country._table_cache_hash`` values.  Positive control: the identical
    probe on ``Country._union_waves`` -- kept in the closure on purpose, its
    order is the build's cross-wave concat order -- DOES move them, so the
    probe is capable of detecting a leak."""
    btf0, tch0 = _gate_probe_hashes()
    assert len(tch0) >= 30, f"probe too small: {len(tch0)} cells"

    _probe_edit(monkeypatch, lsms_library.country.Country._read_l2_country_cache)
    btf1, tch1 = _gate_probe_hashes()
    moved_btf = [t for t in btf0 if btf0[t] != btf1[t]]
    moved_tch = [k for k in tch0 if tch0[k] != tch1[k]]
    assert not moved_btf and not moved_tch, (
        f"editing the read gate moved {len(moved_btf)}/{len(btf0)} fingerprints "
        f"and {len(moved_tch)}/{len(tch0)} table hashes: {moved_btf} {moved_tch[:5]}")

    monkeypatch.undo()
    _probe_edit(monkeypatch, lsms_library.country.Country._union_waves)
    btf2, tch2 = _gate_probe_hashes()
    assert any(btf0[t] != btf2[t] for t in btf0), \
        "positive control failed: the probe cannot see an edit to a closure callable"
    assert all(tch0[k] != tch2[k] for k in tch0 if tch0[k] is not None)
    monkeypatch.undo()
    R.clear_caches()


# ---------------------------------------------------------------------------
# GH #1040: the WAVE-tier read gates are mechanism too
# ---------------------------------------------------------------------------

_WAVE_GATES = (
    "lsms_library.country.Wave._read_l2_wave_cache",       # YAML-path L2-wave read
    "lsms_library.country.Wave._fresh_script_parquet",     # script-path candidate check
    "lsms_library.country.Country._wave_file_is_current",  # shared-folder launch stamp
    "lsms_library.country.Country._read_assumed_fresh_cache",  # assume_cache_fresh serve
)


def _gate_fn(qn):
    obj = lsms_library
    for part in qn.split(".")[1:]:
        obj = getattr(obj, part)
    return obj


def test_wave_read_gates_are_not_folded_into_any_build_fingerprint():
    """GH #1040, structurally: each wave-tier gate is excluded and is no
    fingerprint part, and the build code still CALLS it (an excluded helper
    nothing reaches would pass the first two checks vacuously)."""
    import inspect
    names = {p.split("=")[0] for p in _all_parts()}
    for qn in _WAVE_GATES:
        assert qn in R._EXCLUDED_CALLABLES, qn
        assert qn not in names, f"wave read gate leaked into the build fingerprint: {qn}"
    grab = inspect.getsource(lsms_library.country.Wave.grab_data)
    assert "self._read_l2_wave_cache(" in grab and "self._fresh_script_parquet(" in grab
    # GH #1748 checks the stamp here, after the eviction lock is shared.
    # A sibling visit's legacy fallback checks the same gate directly.
    gate = inspect.getsource(lsms_library.country.Wave._fresh_script_parquet)
    assert "self.country._wave_file_is_current(" in gate
    agg = inspect.getsource(lsms_library.country.Country._aggregate_wave_data)
    assert "self._read_assumed_fresh_cache(" in agg
    assert "self._wave_file_is_current(" in agg


def test_editing_a_wave_read_gate_moves_no_hash(monkeypatch):
    """GH #1040, measured: a no-op edit to EACH wave-tier gate moves 0 of the
    ``build_transforms_fingerprint`` values and 0 of ~35 probed
    ``Country._table_cache_hash`` values.

    Positive control: the identical edit to ``Wave._script_parquet_candidates``
    -- which stays fingerprinted (it decides which paths are candidates) and
    is reached exactly as the two Wave gates are, through ``self.<method>``
    resolution from the tagged ``grab_data`` -- DOES move them.  So a gate
    whose exclusion entry named the wrong qualname would be seen to leak."""
    btf0, tch0 = _gate_probe_hashes()
    assert len(tch0) >= 30, f"probe too small: {len(tch0)} cells"

    for qn in _WAVE_GATES:
        _probe_edit(monkeypatch, _gate_fn(qn))
        btf1, tch1 = _gate_probe_hashes()
        moved_btf = [t for t in btf0 if btf0[t] != btf1[t]]
        moved_tch = [k for k in tch0 if tch0[k] != tch1[k]]
        assert not moved_btf and not moved_tch, (
            f"editing {qn} moved {len(moved_btf)}/{len(btf0)} fingerprints "
            f"and {len(moved_tch)}/{len(tch0)} table hashes: {moved_btf} {moved_tch[:5]}")
        monkeypatch.undo()

    _probe_edit(monkeypatch, lsms_library.country.Wave._script_parquet_candidates)
    btf2, tch2 = _gate_probe_hashes()
    assert any(btf0[t] != btf2[t] for t in btf0), \
        "positive control failed: the probe cannot see an edit to a Wave method"
    assert all(tch0[k] != tch2[k] for k in tch0 if tch0[k] is not None)
    monkeypatch.undo()
    R.clear_caches()


# ---------------------------------------------------------------------------
# GH #1069 (ruling R12 a): the rest of the cache MECHANISM is excluded too
# ---------------------------------------------------------------------------

_MECHANISM = (
    "lsms_library.country.Country._evict_hashless_wave_caches",
    "lsms_library.country.Country._evict_stale_country_cache",
    "lsms_library.country._replay_grain_audit",
    "lsms_library.local_tools._warm_dvc_cache_for_feature",
    "lsms_library.local_tools.read_parquet_cache_waves",
    "lsms_library.local_tools._dvc_cache_path",
)

# Callables the walk reached ONLY through the mechanism above, so excluding it
# also drops them.  Each is mechanism in its own right; a content callee here
# would be an under-invalidation, which is what this pin exists to catch.
# Measured empty at ledger sweep-cache-20261220 §7.1; GH #1748 split the wave
# eviction and gave it the build lock.
_MECHANISM_ONLY_CALLEES = {
    "lsms_library.country.Country._delete_hashless_wave_caches",
    "lsms_library.country._build_lock",
}


def _closure_names(excluded):
    import unittest.mock as _mock
    with _mock.patch.object(R, "_EXCLUDED_CALLABLES", frozenset(excluded)):
        R.clear_caches()
        try:
            seen = set()
            for _qn, (fn, _t) in R._BUILD_TRANSFORMS.items():
                R._closure_parts(fn, seen)
        finally:
            R.clear_caches()
    return seen


def test_cache_mechanism_callables_are_reached_and_excluded():
    """GH #1069, structurally.  Without the exclusion the build walk reaches
    every one of the six (so the pin is not vacuous); with it, none is a
    closure member, and the only other names it loses are the pinned
    mechanism-only callees -- no content callee leaves the fingerprint."""
    for qn in _MECHANISM:
        assert qn in R._EXCLUDED_CALLABLES, qn
    with_exclusion = _closure_names(R._EXCLUDED_CALLABLES)
    without = _closure_names(R._EXCLUDED_CALLABLES - set(_MECHANISM))
    assert set(_MECHANISM) <= without, sorted(set(_MECHANISM) - without)
    assert not set(_MECHANISM) & with_exclusion
    dropped = without - with_exclusion - set(_MECHANISM)
    assert dropped == set(_MECHANISM_ONLY_CALLEES), sorted(dropped ^ set(_MECHANISM_ONLY_CALLEES))
    for shared in ("lsms_library.local_tools.get_dataframe",
                   "lsms_library.local_tools.to_parquet",
                   "lsms_library.local_tools.df_data_grabber"):
        assert shared in with_exclusion, f"content callee {shared} left the fingerprint"


def test_editing_a_cache_mechanism_callable_moves_no_hash(monkeypatch):
    """GH #1069, measured: a no-op edit to EACH of the six moves 0 of the
    ``build_transforms_fingerprint`` values and 0 of ~35 probed
    ``Country._table_cache_hash`` values.  Before the exclusion each moved all
    of them (issue body, 2026-11-27: 556 Country / 2,293 Wave keys apiece).
    Positive control ``Country._union_waves``, kept in the closure on purpose."""
    btf0, tch0 = _gate_probe_hashes()
    assert len(tch0) >= 30, f"probe too small: {len(tch0)} cells"

    for qn in _MECHANISM:
        _probe_edit(monkeypatch, _gate_fn(qn))
        btf1, tch1 = _gate_probe_hashes()
        moved_btf = [t for t in btf0 if btf0[t] != btf1[t]]
        moved_tch = [k for k in tch0 if tch0[k] != tch1[k]]
        assert not moved_btf and not moved_tch, (
            f"editing {qn} moved {len(moved_btf)}/{len(btf0)} fingerprints "
            f"and {len(moved_tch)}/{len(tch0)} table hashes: {moved_btf} {moved_tch[:5]}")
        monkeypatch.undo()

    _probe_edit(monkeypatch, lsms_library.country.Country._union_waves)
    btf2, tch2 = _gate_probe_hashes()
    assert any(btf0[t] != btf2[t] for t in btf0), \
        "positive control failed: the probe cannot see an edit to a closure callable"
    assert all(tch0[k] != tch2[k] for k in tch0 if tch0[k] is not None)
    monkeypatch.undo()
    R.clear_caches()


# ---------------------------------------------------------------------------
# G9 Q2 (DECISIONS.org, 2026-12-20): reviewed Make digests are not content
# ---------------------------------------------------------------------------

_MAKE_DIGESTS = (
    "_MALI_CROP_MAKE_DIGEST", "_MALI_CROP_MAKE_SCRIPT_DIGESTS",
    "_ETHIOPIA_CROP_MAKE_DIGEST", "_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS",
    "_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST", "_NIGER_CROP_MAKE_DIGEST",
)
# The (country, table) each digest gates, and the Makefile it pins.
_DIGEST_OWNERS = (("Mali", "crop_production"), ("Ethiopia", "crop_production"),
                  ("Malawi", "cluster_features"), ("Niger", "crop_production"))


def _renewed(value):
    """A renewal: the value a reviewer would write after a Makefile edit."""
    if isinstance(value, dict):
        return {**value, "2099-00": "0" * 64}
    return value[:-1] + ("1" if value[-1] == "0" else "0")


def _digest_probe_hashes():
    import warnings as _w
    from pathlib import Path
    R.clear_caches()
    btf = {str(t): R.build_transforms_fingerprint(t)
           for t in (None, "crop_production", "cluster_features", "sample")}
    tch, wave, fw = {}, {}, {}
    with _w.catch_warnings():
        _w.simplefilter("ignore")
        for c, t in _DIGEST_OWNERS:
            co = lsms_library.country.Country(c, preload_panel_ids=False)
            for table in (t, "sample"):
                tch[(c, table)] = co._table_cache_hash(table, co.waves)
            for w in co.waves:
                wave[(c, w, t)] = co[w]._input_hash(t)
            fw[c] = R.framework_imports_fingerprint(
                tuple(sorted(str(p) for p in Path(co.file_path, "_").glob("*.py"))))
    return {"btf": btf, "table": tch, "wave": wave, "fwimp": fw}


def test_renewing_a_reviewed_make_digest_moves_no_hash(monkeypatch):
    """G9 Q2, measured.  At base ``04325397a`` renewing any of the five
    Mali / Ethiopia / Malawi digests moved every probed fingerprint scope and
    184 of 184 table keys in eight countries (the EHCVM-A renewal of
    ``_MALI_CROP_MAKE_DIGEST`` moved 559 of 559).  None decides a cached byte
    (``_build_registry._EXCLUDED_CONSTANTS``), so a renewal now moves no
    fingerprint and none of its owner's table, wave or framework keys.

    Two controls keep this from passing vacuously: with its name lifted out of
    ``_EXCLUDED_CONSTANTS`` each of the five DOES move ``btf`` again (the walk
    still reaches it), and the Makefile each one pins IS in its owner's key,
    so the edit that forces a renewal still invalidates the owner."""
    from pathlib import Path
    base = _digest_probe_hashes()
    for name in _MAKE_DIGESTS:
        assert name in R._EXCLUDED_CONSTANTS, name
        monkeypatch.setattr(lsms_library.country, name,
                            _renewed(getattr(lsms_library.country, name)))
        after = _digest_probe_hashes()
        moved = {kind: [k for k in base[kind] if base[kind][k] != after[kind][k]]
                 for kind in base}
        assert not any(moved.values()), f"renewing {name} moved {moved}"
        if name != "_NIGER_CROP_MAKE_DIGEST":   # in no closure even unexcluded
            monkeypatch.setattr(R, "_EXCLUDED_CONSTANTS", R._EXCLUDED_CONSTANTS - {name})
            lifted = _digest_probe_hashes()
            assert lifted["btf"]["None"] != base["btf"]["None"], \
                f"control failed: the walk no longer reaches {name}; the pin is vacuous"
        monkeypatch.undo()

    real = lsms_library.country.cached_file_hash
    for c, t in _DIGEST_OWNERS[:3]:
        mk = lsms_library.country.Country(c, preload_panel_ids=False).file_path / "_" / "Makefile"
        monkeypatch.setattr(lsms_library.country, "cached_file_hash",
                            lambda p, _r=real, _m=mk: ((_r(p) or "") + "X") if Path(p) == _m else _r(p))
        co = lsms_library.country.Country(c, preload_panel_ids=False)
        assert co._table_cache_hash(t, co.waves) != base["table"][(c, t)], \
            f"{c}/_/Makefile is not in {c}.{t}'s key: a renewal's cause would not invalidate"
        monkeypatch.undo()
    R.clear_caches()


# ---------------------------------------------------------------------------
# GH #2079 (DECISIONS.org 0b, 2026-12-20): the script-wave launch stamp
# ---------------------------------------------------------------------------

_WAVE_STAMP_HELPERS = (
    "lsms_library.country._script_wave_key",
    "lsms_library.country._wave_stamp_json",
    "lsms_library.country._launch_wave_stamp",
    "lsms_library.country._stamp_child_env",
    "lsms_library.country._wave_stamp_refusal",
    "lsms_library.country._refuse_unbuildable_wave",
    "lsms_library.country._require_wave_stamp",
    "lsms_library.local_tools._wave_stamp_for",
)
# Reached only through the excluded script read gate, even unexcluded.
_WAVE_STAMP_GATE_ONLY = {"lsms_library.country._refuse_unbuildable_wave"}


def test_wave_launch_stamp_is_reached_and_excluded():
    """GH #2079, structurally: the build walk reaches the stamp helpers
    (``grab_data``, ``load_from_waves``' ``build_env`` and ``to_parquet``
    call them), none is a closure member once excluded, and excluding them
    drops no other callable.  ``_WAVE_STAMP_SESSION``, a per-process random
    token, is an excluded constant: folded, no key would outlive its process."""
    assert "_WAVE_STAMP_SESSION" in R._EXCLUDED_CONSTANTS
    for qn in _WAVE_STAMP_HELPERS:
        assert qn in R._EXCLUDED_CALLABLES, qn
    with_exclusion = _closure_names(R._EXCLUDED_CALLABLES)
    without = _closure_names(R._EXCLUDED_CALLABLES - set(_WAVE_STAMP_HELPERS))
    reached = set(_WAVE_STAMP_HELPERS) - _WAVE_STAMP_GATE_ONLY
    assert reached <= without, sorted(reached - without)
    assert not set(_WAVE_STAMP_HELPERS) & with_exclusion
    # GH #1748: the launch also takes the build lock, which names one file.
    assert (without - with_exclusion - set(_WAVE_STAMP_HELPERS)
            == {"lsms_library.country._build_lock"})


def test_editing_the_wave_launch_stamp_moves_no_hash(monkeypatch):
    """GH #2079, measured: a no-op edit to each stamp helper moves no
    fingerprint and no probed table hash (corpus probe: 0 of 559 / 2,345 /
    45 / 38, ledger sweep-cache-20261220 section 7.3).  The stamp needs no
    hash of its own: an edit that changes what it says makes old stamps
    disagree, which refuses and rebuilds them.  Positive control
    ``Country._union_waves``."""
    import inspect
    btf0, tch0 = _gate_probe_hashes()
    for qn in _WAVE_STAMP_HELPERS:
        _probe_edit(monkeypatch, inspect.unwrap(_gate_fn(qn)))
        btf1, tch1 = _gate_probe_hashes()
        moved = ([t for t in btf0 if btf0[t] != btf1[t]]
                 + [k for k in tch0 if tch0[k] != tch1[k]])
        assert not moved, f"editing {qn} moved {moved[:5]}"
        monkeypatch.undo()
    _probe_edit(monkeypatch, lsms_library.country.Country._union_waves)
    btf2, _tch2 = _gate_probe_hashes()
    assert any(btf0[t] != btf2[t] for t in btf0), "positive control failed"
    monkeypatch.undo()
    R.clear_caches()

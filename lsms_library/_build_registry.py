#!/usr/bin/env python3
"""Build-path transform registry + content fingerprint (L2 cache, step 2).

A *leaf* module: it imports nothing from the ``lsms_library`` package, so any
module may import it without re-introducing an import cycle.

``@build_transform`` tags a function whose output is baked into the cached L2
parquet -- a *build-path* transform.  ``build_transforms_fingerprint(table)``
returns a content hash of the transitive ``lsms_library`` closure of every
tagged function relevant to ``table``: the function's (AST-normalised) source,
plus the source of the ``lsms_library``-owned callables it reaches and the
module-level constants it reads.  Folded into ``Country._table_cache_hash`` and
``Wave._input_hash``, this versions build-path *code* -- closing the GH #522
blind spot -- without invalidating the warm cache on read-path edits.

Design + rationale: ``SkunkWorks/build_transform_cache_hash.org`` (rev 4).

Two genuinely hard sub-problems, each with a red-test in
``tests/test_build_transform_hash.py``:

- *resolution* -- ``co_names`` is a flat list of bare strings;
  ``getattr(own_module, name)`` misses the function-level
  ``from .mod import name`` cycle-dodge idiom (GH #514's
  ``_ADDITIVE_MEASURE_COLUMNS``, ``grab_data``'s ``apply_derived``).  The AST
  ``ImportFrom`` walk in :func:`_import_map` closes that; the drift guard fails
  on any unresolved reference.
- *serialization* -- a default ``repr`` of a referenced object would embed a
  ``0x`` identity address and make the fingerprint non-deterministic.
  :func:`_ser` is an explicit type-dispatch with an else-*reject*; a red-test
  asserts no `` at 0x`` identity repr appears in any fingerprint part.

Resolution coverage (hardened over seven red-team rounds): module globals,
function-level / cycle-dodge imports, NESTED code objects (comprehensions /
lambdas / inner defs), callables held in constant containers, ``self.<method>``
build calls resolved against the module's classes, and the build ORCHESTRATOR
``Country._aggregate_wave_data`` (its nested ``safe_concat`` cross-wave concat).
The out-of-process SCRIPT route is covered in two complementary layers by the
hash methods themselves (``Wave._input_hash`` / ``Country._table_cache_hash``):
they (1) file-hash EVERY ``_/*.py`` build module's own body -- so a local helper
loaded by ``spec_from_file_location`` (Nigeria ``_age_helpers.py``) or a
``df_edit`` hook is versioned -- and (2) call ``framework_imports_fingerprint``
to fold the ``lsms_library``-import closures those modules reach.

KNOWN RESIDUAL (accepted): a framework build helper reached by purely STRING-
KEYED dynamic dispatch -- ``getattr(some_module, runtime_string)()`` /
``importlib.import_module(runtime_string)`` where the name is not a static
literal -- cannot be resolved statically and is NOT folded.  This is the same
residual the v0.8.0 design accepts; it is backstopped by the manual
``LSMS_CACHE_SCHEMA`` lever (folded into ``Wave._input_hash`` /
``Country._table_cache_hash``), which a maintainer bumps on such an edit, plus
``LSMS_NO_CACHE`` / ``cache clear`` / the ``make`` backend.
"""
from __future__ import annotations

import ast
import functools
import hashlib
import importlib
import inspect
import math
import re
import sys
import textwrap
import types
from typing import Callable

from pandas import BooleanDtype, Float64Dtype, Int64Dtype, NA, StringDtype

# qualname -> (callable, tables).  ``tables == ()`` means "every table".
_BUILD_TRANSFORMS: dict[str, tuple[Callable, tuple]] = {}


def build_transform(*, tables=None):
    """Mark a function as a build-path entry point.

    ``tables`` scopes which per-table fingerprints fold it in; ``None`` / empty
    means every table.  Returns the function **unchanged** (a tag, not a
    wrapper) so binding and call semantics are byte-for-byte identical.
    """
    def deco(fn):
        _BUILD_TRANSFORMS[f"{fn.__module__}.{fn.__qualname__}"] = (fn, tuple(tables or ()))
        return fn
    return deco


def registered_entry_points() -> frozenset:
    """Qualnames of every ``@build_transform``-tagged function (drift guard)."""
    return frozenset(_BUILD_TRANSFORMS)


# Modules excluded from the closure recursion: data ACCESS (DVC / S3 fetch +
# credentials) and path/location code.  Neither transforms parquet *content* --
# the source bytes are already versioned by the DVC sidecar md5
# (source_fingerprint) and the config by the per-table hashes -- so descending
# into them is pure over-invalidation (an S3-credential or path-layout edit
# would needlessly rebuild every cache).  Transform code in local_tools
# (df_data_grabber, format_id, get_dataframe, ...) is NOT excluded.  Keep this
# set tiny and access-only; a transform must never live here.
_EXCLUDED_MODULES = frozenset({"lsms_library.data_access", "lsms_library.paths"})


def _is_ours(obj) -> bool:
    m = getattr(obj, "__module__", "") or ""
    return m.startswith("lsms_library") and m not in _EXCLUDED_MODULES


# Cache/hash MECHANISM callables: they compute or compare the embedded cache
# hash and never touch DataFrame CONTENT.  Excluded per-callable so folding them
# does not make the content fingerprint self-referential -- editing the cache
# layer would otherwise rebuild every cache, and the Wave._input_hash /
# Country._table_cache_hash methods would recurse into the fingerprint machinery
# itself (they CALL build_transforms_fingerprint).  This lets us re-tag
# Wave.grab_data (body IS a content transform: check_adding_t, the >1e99
# sentinel filter, the dfs merge, map_index) and resolve self.<method> build
# calls (column_mapping, formatting_functions) without dragging the cache in.
# DELIBERATELY NOT excluded: to_parquet -- it mutates content on write
# (astype/reset_index/set_index/replace), so it is genuine build-path code.
# The local_tools entries were verified write/hash-only.
_EXCLUDED_CALLABLES = frozenset({
    "lsms_library.local_tools.cache_freshness",
    "lsms_library.local_tools.read_parquet_cache_hash",
    "lsms_library.local_tools.stamp_parquet_hash",
    "lsms_library.local_tools.source_fingerprint",
    "lsms_library.local_tools.cached_file_hash",
    "lsms_library.country.Wave._input_hash",          # the hash mechanism itself
    "lsms_library.country.Country._table_cache_hash",  # (would self-reference)
    "lsms_library.country.Country._own_table_cache_hash",  # (same own-input hash)
    # The L2-country READ GATE (GH #908): grades the stored hash, checks the
    # #891 coverage manifest and, on a hit, reads + row-selects the parquet an
    # EARLIER build wrote.  It decides whether to serve; it writes nothing and
    # determines no byte of any build output.  It was closure text inside the
    # tagged _aggregate_wave_data until #908, so the exclusions above were
    # defeated by where their caller lived and every gate edit cold-rebuilt
    # the corpus.  Pinned by tests/test_build_transform_hash.py::
    # test_l2_country_read_gate_is_not_folded_into_any_build_fingerprint.
    "lsms_library.country.Country._read_l2_country_cache",
    "lsms_library.country.Country._report_rebuild",
    # The WAVE-tier read gates (GH #1040), the same argument one tier down:
    # the YAML-path L2-wave read and the script-path candidate check (both
    # closure text inside the tagged Wave.grab_data until #1040), and the
    # assume_cache_fresh serve (inside _aggregate_wave_data).  Each grades or
    # selects a parquet an EARLIER build wrote; none determines a byte of
    # what a build writes.  Which paths are candidates stays fingerprinted
    # (Wave._script_parquet_candidates, called from grab_data).  Pinned by
    # tests/test_build_transform_hash.py::
    # test_editing_a_wave_read_gate_moves_no_hash.
    "lsms_library.country.Wave._read_l2_wave_cache",
    # The reading of LSMS_NO_CACHE (GH #1455).  It decides whether a parquet is
    # read or written, and a no-cache build writes the same bytes of data as an
    # ordinary one, so it determines no byte of content.
    "lsms_library.country._no_cache",
    "lsms_library.country.Wave._fresh_script_parquet",
    # GH #1748: the shared-folder gate also runs directly from the legacy
    # fallback in _aggregate_wave_data. It checks a file's eligibility for
    # reuse. Decoding and assembling the admitted rows stay fingerprinted.
    "lsms_library.country.Country._wave_file_is_current",
    "lsms_library.country.Country._read_assumed_fresh_cache",
    # GH #1829 (ruling 2026-12-01, option B): the proven-empty visit route.
    # It runs before and around the unchanged orchestrator, never inside it:
    # it decides whether a request whose every visit's own wave script wrote
    # zero rows for it is answered with a marked constructed empty that no
    # writer stores, and otherwise hands that script's retained file (a path,
    # never a decoded frame) to the script-path read gate above, where
    # grab_data decodes it.  The slice, index normalisation and finalizer it
    # applies are the builder's own, still fingerprinted at their build-path
    # call sites.  None of these is reached
    # by the walk today (they are called from Country.__getattr__ and the
    # excluded _fresh_script_parquet); listed so a future call from build
    # code cannot fold the route into every hash.
    "lsms_library.country.Country._serve_with_proven_empty_visits",
    "lsms_library.country.Country._proven_visit_candidates",
    "lsms_library.country.Country._wave_target_has_rule",
    "lsms_library.country.Country._servable_cached_waves",
    "lsms_library.country.Country._prove_empty_visits",
    "lsms_library.country.Country._finish_proven_empty",
    "lsms_library.country._handed_wave_output",
    "lsms_library.country._publish_copy_exclusively",
    # GH #1944: Niger's ECVMA-only plot_features answer, called from that
    # route.  Listed for the same reason.
    "lsms_library.country.Country._niger_ecvma_plot_features_answer",
    # GH #675: the degraded-build record.  Filing a drop, grading a stamped
    # parquet at either read gate, probing whether a dropped source is readable
    # now, and the warning are all MECHANISM -- they decide whether to serve
    # and what metadata to stamp, never a byte of frame content.  Reached from
    # the tagged grab_data / _aggregate_wave_data; without these entries every
    # later edit to the mechanism would cold-rebuild the corpus.  (The probe
    # calls get_dataframe; excluding it keeps the walk from descending.)
    "lsms_library.local_tools.read_parquet_build_drops",
    # The fast-tier probe seam and the build-time drop classifier (675 follow-
    # up): availability checks and metadata, never frame content.
    "lsms_library.local_tools.source_tier",
    "lsms_library.local_tools.source_fetchable_fast",
    "lsms_library.country._drop_record",
    "lsms_library.country._file_wave_drops",
    "lsms_library.country._optional_scheme_columns",
    "lsms_library.country._drop_missing",
    "lsms_library.country._describe_missing",
    "lsms_library.country._file_build_drop",
    "lsms_library.country._forget_wave_build_drops",
    "lsms_library.country._wave_build_drops",
    "lsms_library.country._stampable_build_drops",
    "lsms_library.country._degraded_drops",
    "lsms_library.country._mark_degraded_written",
    "lsms_library.country._probe_source",
    "lsms_library.country._degraded_cache_verdict",
    "lsms_library.country._warn_degraded_serve",
    "lsms_library.country._replay_build_drops",
    # _finalize_result is READ-path: re-applied on every read AFTER the cache,
    # so an edit surfaces regardless of cache freshness.  It is reached from the
    # tagged orchestrator _aggregate_wave_data; excluding it keeps the build
    # fingerprint from over-invalidating on read-path edits (kinship/spellings).
    "lsms_library.country.Country._finalize_result",
    # Its derivations pointer (GH #2182): attrs only, and it reads the
    # dependency through the API, which is graded and built on its own.
    "lsms_library.country._point_at_upstream_derivations",
    # Two post-build GUARDS reached from _aggregate_wave_data after the parquet
    # is already written: _assert_built_required_columns raises or returns
    # None, _is_script_path is a pure path probe deciding whether the former
    # runs (GH #479, #808).  Neither changes a byte of any parquet, so an
    # edit to either must not cold-rebuild the corpus -- the #808 predicate
    # fix would otherwise have moved every table's hash a second time.
    "lsms_library.country.Country._assert_built_required_columns",
    "lsms_library.country.Country._is_script_path",
    # GH #1039: the make-backend ROUTING predicate -- does the country level
    # have a rule or script for this table, or must it be built from its
    # waves?  It SELECTS a builder and determines no byte of any hashed
    # parquet: on the from-waves route the wave frames, and the L2-wave
    # parquets `grab_data` writes and hash-stamps, are byte-for-byte what the
    # default backend builds (that code is fingerprinted where it lives), and
    # the make backend writes no L2-country parquet.  Without this entry a
    # re-worded log line in it would move every table's hash.
    "lsms_library.country.Country._has_country_builder",
    # Its uncached body since the per-instance memo of completed answers
    # (GH #1218 / PR #1221 follow-up); reached only through the predicate,
    # listed so a future direct call from build code cannot fold the probe
    # into every hash.
    "lsms_library.country.Country._probe_country_builder",
    # GH #381 / #1516: this established availability/failure-routing handler
    # now has a direct build-path caller. It chooses a route, never parquet
    # content; handler edits must remain outside content fingerprints. The
    # calling orchestrator stays versioned. Revisit if the handler shapes data.
    "lsms_library.country.Country._legacy_can_build",
    # The wave-script RUNNER (GH #968): make if installed, else the wave
    # script directly.  It decides which program executes the script, not
    # what the script writes -- the script text and the country _/Makefile
    # are already in Wave._input_hash.  Without this entry every edit to the
    # invocation (the #964 as_posix fix, the #968 fallback) moved every
    # table's hash.  Pinned by tests/test_windows_portability.py.
    "lsms_library.country._build_wave_script_target",
    # GH #1218 / PR #1221: the constructed EMPTY answer -- the 0-row,
    # declared-shape frame served for a request whose waves all lack the table
    # (GH #1039/#1099).  It determines no byte a cache holds, and that is
    # ENFORCED, not incidental, by the marker guard (#1221 follow-up): it
    # marks its output (country._CONSTRUCTED_EMPTY_ATTR), and every cache
    # write of a load_from_waves result skips a marked 0-row frame.  Without
    # it, the two absence checks of one default-backend request (top of
    # load_dataframe_with_dvc, then inside load_from_waves) could disagree --
    # the make -n probe answers True on OSError/timeout -- and True-then-False
    # wrote the frame to var/ with the union coverage manifest: review repro,
    # Iraq `shocks`, 8,812 rows of 2012 served as 0 after one empty 2006-07
    # request.  Country._has_country_builder memoises COMPLETED probe answers
    # only; a faulted probe's fail-safe True is not stored (a stored one
    # served a rule-less var/ under the make backend for the instance's
    # lifetime), so one request can still see True then False and the guard
    # is what makes that harmless.  Pinned by
    # tests/test_gh1039_make_backend_no_country_rule.py (the race tests).
    # PR #1221 made the helper apply declared dtypes, which pulled the READ-
    # path dtype code (_enforce_declared_dtypes, _coerce_datetime_column,
    # _to_datetime_mixed, _coerce_to_boolean, _SCHEME_DTYPE_MAP and their
    # constants) into every table's closure: every hash then depended on
    # pandas' `mode.string_storage` option (through the StringDtype in
    # _SCHEME_DTYPE_MAP), and any edit to the read-time date cast cold-
    # rebuilt the corpus.  Excluded for the reason _finalize_result is.
    # Pinned by tests/test_build_transform_hash.py::
    # test_empty_constructor_dtype_code_is_not_in_any_build_closure.
    "lsms_library.country._empty_declared_frame",
    # The null-content audit (null_read_audit): pure REPORTING.  It measures the
    # frame and warns; it provably returns its input unchanged, so no byte of
    # any parquet depends on it.  `check_read` is called from `get_dataframe`,
    # which every build-path callable reaches -- so WITHOUT this exclusion,
    # re-wording one warning would move build_transforms_fingerprint for every
    # table in every country and cold-rebuild the corpus.  Measured both ways;
    # pinned by tests/test_null_read_guard.py::
    # test_the_audit_module_is_not_folded_into_any_build_fingerprint.
    # (Editing get_dataframe ITSELF still invalidates, correctly: its parser
    # dispatch does determine content.)
    "lsms_library.null_read_audit.check_read",
    "lsms_library.null_read_audit.check_declared_columns",
    "lsms_library.null_read_audit.audit_read",
    "lsms_library.null_read_audit.audit_declared_columns",
    # The quantity plausibility audit (quantity_audit, GH #857): the same
    # argument, one column further in.  It measures a built table against its
    # own distribution and warns; it returns its input unchanged, so no byte of
    # any parquet depends on it.  Reached only from the already-excluded
    # `_finalize_result`, so measurement showed no hash moves either way -- the
    # entries are here so that a FUTURE call site (a wave script, `grab_data`)
    # cannot silently cold-rebuild the corpus by re-wording a warning.
    "lsms_library.quantity_audit.check_quantities",
    "lsms_library.quantity_audit.audit_quantities",
    "lsms_library.quantity_audit.audit_near_zero",
    # GH #2293: plots whose crops carry different areas.  The same argument.
    "lsms_library.quantity_audit.audit_uneven_plot_areas",
    # GH #1559: the survey kilogram against the mass its sale prices imply.
    # The same argument: it reads a built frame, names rows and returns
    # nothing that reaches a parquet.  Reached only through `check_quantities`.
    "lsms_library.quantity_audit.audit_survey_kg_prices",
    "lsms_library.quantity_audit.survey_kg_price_factors",
    # GH #1755: the same screen on a reported KgFactor.  The same argument.
    "lsms_library.quantity_audit.audit_reported_kg_factor_prices",
    "lsms_library.quantity_audit.reported_kg_factor_price_factors",
    # Ruling A5 (2026-12-20): sold above harvested on declared comparable sets.
    # The same argument; reached only through `check_quantities`.  Its YAML is
    # a `.yml` beside population.yml, which no hash reads.
    "lsms_library.comparable_sets.audit_comparable_sets",
    "lsms_library.comparable_sets.screen_comparable_sets",
    "lsms_library.comparable_sets.comparable_set_coverage",
    "lsms_library.comparable_sets.unmatched_declarations",
    "lsms_library.comparable_sets.comparable_sets",
    "lsms_library.comparable_sets.format_report",
    "lsms_library.comparable_sets._partition",
    "lsms_library.comparable_sets._registry",
    "lsms_library.comparable_sets._parse_registry",
    "lsms_library.comparable_sets._check_shape",
    # The null-index-key audit (null_index_audit, GH #847): the same argument,
    # one of the four guards up.  Counts NaN keys on declared index levels and
    # warns; provably returns its input unchanged.
    "lsms_library.null_index_audit.check_index_levels",
    "lsms_library.null_index_audit.audit_index_levels",
    # The coping-strategy normaliser (coping, GH #1562): READ-path, like
    # kinship expansion -- it rewrites served values (a filler served NA in its
    # HowCoped<n> position, the HowCopedSet column) on every read and never a
    # byte of any parquet.  Reached only from the excluded `_finalize_result`
    # today; listed so a future call site cannot fold the label rules into a
    # build fingerprint.  Build code must not call these (the build-side joiner
    # is ehcvm.coping_set_from_grid).  Pinned by tests/test_coping.py::
    # test_the_coping_module_is_not_folded_into_any_build_fingerprint.
    "lsms_library.coping.normalise_coping",
    "lsms_library.coping.coping_set",
    "lsms_library.coping.classes_for_wave",
    "lsms_library.coping.alone_first_for_wave",
    "lsms_library.coping.label_classes",
    "lsms_library.coping._registry",
    "lsms_library.coping._parse_registry",
    "lsms_library.coping.position_columns",
    "lsms_library.coping._wave_of_rows",
    "lsms_library.coping._is_missing",
    # farm_participation's read side (GH #2211): attrs counts only, called from
    # _finalize_result and feature._ATTRS_CARRIERS.  The BUILD side of the
    # module (build, read_screen, ...) is not listed: the wave scripts import
    # it, so its closure is in those countries' framework fingerprints.
    "lsms_library.farm_participation.attach_attrs",
    "lsms_library.farm_participation.merge_attrs",
    "lsms_library.farm_participation.disagreements",
    "lsms_library.farm_participation.load_spine",
    "lsms_library.farm_participation._load_spine",
    "lsms_library.farm_participation.report_not_served",
    "lsms_library.farm_participation.load_not_served",
    # The cluster-identity warning (sampling, GH #942): the same argument.
    # Reads `sampling.yml` and the frame's `t`/`v`, warns, and returns its
    # input unchanged.  Reached only from the excluded `_finalize_result`
    # today; listed so a future call site cannot cold-rebuild the corpus by
    # re-wording the warning.
    "lsms_library.sampling.check_cluster_identity",
    "lsms_library.sampling.audit_cluster_identity",
    # GH #1943: an exact (0, 0) coordinate pair served NA.  READ-path, like
    # the coping normaliser: it rewrites served values on every read and never
    # a byte of any parquet.  Reached only from the excluded
    # `_finalize_result`; listed so a future call site cannot fold the rule
    # into a build fingerprint.  Pinned by tests/test_gh1943_zero_coordinates.py.
    "lsms_library.coordinates.withhold_zero_pairs",
    "lsms_library.coordinates.zero_pair_mask",
    "lsms_library.coordinates._wave_counts",
    "lsms_library.coordinates._record",
    "lsms_library.coordinates.zero_pair_reports",
    "lsms_library.coordinates.merge_attrs",
    # GH #803: pure reporting of an in-tree parquet artefact.  Never reads the
    # file, never changes what a build writes; reached from grab_data and
    # run_make_target, so without this exclusion re-wording the warning would
    # move every table's fingerprint.
    "lsms_library.country._warn_intree_parquet_artefact",
    # GH #1069: the bare RuntimeError and the text it shares with the
    # exhausted LostWaveError diagnostic (GH #1748).
    # Preserve the caller's raise/admission policy in the build fingerprint,
    # not the terminal diagnostic text. This does not exclude any selector.
    "lsms_library.country._rebuild_failure_error",
    "lsms_library.country._rebuild_failure_message",
    # GH #1069 (ruling R12 a): the rest of the cache MECHANISM.  Each decides
    # whether an existing artefact is served, deleted, fetched or reported;
    # none writes a byte of a build's output, and the content callees they
    # share (get_dataframe, data_root, to_parquet) stay fingerprinted through
    # their build-path callers.  Pinned by tests/test_build_transform_hash.py::
    # test_editing_a_cache_mechanism_callable_moves_no_hash.
    # Deletes hashless L2-wave parquets so the descent re-runs their producer.
    "lsms_library.country.Country._evict_hashless_wave_caches",
    # Deletes var/<table>.parquet before the country fallback (GH #866).
    "lsms_library.country.Country._evict_stale_country_cache",
    # Re-files a stamped grain report; the strict raise is a refusal, not content.
    "lsms_library.country._replay_grain_audit",
    # Pre-fetches L1 blobs; the bytes are named by the sidecar md5 either way.
    "lsms_library.local_tools._warm_dvc_cache_for_feature",
    # Footer reader for the #891 coverage manifest; reads, never writes.
    "lsms_library.local_tools.read_parquet_cache_waves",
    # Picks the sidecar whose blob get_dataframe opens.  Excluded only because
    # tests/test_gh1069_dvc_cache_path_precedence.py pins that, for every
    # source the corpus declares, each candidate it can select carries the md5
    # Wave._input_hash hashes (ruling 2026-12-20).
    "lsms_library.local_tools._dvc_cache_path",
    # GH #2079 (ruling 2026-12-20): the script-wave launch stamp.  These
    # compute, hand over, write into the footer, and check the stamp; none
    # writes a byte of the frame.  The stamp validates itself: an edit that
    # changes what it says makes old stamps disagree, which refuses and
    # rebuilds them -- it can never serve stale bytes, so it needs no hash.
    # Pinned by tests/test_build_transform_hash.py::
    # test_editing_the_wave_launch_stamp_moves_no_hash.
    "lsms_library.country._script_wave_key",
    "lsms_library.country._wave_stamp_json",
    "lsms_library.country._launch_wave_stamp",
    "lsms_library.country._stamp_child_env",
    "lsms_library.country._wave_stamp_refusal",
    "lsms_library.country._refuse_unbuildable_wave",
    "lsms_library.country._require_wave_stamp",
    "lsms_library.local_tools._wave_stamp_for",
    # Wave-parallel dispatch (GH #797): ORCHESTRATION, not transformation.
    # ``prebuild`` moves a wave's DataFrame from a forked worker to the
    # parent and ``relay`` replays the worker's warnings / ledger entries;
    # neither reads or writes a byte of frame content -- the content-
    # determining code stays in ``load_from_waves``'s ``build_wave`` closure,
    # which IS hashed through ``_aggregate_wave_data``.  ``visible_cpus`` is
    # reached from ``_make_jobs_flag`` (GH #764) and decides only how many
    # cores a build uses.  Excluded for the same reason as the null-read
    # audit: editing the pool must not cold-rebuild the corpus.  Pinned by
    # tests/test_parallel_waves.py.
    "lsms_library._parallel_waves.prebuild",
    "lsms_library._parallel_waves.relay",
    "lsms_library._parallel_waves.visible_cpus",
    "lsms_library._parallel_waves.build_workers",
    "lsms_library._parallel_waves.worker_make_jobs",
    "lsms_library._parallel_waves.group_waves_by_target",
    "lsms_library._parallel_waves._datetime_ledger",
    # GH #1045, the build-time calendar parser. Distinguish the parser
    # and evidence writers from request-time reporting and checks:
    #
    # (a) The PARSER entry points DO determine content.  They are excluded
    #     from RECURSION only: each is also tagged
    #     ``@build_transform(tables=datetime_parse.CALENDAR_TABLES)``, and
    #     ``build_transforms_fingerprint`` folds a tagged ROOT directly from
    #     ``_BUILD_TRANSFORMS`` without consulting this set -- so they are
    #     versioned for exactly the tables that carry a calendar column.
    #     Without the exclusion, the ALL-scoped ``Wave.grab_data`` (which calls
    #     ``apply_datetime_specs``) and ``Wave.column_mapping`` (which calls
    #     ``spec_source_vars``) would recurse into them and fold the parser into
    #     EVERY table, so a parser edit would re-warm the corpus (decision 1,
    #     #1045).  Pinned by tests/test_gh1045_parse_datetime.py, which also
    #     checks calls against the public table list or the exact explicit
    #     internal month consumer.
    "lsms_library.datetime_parse.parse_datetime",
    "lsms_library.datetime_parse.assign_datetime",
    "lsms_library.datetime_parse.spec_source_vars",
    "lsms_library.datetime_parse.apply_datetime_specs",
    "lsms_library.datetime_parse.is_datetime_spec",
    # (b) Pure REPORTING, like the null-read audit: replay / per-wave filter of
    #     the parse report and its footer reader.  Return nothing that reaches
    #     a parquet.
    "lsms_library.datetime_parse.replay_datetime_audit",
    "lsms_library.datetime_parse.wave_datetime_audit",
    "lsms_library.datetime_parse.datetime_reports",
    "lsms_library.local_tools.read_parquet_datetime_audit",
    # Wave-tier report replay and same-open read admission. They independently
    # verify producer evidence, without making or stamping a new artifact.
    "lsms_library.country._replay_wave_stamp",  # #1045, #1281
    # GH #1983: missing-code REPORTING -- filing, the pending/claim log, the
    # stamp reader, replay and summaries.  The decode itself
    # (``missing_codes.decode`` and the table loaders) stays fingerprinted.
    "lsms_library.missing_codes.record",
    "lsms_library.missing_codes.file_report",
    "lsms_library.missing_codes.audit_for_write",
    "lsms_library.missing_codes.replay_missing_code_audit",
    "lsms_library.missing_codes.missing_code_reports",
    "lsms_library.missing_codes.summary",
    "lsms_library.missing_codes.merge_attrs",
    "lsms_library.missing_codes.decode_audit",
    "lsms_library.missing_codes.encode_audit",
    "lsms_library.local_tools.read_parquet_missing_code_audit",
    "lsms_library.local_tools._missing_code_audit_for",
    "lsms_library.country._replay_missing_code_stamp",
    "lsms_library.country._replay_prepared_missing_codes",
    "lsms_library.missing_codes._pick_up_stamp",
    "lsms_library.missing_codes._in_country_script",
    "lsms_library.missing_codes.table_scope",
    "lsms_library.missing_codes.wave_scope",
    "lsms_library.missing_codes.native",
    "lsms_library.missing_codes._outside",
    "lsms_library.missing_codes.wave_folders",
    "lsms_library.missing_codes.has_reports",
    "lsms_library.missing_codes._same_read",
    "lsms_library.missing_codes._wave_of",
    # Words ValueLabelWarning; returns nothing (PR #2155 review, round 3).
    "lsms_library.missing_codes._warn_unmatched_label",
    # (c) STRICT REQUEST transport and validation (#1045). These checks
    #     decide whether completed evidence can be served or promoted, not
    #     which values the parser computes. Explicit parser roots still
    #     reach report behavior and the operand/ownership maps they use.
    "lsms_library.datetime_parse._date_strict",
    "lsms_library.datetime_parse._interview_date_script_folders",
    "lsms_library.datetime_parse._date_script_receipts",
    "lsms_library.datetime_parse._strict_date_consumer",
    "lsms_library.datetime_parse._has_internal_yaml_date",
    "lsms_library.datetime_parse._require_scoped_date_reports",
    "lsms_library.datetime_parse._require_tanzania_crop_month_reports",
    "lsms_library.datetime_parse._require_crop_month_reports",
    # The empty receipt IS output evidence. Its explicit internal month
    # token versions the two specific Wave producers, not every caller
    # scanned through the shared Tanzania module's imports.
    "lsms_library.datetime_parse._record_empty_tanzania_crop_month",
    "lsms_library.datetime_parse._record_empty_crop_month",
    # These collectors DO choose the evidence written to Country footers.
    # Hash each explicitly from the owning Country/table key, not via the
    # ALL-scoped orchestrator. A change can invalidate old flattened evidence
    # on that route without touching Wave or other Country content keys.
    "lsms_library.country._nigeria_prepared_date_reports",
    # GH #2037: the W5 date shape owner checks the whole Nigeria Makefile's
    # digest, so through the orchestrator any Nigeria recipe edit moved every
    # table of every country.  It is hashed for its owner only, beside the
    # collector above, in Country._table_cache_hash.
    "lsms_library.country._nigeria_w5_date_shape_owner",
    "lsms_library.country._tanzania_prepared_crop_month_reports",
    "lsms_library.country._niger_prepared_crop_month_reports",
    "lsms_library.country._prepared_crop_month_reports",
})


# Module-level containers that are RUNTIME STATE, not build constants.  The
# constant walk below folds any ``dict``/``list``/``set`` global a build
# callable names, on the theory that such a global is a lookup table
# (``_ADDITIVE_MEASURE_COLUMNS``, ``JSON_CACHE_METHODS``).  The grain ledger
# is named by ``_aggregate_wave_data`` (it pops/reads the table's key) but is
# a process-local *log* that fills up as builds run -- folding it makes the
# fingerprint depend on WHEN in a process it was first memoised.  Measured:
# filing one grain report and clearing the memo moved
# ``build_transforms_fingerprint('household_roster')``.  Serial cold builds
# happened to memoise it empty (wave 1's ``grab_data`` computes a wave hash
# before any report is filed); the wave-parallel path (GH #797) computes the
# parent's first fingerprint at the L2-country write, AFTER the relayed
# reports, so without this exclusion a table whose wave stage files a report
# (Site 2 / Site 4) would be stamped with a hash no fresh process reproduces
# -- permanently ``stale``.  Pinned by tests/test_parallel_waves.py.
# Keyed on the BARE name: the walk resolves a name relative to the
# referencing function's module, so ``from .country import _GRAIN_LEDGER`` in
# some other tagged module would otherwise fold it under that module's prefix.
_EXCLUDED_CONSTANTS = frozenset(
    {"_GRAIN_LEDGER", "_NULL_READ_LEDGER", "_QUANTITY_LEDGER",
     "_NULL_INDEX_LEDGER", "_CLUSTER_LEDGER", "_CALL_STATE",
     # GH #1045: the build-time date-parse log, same argument.
     "_DATETIME_LEDGER",
     # GH #1943: the read-time (0, 0) coordinate-pair log.
     "_ZERO_PAIR_LEDGER",
     # GH #675: process-local logs / memos, same argument.
     "_BUILD_DROP_LEDGER", "_DEGRADED_ATTEMPTED", "_SOURCE_PROBES",
     # #1742: these values are identity sentinels. The separately
     # versioned membership set and per-table producer roots describe
     # the guard and its actual build inputs.
     "_STOCK_EXPLICIT_YAML_WRAPPERS",
     # GH #1983: the missing-code log, pending reads and call scope.
     "_MISSING_CODE_LEDGER", "_PENDING", "_SCOPE", "_WAVE", "_NATIVE",
     # G9 Q2 (2026-12-20): reviewed Make digests.  Each only admits a route
     # against the live Makefile / scripts, whose bytes every owner key
     # already hashes (cmake=, script:), so a renewal moved 559 of 559
     # tables while deciding no cached byte.  Mali / Ethiopia admit the
     # strict prepared crop Make route (refused -> DatetimeParseError);
     # Malawi shapes a served cluster_features AFTER the write, cold and
     # warm; Niger relays a cold month error (and is in no closure today).
     # Pinned by tests/test_build_transform_hash.py::
     # test_renewing_a_reviewed_make_digest_moves_no_hash.
     "_MALI_CROP_MAKE_DIGEST", "_MALI_CROP_MAKE_SCRIPT_DIGESTS",
     "_ETHIOPIA_CROP_MAKE_DIGEST", "_ETHIOPIA_CROP_MAKE_SCRIPT_DIGESTS",
     "_MALAWI_CLUSTER_EMPTY_MAKE_DIGEST", "_NIGER_CROP_MAKE_DIGEST",
     # GH #2079: a random per-process token; folded, no key would survive
     # the process that computed it.  The record of files this process
     # accepted after its own launch (PR #2225, F1) is per-process too.
     "_WAVE_STAMP_SESSION", "_WAVE_STAMP_BUILT",
     # PR #2225 round-2 review, N1: the read gate's record of why it forced a build,
     # read only by the failure note of the excluded wave-script runner.
     "_WAVE_GATE_REFUSAL"})


def _is_build_callable(obj) -> bool:
    """A recursable build-path callable: ours, not in an excluded module, and
    not a cache/hash-mechanism primitive (which never transforms content)."""
    if not (callable(obj) and _is_ours(obj)):
        return False
    qn = f"{getattr(obj, '__module__', '')}.{getattr(obj, '__qualname__', '')}"
    return qn not in _EXCLUDED_CALLABLES


def _unwrap(fn):
    # follow functools.wraps / lru_cache __wrapped__ chains to the real function
    # (a cached helper is a _lru_cache_wrapper with no __code__ / source).
    try:
        return inspect.unwrap(fn)
    except ValueError:
        return fn


@functools.lru_cache(maxsize=None)
def _source(fn) -> str:
    # Memoised per function object: source is fixed per process, and the
    # ALL-scoped orchestrators (_aggregate_wave_data/grab_data/df_data_grabber/
    # _normalize_dataframe_index) sit in EVERY table's closure -- without this
    # they are re-read+parsed per table (~300 ms each on the read gate).
    return textwrap.dedent(inspect.getsource(fn))  # dedent: methods are class-indented


def _strip_docstrings(tree):
    # Docstrings are documentation, not build logic -- drop them so a docstring
    # edit doesn't invalidate, and a stale pasted repr/address in a docstring
    # (country.py column_mapping has one) can't land in the fingerprint.
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            b = node.body
            if (b and isinstance(b[0], ast.Expr) and isinstance(getattr(b[0], "value", None), ast.Constant)
                    and isinstance(b[0].value.value, str)):
                node.body = b[1:] or [ast.Pass()]
    return tree


@functools.lru_cache(maxsize=None)
def _norm(fn) -> str:
    # ast.dump drops comments + normalises whitespace; we also strip docstrings,
    # so neither a comment nor a docstring edit invalidates -- only logic does.
    # Memoised per function (cross-table sharing of the shared-orchestrator parse).
    try:
        return ast.dump(_strip_docstrings(ast.parse(_source(fn))))
    except (OSError, SyntaxError, TypeError):
        return f"<unsourced {fn.__module__}.{fn.__qualname__}>"


def clear_caches() -> None:
    """Clear every memoised cache (source, norm, module-classes, both
    fingerprints).  Production never needs this (source is fixed per process);
    tests that simulate a source edit by monkeypatching ``inspect.getsource``
    MUST call it so the stale per-function ``_source``/``_norm`` are re-read."""
    _source.cache_clear()
    _norm.cache_clear()
    _module_classes.cache_clear()
    build_transforms_fingerprint.cache_clear()
    framework_imports_fingerprint.cache_clear()
    explicit_build_dependency_fingerprint.cache_clear()


def _import_map(fn) -> dict:
    """``name -> object`` for every ``from .mod import name`` in ``fn``.

    Parses the function once and resolves both module-level and function-level
    (cycle-dodge) relative imports -- the references ``getattr(own_module, ...)``
    silently drops.  Returns ``{name: None}`` for an unresolved target so the
    drift guard can distinguish "saw the import, could not resolve" from "never
    referenced".
    """
    out: dict = {}
    try:
        tree = ast.parse(_source(fn))
    except (OSError, SyntaxError, TypeError):
        return out
    parent = fn.__module__.rsplit(".", 1)[0]
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            try:
                tgt = importlib.import_module("." * node.level + (node.module or ""), package=parent)
            except Exception:
                tgt = None
            for alias in node.names:
                out[alias.asname or alias.name] = getattr(tgt, alias.name, None) if tgt else None
    return out


_NULLABLE_DTYPE_TYPES = (BooleanDtype, Int64Dtype, Float64Dtype, StringDtype)


def _ser(obj, seen, parts) -> str:
    """Deterministic serialisation of a referenced build constant.

    Explicit type-dispatch with an else-*reject*: an unhandled type raises
    rather than leaking a default ``repr`` (which would embed a ``0x`` identity
    address).  ``lsms_library`` callables are replaced by their qualname and
    their source is folded into ``parts`` (so a callable held in a registry dict
    -- e.g. ``_DERIVED_TRANSFORMERS`` -- is versioned by *code*, not address).
    """
    # GH #780: pattern text (including str/bytes type) and flags determine
    # matching behavior; reuse the deterministic dispatch (ledger #780, §4).
    if isinstance(obj, re.Pattern):
        return f"<re.Pattern {obj.pattern!r} flags={obj.flags}>"
    # GH1218: reuse the explicit dispatch/standalone convention (ledger sections2-4).
    # These fixed nullable families occur in country._SCHEME_DTYPE_MAP. String
    # additionally carries storage and NA-versus-NaN behavior; its name alone
    # does not capture the complete build input. Unknown families still reject.
    if type(obj) in _NULLABLE_DTYPE_TYPES:
        if type(obj) is StringDtype:
            if type(obj.storage) is not str or obj.storage not in ('python', 'pyarrow'):
                raise TypeError('unsupported StringDtype storage in build constant')
            if obj.na_value is NA:
                missing = 'pandas.NA'
            elif type(obj.na_value) is float and math.isnan(obj.na_value):
                missing = 'NaN'
            else:
                raise TypeError('unsupported StringDtype missing value in build constant')
            return f"<pandas.StringDtype storage={obj.storage!r} na={missing}>"
        return f"<pandas.{type(obj).__name__}>"
    if isinstance(obj, (str, int, float, bool, type(None))):
        return repr(obj)
    if callable(obj) and _is_ours(obj):
        if _is_build_callable(obj):     # excluded cache primitives: name only, no recurse
            parts += _closure_parts(obj, seen)
        return f"<fn {obj.__module__}.{obj.__qualname__}>"
    if isinstance(obj, dict):
        return "{" + ",".join(
            f"{k!r}:{_ser(v, seen, parts)}"
            for k, v in sorted(obj.items(), key=lambda kv: repr(kv[0]))
        ) + "}"
    if isinstance(obj, (list, tuple)):
        return type(obj).__name__ + "[" + ",".join(_ser(v, seen, parts) for v in obj) + "]"
    if isinstance(obj, (set, frozenset)):
        # Sort by SERIALISED form, not repr(obj): repr of a set element is
        # PYTHONHASHSEED-sensitive when the element is itself a set/frozenset.
        return type(obj).__name__ + "[" + ",".join(sorted(_ser(v, seen, parts) for v in obj)) + "]"
    raise TypeError(
        f"build constant of un-serialisable type {type(obj).__name__!r}; add a "
        f"case to lsms_library._build_registry._ser rather than leak an identity repr"
    )


# Types we know how to fold into the fingerprint as a referenced constant.
_CONST_TYPES = (dict, list, tuple, set, frozenset, str, int, float, bool, re.Pattern,
                *_NULLABLE_DTYPE_TYPES)


def _all_co_names(code) -> set:
    """Every global/attribute name referenced by ``code`` AND its nested code
    objects (comprehensions, lambdas, nested defs).

    CPython keeps names referenced inside a nested scope out of the enclosing
    function's ``co_names`` -- so a callable used only from an inner helper
    (e.g. ``df_data_grabber``, called only from ``grab_data``'s nested
    ``get_data``) would otherwise be invisible to the walk: a silent
    under-invalidation (stale cache, GH #522).  Recursing ``co_consts`` closes
    that.  (``co_freevars`` are closure cells, not global refs, so excluded.)
    """
    names = set(code.co_names)
    for const in code.co_consts:
        if isinstance(const, types.CodeType):
            names |= _all_co_names(const)
    return names


@functools.lru_cache(maxsize=None)
def _module_classes(module_name: str) -> tuple:
    mod = importlib.import_module(module_name)
    return tuple(v for v in vars(mod).values()
                 if isinstance(v, type) and getattr(v, "__module__", "") == module_name)


def _resolve_methods(module_name: str, name: str) -> list:
    """Resolve a bare attribute name (a ``self.X`` reference) against the methods
    and properties of the classes defined in ``module_name``.

    ``getattr(module, name)`` only finds module GLOBALS, so a build method called
    on self -- e.g. ``Wave.column_mapping`` / ``Wave.formatting_functions``, which
    drive YAML-route extraction -- is otherwise dropped (a stale-cache miss, GH
    #522).  A name can live on more than one class (``formatting_functions`` on
    both Wave and Country), so return all build-relevant matches.  The hash
    machinery (Wave._input_hash, Country._table_cache_hash) is filtered by
    _is_build_callable / _EXCLUDED_CALLABLES so the walk can't self-reference."""
    out = []
    for cls in _module_classes(module_name):
        m = getattr(cls, name, None)
        if isinstance(m, property):
            m = m.fget
        if _is_build_callable(m):
            out.append(m)
    return out


def _closure_parts(fn, seen) -> list:
    fn = _unwrap(fn)
    if not hasattr(fn, "__code__"):
        return []                       # builtin / C / unresolvable callable
    qn = f"{fn.__module__}.{fn.__qualname__}"
    if qn in seen:
        return []
    seen.add(qn)
    parts = [qn + "=" + _norm(fn)]
    mod = importlib.import_module(fn.__module__)
    imap = None  # parsed lazily, only if getattr misses
    # sorted(): _all_co_names is a set, so iteration order must be pinned.
    for name in sorted(_all_co_names(fn.__code__)):
        if name.startswith("__") and name.endswith("__"):
            continue                    # dunder (e.g. __file__) -> import metadata / abs path: non-deterministic
        obj = getattr(mod, name, None)
        if obj is None:
            if imap is None:
                imap = _import_map(fn)
            obj = imap.get(name)
        if obj is None:
            # Not a module global / import -> maybe a self.<method> build call.
            for m in _resolve_methods(fn.__module__, name):
                parts += _closure_parts(m, seen)
            continue
        if _is_build_callable(obj):
            parts += _closure_parts(obj, seen)
        elif isinstance(obj, _CONST_TYPES):
            if name in _EXCLUDED_CONSTANTS:
                continue                # runtime state, not a build input
            parts.append(f"{fn.__module__}.{name}=" + _ser(obj, seen, parts))
    return parts


@functools.lru_cache(maxsize=None)
def build_transforms_fingerprint(table: str | None = None) -> str:
    """sha256 of the build-path closure relevant to ``table`` (every tagged
    transform when ``table`` is ``None``).

    Memoised: source is fixed per process, so this is ~free after the first call
    per table -- the v0.7.0 fast path is preserved.  Call
    :func:`build_transforms_fingerprint.cache_clear` in tests that re-tag.
    """
    seen: set = set()
    # ast.dump's output format drifts across Python minor versions, so pin it:
    # a 3.11 -> 3.12 move then invalidates uniformly rather than silently.
    parts: list = [f"py={sys.version_info.major}.{sys.version_info.minor}"]
    for _qn, (fn, tables) in sorted(_BUILD_TRANSFORMS.items()):
        if table is not None and tables and table not in tables:
            continue
        parts += _closure_parts(fn, seen)
    return hashlib.sha256("\x1f".join(sorted(set(parts))).encode()).hexdigest()


@functools.lru_cache(maxsize=None)
def explicit_build_dependency_fingerprint(fn: Callable) -> str:
    """Hash an explicitly selected build root and its ordinary closure.

    The selection is the caller's scope, not a global table tag. In
    particular, a root excluded from incidental recursion can be selected
    here without lifting that exclusion for its other callers.
    """
    parts = _closure_parts(fn, set())
    if not parts or parts[0].partition("=")[2].startswith("<unsourced "):
        raise TypeError("Explicit build dependency must be a source-backed callable")
    return hashlib.sha256("\x1f".join(sorted(set(parts))).encode()).hexdigest()


@functools.lru_cache(maxsize=None)
def framework_imports_fingerprint(paths: tuple) -> str:
    """Fingerprint of the lsms_library framework callables imported by the given
    build-route .py files (the SCRIPT-path ``_/{table}.py`` scripts and the
    country/wave modules they import) plus their closures.

    The script route runs out-of-process (``make`` invokes the script), so the
    in-process closure walk from the tagged entry points cannot reach the
    framework helpers a script uses (e.g. ``conversion_table_matching_global``,
    ``melt_visit_intervals``, ``get_categorical_mapping``).  Those helpers DO
    transform content baked into the L2 parquet -- the residual GH #522 hazard
    for the script route.  A script's ``from lsms_library.X import name`` (any
    scope) and ``import lsms_library.X [as Y]`` + attribute use are statically
    resolvable, so we fold their closures in.  Returns "" when no framework
    import is found.  Memoised per path-tuple (content fixed per process)."""
    seen: set = set()
    parts: list = []
    for path in paths:
        try:
            # GH #792: read via a closed handle -- the bare open() leaked a
            # ResourceWarning per fingerprinted source (746 of 774 warnings
            # on Feature("sample")).
            with open(path, encoding="utf-8") as fh:
                tree = ast.parse(fh.read())
        except (OSError, SyntaxError, UnicodeDecodeError, ValueError):
            continue
        targets = []          # (module_name, attr)
        aliases = {}          # local alias -> lsms_library module name
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("lsms_library"):
                for a in node.names:
                    targets.append((node.module, a.name))
            elif isinstance(node, ast.Import):
                for a in node.names:
                    if a.name.startswith("lsms_library"):
                        aliases[a.asname or a.name] = a.name
        if aliases:
            for node in ast.walk(tree):
                if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) \
                        and node.value.id in aliases:
                    targets.append((aliases[node.value.id], node.attr))
        for modname, attr in sorted(set(targets)):
            try:
                obj = getattr(importlib.import_module(modname), attr, None)
            except Exception:
                obj = None
            if _is_build_callable(obj):
                parts += _closure_parts(obj, seen)
    return hashlib.sha256("\x1f".join(sorted(set(parts))).encode()).hexdigest() if parts else ""

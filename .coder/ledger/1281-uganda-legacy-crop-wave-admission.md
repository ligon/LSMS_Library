# #1281 — Uganda crop script cache admission

## §1 Task and exact base

On exact #1928 78fa6abc5cb5267f91600df0554b9d52202bfbc2, a verified
ordinary Country correction requires all four declared harvest and roster
reads. An older incomplete, hashless Wave can still be served by a direct
Wave request without running the corrected recipe. Distinguish an
admitted producer output from an unproved cache without changing schema,
reinterpreting actual zero rows, or widening the corpus legacy policy.

## §2 Existing machinery

Search tier: git, ripgrep, Python AST. Reuse STANDING.md, CLAUDE.md
(Cache Behavior), canonical lsms_library/data_info.yml, and
1281-uganda-declared-crop-sources.md. Uganda/_/CONTENTS.org documents the
distinct A/B crop rosters and the #1204 unsupported 2005-06 label.

- country.py:2056, Wave._input_hash folds exact script, mapping and
  literal source sidecars. Covered by test_cache_hash_invalidation.
- country.py:2532, Wave._script_parquet_candidates forbids in-tree reads.
  Covered by test_gh803_intree_parquet_never_read.
- country.py:2610, Wave._fresh_script_parquet is the existing read-only
  script gate and legacy route (#1040, test_gh1040_wave_read_gates).
  Footer and decoded frame are available from the same opened file.
- country.py:3105, Wave.grab_data uses the read gate before Make and the
  cold path decodes the existing candidate after successful production.
- country.py:6419, Country._evict_hashless_wave_caches protects the
  ordinary Country rebuild, not the direct warm Wave gate (#479).
- local_tools.py:4160 to_parquet atomically publishes a producer-supplied
  cache_hash without exposing an attrs carrier or a separate sidecar.

## §3 Definitions

A literal dependency is a declaration, not evidence of a successful read.
One or both crop seasons can be empty after genuine separate reads. Do
not infer successful generation from seasons present, valid index or row
count. The exact old partial direct read and independent complete/empty
controls use only invented data. Old artifacts are not stamped on read.

## §4 Invariants

No other countries, food or other Uganda tables, unproduced wave,
native roles, units, mappings, or indexes change. Ordinary overridden
no-cache semantics for these formerly hashless crop leaves remain
explicit. Reuse same-open footer evidence and require a completed
receipt before making a claim about legacy admission. Test healthy cold
and no-producer warm, genuine empty B, missing B with a legacy file,
and recent versus stale source generations. Never edit shared caches.

## §5 Reuse decision and limits

Reuse the existing Wave input hash and publisher, not a new row-presence
heuristic or a sidecar parser. Probe whether cold-after-Make admission
can uphold the same provenance without broad build fingerprint churn.
If that requires generic policy, report the exact limitation and scope
to the merge lead before acting.

## §6 Open scope

The post-Make path decodes after exit zero and the generic read gate is
not called a second time. Do not extrapolate a warm legacy fix to a
contested fresh-name replacement or to a different cache owner. No broad
closure or production migration is implied by the fixtures.

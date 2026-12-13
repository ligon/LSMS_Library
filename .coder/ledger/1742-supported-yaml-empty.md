# #1742 supported zero-row ordinary YAML emission

## §1 Question and scope

On d59fdd15 the generated direct-YAML test case emits and normalizes a
typed frame with zero rows. A current wide Country parquet covers the
wave but the ordinary selected reader cannot recover its emitted schema;
positive + empty selected subsets also lose the partial projection.
Implement the chosen cold producer column contract only for positively
observed ordinary direct YAML empties, not mere table absence or an
opaque artefact. Synthetic generation only in the verification below.

## §2 Prior art (git + ripgrep)

Reuse Country load_from_waves' normalized successful-empty witness,
the existing constructed-empty nonpublication marker, the ordinary
finalizer, and the same-generation Wave and Country input checks.
Reuse the private d59fdd15 column receipt, ordinary same-open footer and
existing selected row filter. The new datum is only the schema of a
physically emitted, normalized, zero-row frame. The mixed policy follows
existing cold concat, which uses only positive row contributors. The
existing publication branch remains the sole Country cache writer.

## §3 Conventions and §4 invariants

See STANDING.md, CLAUDE.md and lsms_library/data_info.yml. Keep coverage
distinct from membership. Never use no rows, declared columns or nullness
as a substitute for an emitted empty. Keep nullable columns, no public API
change, no value serialization (including unused index-level values), no
unregistered data operations. Dtypes only when exact with a compact
allowlisted descriptor. A country builder may answer cold if no rows
arrive, so reconstruct typed all-empty only where no such alternate path
is proved. Use structural absence of a Country Makefile and table script
to avoid adding a warm Make query. Mixed positive/empty selected projection
does not depend on this special builder check. Stage/unknown, dropped,
no-cache, borrowed, stale/hashless and opaque remain unqualified.

## §5–6 Generated comparisons

Independent cold empty subset versus ordinary cache-only after a wide
build, actual nonempty+empty subset, an unsupported no-producer control,
and cache receipt/state negatives. Compare ordered membership, typed
empty payload, actual row-key tuples, no extra producer round trip, and
preserve positive concat dtype limitations.

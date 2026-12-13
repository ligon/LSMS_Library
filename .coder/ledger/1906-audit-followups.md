# Prior-Art Ledger — GH #1906 audit follow-ups

Inherits [STANDING.md](STANDING.md). Search tier: git and ripgrep.
Baseline: #1907 head `096bf6213`.

## §1 Task
Measure row conservation at the registered Feature index so additive collapse
of visit-level rows does not falsely report missing observations (C1). Keep
the separate evidence of a Country that vanishes. Repair the CLI timeout
follow-up separately.

## §2 Existing machinery
- `phase1a_country_sanity` owns standalone build evidence and passes it to
  `phase1b_assembly`; `_assembly_invariants` distinguishes `country_exclusion`
  from a retained-country row shortfall (`test_feature_audit_participation.py`).
- `feature._canonical_index_levels` and `_level_aliases` read the canonical
  registration. `_harmonize_country_frame` projects native index levels onto
  it and collapses duplicates after projection. Read-only metadata can be
  shared; reproducing the data reduction would hide failures of the product.
- The previous cold audit measured that all 3,897,304 C1 rows were GhanaLSS
  and Burkina Faso visit rows. Canonical key counts and both additive totals
  were independently conserved (tracker #1906).

## §3 Definitions and §4 invariants
See CLAUDE.md on grain collapse, `lsms_library/data_info.yml` Index Info and
the cross-country skill. Null keys count as keys. Assembly diagnostics must
not infer value conservation from row counts; grain/quantity ledgers are
independent signals. Counts come from the baseline, not from kwarg variants.

## §5 Reuse
Extend standalone row evidence with a projected distinct key count, using
the existing index registrations. Compare the available counts per kept
country. If a registered axis is unresolved on the standalone index, defer
the conservation comparison; index/participation checks still run.

## §6 Scope
Canonical counts are an observed lower bound when Feature adds an axis.
Canonical-key promotions from value columns are outside this count.

## Verification for key conservation

166 focused tests passed on the exact source and test diff in a private
root/network namespace. The fixture independently groups visit rows
and preserves a null key. The audit accepts the resulting two canonical
keys and reports one lost key when a row is removed. Whole-country
exclusion still reports native source rows on its separate finding.

## Verification for the CLI timeout

The CLI dispatches across features and the inner country and option scans
run serially. They previously ignored the timeout that the multiprocessing
branches accepted. Both serial paths now use a POSIX interval timer, record
the existing timeout finding, and try the next cell. A CLI test exercises
an actual interrupted sleep, confirms the incomplete marker, and confirms
restoration of the prior signal handler and timer. A second test verifies
option-grid continuation. Native extension code can defer signal delivery.
134 focused harness tests passed.

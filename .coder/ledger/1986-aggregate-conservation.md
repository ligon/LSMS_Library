# Prior-Art Ledger — #1986 Aggregate label conservation

2026-12-16. Search tier ripgrep and git history. Development ade1c0a45,
the same tree as v0.20.0. Inherits STANDING.md. No production edits.

## §1 Task

Distinguish declared missing label options from observations lost inside
the phase 2 Aggregate build. Compare each retained additive amount at the
common non-item grain, preserving null keys, periods, units and currency.
Opposite errors in different cells must not cancel. Use counts only in
findings and distinguish no overlap from a successful comparison.

## §2 Existing machinery

| Symbol | Anchor at base | Existing behavior and tests | Decision |
|---|---|---|---|
| _mark_labels_unavailable | lsms_library/feature.py:1589 | #550 emits one warning and labels_unavailable, tests/test_label_selection.py | reuse attr for scope |
| _ADDITIVE_MEASURE_COLUMNS | lsms_library/feature.py:753 | food_acquired Quantity and Expenditure, assets Value | reuse for the registered tables |
| _relabel_j, _aggregate_asset_labels | lsms_library/country.py:5487,5505 | sum with null groups, Value only for assets, #1710 | retain all axes except j |
| _assembly_invariants | bench/feature_audit/scan.py:1147 | baseline-only participation, #1124 and #1906 | keep separate |
| _warnings_to_findings, Finding | scan.py:476,337 | attributed warnings and stable check fingerprints | classify the declared exclusion once |
| _grand_totals, phase2_kwargs | scan.py:1567,1702 | one number per column over unrelated rows, with serial and pool dispatch | replace totals with keyed summaries for the label variant only |
| _feature_scope, _is_complete | scan.py:1934,1958 | skip a matching complete marker | ensure prior diagnostics do not mask the corrected check |
| Phase 2 tests | tests/test_gh1906_feature_audit_harness.py:792–847, tests/test_feature_audit_participation.py | other options and canonical coverage | retain controls, add offline cases |
| _label_codes | bench/feature_audit/scan.py:1384 | positional codes for levels and columns, tests/test_gh1906_feature_audit_harness.py | reuse the local helper after checking for duplicate axes |
| _axis | lsms_library/quantity_audit.py:689 | similar codes and object labels, tests/test_quantity_screen.py | retain the local helper's narrow codes for MultiIndex levels |
| IU food quantities | lsms_library/metrology/_food.py:96–101 | group index codes before restoring mixed integer IDs, tests/test_metrology_reader.py:265 | reuse the method on all comparison dimensions |
| _label_groups, _label_comparison | bench/feature_audit/scan.py:1575,1602 at e57cfeff6 | tests/test_gh1986_aggregate_conservation.py | extend to explicit recall and package columns, exact labels and per-key row counts |
| _relabel_j | lsms_library/country.py:5525–5529 at 8abf2272f | floating groupby sums can retain float32 precision | check exact nearest single-precision results after one-row consolidation |
| _screen | bench/sentinel_audit/signals.py:56–62 | promoted float32 labels detected by exact round trip | reuse the arithmetic for a separate count, without changing tolerances |
| _nan_fractions, _assembly_invariants, phase1c_comparability | bench/feature_audit/scan.py:1729,1152,1548 at 8abf2272f | lookups assume unique names, tests/test_gh1906_feature_audit_harness.py | skip only ambiguous lookups and preserve independent checks |

## §3 Definitions

STANDING.md §3, lsms_library/data_info.yml:107–118,240,252 and the
aggregate-labels and cross-country-features skills. Follow Contract B
(#550) and #1906’s distinction between cardinality and conservation. For
the independent ISA comparison the approved research check used a one-to-one
outer join on summed, null-preserving keys, rtol 1e-12 and atol 1e-7.
The original 47.64% alarm compared all eight countries to three.

## §4 Invariants

STANDING.md §4. Malawi, Nigeria and Uganda have the Aggregate column.
Nigeria codes depend on quarter and Uganda #833 keeps processing states.
Ethiopia's early wish for an Aggregate column does not supply one. Mali
explicitly documents missing curation. Burkina Faso, Mali and Niger have
distinct survey windows. Tanzania #114 remains a panel caution. Consulted
the eight CONTENTS files, open notes and logbooks. Never encode a fixed
country allowlist. Use the actual Feature results and declaration.

An index and column must not conflict over an axis. A repeated amount
name leaves other amounts and keys comparable. Key identity includes
the low bits of nullable identifiers even when the other frame lacks an
ID. Keep explicit recall days and package sizes distinct. Preserve all-null
sums and flag unparseable or nonfinite reported inputs. A changed row
count on a matching key can be valid consolidation even when costs agree.
Float32 operands may reach Feature as doubles when another country supplies
float64 data. Do not infer provenance from the assembled dtype. A nearest
single-precision sum is only a possible explanation for a difference.
Adjacent single-precision outputs, uncollapsed rows and integer drift
must remain visible.

## §5 Reuse

Reuse Finding, the existing ledger drain, the additive registry and
assembly checks. New comparison logic is needed because the discarded
keys in _grand_totals cannot be recovered. Preserve raw survey answers,
production behavior and all non-label checks. Avoid any table rebuild to
construct the comparison, and do not write household keys to findings.
Group the existing axis codes, then decode the smaller summary into object
columns for matching. Direct grouping on levels or resetting an index
with missing integer IDs can round the keys before matching. Apply the
existing floating comparison tolerance and avoid integer overflow in sums.
Report a missing baseline for a valid answer even in standalone Phase 2.
Replace only one warning with the matching country declaration.
Use exact per-operand round trips and the existing keyed sum to identify
differences compatible with rounding. Keep the count separate from actual
drift. A global tolerance cannot distinguish the nearest float32 result
from an adjacent value. Discover ambiguous names before filtering by dtype
so a second text column cannot hide a duplicate numeric name.

## §6 Open questions

None. Scope is the harness, its README, this ledger and focused tests.

## Phase 3 verification

OK (anchored on §§2,5). A second search by null-preserving sum, outer
alignment and label-exclusion marker found the production per-item sums
and a single-country assertion in tests/test_ghanalss_aggregate.py. Neither
compares the participation of a pair of Feature answers. _label_groups
and _label_comparison consume those answers without another build. The
existing registry controls additivity and the existing marker controls
eligibility. _checks_labels limits resume invalidation to old label sweeps.

OK (anchored on §§3,4). The common grain keeps every non-item axis, and
the coverage and cardinality checks separate missing scope from monetary
drift. The earlier eight-country expenditure scan at 18a217a37 yielded one
declared exclusion record for five countries and 1,451,463 baseline rows.
All 133,417 common keys across 22 retained country-rounds matched. The
1,659,254 retained rows became 1,608,202 without a monetary flag. No
change to production data or country mappings.

OK (anchored on §§2,5). A follow-up search for factorization and index
codes located the local _label_codes helper. It preserves the narrow codes
of a MultiIndex. Together with the grouping method in metrology/_food.py,
this retains nullable integer identifiers without rounding. In 400
synthetic comparisons across index and column placements, including IDs
above 2**53 and 2**63, coverage and drift matched the expected counts.

OK (anchored on §§3,4). A differential check against e57cfeff6 gave
identical findings for 29 ordinary options. Six Aggregate cases with
no registered measure on either side retained coverage and cardinality
checks, with one added count for per-key row changes. The standalone
Phase 2 tests cover missing and failed baselines, successful comparisons,
resume, and malformed answers that must still fail assembly.

OK (anchored on §§2–5). All 258 focused source-free tests passed. Serial
and pooled workers agreed for all eight challenge cases. An independent
list-based calculation matched 100 synthetic comparisons of coverage,
conservation, cardinality and exclusions. The six label variants also
passed the Feature declaration and serialization checks with invented
countries. Non-additive prices were never summed.

OK (anchored on §§2–5). The exact single-precision round trip in
bench/sentinel_audit/signals.py covers individual tokens. The comparison
uses the same arithmetic on floating operands and their sum. A per-measure
count in coverage retains possible rounding differences after reduction
to one row. Inputs and totals at or above `2**24` in magnitude retain the
strict comparison because adjacent integer units can then coincide in
float32. This conservative boundary can leave some genuine large-sum
rounding warnings. Exact representability cannot prove the source dtype
after promotion.

Six invented Country cases and eight additional single- and mixed-country
cases distinguished ordinary rounding from opposite changes of one unit
or one representable step. A generated check covered 4,608 matched keys
including integer controls and nullable IDs. All 24 malformed-assembly
probes finished without worker errors. Duplicate names yielded one
coverage warning while unrelated fields and options remained testable.
A differential run against 8abf2272f on 17 tables and 35 options produced
121 identical ordinary records. No production or country code changed.

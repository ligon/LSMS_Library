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

## §5 Reuse

Reuse Finding, the existing ledger drain, the additive registry and
assembly checks. New comparison logic is needed because the discarded
keys in _grand_totals cannot be recovered. Preserve raw survey answers,
production behavior and all non-label checks. Avoid any table rebuild to
construct the comparison, and do not write household keys to findings.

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
drift. Fresh eight-country food expenditure scan at 18a217a37 yielded one
declared exclusion record for five countries and 1,451,463 baseline rows.
All 133,417 common keys across 22 retained country-rounds matched. The
1,659,254 retained rows became 1,608,202 without a monetary flag. No
change to production data or country mappings.

OK (anchored on §§2–5). 187 focused source-free audit tests and seven
existing #1537, #1588 and #1710 tests passed. Additional synthetic probes
covered the real Feature warning path for all six label tables, serialization
and 120 randomized comparisons. Non-additive prices were never summed.

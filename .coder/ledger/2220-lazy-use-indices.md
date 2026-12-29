# Prior-art ledger — GH #2220, defer CFE on import

**Search tier used** — git, ripgrep and Python AST per AGENTS.md §Code
intelligence. GitNexus and the shared ledger skill were unavailable.
This ledger follows README.md, TEMPLATE.md and STANDING.md in this directory.

## §1 Task, restated

Remove the cost of importing CFE in a fresh library or survey process that
never calls `use_indices`. Keep the callable available by its existing names
and keep all frame construction, survey inputs and cache rules unchanged.

## §2 Existing machinery

| Anchor at 60ea6d443 | Role and checks | Decision |
|---|---|---|
| `sweep-framework-20261220.md` §2092 and residual, `bench/build_feature.py` | The Make tests launch fresh interpreters. Time import and the first two calls separately. | Reuse |
| `lsms_library/__init__.py:145,246`, `country.py:84`, `transformations.py:13,672–684,955` | Eager import. Only `dummies` calls the helper, including for `roster_to_characteristics`. Covered by `test_household_characteristics_single_member.py`. | Defer |
| `Uganda/_/uganda.py:4`, `Ethiopia/_/ethiopia.py:4`, `Uganda/_/regions_are_markets.py:11` | Three re-exports, no local call. The last script runs parquet I/O at module scope. | Keep names, use synthetic I/O for checks |
| `local_tools.py:5579–5592`, `country.py:2647,4368,4608` | The formatter loader enumerates callable globals from modules executed by path. Both country and wave expose those dictionaries. | Preserve keys and pickling |
| `_build_registry.py:650,781,817,851`, `country.py:2475,6939` | Hashing can resolve function-local `from` imports. Country sources and framework closures both enter L2. See `test_build_transform_hash.py` and `test_gh1509_build_time_food_api_dependency.py`. | Measure unchanged mechanisms |

## §3 Definitions and conventions

STANDING.md §§3–4, CLAUDE.md §§Cache Behavior and Derived Tables, and
`lsms_library/data_info.yml` remain in force. See Uganda's CONTENTS.org
§HH-level Region and §1509, Ethiopia's §Sampling Design and §1509, and
GhanaLSS's §Strata and §food_expenditures. Their geography, visit and
acquisition indices are outside this import change.

## §4 Invariants and assumptions

- CFEDemands supplies `use_indices(df, idxnames)`. Keep the parameter names,
  required arguments, errors and return value. A by-path country function
  cannot reliably be pickled by module name.
- The public-function inventories in `test_pooled_country_transforms.py`
  and `test_pooled_country_collision_invariance.py` classify functions
  defined in transformations. This helper is an existing re-export.
- No survey reads or cache clearing. Use configuration hashes and synthetic
  tests. Only the closure a build actually reaches is fingerprinted.

## §5 Reuse decision

| Behavior | Decision | Reason |
|---|---|---|
| Index extraction | Reuse CFE | Its handling of pandas indices and errors is authoritative. |
| Lazy binding | A single importable forwarding function shared by all four sites | Preserves global and formatter lookup, name, signature and pickle round trips without defining a new public transform. |
| Cost | Reuse `bench/sentinel_audit/hash_probe.py` and the build registry | Compare whole sets in fresh processes, including GhanaLSS as a control. |

## §6 Open questions

No survey decision. Review the measured re-warm and callable provenance
before publication.

---

### Phase 3 — verification

- `_cfe.use_indices` — OK (anchored on §§2, 4, 5). This is a forwarding
  function. CFE performs index selection. All six pickle protocols
  and fresh-process lookup pass. New pickles refer to the shared module.
- `transformations.use_indices` — OK (anchored on §§2, 4). Neither
  `dummies` nor `roster_to_characteristics` changed. Both public transform
  inventories pass. Five fresh processes per revision gave a median
  package import of 2.701 s before and 1.331 s after. Including the first
  index operation gave 2.754 s and 2.748 s.
- `uganda.use_indices`, `ethiopia.use_indices` and
  `regions_are_markets.use_indices` — OK (anchored on §§2–5). Each binds
  the same callable. Country and wave formatter discovery retains it. All
  three routes still loaded CFE with only the framework change in place.
  A function-local `from` import also loaded CFE during fingerprinting.
- `test_gh2220_lazy_use_indices` — OK (anchored on §§2, 4). Fresh-process
  import fails the new assertion on the base. Both new tests and the
  same 216 existing tests pass with the fix.
- Cache impact — OK (anchored on §§2, 4, 5). Of the declared keys,
  66/534 country and 429/2,338 wave hashes moved, all in Uganda and
  Ethiopia. The additional derived names moved 8/106 and 52/429.
  No GhanaLSS key or build-transform fingerprint changed. No cache
  exclusion was edited.

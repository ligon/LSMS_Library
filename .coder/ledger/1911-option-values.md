# Prior-art ledger: GH #1911 input values

This extends [1911-feature-gated-kwargs.md](1911-feature-gated-kwargs.md) at
`9e8c76620` and inherits [STANDING.md](STANDING.md). Search: git and ripgrep.

## 1. Task
Expose invalid `units=` and `age_cuts=` as caller errors before country
selection or any survey read, in both API entry points.

## 2. Machinery
- `country._check_table_kwargs` already implements preflight in both entry
  points. Its returned options preserve one-shot iterators.
- `transformations.food_quantities_from_acquired` and
  `food_prices_from_acquired` each validate against their own accepted units
  before entering the data path. Direct callers are covered by
  `tests/test_food_prices_units_kwarg.py`.
- `transformations.age_intervals` validates positive, increasing interior
  breakpoints and warns on a legacy leading zero. Its unit tests are in
  `tests/test_age_intervals.py`.

## 3. Definitions and 4. Invariants
See the main #1911 ledger. The same valid modes and age buckets remain
available. Missing price support still uses `UnitsUnavailableError` for
a valid request. Legacy warnings originate when age bins are actually used.
Direct transformation entry points keep their own validation.

## 5. Reuse
Extract the existing validators and call them at preflight and direct
transformation entry points. Keep one set of food mode names. Measure
cache effects from the three nutrition builders that import the transform.

## 6. Scope
Scalar labels without a j axis are governed by the label-selection contract.

## Verification
159 focused tests passed for both fronts, direct transforms, and the three
nutrition script dependency guards. The generated data-method page also
passes its drift test and now states the existing scalar-label contract
for tables without a j index.

A metadata-only comparison for Ethiopia, GhanaLSS, Uganda, Malawi and
Albania moved 75/112 country hashes and 339/488 hashes on wave-declared
tables, all in Ethiopia, GhanaLSS and Uganda. 0/33 transform fingerprints
moved. The three script dependencies continue to register full closure
fingerprints. No local cache rebuild was run.

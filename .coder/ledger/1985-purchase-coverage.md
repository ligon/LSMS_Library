# Prior-art ledger for #1985 — purchase coverage

2026-12-16, based on 3efef186d from development ade1c0a45. Ripgrep and git
floor (9ab25a5a2, 1fdc8fadb) without a usable GitNexus index.

## §1 Task, restated

Disclose partial or missing purchase amounts on food_expenditures at the
input acquisition grain. Count gaps before the payment-only projection,
including households who still contribute some money. No extra survey
reads, corrections to reported values or imputation.

## §2 Existing machinery

| Symbol | Location | Decision | Verification |
|---|---|---|---|
| food_expenditures_from_acquired | transformations.py L3913 onward | Observe its original snapshot through _observe_valuation | test_own_production_valuation.py |
| _count_coverage, _result_coverage, _attach_coverage | _food_expenditure_coverage.py L254–360 | Keep #828 role limits and warning intact. Reuse wave and result accounting | test_food_expenditure_coverage.py |
| _coverage_handoff | same L309, Country generated method L11354, Feature L1456 | Extend the same owner-bound pass through period and label filtering | same |
| _key_counts | derivations.py L602 | Reuse the compound key counter for gap rows whose producer gives provenance | derivation tests |
| _is_currency_denominated | transformations.py L1046 | Reuse the Value convention | test_u_sentinel_protection.py |

Paths are relative to lsms_library/.

## §3 Definitions and conventions in force

- STANDING.md §§3–4 and lsms_library/data_info.yml L65–93 for derived
  measures and unit meanings. Issue #1985 gives the exact coverage screen.
- #828 R6 and the registry in _food_expenditure_coverage.py apply to gaps in
  reviewed non-purchase roles. #1984 retains the existing candidate counts
  independent of unit eligibility. Do not change either contract.

## §4 Invariants and assumptions

- Keep units and observations separate until coverage has been counted.
  Collapsing at household-item grain first conceals partial amounts.
- A payment without a quantity still counts. A positive quantity with an
  unknown unit can still have a missing payment. A Value row is money-only.
- Count households within a wave. No sample read is justified here, so the
  denominator is the observed acquisitions. Never count an unknown ID as
  another household. Keep empty accepted waves separate from rejected waves.
- A derivation key names a rule that acted on a row. It does not identify
  the cause of a missing input or authorize a new value.

## §5 Reuse decision

Extend the existing observer and successful-result handoff. Keep purchase
counts separate from the #828 warning and attr. Attach after concat. The
bare transformation remains free of Country and Feature disclosures.

## §6 Open questions for the human

None for counts. Diagnosing a particular raw omission belongs to the
corresponding country producer.

### Phase 3 — verification

Pending source-free controls, native checks and timing.

# Prior-art ledger for #1984 — food valuation with no comparable unit

2026-12-16, development at ade1c0a45. Search tier used was ripgrep and git
history (32ab655d4, ca38eaf34). No usable GitNexus index here.

## §1 Task, restated

Apply one unit eligibility rule at the acquisition level, before either
purchase-price rung of the optional food expenditure valuation. Retain the
reported values, the original acquisition rows and the coverage denominator.

## §2 Existing machinery

| Symbol | Location before change | Purpose and decision | Tests |
|---|---|---|---|
| food_acquired_valued | lsms_library/transformations.py L3527 | Extend the existing common donor and recipient filters | test_own_production_valuation.py |
| _unit_sentinel_mask | same L4807 | Reuse the null and explicit sentinel check | test_gh1042_missing_unit_spellings.py |
| _is_currency_denominated | same L1046 | Reuse for the reserved Value label | test_u_sentinel_protection.py |
| _missing_looking_unit_mask | same L4794 | Review alongside #962, keep the kg ladder's warning policy intact | food factor tests |
| _own_price_rung, _median_price_rung | same L3760–3900 | Reuse positional reductions and geography | test_own_production_valuation.py |
| Country._valuation_geo | lsms_library/country.py L4559 | Keep the geography join and country-specific coverage | same |

## §3 Definitions and conventions in force

- Unit vocabulary and reserved spellings in lsms_library/data_info.yml L65–93.
- Derived tables per STANDING.md §3. The valuation rungs and the meaning of
  reported, none and candidates are specified by food_acquired_valued
  (transformations.py L3556 onwards) and #585 / #828.

## §4 Invariants and assumptions

- STANDING.md §4. The input may have duplicate labels. Keep positional
  alignment, including for the masks. A missing u axis remains an error.
- A household purchase is a payment even without a comparable unit.
  A nonpurchase lacking a payment still counts as a candidate when no
  conversion can be justified. Keep the default purchase series unchanged.
- A local name can identify a comparable unit without a conversion to kg.
  Keep matching on the original (t, j, u), with i for own_price.

## §5 Reuse decision

Only the shared input filters need new eligibility logic. Reuse the existing
sentinel and currency definitions. Do not infer an alternative quantity or
change how the country decodes a label. Keep the diagnostic-only decisions
of #962 separate from the explicit missing-unit conventions.

## §6 Open questions for the human

None for known missing units and the value-only convention. Ambiguous labels
need country evidence before changing any general unit classification.

### Phase 3 — verification

- food_acquired_valued — OK (§§2–5). Both rungs share one filter, and
  input rows without units remain in the existing count and source partition.
  Price donors need a finite positive payment and quantity. Rendering
  diagnostics and adding subcounts leaves the four source counts intact.
- Country method text and coverage — OK (§§3–4). The documentation now
  distinguishes a reported positive quantity from an identified unit.
  The v0.20.0 food inputs include 103 Ethiopian and 138 Nigerian
  non-purchases on Unknown. The records remain in scope for #828.
- Verification — 44 focused failures on the old behavior. 292 offline
  tests passed including duplicate indices, column units, unknown and
  monetary units, both rung orders, coverage, and finite-positive controls.
  The generated data-method reference passed its freshness check. The PR
  evidence carries the larger private round-by-source comparison.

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

The source-free and documentation selection passed 187 tests. An independent
set calculation on the eight v0.20.0 ISA acquisitions reproduced 35,222
partial bills among 236,874 household-rounds with a payment across 41 rounds.
Counting took 0.09–0.33 seconds per country on that run.

A separate cold build with the initial payment fixes found 35,215 partial
bills and the same denominator. Niger 2018–19 retained 25,908 blank payments,
5,336 partial bills and 48 households with gaps and no payment. Checks used
the acquisition rows and household sets before aggregation. The default and
explicit purchase frames matched exactly. Country and Feature matched by
key and amount. Both total calls (reported and median-valued) retained the
same purchase disclosure on warm reads. These counts predate the restoration
of additional rounds.

### Combined check with four additional rounds

The eight-country run with #1997, #2000 and #2054 covers 45 rounds with
payments. Independent household sets on the acquisition inputs matched
`food_purchase_coverage` for both purchase calls and both total calls.
Of 253,836 household-rounds with a positive payment, 35,329 also have a
purchased food with a positive quantity and a blank or zero amount.
Value-only units are excluded from the gap check. Another 285 have
that gap and no positive payment. No purchase
lacked a household identifier. These are counts before survey weights.
A household contributing in several rounds counts once in each of them.

On the same inputs, the default and explicit purchase calls both
returned 3,433,519 rows. The reported total returned 3,645,764 and the
median-price total 4,480,002. The household evidence precedes those
three different reductions.

### What the six EHCVM rounds measure

The source check uses the seven Section 7B inputs for Burkina Faso,
Mali and Niger in 2018–19 and 2021–22. It compares the units and sizes
on the latest purchase and on consumption before applying the existing
#876 valuation. The residual subtracts own production and gifts. Mali
excludes the #1707 block. The Niger #1708 check includes the cover file.
Blank amounts and zeros remain distinct.

At the acquisition level 31,532 of 41,755 household-rounds with positive
payments have gaps. For 21,770 of those partial bills at least one gap
includes a purchase and consumption unit or size difference with both
keys observed and a positive latest bill and quantity. For 11,115,
all the visible gaps meet this criterion. A missing code or a spelling
difference between otherwise identical codes is outside this comparison.
The price coverage diagnostic does not assign a cause to any household.

The seven inputs give 117,289 unpriced source lines. Combining all-gap
groups accounts for a reduction of 106. A further 148 are grouped
with priced lines, giving 117,035 acquisition gaps. Nine of the
31,541 original partial bills no longer show a gap. The two counts
answer different questions. An independent reproduction reconciled the
six acquisition summaries, blank and zero counts, payments and source
counts. No purchase or price is changed by this measurement.

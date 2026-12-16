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

Before the Uganda unit correction the two purchase calls both
returned 3,433,519 rows. The reported total returned 3,645,764 and the
median-price total 4,480,002. The household evidence precedes those
three different reductions.

Restoring the Uganda records under #1990 adds 681 positive payments.
All 651 affected household-rounds already have a positive payment.
Across 45 rounds the inputs now include 3,833,770 positive payments
on 3,956,151 purchase rows. Neither the household counts nor the
quantity-gap counts change. The default purchase result contains
3,434,200 rows, the reported total 3,647,029 and the median-price
total 4,481,267.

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

### Unit and timing checks after the coverage audit

The two lots in #876 answer different questions. Neither the presence of
an amount nor a weight proves that a unit value for the week is available.
Keep these checks separate from the disclosure and the price estimator.

- Section 7B has 29 positive latest bills alongside a report of no purchase
  within 30 days. One contributes a unit value in Burkina Faso (#2087).
- Across six rounds, 148 purchase keys combine paid and unpriced inputs
  from distinct original products (#2088). Comparing the resulting unit
  values to those using only the paired quantity gives a median ratio of
  two (paired over served). Changing the denominator in a sensitivity
  calculation moves 91 nonpurchase median-price values in 89 household
  rounds. All purchase amounts remain unchanged.
- There are 61,488 source lines with a positive net purchase, positive
  last quantity and bill and an unsuccessful unit or size comparison.
  Match each lot at national product, unit and size under #1452, keeping
  the two Burkina Faso components separate. Use the native product code in
  2021–22 or a unique direct label link in 2018–19. Require different,
  complete keys and a mass for each lot from exact kg or survey weights.
  Exclude unresolved numeric labels, sized bare units, ambiguous meat
  cuts, salt, sugar and shea cells flagged in the country notes, size
  reversals above 5%, package mass discrepancies above twofold (#2086)
  and the #1708 quantity flag. This leaves 45,986 source lines.
- Every original gap passes this exploratory screen on 6,521 of the
  31,532 visible partial bills. Ignoring gaps hidden in combined entries
  would give 6,526. Requiring two contributing table entries per measured
  factor leaves 5,198. Multiple entries may share a stratum. There are
  3,001 bills with undated weights and 511 using a 2021 weight for a
  2018–19 purchase. A later measurement is no test of price stability.

The direct reconstruction and a second check of native codes, dictionaries,
medians and household memberships gave the same counts. Both checks retain
all source quantities and amounts. The coverage diagnostic does not attempt
to price these gaps.

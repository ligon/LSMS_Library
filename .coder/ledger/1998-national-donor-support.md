# Prior-art ledger for #1998 — food median support

2026-12-16. Ripgrep and Git floor at 11c6544da, including a3699a079,
292003ece and 24b96e0ad. No usable GitNexus index here.

## §1 Task, restated

Count distinct donors and observations behind each optional median-price
imputation in a single country's food acquisitions. Measure the effect of
alternative national support thresholds at round grain. Preserve all
reported payments, the existing ladder and the purchase-only default.

## §2 Existing machinery

| Symbol | Location | Reuse and check |
|---|---|---|
| food_acquired_valued | transformations.py L3527 | Use the same row-level amounts, sources and eligibility masks. Check against the ordinary transform. |
| _median_price_rung, _geo_key_tokens | transformations.py L3818, L3507 | Observe the actual positional cells, including unique keys for missing geography. Test duplicate labels. |
| median_price_valuation | transformations.py L9431 | Observe usable prices and recipient masks inside the existing ladder. Retain unconditional fallback. Run the crop and other generic controls. |
| Country._valuation_geo | country.py L4597 | Match Country's finer-to-coarser order, warning behavior and wave subset. Check the Nigeria example. |
| audit_quantities | quantity_audit.py | Follow its diagnostic convention and keep pricing decisions separate. |

Product paths are relative to lsms_library/. The original eight-country
analysis independently reconstructed cells in valuation.py. Use that for
validation without shipping a second median implementation.

## §3 Definitions in force

- STANDING.md §§3–4 and lsms_library/data_info.yml on item, household,
  cluster, quantity and wave keys. #585 values only nonpurchase candidates.
- #1984 requires measurable lots on both sides. #1254 keeps nominal prices
  in their own year. #1035 limits the Nigeria card weight to fractions.

## §4 Invariants and assumptions

- Keep acquisition order and duplicate keys. Count only eligible purchase
  observations. Repeated prices from one household count as one household.
  Count only known IDs and disclose absent axes.
- Do not pool countries, currencies or rounds. A support threshold applies
  to the national fallback only in the diagnostic comparison. A recipient
  whose imputation is withheld remains unvalued.
- No changes to declared weights, reported money, warnings, cache policy
  or default valuation. No publication of price-donor identifiers.

## §5 Reuse decision

An opt-in diagnostic observes the existing food ladder through a private
callback. Summaries use the exact assignment and counts. A separate
counterfactual table lets users compare national minimum counts.

## §6 Open questions

No default threshold is justified by concentration alone. A change in
the serving rule would require a separate decision.

### Phase 3 — verification

293 source-free checks passed. On a separate build of all 41 ISA rounds
after the initial payment fixes, the diagnostic reproduced reported
purchases, reported totals and the default optional median totals for
every round. Six countries also matched the unchanged row provenance
exactly. The revised Malawi and Mali series used independent grouped
controls. Estimated acquisitions at national price minima of 1, 5 and
10 numbered 802,451, 780,143 and 761,242 respectively. The latter two
left 22,308 and 41,209 additional acquisitions unvalued. The purchased
and reported totals stayed fixed in every scenario.

In Nigeria 2011Q1 two medium-sack purchases in one cluster support
NGN 5,950,000 in estimates. The five-price sensitivity changes the optional
total from NGN 40,284,160.91 to 32,904,394.36 and raises unvalued rows
from 111 to 413. All scenarios retain NGN 21,087,674.17 of purchases.
The 374 estimated kilogram rice rows had a median of 65 donor prices in
13 clusters. These figures precede the addition of new rounds.

### Combined check with four additional rounds

The eight-country run with #1997, #2000 and #2054 reconciled all 45
rounds with the corresponding purchase, reported-total and median-price
tables. The minimum applies only to the national fallback. Counts are
acquisition rows at the price selection step, before the expenditure
table combines any visits.

The additional 1,265 Uganda rows under #1990 all have reported values.
The 355,571 previously observed acquisition keys retain their amounts,
valuation sources and prices used for estimation. Uganda still has
14, 13 and 13 priced rows at the respective minima. The counts for
all 45 rounds below therefore remain unchanged.

| National minimum | Estimated | Unvalued | Additional unvalued |
|---:|---:|---:|---:|
| 1 | 836,056 | 11,736 | 0 |
| 5 | 812,260 | 35,532 | 23,796 |
| 10 | 791,939 | 55,853 | 44,117 |

For each round, every estimate withheld in a scenario adds one unvalued
row. The spending scenarios preserve recorded purchases and other
reported amounts. The Nigeria 2011Q1 medium-sack example still uses two
prices from one cluster for three estimates worth NGN 5,950,000. The
default continues to admit a single national observation.

### Check both sides of the map lookup (#2038)

A review of f04b8d2fa found an ambiguity that cannot be detected from
groups on the acquisition side alone. A single large cluster number can
round to a different number present only in the map. For a quantity of
three, two local prices of 40 and 100 give 210. The national price with
a third donor at 500 gives 300. The mistaken local match also evades a
national minimum.

At `_median_price_rung` in transformations.py, wave labels become text
and the map is reduced to one match per wave and cluster before the
diagnostic sees it. Check the original map for conflicting entries and
unknown keys. Allow repeated identical entries and missing area labels.
Check the actual join against exact source identities in the observer.
Keep the ordinary price estimator, reported amounts and geography
warnings intact. #2038 separately tracks the underlying estimator.

### Distinguish a supplied amount from an independent price

At aef85160f, the first branch in `food_acquired_valued` calls existing
amounts `reported`. The own-price branch combines a household's own
purchase rows. These describe what the calculation does to its inputs.
An input can already depend on other households' prices. For example,
Niger's 2018–19 `flagged-purchase-local-median` rule in
`countries/Niger/_/derivations.yml` records a prior valuation attempt
(#1708). A key can be present even when that attempt yielded no price.

Keep the served figures and the estimator unchanged. Check both the
number with that key and the number with a usable amount. Explain in the
guide and in the API which stage the payment and donor counts measure.
#2016 separately asks which prices qualify as independent evidence in
a Capéau–Dercon fit. Do not use the descriptive counts to answer that
question.

The Niger 2018–19 check counted 12,227 upstream local-median attempts,
including 2,872 with no resulting amount. The remaining 9,355 purchase
amounts contribute XOF 7,175,167 of XOF 46,636,756. A separate replay
of the valuation step matched every selected price, donor count,
household count and cluster count. Of 17,468 estimated acquisitions,
5,195 draw on groups with at least one such donor and 41 on groups with
no other donor. Removing these donors in a sensitivity check changed
1,220 estimates on common support and left four more unvalued. All
existing spending was held fixed. No eligibility rule was changed.

An independent reconstruction for #2084 links four district valuations
to 54 purchases in 11 clusters. The registered #1708 function selects the
same seven-report regional median for each purchase. All seven source
households are in four other districts. We verified the keys and selected
level and price against the source reports. Equal prices alone would not
identify the original contributors.

Malawi 2024–25 has 51 retained panel EAs with no cluster map entry
under #1275 R23 a. A match on the original sampling EA can still qualify
at the first level. Cold builds of v0.20.0 and this proposal reproduce
the same 1,694 estimates, their 10,471 contributing purchase records
and both comparisons with household cover responses in #2085. Of these
estimates, 201 have no donor in the same current district. For 46
the same holds at region level. This is a limit on interpretation,
independent of the map diagnostics in #2038.

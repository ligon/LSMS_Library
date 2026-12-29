# Niger ECVMA food amounts and unit evidence, #2025–#2029

Search tier used — git, the local ledgers and held ECVMA editions.

## §1 Task

Compare two influential answers with annual items. Check nominal sack
and bouillon measurements. Distinguish the effects of large quantities
on reported spending and optional valuations.

## §2 Prior art

- #1997 covers the visit-specific codes and the scoped warnings in
  `_/niger.py`. Verify the two affected items on the current data.
- Reuse the #2585 annual-file reader in `test_consumption_data.py`.
  Some households occur only in the annual items and cover.
- #2055, the #1042 mask, #2033, #2457 and `test_niger_ecvma_food.py`
  cover units and conversions. The #2335 CS07 notes distinguish a price
  for a variety from a measurement of a package in a household.
- Reuse `food_acquired_valued` and the #2084 withheld-candidate report.
  Compare before and after the separate #2596 geography change.

## §3 Definitions

See STANDING.md §3, CLAUDE.md, `lsms_library/data_info.yml` and
`Niger/_/recall.yml`. Two seven-day visits per ECVMA round differ from
EHCVM's split sample. #1487 pools four waves for the mass fit.

## §4 Invariants

STANDING.md §4 applies. Keep original bills and values accessible through
`derivation_inputs`. Preserve all quantities, units and visit keys.
Include EXTENSION in 2014 before counting matches. The 100-unit screen
measures influence only.

## §5 Decision

The maintainer approved two specific first-visit inferences. For #2025
withhold the 999,995 CFA flour bill on two heaps in 2011–12. It alone
of 173,856 positive amounts lacks an annual match. All 79 other flour
purchases from the visit match and the annual file omits all 144 exact
six- and seven-nine responses. For #2026 serve 600 CFA for the single
tiya of own-produced dry beans in 2014–15. Reversing 365/14 reproduces
the value using the producer's annual item. The annual calculation agrees
exactly on 393 comparison lines. The local median is 650 CFA for eight
one-tiya answers. Neither reconciliation establishes a general editing rule.
Test both visits, the #2084 exclusions, reported and total expenditure,
and the two links back to source. Purchases change only for the flour.
Keep the inferred weight hold for both package types. A cube's price
cannot identify a sachet's contents.

### Purchase price evidence

The #2147 registration check in `test_purchase_gap_valuation.py` caught
both omitted classifications on `4ce2b3bb7`. Under ruling R7, the flour
bill belongs to `withheld`. The amount for the beans comes from the same
household's annual record, so it is `own-evidence`. The eight neighboring
prices served only as a check. Neither record supplies a purchase price.
The flour has no amount and the beans are own production. The original
purchase pool, historical references and drift check stay in force.

## §6 Questions

The nominal sacks use the stated metric path. Any change to that path
or the five remaining high-quantity estimates needs a separate decision
and a new impact check. No evidence establishes a general decimal rule.

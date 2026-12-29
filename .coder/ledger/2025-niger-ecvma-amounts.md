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

STANDING.md §4 applies. Preserve reported amounts, units and visit keys.
In 2014 include EXTENSION before counting matches. One annual amount
implies about 600 CFA at 365/14. The reason for the change is unknown.
The 100-unit screen measures influence only.

## §5 Decision

Document the discrepancies and test the producer join. Keep purchases
separate from own production. Check both visits and the #2084 exclusions.
Keep the inferred weight hold for both package types. A cube's price
cannot identify a sachet's contents.

## §6 Questions

The nominal sacks use the stated metric path. Any change to that path
or the five remaining high-quantity estimates needs a separate decision
and a new impact check. No evidence establishes a general decimal rule.

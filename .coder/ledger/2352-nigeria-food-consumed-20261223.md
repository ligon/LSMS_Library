# 2352: food eaten in seven days, by source (`food_consumed`)

Branch `sweep/nigeria-food-consumed-20261223`, base development `74a1a3f92`; development
`490f2beb8` and `ead9c1d5a` merged in. Contract: `docs/guide/food-consumed.md`. Survey facts and counts:
`Nigeria/_/CONTENTS.org`, "food_consumed".

**Search tier used:** ripgrep and git; GitNexus is not available here.

## §1 Task, restated

Serve what Nigerian households ate in seven days (2016Q1, 2019Q1, 2024Q1) as a registered
table. Leave `food_acquired`, and the tables derived from it, as they are.

**The layout changed on 2026-12-23.** The first version (to `a583702ca`) served the stated
total, one row per listed food with a `Consumed` column and every No: 1,587,860 rows. The
maintainer decided on `food_acquired`'s layout instead, so that the two tables, and other
countries later, line up: index `(t, v, i, j, u, s)`, one row per source with a positive
amount, 258,187 rows.

## §2 Existing machinery

| symbol | what it does | decision |
|---|---|---|
| `nigeria.food_unit_labels`, `sized_food_unit`, `w5_food_unit` | unit code, size and "other" text to the label `food_acquired` serves | reused |
| `nigeria.food_conversion_kg_per_unit` | factor from `food_conv_w3` by item, unit and zone | reused |
| `nigeria.w5_metric_check` | a metric unit whose factor contradicts it (GH #2019) | reused |
| `nigeria.harmonized_food_labels` | item code to food name | reused |
| `nigeria.food_acquired_for_wave` | builds the same layout from the purchase questions | not called: it needs an expenditure and gives metric rows no kilograms; the rows are tested equal instead |
| `food_own_gift_7d` (GH #1840) | the W4 own and gift amounts, with their status | left in place; it overlaps, and is tested equal |

## §3 Decisions

| choice | why |
|---|---|
| `s='purchased'` is what was eaten from purchases | the question asked; `food_acquired` serves what was bought (GH #881) |
| no source, no row | the maintainer's decision; a missing row then means No |
| three 2016Q1 foods with no source are not served | they are registered with `rows: 0`, and `derivation_inputs` returns them. Not `s='other'`: in `food_acquired` that is another recorded source |
| four 2016Q1 foods whose sources fall short stay as recorded | a remainder would be an amount nobody stated |
| `Consumed`, `QuantityStatus`, `UnitCode` and the like are gone | the layout says the first two; the unit is decoded as in `food_acquired` |
| `KgFactor`, `KgFactorSource`, `RecallWindow` stay | a 2016Q1 factor is from another file, and the country's recall record describes `food_acquired`, purchases, own production and gifts together |
| no `attrs['recall']` on this frame | the record has one entry per country and wave, so a second one for this table needs a new axis in a generated file; `RecallWindow` already says 7 days |
| a line without a Yes or No, an amount on a No, a negative or infinite amount, a blank household or food key, a repeated key, or a Yes without a source outside 2016Q1 raises | each would make a missing row ambiguous |

## §4 Invariants

- Never add this table to `food_acquired`; no derived food table reads it.
- Never read the purchase questions here (W3 Q3, W4 Q9, W5 Q7), nor their unit or factor.
- `food_conv_w3.dta` is named in the 2015-16 block (`conversion:`) so that it is part of the
  wave's cache hash; the hook reads it by path.
- Another country can join by declaring the table: the canonical entry asks only for
  `Quantity` and `RecallWindow`.

## §5 Verification

Cold builds in private roots; base is development `490f2beb8`; the
tests of this table also ran after the merge of `ead9c1d5a`.

- **Every released amount is served once**, with its household, food and source: 81,219,
  95,828 and 81,140 rows. Country, Wave and Feature return the same rows.
- **The guide's Yes/No table equals the released answers** in every cell of all three visits.
- **Own production and gifts equal `food_acquired`** on all 50,748 rows: same key and amount,
  and the same kilograms on the 48,570 where both have them. The 1,650 with kilograms only
  here are 2016Q1's metric units. 2019Q1 equals `food_own_gift_7d` on all 19,909.
- **No other Nigeria table moves**: 25 tables, 5,573,879 rows, frame-equal. `food_acquired`,
  `food_own_gift_7d` and the derived food tables are also equal with this module
  replaced by one that raises. 24 of 24 mutants of the module and the three blocks are killed.
- **Hashes.** Nigeria only: 26 of 583 tables, 260 of 2,462 wave tables (against 179d73893); build fingerprint 1 of
  51 (the new table), framework imports 0 of 38.
- **Cost.** Warm 1.5 s, 26 MB (the first version: 7.2 s, 293 MB).
- **Other countries' shares** in the guide are measured on the raw files, in units that match.

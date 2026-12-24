# 2352: Nigeria's seven-day food total (`food_consumed`)

Branch `sweep/nigeria-food-consumed-20261223`, base development `74a1a3f92`.
Contract: `docs/guide/food-consumed.md`. Survey facts and counts:
`Nigeria/_/CONTENTS.org`, "food_consumed".

**Search tier used:** ripgrep and git; GitNexus is not available here.

## §1 Task, restated

Serve Q1 (eaten or not) and Q2 (total amount, all sources) of the post-harvest food section
for 2016Q1, 2019Q1 and 2024Q1 as a registered table, with Q2's own unit and factor. Leave
`food_acquired` and the tables derived from it as they are.

## §2 Existing machinery

| symbol | what it does | decision |
|---|---|---|
| `nigeria.food_unit_labels`, `sized_food_unit`, `w5_food_unit` | unit code, size and "other" text to the label `food_acquired` serves | reused |
| `nigeria.food_conversion_kg_per_unit` | factor from `food_conv_w3` by item, unit and zone | reused |
| `nigeria.w5_metric_check` | a metric unit whose factor contradicts it (GH #2019) | reused, for every round |
| `nigeria.harmonized_food_labels` | item code to food name | reused |
| Ethiopia `food_away` (GH #2323) | screen as `Consumed`, a module of its own, guide page | pattern followed |
| Nigeria `food_own_gift_7d` (GH #1840) | the W4 seven-day own and gift amounts | left alone: it holds parts, not the total |

No table in `lsms_library/data_info.yml` already meant "eaten, all sources".

## §3 Decisions

| choice | why |
|---|---|
| name `food_consumed` | what the question asks; `food_acquired` is about sources |
| every released line, a No included | a No is an answer; without it "not eaten" and "not listed" look alike |
| `Consumed` and `QuantityStatus` | as `food_away`; No, blank, zero and unusable stay apart |
| `u` is a column, not an index level | one line per food, and a No has no unit |
| YAML block and a hook, not a script | one file per round; no Makefile edit |
| W3 and W4 from the CSV files | as `food_acquired`; the `.dta` twins are 32-bit floats |
| a repeated key, an amount on a No or an unknown answer raises | none occurs; a new release that has one needs a person |
| 2016Q1's metric factors from the unit | the table's own metric rows hold the same numbers; a test reads them |

## §4 Invariants

- Q2 is a total over sources: no `s` level, and no derived food table reads it.
- Never Q2 with the purchase's unit or factor (W3 Q3, W4 Q9, W5 Q7).
- `attrs['recall']` describes `food_acquired`; this table has `RecallWindow`.
- `food_conv_w3.dta` is named in the 2015-16 block (`conversion:`) so that it is part of the
  wave's cache hash; the hook reads it by path.

## §5 Verification

Cold builds in private roots; base `74a1a3f92`.

- **Every released line is served.** For the three visits the served keys, answers, amounts,
  unit codes and (2019Q1, 2024Q1) factors equal the raw files. Country, Wave and Feature
  return the same 1,587,860 lines.
- **`food_acquired` and its derived tables do not move.** With this table's module replaced by
  one that raises, `food_acquired`, `food_expenditures`, `food_quantities`, `food_prices` and
  `food_own_gift_7d` build and are frame-equal to base.
- **Every other Nigeria table is frame-equal to base**: 25 tables, 5,573,879 rows.
- **Against `food_acquired`** (own production and gift rows whose amount equals the total):
  same unit on 49,229 of 49,230 lines and the same kilograms on all 47,141 where both have
  them. 1,570 of the 2016Q1 lines have kilograms here and none there, nearly all metric
  units: `food_acquired` leaves those to the unit name.
- **What it adds.** 10,754, 9,835 and 9,134 foods eaten (2016Q1, 2019Q1, 2024Q1) have no
  `food_acquired` row at all.
- **Hashes.** Nigeria only: 26 of 580 tables, 260 of 2,446 wave tables; build fingerprint 1 of
  52 (the new table), framework imports 0 of 38. Nigeria rebuilds once.
- **Mutants.** 23 of 23 caught.
- **Cost.** Cold 50 to 100 s; warm 7.2 s, 293 MB; the country parquet is 3.9 MB.

# Prior-Art Ledger: GH #2457, Malawi 2019-20 food units "Other (specify)"

**Search tier used:** ripgrep + git

## §1 Task, restated
Unit code 23 of 2019-20 food took one average published weight whatever the household wrote. Each line is weighed by its text.

## §2 Existing machinery
| symbol | what it does | reuse / extend / new |
|---|---|---|
| `malawi.published_food_factors`, `attach_food_factors` | the join by region, food and unit (GH #2398) | reuse; the text takes the place of the code |
| `malawi._metric_kg_factor`, `transformations.KNOWN_METRIC`, `_parse_explicit_metric` | read a metric label | reuse |
| `2024-25/_/food_borrowing.py` | approved rule for 2024-25, by exact text | unchanged |
| `malawi.specify_text_factors`, `attach_specify_factors` | figures by text, and the order | new |

## §3 Definitions in force
- The order and the reasons: `Malawi/_/CONTENTS.org`, 2026-12-24. Decision B of GH #2457 replaces part of GH #1074.

## §4 Invariants
- Lines with a listed code are untouched (1,057,149 checked). No average over texts.
- `Unknown` has no published weight (GH #1074).

## §5 Open
- A volume counts as a mass for solid foods: that is the shared reader, for all countries.
- Rows read from the text carry no `Derivation` key; the text is the served `u`.

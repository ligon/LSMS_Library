# Prior-Art Ledger: GH #2398, Malawi's food lines and the published kilograms of their own food

**Search tier used:** ripgrep + git

## §1 Task, restated
`food_acquired.Quantity_kg` joined the published factors on the raw unit code and the nearest spelling of the food.
2013-14's padded codes found nothing; 2016-17 and 2019-20 gave some foods another food's factor. Each line whose food
and unit are in the published table gets that factor; no line gets another food's.

## §2 Existing machinery
| symbol | what it does | tested? | reuse / extend / new |
|---|---|---|---|
| `malawi._norm_unit_code` | one spelling of a unit code (`'9'`, `'09'` -> `'09'`; `'6B'` -> `'06b'`) | yes | reuse |
| `local_tools.conversion_table_matching_global` | nearest-spelling match | yes | no longer called by any country; left in place |
| `malawi.food_acquired_to_canonical` | `Quantity_kg` = quantity x `cfactor_{source}` | yes | reuse, unchanged |
| `2024-25/_/food_borrowing.py` | approved 2024-25 rule: item number and equal names | yes | unchanged |
| `malawi.published_food_factors`, `attach_food_factors` | the join | `tests/test_gh2398_malawi_kg_join.py` | new |
| `malawi.recorded_food_lines` | drops empty food lines first | `tests/test_malawi_recorded_food_lines.py` | new, own branch |

## §3 Definitions in force
- Published factors: `2010-11/_/ihs3_conversions.csv` (ledger 2369) and 2019-20's `ihs_foodconversion_factor_2020.dta`.
- Which food reads which: `<wave>/_/kg_factor_items.csv`; the reasons are in `CONTENTS.org`, 2026-12-23.

## §4 Invariants
- The list and the published table name the same foods; two published cells never answer one line. Both raise.
- Raw unit codes are never rewritten.
- Cache cost, measured against 1b4aef8b2: 27 of 579 table keys and 162 of 2,436 wave keys move, all Malawi's.
- A unit-23 factor of 2019-20 was still the mean over its specify texts; replaced on 2026-12-24 (GH #2457).

## §5 Reuse decision
| quantity | decision | reason |
|---|---|---|
| food names | written list | a cutoff on spelling cannot tell fish from milk |
| fish by variety | only where the document prints the form, variety and unit code | the rest is the maintainer's choice |

## §6 Open questions
For the maintainer: small dried and large fresh heaps, the other fish, shelled groundnuts in 2016-17, cuts of meat in 2019-20,
and whether 2024-25's rule should read a written list as well. Numbers in the PR.

# 2176: Nigeria 2016Q1 community prices, two numberings of the containers

Ruling (maintainer, 2026-12-24, option A): `u` of 2016Q1 is the container of the household
form's numbering; the printed label is kept in a column of its own; every changed price is
marked; prices do not change. It replaces the first ruling of the same day (keep the
recorded labels and mark the rows), which was never merged.

Second ruling (maintainer, 2026-12-24, "Derica->Tin"): number 14, "TIN", is `tin` in 2015Q3
and 2018Q3 too.

## Baseline

- `community_prices.u` was the community file's own label, without its size.
- `u_native` in `crop_disposition` (Burkina Faso, Ethiopia, Mali) is "the unit as the file
  records it: its value label", beside a harmonized `u`. The meaning is the same, so the
  name is reused. `Feature('community_prices')` had no such column.
- `Derivation` marks constructed values; the new `u` is one.
- No library function joins community prices to household units. Checked in
  `transformations.py`, `crop_valuation.py`, `ehcvm.py`, `feature.py`,
  `_food_expenditure_coverage.py` and Nigeria's food scripts.

## What the forms and files say

| source | 11 | 12 | 20 | 30 | 80 | 90 |
|---|---|---|---|---|---|---|
| 2015Q3 community form p. 20 and both files | Paint rubber | Milk cup | Congo small | Mudu small | Piece small | Heap small |
| 2015Q3 household form p. 39 and file | same | same | same | same | same | same |
| 2016Q1 household form p. 53 and file | same | same | same | same | same | same |
| 2018-19 community forms and files, both visits (size kept apart) | Paint rubber | Milk cup | Congo | Mudu | Piece | Heap |
| **2016Q1 community form p. 30 and both files** | Congo | Paint rubber | Mudu small | Derica small | Heap small | Bunch small |

- 2012-13: the planting community form has a numbering of its own (Mudu 5, Congo 7,
  Paint rubber 8); the harvest community form prints no numbered containers.
- The released label lists of 2015Q3 (community) and of the 2016Q1 purchase unit also
  hold 22 Mudu large and 32 Derica large, and the household list holds 15 Tin and 33
  Derica very large. The printed forms do not. No household record uses 15, 22, 32 or 33.
- So for 22 and 33 (8 rows) the household file, unlike the form, gives the same
  container as the community card.
- 2015Q3's community files have no label for 31 and 42, which its records use; the
  printed form has both (Mudu large, Derica large).

## Agreement of 2016Q1 community prices with household purchases of 2016Q1

Purchases with a number from 11 to 112 and a real cluster; the quotation is the
cluster's median for the food.

| | bills | with a price | by number | within 2x | by printed unit and size | within 2x |
|---|---:|---:|---:|---:|---:|---:|
| shelled maize | 153 | 131 | 96 | 93 | 0 | |
| all foods | 34,347 | 28,866 | 13,912 | 88% | 1,031 | 58% |
| location 1 | 34,347 | 20,205 | 10,025 | 90% | 688 | 68% |
| location 2 | 34,347 | 13,698 | 6,315 | 87% | 452 | 46% |
| seven-day intake, all foods | 50,141 | 42,304 | 20,423 | | 1,482 | |

"Within 2x" includes exactly twice or half, with a tolerance of 1e-6 on the logarithm.
1,522 of the 13,912 bills are exactly there, so without a tolerance rounding decides
(the first version of this table said 83% and 54%). Strictly under twice it is 77%
and 51%.

**The printed unit does no better than an unrelated one.** A bill set against the same
cluster's prices of the same food in other containers (neither its number nor its printed
name) is within 2x in 55% of 14,576 pairs; matched by printed unit it is 58%.

## The same place six months earlier

Same cluster, food and location slot in 2015Q3 and 2016Q1, both with a number 11-112:

| slot | pairs | same number | price ratio, within 2x | same printed container | within 2x |
|---|---:|---:|---|---:|---:|
| 1 | 10,763 | 6,958 | 1.00, 94% | 316 | 59% |
| 2 | 3,763 | 2,343 | 1.00, 92% | 93 | 52% |

The number repeats more often than the container in 468 of 482 clusters, less often in
4 and equally in 10. It does so in every state.

## Where the two readings compete

Each price is turned into a price per kilogram twice, with the weight (wave's own
`food_conv_w3`, own zone) of the household card's container and of the printed one.
Only rows where the two weights differ by a factor of 1.5 or more are judged. The
reference is the cluster's median price per kilogram of the same food, from records in
**other** units than either reading. The closer reading wins. The 2015Q3 reference leaves
out prices in grams or centilitres (12,870 of 35,536 rows): they are for a package whose
size was not recorded. Bills in grams stay in; their quantity is recorded.

| judged against | rows | household card | community card | within 2x, household / community |
|---|---:|---:|---:|---|
| 2016Q1 purchases | 2,681 | 2,073 (77%) | 603 | 67% / 26% |
| location 1 | 2,065 | 1,596 | 465 | 69% / 27% |
| location 2 | 616 | 477 | 138 | 60% / 21% |
| 2015Q3 community prices | 2,618 | 2,138 (82%) | 480 | 65% / 21% |
| location 1 | 2,023 | 1,633 | 390 | 65% / 22% |
| location 2 | 595 | 505 | 90 | 66% / 17% |
| 2016Q1 purchases, weights 3x apart | 1,784 | 1,522 (85%) | 257 | 67% / 11% |

The rest are ties. Each reference judges about one changed row in eight (13%), the two
together one in five.

What the test gives where the numbering is known:

| control | rows | household card wins |
|---|---:|---:|
| against purchases: 2015Q3 community prices | 2,637 | 73% |
| against purchases: the same, renumbered by the community card | 3,254 | 16% |
| against 2015Q3: household purchases | 6,987 | 83% |
| against 2015Q3: the same, renumbered by the community card | 7,100 | 20% |

2016Q1 (77% against purchases, 82% against 2015Q3) sits where the household numbering
puts it.

- **States.** The household card wins in 36 of 37 states against purchases and 35 of 37
  against 2015Q3. Osun is the exception both times (30 of 70, 20 of 63). It is number 20
  alone: without it Osun has 24 against 10 and 19 against 19. That number also misjudges
  Osun's own household purchases (1 of 55 right; the other numbers 154 of 171), whose
  numbering is not in doubt: the zone's weight for a small congo does not fit Osun. By
  repeated number Osun follows the household card, 299 against 43. Adamawa is close
  against 2015Q3 (43 against 48), but 47 against 12 against purchases, and there the
  number repeats 59 times and the container never.
- **Clusters.** Of 302 clusters with 8 or more verdicts, 15 have more for the community
  card (7 in Osun). In 14 of the 15 the number repeats from 2015Q3 more often than the
  container; the other, 29/2910/350, has 5 against 6.
- **Foods.** The household card wins in 43 of 49 foods against purchases and 45 of 53
  against 2015Q3. The clearest exception is dried fish (5 of 30, 5 of 24), then frozen
  fish against purchases (52 of 119).
- **Numbers.** Weak or contrary: 14, 20, 52, 60, 61 and 112, and 72 against 2015Q3. These
  hold few rows or two containers of close weight. 12, 30, 31, 80 and 81 carry the result.

Limits: prices of other units differ per kilogram for good reasons (small measures cost
more); clusters where only one unit is recorded are not judged; numbers without a weight
(Congo without size, Mudu medium) are not judged. The cards cannot be told apart row by row.

## Built: the household card's container

- 20,447 of 26,586 rows change `u`: Heap to Piece 5,557, Bunch to Heap 5,235, Derica
  to Mudu 1,825, Milk cup to Cigarette cup 1,753, Paint rubber to Milk cup 1,546, Kobiowu to
  Tiya 1,352, Mudu to Congo 898, Stalk to Bunch 684, Congo to Paint rubber 578, Piece to
  Bowl 338, Tiya to Derica 332, Bunch to Stalk 276, Cigarette cup to tin 47, Bowl to
  Kobiowu 26. Location 1: 15,162; location 2: 5,285.
- `nigeria.W3_PH_HOUSEHOLD_UNIT_CARD` is the printed card plus the four numbers only the
  file's label list has (15, 22, 32, 33). A test compares it with the file's whole list.
- The 8 rows with 22 and 33 keep Mudu and Derica. That list is not independent evidence:
  the four numbers it adds are exactly those the community card has and the printed
  household card lacks, and no household record uses them.
- `u_native` is the label in the price file, verbatim, on all 26,586 rows. It holds the
  size, which `u` never did here.
- Key `Nigeria::community_prices::w3-c8-household-numbering`. `derivation_inputs` returns
  the recorded number, both labels and the price, on the served key.
- `UnitCodeConflict`, the mark of the first ruling, is not built. It would be True on
  exactly the rows with the key, and `u_native` says what was printed.

### What speaks against it

- No document states which list the enumerators used.
- 8 of the 20,455 priced records numbered 11 to 112 use a number that the printed household
  card lacks. The list they had was not exactly that card.
- That the number fits is the evidence. That the printed container fits in 58% of matches
  is no counterweight: an unrelated container fits in 55%.
- Only about one changed price in five could be tested by its price per kilogram; the rest
  go by analogy. Osun and dried fish do not fit well.

### Number 14: "Tin" or "Derica"

`tin` in every round of this table since the second ruling:

| table and round | source | before | served |
|---|---|---|---|
| `community_prices` 2016Q1, 47 rows | number 14, household card "Tin" | Cigarette cup | `tin` |
| `community_prices` 2015Q3, 39 rows | number 14, "TIN" | Derica | `tin` |
| `community_prices` 2018Q3, 131 rows | number 14, "TIN" | Derica | `tin` |
| `community_prices` 2019Q1, 2023Q3, 2024Q1: 776, 855 and 642 priced rows | the joint label "DERICA/TIN" | Derica | Derica |
| `community_prices` 2011Q1 and 2013Q1, 1,800 and 1,753 rows | a tin printed in the item's name (coffee, milk) | `tin` | `tin` |
| `food_acquired` 2015Q3 and 2016Q1, 118 and 30 rows | number 14, "TIN" | `tin` | `tin` |

The change is one entry in `_COMMUNITY_UNIT_LABELS`, which only `community_prices` reads. The
harvest decoder `_canon_unit` still reads "TIN" as Derica in `crop_production`; not asked.

A tin is not a derica:

- The survey's 2015-16 weights exist for three of the foods concerned: number 14 is 19.5 kg
  (rice), 9.5 (dry pepper) and 9.6 (melon), and a derica 0.04 to 2.0 kg.
- Milk powder at number 14 costs 800 (3 rows). Household purchases of number 14 cost 850 (7).
- Of 27 rows with a 2015Q3 price for the same place, food and slot, 8 have number 14 there
  and none has 13, the household card's cigarette cup.
- The size of the tin is not recorded and plainly varies: 19 coconut oil rows cost about 120,
  one row of rice 4,500. No single weight fits.

## Proof

Cold builds of every Nigerian table at `d302d4a1f` (before) and `d23a6b76d` (after). The after
side also holds a merge of development `386da1360`, which changes no Nigerian file.

- `community_prices`: 280,230 rows both sides, keys unique. 2016Q1: 26,586 rows, price and
  size equal; `u` differs on 20,447, all and only those marked; the other marks are kept.
  Outside 2016Q1 exactly 170 rows differ, in `u` only, Derica to `tin`: 39 in 2015Q3 and 131
  in 2018Q3. `u_native` is empty there.
- The other 24 tables of Nigeria are equal, value for value.
- Hashes against `386da1360`: 26 of 586 tables and 260 of 2,483 wave tables move, all Nigeria;
  0 of 53 build and 0 of 38 import fingerprints.
- Household agreement on the served `u`:

| household purchases | before: matched | within 2x | after: matched | within 2x |
|---|---:|---:|---:|---:|
| raw price answers (34,347), container name, size ignored | 1,648 | 55% | 20,472 | 85% |
| served `food_acquired`, containers, size and case ignored | 3,043 | 67% | 21,867 | 84% |
| served `food_acquired`, containers, labels as served | 51 | 94% | 51 | 94% |

The 88% in the table above matches the number itself, so also the size; `community_prices`
keeps the size out of `u`, and pooling sizes costs the difference. The last row is the limit of
a naive join: the household label carries the size ("small heap") and this table's does not.

Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-r28/ngc8/` (`check.py`,
`adj3.py`, `served.py`, `cmp12.py`, `cards.py`, `pdf.py`).

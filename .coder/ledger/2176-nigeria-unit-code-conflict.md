# 2176: Nigeria 2016Q1 community prices, two numberings of the containers

Rulings: keep the recorded labels and mark the rows (maintainer, 2026-12-24);
name and rule of the mark (scrum master, 2026-12-24).

## Baseline

- `community_prices.u` is the community file's own label, without its size.
- Marks elsewhere are optional True/False columns (`ResidenceMissingCode`,
  `Departed`). `Derivation` is for constructed values; nothing here is constructed.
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

The rest are ties. Each reference judges about one marked row in eight (13%), the two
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

## Draft only: serving the household card's container

Not built; for the maintainer to decide.

- 20,447 of 26,586 rows would change `u`: Heap to Piece 5,557, Bunch to Heap 5,235, Derica
  to Mudu 1,825, Milk cup to Cigarette cup 1,753, Paint rubber to Milk cup 1,546, Kobiowu to
  Tiya 1,352, Mudu to Congo 898, Stalk to Bunch 684, Congo to Paint rubber 578, Piece to
  Bowl 338, Tiya to Derica 332, Bunch to Stalk 276, Cigarette cup to Tin 47, Bowl to
  Kobiowu 26. The 47 rows need the choice below.
- The 8 rows with 22 and 33 would keep Mudu and Derica: the household file's label list has
  the same containers. That list is not independent evidence: the four numbers it adds to
  the printed card are exactly those the community card has and the household card lacks, and
  no household record uses them.
- They also count, a little, against the change: 8 of the 20,455 priced records numbered 11 to
  112 use a number that the printed household card lacks. The list the enumerators had was
  not exactly that card.
- What speaks for the household numbering is that the number fits. That the printed container
  fits in 58% of matches is no counterweight: an unrelated container fits in 55%.
- The per-kilogram test judges about one marked row in eight; the rest go by analogy.
- No two rows would share a key. Each community file has one row per cluster and food.
- Prices would not change, only what they are the price of.
- The printed label would be kept in a column of its own, for example `u_recorded`, and the
  change registered as a derivation (`Nigeria::community_prices::w3-c8-household-numbering`)
  whose inputs are the recorded number, its printed label and the price.

### The 47 rows with number 14: "Tin" or "Derica"

What the tables serve today:

| table and round | source | served |
|---|---|---|
| `community_prices` 2015Q3, 39 priced records | number 14, "TIN" | Derica |
| `community_prices` 2018Q3, 131 priced records | number 14, "TIN" | Derica |
| `community_prices` 2019Q1 | number 40, "DERICA/TIN" | Derica |
| `community_prices` 2011Q1 and 2013Q1, 1,800 and 1,753 rows | a tin printed in the item's name (coffee, milk) | `tin` |
| `food_acquired` 2015Q3 and 2016Q1, 118 and 30 rows | number 14, "TIN" | `tin` |

The evidence says that number 14 follows the household numbering (a tin, not a cigarette
cup), and that a tin is not a derica:

- The survey's 2015-16 weights exist for three of the foods concerned: number 14 is 19.5 kg
  (rice), 9.5 (dry pepper) and 9.6 (melon), and a derica 0.04 to 2.0 kg. Only these weights
  say that a tin is not a derica.
- Milk powder at number 14 costs 800 (3 rows). Household purchases of number 14 cost 850 (7).
- Of 27 rows with a 2015Q3 price for the same place, food and slot, 8 have number 14 there
  and none has 13, the household card's cigarette cup.
- The size of the tin is not recorded and plainly varies: 19 coconut oil rows cost about 120,
  one row of rice 4,500. No single weight fits, the survey's 9.6 kg included.

Choices:

1. **Derica**, as 2015Q3 and 2018Q3. One rule for number 14 in this table; keeps a label
   that the evidence is against, and mixes tins with 332 derica rows.
2. **`tin`** in 2016Q1 only. Right for these rows and equal to `food_acquired`; number 14
   then differs between rounds of the same table.
3. **`tin`** for number 14 in 2015Q3 and 2018Q3 too (170 priced records). One rule, equal to
   `food_acquired`. It changes two rounds the question does not concern, so it is a separate
   change. 2019Q1's joint "DERICA/TIN" stays Derica.

Recommended: 3, as its own change before or with the relabelling; otherwise 2.

### What the mark would then mean

It would cover the same 20,447 rows, with the meaning reversed in one respect: `u` would be
the household numbering's container, and the label printed for the community form would be in
the new column. True would say "the two numberings disagree, and `u` follows the household
one". The advice against joining to household units would go: both sides would then follow one
numbering, on the evidence above and not on a producer's statement. The derivation key would
sit on the same rows, so the mark would add nothing for a reader who has the key. It can stay,
with a new note, so that code written for it still works. If the maintainer keeps the recorded
labels, nothing about the mark changes.

## Built

- `nigeria.W3_PH_HOUSEHOLD_UNIT_CARD`, `nigeria.unit_code_conflict`, the `household_card`
  entry of a price frame, and `UnitCodeConflict` in both schemas.
- The household numbering is the printed card plus the four numbers only the file's label
  list has (15, 22, 32, 33). A number in neither is not judged (NA; no such row).
- 20,447 marked rows: 15,162 at location 1 and 5,285 at location 2. The 8 rows with 22 and
  33 are False (ruling of the scrum master, 2026-12-24).
- Nigeria's caches rebuild once; no other country's.
- False says only that both numberings give a container of the same name. 988 of the 6,139
  False rows are "other (specify)", which names none, and 1,664 are packets, whose size the
  table does not carry.

Scripts: `/global/scratch/users/ligon/tmp/sue-compute/scripts-r28/ngc8/` (`check.py`,
`adj3.py`, `cards.py`, `pdf.py`), at `8319f9e48`.

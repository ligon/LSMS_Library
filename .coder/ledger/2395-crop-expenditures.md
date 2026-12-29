# Prior-art ledger: `crop_expenditures` (GH #2395)

The plan (step 1) and what was built from it (step 2). The design is Sue's comment on GH #2395, approved by the maintainer on 2026-12-24. The maintainer's later answers of the same day reached this lane through Sue and are marked **approved** below. What Sue decided is marked **settled**. The last five points were approved the same day, and the compost rule after that (§4.10). The 2026-12-25 decision on seed purchases in Niger is also in §4.10.
Base: GitHub `development` `48d407485`. The historical counts below are from cold builds of `plot_inputs`, `crop_production`, `sample` and `cluster_features` at that commit, unless it says "source file".
The scripts are in `bench/research/crop_expenditures/`; the name in brackets after a number is the script that prints it. Behind every median stands its number of purchases or sales, as (n).
The first version, at `219a93767`, had errors in §4 and §11: they are named where they are corrected. Numbers in §4.2 to §4.9 are those the decisions were taken on; **the numbers of the table as built are in §4.10**.

**Update on 2026-12-25.** Sections 2, 3, 4.10 and 14 give the results with the Niger payments of #2479. The earlier trials, the historical comparison in §4.10 and the CSV retain the inputs used for those decisions. The guide gives the current results.

**Search tier used:** ripgrep and git. GitNexus was not used.

## §1 The task

`Country(c).crop_expenditures()` and `Feature('crop_expenditures')()`: what a household paid for crop inputs, and what the inputs it used were worth, bought or not. Calculated at read time from `plot_inputs`, with `crop_production` for the last price step of seed. `plot_inputs` does not change. First countries: Burkina Faso, Mali, Niger.

Two demands shape it. Its purchase view must be what Metrology fits, with no disguise. And a Metrology fit must be able to replace the default prices or unit sizes without rebuilding the table.

## §2 The table

### Household table (the default call)

Index `(t, v, i, input, j, grade, u)`.

- `j` is the crop, for seed; `(not crop-specific)` otherwise. `Country('Mali').plot_inputs()` spells this level `crop`, and `Feature` renames it. The new table uses `j` from the start, so both routes agree.
- `grade` is `improved`, `not improved` or `as_reported`. It is needed because the design prices improved and saved seed separately. Of the three countries only Mali's EAC-I rounds tell them apart; everywhere else it holds one value.
- `u` is the recorded unit and describes **every** quantity in the row. So a purchase in another unit than the use is a row of its own. Payments and values then both add up over a household, and nothing is converted to make them meet.

| column | meaning |
|---|---|
| `Expenditure` | what was paid, as recorded |
| `Quantity_purchased` | how much was bought, in `u` |
| `Quantity` | how much was used, bought or not, in `u` |
| `Price` | price of one `u` |
| `Value` | `Quantity` x `Price` |
| `Price_source` | which step gave the price: the one per-row carrier |
| `Price_level` | `v`, `District`, `Region`, `country`, or blank for an own price |
| `Price_households` | number of OTHER households behind it; NA where only reports were counted (a fit) |
| `Price_note` | why the row has no value, or what to know about it: a closed list, below |

The table stamps no `Derivation` of its own: `Price_source` already says how price and value were made, maps to registry keys as `crop_valuation._KEYS` does, and `attrs` lists the ones used. **One exception, settled:** where the payment or quantity in `plot_inputs` was itself corrected, the key of that correction is carried along in `Derivation` (§5). CLAUDE.md says two carriers must never both fire on one row. I read that as: never two for the same number. Here `Derivation` would speak for `Expenditure` or a quantity, and `Price_source` for `Price` and `Value`. The registry entries and `data_info.yml` say so.

`Price_note` is a closed list, `crop_expenditures.NOTES`; the guide explains each. Several on one row are joined by `; `. All are counted per round in `attrs`, with the value of their rows. A row without a value always keeps its recorded quantity and unit.

A payment asked for the use itself (seed, Mali 2017-18) stands on the row of that use, in its unit. The plan would have put it on a row of its own in unit `Unknown`, 2,137 of them.

With `units='iu'`, the five columns `food_acquired` uses (`_food_iu.IU_COLUMNS`) are added. `u` stays.

### Purchase view: `crop_expenditures(view='purchases')`

One row per purchase line that `plot_inputs` serves. Index `(t, v, i, input, j, grade, u, purchase_obs)`, with `u` the unit **bought**. Columns `Expenditure`, `Quantity_purchased`, `Region`, `District`, `pair`. `purchase_obs` is needed where rows share a key without it: 351 rows in Mali 2014-15, 1,698 in 2017-18, 434 in Niger 2011-12 and 22 in 2014-15. (The plan named Niger only.)

`pair` says whether payment and quantity can be divided. Only `complete` ever prices anything.

| | complete | no quantity | no payment | payment 0 | no unit | neither | all |
|---|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 7,689 | | | | | | 7,689 |
| Burkina Faso 2021-22 | 5,003 | | | | | | 5,003 |
| Mali 2014-15 | 1,522 | 5 | 16 | 39 | 15 | 449 | 2,046 |
| Mali 2017-18 | 5,053 | 2,789 | | 1 | 7 | 840 | 8,690 |
| Mali 2018-19 | 5,359 | 3 | 3 | | | 1 | 5,366 |
| Mali 2021-22 | 4,790 | 11 | | | | | 4,801 |
| Niger 2011-12 | 0 | 592 | 4 | 9 | 2,678 | 87 | 3,370 |
| Niger 2014-15 | 2,854 | 2 | 2 | 13 | | 1 | 2,872 |
| Niger 2018-19 | 4,557 | | | | | | 4,557 |
| Niger 2021-22 | 3,593 | | | | | | 3,593 |

`counts.py`. Burkina Faso's 12,692 is the trial's number of purchases.

## §3 How the views come from the served rows, by country

| | rows of the household table | use only | use and purchase, one unit | purchase in another unit |
|---|---|---|---|---|
| Burkina Faso 2018-19 / 2021-22 | 23,190 / 12,382 | 15,501 / 7,379 | 7,376 / 4,839 | 313 / 164 |
| Mali 2014-15 / 2017-18 | 10,623 / 30,844 | 9,026 / 23,643 | 578 / 5,327 | 1,019 / 1,874 |
| Mali 2018-19 / 2021-22 | 12,625 / 12,530 | 7,260 / 7,729 | 5,244 / 4,672 | 121 / 129 |
| Niger 2011-12 / 2014-15 | 12,303 / 8,253 | 9,156 / 5,394 | 5 / 2,717 | 3,142 / 142 |
| Niger 2018-19 / 2021-22 | 13,490 / 12,593 | 8,933 / 9,000 | 4,468 / 3,408 | 89 / 185 |

Payments add up to exactly what `plot_inputs` serves in all ten rounds (for example 336,932,360 CFA in Burkina Faso 2018-19).

**Burkina Faso.** `Farm-level` rows are the household's own totals (section 16b): use, purchase and payment on one line, one purchase. The plot rows (16a, GH #1696) are separate answers about the same inputs and carry no purchase. They are never added to the totals. In 2018-19 code 5 is labelled `Charrettée` for use and `Charrette` for purchases (`Burkina_Faso/_/CONTENTS.org`, GH #1740: "Those reported distinctions are not folded"); §4.2 says how they price each other. The 2021-22 payments are the panel households only.

**Mali.** Two shapes in one country.
- 2018-19 and 2021-22 (EHCVM): as Burkina Faso.
- 2014-15 and 2017-18 (EAC-I): use is on the **plot** rows and is summed; `Farm-level` rows hold only the household's purchase, with no use and `u` = `Unknown`. This is declared per round, not guessed. 4,131 and 12,361 table rows add two or more plots.
- 2017-18 seed payments sit on the plot rows, with no quantity bought (2,789 rows). The question (`s11cq12`) is about "ces semences", the seed used on that line, so the payment belongs to the quantity used.
- `cluster_features` has no `District`, so the ladder goes cluster, region, country.

**Niger.** The two ECVMA rounds have `Farm-level` totals and payments (#2479). In 2011-12 the purchase unit is unknown. Five household keys happen to have an unknown use unit too. This does not establish that the units match. In 2014-15 the questionnaire records the purchase unit. The 2,854 complete lines give 2,842 household prices after summing purchases in the same unit. 2018-19 and 2021-22 (EHCVM): complete purchases. In 2021-22 the units `Charrette Bovine` (bought) and `Charrette bovine` (used) look like one unit in capitals, and are not known to be: the first version of this plan said so and was wrong. For use, code 5 is a donkey cart (`Charrette asine`) and code 6 an ox cart; for purchases, code 5 is the ox cart and code 13 the donkey cart, while the printed purchase form has one plain cart at code 5. `Niger/_/CONTENTS.org` (GH #1751): "This is not a verified case-only difference." So they are never merged. 1,680 rows stay without a value (881 donkey carts of manure; 799 ox carts, 523 of manure and 276 of compost). They are counted, and the guide says why. 23 manure totals of 98 are already NA (GH #2343).

**An input reported on plots but with no household line** (EHCVM rounds): Burkina Faso 170 of 9,389 and 250 of 5,225 household-inputs; Mali 416 of 7,464 and 32 of 5,841; Niger 68 of 3,515 and 9 of 2,306. 262 of Mali's 416 are the plot label `DAP et autres engrais inorganiques`, which the household form splits differently, so serving them could count one bag twice. **Settled:** they are left out, counted in `attrs`, and named with these counts in the guide.

## §4 Where the values come from

### 4.1 The steps

1. The household's own purchase, in the same unit or through a stated size (`own`, `own_stated_size`).
2. Mali 2017-18 seed: the payment for the seed used (`payment_for_use`), for that household and line only.
3. The median of at least 3 OTHER households, at cluster, district (keyed with region), region, country (`local_median`, `local_median_stated_size`).
4. Seed only: the median price of the crop sold, on the same ladder (`crop_sales`, `crop_sales_stated_size`). Where a sale was in a container, the kilograms the survey itself gives for it are used, as `crop_valuation` does. With stated sizes alone, 5,427 seed rows of Mali 2017-18 and 2,867 of 2014-15 stay blank; with these kilograms 309 and 162, before the cotton rule (`saleskg.py`).

### 4.2 The rules, all approved or settled on 2026-12-24

They hold for every round and country alike. No round, cluster or household is named in the code. The registry names rounds in three places, each with its evidence: the Burkina Faso cart, the Mali 2017-18 seed question, and the list of mixed categories.

**Unit slips get no value (approved).** The same number is often recorded for use and purchase in units 1,000 times apart. Household 3210130 used "1250 Tonne" of NPK and bought 1,250 in another unit: 375 million CFA, in a round of 1,353.
- *No price goes up a size.* Sizes fall in three bands: under 50 g or ml; up to 200 kg or L, with every unit that states no size; above that. A price may be carried down (kilogram to gram), never up (gram to kilogram, kilogram to tonne).
- *The 100-times rule.* A use more than 100 times the 90th percentile of that input in that round, in kilograms or litres, gets no value. The cell needs 30 uses, and the reference is at least 1. This is Site Q's own rule, read in kilograms.

The rows stay in the table with their recorded quantity and unit. Only the value is empty; `Price_note` says why, and `attrs` counts them.

| | rows left without a value | of these by the 100-times rule | million CFA, before / after |
|---|---|---|---|
| Burkina Faso 2018-19 | 43 | 7 | 1,157.1 / 596.6 |
| Burkina Faso 2021-22 | 5 | 0 | 314.2 / 291.9 |
| Mali 2014-15 | 5 | 2 | 217.7 / 187.6 |
| Mali 2017-18 | 16 | 0 | 1,101.3 / 1,028.4 |
| Mali 2018-19 | 17 | 6 | 1,545.6 / 676.9 |
| Mali 2021-22 | 20 | 1 | 1,134.6 / 596.7 |
| Niger 2011-12, 2014-15 | 0, 0 | 0, 0 | 26.6, 17.6, unchanged |
| Niger 2018-19 | 2 | 0 | 113.6 / 113.1 |
| Niger 2021-22 | 3 | 0 | 70.1 / 63.9 |

The effect is larger than the lost rows: a row whose wrong price came from a smaller unit takes its next price instead. (`final.py`. The first version of the plan also stopped prices going down. With that the two rules cost 906 rows of the first design; without it they cost 116, at the same totals.)

**Own prices and purchases far from the usual (approved).**
1. An own price more than 10 times off the local median is replaced by the local median. Exception: one that is too HIGH is kept when the household used at most twice what it bought in that unit. Then the same wrong unit stands on both sides, and the value is simply the payment.
2. A purchase more than 10 times off its country median (cells of 5 or more) prices nobody. Exception: one that is too LOW may still price rows of its own cluster.

Tested on about 10,760 fertilizer rows of the EHCVM rounds that can be compared with the household's own plot answers (`uniform.py`); a row is "off" when it is more than 10 times away from them:

| rule | rows off |
|---|---|
| nothing screened | 473 |
| part 2 without its exception, no exception in part 1 | 424 |
| the same, with too-high own prices kept | 296 |
| Sue's version | 300 |
| any screened purchase may price its own cluster | 336 |
| **the approved rule** | **296** |

The own price was the better one in 147 of 167 cases where it was too high and the use matched the purchase; the local median in 29 of 30 other too-high cases, and in 64 of 70 too-low ones (`wild.py`).

**What this test does not show.** The exception for low purchases was chosen after seeing Mali 2017-18, where whole clusters wrote kilograms as sacks. There it takes 66 rows, for which households paid 2.1 million, from 159 to 6.3 million. The scored rounds cannot confirm it: with and without it they give the same 296. And Mali 2017-18 has no second answer to compare with.

The first version said of the purchase screen that "it hardly matters". That was wrong: with the unit-slip rules in place it moves Burkina Faso 2018-19 from 567 to 454 million, and Mali 2017-18 from 1,036 to 1,242.

**Cotton seed (approved).** Sales of the cotton harvest never price cotton seed, in any round or country. What is sold is seed cotton with its fibre; what is sown is another good. In Mali 2017-18 households paid a median of 31 CFA per kg of cotton seed (n = 789: the 787 lines in Kg that Sue counted, and 2 in grams), against 250 for the harvest (n = 153). Effect: 348 rows and 18.2 million in Mali 2017-18, 86 rows and 1.5 million in 2014-15; no other round used such a price. (I had told Sue about 400 for the harvest. That came from one large row; the median is 250.)

**Burkina Faso 2018-19 carts (approved).** `Charrettée` (use) and `Charrette` (purchase) price each other, for manure and compost, in that round only. The unit shown stays as recorded. Evidence for the registry: both are code 5 of the same section. Of 131 households that used carts and bought the input, 120 bought it in code 5, 73 of them the same number they used (Sue's count in the source file). No document says the two are the same load.

| | rows valued | price rests on | price used, median, CFA | million |
|---|---|---|---|---|
| Manure | 2,284 | 104 own; 17 cluster, 687 district, 873 region (3 to 18 other households); 603 country (102) | 2,000 (from 105 purchases) | 62.4 |
| Compost | 1,537 | 8 own; 30 region (3); 1,499 country (**8 other households**) | 1,750 (from 9 purchases) | 23.5 |

The compost price rests on 8 households, and `Price_note` says `few buyers`. Compost is an entry of its own, so it can be left out alone (`carts.py`).

**Mali 2017-18 seed (settled).** The payment on a seed line is divided by the seed used on that line, for that household only, under its own label. It never prices anyone else. 2,138 rows, 39.7 million. The first version said the survey never asked about free seed. It did (`eaci17_s11dp1`, by household and crop): of the 2,787 lines with a quantity and a payment, 1,119 were supplied by an institution, 83 were gifts and 1 has no record. Those lines keep their payment, are counted in `attrs`, and the guide mentions them (`mali_seed.py`).

**Mixed categories (settled).** A category named "other" mixes products. Other households price it only where 30 or more hidden purchases could be priced and half came within a factor of 1.5. A category that fails in one round takes own prices in every round of that country, and so does a round where it cannot be tested. The list is written in the registry with its scores; it is never worked out at read time (`proposed.py`; purchases priced / median error in logs, bar .405):

| | priced by others | own purchase only |
|---|---|---|
| Burkina Faso | `DAP et autres engrais inorganiques` 2021-22 (43 / .223) | `Other phytosanitary` (.266 in 2018-19, fails at .592 in 2021-22); `Autre crop` (1.386, .771); `Autre céréale`, `Autre tubercule` (not testable) |
| Mali | `Other inorganic` 2014-15 (267 / .077), 2017-18 (709 / .031); `Other organic` 2017-18 (34 / .103); `DAP et autres` 2018-19 (702 / .090), 2021-22 (238 / .125); `Autre tubercule` 2018-19 (44 / .255) | `Other organic` 2014-15 (22 priced), 2018-19 (12 / .778); `Other phytosanitary` (.426, .505); `Autres semences` (.615, .803); `Autre céréale` (not testable); `Autre tubercule` 2021-22 (21 / 1.386) |
| Niger | `Autre crop` 2018-19 (368 / .365), 2021-22 (260 / .262); `Other phytosanitary` 2018-19 (68 / .059) | `Autre céréale`; `Other phytosanitary` 2021-22 (not testable) |

Two of these need a second look, see §11: `Other organic` in Mali and `Autre tubercule` in Mali each pass in one round and score badly, on too few purchases to count, in another.

**Kept from the first version.** A purchase or use that Site Q flags neither prices nor is valued (ruling R11's precedent). Suspect or estimated payments and coupon purchases never price anything. An own price with no local median to check it is used, and noted.

### 4.3 Totals

Million CFA, rule by rule; the last approved column is the plan's total (`final.py`):

| | as first designed | carts, list, seed | unit slips | cotton | **own price: all approved rules** | ten largest rows | with §11, 1 to 3 |
|---|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 1,353.0 | 1,157.1 | 596.6 | 596.6 | **540.9** | 7% | 540.9 |
| Burkina Faso 2021-22 | 394.8 | 314.2 | 291.9 | 291.9 | **294.7** | 5% | 294.7 |
| Mali 2014-15 | 193.1 | 217.7 | 187.6 | 186.1 | **183.2** | 19% | 139.4 |
| Mali 2017-18 | 1,108.5 | 1,101.3 | 1,028.4 | 1,010.2 | **1,017.1** | 7% | 879.9 |
| Mali 2018-19 | 1,842.7 | 1,545.6 | 676.9 | 676.9 | **564.6** | 8% | 565.1 |
| Mali 2021-22 | 1,161.5 | 1,134.6 | 596.7 | 596.7 | **557.9** | 6% | 557.5 |
| Niger 2011-12 | 26.6 | 26.6 | 26.6 | 26.6 | **26.6** | 9% | 26.5 |
| Niger 2014-15 | 17.6 | 17.6 | 17.6 | 17.6 | **17.6** | 4% | 17.6 |
| Niger 2018-19 | 113.7 | 113.6 | 113.1 | 113.1 | **110.4** | 6% | 110.4 |
| Niger 2021-22 | 70.3 | 70.1 | 63.9 | 63.9 | **64.0** | 6% | 64.0 |

The last column takes the three proposals before the maintainer as Sue put them: doubtful units, the screen on crop sales, watermelon sales. My wider version of the third, all vegetables and melons, would change Niger 2011-12 to 26.1 and 2014-15 to 17.4, and no other figure.

Mali 2014-15 rises at the second step because a mixed category takes own prices only, and three households there had bought "Other organic" in grams and used kilograms (cluster 819: "50 Gramme" for 15,000 CFA). The unit-slip rules take those rows out again.

Of Mali 2017-18's 1,017.1 million, 137.1 are rows with a doubtful unit (§4.6): 879.9 without them.

### 4.4 Rows by step, under all approved rules

| | own | payment for use | cluster | district | region | country | crop sales | blank | valued |
|---|---|---|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 7,435 | | 628 | 4,999 | 4,851 | 3,912 | | 1,052 | 95.4% |
| Burkina Faso 2021-22 | 4,855 | | 78 | 1,603 | 1,876 | 2,749 | | 1,057 | 91.3% |
| Mali 2014-15 | 546 | | 4 | n/a | 370 | 88 | 5,031 | 3,565 | 62.9% |
| Mali 2017-18 | 3,149 | 2,138 | 442 | n/a | 5,630 | 3,111 | 13,295 | 1,205 | 95.8% |
| Mali 2018-19 | 5,185 | | 722 | n/a | 4,210 | 831 | 1 | 1,555 | 87.6% |
| Mali 2021-22 | 4,624 | | 826 | n/a | 4,114 | 1,653 | | 1,184 | 90.5% |
| Niger 2011-12 | | | | | | | 5,889 | 3,272 | 64.3% |
| Niger 2014-15 | | | | | | | 5,520 | 2,591 | 68.1% |
| Niger 2018-19 | 4,464 | | 2,015 | 3,603 | 2,047 | 1,039 | | 233 | 98.3% |
| Niger 2021-22 | 3,406 | | 1,697 | 4,158 | 548 | 244 | 18 | 2,337 | 81.2% |

Why rows are blank:

| | mixed category | fewer than 3 other buyers | bought only in other units | nobody bought it | Site Q or 100 times | unit names nothing |
|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 / 2021-22 | 942 / 289 | 37 / 582 | 65 / 185 | | 8 / 1 | |
| Mali 2014-15 / 2017-18 | 175 / 110 | 0 / 204 | 2,101 / 108 | 1,096 / 635 | 37 / 0 | 156 / 148 |
| Mali 2018-19 / 2021-22 | 1,506 / 1,127 | 6 / 13 | 34 / 41 | 0 / 1 | 9 / 1 | 0 / 1 |
| Niger 2011-12 / 2014-15 | 40 / 52 | | | 3,219 / 2,539 | | 13 / 0 |
| Niger 2018-19 / 2021-22 | 15 / 35 | 100 / 69 | 116 / 2,231 | | | 2 / 2 |

The 86 and 348 cotton rows of Mali are inside "nobody bought it". Rows stopped by a size band count as "bought only in other units". Mali 2014-15's pesticides have no purchase served (§7). Niger 2011-12 and 2014-15 have a price for seed only.

### 4.5 Crop sales as a price for seed

Price of the seed over price of the crop, 10 or more of each, per kilogram or per Tiya (`ratio.py`; purchases / sales behind the two medians):

| crop | Burkina Faso 2018-19, 2021-22 | Mali 2017-18, 2018-19, 2021-22 | Niger 2018-19, 2021-22 |
|---|---|---|---|
| **Cotton** | **0.12** (408 / 473), **0.19** (189 / 144) | **0.12** (789 / 153), **0.24** (323 / 476), **0.12** (344 / 293) | |
| **Watermelon** | | **156** (23 / 13) in 2017-18 | |
| Groundnut | 1.60 (57 / 202), 2.38 (16 / 327) | 3.33 (375 / 88) in 2017-18 | |
| Maize | 1.73 (125 / 65), 2.50 (51 / 156) | 2.44 (105 / 48), 4.00 (41 / 195), 1.67 (26 / 80) | |
| Millet | 1.56 (61 / 30) in 2018-19 | 1.67 (263 / 69), 1.92 (63 / 207), 1.48 (28 / 98) | 1.50 (766 / 53), 1.50 (640 / 33) |
| Sorghum | 1.33 (75 / 87), 1.87 (10 / 137) | 1.25 (105 / 37), 1.76 (17 / 118), 1.41 (22 / 39) | 1.25 (447 / 21), 1.75 (438 / 11) |
| Rice | 1.04 (55 / 51), 1.50 (10 / 64) | 1.75 (897 / 104), 1.60 (251 / 244), 1.47 (223 / 79) | |
| Cowpea and beans | 1.50 (242 / 436), 1.56 (45 / 213) | 2.00 (108 / 15), 1.67 (52 / 56), 1.05 (65 / 36) | 1.67 (1,213 / 1,112), 1.56 (1,078 / 715) |
| Sesame | 1.00 (87 / 197), 2.00 (13 / 146) | 1.33 (23 / 33), 1.23 (17 / 61), 1.00 (18 / 53) | 1.21 (65 / 223), 1.42 (90 / 104) |

- Only cotton and watermelon are far off, in opposite directions.
- Everything else lies between 1.0 and 4.0, mostly near 1.6. So seed valued at crop sales is usually too LOW, by about a third. The guide will say so. No factor is applied.
- Mali 2014-15 and Niger 2011-12 and 2014-15 have no seed purchases with a price, so their ratios are borrowed from other rounds. In those three rounds and Mali 2017-18, 2,534 rows (9.4 million CFA) are of crops tested nowhere in the country.

**Crops where the fruit, root or leaf is sold and a seed is sown** (`fruit.py`). Rows and value resting on their sales today. Without those sales all of them are blank: nobody else's purchase of that seed is on record.

| | rows | CFA | the crops: rows / CFA |
|---|---|---|---|
| Mali 2014-15 | 51 | 8,820 | watermelon 23 / 1,875 (8 sellers); chili 17 / 4,274; melon 5 / 2,525; pepper 3 / 109; tomato 3 / 36 |
| Mali 2017-18 | 149 | 49,612 | watermelon 29 / 5,917 (13 sellers); okra 118 / 41,660; cabbage 1 / 2,000; carrot 1 / 35 |
| Niger 2011-12 | 324 | 409,713 | okra 75 / 139,432; onion 44 / 97,282; sorrel 160 / 83,900; pepper 7 / 64,135; tomato 21 / 16,235; squash 5 / 3,323; carrot, melon, lettuce, eggplant, chili, jaxatu, cabbage 12 / 5,406 |
| Niger 2014-15 | 261 | 237,751 | sorrel 157 / 111,432; okra 69 / 94,800; tomato 5 / 18,982; onion 10 / 6,997; pepper 6 / 2,329; melon 5 / 2,269; lettuce 1 / 533; squash 8 / 411 |

Burkina Faso and the EHCVM rounds of Mali and Niger have none. What seed payments there are all come from Mali 2017-18 (seed over crop, payments / sales): watermelon 156 (23 / 13), carrot 121 (6 / 5), cabbage 108 (4 / 5), beet 100 (5 / 5), onion 7.9 (2 / 2), tomato 7.6 (1 / 2), okra 3.8 (18 / 7), chili 1.7 (1 / 2), lettuce 0.3 (7 / 7). None for melon, squash, pepper or sorrel.
Yam, cassava, potato and sweet potato are planted as what is sold, or a cutting of it: 110 rows, 848,375 CFA in the four rounds; ratios 1.5 (2 / 3), 0.6 (3 / 5), none, 1.4 (18 / 9).

**A crop sale can have a unit slip too.** In Mali 2014-15, 45.8 of the 183.2 million are groundnut seed in Koulikoro (173 rows) at 6,000 CFA per kg. The price comes from 3 sellers who wrote the price of a sack as that of a kilogram. The region's 37 groundnut sales, taken per kilogram (most were sacks, converted with the survey's own kilograms), have a median of 109. See §11 for the proposed rule. (I first tested such a screen with a fault, sales per sack and per kilogram compared with each other, and it seemed to drop a third of the sales. It drops 51 of 756 lines.)

**State of the crop.** `crop_valuation` separates dry from fresh. The `condition` columns record shelled, unshelled, grain or ear, not dryness; in the four rounds where crop sales price seed the condition of the sale is almost always blank. So it cannot be used here (`fresh.py`).

### 4.6 Kilograms written as sacks: rows that stay wrong

In Mali 2017-18 whole clusters recorded fertilizer in `Sac` that must be kilograms (issue draft, §15). 67 rows in 7 clusters, 137.1 million CFA, 13% of the round, are priced from outside their cluster at a real sack's price. They stay wrong until `plot_inputs` corrects the unit. (I first reported 46 rows and 87 million. That count left out compost, manure and `Other organic`.)

They can be found without naming a cluster (`doubt.py`): a row priced from outside its cluster, where the cluster has 3 or more purchases by other households in the same unit (seed left out), at least half of them more than 10 times BELOW their country median. Over all ten rounds this marks those 67 rows and one more (Mali 2021-22, a pesticide in grams, 0.3 million).
- They get `Price_note` = `unit doubtful`, and the guide shows the total both ways: 1,017.1 and 879.9 million.
- The test was set after seeing these clusters. A few of the 67 have small quantities (1, 9, 11) and may be real sacks.
- It misses household EACI17_421005 (600 Sac of DAP, 7.2 million), whose cluster is not in the pattern.

### 4.7 The largest rows, read one by one

The ten largest values of each round under the approved rules, 100 rows, against the household's payment and its plot answers (`largest.py`). I also read 30 under earlier rules.

| | agrees | quantity or unit wrong | payment wrong | price wrong or doubtful | nothing to compare, or unclear |
|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 1 | 9 | | | |
| Burkina Faso 2021-22 | 8 | 1 | | | 1 |
| Mali 2014-15 | | | | 10 | |
| Mali 2017-18 | | 10 | | | |
| Mali 2018-19 | | 5 | 4 | | 1 |
| Mali 2021-22 | 1 | 7 | | 2 | |
| Niger 2011-12 | | | | | 10 |
| Niger 2014-15 | | | | | 10 |
| Niger 2018-19 | 5 | 1 | | 1 | 3 |
| Niger 2021-22 | 5 | 1 | | | 4 |
| all | 20 | 34 | 4 | 13 | 29 |

**So of the 71 large rows that can be judged, 20 are right** (read again under one definition in §4.10: 20 of 73)**.** The rules removed the errors of 1,000 times; errors of 10 to 100 times are still there, and the largest rows are where they collect. Together the ten rows are 4 to 19% of a round. By type:
- *Quantity or unit.* 40,000 Kg used for what the plots call 40 sacks (3290160); 25 Tonne for 25 Kg (169017); all ten of Mali 2017-18 are kilograms as sacks.
- *Payment.* A digit too many (343009: 4,700 kg for 10.3 million); one household, three rows (414001).
- *Price.* Two are the groundnut sales of §4.5. Eight are manure in Mali 2014-15 at 250 CFA per kg, below. Two are herbicide in grams at about 1,000 CFA per gram in Mali 2021-22.
- *Nothing to compare.* Seed in Niger, such as "50 sacks of 50 kg" of millet. Doubtful, but the survey has no second answer.

Seven of these 100 rows would be right at the household's own, too-low price, because it wrote the same wrong unit for use and purchase (3290160, 4930157, 246001, 474011, 271001, 303001, 103001): 27.9 million now, 0.9 million paid. A mirror rule for low prices would fix these and break others: where use and purchase match and there is a second answer, the local median was nearer in 35 of 41 fertilizer rows and in 20 of 24 sprays (`low.py`). No rule is added.

**Manure in Mali 2014-15.** 97 rows used in Kg take 250 CFA per kg, 63.4 million, a third of the round. The price rests on 26 purchases whose amounts look like fertilizer (50 to 150 kg at 200 to 300). In later rounds a kilogram of manure cost 10 (n = 9), 12 (n = 17) and 7 (n = 5). The source label really is organic manure, so this is not our mapping. See §11.

### 4.8 First check against the trial

Burkina Faso, the trial's own household folds, 12,558 of its 12,692 purchases found again in the purchase view (`folds.py`). Median absolute log error, this ladder / the trial's column A on the rows it shares:

| | urea | NPK | herbicide | pesticide | manure | cotton seed | cowpea seed |
|---|---|---|---|---|---|---|---|
| 2018-19, no screen | .083 / .079 | .093 / .092 | .132 / .128 | .231 / .231 | .493 / .493 | .431 / .433 | .297 / .293 |
| 2021-22, no screen | .128 / .129 | .119 / .119 | .156 / .156 | .341 / .341 | .416 / .416 | .589 / .589 | .207 / .207 |
| 2018-19, purchases screened | .082 / .077 | .091 / .090 | .132 / .126 | .235 / .235 | .483 / .483 | .418 / .423 | .296 / .293 |
| 2021-22, purchases screened | .128 / .128 | .119 / .120 | .153 / .154 | .341 / .339 | .418 / .418 | .524 / .524 | .207 / .207 |

Without the screen, the two agree to the last digit wherever every purchase was found again (fungicide, manure, maize, cotton 2021-22, cowpea 2021-22, groundnut, pesticide 2021-22). All other differences are .006 or less. This replaces the comparison in the first version, which hid one purchase at a time and so was not like for like. The trial scored purchases, not uses, so it could not see the unit slips of §4.2.

### 4.9 Two more marks, asked for by Sue with the go for step 2

**`plots disagree`** (`disagree.py`). In the six EHCVM rounds the household gave its total and, on another form, an answer per plot. A row is marked when the two differ more than 10 times. They can be compared when every unit on both sides states a size in kg or in L, or is the same label. A bare sack states no size. For mineral fertilizer it is taken as anything from 25 to 50 kg, because 2,056 of the 2,066 purchases in a sack of stated size are; otherwise as 25 to 100. The row is marked only if no size in the range brings the two within 10 times. The other four rounds have no second answer.

| | rows that can be compared | marked, with a value | million | share of the round | without them | the value is just the payment: rows, million | total too high, other price: rows, million |
|---|---|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 6,497 of 22,877 | 131 | 38.0 | 7.0% | 502.9 | 95, 6.1 | 12, 31.4 |
| Burkina Faso 2021-22 | 3,687 of 12,218 | 29 | 6.8 | 2.3% | 287.9 | 20, 5.9 | 5, 0.9 |
| Mali 2018-19 | 5,326 of 12,504 | 267 | 23.0 | 4.1% | 541.6 | 191, 17.5 | 26, 5.0 |
| Mali 2021-22 | 4,526 of 12,401 | 163 | 24.6 | 4.4% | 533.2 | 124, 10.3 | 7, 13.9 |
| Niger 2018-19 | 1,463 of 13,401 | 7 | 0.3 | 0.2% | 110.2 | 4, 0.1 | 1, 0.2 |
| Niger 2021-22 | 1,477 of 12,408 | 6 | 1.1 | 1.7% | 63.0 | 4, 0.2 | 1, 0.9 |

Most marked rows are "35 Kg" for 36 sacks, with the payment for 36 sacks: the unit is wrong, the value is right. The values that are wrong are 52 rows and 52.3 million. The mark finds 11 of the 38 rows judged wrong in §4.7. With sacks of up to 100 kg it would find less (23.2, 14.8 and 18.4 million in the first and the two Mali rounds) and miss household 3290160.

**A price unlike the other rounds** (`rounds.py`). A cell (input, crop, grade, unit; 5 or more purchases) whose median is more than 10 times off the median of the same country's other rounds. Of 175 cells in recorded units that can be compared it marks 7, and 2 more per kg:

| cell | medians, CFA (purchases) | rows priced from it, million |
|---|---|---|
| Mali, manure, Kg, 2014-15 | 250 (26), against 10 (9), 12 (17), 7 (5) | 91, 63.3 |
| Mali, herbicide, Gramme, 2021-22 and 2018-19 | 1,000 (27) and 40 (28) | 11, 8.4 and 9, 0.1 |
| Niger, `Autre crop` seed, Boîte, 2018-19 and 2021-22 | 3,333 (21) and 300 (5) | 35, 0.07 and 10, 0.02 |
| Mali, `Autres semences`, Gramme, 2018-19 and 2021-22 | 1,070 (10) and 40 (5) | none, own prices only |

The two found per kg: Burkina Faso, `Autre tubercule` seed per kg, 2,000 (25) and 80 (7), own prices only. With two rounds the rule marks both and cannot say which is off. Of 265 comparable cells of crop sales it marks none. Manure is 88% of the value it marks.

### 4.10 The table as built

**Approved on 2026-12-24, the last five points.** All are the default, without a switch.
1. *Doubtful units* (§4.6). The 68 rows have no value until `plot_inputs` is corrected.
2. *Crop sales.* A sale more than 10 times off its country median, in cells of 5 or more, prices nobody. It is compared per container with sales in that container, and per kilogram where the survey gives its kilograms; off in either form, it prices nothing in any form.
3. *Vegetables and melons.* Their sales never price their seed, as for cotton.
4. *Totals too high by the household's own plot answers* (§4.9). The 52 rows have no value. The 438 whose value is the payment keep it. There are three wordings: `value is the payment`, `total too high`, `total too low` (114 rows, value kept).
5. *A price unlike the other rounds* (§4.9). The cell is noted. Its rows lose their value only where two or more other rounds agree with each other, within 10 times. That is one case today, manure in Kg, Mali 2014-15, 91 rows. Nothing else is blanked: herbicide in grams, `Autres semences`, `Autre tubercule` and Niger's `Autre crop` have two rounds each, so both rounds are only noted. Niger's fungicide and sesame seed per kilogram add two more such pairs after #2479. Across the three countries, 14 of 347 comparable cells are flagged (6 of 141 in Mali, 2 of 84 in Burkina Faso, 6 of 122 in Niger).

| million CFA | §4.3 | as built | rows with a use | with a value | paid |
|---|---|---|---|---|---|
| Burkina Faso 2018-19 | 540.9 | **509.2** | 22,877 | 21,801 | 336.9 |
| Burkina Faso 2021-22 | 294.7 | **293.8** | 12,218 | 11,156 | 219.5 |
| Mali 2014-15 | 183.2 | **67.1** | 9,604 | 5,876 | 72.6 |
| Mali 2017-18 | 1,017.1 | **858.9** | 28,970 | 27,432 | 294.3 |
| Mali 2018-19 | 564.6 | **560.0** | 12,504 | 10,923 | 334.0 |
| Mali 2021-22 | 557.9 | **543.6** | 12,401 | 11,209 | 315.6 |
| Niger 2011-12 | 26.6 | **26.0** | 9,149 | 5,563 | 36.1 |
| Niger 2014-15 | 17.6 | **79.4** | 8,111 | 7,863 | 28.7 |
| Niger 2018-19 | 110.4 | **110.2** | 13,401 | 13,167 | 43.2 |
| Niger 2021-22 | 64.0 | **63.1** | 12,408 | 10,070 | 26.3 |

`tests/test_crop_expenditures.py` holds these totals and counts. `parity.py` compared the module with the prototype behind §4.2 to §4.9, before the five points were added: the same rows, and the same value on all but 12. Those 12 are Burkina Faso 2018-19 carts of other inputs than manure and compost, which the prototype pooled and the approved rule does not.

**The largest rows before #2479.** §4.7 found 51 of 71 not right, and a second reading, of the built table, 39 of 63. The two differ mostly because other rows are on top now, and a little because I kept only counts and did not judge alike. So I read both lists again under one definition and kept the verdict and reason for each row (`2395-largest-rows.csv` beside this file, 131 rows; `Value` is the plan's for rows only in its list).

- *Right:* a payment for the whole amount, or plot answers within twice the total, and a price within three times the usual one. Crops named "other" have no usual price.
- *Wrong or doubtful:* the plots, the payment or the price contradict the value. In Mali 2017-18, fertilizer used by the 150 sacks or more counts as kilograms (§4.6).
- *Nothing to compare:* neither. In Mali 2014-15 and 2017-18 the total is the sum of the plot answers, so they are no second answer.

| rows | right | wrong or doubtful | nothing to compare | all |
|---|---|---|---|---|
| in both lists | 20 | 23 | 26 | 69 |
| only in the plan's list | 0 | 30 | 1 | 31 |
| only in the table's list | 8 | 15 | 8 | 31 |
| **the plan's list** | 20 | 53 | 27 | 100 |
| **the table's list** | 28 | 38 | 34 | 100 |

So the rules of §4.10 took 29 wrong rows and no right one off the top. (The other two rows left by a tie with a row of the same value.) Of the 31 that came up, 15 are wrong too. The table's list was read again after the compost rule below: in Mali 2014-15 seven compost rows left it and seven others came up (1 right, 2 wrong, 4 nothing to compare). The one called right has a payment for 1,100 of its 1,200 kg. By round, right / wrong / nothing to compare: Burkina Faso 6 / 4 / 0 and 8 / 2 / 0; Mali 1 / 4 / 5, 0 / 10 / 0, 0 / 8 / 2 and 3 / 7 / 0; Niger 0 / 0 / 10, 0 / 0 / 10, 5 / 2 / 3 and 5 / 1 / 4. Of the 38, 12 carry a note and two carry `plots disagree`. *After question 34* the compost row of 2017-18 (EACI17_259005, wrong, with a note) is gone, and EACI17_851003 came up: 150 sacks of DAP, paid 2,250,000 for the 150, and 375,000 for 25 of urea. By the round's rule of 150 sacks it would count as kilograms, but nobody pays 15,000 for a kilogram; I call it right. So 29 right, 37 wrong, 34 with nothing to compare, and of the 37, 11 carry a note. The table above is the reading before that. One person read these rows, and the limits are a choice.

**Review with Niger payments (#2479).** The raw slots and the two public views were checked independently. In 2011-12 all ten values and their rankings stood. The historical CSV's reasons for ranks 2, 3 and 5 need qualification. These households reported positive payments and rank 6 reported zero. None has a purchase unit, so none can supply a price. All 5,565 values then came from seed prices based on crop sales. Among the 7,865 values then in 2014-15, only nine came from crop sales, 2,652 used own prices and 5,204 used other households' prices.

**Subsequent Niger Q42 decision.** Treating 14 uses of 99 as missing
reduces 9,161 positive uses to 9,149 and 5,565 valued uses to 5,563.
The value falls by 153,600 CFA. Payments remain at 36,071,855 CFA.
The new key refers to use alone. The five lines also carrying a suspect
purchase key retain that restriction.

One dry-season seed estimate of 114,000 CFA leaves the top ten. The
first nine stay in order. The new tenth is 112,903 CFA, bringing the
ten to 2,390,452 CFA. The uncertain rainy-season line accounts for
39,600 CFA. Restoring only that line gives 5,564 estimates worth
26,001,903 CFA with the same ten highest values. All values on keys
shared by the two tables stayed identical.

The 2014-15 ranking now accounts for 21,388,500 CFA in ten rows. We checked all ten against the raw use, purchase and gift fields. Ranks 1, 2, 3 and 6 through 10 are wrong or doubtful. Rank 4 passes the payment and price checks (120 litres at 10,000 CFA each), though the quantity is large. Rank 5 lacks a second answer on the 50 sacks of millet. The resulting tally across ten rounds is **30 right, 45 wrong or doubtful, 25 with nothing to compare**. Of the 45, 15 have a price note and two say `plots disagree`. The historical CSV describes the older inputs.

**Seed purchases in grams, Niger 2014-15 (approved 2026-12-25).** The preceding review describes #2470 before this change. Two 500-gram onion seed uses were valued at 7.5 million CFA each. Four purchases of one or three grams put the median at 15,000 per gram, yet a fifth buyer paid 700 for all 500 grams. For cowpea the 35 gram purchases imply a median of 1,000 CFA per gram, 2,000 times the price implied by the 36 kilogram purchases (500 per kg). The form cannot tell us which reports are wrong. We apply the decision to both crops for this round only.

* The country's `own_only` list keeps all 40 gram purchases out of other households' prices, including same-cluster and size-based medians. A household can still use its own price under the usual checks. The purchase view, all payments and all reported quantities stay intact. The rule covers 77 uses in the registry under `Niger::crop_expenditures::seed-in-grams`.
* Of the 47 values previously derived from local gram prices (16,878,700 CFA), four now use the household's price (4,400 CFA), including the 700 CFA onion payment. Two onion uses lack a price. The other 41 use cowpea prices from kilograms (372.30 CFA in total). Their reported quantities remain doubtful. Six purchase-only rows also change price, with no effect on value or payment.
* Estimated value falls from 96,278,968 to 79,405,040 CFA. Of the 7,863 estimates, 2,656 use the buyer's price, 5,198 use other buyers' prices and nine use crop sales. Payments remain 28,706,000 CFA. The largest 1% account for 22.33% of value, down from 35.2%.
* The fit recipe keeps the full purchase key, including `v` and `purchase_obs`. Otherwise 20 of the 2,747 eligible lines share nine report keys and the fit fails. The recipe drops all restricted purchases before fitting. An old fit can carry a gram price to other units via its shared price per kilogram. In a comparison on the two crops using unique report keys, all 56 cowpea kilogram estimates differed. The table rejects price and size fits that list those gram purchases as training evidence or leave their status unknown. A positive native count in either restricted cell also triggers rejection, even if the reports are incomplete or missing. Inputs omitted from both sources cannot be checked.
* We checked the new ten largest values (6,743,786 CFA) against the released use, purchase, payment and gift fields. Ranks 2, 7 and 9 pass the checks. Ranks 1, 4, 5, 6 and 8 are doubtful. Ranks 3 and 10 lack enough evidence. Only ranks 1 and 6 among the doubtful carry notes. Across ten rounds this gives **32 right, 42 wrong or doubtful, 26 with nothing to compare**. Of the 42, 13 carry a note and two say `plots disagree`.

**Compost in Kg, Mali 2014-15 (approved 2026-12-24, after step 2 was reported).** A use priced from other households has no value and the note `price as high as fertilizer`. A household that bought compost itself keeps its own price. No other step may price these uses: not the region, not the country, not a stated size, not a fit. The entry is `priced_as_fertilizer` in Mali's `crop_expenditures.yml`; the registry key is `Mali::crop_expenditures::compost-priced-as-fertilizer`.

- *Why* (`compost.py`). In that round compost in Kg costs 220 CFA (26 purchases), urea and DAP 230 and NPK 238 (625, 301 and 94), and a whole cart of compost 500 (16). Some of the 26 are probably fertilizer on the compost line. Seven are whole 50 kg amounts at 200 to 350 CFA per kg, where four in five urea purchases lie (140 to 364): 100 kg for 22,000 twice, 150 kg for 33,000, 100 for 20,000, 50 for 13,000, 200 for 70,000 twice. An eighth household wrote 50 for 11,000 in grams. Two more pay 12,500 for one "Kg", about what a 50 kg sack costs (50 times 230 is 11,500). Of the other 17, ten cost 2 to 133 CFA per kg and seven 440 to 23,000; they clearly say neither compost nor fertilizer. No document says what was bought.
- *What it does.* 21 uses and 9,093,100 CFA lose their value; no other value changes in any round (every cell of both views compared, before and after, for the three countries). Seven of the 21 were among the round's ten largest values. One of the 21 (EACI14_663001) has a purchase of its own, of "50 g" for 15,000: no price is carried from grams to kilograms, so it has none.
- *The ten uses with an own payment in Kg* keep it: 289,350 CFA. The others' price no longer checks an own price, so all ten now carry `own price not checked`, among them EACI14_101006, which had `own price kept, too high` (34,500 for 1.5 kg). Eight purchases without a use, which had been given the local price, show their own again; they have no value either way.
- *2017-18 was not covered then*, though compost is as dear there and 40.4 million of the round were priced that way. It is now, see below.
- *Later rounds do not ask about compost.* The EHCVM card has animal waste and household refuse (served as `Manure` and `Other organic`). Household refuse is 375 per kg in 2018-19 (6 purchases) and 300 in 2021-22 (1); animal waste is 12 (17) and 7 (5).

**Compost in Kg and in Sac, Mali 2017-18 (approved 2026-12-24, question 34).** The same rule. Two entries more in the list, now with a unit: an entry with `u` speaks of uses in that unit, one without speaks of prices per kilogram, as before. Same registry key.

- *Why.* 5 purchases in Kg, median 240; 30 in Sac, median 11,833. Fertilizer in the same units: urea, DAP and NPK 240 (163, 92 and 25 purchases) and 11,500 (1,354, 622 and 278). A donkey cart of compost costs 500 (7). 19 of the 30 paid 11,000 to 16,250 a sack, 16 of them in clusters 773 and 774. No document says what was bought.
- *What it does.* 123 uses were priced from others, 21.07 million: 69 in Kg and 54 in Sac. 118 now have no value. Five belong to households with a price of their own, which the ten-times rule had replaced by 12,000 or 12,500 a sack; they keep it. In three of the five that is what they paid for all they used: 50,000 for 200, 11,000 for 44 and 7,500 for 30, 250 a sack. One use more gets a value (EACI17_637003, 100 at 220): `unit doubtful` compared it with the others' price, which is gone. The round goes from 879.9 to 858.9 million and from 27,549 to 27,432 uses with a value. 120 uses carry the note, two of them were `unit doubtful` before.
- *Own prices* in these two units: 26 uses, 0.72 million, all `own price not checked`. Three purchases without a use show their own price again.
- *"Other organic" is another product.* The questionnaire writes "Engrais organiques industrielles (Sabunyuma, Orgafer, Profeba, etc.)" (`s7bq01`). 11,000 a sack (34 purchases) is no surprise for it. Its 164 uses priced from others keep 19.3 million.
- *Nothing else moves:* 155 rows of the household table differ, all compost in Kg or Sac in 2017-18; the other 66,467 are the same in every column.

**Three manure rows had a sound own price.** Of the 91, three households paid about 10 CFA per kg, as in later rounds. The ten-times rule replaced that by the local 250, and the rule for unlike rounds then left them blank. Keeping their own price would take one line. I left it as approved.

**Purchases hidden from the public call** (`hidden.py`): a fifth of the households at a time is withheld with `holdout=`, and the price the table gives them is compared with what they paid. Four random splits; median absolute log error.

The figures below average four five-way splits using seeds 20261224 to 20261227. The last column counts priced purchases with errors larger than a factor of ten. Fractional counts are averages. The denominator for the priced share counts each complete household purchase once. There are no complete purchases to test in Niger 2011-12.

| round | purchases | priced | median absolute log error | over 10 times off |
|---|---:|---:|---:|---:|
| Burkina Faso 2018-19 | 7,689 | 95.30% | .1314 | 187.75 |
| Burkina Faso 2021-22 | 5,003 | 94.63% | .1823 | 51.25 |
| Mali 2014-15 | 1,522 | 92.51% | .0765 | 134.25 |
| Mali 2017-18 | 5,053 | 97.93% | .0230 | 70.50 |
| Mali 2018-19 | 5,359 | 96.06% | .1301 | 255.75 |
| Mali 2021-22 | 4,790 | 96.29% | .1823 | 146.50 |
| Niger 2014-15 | 2,842 | 94.22% | .2231 | 117.00 |
| Niger 2018-19 | 4,557 | 98.33% | .1823 | 47.75 |
| Niger 2021-22 | 3,593 | 97.53% | .1823 | 12.75 |

In Niger 2014-15 the 24 complete household purchases of other phytosanitary products and the 16 of `Autre crop` fall below the 30-purchase threshold for the mixed-input test. Before the gram restriction, coverage was 94.36% and 89.75 priced purchases were more than tenfold off. The median error is unchanged. All 40 gram purchases remain in the validation sample.

**Earlier comparison of holdout methods** (after the review of #2470, before #2479). Its sales, and its purchases, now leave before the others are judged: the ten-times screen on sales and Site Q on purchases. Before, a withheld sale helped to set the median that decides which other sales are far off; the review counted 13 to 15 rows per draw in Mali 2014-15. In one draw per country I compared every column with the old code: 20 rows of Mali differ (13 yam seed 2014-15, 7 `Other inorganic` in `Sac` 2017-18), none in the other two.
- Four draws in each country: the table with `holdout=` is the same, row for row, as with those sales and purchases taken out of the source tables beforehand. (Rows that a withheld household has only for a purchase, 90 to 1,272 per draw, exist only with `holdout=`.)
- The *amounts used* by withheld households still count where a use is compared with other uses (Site Q on `Quantity`, 100 times the usual), because their rows are served. Taking the households out altogether changes 0 to 6 of the other households' rows per draw, of 28,000 to 53,000: 2, 0, 0, 2 in Burkina Faso, 6, 4, 2, 3 in Mali, 1, 0, 1, 0 in Niger.
- **The earlier scores did not change.** The old and the new code gave the same scores on the earlier four splits. Of the 150,264 prices behind it 3 moved: two purchases of `Other inorganic` in `Sac` in Mali 2017-18, from 204 to 220 CFA, and one of rice seed in Niger 2021-22, from 155 to 150. The scores hardly use sales, so they could not show the old order.
- Without `holdout=` both views are the same frame as before, cell for cell, in all three countries.

As agreed, no score uses the plot answers any more, since they now mark rows. The test cannot see inputs nobody buys, seed priced by crop sales, or wrong quantities.

Burkina Faso on the trial's own folds, this table / the trial's column A on the rows it shares:

| | urea | NPK | herbicide | fungicide | pesticide | manure | cotton seed | cowpea seed |
|---|---|---|---|---|---|---|---|---|
| 2018-19 | .077 / .077 | .090 / .090 | .131 / .126 | .262 / .275 | .231 / .235 | .488 / .483 | .436 / .423 | .297 / .293 |
| 2021-22 | .128 / .128 | .119 / .120 | .159 / .154 | | .342 / .339 | .406 / .418 | .504 / .524 | .214 / .207 |

All within .02. The two are not the same test: here a household's payment also passes the rules of §4.2, and one that they leave without a value is not scored.

## §5 The internal lookup

Two plain functions behind one object. Neither knows about Metrology.

```python
price_step(rows, evidence) -> Price, Price_source, Price_level, Price_households
size_step(rows, evidence)  -> size, dimension, size_source
```

- `rows`: one row per row to price, with `country, t, v, District, Region, i, input, j, grade, u`. The answer has the same rows in the same order.
- `evidence`: the `complete` rows of the purchase view, after the screens and after `holdout=` has removed the named households.
- Default `price_step`: the median of at least 3 OTHER households in the same unit, at cluster, `District` keyed with `Region`, region, country. Default `size_step`: the size the label states (`_food_iu.explicit_unit`).

Kept outside the replaceable part, so they hold under any method: the household's own purchase, the 10-times rules, the crop-sale step, the unit-slip rules, the mixed-category list, the notes and the counting. (Trying a fit showed that the first build left the mixed categories to the price step. Fixed, with a test.)

**Which corrected payments may price others.** The payments in `plot_inputs` may themselves be corrected one day (the EHCVM payments branch is the first case). Then:
- The key in the source row's `Derivation` is carried through to the purchase view and the table, joined with `derivations.union_keys_by_group` where rows are added. It speaks for the payment or quantity, `Price_source` for the price and value (see §2 for the question this raises).
- A corrected payment always counts as what the household paid.
- It may price OTHER households only if its key is classified as the household's own evidence: a documented correction of scale or arithmetic that uses no other household's price. Keys classed as estimated from others, suspect or withheld never do, and neither does a key nobody has classified.
- The classes are a map of their own beside this table, as `_fit_sales.SALE_DONOR_CLASSES` is. A test fails when a payment key is registered on `plot_inputs` and missing from the map.

In addition to the quantity flags, #2479 contributes three Niger keys. `purchase-in-both-seasons` and `unit-code-as-quantity-bought` are classed as suspect. `use-in-both-seasons` records a use. None supplies a complete purchase price. The second report of the 84 repeated purchases lacks both payment and purchased quantity. The 565 likely unit codes also lack purchased quantities.

**Reused, not copied:** the unit parser `_food_iu.explicit_unit`, `crop_valuation.Holdout` and `_catch_all_units`, `quantity_audit`'s cells and usable units, `derivations.union_keys`, `convert`, `_add_market_index`. `transformations._purchase_gap_rung` cannot take these item keys without an edit there, so its rule is written again and a test compares the two on random data.
**Added beside existing code:** `quantity_audit.implausible_purchases`, a row mask from the cells that the purchase audit already reports on.

## §6 How a Metrology fit plugs in

`crop_expenditures(metrology=fit)` puts an adapter in the place of either step. The adapter turns `rows` into the contract's `UNIT_KEY` and calls `fit.conversions(targets)`: `good` = the input, or `Seed: <crop>`; `form` = `grade`; `stage` = `farm_input`; `market` = the place the fit used; `u` as recorded. It reads `native_price` for the price step, or `price_equivalent` for the size step.

**One small real fit** (`fit.py`): Burkina Faso urea, from the purchase view as it stands.

| | 2018-19 | 2021-22 |
|---|---|---|
| purchases = households | 1,832 | 996 |
| units | 1,802 in Kg | 574 in 50 kg sacks, 336 Kg, 54 in 25 kg sacks, 32 other |
| fit_id, by cluster / district / region / country | `2aa9a4ec` / `d94b5da4` / `2c027d45` / `cf46fedd` | `8b1e9450` / `8b236d46` / `b43bd883` / `79140bef` |
| use rows priced, fit / local medians | 2,004 / 2,004 of 2,011 | 1,070 / 1,070 of 1,077 |
| fit price over local median, 5% / 50% / 95% | 0.76 / 1.00 / 1.48 | 0.79 / 0.99 / 1.19 |

For example, a 50 kg sack in cluster 104, 2021-22: the fit says 19,709 CFA from 15 purchases in the region; the local median is 20,000 CFA from 14 other households.

- **No disguise is needed.** The fit is stored under its own role, `('crop_expenditures', 'purchase')`, through the shared solver and the public `Metrology.from_tables`, exactly as `capeau_dercon_sales` does for crop sales. Its prices equal those from the trial's food costume at every place level. `docs/api/metrology.md` already says "Use separate roles for harvests, sales and input purchases".
- **What Metrology would still need** is a public `capeau_dercon_purchases(view)`, about the size of `_fit_sales.py`. That belongs with GH #2210, not here; draft text in §16.
- **A size must be refused in two ways.** For manure, 2018-19, `Charrette` comes out at 60 kg from 105 purchases with `factor_anchor_n` = 1: refused by a floor on that count. But for urea `Charrette` comes out at 1.5 kg with 33 anchors and only 7 purchases. So the floor must be on both `factor_anchor_n` and `factor_n`, and a fitted size below 10 purchases or 10 anchors is refused. **Settled**; the guide says that the number is a choice, not a finding.
- **The fit counts reports, not households, and includes the asking household.** `price_n` cannot fill `Price_households`, which stays NA; a fitted price has to be labelled as such.
- **A fit with no match in a round.** The fitted-price step counts matches before any price is suppressed or replaced. A single match counts even on a purchase-only row. `FitPricesNothingWarning` names a round with positive payments, zero matches and uses left without a value for lack of a fitted price. With #2479, Niger 2011-12 can also raise that warning. It has payments but no purchase units to train a fit on.

**The same through the public call, for all inputs** (`fit.py COUNTRY ROUND`; fits by cluster, district, region and country). The last two columns hide a fifth of the households, fit again without them, and compare prices with what those households paid: median absolute log error, local medians / fit.

| | value, million: local medians / fitted prices | uses valued | hidden purchases priced | median error |
|---|---|---|---|---|
| Burkina Faso 2018-19 | 509.2 / 507.7 | 21,801 / 21,773 | 1,476 / 1,472 of 1,551 | .128 / .152 |
| Burkina Faso 2021-22 | 293.8 / 292.5 | 11,156 / 11,155 | 923 / 920 of 975 | .174 / .189 |
| Mali 2018-19 | 560.0 / 573.0 | 10,923 / 10,920 | 1,006 / 1,006 of 1,041 | .128 / .176 |
| Mali 2021-22 | 543.6 / 550.7 | 11,209 / 11,205 | 938 / 937 of 975 | .184 / .229 |
| Niger 2018-19 | 110.2 / 107.9 | 13,167 / 13,150 | 876 / 867 of 892 | .191 / .198 |
| Niger 2021-22 | 63.1 / 61.1 | 10,070 / 9,984 | 696 / 694 of 723 | .157 / .178 |

- The local medians come closer in all six rounds. This is one random fifth per round and a plain fit, so it says that the plug works, not which method is better.
- Fitted *sizes* serve few rows (54 in Burkina Faso 2021-22, 29 in Niger 2018-19) and move no total by more than 0.1 million: nearly every purchase is in a unit that states its size.
- A fit made with purchases of the withheld households was refused in every round.
- A fit knows the label that purchases carry. Burkina Faso's cart is `Charrettée` in use and `Charrette` in purchases, so the adapter asks for the second. Before that, 3,735 rows of 2018-19 stayed blank.

## §7 What `plot_inputs` lacked at design time

1. **What Niger 2011-12 and 2014-15 households paid** (source files, `unserved.py`). 2011-12: `as02cq08b`, "valeur totale des intrants achetés, y compris les paiements en nature": 2,666 lines with a payment and a quantity, plus 661 in the dry season; no unit was asked. 2014-15: `AS02CQ08C`, 2,854 lines, with the unit in `AS02CQ08B`, equal to the use unit on 2,714. **Implemented by #2479.** The purchase view in §2 gives the resulting counts after the repeated-purchase and quantity checks. Only 2014-15 can now supply purchase prices.
2. **Pesticide purchases of Mali 2014-15**: 684 with a payment, one line for all products.
3. **How many source lines stand behind a purchase.** In Mali 2017-18, 193 served rows add up 389 lines, all `Other inorganic` (`raw_checks.py`). They are not single purchases, and nothing marks them.
4. **How seed was obtained, in Mali 2017-18.** The survey asked (`eaci17_s11dp1`, §4.2), and `plot_inputs` does not serve it. So the count of supplied and gift lines needs that file, or a new column. I would state the counts in the registry entry rather than read a raw file at read time.
5. **The right unit in seven clusters of Mali 2017-18** (§4.6, §15).

## §8 Names that clash

| name | today | plan |
|---|---|---|
| `metrology=` | food tables only, and only with `units='iu'`, where it converts quantities and never prices | allowed here without `units`; the guide must say the word covers both |
| `metrology=` on `Feature` | refused: "Pass provider= when constructing Feature" | `provider=` hands the whole query to the fit's `bind()`, which knows food tables only. Allow `metrology=` for this table |
| `holdout=` | `crop_disposition` only, requires `valuation=`, and its messages name that table | same object; the messages take the table's name |
| `valuation=`, `basis=` | food and `crop_disposition` | refused here: values are the default |
| `Expenditure`, `Quantity`, `Price` | `food_acquired` columns | same meaning, so kept |
| `view=` | unused in the library (checked) | new |
| `crop` / `j` | `crop` in most `plot_inputs`, `j` in `Feature` | `j` |

## §9 What it costs in cache hashes

Measured in a scratch checkout, one edit at a time, over 484 country tables, 2,071 wave tables and 48 build fingerprints (`hash_cost.py`):

| edit | hashes moved |
|---|---|
| `data_info.yml`: the index and column entries | 0 |
| new module `crop_expenditures.py` | 0 |
| `country.py`: branch in `Country.__getattr__` | 0 |
| `country.py`: `_check_table_kwargs` | 0 |
| `currency.py`: monetary columns | 0 |
| `derivations.yml`: a framework entry | 0 |
| `country.py` `__dir__` and `feature._DERIVED_SOURCE`: listing the table | 0 |
| **`country.py`: `Country.data_scheme`** | **484, 2,053 and 48: everything** |
| control: one no-op statement in `df_data_grabber` | 484, 2,053 and 48: everything |

(18 wave tables have no hash in any arm.)

**The branch as built**, against its base `785bec4dd` (`hash_head.py`, at `cf691c691`): 0 of 485 country tables, 0 of 2,077 wave tables and 0 of 49 build fingerprints. The control on top of the branch moves 485, 2,059 and 49; the other 18 wave tables have no hash at either commit. The same probe before the merge, `48d407485` against `e8f60aab3`: 0 of 484, 0 of 2,071 and 0 of 48.

**Where the table is listed.** `crop_disposition` is listed because each country declares it in its `data_scheme.yml`. That way is closed here: a calculated table must not be declared there, and the entry would move all of that country's hashes. `Country.data_scheme` in `country.py`, where the derived food tables are listed, would move everything. So:
- index and columns go in `lsms_library/data_info.yml`, as for `crop_disposition` (0 hashes);
- one list of supported countries stands in the new module, and `dir(Country(...))` and `Feature('crop_expenditures').countries` read it. `feature._DERIVED_SOURCE` is not used: it would list every country with `plot_inputs`;
- a country not on the list gets an error that names the supported ones.

These will not see the table unless taught, and step 2 teaches the first two only: `ll.features(country=)` (`catalog.py`), the command line's list (`cli.py`), the coverage matrix (`coverage_matrix.py`), the audit scan (`bench/feature_audit/scan.py`), one message in `visualizations.py`. It can join `data_scheme` at the next planned rebuild of everything.

## §10 Definitions and invariants this rests on

- Derived tables are never registered in a country's `data_scheme.yml` (`STANDING.md` §4).
- Three OTHER households, own household left out, `District` keyed with `Region`: `transformations.py`, GH #2147 rulings.
- A flagged quantity is left blank and counted, never clipped: ruling R11, `quantity_audit.py`.
- No library function used here merges unit labels that differ in capitals: `explicit_unit`, `_usable_units` and the ladder keep `Charrette Bovine` and `Charrette bovine` apart. The food ladder in `transformations.py` does lower-case labels, and is not used.
- `Unknown` and catch-all units price nothing: `crop_valuation._catch_all_units`, `quantity_audit._usable_units`.
- `Value_purchased` is "not a price": divide only where payment and quantity are one purchase (`data_info.yml`, Columns, `plot_inputs`).
- `attrs` records die at `Feature`'s concat unless they are in `feature._ATTRS_CARRIERS`.

## §11 What was decided last

The six points that stood here are settled. The maintainer approved the first four on 2026-12-24: doubtful units, far-off crop sales, vegetables and melons (the wider version), and no value for the manure rows, stated as a general rule (§4.10). For the other two, Sue settled: `Autre tubercule` is no exception to the list's bar, with both scores in the registry; `Derivation` stands beside `Price_source`.

Left as it is, for Sue to know:
- three of the 91 manure rows had a sound own price (§4.10);
- compost, Mali 2014-15 and 2017-18, is settled (§4.10, question 34).

Two findings about Mali 2014-15 that belong to `plot_inputs`, not here. 81 seed amounts are 9,999.9, which looks like the code for "missing" (54 rows of this table, 16 of them with a value, 0.03 million together); the guide says so. And the survey asked what was paid for seed (`s1eq06`, 3,396 lines with an amount, 17.3 million by my count); `plot_inputs` does not serve it, so this round has no `Expenditure` for seed.

## §12 What I could not check

- Whether a `Charrettée` and a `Charrette` are physically the same load. No document says.
- Whether an own price with no local median is right.
- The exception for low purchases (§4.2), on any round but the one that suggested it.
- Rows below the ten largest. Of the large rows that can be judged most are wrong (§4.7), so errors of 10 to 100 times must be expected further down too.
- Mali 2014-15 and Niger 2011-12 and 2014-15 against any second answer about payments: there is none.
- Seed in Kg looks first at sales in Kg, then at every sale the survey gives in kilograms. With proposal 2 in place, one pool of both gives 138.6 instead of 140.8 million in Mali 2014-15 and 1,035.4 instead of 1,038.1 in 2017-18, where it moves about 7,500 rows a little (`sales10.py`, before the cotton rule). I keep the order of the design and cannot say which is better.
- Whether a better Metrology fit would beat the local medians. Only the plain one was tried (§6).
- The EHCVM payments branch can still change in review. If it does, §13's comparison has to be repeated.

## §13 Step 2, the plan and what was done

Built on `48d407485`; the EHCVM payments head `785bec4dd` (PR #2463) is merged at `f661d338c`, and this PR is stacked on it. Module, registry entries, guide page, `data_info.yml` entries, and the rounds' special cases in `countries/{C}/_/crop_expenditures.yml`.

Registry: framework entries for own purchase, local median, stated size and crop sales; `Burkina_Faso::crop_expenditures::manure-cart-labels-pooled` and `::compost-cart-labels-pooled`, with the round in `waves:`; `Mali::crop_expenditures::seed-payment-for-use`; the mixed-category list with its scores; the crops never priced by their sales.

Tests, each with a mutant that must fail: own household left out; 3 others; `District` keyed with `Region`; no price up a band, and still down; the 100-times rule and its floor; both parts of the 10-times rule and both exceptions; cotton; the two cart entries in their round only, and Niger's carts never; the mixed list read and not calculated; a payment for use never prices another household; `pair`; totals never added to plots; an unclassified payment key never prices; thin sizes refused; `holdout` refused against a fit that used the household; a Niger round priced as soon as `plot_inputs` serves payments with a unit; every `Price_note` counted in `attrs`.

**Done**, all of the above. That a Niger 2014-15 purchase will price once `plot_inputs` serves its payment follows from the general rules; no test names that round.
- *Tests.* `tests/test_crop_expenditures.py`: 101, of which 25 read the served tables. All pass at `cf691c691`, after the merge, built cold in a private root.
- *Faults* (at `e8f60aab3`; the module and its tests are the same since). 62 single faults in `crop_expenditures.py`, each noticed by the made-up rows alone. The first runs found gaps, now closed: 7 rules that no test covered, 2 conditions that did nothing (removed), and the joining of correction keys.
- *Neighbours*, cold. Before the merge (`e8f60aab3`): 1,165 passed, 3 skipped. After it (`cf691c691`): 1,600 passed, 5 skipped, 7 failed. One of the seven was real: the payments head brings a list on which every public function says how it treats a frame of several countries, and `implausible_purchases` was not on it. It judges each country alone; the list now says so, with a made-up pair of countries that fails when the country is left out. The other six were food builds of GhanaLSS and Malawi killed for want of memory. With one worker each, at `b2e038cc0`, their files pass whole: `test_purchase_gap_valuation.py` 126 passed, `test_feature_attrs_carriers.py` and `test_pooled_country_transforms.py` together 303 passed.
- *The compost rule* came after all of this, as `a2401413d` on `6c6532696`. The checks ran on that code just before the commit; after them one test was renamed and this text written. Six tests more make 107: 79 on made-up rows and 28 on the served tables, built cold: all pass. 14 faults more make 76, each noticed by the made-up rows alone (two of them only after the renaming: the fault run leaves out tests with a country in their name). Hash probe against `785bec4dd`: 0 of 485 country tables, 0 of 2,077 wave tables and 0 of 49 fingerprints moved; the control moves 485, 2,059 and 49. `test_derivations.py`, `test_schema_consistency.py`, `test_pooled_country_transforms.py` and `test_feature_attrs_carriers.py`: 666 passed. The other neighbours were not run again; nothing outside this module and its registry entries changed.
- *After the review of #2470.* The review found two failing tests that name what this table extends and that I had not run: the options page must come from `scripts/gen_data_method_docs.py`, and the new `attrs` record belongs on the list in `test_gh1136_roster_derived_attrs.py`. Both are done. It also named four rules without a test; they have one now, as do the two changes above. That makes 111 tests (83 on made-up rows, 28 on the served tables) and 85 faults. All checks ran on this code just before the commit, built cold in private roots:
  - this table's tests: 111 passed; the 85 faults: each noticed by the made-up rows alone;
  - 41 other test files that name what the table extends or the code it touches, with data: 3,101 passed, 3 skipped, none failed;
  - hash probe against `785bec4dd`: 0 of 485 country tables, 0 of 2,077 wave tables, 0 of 49 fingerprints; the control moves 485, 2,059 and 49;
  - the options page is what the generator writes, and `mkdocs build --strict` passes;
  - the whole unit tier, with no credentials and no data at all: 23,767 passed, 7,671 skipped, none failed. A first run had failed on this table's 28 data tests: they lacked the mark `requires_s3`, so they would have failed in CI too. (The review's machine held data and could not see this.) They have the mark now. With credentials all 111 still run and pass. The 41 files, the faults and the probe ran before the marks were added; the module did not change after them.
- *Merge.* For the three countries the payments branch changes notes and descriptions only: a paragraph in Burkina Faso's `CONTENTS.org`, the wording of one test in the Mali and Niger registries, a sentence in `data_info.yml`. It also brings development `555f16471`. Before and after the merge (`e8f60aab3` and `f661d338c`), both built cold in private roots, `plot_inputs`, `crop_production`, `cluster_features` and both views of this table are the same frame, cell for cell, in all three countries (`arm.py`, `armcmp.py`). So the totals and scores above stand.

**When the table is widened** to the other EHCVM countries, two things in the payments branch matter: sixteen corrected payments of Côte d'Ivoire carry a `Derivation` key, which has to be placed in `PAYMENT_CLASSES` (a test compares, for the countries served), and 13 payments of 9,999 are missing, so those purchases have a quantity and no payment.

**After the compost and fitted-price review.** The mixed-input test now checks the fit count before the exclusion. At `9e9433fb8` all 116 tests passed. The synthetic tests caught 90 seeded faults, and the 88 control cases passed. The preceding implementation passed the 41 related files with 3,101 passes and three skips. The final integration checks belong in #2470.

## §14 Integration with #2463, #2479 and #2480

The public guide and §4.10 use the ten rounds with payments. The two views have unique keys and sum to the same expenditures as `plot_inputs`, round by round. The household and purchase counts above include the three new Niger flags. The count of households behind a price is excluded from currency conversion. The two new pairs flagged by the comparison between rounds leave values unchanged. The tests cover the 2014-15 estimate and the sensitivity filter in the guide.

The result is calculated on demand from `plot_inputs`, `cluster_features` and `crop_production`. Adding these views requires no rebuild of those tables. The guide distinguishes payments from estimated values and shows the consequences of including doubtful prices in a sum.

## §15 Draft issue: Mali 2017-18, kilograms recorded as sacks

> **Mali 2017-18 `plot_inputs`: fertilizer recorded in `Sac` that is kilograms, in whole clusters**
>
> In some clusters of Mali 2017-18 every fertilizer purchase in `Sac` costs what a kilogram costs. The number is right, the unit is not.
>
> Median price per unit, CFA (number of purchases):
>
> | | in `Kg` | in `Sac`, at 1,150 CFA or more | in `Sac`, below 1,150 CFA |
> |---|---|---|---|
> | Urea | 240 (163) | 11,500 (1,304) | 220 (50) |
> | DAP | 240 (92) | 11,650 (579) | 245 (42) |
> | NPK | 240 (25) | 11,650 (275) | 240 (3) |
> | Other inorganic | 245 (60) | 11,500 (601) | 220 (48) |
>
> So 143 of the 2,902 purchases in `Sac` are priced as kilograms, 58 of them at exactly 220.
>
> - Every fertilizer purchase in `Sac` is priced like that in clusters 635 (24 purchases), 402 (15), 399 (12), 636 (12), 403 (10), 637 (9), 297 (6) and 819 (4). Most are in 341 (12 of 18) and 342 (11 of 16). Some are in 264 (6 of 17), 336 (5 of 16), 262, 226 and 295.
> - The quantities used there say the same: 100 to 350 "Sac" is usual, against 5 elsewhere. Household EACI17_402001 used 600 "Sac" of DAP, 450 of NPK and 600 of urea, and paid 264,000 CFA for 1,200 "Sac" of other inorganic fertilizer, 220 each.
> - The source files themselves say `Sac` (`eaci17_s07bp2`, `s7bq09b`; `eaci17_s07dp2`, `s7dq26a2` and `s7dq26b2`). It is not our label mapping.
>
> **What it does.** Any use of these quantities as sacks is about 50 times too large. In `crop_expenditures` (#2395), 67 rows of 7 clusters are valued at 137 million CFA, 13% of the round. A household there that bought the product itself is mostly valued correctly, because its low price carries the same error.
>
> **Rows** valued from outside their cluster, by cluster: 635 (15 rows, 47.4 million), 399 (8, 29.8), 402 (7, 24.6), 637 (18, 17.8), 297 (9, 7.6), 403 (6, 5.4), 636 (4, 4.5). One more household, EACI17_421005 (600 Sac of DAP on four plots, 150 Kg on two others, 7.2 million), is outside the pattern and needs reading by itself.
>
> **Possible fix**, with a registered derivation, as for Mali's tonne code (`Mali::plot_inputs::tonne-code-reunited` and `tonne-code-withheld`, #1482):
> 1. A purchase in `Sac` at less than a tenth of the country median: the unit is served as `Kg`.
> 2. A use in `Sac` by the same household, of the same product: likewise.
> 3. Other uses in `Sac` in a cluster where at least half of the purchases are of that kind: the unit is served as unknown. A few of these are small numbers (1, 9, 11) and may be real sacks.
>
> Not checked: whether interviewers were told to write kilograms, and whether the harvest or seed units of these clusters have the same fault.

## §16 Draft text for GH #2210: fitting purchases

> `crop_expenditures(view='purchases')` (#2395) serves one row per recorded purchase: what was paid, how much, in which unit, where. That is what the Capéau-Dercon method needs. Fitting it today takes a hand-written caller. A public `capeau_dercon_purchases(view, ...)`, beside `capeau_dercon_sales`, would close the gap:
>
> - role `('crop_expenditures', 'purchase')`; good = the input, or `Seed: <crop>`; form = `grade`; stage `farm_input`;
> - only rows with `pair == 'complete'`, and its own list of which corrected payments count as evidence, as `SALE_DONOR_CLASSES` does for sales;
> - dimension per row (mass or volume), as `fit_sales` has it: sprays are bought by the litre and by the gram;
> - the place levels in one call, with a smallest number of buyers;
> - households counted, not only reports: a caller who wants "3 other households" cannot get it from `price_n`;
> - floors on both `factor_n` and `factor_anchor_n`. For urea in Burkina Faso 2018-19 a cart comes out at 1.5 kg with 33 anchors, from 7 purchases.
>
> About the size of `lsms_library/metrology/_fit_sales.py`. Tried on Burkina Faso urea with the existing solver: 2,004 of 2,011 and 1,070 of 1,077 uses priced, at a median of 1.00 and 0.99 times the local median.

# Hold-out record

Drawn once, 2026-12-23, by `custodian.py`, before any model was scored. No price is in this file.
The salt, the split and the truth are under `$S/sealed/`. Builders use `$S/pm/visible_market.parquet`
(one row per reading), `$S/pm/targets.parquet` (hidden cells: keys only) and `$S/pm/places.parquet` (clusters to
places). `custodian.py --root $S check` compares the files with the hashes below.

## Where this departs from PROTOCOL.md, or fills a gap in it

1. **Malawi hides districts, not regions.** It has three regions, so a third is one region. Its cells are
   (wave, District, food), and 9 of 28 districts are hidden.
2. **Some places are drawn together**: Menaka with Gao and Taoudénit with Tombouctou (separate only in Mali 2018-19), and
   Malawi's four cities with the district of the same place (Mzuzu with Mzimba). Their cells stay separate.
3. **Readings more than 10 times above or below the national median of their label are dropped** (country, wave, label and
   unit; no regard to region). They are quantity errors, such as a price per kilogram entered against a 50 kg bag. They are 8% of
   metric readings in Malawi 2013-14 (12 of 151), 2.2% in Ethiopia 2011-12, and under 2% in every other wave. The scorer also reports against the truth without this check.
4. **One unit per food**, that of `foods.csv`. Readings in the other unit are dropped (oil or milk by weight), since no density is assumed.
5. **Foods are hidden by a threshold on each food's own hash** (31 of 89), so a later edit of the list moves no other food. Places are the
   lowest third by hash in each country.
6. **The scorer refuses a headline if any hidden cell that counts has no prediction**, so hard cells cannot be skipped.
7. **The food list is frozen as it was at the draw** (commit d80ff1a6c, 89 foods), in `$S/pm/food_map_frozen.csv` and `foods_frozen.csv`.
   `food_map.csv` was extended to 20 countries afterwards; its new foods are in no cell of this test.
8. **B1's PPP is the geometric mean over the months of the wave's fieldwork.** The other three countries' waves are averaged within country first,
   and where a food is not bought in all three, B1 averages the ones that have it.
9. **B3 in Malawi is the district median**, then the region's, then the nation's.
10. **Each baseline is compared with the model on the cells that baseline covers.** Coverage of the 90% ranges is the plain share of hidden cells.
11. **Month predictions** are `YYYY-MM` and are scored for Mali 2021-22 only, the one source that dates its prices. `Rural` is `Rural` or `Urban`.

## What Price and Quantity mean, and what is used

| country, wave | Quantity is | used | not used |
|---|---|---|---|
| Mali 2014-15 | the lot's weight in kg (litres for a volume), whatever the unit says | Kg, Litre, Gramme, Centilitre, sacks near their stated size, weighed heaps and tins | whole numbers against a heap, tin or piece (weight or count unclear); 5-49 against a loose Kg; Gramme and Centilitre from 1 to 5 |
| Mali 2018-19, Niger 2018-19 | not asked: the price is of one unit of the label | labels that state a size: Kg, Litre, `Sac (50 Kg)`, `Seau (5 Kg)` | heaps, pieces, tiya and other sized containers |
| Mali 2021-22 (`market_prices`) | the quantity in the unit | Kg and Litre | `Gramme` with quantity 1, which is about a kilogram (40,818 food readings); Kidal rows that repeat Gao (12,527) |
| Niger 2011-12, 2014-15 | the lot's weight in the row's unit; 100 against Kg is a sack | Gramme from 2, Kg to 100, `Sac de 50/100 kg` | tiya, pieces; Kg 1 where the variety is a sack or a tiya; Kg above 100 (grams) |
| Malawi | the number of units | Kilogramme, Gram, Litre, Millilitre, 50 and 90 kg bags | pieces, heaps, plates, pails; a bag with a count that is neither 1, 2 nor its weight |
| Ethiopia | the number of units | Kg to 100, Gram from 25, Litre, Millilitre from 50 | Kg above 100 (grams entered as kilograms), local containers |

Sacks count as readings. The scorer also reports against a truth without lots of 25 kg or more.

## Known weaknesses

- The library's cache (`$S/data`) holds every community and market price, and any process here can read it. The seal is a rule, not a lock.
- Three readings can be one cluster's: `one_cluster` counts such cells. The scorer also reports cells with 3 or more clusters.
- Each country-wave has equal weight, so Malawi 2013-14 (one food, 7 cells) weighs as much as Mali 2021-22 (283).
- Only 3 or 4 places are hidden in Mali, Niger and Ethiopia, so intervals on hidden regions rest on few places.
- The basis rules were written looking at national price ratios by unit, over all rows, before the draw.
- Mali 2014-15: 26 clusters with prices have no Region and are in no file (`no_region`).
- B4 covers 5 or 6 foods a country. Ethiopia's cereals there are priced per 100 kg, and its wheat mixes that with prices per kg before 2020, so
  wheat is used from 2020 only.
- Some hidden cells of Niger have no household purchase of the food in the wave (29% in 2014-15, 16% in 2011-12), so B2 and B3 are missing there.
- Score output can give away price levels if a model is submitted many times. Every run is logged, and it stays with the custodian.
- The price months of Ethiopia 2011-12 and 2015-16 and of Niger 2011-12 and 2014-15 are approximate; they affect B1 and B4 only.

Columns below: `readings` are priced rows of mapped foods, `metric` the percent of them with a usable metric quantity, `hidden_scored` the
hidden cells that are not thin. `by_region` and `by_food` overlap.

<!-- generated -->

## Counts

| country | t | source | readings | metric | screened | no_region | foods | cells | visible | hidden | thin | hidden_scored | by_region | by_food | visible_not_thin | one_cluster |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Ethiopia | 2011-12 | community | 2460 | 85.4 | 47 | 0 | 12 | 102 | 65 | 37 | 5 | 36 | 30 | 9 | 61 | 0 |
| Ethiopia | 2013-14 | community | 2983 | 81.5 | 35 | 0 | 12 | 113 | 65 | 48 | 10 | 39 | 33 | 9 | 64 | 0 |
| Ethiopia | 2015-16 | community | 5535 | 77.2 | 24 | 21 | 25 | 221 | 120 | 101 | 14 | 94 | 59 | 50 | 113 | 0 |
| Ethiopia | 2018-19 | community | 8631 | 67.4 | 2 | 0 | 25 | 233 | 115 | 118 | 15 | 114 | 79 | 55 | 104 | 0 |
| Ethiopia | 2021-22 | community | 7603 | 74.3 | 15 | 0 | 26 | 223 | 105 | 118 | 12 | 113 | 83 | 50 | 98 | 0 |
| Malawi | 2010-11 | community | 13810 | 37.8 | 100 | 0 | 18 | 354 | 172 | 182 | 73 | 142 | 90 | 78 | 139 | 0 |
| Malawi | 2013-14 | community | 555 | 27.2 | 12 | 0 | 1 | 28 | 18 | 10 | 7 | 7 | 7 | 0 | 14 | 0 |
| Malawi | 2019-20 | community | 13088 | 40.6 | 65 | 0 | 18 | 370 | 174 | 196 | 49 | 170 | 107 | 94 | 151 | 0 |
| Mali | 2014-15 | community | 141823 | 78.2 | 1910 | 3723 | 31 | 246 | 95 | 151 | 2 | 150 | 92 | 93 | 94 | 0 |
| Mali | 2018-19 | community | 92014 | 29.6 | 51 | 0 | 35 | 357 | 152 | 205 | 16 | 197 | 125 | 113 | 144 | 0 |
| Mali | 2021-22 | market | 77986 | 39.9 | 0 | 0 | 49 | 302 | 0 | 302 | 19 | 283 | 0 | 0 | 0 | 0 |
| Niger | 2011-12 | community | 26862 | 79.1 | 68 | 0 | 31 | 243 | 92 | 151 | 4 | 147 | 87 | 91 | 92 | 1 |
| Niger | 2014-15 | community | 11399 | 91.6 | 160 | 0 | 31 | 247 | 95 | 152 | 3 | 150 | 92 | 93 | 94 | 2 |
| Niger | 2018-19 | community | 79234 | 18.0 | 12 | 0 | 29 | 199 | 75 | 124 | 9 | 116 | 69 | 74 | 74 | 0 |

## Hidden, of those drawn from

- food (all countries): 31 of 89
- place Ethiopia: 4 of 11
- place Malawi: 9 of 28
- place Mali: 3 of 9
- place Niger: 3 of 8

## sha256

- `sealed/truth.parquet` `5f40224940be5f5049050584e5e118f1c98f4bdc009782ad3c21f90adddb74fc`
- `sealed/truth_sub.parquet` `11aa15e34a92d182cd84c45df3b5688d350cec22671e7f896b8cd2bfad28c8e6`
- `sealed/split.csv` `adead3fc82a6686e5eff4c90ae7f6ed72ac544defefd10dc4edce503645ef938`
- `sealed/salt.txt` `7ee63ded422bd0939dfda68ec59943ad46a1c581a510a8e17141e7e07529b624`
- `pm/visible_market.parquet` `c1503e5e5700bf0e8936376e7736a93215e5ad29674663eb77646d07cfb0282e`
- `pm/targets.parquet` `c282edb2655abae176a08a53ab1ce87c02ddfe1cb548d4e2e6ac9430c17eccc7`
- `pm/places.parquet` `155edaf2f663ee5425a0fe6068304761cf9f16173741027a9746035c6c94b14a`
- `pm/food_map_frozen.csv` `5bfb5c669cd3d1bda992a6349360a4a27e733161a5e3dfa7613af6135c527fe5`
- `pm/foods_frozen.csv` `0bdcc1ec98b8c9eb5b4c473c7e470aac809b691f92ae384fe6a4b14a65490cfa`

<!-- transfer -->

## Transfer test

Sealed 2026-12-23, `transfer.py`.  Every community price of Benin, Burkina Faso, Senegal, Guinea-Bissau, Nigeria,
Tanzania, GhanaLSS and EthiopiaRHS is hidden, in every wave.  Nothing is drawn.  Builders get
`pm/transfer_targets.parquet` (keys only) and the eight countries' household lines; none of these countries may be used
to tune anything against a market price.  The four-country test above is unchanged.

**Pass rule: that of the main test.**  Median error at least 25% below B1, and nominal 90% ranges that cover 85-95% of
the cells.  *Useful* if it passes and also beats B2 with a 95% interval below zero.

**Scoring** (`score.py --test transfer`).  Each country has equal weight, shared equally by its waves and then by a
wave's cells.  Intervals come from resampling the eight countries, so they say what to expect of a new country; eight is
few, and they will be wide.  Lines of one or two countries carry no interval.  B1 averages all other countries with
household lines; Ethiopia and EthiopiaRHS are one country, and neither enters the other's B1.  Its PPP takes the calendar years
of the wave's label.  Where the library has no PPP for a year (Ethiopia before 2000; Ghana 1989, 1992, 1999) it is moved by the World Bank CPI
series the library's own table uses.  There is no B4 here.  Waves with no household lines in kilograms or litres have no B2 or B3; the
scorer names them and stops unless told to go on (`--no-lines`).

**The cell-weighted figures** (`cw_`) stand beside the headline in every line of both tests, with the size of the smallest
wave.  They decide nothing.

Decisions this test needed, none of which looks at a Region:

1. **Food list**: the 20-country one at commit d302aa43c, frozen as `pm/food_map_transfer.csv` and `foods_transfer.csv`.
   A label with no food is not scored.  One unit per food; readings in the other unit are dropped.
2. **Repeats.**  One market's price is sometimes written down for several areas.  Areas of a region that share more than 80% of
   their rows (10 or more, item, unit, quantity and price alike) are one group and one list is kept: 321 of 1,015 areas in
   GhanaLSS 2012-13, at most 37 in any other wave.  EthiopiaRHS prices are counted once per woreda.
3. **Check against 10-fold errors**: as in the main test.
4. **Foods whose unit is not established.**  Where more than 10% of a food's readings in a wave (10 or more) fail that check, the
   form's "kilogram" was often not what was priced, and the food is left out of that wave.  So is a food whose national
   median is 10-fold off its level in the country's other waves.  This rule was not in the main test.  It looks at
   prices, never at a region, a household price or a prediction.  The foods are listed below.
5. **Regions.**  Tanzania's communities carry no cluster number.  The crosswalk gives each one's region number, and its
   509 matched communities give the name (2 disagree).  Two areas of GhanaLSS 2016-17 that also hold another region's rows are not
   used.  Areas without a Region are not used.

**No wave was left out whole.**  GhanaLSS 2005-06 releases no price file and EthiopiaRHS 1989 and 1999 serve no prices.  Togo and
Cote d'Ivoire are not in the test: neither releases a community price file.

What to keep in mind:

- Nigeria's prices rest on few units: most readings are for a mudu, a derica or a heap.  A cell may hold
  both packaged (g, cl) and loose goods.
- In Nigeria 2010-2013 many foods still spread widely within a wave after rule 4, so part of the error there is the
  truth's own.
- **EthiopiaRHS 1994 to 2004 is the weakest basis.**  The release gives prices per kilogram without saying which were weighed so and
  which were converted.  The country is one eighth of the headline.  `without EthiopiaRHS` and `2008 or later` are the
  lines to read beside it.  It also has only 15 woredas, in 4 regions.
- Every metric reading without a food has a label the food list leaves out on purpose (a mixed label, or not a food).
- The scorer has been run on made-up predictions and made-up household lines only.  It needs the eight countries' real lines.

<!-- transfer generated -->

### Basis

| country, wave | what the price is of | used | not used |
|---|---|---|---|
| Benin, Burkina Faso, Senegal, Guinea-Bissau 2018-19 | one unit of the label; no quantity is asked. Two readings a cluster | labels that state a size: Kg, Litre, `Sac (50 Kg)`, `Bouteille de 50 cl` | heaps, pieces, bowls and other sized containers |
| Nigeria, ten rounds | one unit | Kg and litre; g, cl and ml where the package size was recorded and divided out | cl in 2011Q1 and 2013Q1 (package size not recorded); 2010Q3 kilograms divided by an unvalidated count; mudu, derica, heaps |
| Tanzania 2019-20, 2020-21 | the recorded quantity, from the source file | Kg to 100, Gram from 25, Litre, Millilitre from 50 | grams below 25 (mostly counts), pieces |
| GhanaLSS 1987-88, 1988-89, 2012-13 | the quantity the interviewer weighed, up to three vendors | Kg .05 to 25, Litre to 5 | larger figures (grams, or a decimal slip), pieces |
| GhanaLSS 1991-92, 1998-99 | only price / weight is released; the form's basis is one kilogram, or the .17 kg tin of evaporated milk | Kg; the tin's basis agrees with the level of the two later waves | local spirits (per 720 ml bottle or per litre: not settled), beer and soft drink bottles |
| GhanaLSS 2016-17 | the recorded quantity | Kg .05 to 25, Gram 25 to 25,000, Liter to 5, Milliliter 50 to 5,000 | containers: their quantity is sometimes a weight, sometimes a count |
| EthiopiaRHS 1994-97, 2004 | one kilogram, as released; prices per piece sit in another column | Kg | nothing: rows converted from local units, if any, **cannot be told apart** (in 2009 a third of rows were) |
| EthiopiaRHS 2009 | one kilogram, after a conversion factor | rows recorded in kilograms | rows converted from local units |

### Counts

| country | t | readings | metric_pct | screened | repeats | unsettled | no_region | foods | regions | cells | thin | scored | one_cluster |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Benin | 2018-19 | 209996 | 10.1 | 28 | 476 | 0 | 0 | 50 | 12 | 406 | 59 | 347 | 1 |
| Burkina_Faso | 2018-19 | 128310 | 14.3 | 2 | 1524 | 0 | 0 | 36 | 13 | 269 | 32 | 237 | 1 |
| EthiopiaRHS | 1994a | 306 | 88.2 | 0 | 45 | 0 | 0 | 15 | 4 | 60 | 15 | 45 | 0 |
| EthiopiaRHS | 1994b | 306 | 88.2 | 0 | 45 | 0 | 0 | 15 | 4 | 60 | 15 | 45 | 0 |
| EthiopiaRHS | 1995 | 306 | 88.2 | 0 | 45 | 0 | 0 | 15 | 4 | 60 | 15 | 45 | 0 |
| EthiopiaRHS | 1997 | 511 | 90.0 | 6 | 75 | 0 | 0 | 31 | 4 | 110 | 36 | 74 | 0 |
| EthiopiaRHS | 2004 | 568 | 90.8 | 3 | 89 | 0 | 0 | 30 | 4 | 111 | 27 | 84 | 0 |
| EthiopiaRHS | 2009 | 583 | 67.4 | 2 | 78 | 0 | 0 | 31 | 4 | 99 | 38 | 61 | 0 |
| GhanaLSS | 1987-88 | 10090 | 76.0 | 24 | 389 | 0 | 144 | 20 | 10 | 196 | 1 | 195 | 4 |
| GhanaLSS | 1988-89 | 7373 | 76.2 | 7 | 52 | 0 | 411 | 20 | 10 | 197 | 1 | 196 | 1 |
| GhanaLSS | 1991-92 | 31439 | 86.0 | 191 | 1860 | 0 | 0 | 46 | 10 | 448 | 6 | 442 | 6 |
| GhanaLSS | 1998-99 | 34877 | 87.5 | 878 | 5582 | 0 | 297 | 47 | 10 | 449 | 9 | 440 | 5 |
| GhanaLSS | 2012-13 | 167953 | 96.9 | 2831 | 55826 | 2268 | 0 | 66 | 10 | 650 | 2 | 648 | 3 |
| GhanaLSS | 2016-17 | 98246 | 90.2 | 317 | 2862 | 108 | 1472 | 85 | 10 | 796 | 10 | 786 | 21 |
| Guinea-Bissau | 2018-19 | 72940 | 12.6 | 165 | 176 | 372 | 0 | 45 | 9 | 313 | 58 | 255 | 0 |
| Nigeria | 2010Q3 | 17615 | 27.4 | 217 | 16 | 674 | 0 | 57 | 6 | 270 | 43 | 227 | 0 |
| Nigeria | 2011Q1 | 25278 | 47.3 | 302 | 37 | 593 | 0 | 39 | 6 | 226 | 10 | 216 | 0 |
| Nigeria | 2012Q3 | 18651 | 75.5 | 689 | 285 | 1985 | 0 | 63 | 6 | 337 | 19 | 318 | 0 |
| Nigeria | 2013Q1 | 25442 | 44.6 | 185 | 290 | 234 | 0 | 40 | 6 | 227 | 17 | 210 | 0 |
| Nigeria | 2015Q3 | 22740 | 15.5 | 25 | 4 | 0 | 36 | 70 | 6 | 268 | 101 | 167 | 0 |
| Nigeria | 2016Q1 | 24200 | 12.2 | 6 | 48 | 0 | 29 | 65 | 6 | 198 | 64 | 134 | 0 |
| Nigeria | 2018Q3 | 29376 | 16.9 | 5 | 13 | 0 | 120 | 63 | 6 | 203 | 66 | 137 | 0 |
| Nigeria | 2019Q1 | 28837 | 22.3 | 5 | 114 | 4 | 0 | 39 | 6 | 154 | 20 | 134 | 0 |
| Nigeria | 2023Q3 | 27139 | 21.9 | 39 | 17 | 94 | 0 | 41 | 6 | 164 | 33 | 131 | 0 |
| Nigeria | 2024Q1 | 27091 | 22.2 | 10 | 0 | 3 | 0 | 41 | 6 | 164 | 34 | 130 | 0 |
| Senegal | 2018-19 | 120688 | 32.2 | 20 | 582 | 0 | 0 | 49 | 14 | 619 | 27 | 592 | 0 |
| Tanzania | 2019-20 | 2170 | 88.7 | 5 | 0 | 0 | 0 | 30 | 27 | 623 | 339 | 284 | 0 |
| Tanzania | 2020-21 | 9986 | 85.1 | 27 | 0 | 26 | 0 | 30 | 30 | 798 | 171 | 627 | 0 |

Cells 8475, scored 7207.

### Foods left out of a wave (unit not established)

- GhanaLSS 2012-13: Eggs
- GhanaLSS 2016-17: Sausages and ham
- Guinea-Bissau 2018-19: Chili pepper, fresh; Cucumber; Fish, dried; Garlic; Mango; Stock cubes
- Nigeria 2010Q3: Bottled water; Eggs; Malt drink; Rice, imported ordinary; Soft drink; Tea, leaf; Tomato paste
- Nigeria 2011Q1: Cheese, fresh local; Fermented locust bean; Kola nut
- Nigeria 2012Q3: Biscuits; Cocoa drink powder; Eggs; Gari; Mango; Milk powder; Sugar, granulated; Tea, leaf
- Nigeria 2013Q1: Fermented locust bean
- Nigeria 2019Q1: Eggs; Milk, evaporated
- Nigeria 2023Q3: Biscuits; Cassava, fresh; Cheese, fresh local; Groundnuts, dry in shell; Tea, leaf; Tomato paste
- Nigeria 2024Q1: Biscuits; Gari
- Tanzania 2020-21: Eggs

### sha256

- `sealed/transfer_truth.parquet` `c44c66a66746e0a0131822658019de322588cd3e40709b45bb23fe79f2b5510d`
- `sealed/transfer_truth_sub.parquet` `fc0b926def3fd82692931ac208bd932e9bc0c022fc31589b2641d288b10d7cca`
- `pm/transfer_targets.parquet` `3b5724f9966ef64afbf9229350b33b368b76219774b08acc27d73a09ef7396cf`
- `pm/food_map_transfer.csv` `9cdb3797ec67912356b7acaf3af82d85f64f2ba7cd90491b48a3b15510cb7bd7`
- `pm/foods_transfer.csv` `811d1d808a6f452022e3aad0f4344a83c4372fd4f563b6526259d2024937ef2c`

## Amendment to the transfer test, 2026-12-24, before it was scored

Written after the main test's score was known and before any transfer score. Seven waves (GhanaLSS 1987-88 to 2012-13, EthiopiaRHS 2004
and 2009; 2,150 of 8,475 hidden cells) have no household purchase in a stated or weighed amount. The map publishes no price for such a
wave, so its guesses there, with ranges of about 10 in logs, are not claims the test should judge.
**The verdict is therefore read on waves with at least one usable purchase** (`waves with purchases` in the scorer; same pass rule, plain
coverage). The original line over all waves is printed and reported beside it, whichever way either falls.
Version 2 of the model changes the ranges only; it was made after the main score, which it therefore cannot be judged on.

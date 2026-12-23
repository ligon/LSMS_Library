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

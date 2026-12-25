# GH #2393: GhanaLSS names for palm oil, mutton and pito

Branch `sweep/ghana-food-followups-20261224`, base `0f08aae1f` (the merge of #2392).

## 1 What was found
- `CONTENTS.org`, community prices: each wave's price list has its own numbers, and `j` is the wave's food name. It said mutton folds into goat and pito into beer. The food list does not do that. Corrected.
- `CONTENTS.org`: no form for the 1991-92 price list survives. The files shipped as GLSS3's are GLSS4's, so the 1991-92 item numbers are inferred.
- `community_prices` serves the wave's own food name, not the country's. So two tables agree only where the wave's name is the country's.

## 2 Evidence for palm oil (Section 8H, code 21)
- Both questionnaires print "Palm oil" 021 and have no line for palm kernel oil. The GLSS3 Report (p. 138) lists home-produced oils as "Palm oil, coconut oil".
- 2005-06, 2012-13 and 2016-17 ask about both. Palm oil is 3,263 of 3,496, 3,002 of 3,137 and 1,773 of 1,822 own-production rows.
- Prices do not separate the oils: 200 cedis a beer bottle for both in 1991-92, 1,500 in 1998-99.
- Other surveys: GhanaSPS also keeps palm oil and palm kernel oil apart. `Mutton` is the name in GhanaSPS, Nigeria, Malawi and Togo, and `Pito` in Nigeria. No new name was needed here.

## 3 Before and after
Cold builds of every GhanaLSS table, and ten more calls with options, one private data root per arm.

| table | what moves |
|---|---|
| `food_acquired` | 6,372 rows (4,718 in 1991-92, 1,654 in 1998-99) change name. Quantities, prices and money are the same |
| `food_expenditures` | default and `labels='Aggregate'` frame-equal. `basis='total'`: 487 rows, 2,359,608 cedis, 1998-99, change name |
| `food_quantities` | the same rows, and own-produced palm oil in kg: 1991-92 483 to 564, 1998-99 765 to 855, 2005-06 1,766 to 1,733 (with 2.1 in unit `Unknown`; kg alone 1,764 to 1,731), 2012-13 2,187 to 1,971 |
| `food_prices` | the same rows. The sum of `Price` over a wave moves by at most 0.07% |
| kilogram factors | only palm oil moves; no row of another food changes factor or source |
| `nutrition` 1991-92, 1998-99 | the rows use food-table entry 11_004 (red palm oil), not 11_012 (palm kernel oil). Wave totals: vitamin A +65% and +61%, vitamin E +6.0% and +6.6%, iron -1.3% both, zinc -0.6% both, energy 0.00% and +0.15%. 390 and 487 households |
| `nutrition` 2005-06, 2012-13 | only kilograms move. Vitamin A -0.9% and -4.5%, vitamin E -0.2% and -0.9%, energy -0.03% and -0.12%. 4 and 17 households |
| `community_prices` | the same 660,168 prices. New names: mutton 239, 353, 1,420 and 552 rows and pito 499, 489, 1,764 and 344 rows (1991-92, 1998-99, 2012-13, 2016-17); palm oil 709 and 671 (1991-92, 1998-99). `obs` is renumbered for goat, mutton, beer, pito and wine, not for palm oil |
| `labels='1991-92'`, `labels='1998-99'` | palm oil reads "Oil (palm)" in every wave, not "Oil (red palm)": 23,274 purchases of 1991-92 and 1998-99 and 65,526 rows of later years |
| 15 other tables | frame-equal |

Hash probe: 22 of 584 country tables and 154 of 2,470 wave tables, all GhanaLSS; 0 of 53 build and 0 of 38 import fingerprints.

The purchase-based gates of `ghana_gate.py` were not run again: no purchase changes.

## 4 Price items that still have another name than the food
The food name `food_acquired` serves is on the right.

- 1987-88, 1988-89: Cassava (fresh) / Cassava; Fish / Fish (fresh and frozen), for smoked herring and dried tilapia; Milk / Milk (fresh), for a tin of evaporated milk.
- 1991-92, 1998-99: Guinea corn/sorghum / Guinea Corn/Sorghum (1998-99 also Sorghum); Kenkey / Kenkey/Banku; Eggplant/Cucumber / Eggplant; Pepper (dry) / Pepper (dried); Tomato / Tomato (fresh); Chocolate Drink / Chocolate. 1991-92 only: Tomato Puree / Tomato (paste).
- 2012-13: Guinea corn/sorghum / Guinea Corn/Sorghum; Chicken (live) / Chicken; Crustaceans / Crustacean; Milk (powdered) / Milk (powder); Milk (tinned, condensed) / Milk (tinned, condensed/unsweetened); Cola Nut / Kola Nut; Cassava (fresh) / Cassava; Other Nut/Seed / Other Nuts/Seeds.
- 2016-17: Guinea corn/sorghum / Guinea Corn/Sorghum; White Oats / White Oat; Chicken (broiler) / Chicken; Guineafowl / Guinea Fowl; Milk (tinned, condensed) / Milk (tinned, condensed/unsweetened); Milk (powdered) / Milk (powder); Pepper (fresh) / Pepper; Pepper (dried, red) / Pepper (dried); Cassava (fresh) / Cassava.

One change would settle these: pass the food items of the price table through `to_country_food_labels`, as `food_acquired` does.

## 5 Judgements
- "SHEEP - LIVE" (2016-17, 197 prices) is `Mutton`, because "GOAT - LIVE" is `Goat`. It was `Goat`.
- 1991-92 items 38 and 39 are goat and mutton by the order of the 1998-99 list. Both have a median of 1,000 cedis a kilogram, so prices cannot tell them apart.

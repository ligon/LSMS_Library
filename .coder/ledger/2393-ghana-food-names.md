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

## 4 The other price items (branch `sweep/price-food-names-20261224`, on `209111e7a`)
`price_item_table` now passes every `Food=yes` item through `ghanalss.to_country_food_labels`, which raises on a name the wave's food list lacks. The org tables keep the wave's own words, so the test that both lists share one vocabulary still holds.

39,658 prices change name (1987-88 2,193; 1988-89 1,644; 1991-92 5,260; 1998-99 5,316; 2012-13 14,663; 2016-17 10,582). `Price`, `NumberOfUnits`, `u` and `Description` are the same rows.

Household purchases with a price of the same food in their own cluster and round:

| wave | purchases | in a priced cluster | before | after | gain |
|---|---|---|---|---|---|
| 1987-88 | 50,830 | 47,027 | 15,997 | 17,057 | 1,060 |
| 1988-89 | 49,312 | 31,769 | 11,067 | 11,743 | 676 |
| 1991-92 | 394,835 | 270,308 | 155,283 | 197,246 | 41,963 |
| 1998-99 | 561,732 | 467,724 | 270,062 | 333,332 | 63,270 |
| 2005-06 | 966,597 | 0 | 0 | 0 | 0 |
| 2012-13 | 1,511,750 | 1,271,587 | 942,571 | 985,887 | 43,316 |
| 2016-17 | 973,326 | 396,479 | 253,300 | 276,914 | 23,614 |
| all | 4,508,382 | 2,484,894 | 1,648,280 | 1,822,179 | 173,899 |

No purchase loses one. Own-produced rows gain 50,632 (289,053 to 339,685). The match is on food, not unit: most purchases before 2016-17 record an amount of money only.

`labels=` works as before and finds more names: with `labels='Aggregate'`, 250,342 price rows keep their name instead of 288,387; most of these are not food.

Guinea corn and sorghum share one name in 1998-99, as in the household data.
In 2016-17, live broilers (220 prices), local birds (455) and layers (191)
share `Chicken (live)`. The rows remain distinct through `obs` and
`Description`. The 1987-88 and 1988-89 price lists distinguish smoked fish
from dried fish. The reasons for each case are in `CONTENTS.org`.

## 5 Judgements
- "SHEEP - LIVE" (2016-17, 197 prices) is `Mutton`, because "GOAT - LIVE" is `Goat`. It was `Goat`.
- 1991-92 items 38 and 39 are goat and mutton by the order of the 1998-99 list. Both have a median of 1,000 cedis a kilogram, so prices cannot tell them apart.

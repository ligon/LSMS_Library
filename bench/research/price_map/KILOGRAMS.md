# Kilograms: which quantities the price map may use

`households.py` turns food purchases into prices per kilogram or litre. This file says
which kilograms were measured, and counts what each rule removes. Nothing here uses a
market price. Paths are relative to `lsms_library/`.

## Verdicts

`exact` means the unit label states the mass or volume (Kg, Litre, a 50 kg bag). It is
admitted everywhere. `survey_kg` means the kilograms come from a producer's table.
`declared` means a table of unit definitions. `price_equivalent` means the library sized
the unit from prices, so it is never admitted. A country and wave with no verdict in
`households.py` is not admitted.

| country | wave | source | verdict | evidence |
|---|---|---|---|---|
| Mali | 2018-19, 2021-22 | survey_kg | **Weighed, admit.** Each product, unit and size was weighed at market; national median | `ehcvm.py:128-140`; `countries/Mali/_/derivations.yml:649-690`; `countries/Mali/_/CONTENTS.org:4198-4238` |
| Mali | 2014-15 | none | Only `exact` | no `Quantity_kg` in this wave |
| Niger | 2018-19, 2021-22 | survey_kg | **Weighed, admit, with weaker documents.** Same kind of file (`ehcvm_nsu_ner2021.dta`), but only Mali's manual describes the weighing | `ehcvm.py:128-140`; `countries/Niger/_/derivations.yml:640-690`; `countries/Niger/_/CONTENTS.org:3587-3627` |
| Niger | 2011-12, 2014-15 | none | Only `exact` | no `Quantity_kg` in these waves |
| Malawi | 2010-11 | survey_kg | **Weighed, admit after repair 1.** Digital scales, 48 markets, February-March 2011, regional means | `Malawi_IHS3_Food_Item_Conversion_Factors.pdf` pp. 1-2 and Appendix D; `countries/Malawi/2010-11/_/food_acquired.py:46` |
| Malawi | 2013-14, 2016-17 | survey_kg | **Weighed in 2011 and borrowed, admit after repair 1** | `countries/Malawi/2013-14/_/food_acquired.py:23`; `countries/Malawi/2016-17/_/food_acquired.py:18` |
| Malawi | 2019-20 | survey_kg | **Weighed, admit except rule 2.** 1,640 of the 1,768 factors were collected in the field, 71 imputed from other items, 57 calculated | `source` column of `ihs_foodconversion_factor_2020.dta`; IHS5 basic information document, market operation; `countries/Malawi/2019-20/_/food_acquired.py:19,67` |
| Malawi | 2024-25 | survey_kg | **Weighed in 2019-20 and borrowed, admit.** "Other" units are joined on their exact text, so rule 2 does not arise | `countries/Malawi/_/derivations.yml:104-155` |
| Malawi | 2004-05 | none | Only `exact` | no conversion table; `countries/Malawi/_/CONTENTS.org:3817` |
| Ethiopia | all | none | Only `exact`. The survey ships conversion files that `food_acquired` does not read | `countries/Ethiopia/_/CONTENTS.org:3235-3262` |
| Ethiopia | 2015-16 | declared | **A definition, admit** (14 lines, quintal = 100 kg) | `categorical_mapping/u.org:49` |

None of these tables is built from prices.

### 1. Malawi's 2011 table has two regions swapped in the library

`countries/Malawi/2010-11/_/ihs3_conversions.csv` holds the producer's Central column under
`Southern`, and the South column under `Central`. It is so in all 199 cells (of 271 compared)
where the two differ, checked against Appendix D as text and on the printed page (p. 17).
Three waves read the file. The factor is wrong on 70%, 64% and 67% of paid lines with
producer kilograms (2010-11, 2013-14, 2016-17), by a median of about 15%, 21% and 15%.

`households.py` puts the right column back and keeps the served value in
`Quantity_kg_served`. The result was checked against a re-run in memory of the three wave
scripts with the columns corrected: every compared line agrees. 1,555 lines in 2016-17 fit
two units with different answers and are dropped. The library file itself is unchanged.

### 2. Malawi 2019-20 gives every "other" unit of a food the same weight

The wave script averages factors over region, item and unit code. Code 23 is "other
(specify)", so a sachet, a basin and a spoon of one food share one factor. Those lines are
refused.

### Weak points that remain

- **Malawi, labelled sachets.** The label wins over the weighing. In 2019-20 a "25 g"
  sachet of cooking oil weighed 38-45 g, so 46% of kept cooking-oil lines carry a price that
  is too high. `kg_conflict` marks them. Other waves use the same labels and cannot be checked.
- **Mali and Niger, 2018-19.** The weighing table uses 2021-22 product codes, so foods are
  matched by label. Mali's industrial sugar sachet and shea butter pot look wrong
  (`countries/Mali/_/CONTENTS.org:4198-4238`).
- **Mali 2014-15.** 62% of the lines in grams and 70% of those in centilitres are more than
  7 times away from the regional median, like a count of 1 entered against "gram". They pass
  every rule. Medians absorb them; means do not.
- **Site Q screens quantities, not prices.** In Niger 2018-19 soured milk
  is 14% of kept spending on listed foods, most of it a few very dear lines
  (`countries/Niger/_/CONTENTS.org:4671`).

### Check: weighed units against stated units

Within a wave, region and food with at least 10 lines of each kind, this is the median log
price per kilogram of lines with producer kilograms, minus that of `exact` lines.

| country | wave | cells | median gap | 10th to 90th percentile |
|---|---|---|---|---|
| Malawi | 2010-11 | 39 | -0.05 | -1.11 to 0.86 |
| Malawi | 2013-14 | 9 | -0.66 | -1.43 to 0.04 |
| Malawi | 2016-17 | 40 | 0.17 | -0.63 to 0.96 |
| Malawi | 2019-20 | 64 | 0.50 | -0.27 to 1.38 |
| Malawi | 2024-25 | 56 | 0.31 | -0.18 to 0.88 |
| Mali | 2018-19 | 173 | 0.11 | -1.01 to 0.76 |
| Mali | 2021-22 | 175 | 0.14 | -0.85 to 0.96 |
| Niger | 2018-19 | 51 | 0.06 | -0.25 to 0.37 |
| Niger | 2021-22 | 65 | -0.03 | -0.35 to 0.35 |

Niger agrees well. In Malawi 2019-20 and 2024-25 weighed units look dearer. That may be a
premium on small lots or an error in the weights; household data alone cannot say which.

## Litres and kilograms

`foods.csv` sets the unit. A line in the other unit uses the producer's weighed kilograms if
the line has them (3,713 lines, nearly all Malawi flour and potatoes sold by the 5-litre bucket).
Otherwise only foods that pour are converted: oils 0.92 kg/L, milk and yogurt 1.03, soft
drinks, malt drinks and juice 1.04, local spirits 0.95, beer 1.01, water 1.00, honey 1.42. Everything else is dropped.
Foods outside the list keep their own unit.

## What each step removes

Steps apply in the order shown, to purchases with a positive payment. The donor rule is
`transformations.PURCHASE_GAP_DONOR_CLASSES`; "too high" and "too low" are
`quantity_audit.implausible_quantities`, run on every source and wave. Shares are
unweighted. The last column also requires a food on the shared list.

### Share of purchase spending, percent

| country | wave | no quantity or no usable unit | unit sized from prices | pooled other unit | repair ambiguous | donor rule | too high | too low | litre/kg | **kept** | kept, on food list |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Ethiopia | 2011-12 | 13.4 | 2.2 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 84.4 | 73.9 |
| Ethiopia | 2013-14 | 0.9 | 7.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 91.3 | 76.9 |
| Ethiopia | 2015-16 | 0.0 | 29.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.3 | 70.0 | 68.7 |
| Ethiopia | 2018-19 | 0.0 | 28.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 71.0 | 70.3 |
| Ethiopia | 2021-22 | 0.0 | 27.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 72.3 | 71.6 |
| Malawi | 2004-05 | 0.5 | 45.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 54.4 | 46.9 |
| Malawi | 2010-11 | 0.3 | 8.9 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.1 | 90.6 | 82.2 |
| Malawi | 2013-14 | 0.6 | 43.7 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.0 | 55.5 | 50.1 |
| Malawi | 2016-17 | 0.4 | 22.4 | 0.0 | 0.2 | 0.0 | 0.0 | 0.0 | 0.0 | 76.9 | 65.6 |
| Malawi | 2019-20 | 0.2 | 9.0 | 1.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 89.2 | 76.0 |
| Malawi | 2024-25 | 0.4 | 17.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 82.2 | 69.4 |
| Mali | 2014-15 | 2.4 | 41.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.3 | 56.4 | 54.7 |
| Mali | 2018-19 | 0.0 | 2.7 | 0.0 | 0.0 | 0.0 | 1.0 | 0.0 | 0.0 | 96.2 | 92.3 |
| Mali | 2021-22 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 99.7 | 96.0 |
| Niger | 2011-12 | 7.4 | 60.6 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.1 | 31.8 | 28.3 |
| Niger | 2014-15 | 6.7 | 61.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 31.7 | 28.2 |
| Niger | 2018-19 | 0.0 | 0.7 | 0.0 | 0.0 | 15.4 | 0.0 | 0.0 | 0.0 | 83.9 | 83.3 |
| Niger | 2021-22 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 99.7 | 99.3 |

### Share of lines, percent

| country | wave | no quantity or no usable unit | unit sized from prices | pooled other unit | repair ambiguous | donor rule | too high | too low | litre/kg | **kept** | kept, on food list |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Ethiopia | 2011-12 | 1.2 | 4.7 | 0.0 | 0.0 | 0.0 | 0.2 | 0.0 | 0.0 | 93.9 | 89.3 |
| Ethiopia | 2013-14 | 0.7 | 8.6 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.1 | 90.5 | 87.1 |
| Ethiopia | 2015-16 | 0.0 | 41.4 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.3 | 58.2 | 56.8 |
| Ethiopia | 2018-19 | 0.0 | 34.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 65.1 | 64.4 |
| Ethiopia | 2021-22 | 0.0 | 33.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 66.2 | 65.4 |
| Malawi | 2004-05 | 0.6 | 65.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 33.3 | 30.1 |
| Malawi | 2010-11 | 0.1 | 12.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 87.0 | 79.8 |
| Malawi | 2013-14 | 0.2 | 56.4 | 0.0 | 0.0 | 0.0 | 0.1 | 0.1 | 0.0 | 43.2 | 37.5 |
| Malawi | 2016-17 | 0.3 | 32.5 | 0.0 | 0.9 | 0.0 | 0.0 | 0.0 | 0.0 | 66.2 | 58.2 |
| Malawi | 2019-20 | 0.1 | 10.1 | 1.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 87.9 | 75.6 |
| Malawi | 2024-25 | 0.1 | 21.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 77.9 | 63.5 |
| Mali | 2014-15 | 2.5 | 63.8 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.2 | 33.6 | 31.6 |
| Mali | 2018-19 | 0.0 | 3.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 96.9 | 86.3 |
| Mali | 2021-22 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 99.7 | 89.1 |
| Niger | 2011-12 | 8.8 | 70.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 20.5 | 16.8 |
| Niger | 2014-15 | 8.4 | 76.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 15.6 | 12.6 |
| Niger | 2018-19 | 0.0 | 0.9 | 0.0 | 0.0 | 14.6 | 0.0 | 0.0 | 0.0 | 84.4 | 83.3 |
| Niger | 2021-22 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 99.9 | 99.1 |

### Lines

| country | wave | paid lines | no quantity or no usable unit | unit sized from prices | pooled other unit | repair ambiguous | donor rule | too high | too low | litre/kg | **kept** | kept, on food list |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Ethiopia | 2011-12 | 19,166 | 225 | 902 | 0 | 0 | 0 | 29 | 6 | 4 | 18,000 | 17,111 |
| Ethiopia | 2013-14 | 32,484 | 236 | 2,800 | 0 | 0 | 0 | 22 | 2 | 23 | 29,401 | 28,299 |
| Ethiopia | 2015-16 | 52,852 | 3 | 21,889 | 0 | 0 | 0 | 28 | 14 | 137 | 30,781 | 30,011 |
| Ethiopia | 2018-19 | 84,871 | 0 | 29,439 | 0 | 0 | 0 | 2 | 5 | 201 | 55,224 | 54,617 |
| Ethiopia | 2021-22 | 74,718 | 0 | 25,248 | 0 | 0 | 0 | 0 | 2 | 15 | 49,453 | 48,876 |
| Malawi | 2004-05 | 108,094 | 696 | 71,239 | 0 | 0 | 0 | 18 | 18 | 88 | 36,035 | 32,487 |
| Malawi | 2010-11 | 137,069 | 161 | 17,476 | 0 | 0 | 0 | 41 | 38 | 108 | 119,245 | 109,423 |
| Malawi | 2013-14 | 59,310 | 131 | 33,454 | 0 | 0 | 0 | 63 | 38 | 21 | 25,603 | 22,262 |
| Malawi | 2016-17 | 179,039 | 592 | 58,191 | 0 | 1,555 | 0 | 31 | 40 | 37 | 118,593 | 104,180 |
| Malawi | 2019-20 | 198,535 | 106 | 20,091 | 3,574 | 0 | 0 | 32 | 40 | 88 | 174,604 | 150,181 |
| Malawi | 2024-25 | 248,010 | 342 | 54,362 | 0 | 0 | 0 | 67 | 69 | 38 | 193,132 | 157,374 |
| Mali | 2014-15 | 101,668 | 2,505 | 64,817 | 0 | 0 | 0 | 16 | 0 | 156 | 34,174 | 32,123 |
| Mali | 2018-19 | 103,513 | 0 | 3,257 | 0 | 0 | 0 | 1 | 0 | 0 | 100,255 | 89,304 |
| Mali | 2021-22 | 104,419 | 0 | 304 | 0 | 0 | 0 | 0 | 0 | 0 | 104,115 | 93,046 |
| Niger | 2011-12 | 154,523 | 13,669 | 108,978 | 0 | 0 | 0 | 35 | 71 | 169 | 31,601 | 25,954 |
| Niger | 2014-15 | 130,318 | 10,967 | 98,985 | 0 | 0 | 0 | 28 | 32 | 27 | 20,279 | 16,366 |
| Niger | 2018-19 | 63,911 | 1 | 597 | 0 | 0 | 9,352 | 0 | 0 | 0 | 53,961 | 53,246 |
| Niger | 2021-22 | 98,246 | 0 | 82 | 0 | 0 | 0 | 0 | 0 | 0 | 98,164 | 97,385 |

Notes on the large removals:

- Ethiopia 2011-12, no quantity: payments with a blank or zero purchased quantity
  (`countries/Ethiopia/_/CONTENTS.org:3759`).
- Niger 2018-19, donor rule: purchases the library revalued at other households' local
  median, or whose last quantity was computed (`countries/Niger/_/CONTENTS.org:4570`).
- Mali 2018-19, too high: one line.

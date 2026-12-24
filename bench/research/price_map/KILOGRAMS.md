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

The repair first reads one cell to see which way round the file is, so it exchanges nothing once the library is corrected (issue #2369). Tested on the
523,907 lines of the three waves with the corrected file of pull request #2389: no line changes.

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

# The other sixteen food countries

Same rules, with those below added. Every added rule names its country, so the four
countries above are built exactly as before. Their output lives in a separate file.

## Verdicts

`exact` (a unit that states its mass or volume) is admitted everywhere except where rules
3 to 6 refuse it. Kinds of kilogram: **weighed** by the survey, **stated** by the household or label,
**producer conversion** (a table whose method is not described), **price-derived**
and **unknown**. The last two are refused. Shares that are price-derived appear in the table of
removals as "unit sized from prices".

| country | wave | source | verdict | evidence |
|---|---|---|---|---|
| Benin | 2018-19, 2021-22 | exact, declared | **Stated, admit.** `declared` is meat sold "avec os au Kg" or "sans os au Kg" (with or without bone, by the kilogram). A weighing table exists but the library does not read it | `ehcvm.py:128-140` |
| Burkina_Faso | 2014 | exact | **Stated, admit.** Only the first of four visits asked quantities | `countries/Burkina_Faso/_/CONTENTS.org:1207` |
| Burkina_Faso | 2018-19, 2021-22 | survey_kg | **Weighed, admit, with weaker documents.** Same kind of file as Mali's (`ehcvm_nsu_bfa2021.dta`), national median; only Mali's manual describes the weighing | `countries/Burkina_Faso/_/derivations.yml:449-480`; `countries/Burkina_Faso/_/CONTENTS.org:3572` |
| Cambodia | 2019-20 | exact | **Stated, admit, except rule 4** | `countries/Cambodia/_/CONTENTS.org:330` |
| CotedIvoire | 2018-19, 2021-22 | exact, declared | **Stated, admit.** `declared` is beef by the kilogram, as in Benin. No food rows in 1985-88 | `countries/CotedIvoire/_/CONTENTS.org:1434` |
| EthiopiaRHS | 1989 | none | **Unknown, refuse.** Units are bare codes, and which code list applies is open | `countries/EthiopiaRHS/_/CONTENTS.org:1348` |
| EthiopiaRHS | 1994a, 1994b, 1995, 1997 | exact | **Stated, admit** (Kg, litre, gram, 100 kg) | unit labels |
| GhanaLSS | 1987-88 to 2012-13 | none | **Money only.** No purchase quantity was asked | `countries/GhanaLSS/1998-99/_/food_acquired.py:7` |
| GhanaLSS | 2016-17 | exact | **Stated, admit** pound, Kg, litre and ml; rule 5 refuses the rest | unit labels |
| GhanaSPS | 2009-10, 2013-14, 2017-18 | exact | **Stated, admit** pound, Kg and litre. "Gallon" stays out: no document says which gallon | unit labels |
| Guatemala | 2000 | exact | **Stated, admit** pounds, ounces, grams, quintals, and litres of foods that pour | rule 7 |
| Guatemala | 2000 | survey_kg | **Producer conversion, admit.** INE turned pieces, dozens and bottles into pounds. No document found says how; the factor is mostly fixed by food and unit, not by price | `countries/Guatemala/2000/_/food_acquired.py:28`; `countries/Guatemala/_/CONTENTS.org:574` |
| Guinea-Bissau | 2018-19 | exact, declared | **Stated, admit** (`declared` is "Litro") | unit labels |
| Guinea-Bissau | 2021-22 | all | **Distorted, refuse the wave** (rule 3) | `countries/Guinea-Bissau/_/derivations.yml:198` |
| Nigeria | 2010Q3 | exact | **Stated, admit** except grams (rule 5) | unit labels |
| Nigeria | 2011Q1 | survey_kg | **Unknown, refuse.** The food page prints codes 1 to 4 only; that the sized codes mean the farm card is inferred | `countries/Nigeria/_/derivations.yml:939` |
| Nigeria | 2012Q3, 2013Q1 | survey_kg | **Producer conversion, admit.** World Bank table for the round; its method is not stated | `countries/Nigeria/_/derivations.yml:1097,1199` |
| Nigeria | 2015Q3, 2016Q1 | survey_kg | **Weighed, admit.** Market survey in 12 states before wave 3, by zone; 167 of 1,029 factors rest on an assumption noted in the file | Wave 5 basic information document, 8.3.1; `countries/Nigeria/_/derivations.yml:1276` |
| Nigeria | 2018Q3, 2019Q1, 2023Q3, 2024Q1 | survey_kg | **Weighed, admit.** The same factors, with a few units added in wave 4 | same document; `countries/Nigeria/_/derivations.yml:1026,1714` |
| Panama | 1997, 2003, 2008 | exact, declared | **Stated, admit.** `declared` is ounces and US gallons | `countries/Panama/_/units.py:16-24`; `countries/Panama/2003/_/food_acquired.py:12` |
| Senegal | 2018-19, 2021-22 | survey_kg | **Weighed, admit, with weaker documents,** as Burkina_Faso. The three near-zero quantities of 2018-19 are already blank in the library | `countries/Senegal/_/derivations.yml:211-245,365` |
| Serbia | 2007 | exact, declared | **Stated, admit** (diary; `declared` is "litar") | unit labels |
| Tanzania | 2008-09 to 2020-21 | exact | **Stated, admit after rule 6** | `countries/Tanzania/_/tanzania.py:751` |
| Togo | 2018 | exact, declared | **Stated, admit** | unit labels |
| Togo | 2021-22 | exact, declared | **Stated, admit.** The producer multiplied the seven-day quantity by a regional factor; the library divides it out. The price comes from the last purchase, which it never touched | `countries/Togo/_/derivations.yml:133,214`; `countries/Togo/_/CONTENTS.org:1475` |
| Uganda | 2005-06 to 2019-20 | exact | **Stated, admit** after rule 5. The 2015-16 hundredfold error is in crop sales, not in food | `countries/Uganda/_/CONTENTS.org:3553` |

In the EHCVM countries (Benin, Burkina_Faso, CotedIvoire, Guinea-Bissau, Senegal, Togo) a price is
the household's last purchase, and `lot_qty` is its size. Nigeria's rounds are separate waves;
from 2018Q3 its lines are the last purchase within 30 days.

### 3. Guinea-Bissau 2021-22 is refused

Every released quantity is an even whole number, the last purchase included. The same
rounding applied to the 2018-19 answers turns 10% of lines in kilograms and litres into zero and lowers the
price of the rest by a third on average. Keeping only large lots would keep only bulk buyers.

### 4. Cambodia: bought and obtained foods

A household gives one quantity per food. Where it both bought and obtained the food, the
library splits that quantity by value. Those lines are refused. All others are the
household's own figure.

### 5. Labels that cannot mean what they say

Each stated unit is compared with plain Kg, litre or pound lines of the same food and wave.
If its median price is more than twice or less than half of theirs in any wave with ten
matched lines, the label is refused in every wave. Bare metric units (Gram, ml) are refused
only in the wave concerned. Household prices are used here to refuse a unit, never to size one.
The cost is that a true premium of more than two on a small pack is removed too.

| country | label | waves over the limit | refused in | price relative to plain units |
|---|---|---|---|---|
| Burkina_Faso | Sac (50 Kg) | 2014 | all waves | 0.42 |
| GhanaLSS | Gram | 2016-17 | wave | 5.2 |
| GhanaLSS | Tonne | 2016-17 | all waves | 0.00054 |
| GhanaLSS | Tot (25ml) | 2016-17 | all waves | 7.7 |
| GhanaSPS | Tonne | 2017-18 | all waves | 0.0006 |
| Nigeria | g | 2010Q3 | wave | 2.5 |
| Nigeria | ml | 2010Q3 | wave | 2.2 |
| Senegal | Bouteille de 33 cl | 2021-22 | all waves | 0.3 |
| Uganda | Basket (10 kg) | 2010-11 | all waves | 0.3 |
| Uganda | Basket (5 kg) | 2010-11, 2011-12 | all waves | 0.27 to 0.3 |
| Uganda | Bottle(150ml) | 2011-12, 2015-16 | all waves | 2.7 to 3.3 |
| Uganda | Bottle(250ml) | 2011-12 | all waves | 3.3 |
| Uganda | Buns (100 g) | 2009-10 | all waves | 0.47 |
| Uganda | Buns (200 g) | 2009-10, 2011-12 | all waves | 0.29 to 0.47 |
| Uganda | Glass(0.25lt) | 2005-06, 2011-12, 2015-16 | all waves | 2.2 to 5 |
| Uganda | Gram | 2005-06, 2011-12 | wave | 4.2 to 4.2e+02 |
| Uganda | Jerrican (2 lts) | 2010-11 | all waves | 0.42 |
| Uganda | Jug (1.5 lts) | 2009-10 | all waves | 0.33 |
| Uganda | Jug (2 lts) | 2010-11, 2018-19, 2019-20 | all waves | 0.33 to 0.42 |
| Uganda | Metallic tumbler (100g) - Big | 2013-14, 2015-16 | all waves | 2.5 to 2.6 |
| Uganda | Metallic tumbler (50g) - Small | 2010-11, 2011-12, 2013-14, 2015-16 | all waves | 2.5 to 4.2 |
| Uganda | Nice cup (100g) - Large | 2010-11, 2011-12, 2013-14, 2015-16, 2018-19, 2019-20 | all waves | 2.8 to 3.7 |
| Uganda | Nice cup (50g) - Small | 2010-11, 2011-12, 2013-14, 2015-16, 2018-19, 2019-20 | all waves | 3.3 to 5 |
| Uganda | Nice cup (60g) - Medium | 2010-11, 2011-12, 2013-14, 2015-16, 2018-19, 2019-20 | all waves | 4.6 to 6.7 |
| Uganda | Nomi Tin (250g) | 2013-14 | all waves | 8.9 |
| Uganda | Nomi Tin (500g) | 2013-14, 2015-16 | all waves | 3 to 4 |
| Uganda | Packet (1 kg) | 2009-10 | all waves | 0.43 |
| Uganda | Packet (100 g) | 2005-06, 2010-11, 2011-12, 2015-16 | all waves | 0.32 to 2.5 |
| Uganda | Packet(125g) | 2009-10, 2010-11 | all waves | 0.26 to 0.4 |
| Uganda | Plastic plate (30g) - Small | 2010-11, 2011-12, 2013-14, 2015-16 | all waves | 3.7 to 7.5 |
| Uganda | Plastic plate (60g) - Large | 2010-11, 2013-14, 2015-16 | all waves | 6.2 to 8.3 |
| Uganda | Sacket (10g) | 2011-12, 2013-14, 2015-16 | all waves | 2.5 to 4.9 |
| Uganda | Sacket (15g) | 2011-12 | all waves | 4.9 |
| Uganda | Sacket (20g) | 2011-12, 2013-14, 2015-16 | all waves | 2.4 to 2.5 |
| Uganda | Sacket (30g) | 2019-20 | all waves | 2.8 |
| Uganda | Sacket (50g) | 2015-16, 2018-19, 2019-20 | all waves | 3.3 to 3.7 |
| Uganda | Tot (50 ml) | 2009-10, 2013-14, 2015-16, 2018-19 | all waves | 2.5 to 12 |

### 6. Litres recorded as kilograms

- **Tanzania.** The library turns every litre into "Kg". For cooking oil, fresh milk, soft drinks and
  beer, at least 96% of paid lines in the raw files are litres or millilitres, so these
  are read as litres. Honey is 86% litres and the line does not say which, so it is dropped.
- **Nigeria.** The producer's kilograms of a liquid are litres (`countries/Nigeria/_/derivations.yml:1148`).
- **Guatemala.** INE counts a litre as 2.2 pounds, so foods that pour are read as litres.

### 7. Guatemala: stated or computed pounds

The library serves every line in pounds and calls it exact. The raw unit separates the two:
56% of spending was reported in a unit of mass or in litres and agrees with that unit's
definition; the rest is INE's conversion and is marked `survey_kg`.

### Places

- **GhanaSPS** has no region table. Each enumeration area takes the region of its 2017-18
  households (the strata of that wave are the ten regions; 92% of households agree).
- **Panama** has no region table and no household roster in the library, so its lines have
  no `Region`, `hh_size` or `hh_spend_pc`. They serve national figures only. The raw covers
  do name the province.
- **Guatemala** has regions already.
- Uganda 2019-20 has no sugar purchases in `food_acquired` at all.
- No interview month: EthiopiaRHS, GhanaSPS, Guatemala, Panama, GhanaLSS 2012-13 and 2016-17,
  Guinea-Bissau 2021-22.

### Check: producer kilograms against stated units

Same measure as above. In Nigeria and Guatemala the food is often sold by the piece or the heap
where the producer's table is used, so a small-lot premium is expected.

| country | wave | cells | median gap | 10th to 90th percentile |
|---|---|---|---|---|
| Burkina_Faso | 2018-19 | 111 | 0.00 | -0.35 to 0.57 |
| Burkina_Faso | 2021-22 | 127 | 0.09 | -0.45 to 0.60 |
| Guatemala | 2000 | 162 | 0.14 | -0.20 to 0.42 |
| Nigeria | 2012Q3 | 60 | -0.00 | -0.35 to 0.30 |
| Nigeria | 2013Q1 | 59 | 0.05 | -0.52 to 0.73 |
| Nigeria | 2015Q3 | 97 | -0.00 | -0.88 to 0.70 |
| Nigeria | 2016Q1 | 78 | -0.15 | -0.91 to 0.72 |
| Nigeria | 2018Q3 | 65 | 0.11 | -0.55 to 0.73 |
| Nigeria | 2019Q1 | 43 | 0.00 | -0.32 to 0.25 |
| Nigeria | 2023Q3 | 37 | 0.11 | -0.36 to 0.28 |
| Nigeria | 2024Q1 | 32 | 0.03 | -0.25 to 0.22 |
| Senegal | 2018-19 | 352 | 0.05 | -0.51 to 0.65 |
| Senegal | 2021-22 | 369 | 0.11 | -0.56 to 0.80 |

## What each step removes

### Share of purchase spending, percent

| country | wave | no quantity or no usable unit | unit sized from prices | kilograms refused | quantity distorted | unit label contradicted | litre/kg | too high | too low | **kept** | kept, on food list |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Benin | 2018-19 | 0.0 | 75.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 24.4 | 24.0 |
| Benin | 2021-22 | 0.0 | 69.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 30.4 | 30.0 |
| Burkina_Faso | 2014 | 76.5 | 13.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 10.3 | 9.2 |
| Burkina_Faso | 2018-19 | 0.0 | 5.1 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 94.8 | 90.1 |
| Burkina_Faso | 2021-22 | 0.0 | 7.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 92.6 | 88.0 |
| Cambodia | 2019-20 | 25.2 | 9.4 | 0.0 | 0.9 | 0.0 | 0.0 | 0.0 | 0.0 | 64.5 | 50.9 |
| CotedIvoire | 2018-19 | 0.0 | 68.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 31.9 | 31.9 |
| CotedIvoire | 2021-22 | 0.0 | 65.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 34.3 | 34.2 |
| EthiopiaRHS | 1989 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| EthiopiaRHS | 1994a | 1.3 | 58.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 40.0 | 37.6 |
| EthiopiaRHS | 1994b | 0.7 | 54.3 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 45.0 | 41.2 |
| EthiopiaRHS | 1995 | 1.0 | 66.5 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 32.5 | 29.3 |
| EthiopiaRHS | 1997 | 0.3 | 46.6 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 53.1 | 49.0 |
| GhanaLSS | 1987-88 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| GhanaLSS | 1988-89 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| GhanaLSS | 1991-92 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| GhanaLSS | 1998-99 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| GhanaLSS | 2005-06 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| GhanaLSS | 2012-13 | 100.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| GhanaLSS | 2016-17 | 16.4 | 75.9 | 0.0 | 0.0 | 0.7 | 0.0 | 0.0 | 0.0 | 7.0 | 6.8 |
| GhanaSPS | 2009-10 | 6.1 | 86.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 6.9 | 6.9 |
| GhanaSPS | 2013-14 | 0.0 | 93.4 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 6.6 | 6.5 |
| GhanaSPS | 2017-18 | 9.1 | 80.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 10.8 | 10.6 |
| Guatemala | 2000 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 100.0 | 84.7 |
| Guinea-Bissau | 2018-19 | 0.0 | 62.9 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 37.0 | 36.2 |
| Guinea-Bissau | 2021-22 | 0.0 | 52.3 | 0.0 | 47.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 |
| Nigeria | 2010Q3 | 1.2 | 32.5 | 0.0 | 0.0 | 8.4 | 0.6 | 0.0 | 0.0 | 57.2 | 53.8 |
| Nigeria | 2011Q1 | 0.2 | 2.1 | 1.6 | 0.0 | 0.0 | 0.7 | 0.0 | 0.0 | 95.4 | 88.5 |
| Nigeria | 2012Q3 | 0.2 | 0.4 | 0.0 | 0.0 | 0.0 | 0.2 | 0.0 | 0.0 | 99.1 | 93.6 |
| Nigeria | 2013Q1 | 0.6 | 0.4 | 0.0 | 0.0 | 0.0 | 0.2 | 0.0 | 0.0 | 98.8 | 94.8 |
| Nigeria | 2015Q3 | 0.0 | 1.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 98.6 | 94.9 |
| Nigeria | 2016Q1 | 0.0 | 1.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 98.9 | 94.8 |
| Nigeria | 2018Q3 | 0.0 | 3.7 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 96.2 | 93.1 |
| Nigeria | 2019Q1 | 0.0 | 0.4 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 99.6 | 95.6 |
| Nigeria | 2023Q3 | 0.0 | 0.3 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 99.6 | 95.5 |
| Nigeria | 2024Q1 | 0.0 | 0.2 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 99.7 | 94.6 |
| Panama | 1997 | 13.3 | 31.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 55.7 | 55.1 |
| Panama | 2003 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 99.9 | 93.1 |
| Panama | 2008 | 1.2 | 5.9 | 0.0 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 92.8 | 88.2 |
| Senegal | 2018-19 | 0.0 | 0.2 | 0.0 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 99.8 | 95.7 |
| Senegal | 2021-22 | 0.0 | 0.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 99.9 | 98.3 |
| Serbia | 2007 | 10.5 | 9.1 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 80.4 | 63.4 |
| Tanzania | 2008-09 | 0.0 | 1.2 | 0.0 | 0.0 | 0.0 | 0.7 | 0.1 | 0.0 | 98.0 | 86.8 |
| Tanzania | 2010-11 | 0.0 | 0.7 | 0.0 | 0.0 | 0.0 | 0.5 | 0.0 | 0.0 | 98.8 | 86.9 |
| Tanzania | 2012-13 | 0.0 | 0.7 | 0.0 | 0.0 | 0.0 | 0.6 | 0.0 | 0.0 | 98.7 | 86.0 |
| Tanzania | 2014-15 | 0.0 | 0.9 | 0.0 | 0.0 | 0.0 | 0.4 | 0.0 | 0.0 | 98.7 | 85.1 |
| Tanzania | 2019-20 | 0.0 | 1.5 | 0.0 | 0.0 | 0.0 | 0.4 | 0.1 | 0.0 | 98.0 | 86.9 |
| Tanzania | 2020-21 | 0.7 | 10.1 | 0.0 | 0.0 | 0.0 | 0.4 | 0.0 | 0.2 | 88.6 | 84.9 |
| Togo | 2018 | 0.0 | 75.8 | 0.0 | 0.0 | 0.0 | 0.2 | 0.0 | 0.0 | 24.0 | 23.7 |
| Togo | 2021-22 | 0.0 | 80.9 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 0.0 | 19.1 | 19.1 |
| Uganda | 2005-06 | 12.0 | 28.6 | 0.0 | 0.0 | 4.4 | 4.5 | 0.0 | 0.0 | 50.6 | 46.9 |
| Uganda | 2009-10 | 9.1 | 28.4 | 0.0 | 0.0 | 4.7 | 5.0 | 0.0 | 0.0 | 52.9 | 49.5 |
| Uganda | 2010-11 | 10.4 | 29.0 | 0.0 | 0.0 | 4.1 | 4.6 | 0.0 | 0.0 | 52.0 | 47.5 |
| Uganda | 2011-12 | 10.8 | 30.2 | 0.0 | 0.0 | 4.0 | 4.6 | 0.0 | 0.0 | 50.3 | 47.1 |
| Uganda | 2013-14 | 8.7 | 30.8 | 0.0 | 0.0 | 5.3 | 3.2 | 0.0 | 0.0 | 52.0 | 49.1 |
| Uganda | 2015-16 | 8.5 | 30.2 | 0.0 | 0.0 | 4.8 | 3.9 | 0.0 | 0.0 | 52.6 | 49.9 |
| Uganda | 2018-19 | 8.3 | 30.1 | 0.0 | 0.0 | 7.9 | 3.7 | 0.0 | 0.0 | 49.9 | 47.5 |
| Uganda | 2019-20 | 9.3 | 30.6 | 0.0 | 0.0 | 9.2 | 3.6 | 0.0 | 0.0 | 47.3 | 45.1 |

### Lines

| country | wave | paid lines | no quantity or no usable unit | unit sized from prices | kilograms refused | quantity distorted | unit label contradicted | litre/kg | too high | too low | **kept** | kept, on food list |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Benin | 2018-19 | 133,126 | 16 | 117,202 | 0 | 0 | 0 | 0 | 0 | 0 | 15,908 | 15,676 |
| Benin | 2021-22 | 140,570 | 7 | 121,984 | 0 | 0 | 0 | 0 | 0 | 0 | 18,579 | 18,234 |
| Burkina_Faso | 2014 | 546,012 | 449,211 | 57,770 | 0 | 0 | 36 | 15 | 1 | 0 | 38,979 | 30,396 |
| Burkina_Faso | 2018-19 | 91,957 | 0 | 7,980 | 0 | 0 | 7 | 0 | 0 | 0 | 83,970 | 78,144 |
| Burkina_Faso | 2021-22 | 144,655 | 0 | 11,930 | 0 | 0 | 1 | 21 | 0 | 0 | 132,703 | 126,790 |
| Cambodia | 2019-20 | 32,344 | 2,719 | 3,947 | 0 | 291 | 0 | 0 | 0 | 16 | 25,371 | 13,365 |
| CotedIvoire | 2018-19 | 182,891 | 1 | 161,966 | 0 | 0 | 0 | 0 | 0 | 0 | 20,924 | 20,888 |
| CotedIvoire | 2021-22 | 179,055 | 6 | 155,741 | 0 | 0 | 0 | 0 | 0 | 0 | 23,308 | 23,244 |
| EthiopiaRHS | 1989 | 1,612 | 1,612 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| EthiopiaRHS | 1994a | 9,418 | 194 | 6,970 | 0 | 0 | 0 | 3 | 0 | 0 | 2,251 | 2,064 |
| EthiopiaRHS | 1994b | 8,628 | 47 | 6,354 | 0 | 0 | 0 | 1 | 0 | 0 | 2,226 | 2,039 |
| EthiopiaRHS | 1995 | 8,357 | 86 | 6,468 | 0 | 0 | 0 | 3 | 0 | 0 | 1,800 | 1,694 |
| EthiopiaRHS | 1997 | 9,565 | 16 | 6,897 | 0 | 0 | 0 | 3 | 0 | 0 | 2,649 | 2,509 |
| GhanaLSS | 1987-88 | 50,830 | 50,830 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| GhanaLSS | 1988-89 | 49,312 | 49,312 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| GhanaLSS | 1991-92 | 394,835 | 394,835 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| GhanaLSS | 1998-99 | 443,755 | 443,755 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| GhanaLSS | 2005-06 | 966,597 | 966,597 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| GhanaLSS | 2012-13 | 1,511,750 | 1,511,750 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| GhanaLSS | 2016-17 | 973,322 | 102,900 | 830,486 | 0 | 0 | 9,120 | 256 | 35 | 6 | 30,519 | 29,166 |
| GhanaSPS | 2009-10 | 96,513 | 4,595 | 87,622 | 0 | 0 | 6 | 27 | 1 | 0 | 4,262 | 4,232 |
| GhanaSPS | 2013-14 | 106,981 | 0 | 103,094 | 0 | 0 | 3 | 33 | 0 | 0 | 3,851 | 3,819 |
| GhanaSPS | 2017-18 | 118,505 | 7,349 | 104,195 | 0 | 0 | 45 | 37 | 0 | 0 | 6,879 | 6,752 |
| Guatemala | 2000 | 191,790 | 0 | 0 | 0 | 0 | 0 | 0 | 33 | 39 | 191,718 | 154,811 |
| Guinea-Bissau | 2018-19 | 77,155 | 0 | 66,675 | 0 | 0 | 0 | 40 | 0 | 0 | 10,440 | 9,859 |
| Guinea-Bissau | 2021-22 | 80,647 | 0 | 70,959 | 0 | 9,688 | 0 | 0 | 0 | 0 | 0 | 0 |
| Nigeria | 2010Q3 | 62,099 | 504 | 24,201 | 0 | 0 | 8,266 | 367 | 1 | 29 | 28,731 | 25,292 |
| Nigeria | 2011Q1 | 59,775 | 93 | 942 | 1,632 | 0 | 0 | 488 | 5 | 6 | 56,609 | 48,017 |
| Nigeria | 2012Q3 | 52,758 | 91 | 461 | 0 | 0 | 0 | 159 | 32 | 0 | 52,015 | 44,677 |
| Nigeria | 2013Q1 | 56,937 | 399 | 133 | 0 | 0 | 0 | 145 | 6 | 0 | 56,254 | 51,792 |
| Nigeria | 2015Q3 | 62,476 | 8 | 1,108 | 0 | 0 | 0 | 31 | 11 | 7 | 61,311 | 57,331 |
| Nigeria | 2016Q1 | 57,132 | 2 | 810 | 0 | 0 | 0 | 17 | 5 | 7 | 56,291 | 52,136 |
| Nigeria | 2018Q3 | 64,376 | 0 | 2,277 | 0 | 0 | 0 | 3 | 5 | 0 | 62,091 | 58,409 |
| Nigeria | 2019Q1 | 66,732 | 0 | 228 | 0 | 0 | 0 | 4 | 1 | 0 | 66,499 | 61,317 |
| Nigeria | 2023Q3 | 63,813 | 19 | 152 | 0 | 0 | 0 | 29 | 5 | 0 | 63,608 | 58,526 |
| Nigeria | 2024Q1 | 54,905 | 3 | 111 | 0 | 0 | 0 | 27 | 7 | 0 | 54,757 | 49,286 |
| Panama | 1997 | 133,666 | 11,087 | 55,159 | 0 | 0 | 0 | 1 | 3 | 0 | 67,416 | 66,200 |
| Panama | 2003 | 171,537 | 88 | 0 | 0 | 0 | 0 | 107 | 1 | 0 | 171,341 | 151,449 |
| Panama | 2008 | 196,295 | 6,662 | 20,705 | 0 | 0 | 0 | 318 | 17 | 45 | 168,548 | 153,606 |
| Senegal | 2018-19 | 155,222 | 0 | 562 | 0 | 0 | 93 | 18 | 0 | 0 | 154,549 | 137,076 |
| Senegal | 2021-22 | 170,321 | 0 | 257 | 0 | 0 | 28 | 37 | 0 | 0 | 169,999 | 162,779 |
| Serbia | 2007 | 168,946 | 3,772 | 6,304 | 0 | 0 | 0 | 0 | 0 | 0 | 158,870 | 125,287 |
| Tanzania | 2008-09 | 34,497 | 2 | 385 | 0 | 0 | 0 | 247 | 18 | 12 | 33,833 | 28,694 |
| Tanzania | 2010-11 | 42,118 | 3 | 370 | 0 | 0 | 0 | 245 | 3 | 4 | 41,493 | 34,904 |
| Tanzania | 2012-13 | 52,619 | 3 | 473 | 0 | 0 | 0 | 347 | 11 | 4 | 51,781 | 43,215 |
| Tanzania | 2014-15 | 49,556 | 5 | 528 | 0 | 0 | 0 | 210 | 5 | 21 | 48,787 | 41,038 |
| Tanzania | 2019-20 | 12,808 | 0 | 193 | 0 | 0 | 0 | 62 | 10 | 0 | 12,543 | 10,585 |
| Tanzania | 2020-21 | 60,010 | 566 | 7,597 | 0 | 0 | 0 | 250 | 27 | 64 | 51,506 | 47,597 |
| Togo | 2018 | 67,438 | 4 | 60,051 | 0 | 0 | 0 | 93 | 0 | 0 | 7,290 | 7,087 |
| Togo | 2021-22 | 65,739 | 0 | 58,880 | 0 | 0 | 0 | 0 | 0 | 0 | 6,859 | 6,831 |
| Uganda | 2005-06 | 29,666 | 1,157 | 11,831 | 0 | 0 | 4,050 | 1,061 | 0 | 0 | 11,567 | 10,823 |
| Uganda | 2009-10 | 26,772 | 573 | 10,408 | 0 | 0 | 3,738 | 1,157 | 0 | 0 | 10,896 | 10,256 |
| Uganda | 2010-11 | 25,296 | 880 | 10,354 | 0 | 0 | 2,647 | 1,120 | 0 | 0 | 10,295 | 9,628 |
| Uganda | 2011-12 | 26,717 | 901 | 10,935 | 0 | 0 | 2,709 | 1,065 | 3 | 0 | 11,104 | 10,520 |
| Uganda | 2013-14 | 34,813 | 613 | 14,790 | 0 | 0 | 4,200 | 963 | 0 | 0 | 14,247 | 13,597 |
| Uganda | 2015-16 | 34,560 | 531 | 14,433 | 0 | 0 | 3,934 | 1,167 | 0 | 0 | 14,495 | 13,908 |
| Uganda | 2018-19 | 36,656 | 708 | 15,958 | 0 | 0 | 5,017 | 1,202 | 3 | 0 | 13,768 | 13,081 |
| Uganda | 2019-20 | 33,301 | 693 | 14,841 | 0 | 0 | 4,876 | 982 | 0 | 0 | 11,909 | 11,256 |

## GhanaLSS budget shares: two defects, neither in the price data

GhanaLSS 1998-99 and 2005-06 record money only, so neither reaches the price map. Both would
distort spending weights.

- **1998-99: labels are off by one.** The library decodes section 9B with the questionnaire's codes
  (071 smoked fish, 072 crustaceans, 078 sugar). The data follow the Data User Guide (p. 159),
  which inserts sweetened tinned milk at 070, so 072 is smoked fish and 079 is sugar. Code
  072 has 25,959 purchases and 071 has 671, which fits smoked fish and not crustaceans.
  "Crustacean" (12.7% of purchases) is therefore smoked fish, and "dry pepper" is sugar. Every
  code from 070 to at least 081 is affected, and probably those up to 107. Codes 108 to 125, 15% of
  the section's food money, are in neither list and are dropped. No meat, tomato or onion
  purchase is served in that wave, so they are probably there.
- **2005-06: keying errors, not labels.** 24 entries above 20 million cedis hold 73% of the money in
  section 9B, food and non-food together; the median food entry is 3,000. Several repeat an ordinary amount inside a longer
  number. One entry makes up nearly all pork spending, and two make up nearly all tinned fish.

## Weak points in the delivered lines

These lines are kept. They are listed so that a user can drop or down-weight them.

**Producer weights that look wrong.** For each food, unit and wave with ten lines on both sides,
the median price through the producer's weight is compared with the median from stated units.
Cells more than four times apart:

| country | cells compared | lines | cells over 4x | lines over 4x |
|---|---|---|---|---|
| Burkina_Faso | 332 | 64,070 | 18 | 1,677 |
| Guatemala | 36 | 22,480 | 1 | 852 |
| Nigeria | 960 | 154,452 | 56 | 2,178 |
| Senegal | 765 | 179,281 | 52 | 10,619 |

The clearest cases are cassava heaps in Nigeria from 2015Q3 (about 10 to 33 kg a heap, a tenth of the
stated price or less in 2015Q3), powdered milk packets in Nigeria, large pasta packets and cabbage heaps in Senegal, and
large pasta packets in Burkina_Faso. Some gaps are probably real: instant coffee in small sachets costs more, and
sachet water costs less than bottled water. They are not refused because price alone cannot
separate the two.

**Money entered as quantity.** In GhanaLSS 2016-17, 3.6% of kept lines have a quantity equal to the
amount paid, among them 8% of vegetable oil and 17% of palm oil lines in litres. Fresh milk there
(median exactly 1.00 per litre, 63 lines) should not be used. The same equality holds for 15% of
EthiopiaRHS lines in 1995 and 1997, mostly salt, where a price of 1 birr per kg is plausible.

**Odd prices, cause not found.** Red palm oil in Guinea-Bissau 2018-19 (99 FCFA per kg, 32 lines,
against 700 to 1,200 in its neighbours) and honey by the gallon in Panama (a tenth or less of the price
by the ounce).

**Foods whose median jumps because the mix of packs changes.** Sweets in Senegal; bottled water
in Burkina_Faso. Bottled water in Togo falls from 350 to 27 FCFA per litre with no change of unit.

**Labels at the limit of rule 5.** The rule refuses a ratio above two, not equal to two. "Gramme" in
Burkina_Faso 2014 sits at exactly 2.0 and is kept: 9,044 lines, 23% of that wave's kept lines.
In Uganda "Basket (2 kg)", "Glass (125ml)" and "Jug (1 lt)" sit at the limit too.

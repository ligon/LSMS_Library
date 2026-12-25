# Planned crop sales (`planned_crop_sales`)

`planned_crop_sales()` serves what a farm household says it will sell later from the
crop it holds in stock, and the unit price it expects (GH #2209). Each row is one crop
record that answered the stock question.

```python
import lsms_library as ll

p = ll.Country('Niger').planned_crop_sales()
p = ll.Feature('planned_crop_sales')()
plans = p[p['Response'] == 'planned']
```

These are forecasts:

- **Never add `Quantity_planned` to a harvest, to sales or to a stock.** It is part of a
  stock the household still holds.
- **`Price_expected` is a guess.** It is not a price received (`crop_production`) and not
  a market price (`market_prices`).
- **The horizon is only "later".** The form asks whether the household plans "de vendre
  plus tard une partie de ce stock". It names no date or period.
- **The price is nominal FCFA per one `u`.** Nothing is deflated.

## What is served

| | Burkina Faso 2018-19 | Mali 2018-19 | Niger 2018-19 | Burkina Faso 2021-22 | Mali 2021-22 | Niger 2021-22 |
|---|---:|---:|---:|---:|---:|---:|
| `planned` | 520 | 211 | 71 | 888 | 355 | 293 |
| `no` | 6,199 | 3,135 | 2,756 | 4,249 | 2,915 | 4,114 |
| `no-stock` | 8,078 | 3,968 | 10,435 | 1,466 | 1,797 | 4,284 |
| `sale-purpose-no-forecast` | 262 | 72 | 78 | 0 | 1 | 0 |
| no row: stock question blank | 534 | 606 | 379 | 0 | 0 | 0 |
| planned, quantity and price both usable | 520 | 207 | 71 | 870 | 355 | 293 |

Burkina Faso 2021-22 is the panel sample only. Its cross-section is left out, as it is
from `crop_production`. It holds 1,685 more plans, 29 of them with a price of 9999.

Benin, Togo, Senegal, Côte d'Ivoire and Guinea-Bissau ask the same questions. They are not
served yet.

## A blank yes/no is not a "no"

Some stocks are kept for sale and yet have no answer to any of the plan questions, so
`Response` has four values:

| `Response` | meaning |
|---|---|
| `planned` | the household plans to sell: it said yes, or it gave a forecast without the yes/no |
| `no` | it does not plan to sell. The quantity is blank, never 0 |
| `no-stock` | it holds no stock of the crop, so it was not asked |
| `sale-purpose-no-forecast` | the stock is kept for sale, and the yes/no and the whole forecast are blank |

The last group has 412 records in 2018-19, against 802 plans. Do not count them as "no".
They are not spread over the sample. The form asks the main purpose of the stock, and two
of the purposes are a sale: at a higher price, or for other needs. The table counts the
stocks of each kind that have an answer to the plan questions:

| 2018-19 | kept for a higher price | kept to sell for other needs |
|---|---|---|
| Burkina Faso, vague 1 | 40 of 40 answered | 66 of 66 answered |
| Burkina Faso, vague 2 | 245 of 245 answered | **none of 262** |
| Mali, vague 1 | 38 of 38 answered | 36 of 36 answered |
| Mali, vague 2 | 35 of 35 answered | **none of 72** |
| Niger, vague 1 | 3 of 3 answered | **none of 13** |
| Niger, vague 2 | 24 of 24 answered | **none of 65** |

In 2021-22 every stock kept for sale has an answer, except one in Mali.

Our inference is that the interview program passed over the questions for these stocks. No
document we hold says so. The questionnaire does not explain it. After a sale purpose, the
forms of Mali and Niger 2018-19 and of all three countries in 2021-22 print a skip from the
yes/no question to the quantity, but only 7 records follow it (Mali 2021-22, a blank
yes/no with a full forecast). Burkina Faso's 2018-19 form prints no skip.

**What this means for you.** In those four vagues, `planned` is probably undercounted: where
stocks kept for other needs were asked, most households said they would sell (52 of 66 in
Burkina Faso's vague 1, 27 of 36 in Mali's). So do not compare the share of households, or
of stocks, that plan to sell between vagues of 2018-19, or between 2018-19 and 2021-22. The
vague is not a column of this table; `Stock_purpose` is, and leaving out
`sale-for-other-needs` in every wave removes this difference between them.

`Response` in `crop_disposition` and `farm_participation` is another list. `no` is also a
value of `farm_participation`, with another meaning.

## Columns

| column | what it holds |
|---|---|
| `Quantity_planned` | the quantity, in `u` |
| `u`, `u_native` | the forecast's own unit: harmonised, and as the file records it |
| `condition`, `condition_native` | the crop's state: harmonised, and as recorded |
| `Price_expected` | the expected price of one `u` |
| `Quantity_response`, `Price_response` | on a plan: `reported`, `blank`, or `coded` (an unknown-amount code, served blank) |
| `Stock_purpose` | the main purpose of the stock |
| `Reason_not_selling` | why there is no plan to sell |
| `source_variable` | the questionnaire variable of the forecast |

An expected price of 9999 in Burkina Faso 2021-22 (16 records) is `coded`. The form prints
no code for this question. The reading rests on the manual, which uses 9999 for "does not
know" elsewhere, and on 13 of the 16 records having no quantity.

## Joining to the harvest

| round | one record per | join to `crop_production` on |
|---|---|---|
| 2018-19 | plot and crop | `t, i, plot_id` and the crop |
| 2021-22 | household and crop, on `plot_id = 'Farm-level'` | `t, i` and the crop |

`Country(...)` frames name the crop level `crop`; `Feature(...)` names it `j`, in both tables.

In 2021-22 one forecast can cover several harvest lines: 145 of 888 plans in Burkina Faso,
26 of 355 in Mali, 88 of 293 in Niger. A join on household and crop repeats such a forecast on each
line, so do not sum it after the join.

The planned unit can differ from the unit of an actual sale of the same crop. Among
records with both, it does in 23 of 190, 13 of 76 and 6 of 40 in 2018-19 (Burkina Faso, Mali,
Niger), and in 48 of 185, 16 of 100 and 15 of 137 in 2021-22.

## Some prices are not unit prices

The question asks for a unit price, but some answers look like the value of the whole
planned quantity. They are served as recorded and never divided. A simple check compares
the price with the price divided by the quantity:

```python
kg = plans[plans['u'] == 'Kg']
per_unit = kg['Price_expected'] / kg['Quantity_planned']
looks_total = (kg['Price_expected'] > 2000) & per_unit.between(50, 2000)
```

| prices per `Kg` | rows | above 2,000 FCFA | of these, 50 to 2,000 after dividing |
|---|---:|---:|---:|
| Burkina Faso 2018-19 | 85 | 58 | 48 |
| Burkina Faso 2021-22 | 116 | 25 | 16 |
| Mali 2018-19 | 40 | 1 | 1 |
| Mali 2021-22 | 150 | 12 | 9 |
| Niger 2018-19 | 0 | 0 | 0 |
| Niger 2021-22 | 16 | 8 | 7 |

The table counts the 407 plans per `Kg` that give a price. The code's `kg` has 412 rows,
because five plans per `Kg` have no usable price. (These 412 have nothing to do with the
412 records of 2018-19 without a forecast, above.)

For other units, compare a price with the median price of the same crop and unit. In crops
and units with ten or more prices, this many prices are above five times the median, and
this many of those come within a factor of two of it once divided by the quantity: Burkina
Faso 27 and 19, then 31 and 16; Mali 11 and 10, then 3 and 1; Niger 6 and 5, then 27 and 26
(2018-19, then 2021-22).

The opposite also occurs. Some prices given for a sack, a cart or a granary are 500 FCFA or
less, which looks like the price of a kilogram: 4 and 18 in Burkina Faso, 26 and 13 in Mali,
none in Niger. These checks are screens, not proof.

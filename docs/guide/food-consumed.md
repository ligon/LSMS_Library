# Food eaten at home in the last week (`food_consumed`)

`food_consumed()` serves how much of each listed food a household ate, all sources
together, as the respondent stated it. It is a table of its own.

```python
import lsms_library as ll

food = ll.Country('Nigeria').food_consumed()

# The foods the household ate.
eaten = food[food['Consumed'].fillna(False)]
```

The table keeps the No answers, so most of its rows are No: 1,587,860 rows, of which
256,813 are Yes. A repeat call takes about 7 seconds and the result uses about 300 MB of
memory (`food_acquired()` for Nigeria takes about 5 seconds). Pass
`waves=['2024Q1']` for one visit.

**Do not add this table to `food_acquired`.** The amount already covers purchases, own
production and gifts, so adding the two counts the same food twice. It has no `s`
(source) level, and `food_expenditures`, `food_quantities` and `food_prices` do not read
it.

## Which countries and waves

| country | visit | question | file |
|---|---|---|---|
| Nigeria | 2016Q1 | Section 10B, Q2 | `sect10b_harvestw3` |
| Nigeria | 2019Q1 | Section 10B, Q2 | `sect10b_harvestw4` |
| Nigeria | 2024Q1 | Section 5B, Q2 | `sect5b_harvestw5` |

These are the post-harvest visits. Other Nigerian visits ask the same question and are
not served yet, so they have no rows. That does not mean they were not asked.

The question is about food eaten **within the household**. The 2016 form asks "How much
in total did your household consume of this [ITEM] in the past 7 days?" The 2019 and
2024 forms use nearly the same words. Meals eaten away from home are a separate section
of the questionnaire.

## The table

The index is `(t, v, i, j)`: one row per household and listed food, eaten or not. No
household has the same food twice.

| column | what it holds |
|---|---|
| `Consumed` | the yes/no answer |
| `Quantity` | the stated total, in unit `u` |
| `QuantityStatus` | what the file holds for the amount (next table) |
| `u` | the unit of the total, spelled as in `food_acquired` |
| `UnitStatus` | `decoded`; or why `u` is not a usable unit |
| `UnitCode`, `UnitOther` | the unit code, and the words given for an "other" unit |
| `Size` | the size answered for the unit; 2016Q1 has it in the unit itself |
| `KgFactor` | the survey producer's kilograms per unit |
| `KgFactorSource` | where that factor was released |
| `Quantity_kg` | `Quantity` times `KgFactor` |
| `RecallWindow` | `7 days` |
| `Question` | the released `file.variable` of the amount |
| `Code` | the survey's item code |

`labels='Aggregate'` renames the foods and adds nothing up, as it does for
`food_acquired`. A household can then have several rows under one name.

`attrs['recall']` describes `food_acquired`, whose purchases have a 30-day window from
2018 on. For this table read `RecallWindow`.

| `QuantityStatus` | it means |
|---|---|
| `positive` | an amount above zero |
| `zero` | the household said Yes and 0 was recorded |
| `blank` | there is no amount, and the household did not say No |
| `invalid` | something unusable was recorded; `Quantity` is NA |
| `not-asked` | the household said No |

In the three visits every Yes has a positive amount and no No has one, so only
`positive` and `not-asked` occur.

## Kilograms

Every factor here comes from the survey's producer. The library estimates none, and
none is the factor of a purchase.

| `KgFactorSource` | visits | what it is |
|---|---|---|
| `food-file` | 2019Q1, 2024Q1 | a factor released on the same line as the amount |
| `conversion-table` | 2016Q1 | the release's table `food_conv_w3`, by food, unit and the household's zone |

- The factor is kilograms, or litres for a liquid measure, so `Quantity_kg` is a mix of
  the two. The files do not say which applies to a container.
- 1,164 Yes lines in 2016Q1, 423 in 2019Q1 and 210 in 2024Q1 have no factor. Their
  `Quantity_kg` is NA. Do not read a household's sum as complete if it has one.
- In 2016Q1, 2,448 factors rest on an assumption written in the table's `note`, for
  example "Used milk cup ratio, garri".
- One line in 2024Q1 gives a gram or centilitre a factor of 1. Its `UnitStatus` is
  `metric-conflict`, `u` is `Unknown` and `Quantity_kg` is NA, as in `food_acquired`.
- Amounts are as recorded. A few weekly totals are implausibly large.

## Against the source parts

The survey also asks how much of the total came from purchases, own production, and
gifts and other sources.

| visit | Yes lines | parts in the total's unit | parts add up to it |
|---|---|---|---|
| 2016Q1 | 80,711 | 80,709 | 80,702 |
| 2019Q1 | 95,400 | 95,400 | 95,400 |
| 2024Q1 | 80,702 | 80,702 | 80,702 |

In the seven other lines of 2016Q1 the parts are below the total. The total is served as
stated.

The purchased part is not the purchase in `food_acquired`. In 2019Q1 and 2024Q1 that row
is the latest purchase in the past 30 days, with its own unit and factor.

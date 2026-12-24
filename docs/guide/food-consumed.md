# Food eaten at home in the last week (`food_consumed`)

`food_consumed()` serves how much of each food a household ate in seven days and where
it came from. It has the layout of `food_acquired`.

```python
import lsms_library as ll
import pandas as pd

nga = ll.Country('Nigeria')
food = nga.food_consumed()

# The total eaten of each food is the sum over its sources.
total = food.groupby(['t', 'v', 'i', 'j', 'u'])[['Quantity', 'Quantity_kg']].sum(min_count=1)
```

## How it differs from `food_acquired`

| `s` | `food_consumed` | `food_acquired`, Nigeria |
|---|---|---|
| `purchased` | what was **eaten** from purchases in 7 days | what was **bought**: the quantity purchased in 7 days (2015Q3, 2016Q1), or the last purchase in 30 days (from 2018Q3) |
| `produced` | what was eaten from own production | the same rows |
| `inkind` | what was eaten from gifts and other sources | the same rows |

- **To add up what a household ate, use `food_consumed`.** For what it bought and paid,
  use `food_acquired`. This table has no `Expenditure`.
- **Never add the two tables together.** Their own-production and gift rows are the same
  answers. `food_expenditures`, `food_quantities` and `food_prices` read
  `food_acquired` only.
- Food eaten from purchases often has no purchase in `food_acquired`: 7,000 to 13,000 rows
  at each visit. Bought and eaten amounts differ too, because a purchase can last longer
  than a week.
- For 2018Q3 and 2019Q1, `food_own_gift_7d` holds the same own-production and gift
  amounts, with more detail on how each was recorded.

## Which countries and waves

| country | visit | questions | file | rows |
|---|---|---|---|---|
| Nigeria | 2015Q3 | Section 7B, Q5 to Q7 | `sect7b_plantingw3` | 85,460 |
| Nigeria | 2016Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw3` | 81,219 |
| Nigeria | 2018Q3 | Section 7B, Q5 to Q7 | `sect7b_plantingw4` | 95,268 |
| Nigeria | 2019Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw4` | 95,828 |
| Nigeria | 2023Q3 | Section 6B, Q3 to Q5 | `sect6b_plantingw5` | 86,418 |
| Nigeria | 2024Q1 | Section 5B, Q3 to Q5 | `sect5b_harvestw5` | 81,140 |

The four visits from 2010Q3 to 2013Q1 have a food section too, but are not served and have
no rows. There, a missing row does not mean No.

The questions are about food eaten **within the household**. Meals eaten away from home
are a separate section of the questionnaire.

## The table

The index is `(t, v, i, j, u, s)`: one row per household, food and source with a
positive amount. Food names and units are spelled as in `food_acquired`.

| column | what it holds |
|---|---|
| `Quantity` | the amount eaten from source `s`, in unit `u`, as recorded |
| `KgFactor` | the survey producer's kilograms per unit |
| `KgFactorSource` | where that factor was released |
| `Quantity_kg` | `Quantity` times `KgFactor` |
| `RecallWindow` | `7 days` |

There is no `attrs['recall']`: that record is about the purchases in `food_acquired`. Read
`RecallWindow`.

`labels='Aggregate'` renames the foods and adds nothing up, as it does for
`food_acquired`. A household can then have several rows under one name.

## A missing row means No, except some foods in 2015Q3 and 2016Q1

Every household in these files answered Yes or No for every listed food, and a No has no
row. This builds the Yes/No table for one visit:

```python
# These households said No to every food, so they have no row at all.
NO_FOOD = {
    '2015Q3': ['140133', '180014', '240141', '240156', '290029', '310056', '350039'],
    '2016Q1': ['20105', '120028', '280005', '290013', '290029', '290160', '300107',
               '350071', '350074', '350080'],
}

def ate(t):
    """One row per household, one column per listed food; True where it was eaten."""
    table = nga.food_consumed(waves=[t]).groupby(['i', 'j']).size().unstack(fill_value=0) > 0
    table = table.reindex(table.index.union(NO_FOOD.get(t, [])), fill_value=False)
    if t in ('2015Q3', '2016Q1'):
        # Foods that were eaten and have no source.
        no_source = nga.derivation_inputs('Nigeria::food_consumed::w3-no-source-stated')
        for visit, i, j in no_source.index:
            if visit == t:
                table.loc[i, j] = True
    if t == '2015Q3':
        # The file lacks this one line, so the answer is not known.
        table = table.astype('boolean')
        table.loc['190071', 'Other alcoholic beverages'] = pd.NA
    return table
```

Every listed food was eaten by some household, so no column is missing. Build one visit
at a time, because the lists differ (108 to 116 foods). A household that is in `sample()`
but not in the Yes/No table did not answer the food section. That includes some
completed interviews: 20 in 2015Q3, two in 2018Q3, three in 2019Q1 and one in 2023Q3.

### Foods that were eaten and have no source

These foods have a Yes, but 0 or nothing is recorded for every source. They have no row.
`derivation_inputs`, as above, returns the released lines with the stated total.

**2016Q1: three foods.**

| household | food | stated total |
|---|---|---|
| 90109 | Okra--dried | 2 small heaps |
| 130008 | White beans | 3 milk cups |
| 360054 | Biscuits | 3 medium packets/sachets |

**2015Q3: 129 foods in 18 households.** In ten of them the sources are missing for a large
part of what was eaten, so their totals here are much too low:

| household | foods without a source | foods eaten |
|---|---|---|
| 40165 | 27 | 38 |
| 90008 | 20 | 28 |
| 60058 | 13 | 27 |
| 60017 | 11 | 17 |
| 60046 | 10 | 15 |
| 60024 | 8 | 14 |
| 60057 | 8 | 18 |
| 90058 | 7 | 18 |
| 60070 | 5 | 23 |
| 90119 | 5 | 13 |

The other 15 are in households 240158 (4), 80003 (3), 320007 (3), 30020, 90098, 180118,
190191 and 240120 (1 each). On 122 of the 129 lines the household bought exactly the
amount it ate, so most were probably eaten from purchases. Five have no stated total
either: household 60070 (guinea corn, millet, beef and sugar) and household 320007 (dry
pepper).

## The sources against the stated total

The survey also asks for the total eaten of each food. The sources add up to it, in the
same unit, for every food from 2018Q3 on.

In 2016Q1 nine of 80,711 foods differ. Three are the foods above and two have no unit
(below). In the other four the sources fall short, and are served as recorded:

| household | food | from purchases | stated total |
|---|---|---|---|
| 10042 | Groundnut oil | 75 cl | 75.5 cl |
| 320007 | Butter/Margarine | 2 small packets/sachets | 4 |
| 320007 | Onions | 1 medium heap | 2 |
| 320007 | Melon (unshelled) | 1 cigarette cup | 2 |

In 2015Q3, besides the 129 foods above, 59 of 85,167 differ. They are served as recorded,
and `Nigeria/_/CONTENTS.org` lists them:

- in 25 foods the sources fall short of the total, and in four they exceed it;
- in 23 the source is in another unit than the total. In six of these the amount and the
  unit code look swapped;
- in seven the source has no unit.

An amount without a unit of its own has `u` `Unknown`, as in `food_acquired`: those seven
in 2015Q3 and two in 2016Q1, Cocoyam in household 160028 (a gift) and Condiments in
household 330008 (from purchases). In 2023Q3 and 2024Q1 `Unknown` is mostly a unit written
in by hand that is not on the survey's card.

## Kilograms

Every factor here comes from the survey's producer. The library estimates none, and none
is the factor of a purchase.

| `KgFactorSource` | visits | what it is |
|---|---|---|
| `food-file` | 2018Q3 to 2024Q1 | a factor released on the same line as the amount |
| `conversion-table` | 2015Q3, 2016Q1 | the release's table `food_conv_w3`, by food, unit and the household's zone |

- The factor is kilograms, or litres for a liquid measure, so `Quantity_kg` is a mix of
  the two. The files do not say which applies to a container.
- `Quantity_kg` is NA on 1,589 rows in 2015Q3, 1,175 in 2016Q1, 1,796 in 2018Q3, 424 in
  2019Q1, 277 in 2023Q3 and 212 in 2024Q1, almost always because no factor was released. A household's sum is not complete if it has one.
- Some 2015Q3 and 2016Q1 factors rest on an assumption written in the table's `note`, for example
  "Used milk cup ratio, garri".
- Two rows in 2023Q3 and one in 2024Q1 have a metric unit whose factor contradicts it.
  Their `u` is `Unknown` and `Quantity_kg` is NA, as in `food_acquired`.
- Amounts are as recorded. A few weekly totals are implausibly large.

## Other countries

Several surveys ask for the total eaten and its sources over the same week, so for them
`food_acquired` already holds the amount eaten. Comparing the raw files where the units
match, the sources add up to the stated total for this share of foods:

| country | wave | share |
|---|---|---|
| Ethiopia | 2015-16 | 100% |
| Ethiopia | 2018-19 | 99.9% |
| Malawi | 2019-20 | 99.6% |
| Tanzania | 2019-20 | 99.0% |

For these waves use `food_acquired` for the amount eaten. `food_consumed` serves Nigeria
only today.

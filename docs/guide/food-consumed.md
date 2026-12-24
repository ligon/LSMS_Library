# Food eaten at home in the last week (`food_consumed`)

`food_consumed()` serves how much of each food a household ate in seven days and where
it came from. It has the layout of `food_acquired`.

```python
import lsms_library as ll

nga = ll.Country('Nigeria')
food = nga.food_consumed()

# The total eaten of each food is the sum over its sources.
total = food.groupby(['t', 'v', 'i', 'j', 'u'])[['Quantity', 'Quantity_kg']].sum(min_count=1)
```

## How it differs from `food_acquired`

| `s` | `food_consumed` | `food_acquired`, Nigeria |
|---|---|---|
| `purchased` | what was **eaten** from purchases in 7 days | what was **bought**: the quantity purchased (2016Q1), or the last purchase in 30 days (2019Q1, 2024Q1) |
| `produced` | what was eaten from own production | the same rows |
| `inkind` | what was eaten from gifts and other sources | the same rows |

- **To add up what a household ate, use `food_consumed`.** For what it bought and paid,
  use `food_acquired`. This table has no `Expenditure`.
- **Never add the two tables together.** Their own-production and gift rows are the same
  answers. `food_expenditures`, `food_quantities` and `food_prices` read
  `food_acquired` only.
- Food eaten from purchases often has no purchase in `food_acquired`: 10,827 rows in
  2016Q1, 9,890 in 2019Q1 and 9,205 in 2024Q1. Bought and eaten amounts differ too,
  because a purchase can last longer than a week.
- For 2019Q1, `food_own_gift_7d` holds the same own-production and gift amounts, with
  more detail on how each was recorded. It also covers 2018Q3.

## Which countries and waves

| country | visit | questions | file | rows |
|---|---|---|---|---|
| Nigeria | 2016Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw3` | 81,219 |
| Nigeria | 2019Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw4` | 95,828 |
| Nigeria | 2024Q1 | Section 5B, Q3 to Q5 | `sect5b_harvestw5` | 81,140 |

These are the post-harvest visits. Other Nigerian visits ask the same questions and are
not served yet, so they have no rows. There, a missing row does not mean No.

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

## A missing row means No, except three foods in 2016Q1

Every household in these files answered Yes or No for every listed food, and a No has no
row. This builds the Yes/No table for one visit:

```python
def ate(t):
    """One row per household, one column per listed food; True where it was eaten."""
    table = nga.food_consumed(waves=[t]).groupby(['i', 'j']).size().unstack(fill_value=0) > 0
    if t == '2016Q1':
        # Ten households completed the interview and said No to every food.
        visits = nga.interview_date(waves=[t])
        done = visits.index[visits['InterviewResult'] == 'Completed'].get_level_values('i')
        table = table.reindex(table.index.union(done.unique()), fill_value=False)
        # Three foods were eaten and have no source.
        no_source = nga.derivation_inputs('Nigeria::food_consumed::w3-no-source-stated')
        for _, i, j in no_source.index:
            table.loc[i, j] = True
    return table
```

Every listed food was eaten by some household, so no column is missing. Build one visit
at a time, because the lists differ (116, 110 and 108 foods). A household that is in
`sample()` but not in the Yes/No table did not answer the food section. In 2019Q1 that includes
three completed interviews.

The three foods below were eaten, with a stated total, but 0 is recorded for every
source. They have no row. `derivation_inputs`, as above, returns them with the total.

| household | food | stated total |
|---|---|---|
| 90109 | Okra--dried | 2 small heaps |
| 130008 | White beans | 3 milk cups |
| 360054 | Biscuits | 3 medium packets/sachets |

## The sources against the stated total

The survey also asks for the total eaten of each food. The sources add up to it for every
food in 2019Q1 (95,400) and 2024Q1 (80,702), and for all but seven of 80,711 in 2016Q1.
Three of the seven are the foods above. In the other four the sources fall short, and are
served as recorded:

| household | food | from purchases | stated total |
|---|---|---|---|
| 10042 | Groundnut oil | 75 cl | 75.5 cl |
| 320007 | Butter/Margarine | 2 small packets/sachets | 4 |
| 320007 | Onions | 1 medium heap | 2 |
| 320007 | Melon (unshelled) | 1 cigarette cup | 2 |

Two more amounts in 2016Q1 have no unit of their own, so `u` is `Unknown`, as in
`food_acquired`: Cocoyam in household 160028 (a gift) and Condiments in household 330008
(from purchases).

## Kilograms

Every factor here comes from the survey's producer. The library estimates none, and none
is the factor of a purchase.

| `KgFactorSource` | visits | what it is |
|---|---|---|
| `food-file` | 2019Q1, 2024Q1 | a factor released on the same line as the amount |
| `conversion-table` | 2016Q1 | the release's table `food_conv_w3`, by food, unit and the household's zone |

- The factor is kilograms, or litres for a liquid measure, so `Quantity_kg` is a mix of
  the two. The files do not say which applies to a container.
- `Quantity_kg` is NA on 1,175 rows in 2016Q1, 424 in 2019Q1 and 212 in 2024Q1, almost
  always because no factor was released. A household's sum is not complete if it has one.
- Some 2016Q1 factors rest on an assumption written in the table's `note`, for example
  "Used milk cup ratio, garri".
- One row in 2024Q1 has a metric unit whose factor contradicts it. Its `u` is `Unknown`
  and `Quantity_kg` is NA, as in `food_acquired`.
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

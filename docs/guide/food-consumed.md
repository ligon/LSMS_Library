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
| `purchased` | what was **eaten** from purchases in 7 days | what was **bought**: the quantity purchased in 7 days (2012Q3 to 2016Q1), or the last purchase in 30 days (from 2018Q3) |
| `produced` | what was eaten from own production | the same rows |
| `inkind` | what was eaten from gifts and other sources | the same rows |

- **To add up what a household ate, use `food_consumed`.** For what it bought and paid,
  use `food_acquired`. This table has no `Expenditure`.
- **Never add the two tables together.** Their own-production and gift rows are the same
  answers. `food_expenditures`, `food_quantities` and `food_prices` read
  `food_acquired` only.
- Food eaten from purchases often has no purchase in `food_acquired`: 4,300 to 13,000 rows
  at each visit. Bought and eaten amounts differ too, because a purchase can last longer
  than a week.
- For 2018Q3 and 2019Q1, `food_own_gift_7d` holds the same own-production and gift
  amounts, with more detail on how each was recorded.

## Which countries and waves

| country | visit | questions | file | rows |
|---|---|---|---|---|
| Nigeria | 2012Q3 | Section 7B, Q5 to Q7 | `sect7b_plantingw2` | 69,319 |
| Nigeria | 2013Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw2` | 77,282 |
| Nigeria | 2015Q3 | Section 7B, Q5 to Q7 | `sect7b_plantingw3` | 85,460 |
| Nigeria | 2016Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw3` | 81,219 |
| Nigeria | 2018Q3 | Section 7B, Q5 to Q7 | `sect7b_plantingw4` | 95,268 |
| Nigeria | 2019Q1 | Section 10B, Q5 to Q7 | `sect10b_harvestw4` | 95,828 |
| Nigeria | 2023Q3 | Section 6B, Q3 to Q5 | `sect6b_plantingw5` | 86,418 |
| Nigeria | 2024Q1 | Section 5B, Q3 to Q5 | `sect5b_harvestw5` | 81,140 |

2010Q3 and 2011Q1 have a food section too, but are not served and have no rows.
There, a missing row does not mean No.

**In 2012Q3, 96 of the 4,697 households have no answer for any food.** Leave them out of any
average: see [Averages in 2012Q3](#averages-in-2012q3).

The questions are about food eaten **within the household**. Meals eaten away from home
are a separate section of the questionnaire.

## The table

The index is `(t, v, i, j, u, s)`: one row per household, food and source with a
positive amount. Food names and units are spelled as in `food_acquired`.

| column | what it holds |
|---|---|
| `Quantity` | the amount eaten from source `s`, in unit `u`, as recorded |
| `KgFactor` | kilograms per unit |
| `KgFactorSource` | where that factor is from |
| `Quantity_kg` | `Quantity` times `KgFactor` |
| `RecallWindow` | `7 days` |

There is no `attrs['recall']`: that record is about `food_acquired`, its purchases as well as
its own production and gifts. Its purchases have another window from 2018Q3 on. Read
`RecallWindow`.

`labels='Aggregate'` renames the foods and adds nothing up, as it does for
`food_acquired`. A household can then have several rows under one name.

## A missing row means No, with exceptions up to 2016Q1

From 2018Q3 on, every household in these files answered Yes or No for every listed food,
and a No has no row. The four earlier visits have two exceptions, and a call returns each:

- foods that were **eaten and have no source** (245 in 2012Q3, 22 in 2013Q1, 129 in 2015Q3,
  three in 2016Q1);
- foods with **no answer recorded** (9,466 in 2012Q3, 71 in 2013Q1, one in 2015Q3).

This builds the Yes/No table for one visit:

```python
# These households said No to every food, so they have no row at all.
NO_FOOD = {
    '2012Q3': ['20029', '50122', '70082', '70086', '80067', '170019', '180014', '270049',
               '270075', '290022', '320009', '350071', '350080'],
    '2013Q1': ['20029', '20105', '50010', '50075', '50092', '50119', '170019', '170050',
               '180014', '280005', '290017', '350071', '350080'],
    '2015Q3': ['140133', '180014', '240141', '240156', '290029', '310056', '350039'],
    '2016Q1': ['20105', '120028', '280005', '290013', '290029', '290160', '300107',
               '350071', '350074', '350080'],
}
NO_SOURCE = {'2012Q3': 'w2-no-source-stated', '2013Q1': 'w2-no-source-stated',
             '2015Q3': 'w3-no-source-stated', '2016Q1': 'w3-no-source-stated'}

def ate(t):
    """One row per household, one column per listed food; True where it was eaten."""
    table = nga.food_consumed(waves=[t]).groupby(['i', 'j']).size().unstack(fill_value=0) > 0
    if table.empty:
        raise ValueError(f'food_consumed does not serve {t}')
    table = table.reindex(table.index.union(NO_FOOD.get(t, [])), fill_value=False)
    if t in NO_SOURCE:
        no_source = nga.derivation_inputs('Nigeria::food_consumed::' + NO_SOURCE[t])
        no_answer = nga.derivation_inputs('Nigeria::food_consumed::answer-not-recorded')
        # In 2012Q3 five households have no row because nothing they ate has a source.
        eaters = no_source.loc[[t]].index.get_level_values('i').unique()
        table = table.reindex(table.index.union(eaters), fill_value=False).astype('boolean')
        for foods, value in [(no_source, True), (no_answer, pd.NA)]:
            for visit, i, j in foods.index:
                if visit == t:
                    table.loc[i, j] = value
    return table
```

Every listed food was eaten by some household, so no column is missing. Build one visit
at a time, because the lists differ (96 to 116 foods). A household that is in `sample()`
but not in the Yes/No table did not answer the food section. That includes some completed
interviews: 46 in 2012Q3, nine in 2013Q1, 20 in 2015Q3, two in 2018Q3, three in
2019Q1 and one in 2023Q3.

### Averages in 2012Q3

In 2012Q3, 96 households are in the file with no answer for any food. 88 of them are
completed interviews. In the Yes/No table their row is all NA, so one call drops them:

```python
answers = ate('2012Q3').dropna(how='all')      # 4,601 of the 4,697 households

foods_eaten = answers.sum(axis=1).mean()       # 15.1 foods per household

kg = nga.food_consumed(waves=['2012Q3'])['Quantity_kg'].groupby('i').sum()
kg_eaten = kg.reindex(answers.index, fill_value=0).mean()       # 42.9 kg per household
```

`fill_value=0` keeps the households that said No to every food: they ate nothing at home,
and count as zero. The 96 are not zeros. Counting them as zero makes both averages 2.0% too
low: 14.8 foods and 42.0 kg. It also adds 96 households that seem to have eaten nothing at
home. Filling a table to every household in `sample()` makes the same mistake, and adds the
households that are not in the food file.

The example counts five households as 0 kg although they ate 9 to 16 foods, because none of
those foods has a source: 170002, 350056, 350070, 350078 and 350099. Their kilograms are
not known.

A few large amounts carry much of the 42.9 kg. In 2012Q3, 155 rows of 128 households (0.2%
of the rows) have the unit `Kg` and an amount of 50 or more, and many look like grams entered
as kilograms. But 82 of them are roots and tubers, mostly yam and cassava, where 50 kg can be
real. The 155 hold 15.8% of the visit's kilograms; without them the average is about 36.1 kg.
These rows account for 3.0% of kilograms in 2013Q1, 0.6% in 2015Q3 and 0.1% in 2016Q1.
There are two such rows in 2018Q3 (under 0.1%) and two in 2019Q1 (0.1%).
There are none in 2023Q3 or 2024Q1.

Another 60 rows of 2012Q3, in 49 households, record 50 litres or more. Of these 33 are oils or
fats, nearly all 75 or 150, which look like centilitres. They hold 4.3% of the visit's
kilograms (2.0% in 2013Q1); without both groups the average is 34.2 kg. All are served as
recorded, so check large amounts before you use a mean, or use the median. A filter on
`Quantity_kg >= 50` also includes containers. The 285 rows it selects in 227 households
account for 24.7% of the kilograms in 2012Q3.

### Foods with no answer recorded

In 2012Q3, 9,460 lines have a blank answer and six are not in the file. The 96 households
account for 9,216. Another 31 households lack 1 to 80 foods; 11 of them stop partway
down the list and leave the rest blank. One line has a blank answer and an amount: household
310028, Guinea corn/sorghum, 5 mudu from purchases. That row is served, and the Yes/No table
above still shows NA for it.

In 2013Q1, 70 lines of 28 households are not in the released file. Household 140122 lacks
16 foods, 240125 nine, 120079 seven, 310002 six, and 140100 and 240075 four each; the other
22 households lack one or two. One line is in the file with a blank answer (household
280064, Other alcoholic beverages). In 2015Q3 one line is not in the file (household 190071,
Other alcoholic beverages). In the result of `derivation_inputs`, `InFile` tells the two
cases apart. `Nigeria/_/CONTENTS.org` lists all 71 lines of 2013Q1.

### Foods that were eaten and have no source

These foods have a Yes, but 0 or nothing is recorded for every source. They have no row.
`derivation_inputs`, as above, returns the released lines with the stated total.

**2012Q3: 245 foods in 130 households.** 32 have no stated total either. Nine households
have more than five:

| household | foods without a source | foods eaten |
|---|---|---|
| 350070 | 16 | 16 |
| 350078 | 13 | 13 |
| 350056 | 11 | 11 |
| 350099 | 9 | 9 |
| 170002 | 9 | 9 |
| 150077 | 9 | 18 |
| 350119 | 6 | 7 |
| 150079 | 6 | 14 |
| 80035 | 6 | 16 |

On nine of the 245 lines the only amount is 999, which the library reads as a missing value,
as it does for the purchases in `food_acquired`. `derivation_inputs` shows the 999.
`Nigeria/_/CONTENTS.org` lists all 245.

**2013Q1: 22 foods in 22 households.** Three have no stated total either.
`Nigeria/_/CONTENTS.org` lists them.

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

In 2015Q3, besides the 129 foods above, 59 of 85,167 differ. They are served as recorded:

- in 25 foods the sources fall short of the total, and in four they exceed it;
- in 23 the source is in another unit than the total. In six of these the amount and the
  unit code look swapped;
- in seven the source has no unit.

In 2012Q3, besides the 245 foods above, 850 of 69,313 differ. They are served as recorded:

- in 216 foods the sources fall short of the total, and in 72 they exceed it;
- in 383 the source is in another unit than the total;
- in 106 only the source lacks a unit, in 18 only the total does, and in 39 neither has one;
- 16 have no stated total.

In 2013Q1, besides the 22 foods above, 767 of 77,153 differ. They are served as recorded:

- in 53 foods the sources fall short of the total, and in 14 they exceed it;
- in 142 the source is in another unit than the total;
- in 440 neither has a unit, and most of these are eggs, which were counted;
- in 98 only the source lacks a unit, and in 15 only the total does;
- five have no stated total.

`Nigeria/_/CONTENTS.org` lists these foods for 2015Q3, and for 2012Q3 and 2013Q1 those that fall short
or exceed the total.

An amount without a unit of its own has `u` `Unknown`, as in `food_acquired`: 146 in
2012Q3, 539 in 2013Q1 (474 of them eggs), those seven in 2015Q3 and two in 2016Q1, Cocoyam in household
160028 (a gift) and Condiments in household 330008 (from purchases). In 2023Q3 and 2024Q1
`Unknown` is mostly a unit written in by hand that is not on the survey's card.

In 2012Q3, 25 foods have two sources in different units, so the total above gives two rows
for each. In 21 of them one source has no unit. In the other four the units are kg and g
(three foods) or kg and tiya (one).

In 2013Q1, ten foods have two sources in different units, so the total above gives two
rows for each. In nine of them one source has no unit; the tenth is Bread in household
230041, in kg and in g.

## Kilograms

No factor here is estimated from prices, and none is the factor of a purchase. All but the
metric units of 2012Q3 and 2013Q1 come from the survey's producer.

| `KgFactorSource` | visits | what it is |
|---|---|---|
| `food-file` | 2018Q3 to 2024Q1 | a factor released on the same line as the amount |
| `conversion-table` | 2012Q3 | the release's table `food_conv_w2pp`, by food and unit |
| `conversion-table` | 2013Q1 | the release's table `food_conv_w2ph`, by food and unit |
| `conversion-table` | 2015Q3, 2016Q1 | the release's table `food_conv_w3`, by food, unit and the household's zone |
| `conversion-table-rescaled` | 2012Q3, 2013Q1 | 950 and 678 rows. The table's number, read as grams where it says centilitres, or the reverse, as in `food_acquired` |
| `metric-unit` | 2012Q3, 2013Q1 | kg, g, l and cl, which those tables leave out. A litre counts as 1 kg |

- The factor is kilograms, or litres for a liquid measure, so `Quantity_kg` is a mix of
  the two. The files do not say which applies to a container.
- `Quantity_kg` is NA on 635 rows in 2012Q3, 732 in 2013Q1, 1,589 in 2015Q3, 1,175 in 2016Q1, 1,796 in
  2018Q3, 424 in 2019Q1, 277 in 2023Q3 and 212 in 2024Q1, almost always because no factor
  was released or no unit recorded. A household's sum is not complete if it has one.
- Some 2015Q3 and 2016Q1 factors rest on an assumption written in the table's `note`, for
  example "Used milk cup ratio, garri".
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

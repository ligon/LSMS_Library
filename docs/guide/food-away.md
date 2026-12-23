# Meals and drinks away from home (`food_away`)

`food_away()` serves what households reported eating and drinking away from
home, by household, wave and item group (GH #2323). It is a table of its own.
Nothing in it enters `food_acquired`, `food_expenditures` or any other table, so
calling it is how you ask for it.

```python
import lsms_library as ll

away = ll.Country('Ethiopia').food_away()
total = away['Value'].groupby(['t', 'i']).sum(min_count=1)   # Birr, 7 days
```

## Which countries and waves

| country | waves | source |
|---|---|---|
| Ethiopia | 2013-14, 2015-16 | Section 5B, `sect5d_hh_w2`, `sect5d_hh_w3` |
| Ethiopia | 2018-19, 2021-22 | Section 6B, `sect6b4_hh_w4`, `sect6b4_hh_w5` |

**Ethiopia 2011-12 has no rows because it was not asked.** That questionnaire
records which food groups the household ate and on how many days, and meals shared
with people outside the household, but no meals eaten away. Do not fill the missing
wave with zeros.

Uganda and Serbia record food away from home too, inside `food_acquired`. They do
not serve this table.

## The table

The index is `(t, v, i, j)`: one row per household and item group, answered or
not. `j` is one of eight groups: Breakfast, Lunch, Dinner, Snacks, Dairy-based
beverages, Vegetables and roasted or boiled items, Non-alcoholic drinks,
Alcoholic drinks.

| column | what it holds |
|---|---|
| `Consumed` | the yes/no answer; NA where the file is blank |
| `Value` | the household's amount for the group, local currency, as recorded |
| `Valuation` | what `Value` covers; NA where there is no `Value` |
| `RecallWindow` | `7 days` |
| `Question` | the released `file.variable` of the amount |
| `Code` | the item id as stored: `A` to `H`, or `1` to `8` |

How to read a missing or zero value:

| you see | it means |
|---|---|
| no rows for the wave | the survey did not ask, or did not release it |
| no rows for a household in `sample()` | the household is not in this module, for example one with only an agriculture questionnaire |
| `Consumed` NA | the household is in the file and the answer is blank |
| `Consumed` False, `Value` NA | the household said No |
| `Consumed` True, `Value` 0 | it said Yes and 0 was recorded |

Ethiopia has 580 rows of the last kind (6, 0, 336 and 238 by wave). The 2015-16
and 2021-22 manuals tell enumerators to get an estimate for free food rather than
write 0, so these zeros are doubtful. They are served as recorded.

## What the amount covers

All four Ethiopian forms ask: "How much did you or other household members pay, in
total in the last 7 days for [MEAL/DRINK]? If free, please estimate what it would
have cost if you had to pay." So `Value` mixes payments with the respondent's
estimate for free meals, and the two cannot be separated. `Valuation` says so with
`paid-or-estimated`. That is why the column is not called `Expenditure`.

The amount is the household's, once per group. The 2021-22 file also lists up to
four people who consumed each group. The table does not repeat or divide the amount
over them. No quantity is recorded and none is derived.

## Adding it to food expenditure

The library does not add the two. If you do, two things need a decision:

- `Value` includes free meals; `food_expenditures()` is purchases by default.
- They may overlap. The main food section asks households to include food "eaten
  separately by individual household members", and no form says to leave out food
  eaten away from home.

`numeraire=`, `currency=` and `market=` work as on other tables. `period=`
raises an error here, and `labels=` has no variants of these groups to choose from.

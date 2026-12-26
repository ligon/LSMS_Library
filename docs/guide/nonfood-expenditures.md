# Non-food spending by item (`nonfood_expenditures`)

`nonfood_expenditures()` serves what a household paid for each non-food item, as
recorded, in local currency. The index is `(t, v, i, j)`; `j` is the item.

| column | what it holds |
|---|---|
| `Expenditure` | the amount recorded for the item, over that item's own window |
| `RecallWindow` | the window the questionnaire asks about; one month is written `30 days` |
| `Answer` | Ethiopia and Nigeria: the recorded answer to the item's Yes/No question, `yes`, `no`, `blank` or `undocumented` |
| `Derivation` | Uganda: filled only where the library computed the amount; see [Uganda](#uganda) |

**Amounts are never annualised.** One wave can mix windows, so check `RecallWindow`
before you add items together. `ll.lorenz_curve(country, value='nonfood_expenditures')` adds
them all, and warns (`lsms_library.recall.RecallWindowHeterogeneityWarning`) when the windows of the
households it draws differ. To draw one window:

```python
import lsms_library as ll

x = ll.Country('Togo').nonfood_expenditures()
x = x[x['RecallWindow'] == '30 days']
ll.lorenz_curve('Togo', wave='2018', value=x['Expenditure'])
```

| country | `RecallWindow` |
|---|---|
| Ethiopia | `30 days` or `12 months`, by item. The forms before 2021-22 say "one month" |
| Togo | `7 days`, `30 days`, `3 months`, `6 months` or `12 months`, by item |
| GhanaLSS | `12 months` |
| Uganda | `30 days` or `12 months`, by item. The 12-month items (clothes, furniture, school fees and so on) are new since 2026-12-24 |
| Nigeria | `7 days`, `30 days`, `6 months` or `12 months`, by item. 2015Q3 and 2018Q3 ask no 12-month items, and 2023Q3 and 2024Q1 no 6-month items |


An item the household did not buy has no row. It is not served as 0.

An NA amount does not mean the same thing in every country. In Togo it is always a purchase
whose amount is missing. In Ethiopia and Nigeria it is usually a question left unanswered.
So in a `Feature` table, do not count their NA rows as buyers, and do not use the number of
rows as the number of items bought.

## Ethiopia

All five waves ask two lists: items paid for in the last month (fuel, soap, transport,
rent and so on) and in the last 12 months (clothes, furniture, ceremonies and so on).
Each item has a Yes/No question, then an amount in Birr.

| you see | it means |
|---|---|
| an amount above 0 | the amount recorded |
| 0 | 0 was recorded (8 rows in 2011-12, 23 in 2013-14; 7 of the 23 are beside an answer coded 0, which no document explains) |
| `Expenditure` NA | the amount is not known. **This is not evidence of a purchase** |
| no row, household in `household_roster()` | the household said No |
| no row for anyone in the wave | the item was not asked, or not released |

The NA rows, by wave:

| | 2011-12 | 2013-14 | 2015-16 | 2018-19 | 2021-22 |
|---|---|---|---|---|---|
| Yes/No question left blank | 1,368 | 116 | 0 | 0 | 0 |
| answered Yes, amount left blank | 0 | 32 | 0 | 0 | 3 |

Of the 1,368 in 2011-12, 1,305 are from 57 households with a whole list blank. The survey's
cover page shows that most of them were not interviewed (moved away, for example), so
nobody asked them. From 2013-14 on, a household without a household interview has no rows.

`Answer` tells the two apart: `blank` or `yes`. It also marks the 31 rows of 2013-14 that
have an amount beside an answer that is not Yes (21 `no`, 9 `undocumented`, 1 `blank`).

Households with only an agriculture questionnaire (25, 27, 124 and 40 from 2013-14 on)
are in `sample()` and were not asked. They are not in `household_roster()`, so use the
roster, not `sample()`, to find who said No. This also leaves out 41 households of 2011-12
that are not in the roster; all their amounts are NA.

```python
import lsms_library as ll

ethiopia = ll.Country('Ethiopia')
kerosene = ethiopia.nonfood_expenditures().xs('Kerosene', level='j')['Expenditure']
kerosene = kerosene.droplevel('v').reorder_levels(['t', 'i'])

asked = ethiopia.household_roster().reset_index()[['t', 'i']].drop_duplicates()
asked = asked[asked['t'].isin(kerosene.index.unique('t'))]
# A No becomes 0.  An NA stays NA: reindex fills only the rows that are missing.
kerosene = kerosene.reindex(asked.set_index(['t', 'i']).index, fill_value=0)
```

### Items that change between waves

Two waves share a label only where the forms name the same item.

| list | label | waves |
|---|---|---|
| month | Hand soap / Hand/body soap | 2011-12 / from 2013-14 |
| month | House rent | 2013-14, 2015-16, 2018-19 |
| month | Salary for servants, guards, baby-sitters | 2018-19, 2021-22 |
| year | Lamp/torch / Lamp/torch/solar power | to 2015-16 / from 2018-19 |
| year | Contributions to IDDIR / Contributions to informal social security institutions | to 2015-16 / from 2018-19 |
| year | Donations to the church / to the churches and mosques / to religious institutions | 2011-12 / 2013-14, 2015-16 / from 2018-19 |
| year | Taxes and levies | to 2015-16 |
| year | Contribution to community development activities; to social and political activities | 2021-22 |

Four labels stay the same while the words after them on the form change:

| label | change on the form |
|---|---|
| Furniture | "(Chair, table, closet etc.)" in 2015-16 only |
| Clothes/shoes/fabric | "18 years and older" and "less than 18 years" from 2013-14 |
| Laundry soap/OMO/endod/besana leaves | "(local and imported)" from 2018-19 |
| Other personal care goods | insecticides, salon and barber from 2018-19 |

**Do not read the fall in furniture as a fall in spending.** Rows go from 1,275 and 1,439
in the first two waves to 359, 512 and 448. The drop comes in the wave where the form added
its examples, but it does not reverse when the form drops them, so the reason is not known.

### Payment in kind

In 2018-19 and 2021-22 the 12-month question adds "Estimate the cash value if payment is
made in kind". The earlier forms do not, and the monthly question never does. So 12-month
amounts from 2018-19 on can include payment in kind, and earlier ones may not.

### Large amounts

Amounts are served as recorded, however large. 117 amounts are 97, 98 or 99, and two more in
2015-16 look like codes, but no document calls them missing-value codes. A few carry much of the total for taxes and
levies in 2011-12 and 2013-14, and for kerosene in 2011-12. Check for them before you use a
total or a mean.

Three items are on a form but not in the released file: house rent in 2021-22, and the
two contribution items of the last row in 2018-19.

There is no `attrs['recall']` on this table, because that record describes the food
questions (7 days). Use `RecallWindow`.

## Nigeria

`t` is the visit: two per wave, after planting and after harvest. The 6-month and
12-month windows of the later visit can reach back past the earlier one, so do not add a
household's two visits for those items.

Rows and `Answer` mean what they mean for Ethiopia: an amount, 0 where 0 was recorded beside
a Yes, NA where the amount is not known, and no row for a No. **To count buyers, count the
rows with an amount above 0, not all rows.**

| rows | 2010Q3 | 2011Q1 | 2012Q3 | 2013Q1 | 2015Q3 | 2016Q1 | 2018Q3 | 2019Q1 | 2023Q3 | 2024Q1 |
|---|---|---|---|---|---|---|---|---|---|---|
| amount above 0 | 56,412 | 52,616 | 52,020 | 54,192 | 60,763 | 53,526 | 69,412 | 65,989 | 66,482 | 67,822 |
| 0, answered Yes | 22 | 34 | 12 | 10 | 0 | 0 | 0 | 0 | 0 | 0 |
| NA, answered Yes | 97 | 91 | 27 | 74 | 0 | 0 | 15 | 0 | 0 | 0 |
| NA, Yes/No question left blank | 0 | 0 | 8,015 | 2,747 | 2 | 15 | 21 | 279 | 0 | 0 |

One more NA row, in 2016Q1, has an answer no document explains (`undocumented`). 37 of the
amounts are beside a No (2 in 2011Q1, 34 in 2012Q3, 1 in 2013Q1); `Answer` is `no` there.

Nearly all the blank questions of 2012-13 are from households with a whole list blank. 95
households in 2012Q3 and 31 in 2013Q1 have every list blank, so all their rows are NA. **Add up a
household with `sum(min_count=1)`: a plain `sum()` turns these households into zero
spenders.** In 2012Q3 nearly all are marked as completed interviews, so the reason is not
known. In 2013Q1, 19 of the 31 did not complete the interview (moved or refused, for
example). Those 19 are in `sample()` but not in `household_roster()`.

### Did the household say No, or not answer?

For an item the round asked about:

| the household has | a missing row means |
|---|---|
| at least one row in that round | No |
| no row at all in that round | No to everything, or the household is not in the released files. The table cannot tell them apart |

* **2010Q3 and 2011Q1**: the files list only the items a household reported, so an
  unanswered question cannot be seen. A missing row is a No, or an item not listed.
* **Households in the roster with no row at all** are few: 32, 105, 70, 29, 32, 18, 4, 1, 26
  and 10, in the order of the rounds above. In 2013Q1, 2016Q1 and 2023Q3 all of them said No to
  everything. In 2018Q3 and 2019Q1 none did: they are not in the files.

```python
import lsms_library as ll

nonfood = ll.Country('Nigeria').nonfood_expenditures().droplevel('v')
kerosene = nonfood.xs('Kerosene', level='j')['Expenditure'].reorder_levels(['t', 'i'])

# Kerosene was asked in every round.
# Every household with a row in the round: a No becomes 0, an NA stays NA.
households = nonfood.reset_index()[['t', 'i']].drop_duplicates()
kerosene = kerosene.reindex(households.set_index(['t', 'i']).index, fill_value=0)
```

For poles and for thatch the amount is the value of what the household consumed, whether
gathered or bought.

### Wave 5 asks another list

2023Q3 and 2024Q1 ask 116 items, over 7 days, 30 days or 12 months. An item keeps its
earlier label only where the forms name the same item (62 items). **Even then the window
can differ**: clothing materials, utensils, bedding, phones, donations and others were asked
over 6 months before and are asked over 12 now, and laundry over 30 days. Both visits ask
the 12-month items, so a household's two amounts overlap.

| before | 2023Q3 and 2024Q1 |
|---|---|
| Clothes and shoes for men, women, boys and girls | Clothes for adults and for children; shoes, leather sandals, rubber sandals, other footwear |
| Health care | Health care (excl. pharmaceutical products); Pharmaceutical products |
| Other clothing materials | Other clothing materials (excl. cotton, silk, polyester, wool); each of the four |
| Rain gear | Umbrella; Raincoat |
| House rent, building materials, marriage and funeral costs, mattresses and others | not asked |

A total over all items is not comparable with the earlier rounds.

## Uganda

**Do not add up all of a household's rows.** The table has two lists: what was spent in the last
30 days, and what was spent in the last 365 days. Before 2026-12-24 it had only the first. For the
same total as before, keep that list:

```python
df = ll.Country('Uganda').nonfood_expenditures()
monthly = df[df['RecallWindow'] == '30 days']
```

Amounts are what was bought, taken from own production and received free, added up. They
include the rent an owner-occupier would have paid.

The later forms also ask for the household's total health spending (2018-19 and 2019-20) and total
education spending (2015-16 on). The totals are not in this table, because they would count the
same spending twice. Where a total is more than its items add up to, the difference is
`Health Expenditure, Not Itemised` or `Education Expenses, Not Itemised`, and `Derivation` says so
on those rows. In 2005-06 both items are recorded amounts, so `Derivation` is empty: codes 506 and 610,
which the form does not print. The file labels 506 "combined (health + medical care)", and
610 completes the education total of the per-child questions. To see the recorded totals:

```python
ll.Country('Uganda').derivation_inputs('Uganda::nonfood_expenditures::health-total-not-served')
ll.Country('Uganda').derivation_inputs('Uganda::nonfood_expenditures::education-total-not-served')
```

Some education totals are wrong, often by a digit too many. The form also asks for education spending
child by child. Where those answers equal the items, or the total is about ten times (8 to 12
times) what they add up to, there is no `Education Expenses, Not Itemised` row: 86 households, UGX 539
million. To see them, with the recorded total:

```python
ll.Country('Uganda').derivation_inputs('Uganda::nonfood_expenditures::education-total-contradicted')
```

In 78 household-rounds one purchase alone explains the excess of the items over
the reported total. We use the lower positive sum that members report for that
item, and `Derivation` identifies the correction. We leave purchases that include
a gift or own stock unchanged. The rule uses members’ item amounts. In one case
the sum of their separate totals differs from the household total by UGX 500.

Two further health purchases would put item sums above the reported totals
by UGX 27,000. All three eligible members explicitly reported zero on the
items in question. We omit the purchases.

We also omit nine education purchases in 2015-16 and 2018-19 by inference.
Across the nine households, all 25 current students left the disputed item blank
and reported other costs that account for their full spending. Those costs also
account for each household total. Keeping the nine purchases would add
UGX 1,171,000. For omissions the inputs include all 55 education and nine
health member lines, including the original blank responses and the questions
that determined who was asked. For replacements they include member lines
with spending.

```python
uga = ll.Country('Uganda')
uga.derivation_inputs('Uganda::nonfood_expenditures::education-item-from-members')
uga.derivation_inputs('Uganda::nonfood_expenditures::health-item-from-members')
uga.derivation_inputs('Uganda::nonfood_expenditures::health-item-not-with-members')
uga.derivation_inputs('Uganda::nonfood_expenditures::education-item-not-with-members')
```

Some items have another name here than in the released files, because the amounts contradict the
file's label:

| code | label in the file | served as |
|---|---|---|
| 506, in 2018-19 and 2019-20 | Total expenditure on health | `Transport to and From Health Facility` |
| 4651, in 2019-20 | Maintenance and repair of vehicles | `Public Transport (Bodaboda/Bicycle)` |
| 2011, 2021 and 2031, in 2018-19 | men's, women's and children's clothing, second hand | the same, `New` |

2018-19 has no utensils, public transport, airtime, mobile money, internet or detergent in the
released files, so its total is not comparable with other rounds.

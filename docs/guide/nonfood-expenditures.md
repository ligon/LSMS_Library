# Non-food spending by item (`nonfood_expenditures`)

`nonfood_expenditures()` serves what a household paid for each non-food item, as
recorded, in local currency. The index is `(t, v, i, j)`; `j` is the item.

| column | what it holds |
|---|---|
| `Expenditure` | the amount recorded for the item, over that item's own window |
| `RecallWindow` | the window the questionnaire asks about; one month is written `30 days` |
| `Answer` | Ethiopia only: the recorded answer to the item's Yes/No question, `yes`, `no`, `blank` or `undocumented` |

**Amounts are never annualised.** One wave can mix windows, so check `RecallWindow`
before you add items together.

| country | `RecallWindow` |
|---|---|
| Ethiopia | `30 days` or `12 months`, by item. The forms before 2021-22 say "one month" |
| Togo | `7 days`, `30 days`, `3 months`, `6 months` or `12 months`, by item |
| GhanaLSS | `12 months` |
| Nigeria | `7 days`, `30 days`, `6 months` or `12 months`, by item. 2015Q3 and 2018Q3 ask no 12-month items |
| Uganda | `30 days` or `12 months`, by item. The 12-month items (clothes, furniture, school fees and so on) are new since 2026-12-24 |


An item the household did not buy has no row. It is not served as 0.

An NA amount does not mean the same thing in every country. In Togo it is always a purchase
whose amount is missing. In Ethiopia it is usually a question left unanswered. So in a
`Feature` table, do not count Ethiopia's NA rows as buyers.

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

`df.attrs['recall']` on an Ethiopia table describes the food questions (7 days). It
says nothing about this table; use `RecallWindow`.

## Nigeria

`t` is the visit: two per wave, after planting and after harvest. The 6-month and
12-month windows of the later visit can reach back past the earlier one, so do not add a
household's two visits for those items.

Only amounts above 0 are served, so there is no NA and no 0. **A missing row does not
always mean the household said No.** In the released files 382 items were answered Yes
with the amount blank or 0, and 11,079 have the Yes/No question blank. These have no row. In
Ethiopia the same cases are rows, with NA or 0. Nearly all the blank questions belong to
households in 2012-13 whose whole list is blank. 37 served amounts stand beside a No.

For poles and for thatch the amount is the value of what the household consumed, whether
gathered or bought.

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
on those rows. In 2005-06 both items are amounts the form recorded as not split, so `Derivation` is
empty. To see the recorded totals:

```python
ll.Country('Uganda').derivation_inputs('Uganda::nonfood_expenditures::health-total-not-served')
ll.Country('Uganda').derivation_inputs('Uganda::nonfood_expenditures::education-total-not-served')
```

2018-19 has no utensils, public transport, airtime or mobile money in the released files, so its
total is not comparable with other rounds.

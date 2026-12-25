# Recall windows and `period=`

`food_expenditures()` and `food_quantities()` return the survey's recorded
window by default. Passing `period='day'`, `'week'`, `'month'` or `'year'`
rescales the flow using its declared wave exposure:

```
value_in_period = recorded_value * target_days / exposure_days
exposure_days = recall_days * n_asks_for_this_column
```

A month is 365.25/12 days and a year is 365.25 days. No conversion is applied
when `period=None`. This is a change of reference period, not an estimate of
unobserved acquisitions, a correction for missing interviews or a claim that
the window represents the whole year. Prices are not flows: `food_prices`,
`food_acquired` and unrelated tables refuse non-None `period=` explicitly.

```python
import lsms_library as ll

record = ll.recall('Mali')
daily = ll.Country('Mali').food_expenditures(period='day')
```

Inspect the recall record before choosing a period. The packaged records
currently establish a single declared exposure for **62 of 76** food cells.
The remaining cells have no established window or vary within the wave.
Questionnaire, variable-label and config-comment rungs remain distinct; a
config-comment assertion converts but stays visibly weaker than a quoted
questionnaire. Filename guesses and not-recorded cells do not convert.

`ll.recall()` includes `n_asks_by_column` where a column differs from the
module's count. The retained Burkina Faso 2014 files contain expenditure
for four seven-day passages (28 days), but quantities only for the first
(7 days). The later printed forms still include quantity questions. Mali 2014-15
covers two seven-day asks (14 days). Its existing public series remains
collapsed: this metadata correction adds no visit axis and changes no default
quantity, expenditure, identifier or missing-value treatment.

Niger 2011-12 and 2014-15 each cover two seven-day asks. Both retain
`visit`, so a weekly request divides each observed amount by two even if
the household answered only once. In Nigeria's 2023Q3 and 2024Q1 interviews,
purchases describe the most recent transaction in the previous 30 days.
Own production and in-kind food refer to seven days. There is no common
duration for conversion, and the last purchase does not measure a 30-day sum.

## Which tables carry the record

`attrs['recall']` is on the tables the record describes: `food_acquired`,
`food_expenditures`, `food_prices`, `food_quantities` and `nutrition`. Every
country's record is about its food questions and nothing else, so no other table has
it. `ll.recall()` gives the same records without a table.

Some other tables state their own window on every row: `RecallWindow` in
`food_consumed`, `food_away` and `nonfood_expenditures`, and
`RecallDays` in `food_own_gift_7d`. For the rest, look in the country's
`CONTENTS.org` or the table's guide.

A new table has no record until it is added to `recall.TABLES_WITH_RECORD`. Add it
only if its numbers come from the questions the record describes.

## When the food questions were asked

A recall window ends on the day the questions were asked. `interview_date()`
gives the days a household was visited. In a survey with two visits that does not
say at which visit, or on which day, food was asked about. Where the source
records it, the optional column `FoodInterviewDate` does:

> the date the source gives for collecting the food consumption module.

Malawi serves it for 2010-11, 2013-14, 2016-17, 2019-20 and 2024-25:

| Wave | Cross-section (IHS) | Panel (IHPS) |
|---|---|---|
| 2010-11 | the cover date of the visit that the food file names | the same |
| 2013-14 | | day and month of the start of the food module; the year is the cover's |
| 2016-17 | start of the food module | `consumption_date`: the cover date of the visit that collected food |
| 2019-20 | start of the food module | `consumption_date`: the start of the food module |
| 2024-25 | start of the food module | `consumption_date`: the start of the food module |

In the 2016-17 panel the start of the food module was also recorded, and it
differs from `consumption_date` for about 100 of 2,345 households. For 14 of them the
gap is more than 30 days, and for 11 of those 14 the module's start is the household's
other visit, so the sources disagree about which visit asked. This panel is the
2016-17 households whose `i` does not begin with `cs-17-`.

In 2010-11 the food file says which visit collected food and the cover dates that
visit. For the 1,615 households of the panel's second half it is Visit 2, a median 104
days after Visit 1, so their first `Int_t` is not when food was asked about. The rows
of this wave name the derivation `Malawi::interview_date::food-date-of-named-visit`.

The 2013-14 form has no box for the year. The rows it dates name the derivation
`Malawi::interview_date::food-date-year-from-cover` in `Derivation`. That is
nearly every row of the wave, so look for a derivation's name there, not for any
value. Three rows also name the derivation of a missing day in `Int_t`.

It is one date per household, repeated on each of its `visit` rows. Keep one row
per household before counting or merging:

```python
import pandas as pd

dates = ll.Country('Malawi').interview_date()
food = dates.groupby(['t', 'i'])['FoodInterviewDate'].first()
```

A result has the column only if one of its waves records a food date. For 2004-05
alone (`waves=['2004-05']`) there is none, and the lines above raise a `KeyError`.

It need not equal any visit's date. Usually it is then one day later. A few are
months away from every visit, probably a slip in one of the two dates, and are
served as recorded. To list them:

```python
gap = (dates['FoodInterviewDate'] - dates['Int_t']).abs()
nearest = gap.groupby(['t', 'i']).min()
far = nearest[nearest > pd.Timedelta(days=30)]
```

## Unavailable waves

`Country` raises `lsms_library.errors.PeriodUnavailableError` if a requested
conversion cannot be established. The error names the country, table, target,
unavailable waves and reasons, and convertible waves. No known wave is returned
scaled alongside an unknown wave left on its original clock. Vocabulary and
unsupported-table refusals precede the data read. Exposure availability is
checked on represented wave values: declaring a source does not prove it has
rows. Empty results remain healthy even if the requested recall is unknown;
existing metadata-proven-absent subsets also stay empty.

`Feature('food_expenditures')(..., period='day')` follows Contract B: keep
convertible wave rows, drop unavailable cells, emit one aggregate warning and
record their names in `attrs['period_unavailable']`. If none survives, the
existing canonical empty index remains available. The explicit period request
keeps Country's strict guards. On typed failure, a private one-shot continuation
finishes the same full unconverted result's normal poststeps, then Feature
slices and converts it. There is no second method call or smaller wave read to
recompute kilogram factors. Whole-read kilogram diagnostics retain that inference scope;
population, recall, sampling and derivation records describe the served slice.

## What the conversion record means

`attrs['period'][country]` records the target, days, column and each wave's
exposure, factor, ask-count source and evidence rung. The exposure is one
declared constant per wave. If a served food table carries visits, the record
can disclose a food-row shortfall proxy. For each household with at least one
finite, nonzero value of the flow column, it counts distinct visits carrying
such a value. Country uses **all acquisition sources** for the visit count
and the proxy total, even when the expenditure result shows purchases alone.
A visit with only a gift or own-production value counts for expenditure.

For Burkina Faso 2014 the full frame gives 985 of 10,789 households below
four visits and a −3.17% proxy. Filtering the acquisition rows to purchases
before calling `ask_shortfall` gives the historical 1,007 of 10,789 (9.3%)
and −3.94%. A visit with no qualifying values can look missed, so these
figures bound the possible shortfall among households represented. Food rows
alone cannot establish interview status. The proxy never changes the
denominator or household weights.

For collapsed Mali the record says `shortfall_source='no-visit-level'` and
`shortfall=None`. Where no visit frame is read, including a degraded Feature
slice, it says `not-measured`. No household ask count is invented. A future
visit carrier or household cover-status correction requires its own design.

The conversion uses declared exposure, not realized time between interviews.
It does not equalize recall decay, first-ask effects, diary design, item lists
or other survey measurement differences. Harmonizing the period does not make
the underlying surveys interchangeable.

The evidence source is `.coder/coverage/food_recall.csv`; regenerate packaged
records with `scripts/promote_recall_records.py`. Preserve evidence citations
and qualifications when updating it. The library reads the packaged YAML,
including from an installed wheel; it does not depend on the checkout CSV.

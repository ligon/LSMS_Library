# Cross-Country Analysis with Feature

The [`Feature`][lsms_library.Feature] class answers "what do we know about a
given table across the developing world?" It assembles a single harmonized
DataFrame for a table across all countries that provide it.

## Basic Usage

```python
import lsms_library as ll

roster = ll.Feature('household_roster')

# Which countries provide this table?
roster.countries
# ['Albania', 'Armenia', 'Azerbaijan', 'Benin', 'Burkina_Faso', 'Cambodia', ...]

# What are the guaranteed columns?
roster.columns
# ['Sex', 'Age', 'Relationship', 'Generation', 'Distance', 'Affinity']
```

## Loading Data

`Feature` is callable. Invoke it to load and concatenate data:

```python
# Load all available countries
df = roster()

# Load specific countries
df = roster(['Mali', 'Uganda'])
```

The returned DataFrame has a `country` index level prepended:

```
                                    Sex  Age  Generation  Distance       Affinity
country  t        i     pid
Mali     2014-15  1003  1           M    45   0           0         consanguineal
                        2           F    38   0           0         affinal
Uganda   2019-20  4001  1           M    52   0           0         consanguineal
```

`transformations.seed_kg` and `transformations.nitrogen_kg` retain this
country identity when reducing pooled `plot_inputs` to plots. Their output
index is `(country, t, i, plot_id)` whenever the input carries a `country`
index level or column, including one selected country and empty results.
Country labels must be non-null. Ordinary country-less inputs return
`(t, i, plot_id)`; `attrs['country']` alone does not add an index level.
Both drop an input line with no kilograms (no quantity, a missing or
currency unit, a unit with no kg factor, or for nitrogen a fertilizer with
no nitrogen share) and serve the sum of the rest, so they report those plots
in `attrs['seed_partial_plots']` and `attrs['nitrogen_partial_plots']`:
counts per wave and by reason, and every plot named, under `partial` (a
total is served without the omitted lines) or `none` (no row is served). The
served totals are unchanged (ruling G11, 2026-12-20). The report is in
`attrs` only; neither function warns about it.
A line the survey says adds nothing is nil, not omitted: `Applied` False,
a zero quantity, or for nitrogen a zero share (TSP, potash).
Most nitrogen omissions are organic fertilizer (manure, compost), which is
refused a nitrogen share by policy (GH #867). In the 14-country count
before adding Malawi 2004–05, 27,879 of 30,274 partial nitrogen plots
omitted an organic line. For 1,099 plots, a missing quantity or unit, a
currency unit or a missing conversion factor prevented conversion to mass.
A plot can be in both groups.
**A `partial` total is a lower bound only where an omitted line was an
application.** A seed line with no quantity can be a crop on which no seed
was used. Uganda's `plot_inputs` keeps the seed line and records the
crop's own use answer in `Applied` for each visit from 2011–12 through
2019–20. Among 35,871 lines without a quantity, 35,075 have a No answer
and count as nil. The 244 Yes and 552 unknown answers still count as
omissions. A reported quantity that converts to kilograms still enters
the total even when `Applied` is false. Nigeria records `Applied` on each
retained seed line in 2010Q3, 2012Q3 and 2015Q3. Of 1,855 lines without
a quantity, 900 report No and count as nil. The other 955 remain
omissions. Keep `input_obs` when comparing answers, as two lines on
the same plot can have the same crop label and different replies.
Ethiopia's seed lines with no quantity are mostly tree crops (coffee,
enset, chat, banana), which may be the same case; that is not established.
A "plot" is the transform's own key. Where a country has no plot level
(Benin, Cote d'Ivoire, Guinea-Bissau, Senegal and Togo) it is a household,
and a `Farm-level` or `unknown_plot` key counts as a plot.
The record does not survive a join: pandas keeps `attrs` only when every
input agrees, so merging `seed_kg` with `nitrogen_kg` loses both records, and
`fertilizer_rate` does not carry the nitrogen record.
`transformations.fertilizer_rate` also retains country in its numerator,
area grouping, join and output when both `plot_inputs` and `plot_features`
carry it. Its output is `(country, t, i, plot_id)` for `on='plot'` and
`(country, t, i, parcel)` for the existing default `on='parcel'`, including
one labeled country and empty results. Country must be non-null on both
inputs; labels on only one input are refused, with no inference or
broadcasting. An index level takes precedence over a redundant country
column. Area keys may still be columns. Country-less calls keep their
existing contract, and attrs alone do not add country.
A nonempty fertilizer-rate result warns when an entire eligible `(country,t)`
cell has fertilizer and positive-area rows but no matching keys. Anonymous
warnings use no country from one-sided or conflicting metadata. The rates and
join policy remain unchanged; unmatched plots within a surviving cell are outside
this whole-cell check. Where both full plot vocabularies are known to agree,
callers can explicitly choose `on='plot'`. The documented literal route
(Ethiopia, Malawi and, since GH #1696, Mali, Niger and Burkina_Faso) also uses
known country provenance retained on both inputs. The warning
discloses omissions and does not recover missing rates.

**Nigeria 2023–24 has two reference periods for input use.** Of the
`2023Q3` rows, 1,514 amounts on 724 plots likely cover only the period
since the last phone interview. The assignment is inferred from the survey
routing and interview dates. Season totals, nitrogen and rates may omit
use before that call. Select or exclude these amounts before calculating
totals. Excluding them also removes the only non-seed amounts on those plots.

```python
import lsms_library as ll

nga = ll.Country('Nigeria')
inputs = nga.plot_inputs(waves=['2023Q3'])
key = 'Nigeria::plot_inputs::w5-inputs-since-last-phone-call'
short = inputs.Derivation.str.contains(key, regex=False, na=False)
since_call = inputs.loc[short]
other_inputs = inputs.loc[~short]
answers = nga.derivation_inputs(key, wave='2023-24')
```

`answers` includes all 1,483 plots on the phone route, even those with no
quantity. Four prefilled questions take Yes or No. A fifth,
`s11c2q16_prefilled`, records days of [rented animal traction](https://microdata.worldbank.org/catalog/6410/variable/F93/V3945?name=s11c2q16_prefilled).
The dates of those days are unknown. Adding them to the harvest answer
could count the same days twice. Seed rows come from the planting visit
and keep their own coverage.

The period flag stays on `plot_inputs`. Neither `nitrogen_kg` nor
`fertilizer_rate` carries it forward. With the default conversions,
`ll.transformations.nitrogen_kg(since_call)` gives 66.18 kg of nitrogen
across nine plots. Eight of those plots contribute to application rates.

In Malawi 2004–05 each rainy plot or dimba garden has its own identifier.
The `season` column on `Country.plot_inputs()` becomes the `season` level
on `Feature('plot_inputs')`. Fertilizer quantities describe applications.
If two slots give the same type, `Repeated_type` is true on both and both
count toward nitrogen when their mass and nitrogen share are known. A
payment covering both appears once on `Fertilizer (all types)?`. The
question rows also carry use answers, including whether a household
used purchased seed or seedlings. No quantity bought is recorded. Avoid
dividing a plot payment by an applied amount to infer a purchase price.
This round adds 8,514 nitrogen totals, including 20 partial totals. It
lacks plot area in `plot_features`, so it adds no rates.

The crop reducers `harvest_kg`, `gross_crop_revenue` and `crop_diversity`
likewise prepend supplied country identity, including singleton and empty
results. Crop conversion estimates are computed separately within each
country; identical unit labels and household keys do not establish a shared
conversion factor. `yield_kg` requires non-null country on both crop and area
operands or neither, retains country through the land join, and selects each
row's existing country-specific land route. Labels outrank scalar attrs;
country-less inputs keep their existing behavior. This preserves each
instrument's land keys and definitions, without making crop occurrence
entropy or differently recorded harvest conditions comparable across countries.
Other transforms have their own documented grouping and joining contracts.

### Employee pay by job

Use [`employment_screens`](job-screens.md)
to distinguish a recorded No, a blank answer and a person absent from
the employment form. `Country` and `Feature` return one row per person and
interview. Restrict to `OnRoster` for the roster denominator. Check each
job separately. In Malawi, some people reported a paid second job after
answering No to the main job question.

`labor` keeps the household, person, interview and job together. In Ethiopia
the interview covers jobs held in the past twelve months. `Earnings`
reports the **last wage payment** where known. Its period can be a day
even for a job held throughout the year.
`OtherPay` is the usual allowance or gratuity, including the value of any
goods or services. Check its period separately. In 2018-19 and 2021-22,
482 of 939 positive allowances have a different period from the wage.

```python
import lsms_library as ll

jobs = ll.Feature('labor')(['Ethiopia'], waves=['2018-19', '2021-22'])
paid = jobs.loc[jobs.Earnings.gt(0)]
paid.groupby(['t', 'job', 'EarningsUnit'], dropna=False, observed=True).size()
```

The two interviews contain 4,591 positive wage payments with a known period
and employer type. A further worker answered the employment screen in
2018-19 and left the payment blank. `EarningsResponse` distinguishes an
amount, a recorded zero, a blank on a questionnaire skip and other blanks.
Check `JobScreen` for conflicting answers in the first three interviews,
which also have a secondary job slot. Six records have work details alone
and leave both pay and `EmploymentStatus` blank. When the selection covers
only the later pair of interviews as above, `Feature` warns and drops
the two empty columns `Occupation` and `Industry`. Use the roster for
the full set of people, including those with no recorded job.

In **Burkina Faso, Mali and Niger**, the EHCVM covers the main and
secondary jobs held over twelve months in 2018–19 and 2021–22.
Both Burkina Faso samples are included. `vague` is the fieldwork
phase. The two jobs can have different worker status and pay periods.
Q39 and Q57 identify employees (codes 1–6). Q43 and Q58 give a salary
in CFA francs (XOF) for **one** week, month, quarter or year. The
2021–22 secondary salary label mentions annual income. The questionnaire
asks for salary per stated period, so the table keeps that period.
Bonuses, meals and benefits are separate questions and are excluded.

The original cluster identifies household members when matching the
two sections. Each read of `labor` looks up the current cluster `v` in
`sample()`. This requires access to the sample files for all rounds,
even if you request jobs from a single round.

```python
ehcvm = ll.Feature('labor')(['Burkina_Faso', 'Mali', 'Niger'])
employees = ehcvm.loc[ehcvm.EmploymentStatus.eq('employee')]
monthly = employees.loc[employees.EarningsUnit.eq('Month')]
monthly.groupby(['country', 't', 'job'], observed=True).Earnings.count()
```

Of 14,705 positive employee salaries, 14,704 have a pay period.
One in Niger in 2021–22 lacks it. Only 18 of the 1,084 reported employee
zeros have a period. Filter on the period and amount on the same job.

- `no-answer` includes blanks and 3,208 salary answers of `9999`.
  Treating that code as missing is an inference. All but one lack a
  period. The period on the remaining Mali job is retained.
- `not-asked` identifies jobs outside employee categories where the
  salary question was skipped. `status-conflict` flags four amounts
  without employee status. `Earnings` is blank in both cases.
  To check the original codes and amounts, read the survey file with
  `get_dataframe(..., missing_codes=False)`.
- Nine Yes answers to the second-job question lack both status and pay.
  One main job has only hours. Two Mali secondary jobs come from people
  absent from the main file. The table keeps all these records. A person
  without a recorded job has no row.

In **Malawi**, the main job and, from 2010–11, the secondary job
cover wage employment in the last 12 months. Read `Earnings` in MWK
with **both** `EarningsCount` and `EarningsUnit`. A payment for three
days differs from a daily rate. `OtherPay` covers the usual allowances
and gratuities, including goods. It has its own count and unit. Check
`EarningsPeriodIssue` and `OtherPayPeriodIssue` before calculating any
rates. The library preserves zero counts, periods longer than a year
and incomplete answers. `over-31` marks another long count, which may
be reasonable for days.

An employer, positive pay or a Yes to the wage question supports
`EmploymentStatus='employee'`. `Apprentice` gives a separate answer.
Seven jobs have work details alone and leave status blank. The 20
`JobScreenConflict` records include 17 discrepancies with an enumerator
check and three wages after No. Missing wages include 16 payments of
9,999 treated as unknown by inference. All retain their periods.
A separate allowance of 9,999 keeps its reported value. Inspect the
original fields at person level, including the wage screens, with
`ll.Country('Malawi').derivation_inputs('Malawi::labor::wage-job', wave='2016-17')`.

In **Nigeria**, both interviews in all five waves report a main job.
The first three waves also report a second job. Keep the slot and
visit when joining by person. All amounts are in naira
(`Currency='NGN'`). The payment period can differ from the work
question's reference period.

- In 2010–11 and 2012–13, `Earnings` includes 5,275 amounts reported
  for jobs with a named external employer and 16 expected first
  payments (`ExpectedPay=True`). The latter have a No on the receipt
  question (`PayScreen`). A blank on `ExpectedPay` leaves expectation
  unknown. The forms allow payment in other forms as well as cash.
  Keep the primary amount separate from allowances. Self-employment,
  household work and unpaid roles have their own `NonEmployeePay`
  and `NonEmployeeOtherPay`. Unclear roles have `UnclassifiedPay`
  and `UnclassifiedOtherPay`. See `PayClassification` and the original
  screens before selecting a sample.
- In 2015–16 the two weekly jobs have 2,516 primary amounts. Four
  have no screen or employer. Nine others have a write-in suggesting
  self-employment. All thirteen retain their wages and have blank
  `EmploymentStatus`. `EmployerConflict` flags the nine write-ins.
  `Apprentice` retains the separate answer.
- At the 2015–16 harvest, `job='annual'` identifies 94 past-year jobs.
  Q49 asks for one last or expected payment. Eighty jobs with an
  external employer report pay. Three jobs lack employer and amount.
  For the other eleven, Q48 code 9 means self-employed on the form
  (`EmployerType`) and religious organization in the release
  (`EmployerTypeInFile`). The occupation suggests one religious
  employer and ten self-employed workers. `Earnings` keeps the first
  job's reported zero. `NonEmployeePay` keeps nine positive amounts
  and the other zero. All eleven have `EmploymentStatusInferred=True`
  and carry `Derivation='Nigeria::labor::w3-annual-employer'`. Use
  `Country('Nigeria').derivation_inputs` with this key to examine
  the original answers.
- In 2018–19 and 2023–24, `Earnings` is the last cash payment and
  usual earnings respectively. Both allow expected pay. Among
  the 5,896 employee and apprentice jobs, 5,700 have positive pay and
  a period, 193 report zero and three leave pay blank. The 14,044
  other jobs in 2023–24 include work on a family farm and helping a
  relative who works elsewhere. Their answers, including net profits
  of household businesses, stay in the nonemployee columns. The
  general seven-day work answer can be Yes on these jobs.

Only 2018Q3 separates the last payment in kind (`InKindPay`) from
the last cash payment. Other main and second job questions can include
goods or services in a broader allowance or additional payment
(`OtherPay`). The 2016Q1 annual job has no additional pay question.
Check each payment's period separately. Each reported period has a
count of one. Missing periods stay blank. In 2023Q3, 106 additional
payments have Q49b code 6, a quarter of **four months** in the file and
**three months** on the form. The unit label preserves both descriptions.
The 55 harvest answers agree with the form. No interval is converted.
The [Nigeria example](job-screens.md#nigeria) retrieves the original
screens for each employment record and identifies roster members with
no such record. For the first two waves read `PayScreen` and
`NoPayReasonCode` alongside the response for each payment. A blank in
a payment column can follow an explicit No.

Amounts are native to each survey. Ethiopia supplies `Currency='ETB'`.
GhanaLSS and Uganda leave this column blank in a mixed result. The units
and basis of pay can also differ. Uganda reports a set rate, and GhanaLSS
includes links from an annual job to the same job in the past week.
`Feature('labor')` leaves amounts in their original currencies even with
`numeraire=`. The Country method rejects that keyword.

Pass the payment columns you need to `ll.convert`. Automatic selection
converts `Earnings` and leaves `OtherPay` in local currency. For
Ethiopia and Malawi, select both to convert wages and allowances.
For all seven Nigerian payment columns, pass
`columns=['Earnings', 'OtherPay', 'InKindPay', 'NonEmployeePay',
'NonEmployeeOtherPay', 'UnclassifiedPay', 'UnclassifiedOtherPay']`.
Lowercase `currency` labels the conversion target. Uppercase `Currency`
continues to identify the original currency.

**Choose the date for the exchange rate.** The default lookup uses
`interview_date` where available. In Ethiopia, 2018-19 dates come from
household interviews. In 2021-22 the available dates come from the
post-harvest visit to farm holders. Neither records the day of payment.
Some dates fall outside fieldwork. For 2021-22 only, the automatic
lookup uses the annual 2022 fieldwork rate when a post-harvest date
reads 2014. Of the 2,030 positive wages in that round, 1,813 lack a
date and use the median interview date in the fieldwork window.
Another 213 have a date in 2022. Four use the annual exception.
All three routes currently give the 2022 rate. Check
`fx.attrs['conversion'].get('annual_proxy')` for the number of affected
rows, including rows without positive wages.

```python
money = ['Earnings', 'OtherPay']
fx = ll.convert(jobs, 'FX', columns=money)
```

For a comparison at one rate per wave, choose reference dates explicitly.
This example uses 1 January 2019 and 1 January 2022 to compare the annual
rates for those years. Substitute dates appropriate to your analysis.
Supply a date for every household and wave to avoid the fallback.

```python
import pandas as pd

reference = {'2018-19': pd.Timestamp('2019-01-01'),
             '2021-22': pd.Timestamp('2022-01-01')}
keys = jobs.index.to_frame(index=False)
dates = {(str(i), str(t)): reference[t] for i, t in zip(keys['i'], keys['t'])}
fx_by_wave = ll.convert(jobs, 'FX', columns=money,
                        interview_dates={'Ethiopia': dates})
```

### Reported crop revenue and harvest valuation

`gross_crop_revenue` sums reported `Value_sold` by default. It does not
estimate harvest prices or call `median_price_valuation`.

**What a zero means: `Sale_response`.** Where a country serves the column
(Mali and Malawi today), each `crop_production` row says what the survey holds
for its sale:

| `Sale_response` | sale cells | meaning |
|---|---|---|
| `reported` | as recorded | an amount is recorded on the row, 0 included |
| `gate-no` | 0 and 0 | the household answered "No" to "did you sell?"; the zero is on every served row of that crop |
| `gate-no-harvest-unfinished` | 0 and 0 | the same "No", on a crop whose harvest was not finished at the interview: no sale to date |
| `gate-yes-blank` | missing | "Yes", and no amount recorded: a sale of unknown size |
| `blank` | missing | the question was asked and is unanswered |
| `coded` | missing | the amount is an unknown-amount code |
| `not-asked` | missing | the form's own skip passed over the question |
| `contradicts-gate` | as recorded | a "No" beside a positive amount, or a "Yes" beside a recorded 0 |
| missing | as recorded | no statement: no sale record for the crop, a module with no such question, or the crop's sale is on another row |

A "No" on a crop with no served harvest row adds no row. On a zero from a "No"
the sold unit and `Quantity_sold_kg` are missing.

So a household that sold no crop is listed by `gross_crop_revenue` at 0 and
lowers the mean. Every sale amount, zero or positive, is what had been sold
by the interview. To leave out the households whose harvest was unfinished,
drop the `gate-no-harvest-unfinished` rows first; Mali's `planned_crop_sales`
says who planned to sell from stock.

**A sale of unknown size.** A row with no receipt holds one where the gate
says "Yes" with no amount (`gate-yes-blank`); the gate is unanswered beside a
positive harvest `Quantity` (`blank`); the amount is an unknown-amount code
(`coded`); a sold quantity is recorded; or the crop was harvested and the
household holds no sale record for it (the row has no `Sale_response` and no
row of that crop holds a recorded amount). A "No" on an unfinished harvest is
a zero, and an unanswered gate with no positive harvest says nothing.

- **Left out.** A household whose known receipts sum to 0 beside such a sale
  is omitted, not listed at 0: its revenue is not known. The registry entry
  `::gross_crop_revenue::zero-beside-unknown-sale-omitted` returns the sale
  rows of the households left out (`derivation_inputs`).
- **A lower bound.** A household with a positive sum beside such a sale is
  kept. A harvested crop with no sale record is the exception: it keeps a
  zero from being listed and never marks a positive sum, which is served as
  it is. Otherwise the row carries `Derivation` =
  `::gross_crop_revenue::lower-bound-beside-unknown-sale`, and
  `Country(c).derivation_inputs(key)` returns the sale rows behind it, with
  `Unknown_sale` naming the rule on each row of unknown size.

`attrs['gross_crop_revenue_unknown']` counts both by wave (`zero_omitted`,
`positive_lower_bound`) and, under `rules`, counts each household once under
the rules its rows take, joined by `+`. A frame without `Sale_response` is
summed as before and has no `Derivation` column. Every rule applies only in a
country and wave where some row carries the marker, so a country that does
not serve it gets the same revenue alone or pooled with one that does.
With `by='j'` a crop's row is marked only for an unknown sale on that crop;
it carries no warning of the household's bound.

In Malawi the sale question is asked per crop code, and varieties of one crop
have separate codes (maize 1 to 4, groundnut 11 to 16, rice 17 to 26). A "No"
recorded under another variety of the same crop, one the household has no
harvest row for, is served on the crop's harvest rows as a No, with
`Malawi::crop_production::no-sale-sibling-code` in the row's `Derivation`
(505 rows, 343 household-waves: 158 with a positive revenue, 181 listed at 0,
4 left out for another crop). A label that covers different crops (Citrus:
orange, lemon, tangerine) is not read this way.

```python
import lsms_library as ll
from lsms_library.transformations import gross_crop_revenue

cp = ll.Country('Mali').crop_production()
revenue = gross_crop_revenue(cp)
revenue.attrs['gross_crop_revenue_unknown']['zero_omitted']
# {'2014-15': 5, '2017-18': 840, '2021-22': 1}
revenue.attrs['gross_crop_revenue_unknown']['positive_lower_bound']
# {'2014-15': 1, '2017-18': 5, '2018-19': 1}
exact = revenue[revenue['Derivation'].isna()]          # drop the lower bounds
key = '::gross_crop_revenue::lower-bound-beside-unknown-sale'
ll.Country('Mali').derivation_inputs(key)              # 50 sale rows, 7 households
finished = cp[cp['Sale_response'].ne('gate-no-harvest-unfinished').fillna(True)]
```

By default, `median_price_valuation` uses the same `item_keys` to pool
observed sale prices and to look up a price for each row being valued. When
`condition` is one of those keys on `crop_production`, both sides use the
row's harvest condition, not the separately recorded `Condition_sold`. By
default the transform does not fill a missing condition from the other
field. A match on `unknown_condition` is not evidence that the sale and
harvest states agree. If there is no usable sale price in the row's
item-key group, even the national fallback leaves its price missing. On
data pooled by `Feature`, the transform automatically stratifies by both a
carried wave key (`t`, unless `pool_waves=True`) and `country`. Passing
`pool_countries=True` (for frames already converted to a common currency or
numeraire) keeps sub-national `geo_levels` (`v`, `District`, `Region`)
scoped within each `country` while pooling only the top fallback rung across
countries.

Pooling sales by their own state is an explicit option, `donor_keys`
([#1698](https://github.com/ligon/LSMS_Library/issues/1698), ruled
2026-12-01). The default is unchanged.

```python
median_price_valuation(crops, ['v'], item_keys=('j', 'condition'),
                       donor_keys={'condition': 'Condition_sold'})
```

With the option, a row with a usable sale price joins the price pool under
the state it was sold in. Every row is still valued under its harvest
`condition`. Where `Condition_sold` is missing (NA), including a wave that
does not record it, the sale stays in its harvest-condition pool. Such a
wave is therefore priced as it is by default, unless `pool_waves=True`,
which lets another wave's sale-state prices into its cells. A frame with no
`Condition_sold` column at all raises an error. A recorded
`unknown_condition` sale is pooled as `unknown_condition`, and
`shell_not_applicable` remains a separate state. There is no fallback
across states: the threshold, the national rung and the national median
draw only on sales pooled under the row's own harvest condition, so a
harvest state that no sale reports stays unpriced. The
`donor_key_substitution` entry in the result's `attrs` gives the number of
sales that moved and the number held at their harvest condition. The
mapping accepts other item keys, but `{'condition': 'Condition_sold'}` is
the only substitution that has been ruled on and checked against survey
data.

The option changes coverage, mostly downward. The issue's replay of 266,160
served crop rows in Burkina Faso, Malawi, Mali and Niger (ten waves,
2026-11-26) changed only the sale-side key. It counted rows with positive
convertible harvest kg, excluding unknown plot IDs. Of those, 115,038 were
valued before and 103,336 after: 414 rows were newly valued, and 12,116
lost a price. Of those losses, 10,259 are on `unknown_condition` harvest
rows; in Malawi 2019-20, mango and cassava account for 3,512 of those rows.
Plotted rows account for 11,886 of the losses, and Farm-level rows that
carry harvest account for 230. In Niger 2021-22, 1,698 unshelled sorghum
rows lose their price because the cell's two sales move to the states they
reported. As the issue notes, such a loss "can replace a cross-state price
with accurate non-coverage, not necessarily make the new method worse".
These are row counts, not households or weighted totals.

### Nigeria's early crop sales cover the main buyer

For Nigeria's 2011Q1 and 2013Q1 crop data, `Quantity_sold`, `Unit_sold`
and `Value_sold` describe sales to or through the **main buyer** on the
source plot-crop line. This applies to both `Country.crop_production()`
and `Feature('crop_production')`. The separate other-buyer answers are
not served. `gross_crop_revenue` and the sale prices used by
`median_price_valuation` therefore use main-buyer reports for these rounds,
not amounts for all buyers. `Value_harvested` is the household's
hypothetical whole-harvest value, not an observed sale or a substitute for
the omitted amounts. See the [2011 dictionary][nigeria-a3-w1] and the
[2013 dictionary][nigeria-a3-w2].

`numeraire=` converts Nigeria's `Value_harvested`, at the rate of `Value_sold`.

[nigeria-a3-w1]: https://microdata.worldbank.org/catalog/1002/data-dictionary/F6?file_name=secta3_harvestw1
[nigeria-a3-w2]: https://microdata.worldbank.org/catalog/1952/data-dictionary/F99?file_name=secta3_harvestw2

<a id="plot-labour-two-rounds-serve-hired-days-only"></a>

### Plot labour coverage by round

`plot_labor` distinguishes family, hired and other labour. A plot can
have several rows for the same source. Keep the full index to distinguish
seasons, stages, workers and separate observations where the survey records
them. For a calculated `PersonDays` value, check `Derivation` for the rule.
For example, a rule can sum the days reported for each family member or
multiply the weeks worked by the days per week.

Four rounds omit family days. In these rounds a household total covers only
hired or exchange work. Compare the same source across rounds.

| Round | Days available | Why family days are missing |
|---|---|---|
| Nigeria 2023-24 (`t = '2024Q1'`) | Hired | The form asks for days *per week* and the released files omit the number of weeks. |
| Uganda 2018-19 | Hired | Neither visit's file contains family days. |
| GhanaLSS 1987-88 and 1988-89 | Exchange | The farm section gives days for exchange labour only. It records hired labour as a cost. |

`transformations.total_labor_days` issues one `LaborSourceCoverageWarning`
per call when a round has reported days but no family days. A recorded zero
counts as a response. The warning's `rounds` attribute lists the sources
summed for each affected country and round. A frame filtered to hired work
alone can also trigger it. Use `total_hired_labor_days` for that calculation.
You can inspect the sources directly with a grouped sum.

```python
import lsms_library as ll

labor = ll.Country('Nigeria').plot_labor()
labor.groupby(['t', 'source'])['PersonDays'].sum().unstack()
```

In Nigeria 2023-24 a plot with no hired row was not reported as hiring. It is
not a plot without work. Exchange labour is left out too, because the release
holds it only for plots that also hired.

**The days cover two different windows.** On 710 of the 3,434 plots they are
counted from the household's last phone interview (median 63.5 days), on the
others from the planting visit (median 188 days). The 710 rows carry
`Nigeria::plot_labor::w5-hired-since-last-phone-call` in `Derivation`, next to
the key for workers times days, which every row of the round has. For the
season, their days and pay are a lower bound. `Wage` in this round includes the
estimated value of pay in kind, without food.

```python
c = ll.Country('Nigeria')
c.derivation_inputs('Nigeria::plot_labor::w5-hired-since-last-phone-call')
c.derivation_inputs('Nigeria::plot_labor::w5-family-days-per-week')  # the family answers
```

### Nigerian labour by stage

`stage` says which work a row covers. The planting visit's labour is in no row.

| round | `stage` | the question |
|---|---|---|
| 2010-11, 2012-13 | `harvesting` | harvest work only |
| 2015-16 | `harvesting` | harvesting and threshing |
| 2015-16 | `field_management` | weeding, ridging and fertilizing between planting and harvesting |
| 2018-19, 2023-24 | `Farm-level` | all work since the last interview, not split by stage |

So a plot of 2015-16 has up to two rows per source. Compare rounds on the same
work. Add the stages for one row per plot and source.

```python
labor = ll.Country('Nigeria').plot_labor()
harvest = labor.xs('harvesting', level='stage')        # 2010-11, 2012-13, 2015-16
by_source = labor.groupby(['t', 'v', 'i', 'plot_id', 'source'])[['PersonDays', 'Wage']].sum(min_count=1)
```

**Review high reports before comparing rounds.** In 2015-16, 271 individual
reports exceed 180 days on one plot in one stage. The library retains all
reported days. The derivation inputs flag 61 harvest reports (`sa2q1a`
through `sa2q1h`) and 210 earlier reports (`sa2q1b_a` through `sa2q1b_h`).
A blank flag means the member slot has no day contribution.

```python
inputs = ll.Country('Nigeria').derivation_inputs('::plot_labor::weeks-times-days', wave='2015-16')
high = inputs.filter(regex='_over_180_days$')
review = inputs.loc[high.any(axis=1)]
```

The 2015-16 form asks for daily pay for each hired group. `Wage` multiplies
that amount by days worked, once for each group. Some households may have
reported a rate per worker. The survey has no field to identify them.
To inspect the original days and rates behind each calculation, use
`ll.Country('Nigeria').derivation_inputs('Nigeria::plot_labor::group-day-pay')`.

### Malawi's harvest values need their check column

`Value_harvested` for Malawi (2019-20 and 2024-25, rainy season only) is the
household's estimate as entered. About one line in ten in 2019-20, and one in
twenty-five in 2024-25, holds far too little for its quantity, often the same
number as the count. `Value_harvested_check` marks those lines
(`low_per_unit`, `low_per_unit_equals_count`) and the lines it could not judge
(`not_judged`). An empty check is not a verified value, and very high values
are not marked.

`gross_crop_revenue(value_col='Value_harvested')` runs for Malawi too, and it
includes the marked lines. To leave them out, drop them by
`Value_harvested_check` first.

### Uganda's crop uses sit on the harvest record

`crop_disposition` serves Uganda per plot, crop and visit, with the keys of
`crop_production`, so the two join on `(t, i, plot_id, j, season,
production_obs)`. Its `sold` rows are the sale `crop_production` already
serves: use one or the other. The survey asks no unit for the other uses, so
they carry the harvest's (`u_source` is `harvest-record`). Losses are a
percentage in `Percent`; 33 answers in 2009-10 are above 100 and are kept as
recorded. The uses can overlap (seed still in store, gifts still expected), so
do not add them up to a harvest. Some losses may be quantities rather than
percentages, so treat `lost` with care. 268 of the 130,180 records have no
`crop_production` row, because the household reported a use but neither a
harvest nor a sale, or no crop the library knows. Six coffee records of 2019-20
link only after you remove the `/row:...` ending of `production_obs`, and then
need the unit as well, because two records there share the key.

`crop_disposition(valuation='sale_price')` works for Uganda too, only when you
ask for it. Before you use a total, read
[the next section](#crop-uses-are-valued-at-sale-prices-that-have-been-compared).
Three more cautions: uses are priced in the harvest's unit, which the
survey does not state; overlapping uses are each valued, so their values should
not be added up; and kilograms come from units that state a mass or from
relative prices, not from the weight the household reported for its unit.
Almost no use of 2011-12 is valued, because that wave does not record the
condition in which a crop was sold.

### Crop uses are valued at sale prices that have been compared

`crop_disposition(valuation='sale_price')` prices what a household ate, gave
away or stored at its own sale price for that crop, or else at a median of other
sales. Some recorded sales give an absurd price: "2 grams" of yam for 70,000
shillings. So each sale's price is first compared with the median price of at
least three other households, one vote each: same wave, crop, condition and unit,
or else per kilogram. More than 10 times above or below it, the sale stays as
recorded but prices nothing. The exception is a true local price: a sale is kept
when its price is within 3 times of the median of at least three other households
in its cluster, on the same basis (per unit or per kilogram) as the comparison it
failed. The maintainer approved this exception on 2026-12-24. The neighbours are
compared within one round, and count even if their own sales failed the
comparison too. Ethiopia's section 12 sales follow the same rule. The limit is
3 and not 10 because at 10 it would also keep 26 sales in Uganda, none of them
within 3 times of its neighbours' median. Nothing changes unless you ask for the
valuation.

Each case has a name, the same in the columns, in the counts by wave
(`df.attrs['crop_disposition_valuation']`) and in the warning:

| Column | Name | Meaning |
|---|---|---|
| `valuation_withheld` | `own_sale_price_implausible` | The household's own sale failed the comparison. The use is left blank, not given the median, because a wrong unit can run through a household's answers. |
| `valuation_withheld` | `only_implausible_sale_prices` | Only other households' failed sales could have priced the use. Blank. |
| `valuation_caution`, use rows | `priced_from_fewer_than_three_sellers` | The price is a median over one or two selling households. The value is kept; drop these rows to be stricter. |
| `valuation_caution`, use rows | `own_sale_price_not_compared` | Too few others sold the crop to judge the household's own price. The value is kept. |
| `valuation_caution`, sale rows | `sale_price_implausibly_high`, `sale_price_implausibly_low` | The sale failed the comparison. |
| `valuation_caution`, sale rows | `sale_price_not_compared` | Too few other sellers. The sale keeps its price. |

A sale kept because of its neighbours is an ordinary sale and has no mark. The
counts by wave give their number: `donors` → `kept_by_neighbours`, and for
Ethiopia's section 12 sales `extra_sale_donors` → `kept_by_neighbours`. In
Ethiopia 2013-14 all 18 kept sales are in the second.

Totals of the valued uses, in millions of local currency, by round. The last
column is the share of the new total priced from one or two selling households.

| Round | Before the check | Now | Held by the 10 largest uses | One or two sellers |
|---|---:|---:|---:|---:|
| Uganda 2009-10 | 3,776 | 1,454 | 13% | 3% |
| Uganda 2010-11 | 12,889 | 1,461 | 6% | 5% |
| Uganda 2013-14 | 1,985 | 1,660 | 11% | 5% |
| Uganda 2015-16 | 1,756 | 1,684 | 3% | 6% |
| Uganda 2018-19 | 9,050 | 912 | 18% | 3% |
| Uganda 2019-20 | 2,288 | 1,889 | 6% | 5% |
| Ethiopia 2011-12 | 10.8 | 10.8 | 5% | 1% |
| Ethiopia 2013-14 | 21.1 | 20.4 | 4% | 0% |
| Ethiopia 2015-16 | 21.8 | 21.4 | 6% | 7% |
| Ethiopia 2018-19 | 476.6 | 27.1 | 17% | 7% |
| Ethiopia 2021-22 | 39.2 | 34.6 | 14% | 6% |

Mali and Burkina Faso 2021-22 change by less than 1%. A few absurd prices no
longer decide a total. These errors can still be in one:

- **An error that most sellers share.** In Uganda in 2013-14 several households
  sold maize in half-kilogram tins at 160 to 280 times its usual price per
  kilogram. They agree with each other, so their prices pass.
- **A wrong weight on a sale whose price per sack is ordinary.** One household in
  Mali sold 15 sacks of 100 kg and recorded 5 kg. Its sale passes, and prices its
  50 kg of groundnuts at 1.5 million. This and the case above concern about 30
  uses that we found, priced per kilogram by the household's own sale, about 1% of Uganda's total and less than that in the others.
- **A wrong quantity in the use itself.** Only extreme amounts are left out. In
  the rounds where ten uses hold more than a tenth of the total, look at them.
- **An error that neighbours share.** In one Ethiopian cluster in 2015-16, three
  of the five households that sold teff by the kilogram report 650 to 1,400 birr
  a kilogram, about the price of a quintal (100 kg). Two of them support each
  other enough to be kept, and add 165,500 birr, or 0.1% of the country's total.
- **A true local price without support.** A sale needs three neighbours who sold
  the same crop in the same condition and unit. Of the marked sales, 199 of 321
  in Ethiopia and 695 of 877 in Uganda have fewer, and are judged by the
  country's price alone.
- **Prices with too few other sellers** to compare: at most 2% of any round.

Report a median beside a total. The valued uses are not the whole harvest either:
sales, losses and uses without a price are not in these totals.

## Prices and international units

### Keeping a reported price

The default `Feature("food_acquired")` view can combine several reports.
It adds their quantities and spending, and leaves `Price` missing because
the sum has no single survey quote. A row based on one report keeps the
price recorded there, including a missing price. Dividing expenditure by
quantity gives a unit value, which can differ from the recorded quote.

For example, `ll.Feature("food_acquired")(["GhanaLSS"])` combines visits.
To inspect the original quotes and the visits they came from, use
`ll.Country("GhanaLSS").food_acquired()` and keep the `visit` index level.

### Converting reports to international units

`ll.Feature("food_acquired")(["Uganda"], units="iu")` adds estimates to the
native reports. A country-specific index level such as `visit` becomes a
column in this cross-country view so individual reports remain available.
`ll.Feature("food_quantities")(["Uganda"], units="iu")` sums converted
amounts and keeps kg and L separate. Each country uses its own food ladder.

Pass `provider=fit` when constructing a Feature to read a particular
[Metrology result](metrology.md). The same fit can supply `prices`,
`conversions` and `measurements` and, when it contains food reports, the two
IU views. A saved fit retains its own report keys, including visits.

## Design Decisions

### Lazy Loading

Construction is cheap -- `Feature('household_roster')` discovers which
countries declare the table but loads nothing from disk. Data is fetched on
demand when you call the instance.

### Union of Columns

The returned DataFrame takes the **union** of all columns across countries, not
the intersection. Required columns from `data_info.yml` guarantee a common
core; country-specific extras appear as `NA` where absent.

This makes gaps visible (e.g. `District` present for Ethiopia but `NA` for
Mali) rather than silently dropping information.

### Harmonization Flows Through

All per-country harmonization (categorical mappings, kinship decomposition,
canonical spellings, dtype coercion) is applied by each `Country` before
concatenation. `Feature` delegates to each country's existing table method.

### Reading Region and District by wave

Côte d’Ivoire has 38 distinct `Region` labels in the pooled cluster table.
The four early surveys have five labels each and the two later ones
have 33 each. The early label for Abidjan covers urban clusters only.
The later district of Abidjan includes three rural clusters in each wave.

Count the labels within each survey wave before pooling. Keep the region
with the district because district names or codes can repeat. A survey may
leave `District` empty or omit it altogether.

```python
import lsms_library as ll

countries = ["CotedIvoire", "Albania", "Timor-Leste", "Azerbaijan", "India"]
x = ll.Feature("cluster_features")(countries)
by_wave = x.groupby(["country", "t"], observed=True).Region.nunique()
print(by_wave)
areas = x.groupby(
    ["country", "t", "Region", "District"], observed=True, dropna=False
).size()
```

`nunique()` counts distinct nonmissing labels. `dropna=False` keeps
rows with missing area fields in `areas`. For a selection without a
`District` column, leave it out of the grouping.

`District` is the first level below `Region` that is served. Its
administrative rank differs by country. It is a county in Liberia, a
woreda in EthiopiaRHS, a rayon in Azerbaijan, a state in Nigeria and a
province in Burkina Faso. When pooling countries, group it with `Region`. For
example, Azerbaijan's district codes 20 and 57 each occur in two economic
zones.

```python
districts = x.xs("Azerbaijan", level="country").groupby(
    ["t", "Region", "District"], observed=True, dropna=False
).size()
assert len(districts) == 70   # 68 codes, two of them in two zones
```

| Country and wave | Source for `cluster_features.Region` | What the groups mean |
|---|---|---|
| Côte d’Ivoire, 1985–86 through 1988–89 | CILSS weight files, `REGION` | Abidjan and Other Cities are urban. East Forest, West Forest and Savanna are rural. The five labels retain their numeric prefixes. |
| Côte d’Ivoire, 2018–19 and 2021–22 | EHCVM household cover, `s00q01` | 31 administrative regions and the autonomous districts of Abidjan and Yamoussoukro. All 33 have both urban and rural clusters. |
| Albania, 2002 and 2003 | `m0_q1a` in 2002, roster `STRATUM` in 2003 | 36 district codes in 2002. All 16 stratum codes in 2003 also occur as district codes in 2002. |
| Albania, 2004 and 2005 | The original 2002 sampling unit in 2004, `m0_stratum` in 2005 | 36 district names in 2004, even for households that moved. Four survey strata in 2005. |
| Timor-Leste, 2001 and 2007–08 | `region` in `WEIGHT.DTA` and `basicvars.dta`, respectively | C, E and W in 2001. R1 through R5 in 2007–08. The 300 cluster rows in each wave do not establish a link between the two regional classifications. |
| Azerbaijan, 1995 | `PP.dta`, `zone` | Eight economic zones. `District` holds 68 rayon codes from `raion`. Keep both fields. |
| India, 1997–98 | `PSULIST.DTA`, `state` | Two states. The cluster table supplies no urban or rural indicator. |

Counting nonmissing `Rural` values within each region and then counting
those groups includes regions with zero answers.
That gives India two groups in the pooled example even though both
groups lack `Rural` values. The India-only result can omit that column.
For Albania, counting across waves gives 76 strings and puts 194 district
rows and 449 stratum rows under the same 16 keys.

#### Choosing a market in Côte d’Ivoire

The [market index](country.md#adding-a-market-index) uses the same two
classifications for Côte d’Ivoire’s household sample. Inspect the market
labels by wave before comparing prices.

```python
households = ll.Feature("sample")(["CotedIvoire"], market="Region")
print(households.reset_index().groupby("t", observed=True).m.nunique())
```

The four CILSS waves have five markets each. Each EHCVM wave has 33,
including 36 rural household interviews in the Abidjan market. Repeated
cluster numbers across the two surveys do not establish continuity.

For household settlement type, use `sample.Rural`. One 2018–19 cluster
has 11 rural and one urban household answer. The cluster table returns
one observed row for that group, labelled Rural. Assigning it to every
household would change one answer. The household sample preserves both
strata. See [how the library chooses a row](country.md#harmonization-pipeline)
and the country’s `_/CONTENTS.org` for the survey sources.

### `strata` Is Not One Vocabulary

`Feature('sample')` pools a column that means different things in different
countries, and sometimes in different waves of one country. A region, a region
crossed with urban and rural, a survey's own design code and a district are all
served as `strata`, because that is what each survey's design or files offer:

| `strata` holds | Where | `served_strata.holds` |
|---|---|---|
| Region x milieu, a registered construction | Selected EHCVM waves of Senegal, Mali, Niger, Burkina Faso, Benin, Togo, Cote d'Ivoire and Guinea-Bissau. Both 2018-19 and 2021-22 are tagged in Benin and Guinea-Bissau. | `constructed` |
| Region x rural/urban, a registered construction | Ethiopia 2011–12 to 2021–22 and all twelve quarters of GhanaAHIES 2022–24 | `constructed` |
| Region | Côte d’Ivoire 1985–86 to 1988–89, GhanaLSS 1991–92 onward, GhanaSPS 2017–18, Guatemala 2000 and Serbia 2007 | `geographic-proxy` |
| Other recorded geography | Malawi 2010–11 serves district. GhanaSPS 2009–10 serves locality and ecological zone. South Africa 1993 serves province codes. | `geographic-proxy` |
| A producer stratum with a library label mapping | Malawi 2004–05, three of 30 labels changed | `remapped-label` |
| The file's own stratum, a label | Niger 2011–12 and 2014–15 (region x agro-ecological zone), Uganda 2005–06 to 2010–11, Tajikistan 2007 and 2009, India 1997–98, Iraq 2006–07, both Timor-Leste rounds and Serbia and Montenegro 2002 and 2003 | `native-label` |
| The file's own stratum, a code | Mali 2017–18, Iraq 2012 and Guyana 1992 | `native-code` |
| The file's own code, decoded by a library lookup | Burkina Faso 2014, to region x milieu labels (GH #1573); Nigeria 2023Q3 and 2024Q1, to the six geopolitical zones | `decoded-code` |
| Nothing | Mali 2014-15, GhanaSPS 2013–14, Tajikistan 1999 and 2003 | `absent` |

For GhanaLSS 1998–99 the residence codes in `sample.strata` and
`cluster_features.Region` follow the published regional counts.
Code 4 refers to Volta and 5 to Eastern. The birthplace question
in the same survey uses the reverse order. Read the two questions
with their own mappings.

These examples come from GH #812, #1575 and #1577. Check the source
of `strata` within each wave and sample component. Do not compare or
group on it across countries, and check before doing so across waves. Spelling
differs too: EHCVM labels retain local suffixes, including `Urbain` or `Urbano`
for urban and `Rural` for rural. Ethiopia appends `Urban` or `Rural` to the
region when the residence category is known. Where the
label is a registered construction, `df.attrs['derivations']` names those
countries, and `Country(c).derivations()` gives the rule and its evidence. Each
country's `_/CONTENTS.org` records what its `strata` holds.

#### Malawi’s retained panel and the 2010 sampling areas

Malawi’s 2024–25 sample combines two sources. The 12,888 IHS6 interviews
carry the district label in `strata`. On the IHS6 cover, a separate field
named `strata` matches the district code as text except at Dzaleka camp,
where all 386 interviews have `"999"` for district code `401`.

IHS6 includes the 815 interviews also in the panel refreshment sample.
The 1,948 retained panel interviews carry
the panel’s six original region and urban/rural classes in `strata`.
For the full panel, including the 815, use `ihps_strata` with `ihps_weight`.
One wave tag cannot describe both sources.

For retained interviews, `v` still identifies the 2010 enumeration area.
To compare its labels with the household’s current cover labels, join
only these interviews to the 2010 sample. The check on `v` requires one
distinct set of labels per original area.

```python
import lsms_library as ll

sample = ll.Country("Malawi").sample(waves=["2010-11", "2024-25"])
area = ["Region", "District", "Rural"]
base = sample.xs("2010-11", level="t")[["v", *area]].drop_duplicates()
assert base["v"].is_unique and len(base) == 768

current = sample.xs("2024-25", level="t")
retained = current.loc[current["SampleComponent"].eq("IHPS")]
paired = retained.join(base.set_index("v"), on="v", rsuffix="_2010", validate="many_to_one")
origin = paired[[f"{c}_2010" for c in area]].set_axis(area, axis=1)
assert len(paired) == 1_948 and paired["v"].nunique() == 51
assert origin.notna().all().all() and paired[area].notna().all().all()
changed = paired[area].ne(origin)
print(changed.sum().to_dict())
print(changed.any(axis=1).sum())
```

Region differs for 139 interviews, district for 455 and rural status for
314. Some differ on more than one label. The 532 interviews with any
difference do not give a count of moves or identify where a purchase
took place. This comparison leaves `market=` and `cluster_features`
unchanged. The latter covers only the 806 IHS6 areas in this wave.

#### Reading a wave’s stratum tag

Code can ask, wave by wave (GH #1577):

```python
rec = Country(c).sampling.get(wave)   # a plain dict: [wave] raises KeyError
holds = rec.strata_holds if rec is not None else None
```

The seven values in the table come from the wave's `served_strata` block
in `_/sampling.yml`. Each record has its own `source_type`, `confidence`
and `locator`. A `geographic-proxy` record identifies the geographic
`variable`. A single region can span several design strata. For example,
the last two GhanaLSS rounds return ten regions and the survey subdivides
each into rural and urban areas.

The form of the value can also differ. Cambodia 2019–20 returns province
labels. Pakistan 1991 returns province codes, with no province available
for 204 households. Keep these missing values when grouping households.
In EthiopiaRHS the column carries site or association codes. The file
under 1999 repeats the 1997 demographic fields for all 10,788 people.
Treat the 1999 sample as unverified for Round 5 membership
([GH #2565](https://github.com/ligon/LSMS_Library/issues/2565)).

In GhanaSPS 2009–10, `strata` carries the seven labels attached to
`loc7`. Six of those locality and ecological zone groups span several
regions. In 2017–18 the column gives the household's region. A single
cluster can contain households in different regions, so keep the
household key when using these labels.

A `remapped-label` record gives both the original `variable`
and a registry `derivation` for the labels the mapping changes. For example,
Malawi's 2004–05 district lookup omits “non-city” on 1,680 records.
The 9,600 other labels retain their wording. All 30 groups stay distinct.

```python
from lsms_library import Country

malawi = Country("Malawi")
record = malawi.sampling["2004-05"].served_strata
source = malawi.derivation_inputs(record["derivation"])
# Original numeric code and producer label for each changed household
source[["strata", "strata_label"]]
```

A `decoded-code` wave serves the
label a lookup in the library gives each recorded code; the record names the
code's `variable`, and its `locator` names the lookup (ruling R21 (a),
2026-12-11). `Country(c).sampling` holds only the waves a
country's file records, so use `.get(wave)`: a country with no `sampling.yml`,
and an uncurated wave of one that has it, are
absent from it. The same records ride on
`df.attrs['sampling']`, where an uncurated wave of a curated country appears as
an `unrecorded` placeholder. A `None` from `strata_holds` means there
is no single tag for the wave. Look for `served_strata_by_component`
before treating it as unrecorded. Check the
wave's own record instead of inferring its tag from the label. For example,
Burkina Faso 2014's labels look like the EHCVM waves' region x milieu labels
but are `decoded-code`, while the two Guinea-Bissau EHCVM waves carry a
`constructed` tag and name their registered derivation.

Malawi combines a cross-section (`IHS`) with a panel (`IHPS`) in
2016–17, 2019–20 and 2024–25. Use the source of each row to decide
what its `strata` value means.

```python
from lsms_library import Country

sample = Country("Malawi").sample(waves=["2024-25"])
record = sample.attrs["sampling"]["Malawi"]["2024-25"]
parts = record["served_strata_by_component"]
meaning = sample["SampleComponent"].map({k: v["holds"] for k, v in parts.items()})
```

The cross-section always carries a district in these three waves.
In the first two, panel households carry their 2013–14 survey
stratum by original sampling area. In 2024–25 the panel cover
records that stratum directly. The 815 interviews shared between
the two samples keep the cross-section district in `strata` and
the panel stratum in `ihps_strata`. Use `SampleComponent` to interpret
`strata`. For the full panel including those 815 interviews, use
`ihps_strata` with `ihps_weight`.

When editing `sampling.yml`, use either `served_strata` or a complete
`served_strata_by_component` map inside the existing wave entry.
Each component carries its own source, confidence and locator.
A repeated key is a configuration error,
including a repeated wave written once as a number and once as a quoted
string. The loader does not silently replace a `panel` or design record.

Read `strata` with `df.get('strata')` where a wave may serve nothing: for
Mali 2014-15, whether a one-wave `sample()` frame has the column at all
depends on what was built before it (absent on a cold call, all NA after an
all-wave call; identically on the v0.17.0 base).

### Area labels in the sampling record

In Albania every 2003 stratum code also occurs as a 2002 district
code. Both appear under `Region`. Check the wave's `geography` record
before combining labels. The same record is available on the country
and on frames returned by `Country` and `Feature`.

```python
from lsms_library import Country, Feature

albania = Country("Albania")
record = albania.sampling["2003"]
region = record.geography["cluster_features"]["Region"]
assert region["level"] == "stratum" and region["comparability"] == "changed"

rows = Feature("cluster_features")(["Albania", "CotedIvoire", "Azerbaijan"])
info = rows.attrs["sampling"]["Albania"]["2003"]["geography"]
assert info["cluster_features"]["Region"] == region
assert info["cluster_features"]["District"]["coverage"] == "absent"

areas = ["Region", "District"]
counts = rows.groupby(["country", "t", *areas], observed=True, dropna=False).size()
assert counts.sum() == len(rows)
```

These are counts of rows by reported label. In Azerbaijan, two
`District` codes occur in more than one economic zone. The record gives
`parents: [Region]` so that you can keep those zones separate. An empty
list means the label needs no additional grouping field within that
country and wave. If a required parent is unavailable, record
`parents: unknown` and name it in `note`. Keep missing parents in the
count. When labels still collide within a parent, document the collision
and avoid treating the count as a count of distinct places.

Each field has a `coverage` assessment before tables are combined.
`complete` and `partial` indicate that all or some observations carry
values. A `blank` column has no usable observations, even if the source
defines the concept. An `absent` column is unavailable for that wave.
Both may look empty in a pooled frame. A populated column may have
`level: unknown`, as with the unexplained letters in Timor-Leste in
2001. An omitted record means the field has no review here. For an
arbitrary frame, use `.get()` on the nested mappings and check
`attrs["sampling_resolution"]` for wave matching.

Read `meaning`, `source` and `note` along with `comparability`. The first
wave serving that field is `first`. A later wave can report
`same-definition`, `changed` or `unknown` relative to the previous wave
serving it. In Côte d’Ivoire, Abidjan was an urban category in 1988–89.
The 2018–19 autonomous district includes rural clusters. Uppercasing
the 2021–22 names preserves the later definition. Neither matching
names nor recurring cluster keys establish common boundaries.

For household markets, check the `sample` entry when the sample
supplies `Region` or `District`. Those values take precedence over
`cluster_features` for the ordinary household market lookup.
Cluster tables use their own labels. Tanzania's residence markets
have a separate source rule. A geography record describes the named
column independently of sample strata, point coordinates and panel
continuity.

To add an entry, put `geography` under the existing wave in
`_/sampling.yml`. Record both `Region` and `District` under
`cluster_features`, including absent columns. A survey's own name for
the level, such as county, woreda or rayon, goes in `level` and `meaning`.
The column itself is `District`. GhanaLSS also has a record for its
`Ecological_zone`.
Each field needs its own
`source_type`, `confidence` and `locator`. Give populated fields a
`level`, `meaning`, `source`, `parents` and `comparability`. Name the file
and variables in `source` and explain any change of definition in
`note`. Include the same definition on a blank field if the evidence
supports it.

### Source of a cluster location

Check the source of a point before using the survey wave to date it.
Uganda's 2005–06 cluster table draws its points from the 2009–10 file.
The year field in that copy says 2009. The day of measurement is unknown.

```python
from lsms_library import Country, Feature

wave = "2005-06"
uganda = Country("Uganda")
info = uganda.sampling[wave]["location"]
assert info["linkage"] == "borrowed" and info["source_wave"] == "2009-10"
assert info["source_period"] == "2009" and info["measurement_date"] == "unknown"

rows = uganda.cluster_features(waves=[wave])
assert rows.attrs["sampling"]["Uganda"][wave]["location"] == info
borrowed = rows["Derivation"].fillna("").str.split("+").map(
    lambda keys: info["derivation"] in keys
)
assert borrowed.sum() == 251

stack = Feature("cluster_features")(["Uganda", "Nigeria"])
visit = stack.attrs["sampling"]["Nigeria"]["2010Q3"]["location"]
assert visit["linkage"] == "shared" and visit["shared_with"] == "2011Q1"
```

The records cover Burkina Faso, Ethiopia, Malawi, Mali, Niger, Nigeria,
Tanzania and Uganda. A missing `location` block means the wave has no
curated record. The four values of `linkage` describe the source used by
`cluster_features`.

| Linkage | Interpretation |
|---|---|
| `same-wave` | The release for this wave supplies the point. An earlier point may have been published again. |
| `shared` | Two visits share a source file. `shared_with` gives the other visit. The membership of each cover can differ. |
| `borrowed` | Another wave supplies the point. Match `derivation` against the row's `Derivation` keys. For example, the Burkina Faso carry applies to eligible panel rows only. |
| `absent` | This wave serves no point in the cluster table. Administrative labels can still be present. |

For a wave with a point source, `source_wave` identifies the release wave
(the survey folder for paired visits). `source_period` records the span of
source timestamps as `YYYY-MM/YYYY-MM` where available. Otherwise it gives
the source year, the release's survey span, or `unknown`. Check the
`measurement_date` separately. It is `unknown` where the file does not date
the point and `varies` where timestamps differ across rows. For example,
the points borrowed in Burkina Faso's 2021–22 panel have timestamps from
September 2018 through August 2019. A repeated point cannot establish
that a household stayed in place.

The `concept` describes the assignment. An `enumeration-area` point
represents a survey area. A `baseline-area` point represents a panel's
area of origin. A `household-projection` uses household records to produce
one cluster result. Read the `note` for a `mixed` assignment and the
`locator` for the evidence. The record applies to the wave. Check both
components on each row before treating a point as available.

In [Tanzania](household-residence.md#tanzanias-district-names-across-waves),
Mbozi occurs under two regions in 2020–21 alone. Keep country, wave and
region with district when grouping clusters. The example distinguishes
the sampled place, current residence and a dated administrative map.

### Error Handling

A keyword the request itself gets wrong is refused before any country is
built, with the exception and message `Country(...).<table>` raises (GH
#1911). That covers a table-gated option passed to a table that does not take
it (`units=` on `shocks`, `basis=` off `food_expenditures`, `age_cuts=` off
`household_characteristics`, `volume_as_mass=False` off `food_prices` /
`food_quantities`, `period=` off the flow tables) and an invalid value of one
(`basis='bogus'`, an unknown `valuation=` rung, a non-string `labels=`). No
country can honour such a request, so it is not degraded into an empty frame.
The checks run in a fixed order: an unknown table name first (with a
suggestion), then these kwargs, then `currency=` and `numeraire=`, as in
`Country`. A keyword no table method takes at all (`foo=1`) is ignored with a
warning.

A table is monetary for every country once one of its columns is declared monetary.
`plot_features` became so with Niger's parcel values and rents, so its pooled frame has
a `currency` index level everywhere; `currency=None` leaves it out
([details](niger-parcels.md#they-add-a-currency-level-to-the-pooled-table)).
`numeraire=` converts only the columns declared monetary: raw answers served under their
question codes, such as Malawi's `ag_h10` or Burkina Faso's `s16bq09c`, stay in local
currency although the row carries the new label.

If the table has no declared monetary columns, `Feature` warns once per call
and leaves the result unchanged. For example, `Feature('labor')(numeraire='FX')`
leaves `Earnings` in each country's local currency. If a monetary table lacks
convertible columns in one country's data, the warning names that country
and its rows retain their original currency label. Both warnings use
`lsms_library.errors.NumeraireUnavailableWarning`.

Two values are not yet checked up front, because their rules live in the
transforms and run after each country's read: a `units=` mode the table does
not have (`units='bogus'`) and an `age_cuts=` tuple that is not strictly
increasing. Each still fails per country, as "Failed to load".

If a country's data fails to load, `Feature` emits a warning and continues
with the countries that succeeded:

```python
import warnings
with warnings.catch_warnings(record=True) as w:
    warnings.simplefilter("always")
    df = roster()
    # Inspect w for any per-country failures
```

`household_characteristics` and `food_expenditures` validate required provider
index levels before comparing country shapes. A provider missing a required
level is excluded with a warning; `df.attrs['index_unavailable']` records its
missing and required levels, returned index names, and row count. A present
level with null values is retained. The excluded frame remains available through
the Country API.

These requirements are declared separately under
`Index Info > required_index_levels`: `(t, v, i)` for household characteristics
and `(t, v, i, j)` for food expenditures. A requested `market` replaces required
`v` with `m`; monetary index/numeraire modes require `currency`. Ordinary
household characteristics may omit `m`, and legacy food expenditures may omit
`s`. Their existing shape selection and source detail are preserved: this does
not register a new canonical food-expenditure shape or combine incompatible
source shapes. Other tables keep their existing reduced-index contracts. If
every provider is excluded, Feature returns the existing empty assembly with
the exclusion record.

## Available Tables

Most tables declared in a country's `data_scheme.yml` can be used with
`Feature`. Common ones include:

| Table                        | Description                         |
|------------------------------|-------------------------------------|
| `household_roster`           | Demographics, kinship decomposition |
| `cluster_features`           | [Region, district and settlement labels by wave](#reading-region-and-district-by-wave) |
| `food_acquired`              | Food acquisition with units         |
| `food_expenditures`          | Derived food spending               |
| `shocks`                     | Household shocks and coping         |
| [`private_transfers`](private-transfers.md) | Cash receipts and Uganda's cash or goods questions |
| `individual_education`       | Educational attainment              |
| `labor`                      | Jobs, pay periods and hours         |

!!! note "Country-level-only tables are not `Feature` tables"

    `panel_ids` and `updated_ids` appear in `data_scheme` but have no
    cross-country assembly: `Feature('panel_ids')(['Malawi'])` returns an empty
    DataFrame rather than raising. They are graded `n/a` in the coverage matrix
    and are reached per country, as `Country(...).panel_ids`.

## Calling a transform on a pooled frame

Household ids, wave labels, units and prices are local to a country. `lsms_library.transformations`
treats a frame that has a `country` index level (or column) accordingly: the result for each country
is what a call on that country's own table gives. Reducers return `country` as their leading index
level (even on a one-country `Feature(...)(['Mali'])` slice), whereas row-aligned transforms
preserve the input frame's index unchanged while partitioning within each `country`.

```python
labour = ll.Feature('plot_labor')(['Ethiopia', 'Malawi', 'Nigeria'])
days = total_labor_days(labour)            # indexed (country, t, i)
days.xs('Malawi', level='country')         # Malawi's own totals
```

| On a frame of several countries | Functions |
|---|---|
| Each country on its own | the labour totals, `farm_size`, `nb_plots`, `yield_kg`, `harvest_kg`, `harvest_kg_factors`, `sold_kg_factors`, `nitrogen_kg`, `seed_kg`, `fertilizer_rate`, `gross_crop_revenue`, `crop_diversity`, `median_price_valuation`, `tlu`, `livestock_engaged`, `livestock_sales_value`, `roster_to_characteristics`, `dependency_ratio`, `rcsi`, `rcsi_phase`, `hdds`, `fcs`, `asset_index`, `anthropometry_zscores`, `food_acquired_valued`, `food_expenditures_from_acquired`, `food_kg_factors`, `food_quantities_from_acquired`, `food_prices_from_acquired` |
| Refused with a `ValueError` | `panel_attrition`, `farm_participation.disagreements`, `cluster_agreement.count_agreement`, `population_pyramid` (unless `by='country'` or `by=('country', [c1, c2])`), `lorenz_curve` (unless `by='country'`, or `pool_countries=True` on a single verified shared currency), `food_audit.valuation_support`, `food_audit.purchase_influence`, `prepare_demand_inputs`, `conversion_to_kgs` (unless `pool_countries=True`) |

- **Opt-in cross-country pooling (`pool_countries=True`).** By default (`pool_countries=False`),
  the cross-household estimators `food_kg_factors`, `food_acquired_valued`,
  `median_price_valuation`, and `asset_index` partition by `country`, while
  `conversion_to_kgs` and `lorenz_curve` refuse multi-country frames (unless
  `lorenz_curve` draws separate curves with `by='country'`). All six accept
  `pool_countries=True` when cross-country pooling is explicitly intended:
  - `conversion_to_kgs` and `food_kg_factors` cancel local currency within each `(country, t, ...)`
    baseline before pooling dimensionless `kg/unit` ratios across countries (`conversion_to_kgs`
    defaults to `index=['t', 'm', 'i']`, so pass `index=['t', 'i']` on food frames without a market
    level `m`; under `pool_countries=True`, `food_kg_factors` requires shared rather than
    `{country: ...}` `unit_kg`/`no_kg` declarations and emits whole-frame `attrs`).
  - `food_acquired_valued` and `median_price_valuation` keep household keys `(country, i)` and
    sub-national rungs (`v`, `District`, `Region`) scoped within each `country`, pooling only the top
    fallback rung across countries (callers must supply comparable monetary units, e.g. via `numeraire=`).
  - `asset_index` computes within-wave PCA across pooled `(country, t, i)` households after applying
    the per-country absent-`Quantity` and absent-`Value`/`value_col` ownership rule.

- **A table you pass beside the frame must say whose it is.** A price Series (`livestock_sales_value(price=)`)
  or a geography (`geo=`) needs a `country` index level when the frame holds several countries.
  The unit declarations of the food functions (`unit_kg=`, `no_kg=`) are given as
  `{country: declaration}`; a country left out has none, and a name with no rows in the frame
  brings an `UnmatchedCountryWarning`. Definitions (the `groups=` and `weights=`
  of the food scores) may be shared, or given as `{country: definition}`.
- **For the library's own food tables, use `Feature('food_quantities')` and `Feature('food_prices')`.**
  They pass each country's unit declarations; a direct call uses only those you give it.
- **Counts in `attrs`** from `food_quantities_from_acquired`, `food_prices_from_acquired`,
  `food_expenditures_from_acquired` and `nb_plots` are a plain record on a country's own
  table. On a frame with a `country` level, each country has a separate record.

  ```python
  one = ll.Country('Mali').food_acquired()
  food_quantities_from_acquired(one).attrs['kg_factor_sources']['metric']          # Mali's count
  food = ll.Feature('food_acquired')(['Mali', 'Niger'])
  food_quantities_from_acquired(food).attrs['kg_factor_sources']['Mali']['metric']  # the same count
  ```

  `sale_kg_check` keys its counts by country even on a country's own table. On a one-country
  slice of a pooled frame, `food_kg_factors` gives a plain record unless `unit_kg=` or
  `no_kg=` is keyed by country. Likewise, `food_acquired_valued` gives plain valuation counts
  on that slice unless `geo=` has a country level. Empty slices have no country to select
  from those declarations or geography tables.

  `median_price_valuation`, `sold_kg_factors`, `harvest_kg`, `harvest_kg_factors`, `yield_kg`, `nitrogen_kg`, `seed_kg`,
  `crop_diversity` and `tlu` count over the whole frame.
  Inside them, a count by wave is kept by country: `survey_kg_rows_by_wave` is
  `{country: {wave: n}}`, and so is every `by_wave`.
- **Two small differences from a country's own table.** Malawi's own `crop_production` calls the
  crop level `crop`, and `Feature` calls it `j`. `median_price_valuation(Country('Malawi').crop_production(), ['v'])`
  therefore raises until you rename the level. And `Feature` drops Niger's `visit`, which moved
  49 of 428,634 values when the two were compared.
- **A column one country lacks is empty in its rows.** `Feature` fills it with missing values, so a
  function that would raise for that country alone returns no rows for it, or missing values:
  `livestock_sales_value()` on Ethiopia and Malawi has no Ethiopian rows, because Ethiopia records no
  value per animal.
- **A bare slice is not a country's own table.** `frame.xs('Ethiopia', level='country')` loses the
  country's name, so a function cannot find Ethiopia's unit weights among those of all the
  countries in `attrs['unit_kg']`, warns, and uses none. `median_price_valuation` then gives another value
  for 30,480 of Ethiopia's 98,350 harvests; the pooled values are the right ones. Take the table
  from `ll.Country('Ethiopia')`, or put the name back:

  ```python
  one = frame.xs('Ethiopia', level='country')
  one.attrs = {**one.attrs, 'country': 'Ethiopia'}
  ```

  Do the same to use a refused function on one country.

`tests/test_pooled_country_transforms.py` classifies every public function of these modules.

### Where Guinea-Bissau's food conversions come from

The 2021–22 release rounds food quantities. Reports carrying
`Guinea-Bissau::food_acquired::s07b-quantities-rounded-to-even` keep their
released answers. The food ladder excludes them when estimating weights
from prices. A reported weight or stated conversion still takes priority.
For the remaining reports, the ladder can use 2018–19 prices.

```python
import lsms_library as ll

gb = ll.Country("Guinea-Bissau")
amounts = gb.food_quantities(units="kgs", waves=["2021-22"])
rounded = amounts.attrs["kg_factor_evidence"]["rounded"]
print(rounded["positive_reports"], rounded["direct"], rounded["borrowed_from"])
# 129384 11856 {'2018-19': 87904}
```

The counts describe input reports before grouping. `rows_excluded` and
`priced_rows_excluded` cover the full fit. `eligible_price_waves` lists
waves with eligible prices, including those that could fail a support
test. `direct`, `inferred` and `without_factor` partition the positive
rounded reports in the requested waves. `borrowed_from` counts inferred
conversions only when the prices could have come from just one other
wave in the same country. Such a conversion is an estimate. The remaining
29,624 positive reports keep their original units in `amounts`. To sum
kilograms, select `amounts.xs("kg", level="u")` first.

The same record accompanies `food_prices(units="kgvalue")` and the
single-country `Feature` results. A multi-country `Feature` of these
derived tables can lose `kg_factor_evidence` during concatenation. To
inspect each country's fit, call `Country` separately. For row-level
`KgFactorSource`, use `ll.transformations.food_kg_factors` on all waves
of `food_acquired` with the original `Derivation` column. The direct
transform uses only the declarations and waves you supply.

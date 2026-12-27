# Niger parcels, 2011-12 and 2014-15 (`plot_features`)

Niger's two ECVMA rounds visited each farm twice. `plot_features` has one row per
parcel of the **first** visit's list. These columns sit beside the areas and are NA in
2018-19 and 2021-22 (GH #2361, #2362, #2363).

```python
import lsms_library as ll

plots = ll.Country('Niger').plot_features(waves=['2011-12', '2014-15'])
used = plots[plots['RainySeasonUse'] == 'yes']
```

Each amount and area has a `...Status` column that says why it is or is not there:

| status | meaning | value |
|---|---|---|
| `recorded` | an answer | served |
| `zero` | a recorded 0 | 0 |
| `dont_know` | the questionnaire's "ne sait pas" code | NA |
| `missing_code` | the survey's missing code (all nines) | NA |
| `code_like` | looks like one of those codes, mistyped | NA |
| `filler_7`, `filler_1` | second-visit GPS only: 7 or 1 square metres, a filler | NA |
| `not_asked` | the questionnaire skips it for this parcel | NA |
| `blank` | asked, no answer | NA |
| `no_record` | no line in that section (2014-15) | NA |

## Use in the rainy season

`RainySeasonUse` is the first visit's answer to whether the household itself uses the
parcel in the rains. A parcel that was planted and failed is `yes`, so it separates a
failed parcel from an unused one. `RainySeasonArea` is the area the respondent says was
used, in hectares. It is reported, not measured. It is larger than the reported parcel
area on 758 parcels in 2011-12 and 899 in 2014-15 (of 5,721 and 4,688 with both), and is
served as recorded.

**`CurrentUse` does not mean the same thing in the two rounds.** In 2011-12 it asks about
the present rainy season or the dry season just past. In 2014-15 it asks about the
present rainy season only. Do not read a change between the rounds as a change in
farming; use `RainySeasonUse`. `NonUseReason` says why a parcel is not in current use.

| `CurrentUse` | `RainySeasonUse` | 2011-12 | 2014-15 |
|---|---|---|---|
| yes | no | 207 | 24 |
| no | yes | 0 | 43 |

In 2011-12 the 207 can be parcels farmed in the dry season only. In 2014-15 both questions
are about the same season, so the 24 and the 43 are contradictory answers. They are served
as recorded.

**Keep the timing of each answer.** Of the 295 parcels with `RainySeasonUse` = `no`
in 2011-12, 87 have a positive harvest. All 87 say `yes` in
`SecondVisitRainySeasonUse`. In 2014-15, 33 of the 300 first-visit `no` answers
have a positive harvest. At the second visit 28 say `yes`, four say `no` and one
has no linked answer. Filtering on first-visit use alone would exclude these harvests.

## Three amounts, not to be added

| column | question | asked of |
|---|---|---|
| `ParcelSalePrice` | what the parcel would sell for today | owners |
| `ParcelRentalValue` | what it would rent for over one campaign (12 months) | owners |
| `ParcelRentOrPledge` | the actual rent or pledge | renters and pledge-holders |

The first two are opinions, not transactions. The third mixes rents and pledges: use
`Tenure` to separate them (`rented_in` is a rent, `other_tenure` a pledge). In 2011-12 a
pledge that is partly repaid is entered as what is still owed. All are in
FCFA for the whole parcel. Many owners did not know: the sale price is missing for
28% of them in 2011-12 and 41% in 2014-15.

### They add a currency level to the pooled table

These are the first money columns `plot_features` has had, so the library now treats the
table as monetary **for every country**, not only Niger:

- `ll.Feature('plot_features')(...)` has a last index level `currency`, on every row
  of every country. Rows and values are the same. Code that names or counts the index
  levels has to allow for it.
- `ll.Feature('plot_features')(..., currency=None)` gives the index without it.
- `ll.Country(...).plot_features()` is unchanged. It now also accepts `currency=`, which it
  used to refuse.
- `numeraire=` on the pooled table used to be ignored. It now converts the three amounts,
  and an unknown name raises `ValueError`.

## The second visit

**The second visit's GPS area is mostly a copy of the first, so equal values confirm
nothing.** The second form tells the interviewer to copy the first visit's figure and to
fill it in only where it was blank. Do not count it as a second measurement.

| `SecondVisitGPSComparison` | 2011-12 | 2014-15 |
|---|---|---|
| `same` | 2,661 | 3,061 |
| `different` | 478 | 115 |
| `second_only` | 1,535 | 401 |
| `first_only` | 58 | 42 |
| `neither` | 1,929 | 1,175 |

`second_only` means a parcel on **both** lists has a positive GPS area only at
the second visit. `GPSMeasured` belongs to the first visit. The survey does not
record whether or how the second figure was measured. `Area` uses that figure
only on ten parcels (below).

`SecondVisitLink` describes the match from the first list to the second.
It can be `unique`, `ambiguous` (on two lines), `no_parcel` or `no_household`.
Only a unique match carries the other `SecondVisit...` answers, including
`SecondVisitGPSArea` in hectares and `SecondVisitGPSStatus`.

`NotMeasuredReason`, `DistanceFromHome` (km), `TransportMode` and `TravelMinutes` are
first-visit answers.

### Work and harvest outside the first list

The second list has one additional parcel key in 2011-12 and 140 in 2014-15.
These keys have no row in `plot_features`. To see how much activity this leaves
unmatched, we checked the two original second-visit lists (GH #2363).
Count each `(t, i, plot_id)` once per activity. Work requires at least one finite,
positive `PersonDays` in `plot_labor`. Harvest requires a finite, positive `Quantity`
in `crop_production`, excluding `Farm-level`. The last three columns describe
only keys missing from the first list.

| Wave | Activity | Positive keys | Missing from first | Once on second | Absent from both | Positive GPS on second |
|---|---|---:|---:|---:|---:|---:|
| 2011-12 | Work | 6,407 | 1 | 1 | 0 | 1 |
| 2011-12 | Harvest | 5,097 | 3 | 0 | 3 | 0 |
| 2014-15 | Work | 5,240 | 87 | 62 | 25 | 26 |
| 2014-15 | Harvest | 4,233 | 90 | 53 | 37 | 19 |

No key missing from the first list repeats on the second. In 2014-15, 54 of
the missing keys have both work and harvest. Of the 123 distinct keys, 55
are absent from both lists and 68 appear once on the second. Of those 68,
26 have a positive GPS area, 41 have zero and one has a filler decoded to NA.

**A new key does not establish a new parcel.** In 2014-15 the second form asks
whether the parcel was surveyed at the first visit (`AS01Q10A`). Of the 68,
55 say yes and 13 say no. The 13 include 12 work keys and 11 harvest keys,
with 10 in common. Only two have a positive GPS area. Interviewers were to
append new parcels. Ten of the 13 have a line number above the household's
last first-visit number, but so do 19 of the 55 that say yes. Among keys on
both lists, 266 unique matches say no in `SecondVisitSurveyedBefore`.
The 2011-12 form has no equivalent question. Keep unmatched activity
unassigned when joining to `plot_features`.

## Areas that look wrong

GPS and reported area differ more than 1,000 times on 11 parcels in each round (GH #2364).
No unit error explains a whole round. What the table does:

- A GPS reading of 1 square metre in 2011-12 is a filler. It is missing, and `Area` uses
  the farmer's report (three parcels).
- Ten parcels of 2011-12 have a first figure that is a slip. Their `Area` is the second
  visit's figure, and `Derivation` says so. `MeasuredArea` keeps the first figure,
  slip included, and `AreaCheck` is blank there: a check that reads `MeasuredArea` should
  leave these rows out by `Derivation`.
- `AreaCheck` flags 14 other parcels. Their values are as recorded.
- Two second-visit areas of 2014-15 are 9,999 square metres (households 100-5 and 176-3) and
  may be a filler. They are served, as 0.9999 hectares; `Area` does not use them.

| `AreaCheck` | meaning | 2011-12 | 2014-15 |
|---|---|---|---|
| `gps_suspect` | `MeasuredArea`, and so `Area`, looks wrong | 3 | 0 |
| `report_suspect` | `AreaSelfReported` looks wrong; says nothing for the GPS figure | 0 | 10 |
| `unclear` | both cannot be right, and the record does not say which is wrong | 0 | 1 |
| blank (NA) | not flagged. It does **not** mean the areas were checked | 6,661 | 5,623 |

Each case is listed in `lsms_library/countries/Niger/_/CONTENTS.org` (2026-12-23).

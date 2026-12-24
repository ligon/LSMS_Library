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

`second_only` is where the second visit adds something: a figure for a parcel that had
none. `GPSMeasured` belongs to the first visit and says nothing about it. The survey
does not record whether or how the second figure was measured. `Area` does not use it,
except on ten parcels (below).

`SecondVisitLink` says whether the parcel is on the second list: `unique`, `ambiguous`
(on two lines), `no_parcel` or `no_household`. The other `SecondVisit...` columns are
served only where it is `unique`. In 2014-15 the second list also has 140 parcels that
are not on the first; they are not in this table.

`NotMeasuredReason`, `DistanceFromHome` (km), `TransportMode` and `TravelMinutes` are
first-visit answers.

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

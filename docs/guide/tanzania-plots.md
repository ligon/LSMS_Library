# Tanzania plots, 2019-20 and 2020-21 (`plot_features`)

The 2020-21 interview started from the plots a household had listed in an earlier
interview, and asked of each one "Does the household still control this [PLOT]?" (the
label of `ag01_04`; this page says "holds"). A plot it had given up keeps its row in
`plot_features`, with no area. That is not a plot of area zero: it is a plot the household
no longer has. Three columns say which rows those are and how each plot was used
(GH #2427). They are filled on `long rains` rows only.

```python
import lsms_library as ll

plots = ll.Country('Tanzania').plot_features(waves=['2020-21'])
long_rains = plots.xs('long rains', level='season')
current = long_rains[long_rains['StillHeld'].ne(False).fillna(True)]
```

`current` drops the plots reported as given up. It keeps the plots where `StillHeld` is NA:
the 2,774 new in this interview, which were not asked, and one listed before that has no
answer. Do not filter on
`StillHeld == True`: that drops those 2,775 plots.

| column | question | rounds |
|---|---|---|
| `StillHeld` | whether the household still holds a plot it listed before (`ag01_04`) | 2020-21 |
| `NoLongerHeldReason` | why not (`ag01_11`) | 2020-21 |
| `SeasonUse` | how the plot was used in the long rains (`ag3a_03`) | 2019-20, 2020-21 |

The printed 2020-21 form we hold does not contain the questions about earlier plots, so
their wording here comes from the labels in the data.

## 2020-21: plots given up

| `StillHeld` | plots | without `Area` |
|---|---|---|
| True | 2,834 | 0 |
| False | 951 | 951 |
| NA, new in this interview | 2,774 | 6 |
| NA, listed before, no answer | 1 | 1 |

The reasons for the 951 are `taken` 303, `given_away` 208, `stopped_renting` 185 (the
label reads "STOPPED RENTING/SHARECROPPING"), `sold` 170, `abandoned` 71 and
`redistributed_by_village` 11; 3 have no reason. The survey does not say who took a plot.

`StillHeld` is the answer on the day of the interview (December 2020 to January 2022), not
for the season its row describes. The interview then skipped a plot given up, so these
plots have no crops, labour or inputs in 2020-21 because they were not asked about; one
could still have been farmed in the season and given up later. Their `Certificate` is NA.
Counting rows of `plot_features` as the farm's plots counts plots the household no longer
has. `transformations.nb_plots` leaves them out: 5,609 plots in 2020-21, not 6,560. In 100
households every listed plot was given up. They have no row in its result, like any
household that lists no plot. To give both a 0:

```python
from lsms_library.transformations import nb_plots

tanzania = ll.Country('Tanzania')
counts = nb_plots(tanzania.plot_features())
households = tanzania.sample().reorder_levels(['t', 'i']).index
with_zeros = counts.reindex(households, fill_value=0)
assert with_zeros['Nb_plots'].sum() == counts['Nb_plots'].sum()
```

`sample()` is indexed `(i, t)` and `nb_plots` `(t, i)`. pandas matches index levels by position,
so without `reorder_levels` every household gets 0 and there is no error.

## 2019-20: the same pattern, with no question behind it

This release does not ask whether an earlier plot is still held. Of its 2,305 plots, 270
come from an earlier list and have neither an area nor a use. That is the pattern of the
951 plots above, so it is likely that the households had given them up, but the survey does
not record it. `StillHeld` stays NA for them and nothing is derived.

## `Certificate`: NA is not "no"

`Certificate` False means the household answered that it has no certificate, or that the plot
is coded as not owned. NA means the release does not say. Besides the 951 plots given up:

| why the certificate is not known | 2019-20 | 2020-21 |
|---|---|---|
| how the plot was acquired is blank, and so are the title questions (long rains) | 275 | 10 |
| land allocated by the village council (long rains / short rains) | not affected | 187 / 33 |
| acquired in some "other" way (code 11), where the form skips the question, and one inherited plot without an answer (long rains / short rains) | 77 / 2 | 49 / 5 |

The 2020-21 form asks for the certificate of land allocated by the village council, but the
release has no answer to that question. It does have the answer about *other* documents: 48 of
the 220 rows name a purchase agreement, inheritance letter, letter of allocation or other
government document, 1 names official correspondence and 171 have none. That does not answer
the certificate question, so these rows are NA.

To compute the share of plots with a certificate, leave the NA rows out of the denominator, as
`mean()` does: 16.1% of 1,953 plots in the long rains of 2019-20, and 20.9% of 5,363 in 2020-21.

## `SeasonUse`

| answer | 2019-20 | 2020-21 |
|---|---|---|
| `cultivated` | 1,031 | 3,838 |
| `fallow` | 216 | 848 |
| `forest` | 23 | 150 |
| `rented_out` | 25 | 70 |
| `given_out` | 16 | 80 |
| `other` | 719 | 617 |
| NA | 275 | 957 |

`other` does not mean land outside the farm. The release has no text for it, but in 2020-21
households gave agricultural as the current use of 432 of the 617 `other` plots.

`Fallow` and the `rented_out` value of `Tenure` come from the same question: `Tenure` reads both
`rented_out` and `given_out` as `rented_out`, and `SeasonUse` keeps them apart.

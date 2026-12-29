# Prior-Art Ledger — plot_labor keys for the nine countries GH #2142 left

> Per-task ledger. Lane `sweep/plot-labor-keys-20261224`, base GitHub
> development `7cb0322d0`. Follows `sweep-plot-labor-keys-20261221.md` (Mali,
> Burkina Faso, Niger) and `labor-gate-20261220.md` (Tanzania, Uganda); their
> §3 and §4 hold here and are not copied. Ruled "at each country's next
> rebuild", so this branch goes in with the framework branch that rebuilds
> every country before the release, not on its own.

**Search tier used:** ripgrep+git floor (the gitnexus server did not connect).

## §1 Task, restated

`plot_labor.PersonDays` in Benin, Cote d'Ivoire, Guinea-Bissau, Senegal, Togo,
Malawi, Nigeria, Ethiopia and GhanaSPS is a construction with no `Derivation`
key. Stamp each row after the wave's collapse, register the keys, and add a
`plot_labor_inputs` reader per country. No `PersonDays`, row or index moves.
Nigeria 2023-24 belongs to GH #2005's branch, which uses the same names.

## §2 The issue's table, checked against the build code, variable labels and forms

The issue's table was written from reading. Two of its rows are wrong: family
labour in Malawi and in Nigeria 2010-11 to 2015-16 is weeks x days per week,
not workers x days. No head count enters. Corrected:

| country, waves | family | hired | other |
|---|---|---|---|
| Benin 2018-19, 2021-22; Cote d'Ivoire 2018-19; Guinea-Bissau 2018-19; Senegal 2018-19; Togo 2018, 2021-22 | member-day sum | workers x days | none served |
| Malawi, four waves | **weeks x days per week** | sum of man, woman and child days | same |
| Nigeria 2010-11, 2012-13, 2015-16 | **weeks x days per week** | workers x days | sum of man, woman and child days |
| Nigeria 2018-19 | member-day sum | workers x days | workers x days |
| Ethiopia, five waves, both visits | weeks x days per week | workers x days | workers x days |
| GhanaSPS, three waves | workers x days | workers x days | communal and other: workers x days; `self`: reported, no key |

The two code comments that said "days x #people" / "workers x days" of family
labour (Malawi, Nigeria) are corrected.

What the forms ask (questionnaires read for this ledger):

| country, wave | wording | against the build |
|---|---|---|
| Malawi, all four | "How many weeks did each household member work? During those weeks, approximately how many days did each household member work per week?"; hired "how many days did you hire men" | agrees |
| Nigeria 2010-11, 2012-13, 2015-16, family | "How many weeks did [NAME] ... work? ... how many days did [NAME] work per week?" | agrees |
| Nigeria 2010-11 to 2015-16, hired | "how many men did you hire", "how many days did you hire men to work on this plot" | does not say whether each man's or all men's |
| Nigeria 2018-19 | "On how many days has [NAME] worked"; "on how many days did a typical hired [PERSON] work" | agrees |
| Ethiopia, family | "How many weeks in total ... on average, how many days" (post-harvest 2021-22: labels only, no form held) | agrees |
| Ethiopia, hired and exchange | column headed "Number of days" in 2011-12, "Total number of days" from 2013-14 (post-harvest exchange: "Number of days" to 2018-19) | the later heading reads as a total |
| GhanaSPS 2009-10 | A290 in Part A p. 133 asks for days, average hours per day and average workers | S4AIX1 through S4AIX8 multiply days by average workers |
| GhanaSPS 2013-14 and 2017-18 | "how many days on average did each of ..." | multiplies workers by average days |
| EHCVM, all seven forms | "nombre de jours total effectué par chaque catégorie" (Guinea-Bissau: "número total de dias trabalhado por cada categoria") | conflicts, as in Mali, Niger and Burkina Faso (ruling G9 Q1, 2026-12-20) |

Among categories with positive worker counts and recorded days, days are
below the worker count in 22,385 of 62,090 Ethiopian cells and 3,252 of 8,183
Nigerian ones (1,039 of 2,630 in 2010-11, 1,007 of 2,598 in 2012-13 and 1,206
of 2,955 in 2015-16). Including zero counts, 78,474 Ethiopian cells report
both fields. EHCVM counts are in the entry.

## §3 Reuse decision

| quantity | decision | reason |
|---|---|---|
| member-day sum, workers x days | reuse the two entries, countries added | same operation |
| weeks x days per week | new entry `::plot_labor::weeks-times-days`, function `labor_days.weeks_times_days` | a different operation; "says so", as the task asks |
| a recorded worker count of 0 (Nigeria 2010-11 to 2015-16, Ethiopia) | reuse `::plot_labor::gate-zero`, new `labor_days.nobody_worked`, in a commit of its own | the Uganda ruling Q1 (b), 2026-12-20, by analogy: a count of 0 is the answer No. **The maintainer's choice**: revert that commit and the rows carry no key |
| EHCVM reader | new `labor_days.ehcvm_labor_inputs`, one call per country | the five modules differ only in file and household id |
| Ethiopia's column maps | moved from five wave scripts to `ethiopia.plot_labor_colmap` | the reader needs the same map |

## §4 Rows with no key, and why

| rows | count | why |
|---|---|---|
| GhanaSPS `self` | 28,815 | reported days, not a construction |
| Ethiopia family, 2011-12 to 2015-16 | 1,864 (470, 736, 658) | 1,765 have only member ids of 0 and 99 name a member without a complete weeks-and-days pair |
| Ethiopia hired and other, same waves | 108 (24, 78, 6) | served 0: a count without days, or days without a count |
| Nigeria family | 602 (2010-11 261, 2012-13 341) | served 0: 344 have a real member id (255, 89), 258 only ids of 0 (6, 252) |
| Nigeria hired, positive count, no days | 11 (1, 8, 2) | served 0 |
| Nigeria hired, days only where the count is blank | 19 (18, 1, 0) | served 0 |
| Senegal hired | 2 | `PersonDays` is NA |

A 0 where nothing was recorded is not a construction from an answer, so none of
these is keyed. Whether they should be served as missing is a question for the
maintainer (issue draft handed over, not posted).

## §5 Verification

Cold builds of base `7cb0322d0` and head `af3a2d315` in private data roots, one
process each (`scripts-plk2/dump.py`, `cmp.py`):

- With `Derivation` removed, `Country(C).plot_labor()` is frame-equal
  (`check_exact`) in all nine countries, 610,922 rows; so are
  `Feature('plot_labor')` over the nine and all 28 `plot_labor` parquets. A
  second, warm call equals the cold one.
- `tests/test_plot_labor_keys_rest.py`: the registered functions over
  `derivation_inputs` give every keyed row's days and key, and key no row that is
  not served, in all nine countries.
- Gate-zero rows: Nigeria 7,894 (287, 3,816, 3,791); Ethiopia 137,045 (hired
  74,521, other 62,524).
- EHCVM gates: in all seven files, no row whose gate 16A.32 to 42 is answered No
  has a day, worker or pay cell recorded (`scripts-plk2/claims.py`), so no gate
  key applies.
- Hashes: 211 of 583 table and 922 of 2,460 wave input hashes move, in these
  nine countries only; `build_transforms_fingerprint` 0 of 52;
  `framework_imports_fingerprint` 9 of 38.

GH #2005 (PR #2413) keys Nigeria 2023-24 and defines its own
`plot_labor_inputs`. Git merges the two definitions without a conflict and the
later one wins; `test_each_country_defines_one_reader_and_refuses_an_unknown_wave`
fails then. The reader must cover all five rounds.

## §6 Found on the way, not changed

- **Nigeria 2015-16 family days.** The builder reads four of the eight member
  slots of the harvest question (17,458 days in slots 5 to 8) and none of the
  separate question on work between planting and harvesting (548,092 days),
  beside 242,931 served. Hired and exchange work of that period (65,148 and
  3,349 days) is not read either. Evidence in the issue draft.
- In Nigeria 2010-11, 1,424 slots report over 7 days a week (up to 90).
  Seven lack a member id. The other 1,417 contribute 143,691 of 517,789
  family days, including 135 counted without weeks. Across all day values,
  the days-alone rule applies to 63 slots on 42 plots in 2010-11 (237 days)
  and 5 on 5 plots in 2012-13 (21 days), including answers of zero.
- Malawi's counts over 7 are 74 in 2010-11, 11 in 2013-14, 543 and 159 in
  2016-17, and 497 and 131 in 2019-20 (cross-section then panel). The 543
  cross-sectional slots in 2016-17 contribute 38,124 days.
- Ethiopia 2011-12 post-planting has 304 slots over 7, of which 295 pass the
  plot filter and 294 have a nonzero member id and recorded weeks. These
  contribute 9,832 days. Across both visits, 75 slots with member id 0 have
  positive weeks and days. The 74 retained slots contribute zero.
- Ethiopia 2013-14, post-planting: the days of member slot 7 are `pp_s3q27_ca` in
  the file and `pp_s3q27_ka` in the column map, so the slot is skipped (11 days
  on 3 plots).

## §7 Integration with Nigeria’s fifth round, 2026-12-25

Merge `716e5dc14` combines `15061c00a` and development
`dcbf4e6f6`, including #2413. The two Nigerian `plot_labor_inputs`
definitions in the automatic merge would have left only the W5 reader
callable. A single reader now accepts the survey year or post-harvest
quarter of each round. On a W5 request it retains the `source` level,
always `hired`. When all rounds are requested the answers share the
`(t, i, plot_id)` index used by the earlier wide files. The W5 answer
columns include the interview dates, so the test reproduces the short
windows as well as the products.

A fresh comparison against `dcbf4e6f6` covered all nine countries.
Each warm read matched the corresponding cold read. After setting aside
`Derivation`, all rows, indexes, columns, dtypes and values were exactly
equal in the nine country frames, the 614,356-row `Feature("plot_labor")`
and all 28 plot labor parquet frames. The existing W5 keys and the three
W5 input frames also matched exactly. Across these countries 582,935 rows
carry a key, including 579,501 newly keyed rows. The 31,421 rows without a
key are those in §4.

Nigeria has 62,821 rows. In the first four rounds, 15,507 rows use weeks
times days per week, 22,200 sum member or category days, 13,154 use workers
times days and 7,894 record that nobody was hired. The remaining 632 zeros
have no key. All 3,434 W5 hired plots carry the workers-times-days key,
totaling 50,136 person-days. Of these, 710 carry the short-window key as
well and total 8,549 person-days.
Family time remains weekly on 14,005 input rows and contributes no total.
No new survey rule was needed.

The data scheme comment corrected in `3fa721b14` changed no configuration
setting. A second fresh Nigeria build matched the keyed merge exactly.
The five pairs of year and quarter requests returned identical native
frames. All 42,059 answer rows survived in the combined reader with
their original values. W1 through W5 respectively supplied 5,352, 5,919,
5,916, 21,438 and 3,434 rows. On both development and the merge,
all nine country frames also matched their individual
Feature slices after removing only the extra constant index levels,
including the default currency level.

The 23 focused files first gave 1,175 passes and two skips for fewer than
three warm crop production and plot input caches. The plot labor assembly
test ran. The only failure was a memory kill while building Malawi’s
2019–20 food data for the household join test. This case passed alone
on disk and all 41 tests in the file passed on a separate cold disk
cache with 24 GB available. In all, 1,176 distinct cases passed and two
were skipped. All 23 Nigeria checks passed again after the comment edit.

## §8 Independent review of the keys and survey notes, 2026-12-25

In `d246fd7d7`, a zero gate requires a recorded zero, every other count
zero or missing, and all days missing. A negative count beside a zero
had wrongly qualified. Nigeria and Ethiopia also accept omitted worker
categories again when assigning keys, as their day builders already did.
This includes partial Ethiopian column maps. The day and wage formulas
are unchanged. Of 20 new cases run on `5c4ba764b`, 18 failed and two
controls passed. All 20 passed on `d246fd7d7`.

The independent source checks distinguish blocks in which every recorded
count is zero but some days are positive (10 Nigerian plots and 34 Ethiopian
blocks) from positive days directly paired with a zero count (9 categories
on 8 Nigerian plots and 57 categories on 53 Ethiopian blocks). The first
set can include days without a count. The second can include a category
on a line where other categories have positive counts. This distinction
explains why Nigeria has 47 days in the first set and 29 in the second.
The country notes and registry now distinguish those populations and
document GhanaSPS’s first-wave questionnaire and Malawi’s 2016-17
cross-section.

A separate synthetic Ethiopian family case omitted the member id column
entirely. Both time columns were present, so the day builder still used the
pair. The key now follows the builder on both visits. A recorded member id
of zero excludes the slot, and a missing week or day leaves no pair. The
current files supply the id columns. This change leaves the input reader,
its selection of triples, and the day calculation unchanged.

### Nullable member identifiers in Ethiopian family labour

A blank member identifier can accompany a complete pair of weeks and
days. For nullable pandas columns the old comparison with zero masked
both time values when the identifier was missing. This contradicted the
derivation key and the ordinary float64 calculation. Both the sum and
the key now exclude a slot only on an explicit zero.

At `36505fc13` all six new cases failed across the two visits and three
nullable types. Fourteen existing controls passed. The corrected version
passed all 122 tests in four files. The ten survey sources have ordinary
float64 identifiers across all 52 retained columns. All 79 complete time
pairs beside blank identifiers already entered the sum in those files.

The source replay also needs the same condition. At `610009366` the
builder returned eight person-days for two weeks of four days but the
input reader still returned zero weeks for a nullable blank id. The
reader, builder and key now use one zero-id check. Each regression
also checks the weeks returned by the registered reader. All six of
those assertions failed before the correction and passed afterwards
in the same 122 tests.

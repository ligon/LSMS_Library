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
| GhanaSPS | "how many days on average did each of ..." | agrees |
| EHCVM, all seven forms | "nombre de jours total effectué par chaque catégorie" (Guinea-Bissau: "número total de dias trabalhado por cada categoria") | conflicts, as in Mali, Niger and Burkina Faso (ruling G9 Q1, 2026-12-20) |

The days cell is below the worker count, which a total cannot be, on 22,385 of
62,090 Ethiopian cells and 3,252 of 8,183 Nigerian ones (2010-11 1,039 of
2,630; 2012-13 1,007 of 2,598; 2015-16 1,206 of 2,955). EHCVM counts are in
the entry.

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
| Ethiopia family, 2011-12 to 2015-16 | 1,864 (470, 736, 658) | served 0: 1,765 have only member ids of 0, 99 a real id without weeks and days |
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
- Nigeria 2010-11: more than 7 days a week in 1,424 member slots (up to 90),
  143,556 of the wave's 517,789 family days. Malawi: 74, 11, 159, 497 and 131
  cells by file; Ethiopia 2011-12: 304.
- Ethiopia 2011-12: 75 member slots with a member id of 0 have weeks and days,
  and add nothing.
- Ethiopia 2013-14, post-planting: the days of member slot 7 are `pp_s3q27_ca` in
  the file and `pp_s3q27_ka` in the column map, so the slot is skipped (11 days
  on 3 plots).

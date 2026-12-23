# Prior-Art Ledger: Tanzania short-rains year (issue 2284)

§1-§6 are the options paper as it was put to the maintainer.  Ruled 2026-12-23: option (a),
"yes, build season_year on both Tanzania tables".  §7 is the build and corrects §6.

**Search tier used:** ripgrep + git (GitNexus not available on Savio).

## §1 Task
Ruling 29 (@ligon, 2026-12-22): serve the short-rains year the household recorded in
2008-09, 2010-11, 2012-13 and both 2014-15 samples, with no doubt marker; blank in
2019-20 and 2020-21; blank for a household whose answers conflict.  The ruling does not
say where.  The brief: choose the place by precedent; if nothing fits, write options.
Base `1ab8d3a92`.  No code, config or served value changes here.

## §2 Does a table or column already fit?  No.

| candidate | where | why it does not fit |
|---|---|---|
| `crop_production.harvest_year` | `data_info.yml`, Uganda | Defined as the calendar year the harvest ENDED.  A short season named 2008 is harvested into 2009.  Tanzania records no harvest year. |
| `crop_production.planting_month` | `data_info.yml` | Some countries hold `YYYY-MM` here (Nigeria).  It is the month a crop was planted, which Tanzania does not serve this way, and it would put a season's year in a month. |
| `shocks.Year` / `Years` | `data_info.yml` | The year of a shock. |
| `season` index level | `data_info.yml`; Tanzania `plot_features`, `crop_production` | Holds the season's name.  Putting `short rains 2008` in it breaks every `season == 'short rains'` filter and the join of the two tables with each other. |
| `farm_participation.Season` | `data_info.yml`; Burkina Faso, Malawi, Mali | The nearest precedent: "the household's recorded season" (Malawi X02 / X04).  Tanzania is not wired.  In 2012-13 and the 2014-15 Refresh the design has no short-rains row to hold it: `ag2a_12` asks about plots "in addition to the plots above" and is excluded (`SkunkWorks/farm_participation.org`).  It could later hold the year for 2008-09, 2010-11 and Extended only. |
| `sampling.yml`, `population.yml` | one record per wave | The answer is the household's, so one value per wave cannot state it. |

The two precedents give the form, not the name: a lower-case optional column beside
`season` (`harvest_year` beside `harvest_month`), served as recorded.

## §3 The ruling's numbers, reproduced
Raw files at `1ab8d3a92` (n0226, 2026-12-23), equal to the figures put to the
maintainer in `.coder/ledger/sweep-agw-small-20261222.md` §6 Q1.

| sample | earlier / later year | households naming each | filter against 3A | filter against 3B | 3A against 3B | more than one code in 3A | crop households (4B) with a code |
|---|---|---|---|---|---|---|---|
| 2008-09 | 2007 / 2008 | 1,214 / 1,078 | no filter | no filter | 2 of 50 | 4 of 2,283 | 720 of 724 |
| 2010-11 | 2009 / 2010 | 2,384 / 384 | 23 of 2,627 | 1 of 28 | 0 of 23 | 2 of 2,629 | 681 of 681 |
| 2012-13 | 2011 / 2012 | 2,094 / 1,237 | 26 of 3,209 | 0 of 22 | 0 of 12 | 2 of 3,300 | 785 of 785 |
| 2014-15 Refresh | 2013 / 2014 | 1,452 / 645 | 13 of 2,089 | 1 of 14 | 1 of 12 | 0 of 2,089 | 504 of 504 |
| 2014-15 Extended | 2013 / 2014 | 473 / 154 | 4 of 622 | 0 of 5 | 0 of 4 | 0 of 622 | 138 of 138 |
| 2019-20 | not served | 8 / 1,067 | | | | | |
| 2020-21 | not served | 971 / 1,856 | | | | | |

"a of b" is households that disagree, of households with both answers.  "Naming each"
takes the filter answer, then 3A, then 3B; households in conflict are still in it.

Served short-rains rows a year could date, before conflicts are blanked (cold build):

| wave | `crop_production` rows (households) | `plot_features` rows (households) |
|---|---|---|
| 2008-09 | 2,078 (724) | 1,407 (797) |
| 2010-11 | 1,920 (681) | 1,408 (770) |
| 2012-13 | 2,368 (785) | 1,692 (957) |
| 2014-15 | 1,732 (642) | 2,074 (1,234) |
| total | 8,098 | 6,581 |

2019-20 (302 and 215 rows) and 2020-21 (1,198 and 845) stay blank.

## §4 Options for the place and the name

- **(a) An optional integer column `season_year` on `crop_production` and
  `plot_features`.  Recommended.**  On `short rains` rows it is the year the household
  recorded; NA in 2019-20 and 2020-21, on a conflict, and with no answer.  A user dates
  a harvest without a join.  The column text says "as recorded, not verified".
  Cost: a new name in the shared schema; the Tanzania scripts of both tables; the pinned
  digests of both in `Tanzania/_/data_scheme.yml` (`Independent Wave Leaves`); Tanzania
  rebuilds.  Rows, index and existing columns should not move.
- **(b) The same column on `crop_production` only.**  Half the script work, and
  `plot_features` joins to it on plot and season.  But only households with a crop
  record are dated: 797 have a short-rains plot row in 2008-09 against 724 with a crop
  row, 1,234 against 642 in 2014-15.
- **(c) A household table, one row per household and wave.**  One place, no repetition.
  It adds a table for one value, in one country.
- **(d) `farm_participation.Season` when Tanzania is wired there.**  No new name, but it
  cannot hold 2012-13 or the 2014-15 Refresh, which are two of the five samples ruled on.

With (a), two smaller questions:

1. **Long-rains rows.**  Ruling 29 covers the short rains only.  The form itself names the
   long-rains year in every sample, so the column could hold it there.  Recommendation:
   leave long rains NA for now and say so in the column text; filling it is a second
   ruling, because it is the form's year and not an answer.
2. **The name.**  `season_year` follows `season` and `harvest_year`.  The earlier draft's
   `SeasonYear` follows no column of these two tables.

## §5 If (a) is ruled
One helper reads the filter answer (where the round ships it), 3A and 3B, and
returns the year when all of a household's answers agree, else NA.  Both tables call it.
Tests: a conflicting household is NA; a second code within 3A is NA; 2019-20 and 2020-21
are wholly NA; `long rains` and `annual` are NA; every other column is frame-equal to base.

## §6 Not verified
- How many of the 8,098 and 6,581 rows belong to conflicting households.  The conflict
  counts are over all households in the raw files, not only those with a short-rains row.
- Why the 4 crop households of 2008-09 have no code.

## §7 The build (base `23ac02291`)
**Rule.**  `tanzania_nps_plots.season_years` pools a release's answers per household (filter
member where released, 3A, 3B, every plot line) and gives the year only where all agree.
`add_season_year` fills short-rains rows only.  Both 2008-15 builders call
`read_season_years` per release, so Refresh and Extended never share answers.  An answer
that is not code 1 or 2, or a release with no answer, stops the build.
`tanzania_nps_crops` imports the same functions.  The 2019-20 and 2020-21 scripts are
untouched: their column is NA through the shared `COLUMNS`.

**Prior art reused.**  `RoundSource`, `Member`, `_read` (pinned md5), the sealed-manifest check,
the round-3 key correction, all from issue 2097.  `harvest_year` (issue 2230) for the declaration.

**Registry.**  A filled value is the household's own answer, copied to its rows, and is not
registered.  The conflict blanks are (PR review, suggestion 1): one `rows: 0` entry per table,
`season-year-conflict-withheld`, which leaves the `Derivation` column alone.

**Tests.**  At `9d46757b2`: 84 passed in the six Tanzania files of both tables (served tier included), 7,628
passed in the 254 other test files that name Tanzania or `data_info.yml` (no S3 tier).  A
first run of 119 files at `2526b8188` had 13 failures, all fixtures of the two issue-1831 Tanzania publication
files that list the columns; they now carry `season_year`.  13 mutants, all killed without S3.

**Measured** (cold, n0022 and n0206, 2026-12-23, head `565e7c4e3`; later library edits are a docstring
line and `CONTENTS.org`).
- 26 tables of Tanzania, base against head: 24 frame-equal, and `crop_production` (89,177 rows) and
  `plot_features` (40,753) frame-equal once `season_year` is dropped.
- Filled: 8,054 of 8,098 and 6,548 of 6,581 short-rains rows.  Blank on a conflict: 44 rows
  and 33 rows.  By sample: `CONTENTS.org`.  No row is blank for want of an answer.
- An independent recount from the raw files (no builder code) agrees on every row.
- Hashes: the canonical `data_info.yml` edit alone moves 0 of 575 tables, 0 of 2,411 waves, 0 of 48
  build fingerprints.  The branch moves 27 tables and 162 waves, all Tanzania, because
  every `_/*.py` and `data_scheme.yml` of a country is in each of its hashes.
- Warnings: the same count base and head, cold and warm, for all waves, 2019-20,
  2020-21 and 2008-09; none names `season_year`.  `LSMS_READ_STRICT=1` passes for the two blank waves.

**Correction to §6.**  The 4 crop households of 2008-09 do have answers: their 3A plots give both
codes.  They are conflicts, and so is a fifth crop household whose 3A and 3B differ.

**After review (code at `d349b03e0`, against the approved `3a3c8964d`).**
- `inputs_season_year_conflict(wave)` returns 239 answers of 77 households.  Those with a
  short-rains row are exactly the blank ones: 23 in `crop_production`, 24 in `plot_features`.
- 26 Tanzania tables, cold: values equal; `attrs['derivations']` gains the new key at 0 rows on
  the two tables, no other attr moves.  Hashes against `23ac02291`: 27 of 575 tables, 162 of
  2,411 waves, all Tanzania; 0 of 48 build fingerprints.
- `ag09_8b` (round 3 `FILTERS.dta`): 30 households, equal to `ag2a_11` and to 3A for all 30.
- An unknown or fractional code, a label, and a release with no answers stop the build
  with the file and the variable named.

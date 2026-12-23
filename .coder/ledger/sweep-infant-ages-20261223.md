# Prior-Art Ledger — babies born in the year of the visit are 0; working_age uses the roster's age

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
Ruling 31(a), @ligon 2026-12-22: a person whose birth year equals the household's real interview year, and for whom nothing better is known, is
served age 0. 31(b), the interview year for everyone, is not decided, so nobody else's age may move. In the same pull request, ten EHCVM waves'
`working_age` takes the roster's age, as Niger 2021-22 does since #2309, so that each country rebuilds once.

## §2 What the definitions say
- `age_handler` returns a birth date after the visit as a negative age, and the wave hooks turned that into a missing age. With no day or
  month it puts the birth on 15 June, which is after a spring visit.
- `working_age` is Age >= 6 (Niger `CONTENTS.org`, #1927). The threshold does not move.
- Uganda `CONTENTS.org`, "What each household cover's date is the date of": AGSEC1 dates the agricultural contacts, "keep them apart".

## §3 Existing machinery
| symbol | where | use |
|---|---|---|
| `infant_age` | `local_tools.py` | new, the one statement of the rule; not a build transform, moves no hash by itself |
| `roster_age` | each wave's `mapping.py` | the pattern of #2309, called by the roster hook and by `people_last7days.py` |
| `age_handler` | `local_tools.py` | unchanged |

Placement, measured by hash probe over 575 country and 2,411 wave tables:

| | country tables | wave tables | countries |
|---|---|---|---|
| edit `age_handler` | 278 | 910 | 11 (these nine, Ethiopia, Nigeria) |
| as built, both items | 227 | 482 | 9 |

0 of 48 build and 0 of 38 import fingerprints move as built.

## §4 Measurements
Cold, one private root per arm: development `1ab8d3a92` against `1f7d8bd2b`. Later commits change tests, documents and `data_scheme.yml`
comments only, and drop two unused imports.

- All 221 tables of the nine countries. Besides `household_roster`, `household_characteristics` and `people_last7days`, every one is frame-equal.
- `household_roster`: same rows in the same order. The only change is missing to 0 in `Age`, for 396 people: Niger 92 + 1, Senegal 82, Burkina 41 + 38,
  Mali 51 + 16, Benin 24 + 2, Cote d'Ivoire 21, Guinea-Bissau 14 + 2, Uganda 1 (2011-12) + 9 (2013-14), Togo 2 (2021-22).
- `household_characteristics`: same rows; 396 more people counted, in `F 00-03`, `M 00-03` and `log HSize`.
- `working_age`, False to True / True to False: Benin 361/63 and 556/11, Burkina 247/108, Cote d'Ivoire 423/79 and 749/48, Guinea-Bissau 249/67,
  Niger 2018-19 109/23, Senegal 195/89, Togo 159/72 and 157/32. Total 3,797. Two people (Niger 2018-19, Cote d'Ivoire 2021-22) go from a flag to
  missing, because the roster has no age for them. After the change the flag agrees with the served age for every person in these waves.
- Rows gained in `people_last7days`: Cote d'Ivoire 499, Senegal 391, Burkina 280, Guinea-Bissau 270, Niger 258 + 1; 1,699. All are under one, all
  flags False, no work answer. None lost.
- `LSMS_BUILD_BACKEND=make`, cold: `household_roster` and `people_last7days` equal the default build in all nine countries (18 tables).
- Staleness: a root built by development, read with this code (Benin, Togo, Niger, Uganda), is rebuilt and equals the cold build.
- Mutants of the script tests: ignoring the visit date and ignoring the day of birth each fail for every one of the eleven scripts. Using the
  Uganda visit year for everybody, no baby rule, overwriting a known age, and the old scripts each fail too.

## §5 The 423 of the ruling
The count put to the maintainer had 39 for Uganda 2013-14: everyone without an age born in 2014. Read with each household's own interview year (GSEC1 `year`),
9 fit. The other 30 are in households dated October to December 2013. 29 are "New born" in `h2q6`; AGSEC1 `year_v2` is 2014 for 21 and blank or
absent for 9. They were left missing until the maintainer ruled on them (0, 2026-12-23; below). Three people the earlier count did not have are added: Togo 2021-22 2,
Uganda 2011-12 1. 423 - 30 + 3 = 396,
and 426 with the 30.

Uganda's other waves with a birth date were traced in the raw files (no stated age, born in GSEC1's year): 2009-10, 2010-11, 2015-16, 2018-19 and
2019-20 have none. 2005-06 records a birth date for 16,436 of 16,759 people, which its configuration does not read; all 16,759 state an age.

Not changed, noted: `age_handler` rounds up a person a day or two short of a birthday.

**The 30 (ruled @ligon 2026-12-23).** Served 0 by a rule in `2013-14/_/mapping.py`, not in `infant_age`, whose meaning (born in the visit's year) does
not fit them. Registered as `Uganda::household_roster::age-joined-after-interview` and stamped on the 30 rows: the fit rule asks for a key on a
construction that is not the survey's answer, and this one rests on when fieldwork ended. The column was already in Uganda's roster
(`age-99-unknown`), so nothing is added to the table.

Measured again, cold, development `48f00fa28` against `082d99418` (later commits change words, tests and the baseline):
- `household_roster`: same rows; missing to 0 in `Age` for 426 people, Uganda 1 + 39, the other eight countries as in §4. `Derivation` changes on 30 rows.
- `household_characteristics`: same rows, 426 more people counted.
- Every other Uganda table is frame-equal. `people_last7days` gains the same 1,699 rows as in §4.
- Hashes: 227 of 575 country tables and 482 of 2,411 wave tables, the same nine countries; 0 of 48 build and 0 of 38 import fingerprints.
- `check_uganda_invariance.py --complete`: development 65 of 65; here only `var/household_roster.parquet` differed, in its content hash only, and is pinned again.
- With #2331 (`7e6c8cfab`) merged, 67 of 67 baseline entries match; with #2328 (`b5dd306b0`), 65 of 65. Each in a scratch clone, Uganda built cold.
- `LSMS_BUILD_BACKEND=make`: Uganda's roster and `household_characteristics` equal the default build.
- Every other wave, raw files: nobody without an age was born in or after the year of the visit, except the 2011-12 baby already counted.
- 257 tests pass (this file, the derivations, Uganda's ages and the baseline checker); 65 skipped are the baseline's entries under pytest, compared by `--complete` instead.
- Mutants, each failing a test: no age condition, no interview-year condition, born in 2014 or later, no key.

## §6 Pull request body

**A baby born in the year of the household's interview now has age 0 instead of no age, and `working_age` uses the age the roster serves.** Ruling 31(a), and the ruling of 2026-12-23 on 30 Uganda babies.

**1. Babies: 426 people in nine countries**

| country | babies |
|---|---|
| Niger | 93 |
| Senegal | 82 |
| Burkina Faso | 79 |
| Mali | 67 |
| Uganda | 40 |
| Benin | 26 |
| Cote d'Ivoire | 21 |
| Guinea-Bissau | 16 |
| Togo | 2 |

- In a cold build of all nine countries, no other age changes and no roster row is added or lost. The babies now count in
  `household_characteristics`, whose household sizes add up to 426 more people.
- Uganda had no interview date in this step. It now reads the household's interview year in 2011-12 and 2013-14, for babies only.
- `tests/fixtures/uganda_baseline.json`: the `household_roster` entry is pinned again. The other 64 entries match unchanged.

**2. `working_age`: 3,797 people in ten waves**
- The other EHCVM waves used the survey's nominal year minus the birth year. They now call the function the roster calls, as Niger 2021-22 does.
- No answer about work changes. Two people go from a flag to missing, because the roster has no age for them.
- 1,699 people under one gain a row in `people_last7days`, with `working_age` False and no work answers. They were left out only because the table did
  not know their age.

**3. Ruled 2026-12-23: 30 of Uganda's 40 babies have a rule of their own.** They were born in 2014 in households whose recorded interview was in late 2013, so they joined the roster at a later visit. *The date of that visit is not recorded.*
- The rule applies to 2013-14 only. All three must hold: no age by any other route, born in 2014, household interviewed in 2013.
- *Evidence that they were under one:* 29 of the 30 are marked "New born" (the other is blank), the agriculture questionnaire records a 2014 visit for 21, and the last interview was in October 2014.
- *Nobody else fits.* The two other conditions (born in 2014, interviewed in 2013) pick out exactly these 30 in the raw file. Four people in this wave still have no age; their birth years are 201 (two), 31 and 1892.
- These 30 zeros are inferred from the end of fieldwork, so they are a registered derivation, `Uganda::household_roster::age-joined-after-interview`, and carry its key. Uganda's roster already has a `Derivation` column, so no column is added.

**To confirm:** the other 396 zeros carry no `Derivation` key, like every other age worked out from a birth date in these countries.

**Merging with #2331 and #2328:** both also change that baseline file, in other entries. Each was merged with this branch in a scratch copy: no conflict, Uganda built cold, and every baseline entry matches (67 with #2331, 65 with #2328). Whichever lands second pins nothing again.

**What rebuilds:** 227 of 575 country tables and 482 of 2,411 wave tables, in these nine countries only. Changing the shared `age_handler` would have
rebuilt 278 and 910, and Ethiopia and Nigeria as well. The rule is one small function, so no logic is repeated.

**Not changed:** `age_handler` still rounds up a person who is a day or two short of a birthday. Uganda's and Mali's `working_age` use the stated age
and are as before.

**Left over from the review of #2309:** the ledger sentence about running `make` by hand is gone, the docstring in `niger.py` is corrected, and all eleven
scripts now have tests that fail if the visit date or the day of birth is ignored.

**Tests:** `tests/test_infant_ages.py` (new). The roster and the labour table are the same from the default and the `make` build. Caches built before
this change are rebuilt.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

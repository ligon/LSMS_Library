# Prior-Art Ledger — roster ages that arrive as text

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
A value label on an ordinary age, or on the birth month an age is computed from, arrives from `get_dataframe` as text. The
numeric cast makes it missing without a warning, and `household_characteristics` then leaves the person out. Fix it in
Niger 2021-22, Niger 2011-12, Cambodia 2019-20 and Timor-Leste 2007-08. Also make Cambodia's `individual_education` hook
refuse an unknown attendance answer (review of #2306). Babies whose birth year is the interview year with no usable birth date
(group C) and the shared `age_handler` are out of scope: they await a ruling (§6).

## §2 Existing machinery
| symbol | where | reuse |
|---|---|---|
| inline `mapping:` on `Age` | Niger 2014-15 `data_info.yml` (#2073) | same shape for the three labelled ages |
| month label to number | `Benin/2021-22/_/mapping.py::_MONTH`, Niger 2018-19 `Age` | same map; other text raises here instead of being lost |
| `parse_datetime` | `lsms_library/datetime_parse.py` | not used: its fingerprint is scoped to `interview_date` (`CALENDAR_TABLES`) |
| `age_handler` | `lsms_library/local_tools.py` | called as before, not edited |

## §3 Niger 2021-22, person by person
Source: `s01_me_ner2021.dta`, 44,080 lines. 5,330 are blank, 5,589 state an age, 33,161 have only a birth date. All 33,161 dates are
complete and valid. The visit date is known for every household. "Exact" is the completed age on the visit date.

| change in completed years, birth-date people | people | why |
|---|---|---|
| one year more, now exact | 13,631 | interviewed in 2022, birthday already past |
| one year more, was exact | 242 | one or two days short of a birthday; `age_handler` rounds up (days / 365.25, two decimals) |
| one year less, now exact | 173 | interviewed in 2021, born in November or December, birthday still to come |
| same year, exact | 18,793 | only the fraction of a year is new |
| same year, one too high before and after | 14 | same rounding |
| gain an age | 306 | born in 2022, before the visit: all under one year |
| gain an age | 1 | born in 2022, dated one day after the visit; rounds to 0. Group C, served 0 by luck |
| still no age | 1 | born in 2022, stand-in date 15 June, visited on 11 June: group C |
| **total** | **33,161** | nobody moves by more than one year; no one loses an age |

The 5,589 stated ages do not move at all.

An earlier survey note gave 13,915 too young, 161 too old, 306 gained and 2 left without an age. It read days / 365.25 without rounding and moved
birth days 29 to 31 to the 15th. The table above uses calendar birthdays and the served values, and replaces it.

Against the producer's `age` in `ehcvm_individu_ner2021.dta`:
| | before | after |
|---|---|---|
| people compared | 38,442 | 38,749 |
| same completed age | 62.1% | 98.5% |
| one year younger than the producer | 14,422 | 580 |
| one year older | 156 | 14 |
| sum over single years of the absolute difference in counts | 3,258 | 235 |

The 580: the producer is one year above the exact age for all of them. The 14 are the rounding. Of the 594, 346 have their birthday in
the month of the visit.

| age | before | after | producer |
|---|---|---|---|
| 0 | 1,073 | 1,075 | 1,080 |
| 1 | 1,025 | 981 | 985 |
| 2 | 1,182 | 1,094 | 1,088 |
| 3 | 1,458 | 1,413 | 1,411 |
| 4 | 1,453 | 1,411 | 1,411 |
| 5 | 1,558 | 1,542 | 1,542 |
| 6 | 1,562 | 1,561 | 1,561 |
| 7 | 1,614 | 1,638 | 1,635 |
| 8 | 1,287 | 1,412 | 1,410 |
| 9 | 1,459 | 1,302 | 1,303 |
| 10 | 1,369 | 1,515 | 1,519 |
| 11 | 1,177 | 1,145 | 1,141 |
| 12 | 1,214 | 1,245 | 1,245 |

The producer's age is not independent evidence about the birth dates: it is computed from the same answers. It shows that the
library now reads them as the producer does. **16,937 of the 33,160 dates are exactly 15 June**, a stand-in for an unknown day and month, so
about half of these ages can still be a year off.

`household_characteristics`, 2021-22: 1,433 of 6,566 households change. Among people counted before and after, 1,554 change age band. 306 babies
are newly counted (the 307th has no answer on residence), and 14 one-year-olds no longer are: the rule counts a person who has not lived there six months only if under one. That
gives 8 households a first counted member and removes the only one from 6. In those 6, nobody had lived there six months.

## §4 The other three
| wave | people served as missing before | now | households whose counts were short |
|---|---|---|---|
| Niger 2011-12 | 18 (`95 ans & plus`) | 95, a lower bound | 18 |
| Cambodia 2019-20 | 109 (`Less than one year of age`) | 0 | 109 babies left out |
| Timor-Leste 2007-08 | 736 (`Less than 1 year`) and 1 (`98 years and more`) | 0; 98, a lower bound | 721 |

In Niger 2011-12 one household enters `household_characteristics`: its only member is one of the 18.

Every age in these three source files is now served, value for value (`tests/test_roster_age_labels.py`).

## §5 Measurements
Cold builds of every table of the three countries, base `550240a8d` (development `27ce8818b` with the two approved heads) against the fix:
- Cambodia: 10 of 12 tables frame-equal. Timor-Leste: 7 of 9. Niger: 23 of 25. In each country only `household_roster` and
  `household_characteristics` move. In the roster only `Age` moves, on the same rows, and only in the four waves.
- Members counted in `household_characteristics`: Cambodia 6,239 to 6,348; Timor-Leste 2007-08 24,263 to 25,000; Niger 2011-12 24,930 to 24,948;
  Niger 2021-22 37,259 to 37,551.
- None of the three has a `nutrition` table. `people_last7days` reads the source itself and is frame-equal, so Niger 2021-22 `working_age` (six and
  over) now disagrees with the roster for 552 people (546 flagged under six, 6 the reverse). The table still has no row for the 307 babies. Fixed later: `sweep-niger-working-age-20261222.md`.
- Built and probed at `5dc8fee39`; later commits change only `CONTENTS.org`, tests and ledgers.
- Hashes: 47 of 575 country tables (Niger 26, Cambodia 12, Timor-Leste 9), 73 of 2,411 wave tables (52, 12, 9), 0 of 48 build
  fingerprints, 0 of 38 import fingerprints.
- Each fix reverted alone fails its own tests: Niger 2021-22 5, Niger 2011-12 2, Cambodia ages 2, Timor-Leste 2, the attendance check 3. Shifting
  the month map by one month fails 3.

## §6 Drafts for the maintainer (not posted)

### Draft issue: babies born in the second year of fieldwork have no age when the birth date is unusable

Several EHCVM waves and Uganda 2013-14 were in the field over two calendar years. A baby born in the second year gets no age
when the month of birth is unknown, or when the recorded date falls after the interview. `age_handler` then falls back to the wave's
nominal year minus the birth year, which is minus one, and serves missing. `household_characteristics` leaves the baby out.

| country, wave | babies without an age | why |
|---|---|---|
| Niger 2018-19 | 92 | month unknown or date after the interview |
| Senegal 2018-19 | 82 | month unknown 73, date after the interview 9 |
| Mali 2018-19 / 2021-22 | 51 / 16 | same |
| Burkina Faso 2018-19 / 2021-22 | 41 / 38 | same |
| Uganda 2013-14 | 39 | wave year 2013, born 2014; its helper receives no interview date |
| Benin 2018-19 / 2021-22 | 24 / 2 | same as Niger |
| Cote d'Ivoire 2018-19 | 21 | same |
| Guinea-Bissau 2018-19 / 2021-22 | 14 / 2 | same |
| Niger 2021-22 | 1 | stand-in date 15 June, visited on 11 June |

That is 423 babies. Not traced: Uganda 2011-12 (perhaps 1), Cote d'Ivoire 2021-22 (1), Togo 2021-22 (2).

**Options**
- **(a) Only the babies.** Where the birth year equals the interview year and nothing better is known, serve 0. It is certain: such a person is under
  one. It moves only the people in the table. Uganda 2013-14 also needs its interview date passed in.
- **(b) Use the interview year for everyone who has only a birth year.** This also raises by one the age of everyone interviewed in the second
  year who has no birth month: 7,713 and 7,717 in Mali, 7,709 in Niger 2018-19, 6,111 in Burkina 2018-19 and 11,247 in 2021-22, 2,776 and
  2,656 in Guinea-Bissau, 9,168 in Senegal. Interview year minus birth year is an upper bound on age, right only for those past their
  birthday; the present rule is one year lower. Neither is right for everyone.

A smaller point in the same function: it divides days by 365.25 and rounds to two decimals, so a person one or two days short of a birthday is
served as past it (257 people in Niger 2021-22).

**Recommendation:** (a) now, and rule on (b) separately. Either one edits `age_handler`, which is shared, so check how much of the cache
rebuilds before choosing when to merge.

### Draft comment for #2023

A sweep of every roster for missing ages (2026-12-22) shows what this flag would and would not do.
- **It would have shown** the people whose age was lost to a label: 737 in Timor-Leste 2007-08, 109 in Cambodia 2019-20, 18 in Niger 2011-12, 308 in
  Niger 2021-22. Those are fixed in the pull request for `sweep/roster-age-labels-20261222`, except one baby. It would also show the 423 babies in the
  separate draft issue, and the Nigeria 2019Q1 member reported here.
- **It would not recover an age**, only say that a household's counts are short.
- **It would not catch a wrong age.** In Niger 2021-22, 13,804 people were served an age one year off. Their households' counts were complete.

A count of members without an age, per household, is therefore still worth having. It is not a check on the ages themselves.

## §7 Pull request body

**Niger 2021-22: ages computed from a birth date ignored the birth month, so 13,804 people were served an age one year off.** The survey stores the
month as a name (`Juin`), and the library read every month as missing. The age became 2021 minus the birth year for the 33,161 people who
gave a birth date and no age. Against the survey team's own age, 62.1% of ages agreed before and 98.5% agree now.
- 13,873 people become one year older and 173 one year younger. Nobody moves by more than a year.
- 242 of the 13,873 were right before and are now a year too old: they were a day or two short of a birthday, and the shared
  `age_handler` rounds that up.
- 307 babies born in 2022 had no age and now have one. One still has none: the recorded birth date is four days after the visit.
- 1,433 households change in `household_characteristics`. 8 enter it and 6 leave, all because a baby was the only member the residence rule
  counts (6,564 households before, 6,566 now).
- About half of these birth dates are exactly 15 June, a stand-in for an unknown day and month, so those ages can still be a year off.

**Three other rosters lost ages that the file labels.** They were served as missing, and `household_characteristics` left the people out.

| wave | people | now served as |
|---|---|---|
| Timor-Leste 2007-08 | 736 under one year, 1 aged 98 or more | 0; 98 |
| Cambodia 2019-20 | 109 under one year | 0 |
| Niger 2011-12 | 18 aged 95 or more | 95 |

95 and 98 are lower bounds, and `CONTENTS.org` says so.

Cambodia's `individual_education` now stops the build if the attendance question holds anything but Yes, No or blank (review of #2306).

**What else moves:** nothing. Every other table of the three countries is identical in a cold build, and only these three countries rebuild.

**Not fixed here**
- Babies born in the second year of fieldwork with no usable birth date, 423 across eight countries. That needs a ruling on the shared
  `age_handler`; the draft issue is in the ledger.
- Niger's `people_last7days.working_age` still uses 2021 minus the birth year and now disagrees with the roster for 552 people.

**Tests:** `tests/test_roster_age_labels.py`, and one more in `tests/test_cambodia_member_education.py`. Each fails with its fix reverted.

Follows #2306 and #2260; both are merged into this branch.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

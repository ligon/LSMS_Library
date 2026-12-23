# Prior-Art Ledger — issue 2295, person keys that match no roster member

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
`individual_education` and `people_last7days` in Malawi 2013-14, Côte d'Ivoire 2018-19 and Togo 2018 serve a
`pid` that no `household_roster` row carries. Make them serve the roster's `pid`; leave the roster alone.

## §2 Existing machinery
| symbol | where | reuse |
|---|---|---|
| `pid(value)` (grappe, menage, member) | `CotedIvoire/2018-19/_/mapping.py`, `Togo/_/togo.py` | reused: the YAML binds it by name, the scripts import it |
| same fix, Burkina Faso | PR #2296 | pattern for the script and the tests |
| `hh_b01` as `pid`, not `PID` | `Malawi/2013-14/_/{anthropometry,people_last7days}.py`, "ID NOTE" | same choice for education |

## §3 The true key, from the raw files
| wave | link | matched | independent check |
|---|---|---|---|
| Malawi 2013-14 | `hh_c01` = `hh_b01` | 20,219 of 20,219 | linking on `PID` instead gives the same person on 20,219 |
| Côte d'Ivoire 2018-19 | `numind` = `s01q00a` | 61,116 of 61,116 | sex 61,116 / 61,116; age 3,598 / 3,599; birth year 57,517 / 57,517 |
| Togo 2018 | `numind` = `s01q00a` | 27,480 of 27,482 | sex 27,480 / 27,480; age 1,514 / 1,514; birth year 25,966 / 25,966 |

The 86 members on whom `numind` differs from `membres__id` are Côte d'Ivoire **2021-22**, not 2018-19.

## §4 Overlap with the roster, cold, every table with a `pid` (base 48660b937, and after)
| country | wave | table | rows | matched before | after |
|---|---|---|---|---|---|
| Malawi | 2004-05 | individual_education | 32,607 | all | same |
| Malawi | 2010-11 | anthropometry / individual_education / people_last7days | 7,788 / 38,528 / 56,218 | all | same |
| **Malawi** | **2013-14** | **individual_education** | 14,778 | **0** | **14,778** |
| Malawi | 2013-14 | anthropometry / people_last7days | 2,534 / 20,219 | all | same |
| Malawi | 2016-17 | anthropometry / individual_education / people_last7days | 8,712 / 49,435 / 65,890 | all | same |
| Malawi | 2019-20 | anthropometry / individual_education / people_last7days | 12,004 / 49,319 / 65,122 | all | same |
| Malawi | 2024-25 | individual_education / people_last7days | 49,996 / 64,384 | all | same |
| Côte d'Ivoire | 1985-86 | individual_education | 4,954 | 4,953 | same |
| Côte d'Ivoire | 1986-87 | individual_education | 5,069 | 5,063 (6 rows: household not on the roster) | same |
| Côte d'Ivoire | 1987-88 | individual_education | 4,591 | 4,590 (1 row: `pid` missing) | same |
| Côte d'Ivoire | 1988-89 | individual_education | 3,947 | 3,946 | same |
| **Côte d'Ivoire** | **2018-19** | **individual_education** | 61,116 | **0** | **61,116** |
| **Côte d'Ivoire** | **2018-19** | **people_last7days** | 60,617 | **0** | **60,617** |
| Côte d'Ivoire | 2021-22 | individual_education | 64,487 | 64,401 (the 86 heads) | same |
| Côte d'Ivoire | 2021-22 | people_last7days | 64,491 | all | same |
| **Togo** | **2018** | **individual_education** | 27,481 | **0** | **27,479** |
| **Togo** | **2018** | **people_last7days** | 25,282 | **0** | **25,280** |
| Togo | 2021-22 | individual_education / people_last7days | 28,815 / 28,815 | all | same |
| Cambodia | 2019-20 | individual_education | 1,973 | 1,450, **falsely** (§6) | not fixed |

Togo's two unmatched people are members 11 and 12 of one household, in both files and not in `s01`. Its education
file has 27,482 lines: 27,480 roster members and these two. One roster member has no `educ_hi`, so 27,481 are served.
Cambodia is 73% cold. The issue's 52% is probably a cache that still held the module's 823 "no such child" lines
(1,450 of 2,796 is 52%); inferred from the arithmetic, the cache was not examined.

## §5 What moved
- Base and head cold, separate roots: 70 tables of the three countries, 65 frame-equal, 5 moved.
- In the 5, the other waves are equal. In the fixed wave the row counts are equal and every other column
  is equal once `pid` is mapped back.
- Hashes: 71 of 572 country tables and 71 of 2,398 wave tables (Malawi 26, Côte d'Ivoire 22, Togo 23, one
  wave each); 0 of 47 build fingerprints; 0 of 38 framework-import fingerprints. The
  probe leaves out `panel_ids` for two of the countries, whose hash moves too. The `data_scheme.yml` comments also move
  the script stamp (`_script_wave_key`), so 52 script-built wave tables of the countries' other waves rebuild once.
- Tests: `tests/test_gh2295_person_keys.py`, 10 pass. With the five source files reverted all 10 fail. The five
  data-free ones pass on an empty data root and fetch no file.
- 101 test files naming the three countries, at 7ccf21d6e: 5,456 passed, 95 skipped, 4 xfailed.

## §6 Left for the maintainer

### Draft issue A: Cambodia `individual_education` serves children who live elsewhere, not household members
The 2019-20 table reads `hh_sec_3.dta`, the roster of the head's and spouse's children living OUTSIDE the
household (`children_out_of_H__id`, "Id in children_out_of_H"; the section asks where they live, when
they left and what they send). All 1,973 rows are such children. Their numbers restart at 1, so 1,450 equal the
number of some household member, 673 of them the head; only 6 of the 1,450 agree on sex and on age within a year.
A join to `household_roster` gives members somebody else's schooling, with no warning.
The members' education is `hh_sec_11.dta`: 6,351 lines, `PID`, every one on the roster; `s11q06` "highest level
completed" has 4,898 answers and `s11q04` "ever attended" says No for 1,068.

- (a) Rewire to `hh_sec_11` / `s11q06`. Its value labels are `s03q04`'s (24 codes, same texts), and
  `harmonize_education` already covers all 4,898 answers. The 1,068 never-attended members need a rule (`No education`
  from `s11q04`, or missing). **Recommended.** Ruled since, and running on `sweep/cambodia-education-20261222`.
- (b) Withdraw the table until (a) is done. Cheap, and stops the false join now.
- (c) Also keep the children living elsewhere, as a table of their own. A new table name; can wait.

### Draft issue B: Côte d'Ivoire 2021-22 `individual_education`, 86 heads do not join the roster
`ehcvm_individu_civ2021.dta` has only `numind`; the roster serves `membres__id`. They differ on the head of 86
households with no member 1. In each, one line is left over on each side; both are the head, and sex and age
agree on 86 of 86. A rule (an unmatched `numind` 1 takes the head's `membres__id`) would link all 64,487 rows.
`CONTENTS.org` records this as "not repaired" and `tests/test_civ_2021_wave.py` pins it. **Recommended:** repair,
with that rule stated.

### Not worth an issue
Côte d'Ivoire 1985-89: 9 education rows with no roster member (table above).

## §7 Merge check
`git merge-tree --write-tree <branch> HEAD`, no conflict against the seven sweep branches of the common brief,
PR #2296's included, nor against development 6b872f074.

## §8 Draft PR body
> Serve the roster's person key in Malawi 2013-14, Côte d'Ivoire 2018-19 and Togo 2018
>
> Resolves #2295
>
> No row of `individual_education` (all three waves) or `people_last7days` (Côte d'Ivoire, Togo) matched a member of
> `household_roster`. Malawi read the longitudinal `PID` where the roster reads the line number; the other two served
> the member number alone where the roster serves (grappe, menage, member). Each now reads the roster's key,
> through the roster's own formatter.
>
> | wave | table | rows | matched before | after |
> |---|---|---|---|---|
> | Malawi 2013-14 | individual_education | 14,778 | 0 | 14,778 |
> | Côte d'Ivoire 2018-19 | individual_education | 61,116 | 0 | 61,116 |
> | Côte d'Ivoire 2018-19 | people_last7days | 60,617 | 0 | 60,617 |
> | Togo 2018 | individual_education | 27,481 | 0 | 27,479 |
> | Togo 2018 | people_last7days | 25,282 | 0 | 25,280 |
>
> Togo's two are people the roster file does not list; they are kept. The links are right, not only present: sex agrees
> on every linked person in Côte d'Ivoire and Togo, and in Malawi the two person numbers in the files give the same link.
>
> Only `pid` moves. Cold builds, base against head: the other 65 tables of the three countries are equal, and so are
> the other columns and waves of these five. Every country-level cache of the three countries rebuilds once, with the
> wave caches of the three waves and 52 script-built wave tables of the countries' other waves.
>
> The Cambodia cell named in the issue is a different defect (the table reads the children who live elsewhere) and is
> drafted as its own issue, to be filed with this PR. A corpus-wide overlap test is not included.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

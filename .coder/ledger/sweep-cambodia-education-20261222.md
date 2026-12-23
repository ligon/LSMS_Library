# Prior-Art Ledger — Cambodia 2019-20 `individual_education` served the wrong people

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
The table read `hh_sec_3.dta`, the head's and spouse's children aged 15 and over who live elsewhere. Read the members'
section, `hh_sec_11.dta`, and serve `No education` for people who say they never attended (ruling, 2026-12-22).
Found under #2295; draft issue A in `sweep-person-keys-2295-20261222.md`.

## §2 Existing machinery
| symbol | where | reuse |
|---|---|---|
| `df_edit` hook named after the table, with a temporary `_attended` column | `GhanaSPS/_/ghanasps.py::individual_education` | same pattern, one step of it |
| `harmonize_education` | `Cambodia/_/categorical_mapping.org` | reused unchanged: all 24 `s11q06` labels are there |
| level 0 spelled `No education` | `data_info.yml`, `canonical_education_labels.org` | the canonical spelling |

## §3 The source, from the raw files and the questionnaire (p. 25, "11. Education and literacy")
- `s03q04` and `s11q06` carry the same 24 codes and texts.
- Section 11 has 6,351 lines, unique on (`HHID`, `PID`), every one on the roster.
- "All household members age 3 years and above." `s11q04` = No skips to question 11.

| `s11q04` | `s11q06` | people | served |
|---|---|---|---|
| Yes | answered | 4,898 | the level |
| No | blank | 1,068 | `No education` |
| blank | blank | 385 | not served |

The 385 are the age screen, not nonresponse: 109 under one year, 134 aged 1, 127 aged 2, 15 aged 3. Each of the 6,050
members with a full birth date was asked if and only if they had turned 3 by the interview; the 15 were 1 to 67 days
short of it. No one who was asked left either question blank. One two-year-old was asked (birth date incomplete).

The same rule is the check of the link, since the section carries no sex or age. Also, 2 of 4,898 people have more years
of schooling than of age. Linking to the next line of the household breaks the age screen on about 700 people.

## §4 Label placements that are a judgement (all older than this change, none altered)
| code | label | people | served as | why |
|---|---|---|---|---|
| 88 | No class completed | 140 | `No education` | nothing completed; but they attended, and 75 are in pre-school or class one now |
| 0 | Pre-school/Kindergarten | 168 | `Pre-primary` | level completed; 105 are in class one now |
| 21 | Other (Specify) | 6 | `Unknown` | the text is not in the file; median age 74, 1 to 4 years of school |
| 9999 | DonÂ´t know | 5 | `Unknown` | |
| 9, 12 | class nine / twelve, no certificate | 221, 95 | `Lower secondary`, `Upper secondary` | the certificate (13, 14) is what completes the cycle |
| 15, 16 | technical/vocational, pre- and post-secondary | 5, 11 | `Vocational/Technical` | one canonical level for both |
| 17 | undergraduate, no degree | 32 | `Tertiary certificate/diploma` | no "some tertiary" level exists; 20 are still in school |

`s11q08`, the level now attended, is not used: the table is the level completed.

## §5 What moved (cold, base 749a8f07e, head 7e4383c01; only documentation and the test changed after it)
| level | before | after |
|---|---|---|
| No education | 197 | 1,208 |
| Pre-primary | 1 | 168 |
| Primary incomplete | 626 | 2,264 |
| Primary complete | 195 | 496 |
| Lower secondary | 461 | 990 |
| Lower secondary complete | 36 | 134 |
| Upper secondary | 186 | 329 |
| Upper secondary complete | 91 | 175 |
| Vocational/Technical | 13 | 16 |
| Tertiary certificate/diploma | 18 | 32 |
| Bachelor | 112 | 121 |
| Postgraduate | 6 | 17 |
| Doctorate | 2 | 5 |
| Unknown | 29 | 11 |
| **rows** | **1,973** | **5,966** |

1,450 members had somebody else's schooling; 402 of them have the same level now. 151 were under 15, 29 under 6.

Plausibility, members with a level (%; "or more" follows the canonical order):
| age | n M / F | no education M / F | primary complete or more M / F | upper secondary complete or more M / F |
|---|---|---|---|---|
| 6-11 | 409 / 435 | 11.2 / 10.1 | 2.4 / 3.7 | 0 / 0 |
| 12-14 | 225 / 216 | 2.2 / 1.4 | 53.1 / 57.9 | 0 / 0 |
| 15-17 | 168 / 186 | 3.6 / 3.8 | 76.8 / 81.7 | 1.8 / 1.6 |
| 18-24 | 288 / 287 | 7.6 / 6.6 | 71.2 / 76.0 | 18.1 / 17.4 |
| 25-39 | 739 / 785 | 9.2 / 13.5 | 60.1 / 49.7 | 14.9 / 10.0 |
| 40-59 | 565 / 644 | 14.9 / 35.2 | 46.0 / 20.4 | 6.4 / 3.3 |
| 60+ | 253 / 377 | 20.9 / 52.8 | 32.4 / 9.1 | 4.4 / 0.5 |

The n and "no education" columns include the 11 `Unknown`; leaving them out moves no figure by more than 0.6 points
(review of PR #2306). The "or more" columns leave them out.

Schooling rises across cohorts and the gap between women and men closes among the young. Nobody under 12 is above lower
secondary. Two children aged 4 and 5 are recorded at class eight and nine, and are served as recorded.

- The other 11 Cambodia tables, derived ones included, are frame-equal, `attrs` too.
- Hashes: 12 of 572 country tables and 12 of 2,398 wave tables, all Cambodia; 0 of 47 build and 0 of 38 framework-import
  fingerprints.
- Nothing else reads the table or `hh_sec_3`: no derived table, script or test. `.coder/coverage/latest.csv` still
  says 1,973 rows; it is a generated snapshot, left alone.
- `Feature('individual_education')()`: 2,457,758 rows, unique on (`country`, `t`, `v`, `i`, `pid`), 30 of 32 countries.
  Nepal and Peru have no source to build from here, which is not new. Cambodia is 5,966 rows.
- `tests/test_cambodia_member_education.py`, 6 pass; the two data-free ones pass on an empty data root and fetch nothing.
  | mutant | tests that fail |
  |---|---|
  | Cambodia's files as at base | 6 of 6 |
  | no rule for never attended | 4 |
  | `No education` for everyone left blank | 4 |
  | levels moved down one person | 3 |
- 18 test files that name Cambodia, the education vocabulary or the config: 1,410 passed, 87 skipped, 4 xfailed.

## §6 Left for the maintainer
### Question: 23 people who never attended school but attended a non-formal class
Served `No education`, as ruled. The canonical `Informal` covers adult literacy. (a) Leave them. **Recommended:** the
question asked is school attendance. (b) Serve `Informal` from `s11q12`; a few lines, and only Cambodia rebuilds.

### Question: code 88, "No class completed" (140 people)
They attended school, and share `No education` with people who never did. (a) Leave it. **Recommended:** nothing was
completed, and it is the mapping in force. (b) Serve the 41 now in pre-school as `Pre-primary` and the 34 now in class one
as `Primary incomplete`. That uses the level attended, not completed.

### Draft issue: Cambodia 2019-20 `household_roster` serves no age for the 109 members under one year
`s02q05a` is a number except at 0, which carries the label "Less than one year of age". The read returns the label, and
the numeric cast makes it missing. `household_characteristics` then leaves these infants out: its two `00-03` columns count
397 children, and the file has 506 aged 0 to 3. Fix: decode the label to 0, as `cambodia.WeeksAway` does for
"Absent less than one week". Moves `household_roster` and `household_characteristics` for Cambodia only.

## §7 Merge check
`git merge-tree --write-tree <branch> HEAD`: no conflict with the seven sweep branches of the common brief, with
`sweep/person-keys-2295-20261222` (7a89b22d6, merged here), or with development 6b872f074.

## §8 Draft PR body
> Cambodia 2019-20: serve the education of household members, not of children living elsewhere
>
> `Country('Cambodia').individual_education()` described the wrong people. It read `hh_sec_3.dta`, the list of the head's
> and spouse's children aged 15 and over who live outside the household. None of its 1,973 rows was a household member.
> That list numbers people from 1 again, so 1,450 rows carried the key of an unrelated member, 673 of them the
> head. Joined to `household_roster`, they gave those members somebody else's schooling, with no warning. Only 6
> of the 1,450 agree with the member on sex and on age within a year. **Anything computed from this table is wrong and
> should be redone.**
>
> It now reads the members' own section, `hh_sec_11.dta`:
>
> | members | answer | served |
> |---|---|---|
> | 4,898 | highest level completed | that level |
> | 1,068 | never attended school | `No education` |
> | 385 | not asked | no row |
>
> The 385 had not turned 3 by the interview, the section's minimum age: 109 are under one year, 134 aged 1, 127
> aged 2, and 15 are recorded as 3 but were up to 67 days short of it. They did not say they never attended, so they are
> not given a level.
>
> The table goes from 1,973 rows to 5,966. Its 1,208 `No education` are the 1,068 who never attended and 140 who attended
> but completed no class (code 88). `Unknown` is 11 people: 6 "Other (Specify)" (code 21) and 5 "Don't know" (code 9999).
>
> "Never attended" includes 278 children aged 3 to 5 who may simply not have started: restrict by age before using it.
>
> Every served person is on the roster. The section carries no sex or age, so the link was checked through the age rule,
> which holds for every one of the 6,050 members with a full birth date.
>
> Cambodia's other 11 tables are unchanged. Cambodia's caches rebuild once; no other country's do.
>
> This follows #2302 and includes its commits. No table is added for the children who live elsewhere.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

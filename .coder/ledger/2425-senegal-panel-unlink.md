# Prior-Art Ledger -- issue 2425, Senegal: households with nobody left from the 2018-19 list

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Senegal what Benin does. 305 households the 2021-22 cover flags
"Nouveau Ménage" sit on a 2018-19 `(grappe, menage)` and were served under that household's id
without being in the crosswalk. Unlink those whose whole pre-loaded roster has left and those
with no pre-loaded roster; state the other 225 in the crosswalk. No 2021-22 household outside
the crosswalk may share an id with a 2018-19 household. Later the same day, by name: 495005,
368003, 368006 and 539008 (no pre-loaded roster) stay linked; 585003 and 585010 are linked
crosswise and 404003 to 404012; the others stay unlinked although some of their heads are coded
"forgotten in 2018-19". The audit is issue 2425; issue 2430 will set one policy for every country.

## 2 Machinery reused

| what | where | use |
|---|---|---|
| Benin's rule, entry and tests | `Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `tests/test_benin_panel_ids.py` | same rule, same entry form |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py` | the rename to `E2_...` |
| `Country.derivation_inputs` | `lsms_library/country.py` | re-keys the inputs to served ids |

## 3 Decision: the new id is an `updated_ids` rename

Benin can leave its households out of the crosswalk because every 2021-22 id there is prefixed
when built. Senegal's two waves share one id form. The 75 therefore get a moving entry in
`updated_ids['2021-22']` (`'4007'` -> `'E2_4007'`) and no entry in `panel_ids.json`.

- One edit reaches every table, script or YAML, present or future. A prefix in the build would
  mean editing `senegal.i` (which 2018-19 shares), each wave script and each inputs function;
  `Senegal/_/s16b_2021.py` also refuses a raw id that is not digits.
- `id_walk` tells a raw frame from a walked one by 76 ids that exist only before the walk (the 75
  and `404003`) and 76 that exist only after it. `585003` and `585010` are on both sides: each is
  a raw number and the other's served id. A 2021-22 frame that holds one of these two and none of
  the other 152 is refused (`IdWalkError`), not guessed. No table, whole or for one wave, is like
  that; `derivation_inputs` passes `state='raw'`.
- Consequence: a key of `updated_ids` is not necessarily a link. The links are
  `panel_ids.json`. Nothing in the library reads `updated_ids` keys as links (`rg` sweep).

## 4 Measured (2026-12-24, base `726350aa9`)

Counts from the raw covers and rosters, equal to the audit's: 7,120 households in 2021-22;
6,127 "Menage Panel", all on a 2018-19 number, none with everybody gone; 993 "Nouveau Ménage":
225 members remain, 70 everybody gone, 10 no pre-loaded roster, 688 on a new number. After the
seven by name: 6,357 linked (6,125 + 225 + 4 + 3), 75 with an id of their own (69 + 6).

Current members matched one to one, by the best pairing, to the 2018-19 roster (sex, birth year within
one year), same number against the next household of the grappe:

| group | households | members | same number | next household |
|---|---|---|---|---|
| Menage Panel | 6,127 | 56,512 | 37,144 (65.7%) | 11,684 (20.7%) |
| the 225 | 225 | 1,652 | 978 (59.2%) | 346 (20.9%) |
| the 70 | 70 | 350 | 31 (8.9%) | 75 (21.4%) |
| the 69 (without 585003) | 69 | 345 | 31 (9.0%) | 74 (21.4%) |
| the 10 | 10 | 52 | 21 (40.4%) | 9 (17.3%) |

The 10, as members now / matched / matched with the next household / members in 2018-19:
29003 1/1/0/1; 41008 1/0/0/1; 116011 4/0/1/1; 368003 11/5/3/9; 368006 7/1/0/3; 400012 1/1/0/1;
495005 18/11/5/33; 533006 4/0/0/1; 539008 4/1/0/2; 539010 1/1/0/1.

The files do not show that another family moved in. Of a person not on the list the roster asks
`s01q00d` (1 new, 2 forgotten in 2018-19), only where the cover says the household was interviewed
then (`s00q07d` Oui). Present heads: of the 69, 14 forgotten, 16 new, 39 not asked; of the 6, 3 / 1 /
2; of the 6,357 linked, 6,184 on the list, 93 forgotten, 76 new, 4 blank (so 93 of 169 asked, against
17 of 34). In 10 of the 75 everybody
now there is coded forgotten. On 67 of the 69 the people recorded as gone (`membres__id`) are the
whole 2018-19 roster (`s01q00a`); 421006 (1 of 8) and 41001 (2 of 4) were pre-loaded in part,
without the head.

By people (people of 2018-19 matched on sex and birth year within one year / exact):

| household | same number | its people's |
|---|---|---|
| 585-3 (5 people now) | 585-3: 0 of 7 | 585-10: 4 of 5 / 4 |
| 585-10 (9) | 585-10: 1 of 5 | 585-3: 6 of 7 / 6 |
| 404-3 (7) | 404-3: 0 of 2 | 404-12: 7 of 12 / 7, same relationships |

Each is alone the best fit of its grappe. 404-12 is not in 2021-22.

Builds and tests of `c9827bec8` against `98642e781` (2026-12-24; the head after it corrects one line of
the new test):

- Cold, all 23 tables: after renaming the 78 ids in base's 2021-22 rows, every table is equal, row for
  row and value for value; `Feature()` serves the same number of rows.
- Warm, a second time in the process, and with `assume_cache_fresh=True`: equal to the cold build.
  Cold requests of 2021-22 alone: equal to the slice of the full build; `plot_inputs` and `shocks`
  alone differ from it in dtypes or lack columns only 2018-19 has, and equal base's once the ids are
  renamed.
- Cache hashes (every country, config only): 24 of 588 country-table and 48 of 2,495 wave-table
  hashes move, all Senegal's and all of its; 0 of 53 build fingerprints. That it moves is the
  positive control.
- Blank forms: 404-12, the number of no 2021-22 household and now the id of 404-3, is in no 2021-22 file.
- Issue 2401 has no Senegal table. No conflict with it (`4f3d1f62d`) or with development `555f16471`.
- Tests with data: 925 passed, 2 skipped (two Uganda tests that say so). One line of the new test was
  wrong at `c9827bec8` (it expected 585-3 and 585-10 among the plots; neither has one) and is corrected;
  the new test file was run again whole.
- Mutants, 13; each must fail the new tests. Caught by the served-table test alone: an unlinked household left on its
  2018-19 id, a link missing from `panel_ids.json`. Caught by the tests on files and rule: an own id
  of another form; an unlinked household linked again; "anybody gone" for "everybody gone"; the stray
  check removed; 585-3 and 585-10, or 404-3, back on their own numbers; 495-5 unlinked; a fifth household
  by name; 404-3 linked to another household; links to other numbers allowed; `head_s01q00d` taken
  from any member (this one survived first; the test now compares the head's own row)

- After the review of `15964d955`: the table of matches uses the best pairing (it was a little low), and
  `write()` has a test. Two faults put into it, the 75 left out of `updated_ids.json` and a link left out of
  `panel_ids.json`, now fail.

## 5 Not done

- The 688 "Nouveau Ménage" on a new number were not compared with the 2018-19 lists by their people.
  The review found twelve that fit a 2018-19 household missing from 2021-22, 84-13 (84-2) the best. A
  search by people over all households follows, for the four EHCVM panel countries together. The check
  that a household linked by name stays within its grappe comes with it.
- In 4 linked households with two or more people still there, half or fewer have the sex of 2018-19. Read
  one by one, 66-3, 90-1 and 431-7 are the same families; 448-4 is unclear and keeps its link.

- `panel_weight` stays `poids` for all 7,120 households. Benin's "NA for unlinked" was a separate
  ruling; one for the EHCVM countries together is pending.
- 276005 is doubtful and left as it is: 16 people now; its 2018-19 list is one man (born 1995), who is
  recorded as still there but does not match the head (1962). 10 of the 16 fit 276-2 and 5 fit
  276-1 (the head and children); both are in 2021-22 themselves.

### The ten without a pre-loaded roster (maintainer, 2026-12-24)

First 495005 was linked by name, then 368003, 368006 and 539008; the other six stay unlinked, the
one-person households included, because a match on one person's sex and birth year could be
chance (29003 and 400012 are as weak as 539010). Head of 2018-19 and of 2021-22, sex and birth year,
`s01q02` = 1 in both rosters. "Within 1" is people of 2018-19 matched on sex and birth year within one
year, "kin, 5" on the relationship to the head as well and within five years; best other household
of the grappe in brackets. "Code" is the present head's `s01q00d`.

| household | head 2018-19 | head 2021-22 | people then / now | within 1 | kin, 5 | code | |
|---|---|---|---|---|---|---|---|
| **495005** | man 1971 | man 1971 | 33 / 18 | 11 (7) | 12 (6) | forgotten | linked |
| **368003** | woman 1952 | woman 1957 | 9 / 11 | 5 (3) | 7 (3) | forgotten | linked |
| **368006** | man 1949 | man 1952 | 3 / 7 | 1 (1) | 2 (3) | forgotten | linked |
| **539008** | man 1966 | man 1968 | 2 / 4 | 1 (2) | 2 (2) | forgotten | linked |
| 29003 | man 1973 | man 1973 | 1 / 1 | 1 (1) | 1 (1) | forgotten | |
| 539010 | man 1985 | man 1985 | 1 / 1 | 1 (0) | 1 (1) | not asked | |
| 400012 | man 1987 | man 1986 | 1 / 1 | 1 (0) | 1 (0) | new | |
| 41008 | man 1946 | man 1956 | 1 / 1 | 0 (0) | 0 (1) | forgotten | |
| 116011 | man 1925 | man 2003 | 1 / 4 | 0 (2) | 0 (1) | forgotten | |
| 533006 | woman 1999 | man 1988 | 1 / 4 | 0 (3) | 0 (2) | not asked | |

The three in 368-11, and two of the three households that also reach 2 for 539008, are households
whose own listed people are still there in 2021-22.

495005 in detail: matched within one year and with the relationship it is 9 against 3 (495-3 and
495-6): the head, a brother born 1978, two sons, and all five daughters (1997, 2002, 2006, 2012,
2017, then 1998, 2002, 2006, 2013, 2017). 495-10 is in 2021-22 itself, with 15 members all recorded
as still there. (Earlier counts of 9 and 10 left out the one member with an age but no birth year,
and one of them paired people in file order.)

## 6 Draft PR body

> **Senegal 2021-22: a household with nobody left from the 2018-19 list has its own id**
>
> Addresses #2425.
>
> The 2021-22 cover flags 993 households "Nouveau Ménage". 305 of them have the number of a
> 2018-19 household, so they were served under its id although the crosswalk did not list them.
>
> - 69 have nobody left from the 2018-19 list (the roster records every pre-loaded member as
>   gone), and 6 have no pre-loaded member. These 75 now have an id of their own, `E2_` and the
>   number, in every 2021-22 table.
> - Four more without a pre-loaded member are linked by name, because their people resemble
>   the 2018-19 household's: 495005, 368003, 368006 and 539008.
> - The other 225 keep some 2018-19 members. They stay linked, and `panel_ids.json` now says so.
> - Three households are linked to the 2018-19 household whose people they have: 585003 and
>   585010 had changed places, and 404003 is 2018-19's 404012.
>
> 6,357 households are linked (6,127 were listed before), 75 are not.
>
> The files do not show that another family lives in the 75: where the survey asked, 17 of 34
> present heads are coded "forgotten in 2018-19". The entries and the documentation say so, and the
> inputs mark each household.
>
> In a cold build only the ids of these 75 and of the three change: no row or value moves, 2018-19
> is untouched. The script that writes the crosswalk refuses one that leaves another 2021-22
> household on a 2018-19 id. `panel_weight` is unchanged; one ruling for the EHCVM countries
> together is pending. Every Senegal cache rebuilds once; no other country's does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

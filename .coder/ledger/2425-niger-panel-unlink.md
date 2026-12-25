# Prior-Art Ledger -- issue 2425, Niger: households with nobody left from the 2018-19 list

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Niger what Benin does. A household is linked if the survey marks it
as a repeat and at least one earlier member remains. Between the two EHCVM waves, unlink the 27
2021-22 households in which nobody remains (26 whose whole pre-loaded 2018-19 roster has left, 1
without a pre-loaded roster), link two households against the flag, and state in the crosswalk the
households linked only because the id string is the same. Later the same day, by name: 95011 is linked
to 95004, 104002 to 104010 and 479011 to 479006, with a new id for today's 104010 (put to the
maintainer as "likely but less certain"); the 27 stay unlinked although most of the heads are coded
"forgotten in 2018-19". The audit is issue 2425; issue 2430
will set one policy for every country. The ECVMA panel (2011-12, 2014-15) is out of scope.

## 2 Machinery reused

| what | where | use |
|---|---|---|
| Benin's rule, entry and tests | `Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `tests/test_benin_panel_ids.py` | same rule, same entry form |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py` | the rename to `E2_...` |
| `Country.derivation_inputs` | `lsms_library/country.py` | re-keys the inputs to served ids |

## 3 Decisions

- The 29 get a moving entry in `updated_ids['2021-22']` (`'E_7001'` -> `'E2_7001'`) and no entry
  in `panel_ids.json`. One edit reaches every table; both waves share `niger.i`, so a prefix in
  the build would mean editing every wave script and inputs function. A key of `updated_ids` is
  therefore not necessarily a link; the links are `panel_ids.json`.
- `panel_ids.py` is now safe to import, because the registry names functions in it. The ECVMA
  block moved into `ecvma_links()` with its logic unchanged; its 3,529 links are identical, in
  the same order (pinned by hash in the test).
- `E_476008` is unlinked too (coordinator, 2026-12-24, applying the rule above; an earlier commit of
  this branch listed it). It has no pre-loaded roster, so it has a registry entry of its own. Its
  people: women born 1949 (head), 1980 and 1990 in 2018-19; in 2021-22 a man born 1959 (head), his
  wife born 1968 and five girls and women born 1999 to 2014. None matches.
- (456, 24) and (464, 23) are linked to (456, 8) and (464, 7) (maintainer, 2026-12-24). The function
  picks them by the cover's answers, not by name, and requires that a pre-loaded member remains;
  `EXPECTED` pins the count at 2. `check` lets such a link change an id only if its target is no
  2021-22 number and its own number is no 2018-19 one.
- 100-10 is not linked (maintainer, 2026-12-24): by name, `OTHER_PEOPLE`, with an entry of its own, because
  the survey says the opposite. Same rename as the other unlinked ones.
- The three links by people and the new id for 104-10 are a named table, `LINKED_BY_PEOPLE`.
  `check` requires each and that all served ids differ, so 104-10 must move off `E_104010`. That id
  is one household's raw number and another's served id: a 2021-22 frame of it alone is refused by
  `id_walk` (`IdWalkError`), not guessed. No table, whole or for one wave, is like that;
  `derivation_inputs` passes `state='raw'`.

## 4 Measured (2026-12-24, base `726350aa9`)

2021-22: 6,622 households; 5,055 "Ménage panel", exactly those on a 2018-19 number.

| class | households | in the old crosswalk |
|---|---|---|
| cover records the 2018-19 number, somebody remains | 4,563 | yes |
| cover records none, somebody remains | 460 | no |
| by people, to another number (95-11, 104-2, 479-11) | 3 | two yes, under their own number |
| not flagged, but the cover records the 2018-19 number | 2 | no |
| *unlinked:* every pre-loaded member gone | 26 | 22 yes, 4 no |
| *unlinked:* no pre-loaded member (`E_476008`), cover records none | 1 | no |
| *unlinked:* number taken by its own household (104-10) | 1 | yes |
| *unlinked:* other people, though recorded as still members (100-10) | 1 | yes |

So 5,028 are linked and 29 are not.

`s00q07f1/f2` is filled on 4,589 panel households, always equal to the current number, and
exactly where `s00q07e` = Oui. The other 466: 330 Non, 136 blank.

Current members matched one to one to the 2018-19 roster (sex, birth year within one year), same
number against the next household of the grappe: the 26, 7 and 6 of 92; `E_476008`, 0 and 2 of 7;
the other 5,028, 20,113 (68.3%) and 4,970 (16.9%) of 29,451 (the best pairing;
pairing in list order gave the 20,028 and 4,933 stated before the review).

The files do not show that another family moved in. Of a person not on the list the roster asks
`s01q00d` (1 new, 2 forgotten in 2018-19). Present heads: of the 26, 16 forgotten, 8 new, 2 blank;
`E_476008` blank; of the 5,028 linked, 4,855 on the list, 89 forgotten, 75 new, 9 blank. Of the 92
people in the 26, 47 are coded forgotten; in 8 households everybody. On all 26 as many people are
recorded as gone as the 2018-19 roster has (in 23 the same member numbers; 7-1, 18-9 and 109-3 are
renumbered). Notes that the list was wrong (`s01q00b_autre`): 244-12, 372-7, 374-8, 400-6, 16 people.

By people (people of 2018-19 matched on sex and birth year within one year / exactly):

| household (people now) | own number | linked to | next best |
|---|---|---|---|
| 95-11 (9) | 0 of 2 | 95-4: 5 of 6 / 3 | 95-3: 5 of 8 / 0, its people still there; 95-2: 4 of 6 / 3 |
| 104-2 (5) | 0 of 2 | 104-10: 3 of 4 / 2 | 104-11: 3 of 9 / 0, its people still there |
| 479-11 (5) | 0 of 1 | 479-6: 3 of 4 / 2 | 479-8 and 479-9: 2 of 4 |
| 104-10 (4) | 0 of 4 | an id of its own | 104-11: 1 of 9 |

95-2 was found after the maintainer's answer. 95-11 and 95-2 of 2018-19 share the head (a man born 1968)
and his wife (1982) exactly, a daughter (2003, then 2004) and a son (2008); 95-2's mother (1943) and
a son (2013) are missing. Against 95-4 only a girl of 1 is missing, and the son of 2015 matches. The
number 95-2 is held in 2021-22 by people who resemble its list little (2 of 6). Reported.

**4,591 against 4,589.** 4,591 covers record a 2018-19 number, and all 4,591 numbers exist in
2018-19. 4,589 of them are flagged "Ménage panel" (4,565 linked, 22 of the 26, 104-10 and 100-10). The other two are
flagged "Ménage non-panel":

| 2021-22 | names | roster 2018-19 (sex, birth year) | roster 2021-22 |
|---|---|---|---|
| (456, 24) | (456, 8) | man 1981 | man 1981 |
| (464, 23) | (464, 7) | man 1983, woman 1990, boys 2015 and 2018 | the same four |

The flag is wrong for these two: both say they were interviewed in 2018/19 (`s00q07d`) and live in
the same dwelling (`s00q07e`), the only two of the 1,567 "non-panel" households with a yes to
the first; every member matches and is recorded as still a member (`s01q00aa` = 1). The old
numbers are not in use in 2021-22, and the new ones were not in use in 2018-19 (grappe 456 had
numbers 1 to 12, grappe 464 up to 14). Both are Niamey Urbain in both rounds. `panel_weight` is
`poids`, as for every household.

Stratum changes across the boundary: 35 households, none among the 29 or the five linked to another number,
so 35 of 5,028.

Builds of `f3d00c2ee` against `98642e781` (2026-12-24); hashes at `7403059e0`, whose code is the same.
100-10 was still linked then; the runs with its own id are below the list.

- Cold, all 25 tables: after renaming the 33 ids in base's 2021-22 rows, every table is equal, row for
  row and value for value; `Feature()` serves the same number of rows.
- Warm, a second time in the process, and with `assume_cache_fresh=True`: equal to the cold build.
  Cold requests of 2021-22 alone: equal to the slice of the full build, except
  that in `plot_features`, `plot_inputs`, `sample` and `shocks` alone some columns or dtypes differ, as they
  do in base; the four equal base's once the ids are renamed.
- Cache hashes (every country, config only): 26 of 588 country-table and 104 of 2,495 wave-table
  hashes move, all Niger's and all of its; 0 of 53 build fingerprints. That it moves is the
  positive control.
- Issue 2401's new table (`planned_crop_sales`), on a scratch merge with `4f3d1f62d`: 14 of the 28 appear
  under their `E2_` id, none under the raw one, and no 2021-22 id outside the crosswalk equals a
  2018-19 id. No conflict with it or with development `555f16471`.
- The first cold build failed in `subjective_well_being`: s20a has blank rows for 95-4 and 479-6, which
  are now other households' ids, and `id_walk` refused the wave. Base served 6,545 rows and none of
  them blank. The wave now drops rows without an answer before the walk (`f3d00c2ee`); the test
  reads the raw form. Burkina Faso has no number off the cover and Senegal none that is a target.
- Tests with data: 489 passed, 3 skipped (two Uganda tests and one about Burkina Faso's rankings, which
  say so), at `06e78c9f1`; the new tests and `test_ehcvm_7day.py` again at `f3d00c2ee`: 252 passed.
- Mutants, 16, each caught in the end (failed tests): an unlinked household left on its 2018-19 id (1, in the
  served tables alone), a link missing from `panel_ids.json` (1, likewise), an own id in another form
  (5), an unlinked household linked again (7), the rule with anybody gone for everybody (10), no guard against
  stray ids (2), 104-2 back on its number (7), 95-11 and 479-11 back (5), 104-10 left on its number (8),
  476-8 linked (4), a fifth household by name (2), 95-11 linked to 95-3 (2), any household allowed to
  change its id (3), two households allowed under one id (1), `subjective_well_being` keeping the blank
  rows (1), and `head_s01q00d` taken from any member: this one passed at first, and `7403059e0` compares
  the head's own code (2).

With 100-10 (scratch commit `c3795679b`: this branch without its last text edits; base `98642e781`):

- Cold, all 25 tables: after renaming the 34 ids in base's 2021-22 rows, every table is equal, row for
  row and value for value. Warm, a second time in the process, with `assume_cache_fresh=True`, and cold
  requests of 2021-22 alone: as above.
- Tests with data: the new test file and four neighbours, 279 passed, 1 skipped (it says so).
- Mutants, 4, each caught (failed tests): 100-10 left on its 2018-19 id (1, in the served tables alone), linked
  again (4), 86-11 unlinked too (3), a household named without the panel flag or without members
  allowed (1).
- Cache hashes, at `b636b3f90`: the same 26 of 588, 104 of 2,495 and 0 of 53 move.

One existing test changed. `test_gh1917_ehcvm_shocks_occurrence.py` invents a Niger household 7-1,
one of the 27. Its expected frame did not have the crosswalk applied and the country read does, so
the unit tier failed there (and only there).

### The linked households whose lists agree least

Asked because in Mali 11 households looked like other families under a panel number. 302 of the 5,029
linked before 100-10 was taken out have nobody left whose sex and birth year match within one year. Most are the same families with a
badly recorded age: of their 605 people recorded as still members, taken by their place in the list,
98.3% have the sex of 2018-19 and 87% the relation to the head, and 20% a birth year within two. (The other
linked: 99.4%, 96% and 86%. A random household of the grappe: 62.6%, 75% and 21%.)

In 13 linked households with two or more people still there, half or fewer agree in sex. Read one by one:

- the same family, by relations and the order of the children: 19-12, 46-6, 67-2, 107-3, 411-12, 451-12,
  453-12, 465-10, 467-6, 493-3;
- unclear, and they keep their link: 86-11, 474-5;
- 100-10 has two other people: a man of 30 and his wife of 20 in 2018-19; now a woman born 1965 and her
  daughter born 2004. The roster records both as "still a member". Not linked
  (maintainer, 2026-12-24).

## 5 Not done

- 180003 is doubtful and left as it is: 4 of the 8 people of 180-12 against 1 of its own 5, each one year
  off; all five present people are recorded as still there, and 180-12 is in 2021-22 itself.
- 476008 stays unlinked, although it is blank whether its present head was forgotten or is new.
- `panel_weight` stays `poids` for all 6,622 households; one ruling for the EHCVM countries
  together is pending.

## 6 Draft PR body

> **Niger 2021-22: a household with nobody left from the 2018-19 list has its own id**
>
> Addresses #2425.
>
> The 2021-22 cover flags 5,055 households "Ménage panel". The crosswalk listed 4,589 of them; the
> other 466 shared an id with a 2018-19 household only because the number is the same.
>
> - 27 have nobody left from the 2018-19 list. They now have an id of their own, `E2_` and the
>   digits, in every 2021-22 table. In 26 the roster records every pre-loaded member as gone;
>   (476, 8) has no pre-loaded roster, and none of its people is among those of 2018-19.
> - Four households go by their people, not by their number: 95-11 is 2018-19's 95-4, 104-2 is
>   104-10, and 479-11 is 479-6. These are likely, not certain. Today's 104-10 has an id of its own.
> - 100-10 is not linked, although the cover calls it the same household and the roster says that
>   both its people are still there: in 2018-19 a man of 30 and his wife of 20, now a woman born 1965 and her daughter born 2004.
> - Two households are linked against the panel flag, to (456, 8) and (464, 7): the cover says they
>   were interviewed in 2018/19 and records the old number, and every member matches.
> - The other 5,023 keep their id, and `panel_ids.json` now lists them all.
>
> 5,028 households are linked, 29 flagged ones are not.
>
> The files do not show that another family lives in the 26: 16 of their present heads are coded
> "forgotten in 2018-19". The entries and the documentation say so, and the inputs mark each
> household.
>
> The 2021-22 files also hold blank forms under 347 numbers that are not on the cover. Two of those
> numbers, 95-4 and 479-6, are now the ids of today's 95-11 and 479-11. A blank form has no answer and
> was never served; `subjective_well_being` now drops it before the ids are linked, and no table
> keeps one under the new id.
>
> In a cold build only the ids of these 34 households change: no row or value moves, and the three
> earlier waves are untouched. The script that writes the crosswalk refuses one that leaves another
> 2021-22 household on a 2018-19 id. `panel_weight` is unchanged; one ruling for the EHCVM countries
> together is pending. Every Niger cache rebuilds once; no other country's does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

**After the review of `60c637a54` (2026-12-24).** The review asked for one change: `tests/test_ehcvm_plot_inputs_identity.py`
built its expected 2021-22 ids from grappe and menage and failed with data for the renamed households. Without credentials it is
skipped, so the unit tier does not show it, and this ledger's list of tests did not name it. The expected ids now go through
`updated_ids`. The served data and the crosswalk did not change.

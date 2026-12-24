# Prior-Art Ledger -- issue 2425, Niger: households with nobody left from 2018-19

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Niger what Benin does. A household is linked if the survey marks it
as a repeat and at least one earlier member remains. Between the two EHCVM waves, unlink the 27
2021-22 households in which nobody remains (26 whose whole pre-loaded 2018-19 roster has left, 1
without a pre-loaded roster), link two households against the flag, and state in the crosswalk the
households linked only because the id string is the same. The audit is issue 2425; issue 2430
will set one policy for every country. The ECVMA panel (2011-12, 2014-15) is out of scope.

## 2 Machinery reused

| what | where | use |
|---|---|---|
| Benin's rule, entry and tests | `Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `tests/test_benin_panel_ids.py` | same rule, same entry form |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py` | the rename to `E2_...` |
| `Country.derivation_inputs` | `lsms_library/country.py` | re-keys the inputs to served ids |

## 3 Decisions

- The 27 get a moving entry in `updated_ids['2021-22']` (`'E_7001'` -> `'E2_7001'`) and no entry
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
  `EXPECTED` pins the count at 2. These are the only links that change an id. `check` lets a link do
  that only if its target is no 2021-22 number and its own number is no 2018-19 one, so nothing
  chains or merges.

## 4 Measured (2026-12-24, base `726350aa9`)

2021-22: 6,622 households; 5,055 "Ménage panel", exactly those on a 2018-19 number.

| class | households | in the old crosswalk |
|---|---|---|
| cover records the 2018-19 number, somebody remains | 4,567 | yes |
| cover records none, somebody remains | 461 | no |
| not flagged, but the cover records the 2018-19 number | 2 | no |
| *unlinked:* every pre-loaded member gone | 26 | 22 yes, 4 no |
| *unlinked:* no pre-loaded member (`E_476008`), cover records none | 1 | no |

So 5,030 are linked, 461 of them by their own number alone and 2 under a new number.

`s00q07f1/f2` is filled on 4,589 panel households, always equal to the current number, and
exactly where `s00q07e` = Oui. The other 466: 330 Non, 136 blank.

Current members matched one to one to the 2018-19 roster (sex, birth year within one year), same
number against the next household of the grappe: the 26, 7 and 6 of 92; `E_476008`, 0 and 2 of 7;
the other 5,028, 20,028 (68.0%) and 4,933 (16.7%) of 29,451.

**4,591 against 4,589.** 4,591 covers record a 2018-19 number, and all 4,591 numbers exist in
2018-19. 4,589 of them are flagged "Ménage panel" (4,567 linked, 22 of the 26). The other two are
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

Stratum changes across the boundary: 35 households, none among the 27 or the 2, so 35 of 5,030.

Cold builds, base against head, all 25 tables: after renaming the 29 ids in base's 2021-22 rows,
every table is equal, row for row and value for value; `Feature()` serves the same number of rows.
The 29 appear in 21 of the 25 tables, all 29 in `sample`.

Cache hashes (every country, base against head, config only): 26 of 587 country-table hashes and
104 of 2,489 wave-table hashes move, all Niger's and all of Niger's; 0 of 52 build
fingerprints. Niger moving is the positive control.

Issue 2401's new table (`planned_crop_sales`), built on a scratch merge with `2322c1ddf`: the merge
has no conflict, 14 of the 27 appear under their `E2_` id, none under the raw one, and no 2021-22
id outside the crosswalk equals a 2018-19 id.

Mutants (each fails the new tests). Caught by the served-table test alone: an unlinked household
left on its 2018-19 id, a link missing from `panel_ids.json`, and (456, 24) and (464, 23) left out
of both files. Caught by the tests on the files and the rule: `E_476008` or one of the 26 linked
again in both files (the served tables then agree with the files, so that test alone passes); an own
id of another form; "anybody gone" for "everybody gone"; a repeat without a pre-loaded roster
linked; a link to any other number allowed; the stray check removed from the generator.

One existing test changed. `test_gh1917_ehcvm_shocks_occurrence.py` invents a Niger household 7-1,
one of the 27. Its expected frame did not have the crosswalk applied and the country read does, so
the unit tier failed there (and only there).

`check_panel_consistency` passes every check; households in both EHCVM waves: 5,030
(3,530 in both ECVMA waves, as before).

## 5 Not done

- `panel_weight` stays `poids` for all 6,622 households; one ruling for the EHCVM countries
  together is pending.

## 6 Draft PR body

> **Niger 2021-22: a household with nobody left from 2018-19 has its own id**
>
> Addresses #2425.
>
> The 2021-22 cover flags 5,055 households "Ménage panel". The crosswalk listed 4,589 of them; the
> other 466 shared an id with a 2018-19 household only because the number is the same.
>
> - 27 have nobody left from 2018-19. They now have an id of their own, `E2_` and the digits, in
>   every 2021-22 table. In 26 the roster records every pre-loaded member as gone; (476, 8) has no
>   pre-loaded roster, and none of its 7 people is among the 3 of 2018-19. 22 of the 27 were linked
>   in the crosswalk.
> - 461 others are now listed in `panel_ids.json`.
> - Two households are linked against the panel flag, to (456, 8) and (464, 7): the cover says they
>   were interviewed in 2018/19 and records the old number, and every member matches. They now have
>   their 2018-19 ids.
> - 4,589 EHCVM links become 5,030.
> - The script that writes the crosswalk refuses one that leaves a 2021-22 household outside it on a
>   2018-19 id.
>
> In a cold build only those 29 ids change: no row or value moves, and the three earlier waves are
> untouched. `panel_weight` is unchanged; one ruling for the EHCVM countries together is pending.
> Every Niger cache rebuilds once; no other country's does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

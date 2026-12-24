# Prior-Art Ledger -- issue 2425, Niger: households with nobody left from 2018-19

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Niger what Benin does. Between the two EHCVM waves, unlink the 26
2021-22 households whose whole pre-loaded 2018-19 roster has left, and state in the crosswalk the
households linked only because the id string is the same. The audit is issue 2425; issue 2430
will set one policy for every country. The ECVMA panel (2011-12, 2014-15) is out of scope.

## 2 Machinery reused

| what | where | use |
|---|---|---|
| Benin's rule, entry and tests | `Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `tests/test_benin_panel_ids.py` | same rule, same entry form |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py` | the rename to `E2_...` |
| `Country.derivation_inputs` | `lsms_library/country.py` | re-keys the inputs to served ids |

## 3 Decisions

- The 26 get a moving entry in `updated_ids['2021-22']` (`'E_7001'` -> `'E2_7001'`) and no entry
  in `panel_ids.json`. One edit reaches every table; both waves share `niger.i`, so a prefix in
  the build would mean editing every wave script and inputs function. A key of `updated_ids` is
  therefore not necessarily a link; the links are `panel_ids.json`.
- `panel_ids.py` is now safe to import, because the registry names functions in it. The ECVMA
  block moved into `ecvma_links()` with its logic unchanged; its 3,529 links are identical, in
  the same order (pinned by hash in the test).
- `E_476008` is listed in the crosswalk (462, not 461) although no pre-loaded member remains:
  nobody is recorded as gone, so the ruled condition does not reach it, and an unlisted household
  may not share a 2018-19 id. Reported for a ruling.

## 4 Measured (2026-12-24, base `726350aa9`)

2021-22: 6,622 households; 5,055 "Ménage panel", exactly those on a 2018-19 number.

| class | households | in the old crosswalk |
|---|---|---|
| cover records the 2018-19 number, somebody remains | 4,567 | yes |
| cover records none, somebody remains | 461 | no |
| cover records none, no pre-loaded member (`E_476008`) | 1 | no |
| every pre-loaded member gone | 26 | 22 yes, 4 no |

`s00q07f1/f2` is filled on 4,589 panel households, always equal to the current number, and
exactly where `s00q07e` = Oui. The other 466: 330 Non, 136 blank.

Current members matched one to one to the 2018-19 roster (sex, birth year within one year), same
number against the next household of the grappe: the 26, 7 and 6 of 92; `E_476008`, 0 and 2 of 7;
the other 5,028, 20,028 (68.0%) and 4,933 (16.7%) of 29,451.

Two "Ménage non-panel" households record a 2018-19 number: (456, 24) names (456, 8) and (464, 23)
names (464, 7). Their own numbers are new, so no id is shared. Not linked, as before.

Stratum changes across the boundary: 35 households, none among the 26, so 35 of 5,029.

Cold builds, base against head, all 25 tables: after renaming the 26 ids in base's 2021-22 rows,
every table is equal, row for row and value for value; `Feature()` serves the same number of rows.
The 26 appear in 21 of the 25 tables, all 26 in `sample`.

Cache hashes (every country, base against head, config only): 26 of 587 country-table hashes and
104 of 2,489 wave-table hashes move, all Niger's and all of Niger's; 0 of 52 build
fingerprints. Niger moving is the positive control.

Issue 2401's new table (`planned_crop_sales`), built on a scratch merge with `2e21ea656`: the merge
has no conflict, 14 of the 26 appear under their `E2_` id, none under the raw one, and no 2021-22
id outside the crosswalk equals a 2018-19 id.

Mutants (each fails the new tests): an unlinked household left on its 2018-19 id, and a link
missing from `panel_ids.json` (both caught by the served-table test alone); an own id of another
form; an unlinked household linked again; "anybody gone" for "everybody gone"; the stray check
removed from the generator.

`check_panel_consistency` passes every check; households in both EHCVM waves: 5,029 (EHCVM; 3,530 for ECVMA, as before).

## 5 Not done

- `panel_weight` stays `poids` for all 6,622 households; one ruling for the EHCVM countries
  together is pending.
- `E_476008`, the one linked household without a pre-loaded roster: the head was a woman born in
  1949 and is now a man born in 1959; 0 of 7 members match (2 in the best other household).

## 6 Draft PR body

> **Niger 2021-22: a household with nobody left from 2018-19 has its own id**
>
> Addresses #2425.
>
> The 2021-22 cover flags 5,055 households "Ménage panel". The crosswalk listed 4,589 of them; the
> other 466 shared an id with a 2018-19 household only because the number is the same.
>
> - 26 have nobody left from 2018-19 (the roster records every pre-loaded member as gone). They now
>   have an id of their own, `E2_` and the digits, in every 2021-22 table. 22 of them were linked in
>   the crosswalk.
> - 462 others are now listed in `panel_ids.json` (4,589 EHCVM links become 5,029).
> - The script that writes the crosswalk refuses one that leaves a 2021-22 household outside it on a
>   2018-19 id.
>
> `E_476008` stays linked but is doubtful: it has no pre-loaded member, and nobody in it matches
> 2018-19.
>
> In a cold build only those 26 ids change: no row or value moves, and the three earlier waves are
> untouched. `panel_weight` is unchanged; one ruling for the EHCVM countries together is pending.
> Every Niger cache rebuilds once; no other country's does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

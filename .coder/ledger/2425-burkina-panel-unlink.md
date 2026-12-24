# Prior-Art Ledger -- issue 2425, Burkina Faso: households with nobody left from the 2018-19 list

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Burkina Faso what Benin does. Unlink the 14 households of the
2021-22 panel component whose whole pre-loaded 2018-19 roster has left. Later the same day, by
name: 457040 -> 457096, 166041 -> 166096 and an id of its own for today's 457042; the 14 stay
unlinked although most of their heads are coded "forgotten in 2018-19". The audit is issue 2425;
issue 2430 will set one policy for every country.

## 2 Machinery reused

| what | where | use |
|---|---|---|
| Benin's rule, entry and tests | `Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `tests/test_benin_panel_ids.py` | same rule, same entry form |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py` | the rename to `E2_...` |
| the held-target assertion | `Burkina_Faso/_/panel_ids.py` (GH #1245) | kept, now in `check()` |
| `Country.derivation_inputs` | `lsms_library/country.py` | re-keys the inputs to served ids |

## 3 Decision: rename, do not merely drop

The 14 get a moving entry in `updated_ids['2021-22']` (`'467019'` -> `'E2_467019'`) and no entry
in `panel_ids.json`. Households were renumbered between the rounds, so a raw 2021-22 number can be
another household's 2018-19 id. `467019` and `457042` are: another 2021-22 household is linked to
each. Dropping the entry alone would have served two households under one id; the generator's
held-target check refuses that. And `562078` is the 2018-19 id of the household it is unlinked
from, which kept its number. A key of `updated_ids` is therefore not necessarily a link; the
links are `panel_ids.json`.

`panel_ids.py` is now safe to import, because the registry names functions in it. Of the
3,212 remaining links 3,210 are identical to the old ones; 80 go onto a number another household
leaves.

One frame `id_walk` cannot read: a wave holding only 2021-22 rows of raw `467019` and `457042` (or
of the two households served under those ids). It says nothing about whether it was walked, and
is refused (`IdWalkError`). No table is like that; `derivation_inputs` passes `state='raw'`.

## 4 Measured (2026-12-24, base `726350aa9`)

3,227 panel households: 14 with every pre-loaded member gone, 8 with no pre-loaded member, 3,205
with somebody left. The cover (`s00q07d`) calls all 14 a panel household interviewed in
2018/2019; 12 say the same dwelling; 2 are "ménage de remplacement".

Current members matched one to one to the named household's 2018-19 roster (sex, birth year within
one year), against the next household of the grappe:

| group | households | members | named household | next household |
|---|---|---|---|---|
| the 14 | 14 | 81 | 9 (11.1%) | 16 (19.8%) |
| no pre-loaded member | 8 | 67 | 26 (38.8%) | 9 (13.4%) |
| the others | 3,205 | 22,214 | 13,370 (60.2%) | 3,583 (16.1%) |

(Under the cover's number; the three by name are among the others.)

The files do not show that another family moved in. Of a person not on the list the roster asks
`s01q00d` (1 new, 2 forgotten in 2018-19). Present heads of the 14: 13 forgotten, 1 new; of the
3,204 linked households with a list: 3,122 on the list, 57 forgotten, 25 new. Of the 81 current
members 75 are coded forgotten; in 10 households everybody. A forgotten person is not on the list
by definition, so the 11.1% is no evidence against them. On all 14 the list was whole: the people
recorded as gone (`pid`) are the 2018-19 roster (`s01q00a`). Notes that the list was wrong
(`s01q00b_autre`): 167-53, 328-4, 388-119, 486-9, 15 people.

By name (then / matched on sex and birth year within one year):

| household | the cover's | its people's |
|---|---|---|
| 457-40 | 457-85: 1 of 6 | 457-96: 4 of 4, all exact, same relationships |
| 166-41 | 166-19: 0 of 2 | 166-96: 3 of 5, the wife within two years, same relationships |
| 457-42 | 457-96: 0 of 4 | none; possibly 457-36: 3 of 7, 4 within four years, all with their relationships, or 457-85: 2 of 6, 4 within four years, none with its relationship |

For and against each is in the registry entry. 166-41 is less sure than 457-40: its religion changed (4
Christians and 1 Muslim, now 5 Muslims; 27 of the 743 Christian heads found again changed so), and
304 of the 3,227 households have at least three people and 60% of the list of a household their cover does
not name (sex, birth year within one year, relationship).

Stratum changes across the boundary: 42 households, none among the 15, so 42 of 3,212.

Builds and tests of `a545e8983` against `98642e781` (2026-12-24):

- Cold, all 27 tables: after renaming the 17 ids in base's 2021-22 rows, every table is equal, row for
  row and value for value; `Feature()` serves the same number of rows.
- Warm, a second time in the process, and with `assume_cache_fresh=True`: equal to the cold build.
  Cold requests of 2021-22 alone hold the same rows and values as that slice of the full build; five
  tables order them differently and `crop_production` lacks four columns only other waves have. Base
  does the same, and its one-wave frames equal the head's once the ids are renamed.
- Cache hashes (every country, config only): 28 of 588 country-table and 84 of 2,495 wave-table
  hashes move, all Burkina Faso's and all of its; 0 of 53 build fingerprints. That it moves is the
  positive control.
- Issue 2401's new table (`planned_crop_sales`), on a scratch merge with `4f3d1f62d`: 6 of the 15 appear
  under their `E2_` id, none under the raw one, and no 2021-22 id outside the crosswalk equals a
  2018-19 id. No conflict with it or with development `555f16471`.
- Tests with data: 899 passed, 2 skipped (two Uganda tests that say so).
- Mutants, 11; each must fail the new tests. Caught by the served-table test alone: an unlinked household left on its
  2018-19 id, a link missing from `panel_ids.json`. Caught by the tests on files and rule: an own id
  of another form; an unlinked household linked again; "anybody gone" for "everybody gone"; 457-40 and
  457-42, or 166-41, back on the cover's number; a fourth household by name; 457-42 linked to 457-85.
  Two survive. Without the generator's last check on stray ids nothing changes, as no input reaches
  it. `head_s01q00d` taken from the last member instead of the head gives the same values for the 14: only
  three of them have mixed codes, and in those the last member has the head's. In the inputs of the entry
  by name it does not: 166-41 and 457-40 go from blank to 2, which is wrong, as both heads are on the
  list. The second review found this; the test now pins that column for the three.

## 5 Not done

- 457-42's possible earlier households, 457-36 and 457-85, are named in the registry entry for the
  later household-lineage table; not linked (maintainer).
- In 7 linked households with two or more people still there, half or fewer have the sex of 2018-19.
  Read one by one, 72-128, 179-110, 269-19, 515-103 and 27-7 are the same families; 216-1 (`216019`) and 314-92
  (`3140160`) are unclear and keep their link.
- A search by people over all households. The reviews found more of the kind: 575-101 has all six
  people of 575-31, which nobody has in 2021-22, and is linked to 575-29. It follows for the four
  EHCVM panel countries together.
- Doubtful, left as they are: 405-64 (`4050112`: 5 of 7 of 405-110 against 2 of 9 of its own), 27-7
  and 115-55 below.
- The 8 with no pre-loaded member stay linked: nobody is recorded as gone. All 8 keep their
  2018-19 number, which only 477 of the 3,227 panel households do. Heads (`s01q02` = 1), sex and
  birth year, and current members matched / all:

  | household | head 2018-19 | head 2021-22 | members | best other household of the grappe |
  |---|---|---|---|---|
  | 115-10 | man 1954 | man 1954 | 1/4 | 2 |
  | 115-23 | man 1982 | man 1982 | 3/7 | 3 |
  | 115-90 | man 1969 | man 1969 | 4/10 | 3 |
  | 27-34 | man 1952 | man 1960 | 7/18 | 9 |
  | 115-30 | man 1970 | man 1979 | 5/8 | 3 |
  | 115-55 | man, by age 1962 | man, by age 1951 | 3/8 | 2 |
  | 115-59 | man, by age 1986 | woman 1992 | 3/7 | 4 |
  | 27-7 | man 1985 | man 1987 | 0/5 | 3 |

  27-7 is the same family by shape, though no birth year is within one: a man, two wives (1987 and
  1995, then 1985 and 1990) and a boy (2019, then 2017), with a girl born 2022 added. 115-10 too: a
  man (1954), his wife (1968, then 1962) and two sons (2000 and 2005, then 2002 and 2007). So in
  all 8 somebody seems to remain, which is the rule the maintainer gave on 2026-12-24.
- `panel_weight` stays `hhweight_panel` for the 15. The ruling in force (issue 1276, 3) gives it to
  the panel component and leaves the cross-section NA. One ruling for the EHCVM countries together
  is pending.

## 6 Draft PR body

> **Burkina Faso 2021-22: a household with nobody left from the 2018-19 list has its own id**
>
> Addresses #2425.
>
> 14 of the 3,227 panel households of 2021-22 have nobody left from the 2018-19 list: the roster
> records every pre-loaded member as gone. They are no longer linked, and have an id of their own,
> `E2_` and their 2021-22 number, in every 2021-22 table.
>
> The files do not show that another family lives there: 13 of the 14 present heads are coded
> "forgotten in 2018-19". The entry and the documentation say so, and the inputs mark each
> household.
>
> Three households are corrected by name, by their people: 457-40 is now `457096` (all four people
> match; its cover names 457-85), 166-41 is `166096` (its cover names a couple born 1936 and 1970), and
> today's 457-42, which had `457096`, has an id of its own. 3,212 households are linked, 15 are not.
>
> They need a new id, not only a missing link: 467019 and 457042 are other households' 2018-19 ids,
> and 562078 is the household's own.
>
> In a cold build only the ids of these 17 households change: no row or value moves, and the earlier
> waves and the 2021-22 cross-section are untouched. `panel_weight` is unchanged; one ruling for the
> EHCVM countries together is pending. Every Burkina Faso cache rebuilds once; no other country's
> does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

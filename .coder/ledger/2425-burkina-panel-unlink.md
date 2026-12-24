# Prior-Art Ledger -- issue 2425, Burkina Faso: households with nobody left from 2018-19

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Burkina Faso what Benin does. Unlink the 14 households of the
2021-22 panel component whose whole pre-loaded 2018-19 roster has left. 457085 (a probable swap)
is not approved. The audit is issue 2425; issue 2430 will set one policy for every country.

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
another household's 2018-19 id. One of the 14 is: another 2021-22 household is linked to `467019`.
Dropping the entry alone would have served two households as `467019`; the generator's
held-target check refuses that. A key of `updated_ids` is therefore not necessarily a link; the
links are `panel_ids.json`.

`panel_ids.py` is now safe to import, because the registry names functions in it. The 3,213
remaining links are identical to the old ones, 80 of them onto a number another household leaves.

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
| the others | 3,205 | 22,214 | 13,298 (59.9%) | 3,566 (16.1%) |

Stratum changes across the boundary: 42 households, none among the 14, so 42 of 3,213.

Cold builds, base against head, all 27 tables: after renaming the 14 ids in base's 2021-22 rows,
every table is equal, row for row and value for value; `Feature()` serves the same number of rows.
The 14 appear in 20 of the 27 tables, all 14 in `sample`.

Cache hashes (every country, base against head, config only): 28 of 587 country-table hashes and
84 of 2,489 wave-table hashes move, all Burkina Faso's and all of Burkina Faso's; 0 of 52 build
fingerprints. Burkina Faso moving is the positive control.

Issue 2401's new table (`planned_crop_sales`), built on a scratch merge with `2e21ea656`: the merge
has no conflict, 5 of the 14 appear under their `E2_` id, none under the raw one, and no 2021-22
id outside the crosswalk equals a 2018-19 id.

Mutants that fail the new tests: an unlinked household left on its 2018-19 id, and a link missing
from `panel_ids.json` (both caught by the served-table test alone); an own id of another form; an
unlinked household linked again; "anybody gone" for "everybody gone". One survives, and cannot
fail: the generator's last check (no unlisted 2021-22 household on a 2018-19 id). Every panel
household must be linked or carry an `E2_` id, and earlier checks refuse anything else, so the
last one is never reached with a bad crosswalk (tried on all 1,000 assignments of a three-household
example). It is kept because it states the rule.

## 5 Not done

- 2018-19 id `457085` (now numbered 457-40): still linked, no ruling.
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
- `panel_weight` stays `hhweight_panel` for the 14. The ruling in force (issue 1276, 3) gives it to
  the panel component and leaves the cross-section NA; it does not say what a panel household
  without a link gets. In Benin an unlinked household has NA. A question for the maintainer.

## 6 Draft PR body

> **Burkina Faso 2021-22: a household with nobody left from 2018-19 has its own id**
>
> Addresses #2425.
>
> 14 of the 3,227 panel households of 2021-22 have nobody left from 2018-19: the roster records
> every pre-loaded member as gone. They are no longer linked, and have an id of their own, `E2_`
> and their 2021-22 number, in every 2021-22 table. The other 3,213 links are unchanged.
>
> They need a new id, not only a missing link: households were renumbered between the rounds, and
> one of the 14 has a number that is another household's 2018-19 id.
>
> In a cold build only those 14 ids change: no row or value moves, and the earlier waves and the
> 2021-22 cross-section are untouched. `panel_weight` is unchanged; one ruling for the EHCVM countries together is pending.
> Every Burkina Faso cache rebuilds once; no other country's does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

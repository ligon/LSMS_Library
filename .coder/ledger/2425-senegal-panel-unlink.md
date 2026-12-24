# Prior-Art Ledger -- issue 2425, Senegal: households with nobody left from 2018-19

Per-task ledger; inherits `STANDING.md`. Search: `rg` and git (GitNexus did not connect).

## 1 Task

Maintainer, 2026-12-24: do in Senegal what Benin does. 305 households the 2021-22 cover flags
"Nouveau Ménage" sit on a 2018-19 `(grappe, menage)` and were served under that household's id
without being in the crosswalk. Unlink the 70 whose whole pre-loaded roster has left and the 10
with no pre-loaded roster; state the other 225 in the crosswalk. No 2021-22 household outside
the crosswalk may share an id with a 2018-19 household. The audit is issue 2425; issue 2430
will set one policy for every country.

## 2 Machinery reused

| what | where | use |
|---|---|---|
| Benin's rule, entry and tests | `Benin/_/panel_ids.py`, `Benin/_/derivations.yml`, `tests/test_benin_panel_ids.py` | same rule, same entry form |
| `id_walk`, `_walk_partition` | `lsms_library/local_tools.py` | the rename to `E2_...` |
| `Country.derivation_inputs` | `lsms_library/country.py` | re-keys the inputs to served ids |

## 3 Decision: the new id is an `updated_ids` rename

Benin can leave its households out of the crosswalk because every 2021-22 id there is prefixed
when built. Senegal's two waves share one id form. The 80 therefore get a moving entry in
`updated_ids['2021-22']` (`'4007'` -> `'E2_4007'`) and no entry in `panel_ids.json`.

- One edit reaches every table, script or YAML, present or future. A prefix in the build would
  mean editing `senegal.i` (which 2018-19 shares), each wave script and each inputs function;
  `Senegal/_/s16b_2021.py` also refuses a raw id that is not digits.
- `id_walk` can always tell a raw frame from a walked one here: 80 ids exist only before the
  walk, 80 only after it, none on both sides.
- Consequence: a key of `updated_ids` is not necessarily a link. The links are
  `panel_ids.json`. Nothing in the library reads `updated_ids` keys as links (`rg` sweep).

## 4 Measured (2026-12-24, base `726350aa9`)

Counts from the raw covers and rosters, equal to the audit's: 7,120 households in 2021-22;
6,127 "Menage Panel", all on a 2018-19 number, none with everybody gone; 993 "Nouveau Ménage":
225 members remain, 70 everybody gone, 10 no pre-loaded roster, 688 on a new number.

Current members matched one to one to the 2018-19 roster (sex, birth year within one year),
same number against the next household of the grappe:

| group | households | members | same number | next household |
|---|---|---|---|---|
| Menage Panel | 6,127 | 56,512 | 36,778 (65.1%) | 11,598 (20.5%) |
| the 225 | 225 | 1,652 | 965 (58.4%) | 342 (20.7%) |
| the 70 | 70 | 350 | 31 (8.9%) | 75 (21.4%) |
| the 10 | 10 | 52 | 19 (36.5%) | 8 (15.4%) |

The 10, as members now / matched / matched with the next household / members in 2018-19:
29003 1/1/0/1; 41008 1/0/0/1; 116011 4/0/1/1; 368003 11/4/3/9; 368006 7/1/0/3; 400012 1/1/0/1;
495005 18/10/4/33; 533006 4/0/0/1; 539008 4/1/0/2; 539010 1/1/0/1.

Cold builds, base against head, all 23 tables: after renaming the 80 ids in base's 2021-22 rows,
every table is equal, row for row and value for value; `Feature()` serves the same number of rows.

The 80 appear in 17 of the 23 tables, all 80 in `sample`. Four of the others hold 2018-19 only
and two (`cluster_features`, `community_prices`) have no household.

Cache hashes (every country, base against head, config only): 24 of 587 country-table hashes and
48 of 2,489 wave-table hashes move, all Senegal's and all of Senegal's; 0 of 52 build
fingerprints. Senegal moving is the positive control.

Issue 2401's new table (`planned_crop_sales`): its branch merges without conflict; it has no
Senegal rows to re-key.

Mutants (each fails the new tests): an unlinked household left on its 2018-19 id, and a link
missing from `panel_ids.json` (both caught by the served-table test alone); an own id of another
form; an unlinked household linked again; "anybody gone" for "everybody gone"; the stray check
removed from the generator.

`check_panel_consistency` passes every check; households in both EHCVM waves: 6,352.

## 5 Not done

- `panel_weight` stays `poids` for all 7,120 households. Benin's "NA for unlinked" was a separate
  ruling; one for the EHCVM countries together is pending.
- 404003, 585010 and 276005 (another 2018-19 household of the grappe fits far better) are
  linked as before.

### Open: link three of the 10 again?

Before the maintainer (asked by the coordinator, 2026-12-24). Head of 2018-19 and head of 2021-22,
sex and birth year, `s01q02` = 1 in both rosters; "members" is current members matched / all:

| household | head 2018-19 | head 2021-22 | members | best other household of the grappe |
|---|---|---|---|---|
| 495005 | man 1971 | man 1971 | 10/18 | 7 |
| 29003 | man 1973 | man 1973 | 1/1 | 1 |
| 539010 | man 1985 | man 1985 | 1/1 | 0 |
| 400012 | man 1987 | man 1986 | 1/1 | 0 |
| 539008 | man 1966 | man 1968 | 1/4 | 2 |
| 368006 | man 1949 | man 1952 | 1/7 | 1 |
| 368003 | woman 1952 | woman 1957 | 4/11 | 3 |
| 41008 | man 1946 | man 1956 | 0/1 | 0 |
| 116011 | man 1925 | man 2003 | 0/4 | 2 |
| 533006 | woman 1999 | man 1988 | 0/4 | 3 |

"Same sex and same birth year of the head" picks exactly the first three, so it can be written as
a rule rather than a list. The result would be 77 unlinked and 6,355 linked. One commit, touching:

- `Senegal/_/panel_ids.py`: the class, `EXPECTED`, the docstring; the 2018-19 roster becomes a source;
- `Senegal/_/panel_ids.json`, `updated_ids.json`: regenerated (3 entries each);
- `Senegal/_/derivations.yml`: the no-pre-loaded-roster entry (10 to 7), an entry for the 3, and
  "0 of the 6,352" (0 of 6,355: none of the 10 changes stratum);
- `Senegal/_/sampling.yml`: the same sentence;
- `Senegal/_/CONTENTS.org`: the table, the counts and the paragraph on the 10;
- `tests/test_gh2425_senegal_panel_unlink.py`: the constants and the oracle; this ledger.

Then a cold Senegal build and the new tests again.

## 6 Draft PR body

> **Senegal 2021-22: a household with nobody left from 2018-19 has its own id**
>
> Addresses #2425.
>
> The 2021-22 cover flags 993 households "Nouveau Ménage". 305 of them have the number of a
> 2018-19 household, so they were served under its id although the crosswalk did not list them.
>
> - 70 have nobody left from 2018-19 (the roster records every pre-loaded member as gone), and
>   10 have no pre-loaded member. These 80 now have an id of their own, `E2_` and the number,
>   in every 2021-22 table.
> - The other 225 keep some 2018-19 members. They stay linked, and `panel_ids.json` now says so
>   (6,127 links become 6,352).
> - The script that writes the crosswalk refuses one that leaves a 2021-22 household outside it
>   on a 2018-19 id.
>
> In a cold build only those 80 ids change: 23 tables, no row or value moves, 2018-19 untouched.
> `panel_weight` is unchanged; one ruling for the EHCVM countries together is pending.
> Every Senegal cache rebuilds once; no other country's does.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

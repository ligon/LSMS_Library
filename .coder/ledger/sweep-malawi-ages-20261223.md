# Prior-Art Ledger — Malawi 2016-17: an age for the panel people with no Visit 1 age

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
Serve an age for the people of the 2016-17 roster whose stated age is blank and whose birth month and year are recorded (maintainer, 2026-12-23;
found in the review of PR #2330, GH #2023). A stated age is never changed. Only Malawi's files.

## §2 What the definitions say
- `CONTENTS.org`, "Answered activities and the age threshold": `working_age` tests raw `hh_b05a >= 5`; 934 panel people have it blank. Unchanged here.
- `CONTENTS.org`, 2024-25 roster entry: do not impute the two missing IHS6 ages. They have no birth date, so this rule would not reach them.
- The panel asks the age at both visits: `hh_b05a` "Visit1", `hh_b06_3a` "Visit2" (Stata labels). Of the 934, 658 had one
  combined visit and 188 were new at Visit 2; the other 88 are unexplained (labels and counts only, the panel household form is not held). New to the notes.

## §3 Existing machinery
| symbol | where | use |
|---|---|---|
| `age_handler` | `local_tools.py` | called unchanged, only for a blank stated age (given both, it can replace the stated age by a fraction) |
| roster block with the panel cover | `Malawi/2024-25/_/data_info.yml` | the pattern: `dfs:`, `merge_how: left`, helper columns dropped by the hook |
| `Derivation` | registry | not used: on development no age computed from a birth date carries a key. The open `sweep/infant-ages-20261223` adds one, for Uganda babies born after the recorded interview; its other 396 carry none |

## §4 Measurements
Cold builds, one private root per arm: development `48f00fa28` against `1b742b570`. A later commit renames one
  helper and rewords comments; the roster and `household_characteristics` were rebuilt cold there and are identical.

- 27 tables. 25 are frame-equal, dtypes included. `household_roster`: 324,998 rows in the same order; 934 ages go from missing to a value, nothing else moves.
- `household_characteristics`: 71,749 to 71,914 rows. 165 households gained (646 people), 208 grew (274 people), none lost or shrank; 920 people in all.
- Stated against computed whole years: panel, 11,332 people at the first visit, 81.0% equal, all but 3 within one. Cross-section, 53,884, 80.2%, all but 1.
  With 2016 less the birth year the panel's 81.0% is 56.1%.
- The 934 against their Visit 2 age: 806 equal, 98 one lower, 30 one higher; 13 in another default age group, 12 of them counted.
- Hash probe: 27 of 575 country tables (all Malawi), 27 of 2,411 wave tables (all Malawi 2016-17), 0 of 48 build and 0 of 38 import fingerprints.
- Mutants: nominal year, nominal mid-2016 date, month ignored, stated ages overwritten (two forms), unrounded age, rounded age, Visit 1 date,
  code 99 read as a month, no check for an empty source column, ages left blank. Each fails a test.

## §5 Left to the maintainer
Serve the Visit 2 answer `hh_b06_3a` for the 934 instead of the computed age. The approval rested on the age being unrecorded; it is recorded.

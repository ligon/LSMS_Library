# Prior-Art Ledger — Malawi 2013-14 and 2016-17: the Visit 2 age where Visit 1 has none

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
Serve an age for the panel people whose Visit 1 age is blank (found in the review of PR #2330, GH #2023). Maintainer, 2026-12-23: the age they
stated at Visit 2 (`hh_b06_3a`), not one computed from the birth date, and 2013-14 in the same change. A Visit 1 age is never changed. Only Malawi's
files. An earlier commit of this branch served a computed age for 2016-17; nothing of it is left.

## §2 What the definitions say
- `CONTENTS.org`, "Answered activities and the age threshold": `working_age` tested raw `hh_b05a >= 5`. It now tests the age the roster serves.
- `CONTENTS.org`, 2024-25 roster entry: do not impute the two missing IHS6 ages. Same principle: only a stated age is served.
- `docs/guide/derivations.md`, the fit rule: a value served under a name implying another date can carry a key whose function is the identity. Not used
  here: the value is a survey answer, Malawi's roster has no `Derivation` column, and an entry without stamped rows would list `rows: 0` for 1,055 people. Disclosed
  in `CONTENTS.org`, `data_scheme.yml` and the two `data_info.yml`.

## §3 Existing machinery
| symbol | where | use |
|---|---|---|
| `_exec_declared_source_module` binding | both waves' `mapping.py` (GH #1260) | the shared hook is reached as `ihps_panel_cluster_features` is |
| per-file override in a `file:` list | `2016-17/_/data_info.yml` | reads the Visit 2 variable from the panel file only |
| `_people_last7days_block` | `malawi.py` | gains `roster_age_visit2=`; without it nothing changes |
| `sweep/infant-ages-20261223` | open branch | the same principle for the EHCVM countries: `working_age` tests the served age. No shared file |

## §4 Measurements
Cold builds, one private root per arm: development `ae2415eb1` against `c9332c124`; later commits change tests and documents only.
Development `da7d36234` was merged after that; the three tables that change, the hashes and the Malawi tests were checked again on the merged head.

- 27 tables; 24 are frame-equal, dtypes and `attrs` included.
- `household_roster`: 324,998 rows in the same order; 1,055 ages go from missing to a value (934 and 121), nothing else moves. Each equals `hh_b06_3a`.
- `household_characteristics`: 71,749 to 71,915 rows; 1,026 more people counted (920 and 106). Gained households 165 and 1 (648 people); 208 and 88 grew (378 people); none lost or shrank.
- `people_last7days`: 271,833 to 272,093 rows, all in 2016-17. `working_age` was missing for 674 people and is True for all of them; 260 people return, 213 False and 47 True,
  with no other answer. Nothing else moves.
- Hash probe (`da7d36234` against the merged head): 27 of 577 country tables and 162 of 2,420 wave tables, all Malawi; 0 of 50 build and 0 of 38 import fingerprints.
- The roster, `household_characteristics` and `people_last7days` are the same built cold, from development's cache, and with `LSMS_BUILD_BACKEND=make`; and
  each of the two waves requested alone equals its slice.
- All 27 tables built on the merged head over a copy of development's cache equal the cold candidate build.
- Review round 1 of PR #2348: an empty `hh_b06_3a` now stops `people_last7days` too. The split of the 1,055 by the cover page is 301 new, 656 combined visit, 98 neither; the
  roster file's own flag gives 301 / 665 / 89. The 9 between them are in 7 two-visit households.
- Mutants, 15, each failing a test: Visit 2 preferred, Visit 2 only, never filled, a blank Visit 2 served as 0, no check for an empty column, the helper column left in, months for
  years (each wave), a birth year for an age, the hook unwired (each wave), `working_age` on Visit 1 only, on months, ignoring its argument, or accepting a missing column.
- Tests: 201 files (every one that names Malawi, and the schema, age, residence and shard files): 8,050 passed, 2 failed. One is `test_gh1190_selected_farm_carrier.py`, which
  compares `malawi.py` with a frozen copy; the two new functions and the new keyword are now named there. The other, in `test_gh1228_malawi_cowpea_label.py`, refused a wave
  parquet whose stamp named other inputs, in a data root left by a run stopped half way. That is the failure of #2300, which development `da7d36234` fixes; it passes alone and on the merged head.
- `.github/pr_data_shards.json`: no entry. The served tests carry the `requires_s3` mark, which is settled at collection.

## §5 For PR #2330
Its counts for Malawi go from 1,133 people to 107 (2004-05 106, 2024-25 1): in all 21,977 people, 11,346 households, 56 rounds, 189 households not served.

## §6 Not done
`anthropometry.Age_months` read Visit 1 only and was missing for 167 measured people, all among the 1,055. Done since: Visit 2 fills them (GH #2023), and people measured at Visit 2
get the Visit 2 age (GH #2355, `2355-anthropometry-age-in-months.md`).

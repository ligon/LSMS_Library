# Prior-art ledger for Niger's five section 3E timing responses (#1529)

**Search tier used** — ripgrep and Git at c81767dac (#2527). The 27 December
2026 decision covers questions 3E.4–7 in the first 2011–12 interview.

## §1 Task, restated

Expose the month and year of first sowing or transplant, weeks to harvest,
number of cycles and weeks to second planting. Transport these five responses
as optional integers on the existing 575 household-crop lines across parcels.
Preserve zeros, 99 and implausible intervals. Keep the timing questions
separate from calculated dates, the area and yield.

## §2 Existing machinery

| Symbol | Location | Reuse and coverage |
| --- | --- | --- |
| `dryn`, `dry_df` | `Niger/2011-12/_/crop_production.py` section 3E | Numeric reader, exact-repeat filter, household-line identity. Extend the #2527 synthetic Stata test. |
| `_finish_crop_production` | `Niger/_/niger.py` | The four wave scripts use this typed projection. Keep the optional fields null outside 3E. |
| `derive_dry_season_cycle_total` | `Niger/_/niger.py`, #1462 and #1436 | Already reads 3E.6. Harvest amounts and their stamps stay as served. |
| `harvest_kg`, `yield_kg` | `transformations.py` | Compare existing measures with the base for both land keys. No new denominator. |
| `cycle_area_native` | `data_info.yml` and `Niger/_/data_scheme.yml` | R37(a) and #2161. Preserve all 41 missing answers, 60 zeros and one 99. |

## §3 Definitions and conventions in force

See STANDING.md §§3–4, CLAUDE.md, the canonical crop production entries,
Niger CONTENTS under #1462, #1529 and #2161, the #1529 archival and
cycle-test ledgers, and the #1045 harvest-start test. The 2010/11 dry
season is reported in the 2011–12 wave. The French and English first-visit
forms (p. 28) describe the first cycle. The released French area label
and the manual's wording leave the interpretation of 3E.8 open.

## §4 Invariants and assumptions

- The 576 source rows contain one exact repeat. Household and crop alone
  identify only 567 pairs. Preserve the reported line in `production_obs`.
- Keep 3E.7 missing on one-cycle lines. Preserve supplied weeks even when
  inconsistent with the survey calendar. No default day or common month.
- Preserve #1560 and #1571 sale windows, quantities, condition and code
  handling. Keep the common season unknown. No new derivation or plot join.

## §5 Reuse decision

Extend the native carrier, declaration and typed projection. Use the
existing producer and source path with no additional file or merge.
The generated Stata input and source-backed tests pass. The five columns
match each of the 575 reported lines through Country and Feature and stay
null on 48,467 other rows. Ordered hashes of prior columns, plot features,
harvest and both yield outputs agree with #2527. The strict warm read of
2021–22 alone passed. Eight targeted modules yielded 176 passes and nine
existing credential skips. Only Niger build hashes changed, 27 country
tables and 108 wave builds.

## §6 Open questions

The deployed CSPro and export rules for the 3E.8 area remain unknown.
That question does not block the five timing fields.

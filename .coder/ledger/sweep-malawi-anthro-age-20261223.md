# Prior-Art Ledger — Malawi anthropometry: Age_months from Visit 2 where Visit 1 has no age

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
167 measured people (10 in 2013-14, 157 in 2016-17) have no `Age_months`, because Visit 1 has neither their years nor their months. Maintainer, 2026-12-23: take
the Visit 2 answers (`hh_b06_3a`, `hh_b06_3b`), only there, unmarked. Follow-up of the roster change (`sweep-malawi-ages-20261223.md` §6), and stacked on it.

## §2 What the definitions say
- `Age_months` is the World Bank `cage`: years x 12, and the months only where years are blank. `Malawi/_/data_scheme.yml`.
- Whether the column should be years x 12 + months instead is a separate question for the maintainer. Not changed here.

## §3 Existing machinery
| symbol | where | use |
|---|---|---|
| `_age_months` | `malawi.py` | the same rule, applied to the Visit 2 pair |
| `first_stated_age` | `malawi.py`, from the roster change | Visit 1, else Visit 2 |
| `_anthropometry_block` | `malawi.py` | gains `age_visit2=`; without it nothing changes |

## §4 Measurements
Cold builds in private roots, `b5ae5afcc` against `f3b5056df`; later commits change tests, documents and the empty-column check of `people_last7days`.

- 27 tables; 26 are frame-equal, `attrs` included. `anthropometry`: 31,038 rows in the same order; 167 values of `Age_months` go from missing to an age (10 and 157), 24 of them 0,
  nobody is left without one, and nothing else moves.
- All 167 have years at Visit 2. 40 have no months, all aged 6 or more.
- They were measured at Visit 2 (36, Panel B with two visits) or in one combined visit (131). The roster file and the cover page agree on this for all of them. `CONTENTS.org` has
  the documents and the check against Module V's own age in 2013-14.
- The same table built cold, from the base's cache, and with `LSMS_BUILD_BACKEND=make`; each of the four waves requested alone equals its slice.
- Hash probe: 27 of 577 country tables and 162 of 2,420 wave tables, all Malawi; 0 of 50 build and 0 of 38 import fingerprints.
- Mutants, 13, each failing a test: each wave unwired, years and months swapped (each wave), Visit 2 preferred, Visit 2 only, never filled, months added to years, years not times 12,
  no check for an empty column, a check only when both are empty, an absent column accepted, the argument ignored.
- `test_gh1190_selected_farm_carrier.py` compares `malawi.py` with a frozen copy; the new keyword is named there.

## §5 Not done
- Panel B people with a Visit 1 age were measured at Visit 2 but have the Visit 1 age (1,135 in 2013-14, 709 in 2016-17). Unchanged.
- Months beyond the years: issue #2355.

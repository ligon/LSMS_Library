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


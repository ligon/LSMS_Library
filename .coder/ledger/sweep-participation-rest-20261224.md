# Prior-Art Ledger -- farm_participation, Malawi (rest), Uganda, Nigeria (GH #2211, 2026-12-24)

> Per-task ledger.  Inherits `STANDING.md`, `CLAUDE.md`,
> `sweep-agw-participation-20261221.md` and `sweep-tanzania-participation-20261224.md`.
> Rulings, mapping and the choices put to the maintainer:
> `SkunkWorks/farm_participation.org`.  Served semantics, wordings and counts:
> each country's `CONTENTS.org`, "farm_participation" (not repeated here).

**Search tier used:** ripgrep; GitNexus was not used.
**Branch:** `sweep/participation-rest-20261224`, base `7cb0322d0` plus the Tanzania branch.

## Reused

| need | machinery |
|---|---|
| spine, responses, disagreements, attrs | `lsms_library/farm_participation.py` |
| Uganda ids and visit seasons | `uganda._format_agsec_hhid`, `uganda.crop_visit_reference` |
| Nigeria rounds | `nigeria.PP_QUARTER`, `nigeria.PH_QUARTER` |
| Nigeria build path | the country-fallback route of `plot_labor` and `people_last7days` |

## New

- `Source.absent` / `absent_every`, and `(screen, variable)` routing: a
  household without a row is `not-asked` only where another file's answer says so.
- `assert_copies_equal(blank_ok=True)`: refuses a contradiction, allows a blank.
- `Uganda/_/uganda_participation.py`, `Nigeria/_/farm_participation.py`.

## Traps met

- A cover can hold answers for a household it records as not interviewed
  (Nigeria 2012-13: 113 of 113).  Test the status, not the cell.
- A visit-2 gate can hold a No for a visit that did not happen (Uganda 2010-11).
- Uganda's and Nigeria's Makefiles are pinned by digest: leave their text alone.
- The wave-script and country-script owners look for a literal
  `to_parquet(..., '<table>.parquet')` in the script itself; a helper that
  writes the file is not seen.
- Malawi's Module R repeats the household answer on every animal line.
- File labels can be cut short or reworded; the printed form decides the
  target (Nigeria 2010-11 `s11aq2`, Uganda 2009-10 `h19q2`).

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

- A blank gate can mean that the visit never happened.  Uganda 2018-19 releases
  no visit status, but its files are split by visit: use the visit's own rows.
- A printed skip is not evidence that a household was skipped; count the
  answers given after it first, by both link answers and by round.
- A manual can carry an earlier round's text (Uganda 2019-20's names 2004).
- Split blanks by whether the visit left a record before looking for a month
  pattern.  Uganda 2019-20 `hh_crp1`: 21 of the 34 without one were interviewed
  in March-May 2019; all 63 together hide it.

## After review round 1 of PR #2428

- `visit_record`, `if_visited` and `asked_after` in `uganda_participation.py`.
- 1,080 Uganda rows change from `no-answer` to `unobserved`; no other cell of
  Uganda's 135,202 rows changes.  970 are choice 15, 106 choice 16 (one of them
  2005-06's), 4 have a blank or missing link answer.
- Every `Season` of Uganda and Nigeria, and Malawi 2004-05's, is pinned.
- Build keys against development `98642e781`: 203 of its 588 tables, and the two
  new ones, so 205 of 590, in the same seven countries.
- Round 2 corrected two reasons (text only): the 2019-20 month pattern, and the
  2011-12 form's evidence against the 10 animal rows of 2009-10.

## Follow-up: the visit rule in 2019-20 and 2009-10 (approved 2026-12-24)

- One helper, `with_visits`, for 2009-10, 2018-19 and 2019-20.  Round one changed 88 rows
  from `no-answer` to `unobserved`: 2019-20 34 (`hh_crp1`), 9 (`hh_crp2`), 7 on
  each animal gate; 2009-10 5 (4A), 7 (4B), 4 on each animal gate.
- 2009-10's cover has `visit` (when the household form was completed): the
  gate's own visit on 6 of the 24, which stay `no-answer`.  So 82 of the 88 change.
  The same rule keeps 1021001107's 3 animal gates and 2015-16's H1710201 (3).
- Of the 110 put to the maintainer on 2026-12-24, 104 change to `unobserved`.
  In 2010-11 (103) and 2013-14 (1) there is no completed or partial visit-1
  status, relevant row or answer. The separate rule for visit 2 is unchanged.
- In 2009-10 the six files of Sections 3 to 5 list the same 5,792 parcels, so
  a row with only a parcel number is no record of a visit.  88 further blanks
  (24, 58, 2, 2, 2) rested on such rows alone: 63 now `unobserved`; the cover
  names the visit of the other 25, which stay. Applying the decision to those
  additional 63 is an inference. In all, 82 + 104 + 63 = 249 responses change.
- Write source paths out in the wave script.  A path built from a pattern is
  not in the wave's cache hash.

## Verification (2026-12-24)

- Built from an empty cache before (`335022c64`) and after (`d2e6cd759`): 85 of 86 frames identical in values and metadata.
  The 86th is Malawi's own `farm_participation`: 423,402 old rows unchanged, 61,391 added.
  Uganda `cluster_features` showed other build-time warnings in one arm; both commits give the same ones on one node.
- Build keys against `4594db1c9`: 203 of 586 country tables (Burkina Faso, Ethiopia, Malawi, Mali,
  Nigeria, Tanzania, Uganda), 0 `build_transforms_fingerprint`.
- 17 mutants of the builder, Uganda and Nigeria: 16 caught at once. The survivor (two copies of a
  question, only one of which explains a missing row) has a test now.

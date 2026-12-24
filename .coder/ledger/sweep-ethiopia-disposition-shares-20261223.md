# Prior-Art Ledger: Ethiopia crop_disposition, the shares, section 12 and the timing of a use (issue 2125)

> Branch `sweep/ethiopia-disposition-shares-20261223`, from development `4c6257649`.  Inherits
> `.coder/ledger/sweep-crop-disposition-20261221.md` (§6 questions 2 and 4, §9 item 5) and
> `sweep-crop-disposition-value-20261222.md`.

**Search tier used:** ripgrep and git (GitNexus unavailable on Savio).  Call sites swept with
`rg` before each edit: `value_disposition`, `gross_output_check`, `_screen_cells`,
`implausible_quantities`, `crop_disposition_uses`, `ethiopia_crop_disposition`.

## §1 Task

Three remaining parts of the issue, all ruled (@ligon 2026-12-21): the share questions (Q22 in
2011-12 to 2015-16, Q27 in 2018-19 and 2021-22) as rows with `Percent`, a column naming the
denominator, a period column and use names of their own, with no index change; the section 12
uses of tree, fruit and root crops in 2011-12 to 2015-16; a mark on the 2013-14 and 2015-16
uses asked as "was (or will be)".  A share must never be summed or valued as a quantity, and
existing rows keep their values.

## §2 Reused

| what | where | how |
|---|---|---|
| answer decoding, gates, responses | `lsms_library/crop_disposition.py` | unchanged (editing it would re-warm Mali and Burkina Faso) |
| the per-use record | `lsms_library/crop_disposition_uses.py`, `_/crop_disposition_uses.yml` | extended: share uses, a second section per wave (`also`) |
| section 12 sales as price donors | `crop_valuation.EXTRA_SALE_DONORS` (ruling Q8-4) | kept as they are; this table's copies set aside |
| Site Q's cells | `quantity_audit._screen_cells` | one more boundary, the question (`source_variable`) |
| the 12-month key's wording | `Ethiopia::crop_production::sect12-sale-period` | mirrored as `::crop_disposition::sect12-period` |

## §3 Built

- `share_consumed`, `share_sold`, `share_seed`, `share_paid_in_kind`, `share_animal_feed`,
  `share_other`: `Percent` as recorded, every amount column NA by construction.
- `percent_of` (`production`, `stock`): on every share row and wherever `Percent` is present.
- `use_timing` (`realised`, `realised-or-planned`, `planned`): on every row.
- Section 12 rows at `production_obs = reported:s12:<holder>:<code>`.
- `crop_valuation`: a share is not a reported amount (`share_not_amount`); `gross_output_check`
  drops share rows; this table's section 12 sales do not donate, because
  `crop_production`'s copies do.

## §4 Choices to confirm (made here and kept by the coordinator; not rulings)

1. Use names `share_<use>`, columns `percent_of` and `use_timing`.  The names
   were left open.  They were first `basis` and `period`; `consumption` has `Basis` and `Period`
   in other senses, and `period` is a recall occasion in other tables, so both were renamed.
2. The 2011-12 section 12 loss, asked in tenths, is served as a percentage (times 10, keyed).
   Read from the label ("Out of 10 units"), the manual ("in number 0 - 10 units") and the
   answers (510, all 0 to 10, median 3, against medians of 20 and 30 in the later waves).
   The printed form and the label disagree: the English form says "Out of 100 %".
3. Section 12's value of the loss (Q13) is not served: `Value` on this table is a sale's.
4. Where a holder lists a crop in both sections (61 lines in 2013-14, 40 in 2015-16), both are
   served.  The forms do not say whether they are the same harvest.
5. Section 12 sales donate from `crop_production` as ruled, not from the new rows.  The new
   rows hold a few more (2,713 against 2,594 in 2013-14; 2,627 against 2,608 in 2015-16).
   Switching would change values already served.

## §5 Corrected record

`Ethiopia/_/CONTENTS.org` said that the seed and loss uses of 2013-14 and 2015-16 include planned
ones.  Both forms ask what "was saved" for seed and what "was lost": they are `realised`.

## §6 Evidence

Cold builds in private roots, base `4c6257649` against this branch.

- `crop_disposition`: 310,184 rows -> 671,131.  Every earlier row is equal in every earlier
  column, dtype and order: default, valued, and valued with the shipped factor table.  New
  rows: 188,386 section 11 share rows, 93,396 section 12 share rows and 79,165 section 12 use
  rows.
- `use_timing` and `percent_of` are the only new columns; `use_timing` is on every row.
- The other 25 Ethiopia tables, and Mali's and Burkina Faso's `crop_disposition` (default and
  valued): frames, attributes and warnings equal.
- Hashes that move: 27 of 579 tables and 135 of 2,436 waves, all Ethiopia; 0 of 51 build and
  0 of 38 framework fingerprints.  Ethiopia rebuilds once.
- First build of the valued call moved 2 earlier rows of 2015-16 (consumption), because Site Q
  pooled the two sections.  Hence the question in `_screen_cells`; none move now.
- Repeated after the rename with development `490f2beb8` merged, base that commit: the earlier
  rows are equal in all three calls, and the rename moved no value.
- In a `Feature` frame both columns are strings, and NA for Mali and Burkina Faso, which declare
  `Percent` and serve it empty: nothing there lacks a denominator.
- Mutants: 13 code changes undone, one at a time, each make a test fail.

## §7 With PR #2332 and PR #2298 (`50b4fa008`, `7aed80171`)

Measured first in a scratch clone holding all three.  PR #2332 then merged, and development
`74a1a3f92`, then `490f2beb8`, is merged here; PR #2298 merges first, and its line and test
follow here once it has.

- Conflict with PR #2332: `crop_valuation.py`, two hunks, both sides kept.  None with PR #2298.
- Valuation: as here.  Holdout: a withheld household's section 12 sale is counted once, under
  `section_12_sales`.  That PR's served test counts sold rows of the frame and must leave out
  the `reported:s12:` ones (edited here).
- `sale_kg_check`: no share row enters; 7,525 section 12 sales are added, none compared (their
  kilograms are the quantity itself, or absent); the section 11 lines are unchanged.
- `household_crop_check`, 2018-19 and 2021-22: a blank share box reads as an unknown use and
  takes 2 of 8,860 compared household-crops out (both 2018-19).  One line that drops share
  rows restores them; the result for both waves then equals the one without the new rows
  (measured with the line).  Without it two of PR #2298's served tests fail, so the line and
  its test go in here after it merges, although git merges the two cleanly.
- Its "not checked" list for the three earlier waves gains section 12's crops: 13,842 -> 15,521,
  16,674 -> 16,743 and 15,710 -> 15,723 household-crops, with the line.
- With both edits the three PRs' tests pass together.

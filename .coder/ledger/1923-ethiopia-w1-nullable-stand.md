# Prior-Art Ledger — GH #1923

**Search tier used:** Git and ripgrep, with the independent W1 compiler replay.
Inherits `STANDING.md` sections 3 and 4 and the country `_/CONTENTS.org`.

## §1 Task, restated

Correct `intercropped` on Ethiopia 2011-12 `crop_production` rows whose
existing Section 3 plot-roster match has a blank mixed-stand flag. Keep the
current plot join, harvest rows and Section 11/12 sale behavior intact.

## §2 Existing machinery

| Symbol or contract | Evidence | Decision |
|---|---|---|
| `crop_production_for_wave` Section 3 fallback | `Ethiopia/_/ethiopia.py`, `ic_flag` arm; W1 `_/crop_production.py` sends `pp_s3q03` | Extend the existing nullable recode, not its join |
| `_yesno_bool_col` | `Ethiopia/_/ethiopia.py`, nullable plot recoder; explicitly fills missing *predicates* with False | Reuse the predicate rule. The helper itself treats an absent input column as all missing, unlike this required-field fallback |
| Crop observation and sale grain | `tests/test_ethiopia_crop_production_observations.py`, `tests/test_ethiopia_crop_production_sect12.py`, `tests/test_gh1457_ethiopia_multi_plot_sales.py` | Reuse existing synthetic compiler inputs and keep old output contracts |

## §3 Definitions and conventions

In the existing W1 fallback, code 1 maps to False and code 2 maps to True.
A missing or other-valued flag is not evidence for either interpretation.
No change to code labels or treatment of nonbinary reports is proposed.
This is a nullable data column, not a new observation or count.

## §4 Invariants

- Keep the existing `holder_parcel_field` join, first matching row and the
  required declared flag-column error. Don't alter plot identity or resolve
  competing roster entries.
- Keep every other output value, row key, order, dtype and attribute, and
  all Section 11/12 handling, unchanged.
- This task targets the W1 plot-roster fallback. The direct Section 9 flag
  path and other household/plot recoders are out of scope.

## §5 Reuse decision

Fix the two mask predicates in the existing fallback, following the prior
nullable recoder. No new mapping, aggregation or producer is needed. A
fixture invokes the actual compiler with present, blank, nonbinary and
unmatched flags, preserving the old outputs apart from the target column.

## §6 Open questions for the human

None for retaining a blank as missing. The separate Section 12 reporting
window and serving choice in #1570 are not part of this fix.

## Phase 3 source-free check

- W1 fallback — OK (§§2–5): the actual compiler fixture fails on the old
  blank mask and passes with explicit False predicates. The controls cover
  present codes 1, 2 and 3, an unmatched field and the required key error.
- Scope — OK (§4): only the W1 driver calls the roster fallback. W2–W5
  use their own direct Section 9 columns. The branch does not edit either
  driver path or the underlying sources.
- Pending: the exact five-input native candidate replay must match the
  baseline except on the independently identified blank flag rows.

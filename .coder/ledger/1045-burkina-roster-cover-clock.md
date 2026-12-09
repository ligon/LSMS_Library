# #1045 Burkina Faso EHCVM roster visit-1 cover clock

Read `.coder/ledger/STANDING.md` §§2–4, `CLAUDE.md`, `lsms_library/data_info.yml` and `Burkina_Faso/_/CONTENTS.org`. Search tier git and ripgrep. Grounded on exact `af27564477ef5051b238bd0dfdbf9c435cd7797e` and exact hosted stock/source-free witness receipts, not a native remeasurement.

## 1. Task

Route the two already declared EHCVM roster visit-1 start operands through the identical existing public Date grammar before the current roster Age hook. Keep the 2014 EMC roster and other clocks, inputs and estimates unchanged. No schema change or new choice of time zone, visit, fieldwork window or estimator.

## 2. Existing machinery

- `2018-19/_/data_info.yml:42,70,325` binds the same flat `s00_me_bfa2018.dta` to `household_roster/df_cover` and public Date. `2021-22/_/data_info.yml:70,113,380` binds the same two own files (Panel 6224 and Cross_Section 6277), with a per-file `CS_` `i` override in both paths.
- `Wave.grab_data` already applies `myvars` `datetime:` specs through the stock parser before a mapping hook, and parses the merged column from both file entries with one declared grammar. Preserve the existing stock scope/fingerprint mechanism as coordinated with the Country integration lane.
- The two `mapping.py:household_roster` hooks pass `interview_date` to `local_tools.age_handler`, remove it from the result, and handle the same passed nominal year, reported answers, DOB and Panel-only leavers as before. They must not implement separate clock parsing.
- Niger #1045 already applies the same pattern to two single-file owners, with actual generated Wave oracles. Burkina 2021 is specifically a two-file ordered cover binding including its namespace override and must not silently authorize a second arbitrary file.

## 3. Definitions

Use only `s00q23a`, the own first visit start. Copy stock public `int_start` spec exactly, with no component-specific inference or fallback to another visit. Preserve the `EMC_` and `CS_` ownership and existing nullable Age/report semantics. See the country's dated #1276, #1045 and #1565 notes and public Date producer. 2014 B4 is directly reported age and has no cover clock.

## 4. Invariants

- Leave all exact file list, source roles, join/index keys, value namespace overrides, membership and departure policy unchanged. No native data or cache reads.
- A valid ordinary parsed timestamp gives the same fractional age with the same DOB; an invalid, missing or sentinel timestamp reaches existing reported-age/nominal fallback, with no age recalculation policy change. Distinguish a Date parser report from a claim of invalid held inputs, and leave the external public Date table untouched.
- The shared parser owner registry and strict Country request-selection tests are coordinated separately. In this change only verify exact Wave binding, paired reports, and direct strict refusal on an invented owned bad date. No unapproved parser, registry or Country code changes.

## 5. Reuse

Same raw clock, own spec and existing estimator reused. Add explicit YAML bindings and a generated test for scalar 2018 and two-file 2021 cohorts with same raw keys and opposite admitted clocks. Regression preserves EMC and reported/fallback controls.

## 6. Remaining limits

No new native measurement, release action or actual cache rebuild. The release integration must include exact common parser dependency and scope treatment for the multi-file owner; a stand-alone country spec must not be treated as authorizing shared changes.

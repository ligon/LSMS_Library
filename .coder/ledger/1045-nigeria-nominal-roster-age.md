# GH #1045 | Nigeria nominal roster age input hygiene

## 1. Task

A malformed birth component can crash the Nigeria shared roster age
helper before the existing age rule has a chance to return a valid reported
age or the nominal-year fallback. Fix that refusal on all five users of
the helper while preserving all finite input behavior.

## 2. Existing machinery

- Git and rg pinned all five physical draft/hosted roster scripts, the
  country helper, and the identical shared age_handler body. See the
  accompanying generated witness and Phase 0 inventory, lines 430-467.
- Nigeria/_/_age_helpers.py apply_age_handler passes interview_year, never
  interview_date. All five shipped scripts bind it by physical folder.
- lsms_library/local_tools.py age_handler decides age and its biological
  bounds. The draft does not implement a second age estimator.
- tests/test_build_transform_hash.py already covers Nigeria roster helper
  file participation. Shared test_age coverage covers fallback precedence.
- Generated W2 post-planting and post-harvest Stata exercised the actual
  shipped runner. Clean yielded exact nominal ages and a nonfinite text
  birth component produced OverflowError before the parquet writer.

## 3. Conventions

Follow the standing ledger and repository interface policy. These scripts
do not know the interview date and W5's birth year may itself be derived
from age. Never invent a day of interview or a more precise age.

## 4. Invariants

Keep the physical wave grain, selected source columns, roster membership,
reported Age precedence, all finite input acceptance/coercion and nominal
fallback. Invalid nonfinite ages/years are unusable, not survey sentinel
reinterpretations. Day/month columns are dropped as before. No new clock,
calendar declaration, partial-date reporting or DVC sidecar.

## 5. Reuse

Reuse age_handler with the two inputs that can affect this route. Preserve
the helper's private call signature, column removal and finite coercion.
Anchor review in valid, invalid, mixed and empty frames, both quarter
labels, and a code/hash comparison with other country controls.

## 6. Open

Full raw calendar Phase 4 and any policy on fractional values, declared
birth-year grammar, source-level prevalence or the reference clock are
outside this proven robustness slice and remain open. No native data
access or actual native nonfinite incidence is asserted.

# Prior-Art Ledger — anthropometry: Age_months is years x 12 + months (GH #2355)

**Search tier used:** ripgrep + git (no GitNexus index here).

## §1 Task, restated
Malawi (4 waves) and Ethiopia (2013-14 on) served whole years x 12. Maintainer, 2026-12-23: add the months wherever both are recorded, the 167 Visit 2 ages of
GH #2023 included. Ethiopia 2011-12 stays. Where only one answer exists, today's value stays. One shared rule for the two countries.
Added the same day: Malawi panel people measured at Visit 2 take the Visit 2 age, and keep the Visit 1 age only where the Visit 2 age is blank.

## §2 What the definitions say
- Malawi and Ethiopia copied the World Bank's `cage`: years x 12, months only where years are blank.
- Every wave's household form gives completed years and the months beyond them, below an age limit: pages in the two `CONTENTS.org`. Ethiopia 2021-22's form is an `.xls` that
  the installed packages cannot open; the question was read from the text strings in the file, and agrees with the manual (p. 21) and the labels.
- Ethiopia's 2026-10-31 anthropometry checkpoint (GH #1287) lists "missing-years-only month fallback" among the choices kept. This replaces it.
- Ethiopia 2015-16: the months are `hh_s1q04b`. `hh_s1q04_b` is another question ("new household member").

## §3 Existing machinery
| symbol | where | verdict |
|---|---|---|
| `age_handler` | `local_tools.py` | works in years only; not touched |
| `run_household_roster`, `clean_age_months` | `Ethiopia/_/_age_helpers.py` | roster ages in years; do not fit |
| `age_months = 12.0 * years + months.fillna(0.0)` | `GhanaAHIES/_/ghanaahies.py` | the same formula inline. Does not take a lone months answer. Not rewired: it would rebuild GhanaAHIES for nothing |
| `_age_months` | `malawi.py` | replaced by the shared function |
| `age_in_months` | `local_tools.py`, new, beside `age_handler_wrapper` | used by `malawi.py` and `ethiopia.py` only |

Readers of `Age_months`: `transformations.anthropometry_zscores` (`age_col`) and nothing else in the library. Other countries that serve the column: Uganda (the survey's own months),
GhanaAHIES (above), EthiopiaRHS (years x 12; its source has years only).

## §4 Measurements
Base `7a6eb959f`, candidate `ec6ea9946` (Malawi again at `e7d9543bf`, with the Visit 2 rule), cold builds in private roots.
- 27 Malawi and 27 Ethiopia tables: 26 of each are equal. Only `anthropometry` moves, and in it only `Age_months`. Index, dtypes, `attrs` and blanks are equal. Years x 12 + months lowers
  no age; the largest rise is 11 in Malawi and 12 in Ethiopia. Ethiopia 2011-12 is unchanged.
- The nine waves' counts and sums agree with a recount from the raw files that uses no country module. They are pinned in `tests/test_gh2355_age_in_months.py`.
- The Visit 2 rule changes 1,107 of 1,135 people in 2013-14 and 322 of 709 in 2016-17. None lacks a Visit 2 age. In 2013-14 Module V's own age equals the Visit 2 age for 1,061 of
  1,133 and the Visit 1 age for 29.
- Hashes: 54 of 577 `_table_cache_hash`, 297 of 2,420 `_input_hash`, 0 of 50 `build_transforms_fingerprint`, 2 of 38 `framework_imports_fingerprint`; Malawi and Ethiopia only.

## §5 Choices
- Who was measured at Visit 2 comes from the roster's `interview_status` ("Panel B", two visits). Module V carries the same value for every measured person. The label is spelled differently
  in the two rounds; a label that matches nobody stops the build. Combined visits (one sitting) keep the Visit 1 age where there is
  one: 165 of 166 people in 2013-14, 2 of 132 in 2016-17.
- Exactly 12 months beside a year or more is added: five measured people (2013-14: 2, 2015-16: 3). The manuals' rounding rule could explain a 12; that is a guess. By the birth dates
  in the health module adding is nearer for two of the five and not adding for three (total error 37 months against 51). The other readings are that 12 is the whole
  age, or that it adds nothing; either gives years x 12, 12 months less for those five.
- More than 12 beside a year or more is not added. Nobody measured has it, so this moves nothing today.
- `transformations.py` changes in a docstring only, which is not part of a hash.

## §6 Left open
- WHO z-scores before and after: no reference tables ship with the library and none was found on the system.
- In 2016-17 the Visit 2 answer repeats the Visit 1 answer to the month for 318 of 627 people with months. Birth dates might settle those; not tried here.
- `GhanaAHIES` calls its formula "the Malawi `cage` definition". The formula is right; the name is not.

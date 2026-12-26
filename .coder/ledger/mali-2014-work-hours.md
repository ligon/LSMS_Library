# Prior-art ledger — Mali EAC-I 2014–15 activity nonresponse

Search used ripgrep and git history, with `STANDING.md` as the baseline.

## §1 Task

In `people_last7days`, keep the original activity answer long enough
to distinguish a missing response from a negative or an age skip when
assigning hours. Retain the person and every independently recorded value.

## §2 Existing machinery

Paths below are relative to `lsms_library/countries/Mali`.

| Symbol | Source | Use |
|---|---|---|
| `_num`, `_dummy`, `_act_hrs` | `2014-15/_/people_last7days.py` | Extend the per-activity decision. The two job calculations stay intact. |
| `people_last7days_finalize` | `_/mali.py:2562` | Keep nullable flags and hour sums with `min_count=1`. |
| `eaci14_i`, `pid` | `_/mali.py:42–65` | Keep the household namespace and roster line `s01q00`. |

## §3 Definitions

- `_/data_scheme.yml:609–652` and `_/CONTENTS.org` under #2076 and
  #2081 define seven-day flags, working age and weekly averages.
- `_/missing_codes_tier_a.yml:219–221` keeps the original codes of
  `s04q01` to `s04q03`. The 24 December 2026 Mali ruling treats
  `Manquant` as missing and retains the record, consistent with #1983.

## §4 Invariants

The #1287 checkpoint identified the zeroes from `fillna(False)`.
Both structural blanks and code 9 give missing flags. Only the former
are age skips here. The six job components have their own missing code
99. Age nonresponse never determines activity (#2076).

## §5 Reuse

Apply each numeric answer directly to the existing job total. This
preserves independently reported schedules if the activity answer is
missing. Keep the current age test, industry map, keys and finalizer.

## §6 Open questions

None for this correction. Other tables and years are outside scope.

### Phase 3 — verification

- `_dummy` and `_act_hrs` — OK (§§2–5). The synthetic regression covers
  mixed answers, a second job, missing hours, a child and an unknown age.
  An independent reconstruction from `EACIIND_p1.dta` matched all eight
  fields for all 37,175 people. Only 63 hours changed from zero to missing.
  The 19 two-job totals over 168 hours remain unchanged.

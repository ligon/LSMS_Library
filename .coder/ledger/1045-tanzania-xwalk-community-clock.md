# Prior-art ledger — Tanzania community crosswalk clock, #1045 / #113

Search tier: git and ripgrep. See [STANDING.md](STANDING.md), the
[calendar inventory](1045-calendar-inventory.org), and
[the household path ledger](1045-tanzania-xwalk-household-clock.md).

## 1. Task

Use the format observed in both exact held releases for the private
Tanzania crosswalk community start-time input, so text admission is not
inferred from the order of the input. No new served timestamp or Date policy.

## 2. Existing machinery

- The two case-sensitive community cover files already feed
  `link_community_to_cluster` via their own Wave scripts.
- `_xwalk_household_dates` already has the formatted Pandas conversion
  (and separate household normalization rule). Reuse the local fully
  specified conversion only and leave household admission unchanged.
- `link_community_to_cluster` uses the clock only for ambiguous keys.
  Tanzania's `_/CONTENTS.org`, #113, records the 2019–20 region/ward
  key, 14-day window, and 2020–21 region/ward/EA/sequence key, 7-day
  residual rule. The 2020–21 driver docstring's shorter key is not the
  implementation. Keep geographic candidates, bounds, tie handling,
  output keys and typed columns exactly as before.
- The stored crosswalk has no Date column or datetime audit. Do not enroll
  it in public Date, strict receipt, or currency conversion paths.

## 3. Source and distinctions

The exact registered `CM_SEC_A.dta` (WB3885 v06) and `cm_sec_a.dta`
(WB5639 v02) single-column aggregate receipt reports 97/99 and 484/488
strings in the 19 ASCII-character `YYYY-MM-DDTHH:MM:SS` representation.
The other 2/4 are empty. Both metadata formats are `%19s`. Old and exact
clock conversions agree on both projections and retain the same dtype.
See the #113/#1045 `CONTENTS.org` subsection and
`tanzania-1045-cm-exact-format.GcJMWb4T/census.json`.
This is CM-specific evidence. The CA7 printed date, household field,
release labels and known geographical location do not establish offsets.

## 4. Invariants

Use exact ASCII lexical shape plus the existing formatted calendar
conversion. No trimming or inference for alternative representations,
timezone conversion, date-only text admission, or time truncation.
Retain already-decoded date/timestamp inputs and their precision.
Verify with invented release-shaped covers. Do not read native survey
files in tests, acquire files, or modify any shared cache.

## 5. Reuse decision

Keep the existing matching, local exact date conversion and data
admission. Add a private CM-only lexical gate and use it for no other
country or column.

## 6. Open issues

The receipt only establishes the serialized text shape and exact-vs-stock
conversion on each selected column. It does not establish absolute
timezone, administrative matches, a rebuilt assignment count, or close
the broader Date policy and #113 price-fallback questions.

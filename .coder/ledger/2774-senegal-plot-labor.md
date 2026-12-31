# Prior-Art Ledger: #2774 Senegal plot_labor, both waves

**Search tier used**: ripgrep and git history from `b168d3b32` (GitNexus unavailable).

## §1 Task, restated

Serve Senegal's `plot_labor` in 2021-22 beside 2018-19. Maintainer rulings of
2026-12-31 on #2774: sum pay (`c`) once; the 35 pay answers of exactly 9,999 in
2021-22 are missing, originals reachable; hired days are workers times days in
both waves, under the shared key (this replaced a same-day ruling for totals).

## §2 Existing machinery

| Symbol | Source | Decision |
|---|---|---|
| `member_day_sum`, `line_keys` | `lsms_library/labor_days.py` | Reuse unchanged; other countries' cache keys include this module |
| `ehcvm_labor_inputs`, `plot_labor_inputs` | `lsms_library/labor_days.py` | Reuse for both waves |
| `workers_times_days` | `lsms_library/labor_days.py` | Reuse unchanged |
| `::plot_labor::member-day-sum`, `::plot_labor::workers-times-days` | `lsms_library/derivations.yml` | Reuse for family and hired rows; Senegal stays in both `countries` lists |
| tier-B decisions, `collect_masks` | `lsms_library/missing_codes.py` | Reuse for the 9,999 pay answers |

## §3 Definitions and conventions in force

- Ruling G9 Q1 (2026-12-20): EHCVM hired days are workers times days, although
  the printed form asks for the category's total.
- `Senegal/_/CONTENTS.org`, 2026-12-24: "`b` is below the number of workers,
  impossible for a total, on 2,503 of the 6,555 cells with both".
- A blank cell adds nothing and a line with neither days nor pay has no row. The
  0 for a No at the gate question is #2256.

## §4 Invariants and assumptions

- 2018-19: every served row, value and key unchanged (7,420 family, 3,027 hired).
- 2021-22: 5,875 family and 2,086 hired rows; pay 79,399,615 francs, 79,749,580
  with the 9,999 answers. Hired days 156,305 on 2,085 plots.
- The builder refuses a file whose non-family grid is not 3 phases x 4
  categories x (a, b, c), or whose plot key is blank or repeated.

## §5 Reuse decision

New: `senegal.plot_labor_for_wave`, one construction for both waves, and `Senegal::plot_labor::pay-9999-missing`.

## §6 Open questions for the maintainer

Both are undecided, and each is a separate change.

1. A family answer of 9,999 days in 2021-22 (70006, plot 1_3) is served as
   recorded. To treat it as missing: one decision for `s16aq37b_1` in
   `missing_codes.yml`, and a key for the row. `PersonDays` is then NA, or 60 from
   the other answers.
2. Four plots have a 9,999 pay answer beside recorded pay and serve the sum of
   the rest. #2161 serves no total for a harvest with a missing part. To serve
   NA: mask `Wage` on `pay_missing` in `plot_labor_for_wave`, mask the same rows
   in `derive_pay_without_9999`, and reword the registry rule.

Not a question put to the maintainer: one 2021-22 answer of 356 boys for 28 days
is 9,968 of the hired days, probably a typing error, and is served as recorded.

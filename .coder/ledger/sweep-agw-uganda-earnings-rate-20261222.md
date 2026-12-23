# Prior-Art Ledger -- sweep/agw-uganda-earnings-rate-20261222 (#2182 stage 2: the 2019-20 set-rate estimate and `labor`)

> Per-task ledger.  Inherits `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `sweep-agw-uganda-20261221.md` (PR #2243) and
> `sweep-agw-uganda-followup-20261222.md` (the follow-up PR, whose §5 is the
> design this branch builds).  Stacked on `62ab9ce84` (the follow-up head).
> Owner: Sue (AgW Uganda owner).

> **BUILT (2026-12-22).** §9's five items are built on
> `sweep/agw-uganda-income-pointer-20261222`; its ledger,
> `sweep-agw-uganda-income-pointer-20261222.md`, has the measurements and the
> PR body. The block below is kept as the plan it was.
>
> **NEXT ACTION (pause point, 2026-12-22).** PR #2283 was APPROVED at
> `b5a2893af` (review dispatch `6b231549`) and merges on green CI as that
> head. The ledger commits after it (`02272a3a4`, `e76608ddb` and the
> coordinator's answers after that) stay off it.
> Once #2283 has merged, cut a new branch from `development` and merge this
> branch into it, which brings the ledger commits along. Then build the five
> items of §9 as one follow-up PR. First check §9's readings of F1 and
> N1-N3 against the full review,
> `/global/scratch/users/ligon/sucoder-dispatch/6b231549*/evidence/review.md`.
> None of §9 is built yet. The row-key plan
> recorded at `02272a3a4` (income keys stamped in `income.py`) is superseded:
> do not build it.

**Search tier used:** ripgrep+git floor (GitNexus MCP: connection closed).
Substitutes: `rg` sweeps for every reader of `earnings` / `income` and every
use of a renamed or added symbol, `git diff --stat`, targeted tests, mutants,
the hash probe and cold frame comparisons.

## §1 Task, restated

Maintainer rulings on #2182 stage 2, 2026-12-22 (all as recommended in the
follow-up ledger §5):

- **B1, both.** A registered estimate `Uganda::earnings::set-rate-estimate`
  in `earnings`, and the recorded pay terms (rate, period, Q30B weeks per
  month, last-week hours) as columns of a person-level table, named and
  placed with the cross-country convention in mind.
- **B2.** Q30B as recorded (not 52/12).
- **B3, B4, B6.** Large and tiny rates valued as recorded and counted; the
  monthly 0, Hour and Other rates, and Day rates with no hours last week, left
  unvalued and counted.
- **B5.** A sum that is still partial is served under a registered 'partial'
  key.
- **B7.** Second jobs are not estimated; their terms are served as recorded;
  the 106 households whose only worker is a second job stay dropped.

Then: re-measure cold (814 / 776, the 48 raised, the 2018-19 validation) and
pin it in a test; kill each rule's mutant; hash probe and frame equality for
every other Uganda table; `CONTENTS.org`, `derivations.yml`, the release note;
the residual of #2182.

## §2 Existing machinery used

- `uganda.earnings_household_rule` / `earnings_for_wave` / `_earnings_inputs`
  (the P3 gate, PR #2243): the estimate is a new rule class inside it, so the
  `unrecorded-dropped` inputs callable returns the 185 still dropped with no
  new code.
- `lsms_library/derivations.py` (`MULTI_SEP`, `BASES`, `DerivationRecord`):
  three new keys; a row carrying two joins them with `+`, sorted.
- GhanaLSS `labor` (`(t, i, pid, job)`, `Earnings` / `EarningsUnit`): the
  name, grain and column names of the new table.
- Malawi `people_last7days` (#1967): an hours sum plus a day count under one
  registered key, keyed on every row that carries them.
- Scripts (scratch `scripts-agwu/`): `er1.py` (orientation), `er2.py`
  (measurement of the built rule), `er3.sh` (tests without and with
  credentials), `ermut.sh` + `wip/muter.json` (mutants), `erbuild.sh` +
  `measure.py` (cold builds), `ercmp.py` (frame comparison),
  `hashprobe.py` / `hashcmp.py` / `erpc.sh` (hash probe and positive
  control).

## §3 Idiosyncrasy relied on (CONTENTS.org and the Section 8 notes read first)

**In 2019-20 the release applies the interviewer manual's routing: Q78 goes
only to employees paid other than at a set rate; a set-rate employee gives the
rate (Q31A) and its period (Q31C).** 2018-19 is on the same form but asked Q78
of the set-rate group as well, which is what makes it a validation sample.
Measured on held GSEC8 (step `agwu-er1`):

- `s8q78` is recorded only for Q77 in {3, 4, 96}; `s8q31a` / `s8q31c` for all
  1,120 set-rate members and no one else; `s8q80` only for Q79 in {3, 4, 96}.
- Q30 / Q30B are asked of Q22 = 1 only (1,399 in 2019-20, 1,268 in 2018-19).
- The hour grid Q36A-G is recorded for every main-job holder: all seven cells
  or none in 2019-20; in 2018-19 one row has 2 and one has 3. The labels run
  Sunday ... Saturday in 2018-19 and Monday ... Sunday in 2019-20, so only
  the count of days with hours is read.
- `s8q31c` codes Other 96; `s8q45c` codes Other 5 (the form prints 96).
- The 2018-19 second-job `s8q45b` is labelled "estimated value of payment
  received in kind" and is recorded for every Q79 code, though the 2018-19
  form prints the 2019-20 set-rate question: label and fill agree with each
  other and not with the form, so it is not served as a set rate.
- `s8q43a-g` is "OTHER JOBS", pooled, so it is not a second job's hours.

## §4 What changed

Commits: `72134a1a8` (the build), `dbb538b34` (the invariance fixture), and
the ledger commit.

- `Uganda/_/uganda.py`:
  - `SET_RATE_SOURCES` (2019-20 only), `SET_RATE_CODES = (1, 2)`,
    `PAY_PERIODS` (by variable: `s8q31c` Other 96, `s8q45c` Other 5),
    `pay_period` (refuses an unlabelled code).
  - `derive_last_week_hours`: `HoursLastWeek` (sum, `min_count=1`) and
    `DaysLastWeek` (cells above 0; NA for a blank week).
  - `derive_set_rate_earnings`: one ordered `np.select` (rate-missing,
    rate-not-positive, period-missing, hour, other, month, weeks-missing,
    week, day-no-hours, else day). Month = rate; Week = rate x Q30B; Day =
    rate x days x Q30B. Returns `estimate` and `basis`.
  - `set_rate_members`: the set-rate rows, the estimate where `s8q78` is
    blank AS STORED (a recorded amount wins), and the two `*_unvalued` flags
    (a set-rate main job with neither Q78 nor an estimate; a set-rate second
    job with no Q80).
  - `earnings_household_rule`: new rule class `estimated`; `Earnings` is the
    reported sum plus the estimate (`min_count=1`, so a household with no
    estimate keeps its float bit for bit); new columns `Reported`,
    `Estimate`, `partial`. `partial` is the narrow (routing-gap) definition.
  - `_earnings_keys` joins the keys sorted with `+` (`derivations.MULTI_SEP`,
    pinned by a test); `inputs_earnings_set_rate`, `inputs_earnings_partial`.
  - `labor`: `PAY_TERMS_SOURCES`, `LABOR_HOURS`, `labor_for_wave` (raises on
    a blank id or a repeated `(i, pid, job)`), `inputs_labor_hours`. The dict
    was first called `LABOR_SOURCES`, which would have shadowed the
    `plot_labor` tuple of the same name at line 4631 (no code reads that
    tuple; a `data_scheme.yml` comment cites it); renamed before commit.
- `Uganda/2018-19/_/labor.py`, `Uganda/2019-20/_/labor.py`: new wave scripts.
- `Uganda/_/data_scheme.yml`: `labor` at `(t, i, pid, job)`, `materialize:
  make` (built by the `%.parquet: %.py` rule from its two waves; no country
  builder, so `load_from_waves` assembles it).
- `lsms_library/data_info.yml` (canonical): `Columns: labor: Derivation`
  (optional), and one sentence in `earnings.Derivation`'s note. No other
  country's hash moves (§5).
- `Uganda/_/derivations.yml`: `Uganda::earnings::set-rate-estimate`,
  `Uganda::earnings::partial-sum`, `Uganda::labor::last-week-hours`; the
  `unrecorded-dropped` counts updated (999 -> 185, with the split).
- `Uganda/_/CONTENTS.org`: new sections "earnings stage 2: the 2019-20
  set-rate employees" and "labor: the recorded pay terms and last-week
  hours, per job"; the P3 section's 2019-20 bullet and `income` sentence
  updated.
- Tests: `tests/test_gh2182_uganda_earnings_set_rate.py` (new);
  `tests/test_gh2182_uganda_earnings_gate.py` (2019-20 held pins move to the
  stage-2 counts; the legacy-sum relation now compares with `Reported`; the
  2019-20 synthetic frames carry the set-rate columns, blank);
  `tests/fixtures/uganda_baseline.json` (re-pinned, §5).
- `.coder/ledger/sweep-agw-uganda-followup-20261222.md`: one figure
  corrected, 0.989 -> 0.988 (0.98845, a double rounding).

### Placement of the pay terms (B1): `labor`, and why

- GhanaLSS `labor` is the corpus's one person-by-job table that serves a pay
  amount with its time unit (`Earnings`, `EarningsUnit`, GLSS Section 5 "How
  much money? How often?"). The same names say the same thing here: an
  amount per unit, not a month's pay. `Feature('labor')` therefore assembles
  both countries on one index (§6).
- Divergence, stated in `uganda.py`, `data_scheme.yml` and `CONTENTS.org`:
  GhanaLSS `labor` is the 12-month table and deliberately carries no 7-day
  quantity (@ligon 2026-09-16). Uganda's carries last-week hours because B1
  lists them as pay terms, under `HoursLastWeek` / `DaysLastWeek`, never
  `HoursPerWeek`.
- Not followed: India `employment` (`Cash_per_day`), which fixes the unit in
  the column name; Uganda's period varies by row.
- Not registered in `index_info` and not in `skip_extra`: `v` is joined at
  API time, as for GhanaLSS. `index_info` and GhanaLSS are not touched.
- `labor.Earnings` is not declared `monetary`, as GhanaLSS's is not, so
  `labor(currency=...)` and `numeraire=` refuse (`TypeError`) rather than
  convert. Left as is; a one-line flag if wanted (Uganda's hash only).


## §5 Measurements (cold, private roots)

All cold, in private `LSMS_DATA_DIR`s on n0226; base `62ab9ce84` (step
`agwu-erbase`), tip = `62ab9ce84` + the WIP patch identical in code to
`72134a1a8` (step `agwu-ertip`; the commit differs only in two wave-script
docstrings). Every table built through `Country('Uganda')`.

**earnings** (served, base -> tip): 2005-06 to 2018-19 frame-equal (every
wave). 2019-20: 2,065 -> 2,879 rows; 814 new; 48 changed, all up, by
14,182,000 UGX; 0 removed. The new rows sum to 378,186,218 UGX, median
245,500. `Derivation` on 2019-20: gate-zero 1,764; set-rate-estimate 820;
partial-sum+set-rate-estimate 42; partial-sum 6; NA 247.

| 2019-20 households | P3 (base) | stage 2 |
|---|---|---|
| reported | 301 | 253 |
| estimated | - | 862 (814 new: 776 complete, 38 partial; 48 raised, 4 partial) |
| gate-zero | 1,764 | 1,764 |
| dropped | 999 | 185 (106 second-job only, 55 no routed member, 24 unvalued) |

Members: 1,120 set-rate; valued 1,081 (Month 630, Day 390, Week 61); not
valued Other 14, day-no-hours 13, Hour 11, rate 0 1. Valued as recorded: 3
Day rates >= 100,000 UGX, 8 >= 50,000; below 1,000: Day 1, Day 500, Week 7
(valued), Month 0 and Other 100 (not). Partial, narrow 48 vs broad 49 (the
one extra is a Q77 = 3 member with Q78 blank).

**2018-19 validation** (unchanged from the follow-up ledger §5, now pinned):
1,040 eligible, 1,005 valued; median 1.000; within x1.25 78.0%, within x2
91.3%; aggregate 1.41. Day + Week (368): median 0.933, 47.6%, 79.3%. Without
the 14 Day/Week rows whose Q78 repeats the rate: aggregate 0.988 (0.98845;
the follow-up ledger said 0.989, corrected there). Households: 860 affected,
835 valued, median 1.000, 79.3%, 92.5%. 2018-19's rule is unchanged
(reported 1,190, gate-zero 1,953, unrecorded 37).

**income** (the movement the advisor flagged; reported to the coordinator):
2019-20 1,124 -> 1,759 rows, measured household by household (step
`agwu-erinc`, joining the base and tip `earnings` and `income` frames): 635
new, every one newly served in `earnings` and without an `income` row
before; 227 raised, 179 of them newly served in `earnings` with an `income`
row before (enterprise income) and 48 the raised `earnings` households; 0
lowered. Every moved household's `income` rise equals its `earnings` rise,
and no `earnings` movement is missing from `income`; in all 392,368,218 UGX,
the estimates (378,186,218 + 14,182,000). Other waves frame-equal. `income` carries no `Derivation`
column, and no key is stamped into it (advisor (c)): a user who needs to
separate the estimate reads `earnings`. `rg` sweep (GitNexus unavailable):
the only reader of `var/earnings` is `Uganda/_/income.py`; no framework or
other-country code reads Uganda `earnings` / `income`; `currency.py`
registers `earnings.Earnings` and `income.income` by name only.

**labor** (new): 14,561 rows at `(i, t, v, pid, job)`; 2018-19 main 6,706,
2019-20 main 7,687 and secondary 168; `v` null 0. Dtypes served: `Earnings`
Float64, `EarningsUnit` string, `WeeksPerMonth` Float64, `HoursLastWeek`
Float64, `DaysLastWeek` Int64, `Derivation` string. Keyed rows 14,392 (every
row with hours); 169 NA (the 168 second jobs and 1 main row with no hour
cell). The 2019-20 estimate recomputed from `labor` alone equals all 1,081
member estimates.

**Every other Uganda table frame-equal, base vs tip:** anthropometry, assets,
cluster_features, crop_production, enterprise_income, fct, food_acquired,
food_expenditures, food_prices, food_quantities, household_characteristics,
household_roster, housing, individual_education, interview_date, livestock,
members_present_last7days, months_food_inadequate, nonfood_expenditures,
nutrition, people_last7days, plot_features, plot_inputs, plot_labor,
sample, shocks (26). GhanaLSS `labor` frame-equal (36,722 rows): the
canonical `Columns: labor` block changes nothing there.

**Hash probe**, base `62ab9ce84` -> tip: L2-country 29 of 29 Uganda tables
moved (+ `Uganda/labor` new), 0 of 534 elsewhere; L2-wave 232 of 232 Uganda
(+ 8 `labor` keys), 0 elsewhere; `build_transforms_fingerprint` 0 of 47;
`framework_imports_fingerprint` 0 of 38. Positive control (a no-op in
`df_data_grabber`, tip): 564 of 564, 2,343 of 2,373, 47 of 47, 11 of 38.
So: a cold Uganda re-warm, nothing else. (`data_scheme.yml`, `uganda.py` and
the two new wave scripts are hashed; the canonical `data_info.yml` moved no
other country.)

**Invariance fixture** (`tests/fixtures/uganda_baseline.json`): fingerprints
from the tip root. Moved: `2019-20/_/earnings.parquet` (2,065 -> 2,879),
`var/earnings.parquet` (20,905 -> 21,719), `var/income.parquet` (14,740 ->
15,375). Added: `2018-19/_/labor.parquet` (6,706), `2019-20/_/labor.parquet`
(7,855), `var/labor.parquet` (14,561; `lsms_cache_waves` covers all eight
waves). The other 59 entries fingerprint the same. `test_uganda_invariance.py`
at `dbb538b34` against that root: 65 of 65 entries, 325 of 325 comparisons,
PASSED.


## §6 Tests and mutants

`tests/test_gh2182_uganda_earnings_set_rate.py`:

- Synthetic (no data, no credentials): the estimate by period (14 cases:
  Month, Week, Day, a 5.3M Day rate, a Day rate of 1, Day with no hours,
  Hour, Other, rate 0, rate blank, Q30B blank and 0); an estimate is never
  0; an unknown period is refused; period decoding per variable; last-week
  hours (a recorded 0 counts, a blank week stays blank); Q77 1 and 2 both
  estimated, 3 not; a reported amount and an estimate add; a recorded Q78
  wins; 2019-20 only; a second job is not estimated; the partial key marks
  the routing gap only (8 cases); the keys on served rows; the separator is
  `derivations.MULTI_SEP`; gate-zero and reported households unchanged;
  `labor` serves the terms as recorded and no 2018-19 second job; the
  estimate recomputed from `labor` alone.
- Wiring: the two `labor.py` scripts, the scheme, the canonical block, the
  three registry entries (function, inputs, columns, waves, `rows: {}`).
- Held (credential-gated): the 2019-20 household counts (814 / 776 / 38,
  48 / 14,182,000, 2,879 served), the full `Derivation` partition, the member
  bases and the 185 = 106 + 55 + 24 split (Other 9, Hour 7, day-no-hours 8),
  the partial households (6 reported: 3 main, 3 second; broad adds 1), the
  large and tiny rates, the 2018-19 validation, `labor` per wave (rows,
  rates, units, keyed rows, the 1,081 recomputed estimates), and the four
  `derivation_inputs` (862 / 48 / 185 households, disjoint; 7,687 hour rows).
- Held, added after review (`7081d8161`): each key's inputs JOIN its served
  rows. The `(t, i)` set of the set-rate-estimate inputs equals the served
  2019-20 `earnings` rows whose `Derivation` carries that key, likewise for
  partial-sum, and the `(t, i, pid)` set of the last-week-hours inputs
  equals the `labor` rows carrying it (all `job = main`), after the
  framework re-keys `i` through `updated_ids` on both sides.

Runs (steps on n0226):

- WIP patch, without credentials (`LSMS_SKIP_AUTH=1`, empty config): 10
  affected files, 485 passed, 54 skipped. With credentials: 539 passed.
- Committed `72134a1a8`, with credentials, 15 files (the above plus
  `test_feature_vocabulary`, `test_feature_required_index`,
  `test_no_v_join_declarative`, `test_build_transform_hash`,
  `test_uganda_invariance`): 676 passed, 62 skipped (the invariance entries,
  in an empty root; they pass against the tip root, §5).
- `7081d8161` (the review fixes): the two #2182 files and
  `test_derivations.py`, 131 passed and 20 skipped without credentials, 151
  passed with them, the new join test among them.

**Mutants** (`scripts-agwu/wip/muter.json`, `mutfu.py`; tests run without
credentials; the unmutated run passes): 24 of 25 killed, the 25th equivalent.

| mutant | tests failed | among them |
|---|---|---|
| M01 Q77 set {1} only | 2 | `test_both_set_rate_codes_are_estimated[2]` |
| M02 Day guard `days > 0` -> `>= 0` | 3 | `test_the_estimate_by_period[...day-no-hours]`, `test_an_estimate_is_never_zero` |
| M03 rate `> 0` -> `>= 0` | 3 | `test_the_estimate_by_period[Month-0...]`, `test_an_estimate_is_never_zero` |
| M04 Day x hours, not days | 1 | `test_every_estimate_is_recomputed_from_labor_alone` |
| M05a Week x 52/12, not Q30B | 4 | `test_the_estimate_by_period[Week...]` |
| M05b Day x 52/12, not Q30B | 3 | the three Day cases of `test_the_estimate_by_period` |
| M06 Hour valued | 4 | `test_the_estimate_by_period[Hour...]` |
| M07 Other valued | 3 | `test_the_estimate_by_period[Other...]` |
| M08 second job estimated | 2 | `test_a_second_job_is_not_estimated`, `test_second_job_routing_differs_by_wave[2019-20]` |
| M09 partial key lost in the join | 2 | `test_the_keys_on_a_served_row` |
| M10 Q31C decode swaps Day / Week | 6 | `test_the_period_codes_are_the_release_labels` |
| M11 wave gate removed (2018-19 estimated) | 1 | `test_the_estimate_is_2019_20_only` |
| M12 a recorded Q78 does not win | 1 | `test_a_recorded_amount_wins` |
| M13 partial counts ordinary blanks (broad) | 1 | `test_the_partial_key_marks_the_routing_gap_only[members5-False]` |
| M14 Day rates of 100,000+ refused | 1 | `test_the_estimate_by_period[Day-5300000...]` |
| M15 a rate of 1 refused | 2 | `test_the_estimate_by_period[Day-1...]` |
| M16a a blank week read as 0 days | 1 | `test_last_week_hours_counts_a_zero_and_keeps_a_blank_week_blank` |
| M16b a blank week read as 0 hours | 2 | the same, `test_labor_serves_the_terms_as_recorded` |
| M17 2018-19 second job served | 1 | `test_labor_serves_no_2018_19_second_job` |
| M18 Month needs Q30B | 2 | `test_the_estimate_by_period[Month-300000-nan...]` |
| M19 the `estimated` class lost | 7 | `test_a_set_rate_household_is_estimated_and_keyed` |
| M20 labor key on the rate, not the hours | 1 | `test_labor_serves_the_terms_as_recorded` |
| M21 labor keeps only complete rows | 2 | `test_labor_serves_the_terms_as_recorded` |
| M22 a second-job gap is not partial | 2 | `test_the_partial_key_marks_the_routing_gap_only[members4-True]` |
| M23 gate applied without `& total.isna()` | 0 | **survives: equivalent** |

M23 is equivalent: the gate requires that no member was routed to a payment
question, routing includes Q22 = 1, and a set-rate estimate requires Q22 = 1,
so a gate-zero household can never carry an estimate. The guard is kept as
belt-and-braces; no input distinguishes the two.

**Merges.** The follow-up merged as #2269 (`5eaad6be3`) while this ran, so
this branch's base is in development. `git merge-tree` of `7081d8161`
against development `dec18ef52`: clean. The three files both sides changed
auto-merge: `Uganda/_/CONTENTS.org`, `lsms_library/data_info.yml`, and
`tests/fixtures/uganda_baseline.json` (which #2248 re-pinned for its food
decode; the merge holds development's entries plus this branch's six, 65 in
all). Against the 40 most recent remote branches: clean except ten that
already conflict with development itself; of those, only
`ci/advisory-docs-fast-lane-20261130` names a file this branch changes
(`Uganda/_/data_scheme.yml`). `git diff --check`: clean.

Measured on a local merge, `c5c62da62` = development `dec18ef52` +
`7081d8161` (GitHub clone on the node, never pushed):

- 14 affected test files with credentials: 686 passed.
- A cold build of every Uganda table, compared with this branch's tip
  build: `earnings`, `income` and `labor` are frame-equal, and so are 22
  others. Five differ: `food_acquired`, `food_expenditures`,
  `food_prices`, `nonfood_expenditures` and `plot_labor`, by 0 to 2 rows or
  an NA mask. These are development's own #2248 decodes (food `CEB07 = 999`,
  AGSEC3A codes), not this branch's.
- `test_uganda_invariance.py` against that build, with the merged fixture:
  65 of 65 entries, 325 of 325 comparisons, PASSED.

**`Feature('labor')(['GhanaLSS', 'Uganda'])`** at `72134a1a8`: 51,283 rows
(36,722 + 14,561) on one index `(country, i, t, v, pid, job)`; the
`derivations` attr carries both countries' keys. `Country('Uganda').labor()`
in a fresh process raises no warning; the two the Feature call raises
(`NullReadWarning` on GhanaLSS `sample.strata`, `ClusterIdentityWarning` on
GhanaLSS 1987-88 -> 1988-89) are GhanaLSS's own, pre-existing.

**Whole unit tier** at `72134a1a8`, CI-faithful (`LSMS_SKIP_AUTH=1`, an empty
config dir so no reader credentials, the venv's Python first on `PATH`,
`-n 10 --dist=loadfile --timeout=600`): 21,464 passed, 6,738 skipped, 4
xfailed, 0 failed (19 min). The fixture commit `dbb538b34` changes only a
credential-gated test's input.


## §7 Residual of #2182

Nothing ruled is left unbuilt. What stays open, each by ruling or by
choice, with its size:

1. **Second jobs** (B7): 168 set-rate second jobs in 2019-20 (163 with a
   rate) are not valued; their terms are served in `labor`. The 106
   households whose only routed worker is one stay dropped; 3 served
   households carry `partial-sum` for one.
2. **Unvalued set-rate main jobs** (B3/B6): 39 members (Other 14, Day with no
   hours last week 13, Hour 11, the monthly 0 1). 24 households are dropped
   for them alone; the rest are among the 48 `partial-sum` households.
3. **No routed member**: 55 households of 2019-20 stay dropped under the P3
   rule (no member was routed to a payment question and not every member
   said No).
4. **Ordinary partial sums are not keyed**: a reported household with a
   routed job left blank (item nonresponse, not the routing): 77 / 16 / 3 /
   3 / 0 / 5 in 2009-10 to 2018-19, and 1 in 2019-20. The B5 key is the
   routing gap only (advisor (3)).
5. **`income` moves in 2019-20 and carries no key** (§5). The ruling of
   2026-12-22 was revised the same day (§9). `income` gets no `Derivation`
   column. Instead its `attrs['derivations']` will point at the keys
   `earnings` carries (every one, with row counts; coordinator,
   2026-12-22). That lands in the next follow-up PR, not in #2283.
6. **Not served in `labor`**: the 2018-19 second-job `s8q45b` / `s8q45c`
   (labels and fill disagree with the form), and the "other jobs" hours
   `s8q43a-g` (pooled over every job but the main one).
7. **`labor.Earnings` is not `monetary`** (as GhanaLSS's is not):
   `currency=` / `numeraire=` refuse on `labor`.
8. Carried from P3, unchanged: the gate-zero households with a usual member
   absent from GSEC8 (option (b), not built).


## §9 Ruled, to build in the next follow-up PR (maintainer, #2283, 2026-12-22, revised)

**Superseded: the row-key plan.** The first ruling of 2026-12-22 is recorded
at `02272a3a4`. It would have given `income` a `Derivation` column carrying
two keys of its own, `Uganda::income::includes-set-rate-estimate` and
`includes-partial-earnings`, stamped in `income.py`.

The #2283 review cited the decision of 2026-09-11 in
`SkunkWorks/derived_values.org`, §"One level up: derived tables and
`Feature()`":

> A derived table did not derive those rows; it should point at the table
> that did, not relabel them.

The maintainer revised the ruling accordingly. **None of the row-key plan is
to be built:**

- no `Uganda::income::*` key;
- no `Derivation` column on `income`;
- no `income.py` stamp;
- no `Columns: income` block in `data_info.yml`;
- no re-pin of `var/income.parquet`.

**Revised ruling.**

- `income` gets no `Derivation` column.
- `Country('Uganda').income().attrs['derivations']` names the upstream keys
  `Uganda::earnings::set-rate-estimate` and `Uganda::earnings::partial-sum`.
  Each carries its row count and `'in': 'earnings'`. Per the coordinator's
  answer of 2026-12-22, the pointer lists **every** key `earnings` carries,
  so `gate-zero` and `unrecorded-dropped` appear as well ("Which keys"
  below). The shape is the one `derivations.summary_for_frame` gives the
  food tables:
  `{'Uganda': {'Uganda::earnings::set-rate-estimate': {'rows': n, 'columns': [...], 'in': 'earnings'}, ...}}`.
- `income` is script-built and cached, so the pointer is attached at **read
  time** and never written into the parquet. The review's suggestion is to
  take the link from `data_scheme.yml`'s
  `Cache Dependencies: income: [earnings, enterprise_income]`.
- Check whether a general mechanism fits better than a Uganda-only one, and
  say which was chosen.

**The follow-up PR: five items.** It goes on a new branch from `development`
after #2283 merges, with this branch merged in.

The source text, verbatim. First, the review summary posted on #2283
(dispatch `6b231549`). The full review is at
`/global/scratch/users/ligon/sucoder-dispatch/6b231549*/evidence/review.md`
(coordinator, 2026-12-22). I have not read it yet. **Next session: check the
readings of F1 and N1-N3 below against it before building.**

> - **F1:** the commission paid to Q77 = 2 members (59 members) is not in
>   the estimate, and nothing says so. Disclose it.
> - **F2, `income`:** by the maintainer's 2026-09-11 "one level up"
>   decision, `income` will carry an `attrs['derivations']` pointer to the
>   `earnings` keys, not a row key. The maintainer confirmed this on
>   2026-12-22.
> - **N1-N3:** a `contents:` pointer, and two synthetic tests.

Second, the coordinator's plan:

> 1. The `attrs` pointer above, with tests.
> 2. **F1:** state that the commission of Q77 = 2 members is omitted. That
>    means one assumption in `set-rate-estimate`, one sentence in the
>    `partial-sum` rule and one in `CONTENTS.org`; no re-warm.
> 3. **N1:** the `labor::last-week-hours` `contents:` pointer.
> 4. **N2:** a synthetic test pinning the Q22 = 1 condition.
> 5. **N3:** a synthetic seven-day Day row.

How I read each item. Items 3 and 4 are **my reading; check them against
`review.md`**. The coordinator confirmed item 2 (F1) and gave the text of
item 5 (N3) on 2026-12-22.

1. **The `attrs` pointer, with tests.** Below.
2. **F1.** Q77 = 2 is "a set rate plus commission". The estimate values the
   set rate only (Q31A over Q31C), so the commission of those 59 members is
   left out. The three statements:
   - an `assumptions` entry in `Uganda::earnings::set-rate-estimate`
     saying so;
   - one sentence in the `rule` of `Uganda::earnings::partial-sum`, saying
     why such a household is **not** keyed partial. **Confirmed by the
     coordinator, 2026-12-22: disclosure only.** A Q77 = 2 estimate
     understates pay, but the household does not get `partial-sum`;
   - one sentence in `CONTENTS.org`, §"earnings stage 2: the 2019-20
     set-rate employees".

   Text only. `derivations.yml` and `CONTENTS.org` are not build inputs, so
   there is no re-warm. Confirm 0 hashes moved with the hash probe. Re-count
   the 59 members (Q77 = 2, Q22 = 1, valued) from `inputs_earnings_set_rate`
   before quoting it.
3. **N1.** The `contents:` of `Uganda::labor::last-week-hours` names the
   earnings stage-2 section. My reading: it should name `"labor: the
   recorded pay terms and last-week hours, per job (GH #2182, B1,
   2026-12-22)"`.
4. **N2.** A synthetic test of the condition that an estimate needs
   Q22 = 1. A member with Q77 = 1 or 2 and Q22 != 1 (2 or NA) gets no
   estimate, and the routing reads them as not routed. Today only the held
   counts pin it, and mutant M23 (§6) shows the gate line itself is
   equivalent.
5. **N3.** The coordinator's text, 2026-12-22, verbatim:

   > a synthetic Day row with seven worked days, to pin the seventh day in
   > CI

   So: a Day-rate member with every one of `s8q36a-g` positive, so
   `DaysLastWeek` = 7. The test pins the value
   `derive_set_rate_earnings` gives such a row, so that the seventh day
   (`s8q36g`) is counted. No held row needs to exist for CI to cover it.

**Item 1: what is known.** This was read on 2026-12-22. Nothing is built or
measured.

- **The precedents.**
  - **Roster-derived tables.** `household_characteristics` sets
    `derived.attrs['derivations'] = derivations.merge_attrs([roster])`
    (`country.py` ~11882-11891). Its summary therefore says
    `'in': 'household_roster'`.
  - **Food tables.** Traced in code but not measured. A food-derived
    frame keeps `food_acquired`'s attrs across its single-input transforms.
    `_finalize_result`'s attach then has nothing to say for the derived
    table: it has no `Derivation` column, and its one framework entry
    (purchase-gap) is unlisted again by
    `_food_expenditure_coverage._unlist_purchase_gap_entry`. So the
    inherited `'in': 'food_acquired'` summary stays in place.
    **Constraint:** `derivations.attach` *replaces* the country's summary
    whenever it has anything to say. An `income` that later registered an
    entry of its own would overwrite the pointer. The design point for the
    build is under "Item 1: decisions", "Overwrite hazard".
    Not traced: the pooled kg-mode branch (`country.py` ~11931-11942) pops
    `derivations` and re-attaches under the derived table's own name.
    Whether the `food_acquired` pointer survives there is to be read.
    The tests that pin `'in': 'food_acquired'` (`test_ghanalss_12b.py:246`,
    `test_derivations.py:393`) check `food_acquired` itself, not a derived
    table.
  - **`Feature()`.** It carries `attrs['derivations']` through
    `feature._ATTRS_CARRIERS` with `derivations.merge_attrs`, so no new
    carrier is needed.
- **Today `income().attrs` has no `derivations` entry.** The likely path:
  `_finalize_result` calls `_attach_table_derivations(df, 'Uganda',
  'income')`, and `summary_for_frame` finds neither a `Derivation` column
  nor a registered `income` entry. Confirm this by measurement before
  building.
- **`Country._country_cache_dependencies` already parses
  `Cache Dependencies`** (`country.py` ~6276). It checks that each owner and
  dependency is a cached table, that the lists are nonempty and have no
  duplicates, and that the graph has no cycles. As far as I know, Uganda is
  the only country with the block. Check with `rg`.

**Item 1: decisions for next session.** Each choice is to be stated in the
PR.

- **General or Uganda-only.**
  - **The general candidate.** It runs on the read path, beside
    `_attach_table_derivations`. For a table that has a `Cache Dependencies`
    entry and no `Derivation` column of its own, it reads each dependency for
    the waves served, through the Country API. That is built, restricted and
    finalized. It then merges the dependencies' summaries with
    `merge_attrs`.
  - **The Uganda-only candidate.** A hook in `uganda.py`.
  - **My lean: general.** That holds if the gate code stays out of every
    fingerprint (the read path is in `_EXCLUDED_CALLABLES`) and the extra
    read is cheap. The cost to measure: every `income()` call reads
    `earnings()` a second time. Uganda's `earnings` is small. Any future
    `Cache Dependencies` owner would pay the same.
- **Which keys: DECIDED (coordinator, 2026-12-22): (a), every key
  `earnings` carries, with its row count.** That is what the 2026-09-11
  decision specifies ("lists the keys present in its inputs with their row
  counts and the input table's name"), and it is what the food tables do.
  - So the pointer will also list `Uganda::earnings::gate-zero` (1,764 rows
    in 2019-20, plus the earlier waves) and
    `Uganda::earnings::unrecorded-dropped` (a deletion entry), beside the
    two named keys.
  - (b), only keys whose rows reach `income`, and (c), only the two named
    keys, are rejected.
  - **Still measure whether gate-zero households have an `income` row**,
    and say so in the PR. A gate-zero household adds 0 to `income`.
- **Overwrite hazard (design point for the build).** `derivations.attach`
  replaces the whole of `attrs['derivations'][country]` whenever it has
  anything to say for the served table. It leaves an existing summary alone
  only when it has nothing to say. `_unlist_purchase_gap_entry` exists
  because of this. The build must not depend on that by accident.
  - **Order.** If the pointer is attached before `_attach_table_derivations`
    runs, a later `income` registry entry or `Derivation` column would make
    the attach replace it silently.
  - **Rule.** The pointer has to merge, keyed by country, with whatever the
    attach produces. Attach it after the table's own summary, and union the
    two (`merge_attrs` or a key-wise union). Never assign over the result.
  - **Test.** A synthetic owner that has both a registered entry of its own
    and a keyed dependency must carry both summaries.
- **Which count.** The food shape counts the keyed rows of the **input**
  table in the waves served. For 2019-20 that is:
  - `set-rate-estimate`: 862 `earnings` rows (820 alone, plus 42 together
    with `partial-sum`);
  - `partial-sum`: 48 (6 alone, plus the same 42).

  Every estimated household has an `income` row (an estimate is never 0), so
  862 is also the `income` count. For `partial-sum`, the 6 reported-only
  households need checking.
- **Scope under `waves=`.** A request for 2018-19 only must not list the
  2019-20 counts. The summary follows the served slice, as the food path
  does.
- **`enterprise_income`.** Carry its keys too, if it has any. None are
  registered today; check.
- **Failure and `assume_cache_fresh`.**
  - The pointer must never fail an `income()` call. If the dependency read
    fails, attach no pointer and warn, the rule `derivations.attach` already
    follows.
  - Decide whether `assume_cache_fresh=True` attaches it, since attaching it
    reads another table.
- **Cache cost.** The target is 0 hashes moved. Measure with the hash probe
  and the `df_data_grabber` positive control. Add a test that pins any new
  callable in `_EXCLUDED_CALLABLES`.
- **Tests.**
  - **Synthetic.** A country with a `Cache Dependencies` owner and a keyed
    dependency. Pin the pointer's shape, `'in'`, the scoping under
    `waves=`, that the owner has no `Derivation` column, and that a failing
    dependency does not raise.
  - **`Feature()`.** The pointer is keyed by country.
  - **Held.** Uganda `income` in 2019-20 carries every `earnings` key, the
    two named ones included, each with its count and `'in': 'earnings'`.
    `'Derivation' not in income().columns`.
  - **Overwrite.** A synthetic owner with an entry of its own and a keyed
    dependency carries both summaries.
  - **Mutants.** Pointer dropped, counts taken from the wrong waves, wrong
    `'in'`, and keys from a table that is not a dependency.
- **Docs.**
  - `CONTENTS.org`: the `income` paragraph of the stage-2 section.
  - The §5 `income` lines here.
  - If the mechanism is general, one sentence in
    `docs/guide/derivations.md`. Keep shared-file hunks minimal.

## §8 PR body

````markdown
#2182 stage 2, as ruled on 2026-12-22 (B1-B7). In 2019-20 an employee paid a
set rate was asked the rate and its period instead of last month's pay, so
P3 (#2243) dropped 999 households. Their pay is now estimated from the rate
under a registered key, the terms are served as recorded in a new `labor`
table, and a sum that still omits a set-rate job is keyed as partial. Refs
#2182.

**Merge note.** The follow-up PR has merged (#2269), so this PR's diff
against development is its own five commits. It merges cleanly with
development `dec18ef52`; `tests/fixtures/uganda_baseline.json` auto-merges to
development's re-pinned food entries plus this branch's six. On that merge:
the affected tests pass (686); `earnings`, `income` and `labor` are
frame-equal to this branch's own build; the invariance fixture passes 65 of
65.

## Uganda earnings 2019-20: the set-rate estimate

`Uganda::earnings::set-rate-estimate`, for Q22 = 1 and Q77 1 or 2:

| period (Q31C) | last month's pay |
|---|---|
| Month | the rate |
| Week | rate x Q30B |
| Day | rate x days with hours last week (Q36A-G) x Q30B |
| Hour, Other | not valued |

- Q30B (weeks per month, 1-4, median 4) is used as recorded (B2).
- Also not valued: a rate not above 0, a Day rate with no hours last week,
  and a Week or Day rate with Q30B blank or 0. An estimate is never 0.
- Large and tiny rates are valued as recorded, and counted (B3, B4, B6).
- A recorded Q78 wins over the estimate.
- Second jobs are not estimated (B7).

| 2019-20 households | before | after |
|---|---|---|
| reported | 301 | 253 |
| estimated | - | 862 |
| gate-zero | 1,764 | 1,764 |
| dropped | 999 | 185 |
| served | 2,065 | 2,879 |

- 814 households are newly served: 776 with every set-rate job valued and
  38 partial. Their estimates sum to 378.2M UGX, median 245,500.
- 48 reported households rise, by 14.18M UGX in all. Their reported part is
  unchanged.
- 185 households stay dropped:
  - 106 whose only routed worker is a set-rate second job (B7);
  - 55 with no routed member;
  - 24 whose set-rate jobs all go unvalued (Other 9, Hour 7, Day with no
    hours 8).
- `Uganda::earnings::partial-sum` (B5) marks 48 households. Only the
  routing gap is keyed; ordinary item nonresponse is not.
- Every other wave of `earnings` is frame-equal.

**Validated on 2018-19**, which asked Q78 of its set-rate members too:

| set-rate members with a positive rate and Q78 | valued | median ratio | within x1.25 | within x2 |
|---|---|---|---|---|
| all (1,040) | 1,005 | 1.000 | 78.0% | 91.3% |
| Day and Week only | 368 | 0.933 | 47.6% | 79.3% |

- The aggregate ratio is 1.41 because of 14 Day and Week rows whose Q78
  repeats the rate. Without them it is 0.988.
- Households, simulating the 2019-20 routing: median 1.000, 92.5% within x2.

## New table: `labor`

The recorded pay terms per person and job, `(t, i, pid, job)` with `job` in
{main, secondary}, for 2018-19 and 2019-20 (14,561 rows).

| column | source |
|---|---|
| `Earnings` | the rate (Q31A / Q45B) |
| `EarningsUnit` | its period (Q31C / Q45C) |
| `WeeksPerMonth` | Q30B |
| `HoursLastWeek` | Q36A-G, keyed `Uganda::labor::last-week-hours` |
| `DaysLastWeek` | Q36A-G, keyed `Uganda::labor::last-week-hours` |

- **Name and grain** are GhanaLSS's `labor`, the one person-by-job table
  that serves a pay amount with its time unit.
  `Feature('labor')(['GhanaLSS', 'Uganda'])` assembles on one index.
- **Divergence, stated.** GhanaLSS's table is 12-month and carries no 7-day
  quantity. These hours are the last 7 days, and the names say so.
- **Not served:**
  - the 2018-19 second-job Q45B: its label and fill describe the older
    in-kind value, not the set rate;
  - the "other jobs" hours Q43A-G, which pool every job but the main one.
- The canonical `data_info.yml` declares only `labor.Derivation`, as
  optional.

## `income` moves in 2019-20

`income` adds `earnings` to enterprise income.

- 1,124 -> 1,759 rows: 635 new, 227 raised, none lowered.
- The rise is 392.4M UGX, exactly the estimates.
- At this head, `income` carries no `Derivation` column, so read `earnings`
  to see which part is estimated.
- Every other wave is frame-equal.

**Ruled on 2026-12-22, built in a separate follow-up PR (not in this
PR).** `income` will get no `Derivation` column, following the "One level
up" decision (`SkunkWorks/derived_values.org`). Instead,
`income().attrs['derivations']` will point at the keys `earnings`
carries, among them `Uganda::earnings::set-rate-estimate` and
`Uganda::earnings::partial-sum`. Each will carry its row count and
`'in': 'earnings'`, attached at read time.
Plan: ledger §9.

## Release note

- `Country('Uganda').earnings()` 2019-20 serves 2,879 households (was
  2,065). The set-rate employees' pay is estimated from the rate under
  `Uganda::earnings::set-rate-estimate`. A sum that still omits a set-rate
  job carries `Uganda::earnings::partial-sum`.
- `Country('Uganda').income()` 2019-20 rises accordingly: 1,759 rows, was
  1,124.
- New `Country('Uganda').labor()`, with the pay terms as recorded.
- Every Uganda cache rebuilds once, cold. No other country's does.

## Verification

All cold, in private roots. Base `62ab9ce84`.

- **Frames.** 26 other Uganda tables are frame-equal. `earnings` and
  `income` move only in 2019-20, as above. GhanaLSS `labor` is frame-equal.
- **Hashes.** All 29 Uganda tables and 232 Uganda wave hashes move, plus
  `labor` (new). Nothing else moves: 0 other tables, 0 of 47 build-transform
  and 0 of 38 framework fingerprints. The positive control moves 564 / 2,343
  / 47 / 11.
- **Tests.** `tests/test_gh2182_uganda_earnings_set_rate.py` pins:
  - every count above;
  - the full 2019-20 `Derivation` partition;
  - the 185 split;
  - the 2018-19 validation;
  - `labor` per wave;
  - the inputs of the three keys.

  Results: 485 passed without credentials (10 files) and 676 passed with
  them (15 files). The invariance fixture is re-pinned for the 3 moved and
  3 new parquets; the other 59 entries are unchanged and 65 of 65 pass.
- **Mutants.** 24 of 25 are killed without credentials. The 25th is
  equivalent: the gate excludes any household with a Q22 = 1 member, and
  every estimate needs one.
- **Unit tier.** CI-faithful at `72134a1a8`: 21,464 passed, 6,738 skipped,
  4 xfailed, 0 failed.
- **Searches.** GitNexus was unavailable, so `rg` was used. The only reader
  of `var/earnings` is `Uganda/_/income.py`.

## Ledgers

- New: `.coder/ledger/sweep-agw-uganda-earnings-rate-20261222.md`.
- The follow-up ledger merged in #2269 gets two corrections, both double
  roundings of the 2018-19 validation: the aggregate without the 14 repeated
  rows is 0.988, not 0.989, and Day and Week within x2 is 79.3% (292 of
  368), not 79.4%.

🤖 Generated with [Claude Code](https://claude.com/claude-code)
````


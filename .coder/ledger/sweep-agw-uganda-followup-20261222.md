# Prior-Art Ledger -- sweep/agw-uganda-followup-20261222 (review follow-ups to PR #2243; #2182 stage 2 design)

> Per-task ledger.  Inherits `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml` and `sweep-agw-uganda-20261221.md` (the PR
> #2243 ledger, whose §6 rulings stand).  Stacked on `e2eea5d07` (PR #2243,
> APPROVE, dispatch `8c75baa6`).  Owner: Sue (AgW Uganda owner).

**Search tier used:** ripgrep+git floor (GitNexus MCP: connection closed).
Substitutes: `rg` sweeps, `git diff --stat`, targeted tests, the hash probe.

## §1 Task, restated

From the review of PR #2243 (`review.md`, dispatch `8c75baa6`) and the
maintainer ruling of 2026-12-22 on #2182 ("Investigate an estimate"):

- **A. Text and test follow-ups, no served value moves.**
  - F1: the 2019-20 `s8q77` split, in `CONTENTS.org` and in
    `Uganda::earnings::unrecorded-dropped`.
  - F2: the reference-period mismatch, in `Uganda::earnings::gate-zero`.
  - F4: credential-free pins that kill the review's mutants B, D and F.
  - F5: add Malawi's stale `people_last7days` comment to the re-warm note.
- **B. #2182 stage 2.** Investigate a rate x time estimate for the 2019-20
  set-rate workers. Validate it on 2018-19. Propose a registered derivation
  and the alternative. Design only: nothing that serves values is built.

## §2 Existing machinery used

- `uganda.earnings_household_rule` / `EARNINGS_SOURCES` / `EARNINGS_FILES` /
  `GSEC2_FILES`: the #2182 gate. Part B reads it and adds nothing to it.
- `derivations.yml` registry (`lsms_library/derivations.py`, `BASES`): the
  form a stage-2 estimate would take.
- Scripts (scratch, `scripts-agwu/`): `partb.py`, `partb2.py`, `partb3.py`
  (Part B), `mutfu.py` + `wip/mutfu.json` (F4 mutants, the reviewer's exact
  strings from `evidence/scripts/mut.py`), `hashprobe.py` / `hashcmp.py`.

## §3 Idiosyncrasy relied on (CONTENTS.org and the Section 8 notes read first)

**The 2019-20 release applies the manual's pay routing, and the 2018-19
release does not.** Both waves use the same Section 8 form. The interviewer
manual shipped with 2019-20 is headed "Manual of Instructions for Uganda
National Panel Survey 2018/19". It says, under "Questions 31A - 31C: Amount
paid and periodicity", that employees paid a set rate (Q77 = 1, or 2 set
rate plus commission) give the rate (Q31A) and its period (Q31C: 1 Hour, 2
Day, 3 Week, 4 Month, 96 Other). Under "Question 78: Earnings in the last
month" it says "Those who report one of the other types of payment in
question 77 (i.e. codes 3-96), record their earnings here."

- **2019-20 follows the manual.** All 1,120 set-rate members have a rate and
  none has `s8q78`.
- **2018-19 asked Q78 of them as well.** 1,057 of its 1,065 set-rate members
  have `s8q78`.

That second fact is what makes a validation possible. It is also its first
caveat: the 2018-19 amounts were answered off the manual's route, right
after the rate.

Also relied on, from the PR #2243 notes:
- Section 8's age floor (10 from 2013-14);
- the gate's routing (main-job pay follows Q22 = 1; second-job pay follows
  Q41 = 1 from 2011-12);
- presence judged on the file as stored (`missing_codes=False`).

## §4 Part A -- what changed

- **F1.** `CONTENTS.org` (earnings idiosyncrasies) and the `unrecorded-dropped`
  entry now carry:
  - the split (1,120 set-rate: 0 `s8q78`, 1,120 `s8q31a`; 279 others: 278
    `s8q78`);
  - the second job's same routing (168 set-rate second jobs: 0 `s8q80`, 163
    `s8q45b`);
  - 838 of the 999 dropped households have a set-rate worker with a rate;
  - in 106 more of the dropped households the only routed worker is a
    set-rate second job, and the other 55 have no routed member (partb4);
  - the 2,065 served rows are a selected sample (1,764 gate-zero, none
    of whose members worked for pay in the last 7 days; 301 reported);
  - **51 of the 301 reported households also have a set-rate worker (67
    members) whose pay is missing from their sum.** This is new and goes
    beyond the review's F1.

  Two assumptions were added to `unrecorded-dropped`: the routing (basis
  `questionnaire`, the manual) and the counts (basis `derived-from-data`).
- **F2.** A `variable-label` assumption was added to `gate-zero`. Q4 asks
  about the last week. The 2018-19 / 2019-20 amounts ask about the last month
  (3,717 gate-zero rows: 1,953 + 1,764). The 2009-10 to 2015-16 amounts are
  the last cash payment, which covers its own period (Q31C / Q45C). In those
  waves 933 of 8,024 gate-zero households have a Q5 = Yes member ("this type
  of work in the last 12 months"; 184 / 204 / 213 / 147 / 185).

  The `modelling-choice` assumption now says the 0 stands for every
  gate-zero row, by ruling. Every number was re-measured (step `agwu-b0c`)
  and matches the review and the pinned counts table.
- **F4.** Three changes:
  - `test_gh2182`: `SECOND_ANY` pinned for every wave, and the routing
    behaviour test parametrized over all seven screened waves.
  - `test_gh2183`: each flag reads its Section 8 question NUMBER (Q4; Q6, Q8;
    Q12), for every wave from 2009-10.
  - `test_uganda_323_grain`: an ungated synthetic long-form frame in which
    member and visitor counts differ.
- **F5.** The re-warm note in `sweep-agw-uganda-20261221.md` now carries
  Malawi `data_scheme.yml` lines 649-652 with the replacement text. Malawi is
  not edited.

## §5 Part B -- #2182 stage 2, a rate-based estimate (DESIGN ONLY)

All counts are from held GSEC8, read with `convert_categoricals=False`;
presence uses `missing_codes=False`. Steps `agwu-b0c` (`partb*.py`), output
in `out/agwu-b0c/partb{,2,3}.json`.

### What the instrument records for a set-rate worker (both waves)

| question | variable | 2019-20 fill, of the 1,120 |
|---|---|---|
| Q77 pay type (1 set rate, 2 set rate + commission) | `s8q77` | 1,058 + 62 |
| Q31A set rate, UGX before taxes | `s8q31a` | 1,120 (one is 0; none decoded) |
| Q31C its period: Hour / Day / Week / Month / Other | `s8q31c` | 1,120: 11 / 403 / 61 / 631 / 14 |
| Q36A-G hours worked each day, last 7 days, main job | `s8q36a-g` | 1,120 any; 1,022 with hours > 0 |
| Q30 months worked in this job, last 12 months | `s8q30` | 1,120 (0-12, median 12) |
| Q30B weeks per month worked, last 12 months | `s8q30b` | 1,120 (1-4, median 4) |

There is no days-per-month question. Days come from Q36 (days with hours >
0). `s8q30b` is in the release with the label "30b. During the last 12
months, for how many weeks per month did [NAME] work?". It is NOT in the
paper form's column list (page 29 reads 30, 32, 33, 70, 71, 35, 72, 37).
Q43A-G pools all other jobs. 2018-19 holds the same variables (set-rate fill
1,058 for each).

### The construction (reference period = last month, as `s8q78`)

| Q31C | estimate |
|---|---|
| Month | rate |
| Week | rate x W |
| Day | rate x days worked in the last 7 days x W |
| Hour | rate x hours worked in the last 7 days x W |
| Other | not valued |

W is weeks worked per month. Variant **B** uses `s8q30b`; variant **A** uses
52/12.

### Coverage in 2019-20

Every rate valued, variant B (the recommended configuration is measured
below):

- **Members.** 1,106 of the 1,120 can be valued (the 14 with period Other
  cannot). 14 estimates are 0: 13 Day or Hour rates with no hours last week,
  and 1 monthly rate recorded as 0.
- **Tiny rates.** Five set-rate rates in 2019-20 are below 1,000 UGX: Month 0,
  Day 1, Day 500, Week 7 and Other 100. 2018-19 has none.
- **The 999 dropped households.** Every one of them falls in exactly one of
  three groups. Each with a routed member is explained by the set-rate
  routing:
  - 838 have a set-rate main-job worker with a rate;
  - 106 have no main-job employee, and their only routed worker is a
    set-rate second job (no `s8q80`);
  - 55 have no routed member at all (a Yes or blank screen).
- **Dropped households valued.** 829 get a value from the estimate.
  - 799 of those have every routed member valued. In each of the other 30,
    a set-rate second job is still blank.
  - 8 would be valued 0, from 9 Day or Hour members with no hours.
  - 170 stay unvalued: the 106 second-job-only households, 9 whose set-rate
    worker's period is Other, and the 55.
- **Size.** The dropped households' monthly estimates have a median of
  240,000 UGX (B; A 260,000) and sum to 387M (B; A 411M). The 301 reported
  households served today have a median of 120,000 and sum to 75.7M.
- **Served households that would MOVE.** 48 of the 51 reported households
  with a set-rate worker gain an estimate, adding 14.2M UGX (B; A 15.4M) to
  their 75.7M.

### Validation on 2018-19

The 2018-19 set-rate members with a positive rate and a positive `s8q78`
number 1,040; 1,017 of them can be estimated. The 17 with `s8q78` = 0 are
excluded from the ratio, as are the 23 with period Other. The ratio is
estimate / recorded `s8q78`.

| Q31C | n | B: median, within x1.25, within x2 | A: median, within x1.25, within x2 |
|---|---|---|---|
| Month | 637 | 1.000, 95.6%, 98.3% | same |
| Day | 325 | 0.933, 48.6%, 79.7% | 1.083, 45.9%, 78.8% |
| Week | 45 | 1.000, 37.8%, 73.3% | 1.387, 37.8%, 66.7% |
| Hour | 10 | 3.30, 0%, 20% | 4.77, 0%, 0% |
| pooled | 1,017 | 1.000, 77.1%, 90.5% | 1.000, 76.2%, 89.7% |
| pooled without Month | 380 | 0.933, 46.1%, 77.4% | 1.083, 43.7%, 75.3% |
| reweighted to 2019-20's period mix | 1,106 | -, 74.3%, 89.4% | -, 73.3%, 88.4% |

- **The Month stratum is mostly tautological.** 563 of its 637 rows have
  `s8q78` exactly equal to `s8q31a`. So it shows that monthly-paid
  respondents give the rate as last month's pay. It validates no time
  construction. The time construction is tested on the 380 Day / Week /
  Hour rows alone: within x2 for 77% (B).
- **The aggregate is not the median.**

  | | B | A |
  |---|---|---|
  | sum(estimate) / sum(`s8q78`), all rows | 1.41 | 1.50 |
  | Day | 3.02 | 3.40 |
  | Month | 0.995 | 0.995 |

  The whole excess comes from **16 rows outside Month where `s8q78` equals
  the rate**: a daily, weekly or hourly rate given again as "last month's
  earnings". Their ratio is about days x weeks, up to x30. Without them the
  aggregate is 0.995 (B) / 1.044 (A). Without them and without Month, on 364
  rows, it is 0.994 (B) / 1.236 (A), within x1.25 for 47.8% / 45.6% and
  within x2 for 80.5% / 78.6%.

  Each of the 16 has two readings:
  - the benchmark repeats the rate (Day 5,000 with `s8q78` 5,000);
  - the period is mis-coded, so the "daily" rate is a monthly salary (Day
    300,000 and Day 5,300,000 UGX).

  The data cannot tell them apart. Day rates of 100,000 UGX or more: 6 in
  2018-19, 3 in 2019-20. Of 50,000 or more: 13 and 8.
- **Household level.** This takes 2018-19 as if it were routed like 2019-20:
  set-rate `s8q78` removed, estimates added.
  - 860 reported households have a set-rate worker.
  - 784 would be dropped without the estimate; 843 are valued with it.
  - Against the recorded household `Earnings` (830 positive), the ratio has a
    median of 1.000 under both variants. Within x1.25: 78.4% (B), 77.2% (A).
    Within x2: 91.6% (B), 91.2% (A).
  - Summed over those households: 499M (B) and 529M (A) against 358M
    recorded, again from the 16 rows.
- **Caveats on the benchmark.**
  - It is a different year.
  - The 2018-19 amounts were asked off-route, right after the rate, which
    the Month stratum's 88% exact equality suggests.
  - The last 7 days stand for the month (98 of the 2019-20 set-rate members
    worked 0 hours last week).

### The second job: scoped out of the proposal

- 168 set-rate second jobs in 2019-20 have no `s8q80`; 163 of them have a
  rate (`s8q45b`, period `s8q45c`).
- There is no weeks-per-month question for the second job, and Q43A-G pools
  all other jobs.
- There is no validation sample: 2018-19's `s8q45b` / `s8q45c` carry the older
  labels ("estimated value of payment received in kind", "What period of time
  did the last cash payment ... cover").
- Cost: 30 of the 829 valued households stay partly valued, and the 106
  dropped households whose only routed worker is a set-rate second job stay
  dropped.

### The recommended configuration, measured

This is what B2, B4, B6 and B7 recommend, plus a zero rate left unvalued:
- weeks per month from Q30B;
- Month, Week and Day rates only;
- a rate above 0;
- a Day rate only where some day last week had hours;
- Hour and Other unvalued;
- no second jobs.

Step `agwu-b0c`, `partb4.py`.

- **2019-20.**
  - 1,081 of the 1,120 members are valued.
  - 814 dropped households get a value. 776 of them have every routed
    member valued. 38 are partly valued: 30 by a set-rate second job, and
    the rest by an Hour member (3), a Day member with no hours (4) or a zero
    rate (1); a household can fall in more than one.
  - 185 stay dropped: 106 second-job-only, 55 with no routed member, 9 with
    period Other, 7 Hour-only and 8 Day-with-no-hours.
  - The 48 served households move by the same +14.2M UGX.
  - The dropped households' estimates have a median of 245,500 UGX and sum
    to 378M.
- **2018-19 validation.**
  - Members: 1,005 of the 1,040 are valued.
    - Pooled: median 1.000, within x1.25 78.0%, within x2 91.3%; aggregate
      1.41.
    - Day and Week only (368): median 0.933, within x1.25 47.6%, within x2
      79.3% (292 of 368; 79.4% here before 2026-12-22 was a double rounding).
    - Without the 14 valued rows whose amount repeats the rate: pooled
      within x2 92.5%, aggregate 0.988 (0.98845; 0.989 here before 2026-12-22 was a double rounding). Day and Week only (354): within
      x1.25 49.2%, within x2 82.2%, aggregate 0.964.
  - Households: 860 affected and 835 valued. Ratio: median 1.000, within
    x1.25 79.3%, within x2 92.5%. Summed, 495M against 358M recorded; the
    repeated-rate rows again account for the excess.

### Proposed treatment (a): a registered derivation -- NOT BUILT

```yaml
Uganda::earnings::set-rate-estimate:
  waves: ['2019-20']
  columns: [Earnings]
  rows: {}
  rule: >-
    An employee paid a set rate (Q77 = 1 or 2) was not asked last month's
    earnings (Q78). Their last-month pay is estimated from the rate (Q31A) and
    its period (Q31C): a monthly rate as given; a weekly rate times the weeks
    worked per month (Q30B); a daily rate times the days with hours in the
    last 7 days (Q36A-G) times Q30B; an hourly rate times the hours worked in
    the last 7 days times Q30B. A rate whose period is Other, and a daily or
    hourly rate with no hours last week, is not valued. A household's Earnings
    is the sum of its recorded amounts and these estimates, and the row
    carries this key when any part of it is estimated. Second jobs are not
    estimated.
  function: lsms_library.countries.Uganda._.uganda:derive_set_rate_earnings
  inputs: lsms_library.countries.Uganda._.uganda:inputs_earnings_set_rate
  raw_variables: [s8q22, s8q77, s8q31a, s8q31c, s8q30b, s8q36a, s8q36b, s8q36c,
                  s8q36d, s8q36e, s8q36f, s8q36g, s8q78, s8q80]
  assumptions:
    - text: Q78 is not asked of Q77 = 1 or 2; they give Q31A and Q31C.
      basis: questionnaire
      evidence: 2019-20 interviewer manual, "Questions 31A - 31C", "Question 78".
    - text: Q30B is weeks worked per month; Q36A-G is the actual hours each day of the last 7 days.
      basis: variable-label
      evidence: GSEC8 labels of s8q30b, s8q36a-g (2019-20); Q30B is not on the paper form.
    - text: The last 7 days' days and hours, and Q30B, stand for last month.
      basis: modelling-choice
      evidence: ruling (to come).
    - text: Validation on 2018-19 (the table above).
      basis: derived-from-data
      evidence: this ledger, section 5.
```

**Cost, if built.** The function belongs in `uganda.py` (or in 2019-20's
`mapping.py`); either moves every Uganda hash, so this is a Uganda re-warm.
`earnings` 2019-20 goes from 2,065 to about 2,894 rows; 48 served values
rise. This is a derivation, not a fabrication: registered, keyed, with the
inputs handed back (CLAUDE.md, "A derived value is a FIRST-CLASS value").

### Alternative (b): serve the rate and its period as recorded columns

Earnings would stay as it is now: 999 dropped, and 51 households served a
partial sum. The members' pay terms would be served as recorded, in a
person-level table at `(t, i, pid)` (main job only, or `job` in the index).
It would have:
- `PayType` (Q77),
- `PayRate` (Q31A, UGX),
- `PayRatePeriod` (Q31C: Hour / Day / Week / Month / Other),
- `WeeksPerMonth` (Q30B),
- `HoursLast7Days` (sum of Q36A-G).

Q31A and Q31C exist in 2018-19 and 2019-20 only. Earlier waves record the
last cash payment and the period it covered, which is not a rate. Users then
construct their own estimate. No new derivation; a new table, so a Uganda
`data_scheme.yml` edit and a Uganda re-warm.

### Questions for the maintainer (§6) -- each stands alone

- **B1. Estimate, or serve the terms?**
  - The 2019-20 set-rate employees (1,120 members, in 838 of the 999 dropped
    households and 51 of the 301 reported ones) have a rate and its period
    but no amount. Another 106 dropped households' only routed worker is a
    set-rate second job.
  - Options:
    - (a) a registered estimate `Uganda::earnings::set-rate-estimate`;
    - (b) serve the rate, period, weeks per month and last-week hours as
      recorded columns of a person-level table, and leave `earnings` as it
      is;
    - (c) both.
  - On 2018-19, where the same group answered both, the recommended
    configuration (B2-B7) is within x2 of the recorded last-month pay for
    91.3% of members. That falls to 79.3% once the monthly-paid are set
    aside, since 88% of them simply repeat the rate. At the household level,
    92.5% of households fall within x2.
  - Under that configuration, (a) adds 814 households to 2019-20 (776 fully
    valued) and raises 48 served values by 14.2M UGX in total. With every
    rate valued: 829 households (799 fully).
  - Recommendation: (c). The estimate fixes a systematic selection in
    2019-20 that a user cannot see, and the terms let a user check or redo
    it.
- **B2. Weeks per month: the recorded Q30B, or 52/12?** This applies if B1
  is (a) or (c). Q30B is recorded for all 1,120 (1-4, median 4).
  - On 2018-19 Day / Week rows Q30B gives medians 0.933 / 1.000, against
    1.083 / 1.387 for 52/12.
  - Q30B gives an aggregate (without the 16 repeated-rate rows and without
    Month) of 0.994, against 1.236 for 52/12.
  - Recommendation: Q30B.
- **B3. A daily rate that looks like a salary.** This applies if B1 is (a)
  or (c).
  - 2019-20 has 3 Day rates of 100,000 UGX or more (8 of 50,000 or more).
    In 2018-19, 16 rows outside Month whose last-month amount equals the rate
    raise the aggregate ratio from 0.995 to 1.41.
  - A mis-coded Day rate is multiplied by about 26, and 2019-20 has no
    amount to check it against.
  - Options:
    - (i) value every rate as recorded and count the large ones in
      CONTENTS;
    - (ii) leave a Day rate above a stated threshold unvalued (a threshold
      with no document behind it).
  - Recommendation: (i).
  - The same question applies at the other end. 2019-20 has a monthly rate
    of 0, a Day rate of 1 UGX, a Day rate of 500 and a Week rate of 7. The
    recommended configuration leaves the 0 unvalued and values the others as
    recorded.
- **B4. Hourly rates.** This applies if B1 is (a) or (c). 11 members in
  2019-20. On 2018-19 (10 members) the estimate runs 3.3x the recorded pay
  at the median, and none is within x1.25. Value them, or leave them
  unvalued? Recommendation: unvalued.
- **B5. The 51 partly valued households.** This applies if B1 is (b), and to
  the 3 of the 51 that (a) does not reach. 51 of the 301 reported 2019-20
  households have a set-rate worker (67 members) whose pay is missing from
  the served sum. Options:
  - (i) serve the partial sum as now;
  - (ii) serve it under a registered key saying it is partial;
  - (iii) drop them as unknown.

  Recommendation: (ii).
- **B6. A day or hour rate with no hours last week.** 13 members in 2019-20
  (plus 1 monthly rate recorded as 0). Valuing them gives 0, which values 8
  dropped households at 0. Value them at 0, or leave them unvalued?
  Recommendation: unvalued. A week off says nothing about the month's pay at
  a set rate.
- **B7. Second jobs.** 168 set-rate second jobs in 2019-20 have no amount.
  There is no weeks-per-month question and no validation sample, and the
  hours pool all other jobs. Should they be left out of any estimate? If so,
  30 valued households stay partly valued, and 106 dropped households whose
  only routed worker is a set-rate second job stay dropped. Recommendation:
  leave them out, and serve their rate and period as recorded under (b) or
  (c).

## §6 Verification (Part A at `9a63a125a`)

Step `agwu-fu1`: `e2eea5d07` with the Part A patch applied. The patch is
byte-identical to `git diff e2eea5d07 9a63a125a`.

- **Mutants, credential-free** (`LSMS_SKIP_AUTH=1`, empty `LSMS_CONFIG_DIR`,
  `aws_creds_available False`). These are the reviewer's exact strings, run
  against the three test files.

  | mutant | tests at `e2eea5d07` (52 passed, 36 skipped) | tests at `9a63a125a` |
  |---|---|---|
  | B, 2009-10 `second_any` False | SURVIVED | KILLED by `test_second_job_routing_is_pinned_for_every_wave`, `test_second_job_routing_differs_by_wave[2009-10]` |
  | D, 2018-19 Q8/Q12 swapped | SURVIVED | KILLED by `test_each_flag_reads_its_question_number[2018-19]` |
  | F, visitors kept | SURVIVED | KILLED by `test_the_member_rows_are_kept_not_the_visitor_rows` |

- **Tests.** The three files plus `test_derivations.py`:
  - credential-free, 113 passed, 37 skipped, every new test PASSED (none
    skipped);
  - with credentials, 150 passed (379 s).
- **Hash probe.** `derivations.yml`, `CONTENTS.org` and tests are not build
  inputs, measured rather than assumed. The patched tree against `e2eea5d07`
  moves:

  | | moved | positive control (no-op in `df_data_grabber`) |
  |---|---|---|
  | `_table_cache_hash` | 0 of 560 | 560 |
  | `Wave._input_hash` | 0 of 2,353 | 2,323 (30 None both sides) |
  | `build_transforms_fingerprint` | 0 of 46 | 46 |
  | `framework_imports_fingerprint` | 0 of 38 | 11 |

- **Merges.**
  - `git merge-tree --write-tree` against the 30 most recently updated
    `sweep/*` lanes: all clean.
  - A merge with GitHub development `dd2ed12a0`: no conflict (`17944db38`,
    local only).
  - `git diff --check e2eea5d07...HEAD`: clean.
- **Whole unit tier.** CI-faithful (`LSMS_SKIP_AUTH=1`, empty
  `LSMS_CONFIG_DIR`, `aws_creds_available False`), on `17944db38`
  (`dd2ed12a0` + `9a63a125a`), `-n 12 --dist=loadfile --timeout=600`, BLAS 1,
  `LSMS_BUILD_WORKERS=1`: **21,287 passed, 6,650 skipped, 4 xfailed, 0
  failed** (1,010 s). Step `agwu-mfu`.

## §7 The #2235 follow-up (coordinator, 2026-12-22): done after the development merge

#2235 merged as `98a72e59d`. The PR #2243 body promised two things:
- add Uganda to `ISA_FLAG_COUNTRIES` in `tests/test_gh2184_work_flag_dtype.py`;
- reword #2235's `people_last7days.working_age` note in
  `lsms_library/data_info.yml` to "eligible for this country's module".

Both files' hunks exist only on development, and this branch is stacked on
`e2eea5d07` and does not merge development until told. So the edit is held
as a patch, `scripts-agwu/wip/followup2235.patch` (6 insertions, 5
deletions), to commit right after the merge. It also replaces the list's
stale comment "(Uganda serves none)" with "(Uganda since GH #2183)". The new
note reads "eligible for this country's module (an age cutoff or the
instrument's own skip)". The parenthetical is kept from #2235's note, because
"floor" would be wrong for any country whose cutoff has an upper bound. A
first draft said "floor"; it was verified as below and then reverted to
"cutoff", a note-only change.

Verified on a local merge of GitHub development `98a72e59d` and `9a63a125a`
(`a57825d4b`, step `agwu-m35`), with the patch applied:
- tests run: `test_gh2184_work_flag_dtype.py`, `test_gh2183`,
  `test_schema_consistency.py`, `test_gh2076_working_age.py`,
  `test_derivations.py`;
- credential-free, 358 passed, 17 skipped;
- with credentials, 375 passed, including
  `test_served_flags_are_boolean[Uganda]`;
- `git diff --check` clean;
- hash probe, merge against merge + patch: 0 of 560, 0 of 2,353, 0 of 46,
  0 of 38.

**Whole unit tier on the real merge.** Run on GitHub development
`98a72e59d`, merged with `b1c9fc3e4` and the patch committed locally
(`e6844602c`, never pushed), step `agwu-m35`, CI-faithful, `-n 12
--dist=loadfile`. Result: 21,322 passed, 6,660 skipped, 4 xfailed and 10
failed (1,582 s). None of the 10 is the code:
- 9 in `test_pr_docs_lane.py`: my step script put `/usr/bin` ahead of the
  venv on `PATH`, so the tests' `python3` was the system 3.6 ("future
  feature annotations is not defined"), the same artefact the review hit;
- 1 in `test_gh1463_endpoint_secondary.py`: a child process aborted under
  load ("terminate called without an active exception", exit -6).

Rerun with the venv first on `PATH`, both files give 45 passed, 0 failed.
`39ccd333e` came after this run and touches only `CONTENTS.org`,
`derivations.yml` and this ledger. `test_derivations.py` and `test_gh2182`
pass on it (85 passed, step `agwu-fu2`).

**Committed after the merge.** PR #2243 merged as `e4b80dc3b`, after #2235.
On the coordinator's go-ahead, development `e4b80dc3b` was merged into this
branch with no conflict (`f4969f1c1`; the objects were already in the local
store, so nothing was fetched). The held patch is committed as `1a8bc463c`.

## §8 Final checks at `1a8bc463c` (development `e4b80dc3b` + this branch)

- **Hash probe**, `e4b80dc3b` against `1a8bc463c` (steps `agwu-fubase`,
  `agwu-fuaff`): 0 of 563 `_table_cache_hash`, 0 of 2,365 `Wave._input_hash`,
  0 of 47 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint`. The positive control is §6's.
- **Whole unit tier**, step `agwu-fuunit`. CI-faithful: `LSMS_SKIP_AUTH=1`,
  empty `LSMS_CONFIG_DIR`, `aws_creds_available False`, the venv's Python
  first on `PATH` (the step's own), `-n 12 --dist=loadfile --timeout=600`,
  BLAS 1, `LSMS_BUILD_WORKERS=1`. Result: **21,417 passed, 6,723 skipped, 4
  xfailed, 0 failed** (929 s).
- **Affected tests**, ten files: `test_gh2184`, `test_gh2182`, `test_gh2183`,
  `test_uganda_323_grain`, `test_gh2230`, `test_schema_consistency`,
  `test_gh2076_working_age`, `test_derivations`, `test_gh849`, `test_gh2146`.
  - Without credentials: 446 passed, 55 skipped.
  - With credentials (`-n 4`): 501 passed, including
    `test_served_flags_are_boolean[Uganda]`.
- **`git diff --check e4b80dc3b...HEAD`**: clean.
- **Merge-tree** against the 30 most recently updated `sweep/*` lanes: clean
  except two branches, which already conflict with development `e4b80dc3b`
  itself, in files this branch does not touch. Both were clean against the
  pre-merge head `211a74bb6`.
  - `agw-participation-note-20261221`: Mali `2021-22/_/mapping.py`.
  - `framework-20261220`: `AGENTS.md`, Ethiopia `CONTENTS.org`, its ledger.
- **Mutants B, D, F**: §6, run at `9a63a125a`. The three test files are
  unchanged since.

## §9 PR body (Part A + the #2235 follow-up; Part B ships after its rulings)

```markdown
Follow-up to #2243 (merged as `e4b80dc3b`) and #2235: the review findings of
#2243 and the Uganda line #2235 left for after both merged. Text, tests and
one schema note; **no served value moves**. Refs #2182, #2183.

## Uganda earnings (#2182): why 2019-20 lost its amounts, and what a gate-zero 0 means

Text only, in `Uganda/_/CONTENTS.org` and `Uganda/_/derivations.yml`.

- **`unrecorded-dropped`.** The 2019-20 release follows the interviewer
  manual. Q78 ("In the last month, how much did you earn?") goes only to
  employees paid other than at a set rate. An employee paid a set rate gives
  the rate (Q31A) and its period (Q31C) instead. 2018-19 uses the same form
  but asked Q78 of everyone (1,057 of 1,065 set-rate members have `s8q78`).

  | 2019-20, Q22 = 1, by `s8q77` | members | with `s8q78` | with rate `s8q31a` |
  |---|---|---|---|
  | 1 or 2 (set rate) | 1,120 | 0 | 1,120 |
  | 3, 4 or 96 (other) | 279 | 278 | 0 |

  - The second job is routed the same way: 168 set-rate second jobs, none
    with `s8q80`.
  - The 999 dropped households split exactly:
    - 838 have a set-rate main-job worker with a recorded rate;
    - 106 have a set-rate second job as their only routed worker;
    - 55 have no routed member.
  - So the 2,065 served rows are a selected sample. 51 of the 301 reported
    households are served a sum missing a set-rate worker's pay (67
    members).
- **`gate-zero`.** The screen and the amounts have different reference
  periods. Q4 asks about the last 7 days.
  - In 2018-19 and 2019-20 the amounts ask about the last month (3,717
    gate-zero rows).
  - In 2009-10 to 2015-16 the amount is the last cash payment, over its own
    period. There, 933 of 8,024 gate-zero households have a member who did
    such work in the last 12 months.
  - The 0 stands, by the 2026-12-21 ruling.

## Tests: the review's surviving mutants now fail without credentials

| mutant (from the #2243 review) | killed by |
|---|---|
| B: 2009-10 second-job pay routed by Q41 = 1 only | `test_second_job_routing_is_pinned_for_every_wave`, `test_second_job_routing_differs_by_wave[2009-10]` (now parametrized over all seven screened waves) |
| D: 2018-19 farm and unpaid-help questions swapped | `test_each_flag_reads_its_question_number[2018-19]` (each flag pinned to its Section 8 question number, every wave from 2009-10) |
| F: visitor rows kept instead of members | `test_the_member_rows_are_kept_not_the_visitor_rows` (synthetic long-form GSEC15A) |

All three survive the tests at `e2eea5d07` and fail the new ones, with
`LSMS_SKIP_AUTH=1` and no credentials.

## The #2235 follow-up

- `tests/test_gh2184_work_flag_dtype.py`: Uganda joins `ISA_FLAG_COUNTRIES`.
  Its four `people_last7days` flags are asserted boolean as served, and the
  test passes. The stale comment "(Uganda serves none)" is updated.
- `lsms_library/data_info.yml`: the `working_age` note reads "eligible for
  this country's module (an age cutoff or the instrument's own skip)", per
  the 2026-12-21 ruling on its meaning.

## Ledgers

- The #2243 ledger's re-warm note now also carries Malawi's stale
  `people_last7days` comment in `Malawi/_/data_scheme.yml`. Malawi is not
  edited, because that file is hashed and a comment would re-warm every
  Malawi table.
- New ledger `.coder/ledger/sweep-agw-uganda-followup-20261222.md`. It also
  records the stage-2 investigation for #2182, which builds nothing; that
  work ships separately after its rulings.

## Verification (head `1a8bc463c`, development `e4b80dc3b` merged in)

- **No cache moves.** Hash probe `e4b80dc3b` -> `1a8bc463c`: 0 of 563
  L2-country hashes, 0 of 2,365 L2-wave, 0 of 47 build-transform and 0 of 38
  framework-import fingerprints. A no-op positive control in
  `df_data_grabber` moved 560 / 2,323 / 46 / 11.
- **Whole unit tier.** CI-faithful (no credentials, the venv's Python first
  on `PATH`), `-n 12 --dist=loadfile`: 21,417 passed, 6,723 skipped, 4
  xfailed, 0 failed.
- **The ten affected test files.** 446 passed without credentials; 501
  passed with them, including `test_served_flags_are_boolean[Uganda]`.
- **Merges.** `git diff --check` is clean. Merge-tree against the 30 most
  recent lane branches is clean, except two that already conflict with
  development itself in files this PR does not touch
  (`agw-participation-note-20261221`, `framework-20261220`).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

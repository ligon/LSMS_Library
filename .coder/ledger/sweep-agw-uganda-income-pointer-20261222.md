# Prior-Art Ledger -- sweep/agw-uganda-income-pointer-20261222 (#2182 follow-up: the `income` pointer, F1, N1-N3)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml` and `sweep-agw-uganda-earnings-rate-20261222.md`
> (PR #2283, merged as `c27b66e5d`), whose §9 is the plan this branch builds.
> Branched from GitHub development `ff07199b9`; that ledger's branch is merged
> in (`016a04d2a`) to carry its three ledger-only commits.
> Owner: Sue (AgW Uganda owner).

**Search tier used:** ripgrep+git floor (GitNexus MCP: connection closed).
Substitutes: `rg` sweeps for every caller of `_finalize_result` (real and
stand-in), every use of `Cache Dependencies` / `_country_cache_dependencies`,
and every pin on `_finalize_result`'s source; `git diff --stat`; targeted
tests; mutants; the hash probe against the base, with a positive control.

## §1 Task, restated

The coordinator's five items (2026-12-22), from the #2283 review (dispatch
`6b231549`, `sucoder-dispatch/6b231549*/evidence/review.md`, read in full):

1. `Country('Uganda').income().attrs['derivations']` names every key
   `earnings` carries, each with its row count and `'in': 'earnings'` (ruled
   option (a)), attached after the table's own summary and never over it.
   `income` gets no `Derivation` column (the 2026-09-11 "One level up"
   decision, `SkunkWorks/derived_values.org`).
2. F1: state that the commission of Q77 = 2 members is omitted: one assumption
   in `set-rate-estimate`, one sentence in the `partial-sum` rule (why such a
   household is not keyed partial: disclosure only, confirmed), one in
   `CONTENTS.org`.
3. N1: `Uganda::labor::last-week-hours`' `contents:` names the `labor`
   section.
4. N2: a synthetic test pinning the Q22 = 1 condition (the reviewer's mutant
   A survived both tiers).
5. N3: "a synthetic Day row with seven worked days, to pin the seventh day in
   CI" (the reviewer's mutant C, days capped at 6, survived the
   credential-free tier).

## §2 Existing machinery used

| symbol | path | what it does | use |
|---|---|---|---|
| `derivations.attach` / `summary_for_frame` | `lsms_library/derivations.py` | a frame's own summary: keys in its `Derivation` column plus its registered entries at `rows: 0`; **replaces** the country's whole summary whenever it has something to say | reused, and the reason the pointer runs after it |
| `_attach_table_derivations` | `country.py` | `_finalize_result`'s derivations step (attach, then the purchase-gap and consumption unlisting) | unchanged; the pointer is a second step after it |
| `Country._country_cache_dependencies` | `country.py` | parses and validates `Cache Dependencies` (owner and dependencies cached tables, nonempty, no duplicates, acyclic); drives `_table_cache_hash` | reused as the link from `income` to its inputs |
| `merge_attrs`, `feature._ATTRS_CARRIERS` | `derivations.py`, `feature.py` | carry `attrs['derivations']` through `Feature()` per country | reused unchanged |
| roster-derived precedent | `country.py` (`household_characteristics`) | `derived.attrs['derivations'] = merge_attrs([roster])` | the same idea, read through the API |
| food precedent | `country.py`, `_food_expenditure_coverage._unlist_purchase_gap_entry` | a food-derived frame inherits `food_acquired`'s attrs and the attach, having nothing to say, leaves them | the shape the pointer reproduces |

**General, not Uganda-only.** The pointer is driven by `Cache Dependencies`,
which any country may declare; Uganda is the only country that does today
(`rg -l "Cache Dependencies" lsms_library/countries/*/_/data_scheme.yml`). A
Uganda hook would have duplicated the link `data_scheme.yml` already states
and would have needed a country module edit, which moves every Uganda hash.

## §3 Idiosyncrasy relied on (CONTENTS.org and the review read first)

- `Uganda/_/income.py` builds `income` from the L2-country parquets of
  `earnings` and `enterprise_income` and drops all-zero totals
  (`income.replace(0, np.nan).dropna()`), so a gate-zero household with no
  enterprise income has no `income` row while its `earnings` row (0, keyed
  gate-zero) is served. That is why "every key `earnings` carries" counts
  `earnings` rows, not `income` rows (§5).
- In 2019-20, Q78 is asked only of Q77 = 3, 4, 96. Q77 = 2 is "both a set
  rate and on the commission basis of sales" (the `s8q77` value label, both
  waves), and no variable records the commission amount for it, so the
  estimate values the rate only.
- Q77 is recorded only for Q22 = 1 in the release, which is why no held row
  tests the Q22 condition (N2) and a synthetic row must.
- The daily hours grid Q36A-G has seven cells; `s8q36g` is the seventh (N3).

## §4 What changed

- `lsms_library/country.py`: new module-level
  `_point_at_upstream_derivations(country, df, method_name)`, called from
  `_finalize_result` directly after `_attach_table_derivations(df, self.name,
  method_name)`. For a table with a `Cache Dependencies` entry, it reads each
  dependency through the API for the waves the frame serves (the frame's `t`)
  and adds every key of that frame's own `attrs['derivations'][country]`
  summary, key by key; the table's own entry wins a shared key. A frame that
  serves no wave lists each dependency's registered entries at `rows: 0`
  without a read. A failed dependency read warns (class name in the message)
  and adds nothing; it never raises, so a strict lever's error in the nested
  read does not fail `income`. Module-level, with `getattr(..., None)`, so the
  stand-in objects tests pass to `_finalize_result` are untouched.
- `lsms_library/_build_registry.py`: the function is in `_EXCLUDED_CALLABLES`.
- `Uganda/_/derivations.yml`: F1 assumption on `set-rate-estimate`; F1
  sentence in the `partial-sum` rule; N1 pointer.
- `Uganda/_/CONTENTS.org`: F1 paragraph after the household table (beside
  "776 with every set-rate job valued"); the `income` paragraph now describes
  the pointer.
- Tests: `tests/test_gh2182_income_derivation_pointer.py` (new);
  `tests/test_gh2182_uganda_earnings_set_rate.py` (N2, N3, N1, F1 wiring and
  held).

## §5 Measurements

All on private data roots, deleted at step end (n0226 for the first steps,
then n0175 / n0092 per the coordinator's compute change).

**F1, re-measured (step `agwu-ip1`, held GSEC8; the reviewer's numbers
hold).**
- `s8q77` value labels, both waves: 1 "a set rate", 2 "both a set rate and on
  the commission basis of sales", 3 "commission on the basis of sales",
  4 "in kind only", 96 "some other way, specify" (`s8q79` the same).
- 2019-20: set-rate members 1,120 (Q77 = 1: 1,058, Q77 = 2: 62); valued
  1,081 (Q77 = 1: 1,022, Q77 = 2: 59, by basis day 24 / month 27 / week 8).
  The 59 Q77 = 2 estimates sum to 34,953,656 UGX. They sit in 57 households,
  all `estimated`; 2 carry `partial-sum`, 55 do not, and 52 of the 55 are
  newly served (counted among the 776).
- 2018-19: the 65 valued Q77 = 2 members have a median ratio of 0.960 to Q78
  (55.4% within x1.25, 89.2% within x2, aggregate 1.17); the 940 Q77 = 1
  members 1.000 (79.6%, 91.5%, aggregate 1.43).

**The pointer (step `agwu-ip2`, warm, fresh processes).**
- `income().attrs['derivations']['Uganda']` equals `earnings()`'s own
  summary key for key: `gate-zero` 11,741, `set-rate-estimate` 862,
  `partial-sum` 48, `unrecorded-dropped` 0, each `'in': 'earnings'`.
  `income` itself is unchanged: 15,375 rows (2019-20: 1,759), no
  `Derivation` column.
- **Gate-zero households and `income`** (asked by the coordinator): the
  counts are of `earnings` rows. `income.py` drops an all-zero total, so a
  gate-zero household has an `income` row only through its enterprise
  income: 4,413 of the 11,741 gate-zero rows have one, 7,328 do not. By
  wave (gate-zero / with an income row): 2009-10 1,168 / 426; 2010-11 1,219
  / 394; 2011-12 1,722 / 779; 2013-14 1,855 / 884; 2015-16 2,060 / 1,008;
  2018-19 1,953 / 328; 2019-20 1,764 / 594. All 862 estimate rows have one.
- **Cost of the nested read.** Warm `income()` in a fresh process, three
  repeats each: first call 4.29-4.34 s with the pointer against 3.40-3.63 s
  without (the function patched to a no-op); a second call in the same
  process 0.99-1.22 s against 0.33-0.43 s. So about +0.7 s per call, the
  cost of one warm `earnings()` read. No warning either way.
- **`var/earnings.parquet` deleted, `income` warm:** the call takes 42.0 s
  (the nested read rebuilds `earnings`), serves the same 15,375 rows and the
  same pointer, warns nothing, and leaves `earnings` cached again.

**Under the cache levers, and per wave (step `agwu-ip3`, head `b52be66e3`,
fresh private root, fresh processes; raised by the advisor before
reporting).**
- **Every wave, one at a time:** `income(waves=[w])` for each of the eight
  waves serves its rows with no warning. Its `'in': 'earnings'` entries
  equal `earnings(waves=[w])`'s own summary in all eight. 2005-06 (2,229
  income rows, 1,456 earnings rows) lists the four keys at 0: none fires
  in that wave.
- **`assume_cache_fresh=True`, warm:** 1.92-1.97 s with the pointer
  against 1.44-1.55 s without (+0.45 s). The nested read is a method of the
  same `Country`, so it inherits the lever: the dependency is served by
  `_read_assumed_fresh_cache` with no hash check, as `income` is.
- **`assume_cache_fresh=True`, `var/earnings.parquet` absent:** 48.9 s
  against about 1.5 s without the pointer. The dependency's miss takes the
  ordinary path and rebuilds `earnings`, as a direct
  `earnings(assume_cache_fresh)` call with that parquet absent would. The
  frame and the pointer are unchanged, with no warning, and `earnings` is
  cached again afterwards.
- **`LSMS_NO_CACHE=1`:** 202.3 s against 109.1 s without (+93 s, 1.9x).
  The nested read rebuilds `earnings` and `enterprise_income` a second time,
  in process, after `income`'s own build has rebuilt them in its `make`
  subprocess. The in-process rebuild also brings two pre-existing
  `RuntimeWarning: Issue with categorical mapping: h1bq1` (and `h1bq3`)
  warnings to the caller. Without the pointer they stay inside the
  subprocess. Same frame, same pointer.
- **Design point, not changed.** The pointer doubles the cost of an
  `LSMS_NO_CACHE` `income()` call. That is also what `pytest
  --rebuild-caches` / `make test-full` set for the session. Two ways out,
  neither built:
  - (a) skip the dependency read under `LSMS_NO_CACHE` and warn that the
    pointer is omitted;
  - (b) serve the dependency's just-written parquet without grading under
    that lever, which trusts a cache the lever says not to trust.

  The ordinary path, the one that matters, costs ~0.5-0.7 s.

**Choice: the API read, not a parquet read.** The pointer reads each
dependency through `getattr(country, dep)(waves=...)`, so the counts are by
construction what `earnings(waves=...)` reports about itself, the dependency
is graded and rebuilt like any other read, and a missing cache heals rather
than reads as "no derivations". The cheaper alternative, reading the stored
`t` and `Derivation` columns of `var/<dep>.parquet`, would save the ~0.7 s
but would have to repeat the read gate's hash, coverage-manifest and
degraded-source grading to avoid counting a stale or partial parquet. Not
built; named here for review.

**Hashes, base `016a04d2a` (= development `ff07199b9` plus ledger) against
the tip (steps `agwu-iphbase`, `agwu-iphtip`, `agwu-iphpc`).**

| | probed | moved | positive control (no-op in `df_data_grabber`) |
|---|---|---|---|
| `Country._table_cache_hash` | 572 | 0 | 572 |
| `Wave._input_hash` | 2,398 (30 `None` both sides) | 0 | 2,368 |
| `build_transforms_fingerprint` | 47 | 0 | 47 |
| `framework_imports_fingerprint` | 38 | 0 | 11 |

No re-warm. `derivations.yml` and `CONTENTS.org` are not build inputs, and
the pointer is reached only from `_finalize_result` and is excluded. The tip
probed was the patch that became `1c5dd129f`. Nothing after it is a build
input: tests, `CONTENTS.org` prose and the ledger. So the 0-moved result
holds at the head.

## §6 Tests and mutants

**New and changed tests.**
- `tests/test_gh2182_income_derivation_pointer.py`: synthetic tier (shape and
  counts, the waves served, the table's own summary kept and winning a
  shared key, a non-owner untouched, stand-ins without a graph, a failed
  dependency warns and never raises, a frame serving no wave lists the
  registered entries at 0 without a read, the call order in
  `_finalize_result`, absent from every build fingerprint, Uganda's
  declared graph); held tier (`income` equals `earnings`' summary for all
  waves, 2019-20 and 2018-19; the 2019-20 counts; the counts are `earnings`
  rows (gate-zero 11,741 / 4,413 with an income row, 2019-20 1,764 / 594,
  estimates 862 / 862); `Feature('income')` carries it).
- `tests/test_gh2182_uganda_earnings_set_rate.py`: N2
  (`test_an_estimate_needs_main_job_status_q22_1`, Q22 = 2 and NA), N3
  (`test_the_seventh_day_counts`: all seven days, and the seventh cell only,
  through `derive_last_week_hours`, the household rule and `labor`), N1
  (each `contents:` names an existing section), F1 wiring (assumption,
  `partial-sum` sentence, `CONTENTS.org`) and held (2019-20: 59 / 57 / 55 /
  52; 2018-19: 65, 0.960, 89.2%).

**Runs.**
- Credential-free, 13 files: 419 passed, 60 skipped (`agwu-ip2`).
- With credentials, same 13 files: 476 passed, 1 failed, 2 skipped
  (`agwu-ip2`, 21 min). The failure was mine: the new held test had been
  inserted inside `test_held_2018_19_validation`, so the rest of that body
  ran in the new test (`NameError: within`). Fixed in `e62fd8988`; rerun
  below.
- With credentials at `e62fd8988`, the three #2182 files: 130 passed
  (`agwu-ipheld`); at `3ed994d80`, with the gate-zero test: 131 passed
  (`agwu-ipheld2`).
- **Unit tier, credentials hidden** (`LSMS_SKIP_AUTH=1`, an empty
  `LSMS_CONFIG_DIR`, `aws_creds_available False`, `-n 12 --dist=loadfile`), at
  `1c5dd129f`: 21,786 passed, 6,897 skipped, 4 xfailed, 0 failed (29 min,
  `agwu-ipunit`).
- The two later commits change only the two #2182 test files and four lines
  of `CONTENTS.org` prose. A credential-free pass at the head `3ed994d80`
  covered those files and every test that reads Uganda's `CONTENTS.org`
  (`test_no_build_input_in_contents_org`, `test_uganda_invariance*`,
  `test_gh2183_*`, `test_gh2151_*`, `test_cache_hash_invalidation`): 181
  passed, 121 skipped (`agwu-ipnc`).

**Mutants, credential-free (step `agwu-ipmut`): 15 of 15 killed.** Unmutated
control: 105 passed, 25 skipped.

| mutant | killed by |
|---|---|
| A: estimate without Q22 = 1 (the reviewer's A) | N2 (2 tests) |
| C1: days capped at 6 (the reviewer's C) | N3 |
| C2: the estimate's hours list drops `s8q36g` | N3 (2) |
| C3: `labor`'s hours list drops `s8q36g` | N3 (2) |
| P1: pointer call removed | call-order pin |
| P2: pointer before the table's own summary | call-order pin |
| P3: dependency wins a shared key | own-summary test |
| P4: pointer written over the own summary | own-summary test |
| P5: dependency read for all waves, not those served | waves tests (2) |
| P6: `'in'` names the owner on an empty frame | empty-frame test |
| P7: a non-owner reads dependencies | non-owner test |
| P8: a failed read raises | failed-read test |
| P9: an empty frame triggers a read | empty-frame test |
| N1 reverted | contents-pointer test |
| F1 `partial-sum` sentence removed | F1 wiring test |

**merge-tree** at `1c5dd129f` against GitHub development (then `48660b937`)
and the 40 most recent remote branches: clean against development and 33
branches; 7 conflict, and every one of them conflicts with development
itself. Re-run at the head `b52be66e3` against development `6b872f074`
(`agwu-ipmt2`): clean against development and 34 branches; the same 7
conflict, each also against development.

**Merged with development (`agwu-ipdev`).** A throwaway step clone of
`b52be66e3` merged GitHub development `6b872f074` (merge clean; not
published). It ran, credential-free, the source-pinning tests on the merged
tree: the three #2182 files, `test_purchase_gap_valuation`,
`test_build_transform_hash`, `test_failure_is_not_absence`,
`test_country_cache_dependencies`, `test_derivations`,
`test_feature_attrs_carriers` and `test_finalize_order_797`. Result: 932
passed, 61 skipped.

## §7 Residual of #2182

The five items are built. Still open, each by ruling or by choice:

1. **The issue asks for pay type and reported earnings to be exposed** ("expose
   rate, period, pay type and reported earnings separately for the two
   rounds"). `labor` serves the rate, period, weeks and hours, but not Q77
   (pay type) or Q78 / Q80 (reported amounts). That is why this PR says
   "Addresses", not "Resolves". The review notes the same gap for Q77 (F1).
2. Carried from the stage-2 ledger §7: second jobs not valued (B7); 39
   unvalued set-rate main jobs; 55 households with no routed member;
   ordinary partial sums not keyed; the 2018-19 second-job Q45B and the
   "other jobs" hours not served; `labor.Earnings` not `monetary`; the
   gate-zero households with a member absent from GSEC8 (option (b)).
3. Review §1, not in the five items: the 26 valued 2019-20 members under 16
   have no 2018-19 validation counterpart (the 2018-19 file holds ages 16 and
   over). Not stated anywhere yet; small.
4. The pointer costs about 0.5-0.7 s per warm `income()` call, and doubles
   an `LSMS_NO_CACHE` call (+93 s) (§5). The options are named, not built.
6. Documentation: the general mechanism is described in its docstring and in
   Uganda's `CONTENTS.org` only. `docs/guide/derivations.md` and `CLAUDE.md`
   ("Derived Values", "Carriers") do not mention it. Left for the
   coordinator; they are shared files outside this lane.
5. `ll.derivations()` (the corpus table) has no `income` entry, by design:
   `income` registers nothing; the pointer is on the frame.

## §8 PR body

````markdown
Addresses #2182 (follow-up to #2283). The #2283 review (dispatch `6b231549`)
approved and listed five follow-ups; this PR builds them. No served value
changes, and no cache hash moves.

## 1. `income` points at the `earnings` derivations

`income` adds `earnings` to enterprise income, and in 2019-20, 862 of its
1,759 rows contain a set-rate estimate. Under the 2026-09-11 "One level up"
decision (`SkunkWorks/derived_values.org`), a table that consumes derived
rows points at the table that derived them and does not relabel them. So
`income` still has no `Derivation` column, and
`Country('Uganda').income().attrs['derivations']` now lists every key
`earnings` carries, with its row count and `'in': 'earnings'` (ruled option
(a)):

| key | rows (all waves) | 2019-20 |
|---|---|---|
| `Uganda::earnings::gate-zero` | 11,741 | 1,764 |
| `Uganda::earnings::set-rate-estimate` | 862 | 862 |
| `Uganda::earnings::partial-sum` | 48 | 48 |
| `Uganda::earnings::unrecorded-dropped` | 0 | 0 |

- **The mechanism is general.** `country._point_at_upstream_derivations`
  reads the `Cache Dependencies` block of a country's `data_scheme.yml`,
  which already links `income` to `earnings` and `enterprise_income` for
  its cache hash. Uganda `income` is the only declared owner today.
- **It runs after the table's own summary and never writes over it.**
  `derivations.attach` replaces a country's whole summary whenever it has
  something to say, so the pointer runs after it and merges key by key. The
  table's own entry wins a key both sides list.
- **It reads each dependency through the API, for the waves served.** So the
  counts are what `earnings(waves=...)` reports about itself, and a missing
  cache is rebuilt rather than read as "no derivations".
  - Cost: about +0.7 s per warm `income()` call (4.3 s against 3.5 s in a
    fresh process; 1.0 s against 0.4 s on a repeat call). Under
    `assume_cache_fresh=True` it is +0.45 s: the nested read inherits the
    lever, so there is no hash check.
  - **Design point: `LSMS_NO_CACHE=1` doubles the call** (202 s against
    109 s). The nested read rebuilds `earnings` and `enterprise_income`
    again, in process, and so brings two existing `RuntimeWarning`s
    (`Issue with categorical mapping: h1bq1`, `h1bq3`) to the caller. The
    options are to skip the read under that lever and warn, or to trust the
    parquet the build just wrote. Neither is built; reviewer's call.
  - Each of the eight waves requested alone serves cleanly, and its pointer
    equals `earnings(waves=[w])`'s own summary.
  - Reading the stored columns of `var/earnings.parquet` instead would be
    cheaper, but it would have to repeat the read gate's grading. Not
    built.
- **It never raises.** A failed dependency read adds nothing and warns,
  naming the exception's class. That includes a strict lever's error in the
  nested read.
- **The counts are of `earnings` rows.** `income.py` drops an all-zero
  total, so a gate-zero household has an `income` row only through its
  enterprise income: 4,413 of the 11,741 do, 594 of 1,764 in 2019-20. All
  862 estimate rows have one.
- `Feature('income')` carries the pointer per country through the existing
  `_ATTRS_CARRIERS` entry.

## 2. F1: the commission of Q77 = 2 members is stated

Q77 = 2 is "both a set rate and on the commission basis of sales". The
estimate values the set rate only, and no variable records the commission
for this group.
- 59 of the 1,081 valued members are Q77 = 2, in 57 households (34,953,656
  UGX of estimates). 55 of those households carry no `partial-sum`, and 52
  of the 55 are newly served.
- On 2018-19, the 65 valued Q77 = 2 members have a median ratio of 0.960 to
  Q78 (89.2% within x2), against 1.000 for Q77 = 1.

This is now stated in three places: one assumption in `set-rate-estimate`,
one sentence in the `partial-sum` rule saying why such a household is not
keyed partial (its job is valued), and one paragraph in `CONTENTS.org`.

## 3-5. N1-N3

- **N1.** `Uganda::labor::last-week-hours` now points at the `labor` section
  of `CONTENTS.org`. A test checks that each of the three pointers names an
  existing section.
- **N2.** A synthetic member with Q22 = 2 or blank, and every other set-rate
  term, gets no estimate. This kills the reviewer's mutant A, which survived
  both tiers.
- **N3.** Two synthetic Day rows, one with hours on all seven days and one on
  the seventh cell only, pin the seventh day without credentials. This kills
  the reviewer's mutant C and two variants that drop `s8q36g`.

## Verification

- **Hashes**, base `016a04d2a` (development `ff07199b9` plus the ledger
  commits) against the code now in `1c5dd129f`: 0 of 572 tables, 0 of 2,398
  waves, 0 of 47 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint`. The positive control (a no-op in
  `df_data_grabber`) moves 572, 2,368, 47 and 11. Nothing committed since
  is a build input.
- **Mutants:** 15 of 15 killed without credentials.
- **Tests:**
  - Unit tier with credentials hidden: 21,786 passed, 0 failed (at
    `1c5dd129f`). The later commits touch only the #2182 tests and
    `CONTENTS.org` prose, and pass credential-free at the head.
  - The #2182 files with credentials: 131 passed.
  - Merged with development `6b872f074` in a throwaway clone, the #2182
    files and the tests that pin `_finalize_result` and the build registry
    by source: 932 passed.
- **merge-tree** at the head: clean against development `6b872f074`. The 7
  branches it conflicts with all conflict with development itself.

## Residual

Ledger `sweep-agw-uganda-income-pointer-20261222.md` §7.
- `labor` does not serve Q77 (pay type) or the reported Q78 / Q80, which the
  issue asks to expose. That is why this PR says "Addresses", not
  "Resolves".
- The rest is carried from #2283's ledger §7.
- `docs/guide/derivations.md` and `CLAUDE.md` do not yet describe the
  pointer.

Search tier: `rg` and `git` (GitNexus MCP unavailable).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
````

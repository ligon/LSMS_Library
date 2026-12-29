# Prior-Art Ledger -- sweep/agw-uganda-pointer-followup-20261222 (#2182: the review of PR #2305)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml` and `sweep-agw-uganda-income-pointer-20261222.md`
> (PR #2305, approved at `28032d0c7`, with the merge master). Branched from
> `28032d0c7`; the PR opens after #2305 merges.
> Owner: Sue (AgW Uganda owner).

**Search tier used:** ripgrep+git floor (GitNexus MCP unavailable). Every
reader of the `rows` field and of `attrs['derivations']` was found with `rg`
(§2); blast radius in §4.

## §1 Task, restated

The review of PR #2305 (`sucoder-dispatch/4b80d3c6*/evidence/review.md`)
approved it and listed follow-ups. The coordinator asked for these on
2026-12-22:

1. **F1.** A failed dependency read must not look like "no derivations".
   - List the dependency's registered keys with `rows: None` and `'in'` set,
     under a named warning class.
   - Check that `None` is safe wherever `rows` is read.
   - Document `None` = unread and `0` = none.
2. **F2.** Remember a failed dependency read for the life of the process.
   - A different wave request, data root or lever tries again.
   - A remembered call still warns and still lists the keys unread.
   - Record the two cost cases the PR body missed.
3. **F3.** Tests that kill the reviewer's three surviving mutants.
4. **F4.** State in `CONTENTS.org` that `partial-sum` reaches 47 of its 48
   `income` rows, and why.
5. Describe the pointer in `docs/guide/derivations.md`, including F5's two
   notes for the next country. Draft a sentence for `CLAUDE.md` here (§8)
   and leave the file alone.

`LSMS_NO_CACHE` stays as built (the reviewer judged it acceptable).

## §2 Readers of `rows` / `attrs['derivations']`, and whether `None` is safe

`rg -n "\['rows'\]|\.get\('rows'\)"` and `rg -n "attrs.get\('derivations'|ATTRS_KEY"`
over `lsms_library/`, `bench/`, `scripts/`:

| reader | what it does with `rows` | `None` safe? |
|---|---|---|
| `derivations.merge_attrs` (the `Feature` carrier, via `feature._merge_into`) | `dict.update` per country; never reads the value | yes; tested |
| pandas `to_parquet` / `read_parquet` attrs round trip, `json.dumps` | serialises `None` as `null` and back | yes; tested |
| `consumption.unlist_harmonise_entries`, `_food_expenditure_coverage._unlist_purchase_gap_entry` | treat a falsy `rows` as "not stamped" | not reached. Both run inside `_attach_table_derivations`, on the table's own summary, before the pointer runs. The call-order test pins it |
| `Country.derivations()`, `ll.derivations()` (`derivations_table`) | read the registry (`DerivationRecord.rows`), not `attrs` | not affected |
| `feature._convert_convertible_waves` (the `period=` degrade) | re-attaches through `derivations.attach`, which leaves a copied pointer in place | not reached. `recall.PERIOD_TABLES` is the food tables only |
| `bench/feature_audit/scan.py`, `diagnostics` | do not read `attrs['derivations']` | not affected |

No code sums the counts. The guide says code that does must skip `None`.

## §3 Idiosyncrasy relied on (F4)

The 48th `partial-sum` household is a 2019-20 household whose Earnings is 0.
It has no `income` row. Its raw GSEC8 rows were read through
`derivation_inputs` (step `agwu-ip5`):
- Its only reported amount is a Q78 of 0, on a main job paid in kind only
  (Q77 = 4).
- Members have set-rate second-job pay (Q79 = 1) with no Q80, which is not
  estimated (B7). That is why the household carries `partial-sum`.
- It has no `enterprise_income` row (`agwu-ip4`), so its total is zero and
  `income.py` drops it.

Not read in that step:
- `s8q41`, which the `partial-sum` rule also names;
- the members' relationship to the head.

So the wording claims neither "two second jobs" nor "the head". The
household's id and pay figures are in the step output
(`sue-compute/out/agwu-ip5/ip5.json`), not in the repo. Issue #2182 gives
aggregate counts only, and `CONTENTS.org` follows that here.

The reviewer's description ("reported earnings of 0 beside an unvalued
set-rate job") matches.

## §4 What changed

- **`lsms_library/country.py`**, all module-level beside the pointer:
  - New `DerivationPointerWarning(UserWarning)`.
  - New `_FAILED_DEPENDENCY_READS` (the process memo) and
    `_dependency_read_key(country, dep, waves)`. The key is: country, dependency,
    the waves requested, `data_root()`, `countries_root()`,
    `assume_cache_fresh`, and every `LSMS_*` environment variable.
  - In `_point_at_upstream_derivations`, a failed (or remembered) read lists
    `summary_for_frame(pd.DataFrame(), country, dep)` with `rows: None`, and
    warns with the new class. A remembered call says so and is not retried.
  - Between two dependencies listing one key, the first entry is kept, but
    an unread entry gives way to a later count.
  - Blast radius: the pointer has one caller, `_finalize_result`, and is in
    `_EXCLUDED_CALLABLES`. The memo, the key function and the class have no
    other reader. A test pins that none of the four names appears in any
    closure part.
- **`docs/guide/derivations.md`**, "What is NOT labelled": the pointer, an
  example, `None` against `0`, the memo, the cost, and F5's two notes plus
  chains.
- **`Uganda/_/CONTENTS.org`**: the F4 paragraph and the `None` sentence.
- **`tests/test_gh2182_income_derivation_pointer.py`**:
  - F1: keys listed unread; an unread entry gives way to a count; `None`
    through `merge_attrs`, the `Feature` carrier, JSON and parquet.
  - F2: remembered; five ways to try again; a success is not remembered.
  - F3: NaN `t`; the first dependency keeps a shared key; a `t` column, and
    no `t`.
  - F4 held: `partial-sum` reach is (48, 47).
  - The fingerprint test now covers the four new names.

## §5 Measurements

**F2, the two cost cases missing from the PR #2305 body** (the reviewer's
table, his node, head against base; the frame equals base in every row):

| state | base | head (#2305) |
|---|---|---|
| `LSMS_BUILD_BACKEND=make`, first call | 646 s | 1,066 s |
| `LSMS_BUILD_BACKEND=make`, next process | 41 s | 84 s |
| `income` warm, `earnings` absent, sources unreachable | 7 s | 76-79 s, then the warning; a repeat in the same process 71 s |

The memo does not help the make-backend rows: they are not failures. My
reading, not measured here: under that backend the pointer's read is an
ordinary make-backend build of `earnings`. That backend writes no
L2-country parquet (CLAUDE.md), which would explain why every process pays
it again. Not changed, and not in the five items; named here for the
coordinator.

**F2 with the memo** (step `agwu-ip4`, the follow-up patch, n0175).
- Setup: a warm private root, then `var/earnings.parquet`, every
  `{wave}/_/earnings.parquet` and the L1 `dvc-cache` removed. Credentials
  were hidden: `LSMS_SKIP_AUTH=1`, an empty `HOME` / `XDG_CONFIG_HOME` /
  `LSMS_CONFIG_DIR`, no `AWS_*`.

| call, one process | pointer off | pointer on |
|---|---|---|
| `income()` | 3.9 s | 70.2 s; warns `CalledProcessError` (the `make` of `../2005-06/_/earnings.parquet`); four keys at `rows: None` |
| `income()` again | 0.3 s | **0.5 s**; warns "remembered from an earlier call in this process and not retried"; four keys at `rows: None` |
| `income(waves=['2019-20'])` | not run | 66.8 s: a new request tries again and fails again (plus the existing `CacheRebuildWarning`) |
| the same again | not run | 0.5 s, remembered |

The frame is the same in every call: 15,375 rows, or 1,759 for 2019-20.

**F4** (`agwu-ip4`): 48 `partial-sum` rows. The only one without an `income`
row is in 2019-20 (Earnings 0.0, no `enterprise_income` row). Raw rows are
summarised in §3 (`agwu-ip5`).

**Hashes**, base `28032d0c7` against the follow-up patch (steps `agwu-pfhb`,
`agwu-pfht`):

| | probed | moved |
|---|---|---|
| `Country._table_cache_hash` | 572 | 0 |
| `Wave._input_hash` | 2,398 (30 `None` both sides) | 0 |
| `build_transforms_fingerprint` | 47 | 0 |
| `framework_imports_fingerprint` | 38 | 0 |

The positive control is the earlier `agwu-iphpc` probe: the same code as
`28032d0c7` plus a no-op in `df_data_grabber`. Against this base it moves
572, 2,368, 47 and 11, so the probe is sensitive. The patch probed lacked
only the docs and `CONTENTS.org` edits, which are not build inputs.

## §6 Tests and mutants

**Mutants, credential-free (`agwu-pfmut2`): 25 of 25 killed.** Unmutated
control: 25 passed, 6 skipped.
- The reviewer's three F3 survivors are killed: `pd.notna` dropped, the last
  dependency wins, a `t` column read for all waves.
- The nine earlier pointer mutants P1-P9 are still killed.
- New mutants, all killed:
  - U1 a failed read lists nothing; U2 unread written as 0; U3 an unread
    entry never gives way to a count.
  - M1 the memo is not consulted; M2 the memo is not recorded.
  - M3-M7 the key ignores waves, data root, config root,
    `assume_cache_fresh`, or `LSMS_*`.
  - M8 a remembered call is silent; M9 a plain `UserWarning`; M10 a
    success is remembered.

**Runs.**
- On the follow-up patch (code and tests as committed, before the docs and
  `CONTENTS.org` edits):
  - Credential-free, 15 files (`agwu-pfnc2`): 1,054 passed, 61 skipped.
    These are the three #2182 files, `test_derivations`,
    `test_country_cache_dependencies`, `test_purchase_gap_valuation`,
    `test_feature_attrs_carriers`, `test_gh1288_uganda_income_inputs`,
    `test_consumption`, `test_acquisition_source_validation`,
    `test_finalize_order_797`, `test_gh819_vjoin_order`,
    `test_1234_map_index_unit_sentinel`, `test_failure_is_not_absence` and
    `test_build_transform_hash`.
  - With credentials (`agwu-pfheld2`), the three #2182 files and
    `test_feature_attrs_carriers`: 183 passed.
- At the head `836f41e91`, with credentials, the same four files
  (`agwu-pfheldH`): 183 passed.
- At `483f767cc`, with credentials (`agwu-pfheldR`). The four files, plus the
  #2305 reviewer's list and the other files that read `income`:
  `test_country_cache_dependencies`, `test_gh1288_uganda_income_inputs`,
  `test_gh1062_uganda_sibling_writes`, `test_failure_is_not_absence`,
  `test_derivations`, `test_gh1069_failure_message_fingerprint`.
  - Run 840 passed, 0 failed, 0 skipped, under `-n 8 --dist=loadfile`.
  - Run again in one worker: 840 passed. This is the order in which a memo
    left by one file would reach the next, since `tests/conftest.py`
    resets no process memo.
- Merged with GitHub development `1ab8d3a92` in a throwaway clone
  (`agwu-pfdev`; merge clean, not published), credential-free: 945 passed,
  61 skipped. Files: the three #2182 files, `test_purchase_gap_valuation`,
  `test_build_transform_hash`, `test_failure_is_not_absence`,
  `test_country_cache_dependencies`, `test_derivations`,
  `test_feature_attrs_carriers`, `test_finalize_order_797`.
- merge-tree at `836f41e91` (`agwu-pfmt`): clean against development
  `1ab8d3a92` and 30 of the 40 most recent branches. The 10 that conflict
  all conflict with development itself.
- Unit tier, credentials hidden (`LSMS_SKIP_AUTH=1`, an empty config,
  `aws_creds_available False`, `-n 12 --dist=loadfile`), at the head
  `836f41e91` (`agwu-pfunit`): 21,799 passed, 6,898 skipped, 4 xfailed,
  0 failed.

## §7 Residual

1. The make backend pays the pointer's dependency build on every process
   (§5). Not changed.
2. `-W error::UserWarning` turns the pointer's warning into an exception, as
   with any warning. The docstring says so.
3. **The memo outlives the cause (design point).** After a failure, the
   pointer is not retried in that process even if the cause goes away. A
   transient failure stays remembered, and so does a failure followed by a
   successful direct `earnings()` call. Either way, `income()` keeps warning
   "could not read" and listing `rows: None`. A retry needs:
   - a different request;
   - a different `LSMS_*` setting, data root, config root or
     `assume_cache_fresh`;
   - or a new process.

   The memo has no public clear. A cheap refinement is to add the
   dependency's `var/<dep>.parquet` existence or mtime to the key, so a
   dependency that has since been built is read again. Not built; for the
   coordinator.
5. **"Still warns" has two limits.**
   - Under `-W error` the warning raises, as any warning does.
   - Under Python's default filter, an identical message from one location is
     shown once per process. So after the first remembered call, later
     remembered calls with the same text show nothing, while `attrs` still
     carries `rows: None`. The first failure and the first remembered call
     differ in text, so both show.
6. **Nothing prints or sums the summary.** The library has no printer or
   aggregator of `attrs['derivations']` (§2), so "summary printing" has no
   reader to check. The guide says code that sums `rows` must skip `None`.
4. Carried from the #2305 ledger §7: second jobs not valued (B7; this
   household is one), and `labor` does not serve Q77 or Q78/Q80. #2182 is
   still "Addresses".

## §8 Drafted for the maintainer: one sentence for `CLAUDE.md`

For "Derived Values", after the **Carriers** paragraph:

> **A table built from cached tables points at their derivations (GH #2182).**
> A table named under `Cache Dependencies` in a country's `data_scheme.yml`
> also lists, after its own summary and never over it, every key its
> dependencies' frames report for the waves served. Each entry has its count
> and `'in'` naming the dependency
> (`country._point_at_upstream_derivations`, in `_EXCLUDED_CALLABLES`, 0
> hashes). `rows: None` means the dependency could not be read
> (`DerivationPointerWarning`, remembered for the process) and `rows: 0`
> means read, and none (`docs/guide/derivations.md`).

## §9 PR body

````markdown
Addresses #2182. Follow-ups from the review of #2305; this PR opens after
#2305 merges. No served value changes, and no cache hash moves.

## F1: a failed dependency read is not "no derivations"

`income().attrs['derivations']` lists the keys of each table named under
`Cache Dependencies`. If reading a dependency failed, `attrs` used to look
the same as for a table with nothing derived.

Now the dependency's registered keys are still listed, each with
`rows: None` and `'in'` naming it. A `DerivationPointerWarning` (a
`UserWarning`, in `lsms_library.country`) names the exception.
- **`rows: None` means unread; `rows: 0` means read, and none.**
- Checked every reader of `rows` / `attrs['derivations']`:
  - `merge_attrs` (the `Feature` carrier), JSON and the `to_parquet`
    attrs round trip carry `None` unchanged. Tests pin each.
  - The consumption and food unlisting helpers read `rows` but run before
    the pointer, on the table's own summary.
  - `ll.derivations()` reads the registry, not `attrs`.

## F2: a failed read is remembered for the process

A repeat call does not pay for the failure again. It still warns, saying
the failure is remembered, and still lists the keys unread.

The memo is keyed by: the country, the dependency, the waves requested, the
data root, the config root, `assume_cache_fresh` and every `LSMS_*` setting.
Changing any of them tries again.

Measured with `income` warm, `earnings` absent and sources unreachable
(credentials hidden, L1 removed):

| call, one process | pointer off | pointer on |
|---|---|---|
| `income()` | 3.9 s | 70.2 s, warns, 4 keys at `rows: None` |
| `income()` again | 0.3 s | **0.5 s**, warns "remembered", 4 keys at `rows: None` |
| `income(waves=['2019-20'])` | not run | 66.8 s (a new request tries again) |

The review's two missing cost cases are recorded in the ledger. On the
review's node, `LSMS_BUILD_BACKEND=make` took 646 -> 1,066 s on the first
call and 41 -> 84 s in the next process. Those are not failures, so the
memo does not change them. A likely cause, not measured here: the make
backend writes no country parquet, so each process builds the dependency
again. Unchanged, and named in the ledger.

## F3: the three surviving mutants

New tests:
- a NaN `t` is not requested as a wave;
- when two dependencies list one key, the first one's entry is kept (an
  unread entry gives way to a later count);
- a `t` column scopes the read as a `t` index level does.

25 of 25 mutants are killed without credentials, including the review's
three.

## F4: `partial-sum` reaches 47 of its 48 `income` rows

`CONTENTS.org` now says why the 48th, a 2019-20 household, has no `income`
row:
- its only reported amount is a Q78 of 0 (a main job paid in kind);
- its set-rate second-job pay (Q79 = 1) is not valued (B7);
- it has no enterprise income, so `income.py` drops its zero total.

A held test pins (48, 47).

## Documentation

`docs/guide/derivations.md`, under "What is NOT labelled", now describes the
pointer:
- an example;
- `None` against `0`;
- the memo and the cost;
- the review's two notes for the next country that declares
  `Cache Dependencies`: `t` values are passed as `waves=`, and the first
  dependency keeps a shared key.

`CLAUDE.md` is not edited. A sentence for the maintainer is drafted in the
ledger, §8.

## Verification

- **Hashes**, base `28032d0c7`: 0 of 572 tables, 0 of 2,398 waves, 0 of 47
  `build_transforms_fingerprint`, 0 of 38 `framework_imports_fingerprint`.
  The positive control on the same code moves 572, 2,368, 47 and 11.
- **Mutants:** 25 of 25 killed.
- **Tests:**
  - Credential-free, 15 related files: 1,054 passed.
  - Merged with development `1ab8d3a92`: 945 passed.
  - Unit tier with credentials hidden, at `836f41e91`: 21,799 passed, 0
    failed. The later commits change only prose, docs and the ledger.
  - At the head, with credentials, the four files plus every other file
    that reads `income`: 840 passed, both in parallel and in one worker.
- **merge-tree:** clean against development `1ab8d3a92`. The 10 branches it
  conflicts with all conflict with development itself.

## Residual

Ledger `sweep-agw-uganda-pointer-followup-20261222.md` §7:
- the make backend's per-process cost;
- the memo has no public clear;
- what #2305 left.

Search tier: `rg` and `git` (GitNexus MCP unavailable).

🤖 Generated with [Claude Code](https://claude.com/claude-code)
````

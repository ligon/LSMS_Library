# Prior-art ledger: split `pr-data-validation` into four shards

**Search tier used:** ripgrep + git. GitNexus not used (optional; see CLAUDE.md).

## §1 Task, restated
The required check `pr-data-validation` ran the whole suite in one
`pytest -n 2 --dist=loadfile` on one runner: 112 to 200 minutes of tests in 22
runs of 2026-12-22/23. Run the same suite as four parallel jobs with nothing
dropped or weakened. Approved by the maintainer on 2026-12-23.

## §2 Existing machinery
| symbol | what it does | decision |
|---|---|---|
| `.github/workflows/pr-data-validation.yml` | classify, guard, exact merge, docs/full route, credentials, prebuild, tests, verdict | same steps, moved unchanged into a four-leg matrix job; new gate job |
| `scripts/private_ci_check.py` (ledger 1294) | keeps child output private | extend: a validated shard receipt |
| `ci.yml` `data-tests` | the serial advisory run of the same recipe | unchanged; parity test kept |
| xdist `LoadFileScheduling` | one file, one worker | reuse; one subclass for a stall (§4) |

## §3 The security design, and what the split does to it
- **What classifies an event.** `classify` reads only the event JSON with inline
  isolated Python: no checkout, no permission, no secret. It accepts a ready,
  same-repository PR to `development` and refuses everything else (draft, fork,
  other base, `edited`). Unchanged.
- **Which checkout gets credentials.** Only one that passed, on that runner:
  the guard (classification succeeded), a depth-2 checkout of `github.sha`
  without persisted credentials, and the proof that it is GitHub's merge of
  the event's head onto a `development` commit, using policy scripts read from
  that commit. The two reader secrets appear in one step, only on the full
  route. Each leg repeats all of this; no leg trusts another's result. So the
  same reader credentials are now written on four runners instead of one, for
  the same events, the same commit and the same code.
- **Why output is private.** The repository is public, and assertion text,
  warnings, parameter ids and plugin output can hold survey rows. The wrapper
  captures both streams and the JUnit file, publishes counts and checked-in
  locators, and deletes the rest. No artifacts, no cache.
- **What is new in public.** Each leg publishes the names of the committed test
  files it ran, how many tests that was, and the size and SHA-256 of the full
  file list. Names must exist in the tested commit; the rest must be bounded
  integers or a SHA. The test process no longer sees `GITHUB_OUTPUT` and the
  other runner files, because job outputs are now read by another job.
- **How the gate decides.** `validation` (check name `pr-data-validation`) has
  `always()`, no checkout, no permission, no secret. It passes only if the
  classifier succeeded with `validate`, the matrix result is exactly
  `success`, and four receipts for this merge commit are disjoint and add up
  to pytest's own full collection in files, in file names and in tests. On the
  docs route it needs four `docs` votes; leg 1 runs the docs recipe.

## §4 Invariants & assumptions
- Sharding is by whole file. Each leg collects the whole suite, as before, and
  deselects the files it does not own, so a new file cannot be missed.
- Weights only balance. Refresh: `python scripts/pr_data_shards.py --weights
  results.xml` with JUnit files from a full run.
- `test_table_structure.py` has one case per DECLARED table (GH #703) and skips
  those whose parquet is absent when the case runs. The Uganda prebuild supplies
  the tables it checks, so every leg prebuilds.
- **A receipt is refused unless it matches JUnit exactly.** JUnit also has one
  case for a file that skips itself at collection (`tests/test_visualizations.py`
  where matplotlib is missing; the runner has it). That is not a test: the plugin
  names such files, the wrapper counts JUnit's cases for them apart, the two
  must agree, and the gate requires all four legs to name the same ones and
  prints them. The first run of PR #2317 failed for another reason: four
  committed test files have a hyphen in their names, one in each shard, and the
  wrapper's name check refused it. A test now checks every committed name.
- **The 99% stall is an xdist 3.8.0 defect.** pytest-timeout's `thread` method
  ends the worker with `os._exit`. `LoadScopeScheduling.remove_node` then
  queues again every file that worker ever held, finished ones too. Handing out
  a finished file sends nothing, so nothing comes back and nothing asks for
  the next one; a worker keeps its last test until more work arrives; the
  session waits for ever. Simulated with fake workers: 368 of 500 sessions with
  one dead worker stall. The replacement scheduler: 0 of 1,500.
- **A skip can hide a lost test, and the unsplit run hid that too.** Some files
  check a table only if another file has built it. On the first split run 3,001
  tests skipped against 2,980 and 2,982 in unsplit runs. `builds` names what
  such a file reads; it is built through the ordinary API just before the file
  runs, once per data root. `skips` declares every other skip decided while a
  test runs, and an undeclared one fails the shard. The check counts; it never
  reads the message. Skips by a mark are only counted: a mark is settled at
  collection, before a test can build anything, so it is the same in every
  shard. Entries whose reason starts "not run before the split either" are tests
  that no run has executed; they are a follow-up.
- `test_feature_canonical_index.py` compares every WARM `crop_production`
  country and needs three. It now always has three; how many more it covers
  still depends on what ran before it, as it always did.
- `build_seconds` are planning weights, not limits: a fifth of the cold build time
  on a busy savio3 node (nine times slower than a GitHub runner at the prebuild),
  and 60 s for a table that was not timed. Correct them from the first GitHub run.
- xdist also gives work to a replacement worker that is still collecting. When two
  workers died close together this ended a local shard with a `KeyError` after 182
  of 2,931 tests. The replacement scheduler now waits for the collection.
- How the lists were found: every file that skipped in an unsplit run, or that can
  skip during a run because a table is not there, was run alone in an empty data
  root and compared test by test with the unsplit run.
  Fifty tests in 23 files needed another file's table. Four more files came from
  a shard the new check failed and from reading every remaining run-time skip.
- GitHub run 51381336192 on fae18bda5: legs 46.6, 69.6, 45.8 and 74.0 minutes;
  29,315 tests, 2,941 skipped, 0 failed. Set against each runner's own prebuild
  time, the legs with the most builds were the slowest, so `build_seconds` is now
  three times the first estimate.
- **A failed build fails the shard by itself** (review round 2, R2-1). The skip it
  causes can fit in the file's allowance when another allowed skip did not happen.
  The build must exit cleanly within 30 minutes and leave rows (a table) or the
  blob (a source file); otherwise the receipt is refused: "build failed: X".
- **Slowest tests, 2026-12-24** (branch `sweep/ci-slowest-tests-20261224`). `seconds` hides a
  test that builds a slow table itself: in the run they came from another file had often built
  it. `private_ci_check.py --public-test-failures` now prints the ten slowest tests. The name
  passes the check a failure's name passes; the time is that of the slowest case, set-up
  included, which is what `--timeout` limits. `(unnamed)` stands for tests that do not pass it.
  A test killed by the timeout has no time in the results file: look for it under the failures.
- `builds` gained six files whose slowest test built a table itself. Each ran alone and cold on
  a busy savio3 node, against the 600 s limit: Malawi cowpea 1,012 s; Burkina Faso older rows
  531; Malawi 2019-20 ids 528; Malawi sale basis 518; the GhanaLSS case of the coverage matrix
  498; currency-denominated units 414. Where another file needs the same table they share a
  group, so it is built once. The purchase-gap file joined the Malawi group for that reason only.
- The other files recorded above 400 s were left alone: they build in a private data root, or
  spread many smaller builds over their cases.

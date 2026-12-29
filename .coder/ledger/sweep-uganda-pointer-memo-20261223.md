# Prior-Art Ledger -- sweep/uganda-pointer-memo-20261223 (#2182: the review of PR #2318)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `sweep-agw-uganda-income-pointer-20261222.md`
> (PR #2305) and `sweep-agw-uganda-pointer-followup-20261222.md` (PR #2318,
> approved at `38130c807`, merged as `c86fcb5f1`). Branched from
> `38130c807`. PR #2318's branch is not touched. GitHub `development`
> `48f00fa28` merged in at `8f4472e18`; the `AGENTS.md` paragraph is
> `6bd48275c`. Review e0bf26cc approved `f639e989c`; its R-1 to R-5 follow,
> on GitHub `development` `76b3596aa` merged in at `a767056dd`.
> Owner: Sue (AgW Uganda owner).

**Search tier used:** ripgrep+git floor (GitNexus MCP unavailable). The
blast radius in §3 is from `rg`.

## §1 Task, restated

The review of PR #2318 (`sucoder-dispatch/18543361*/evidence/review.md`)
approved it. It recommended one follow-up (F-A) and listed three nits
(F-B, F-C, F-D). The coordinator asked for these on 2026-12-23:

1. **F-A.** Add the `mtime_ns` of `data_root()/<country>/var/<dep>.parquet`
   (`None` if absent) to `_dependency_read_key`.
   - Test both of the reviewer's runs: `earnings()` succeeding after a
     failure, and `cache clear` followed by a rebuild.
   - A repeat during the outage must still be remembered.
   - State the two remaining limits: an outage that ends with no build, and
     the make backend.
   - Correct the guide's "Nothing else does, not even a later successful
     read" and the warning's retry advice.
2. **F-C.** Kill the three surviving mutants: `rows: 0` not replacing an
   unread entry, `country.name` dropped from the memo key, and the inner
   `except` around the registry lookup narrowed.
3. **F-B and F-D.** Correct the guide sentences the review lists.
4. **`AGENTS.md`.** Leave it alone. If F-A makes "remembered for the
   process" untrue, draft the smallest change for the coordinator (§7).

Checks: 0 hashes, frames equal, the #2182 tests with data, mutants, and the
unit tier with credentials hidden.

**Second request, 2026-12-23, after #2318 merged.** The maintainer
approved the wording in §7.

5. **`AGENTS.md`.** Add the approved paragraph
   (`tasks/agents-md-2182-paragraph.md`) in "Derived Values", directly after
   the "**Carriers.**" paragraph. Copy it exactly, with one change:
   "remembered for the process" becomes "remembered for the process until
   that dependency's `var/` parquet is written or removed". `CLAUDE.md` is a
   link to `AGENTS.md`. The framework lane will not add it.
6. **Merge GitHub `development` `48f00fa28` or later.** On the merge, run
   the #2182 files and the `income` readers with data, the hash probe, the
   docs checks, and the unit tier with credentials hidden.

**Third request, 2026-12-23: review e0bf26cc of `f639e989c`**
(`sucoder-dispatch/e0bf26cc*/evidence/review.md`, its patch
`scripts/fix.diff`). It approved with no blocking finding; the coordinator
asked for R-1 to R-5 before the PR opens.

7. **R-1.** A failure remembered while the parquet was absent came back when
   it was absent again (outage, build, `cache clear --method earnings`). Key
   the memo on the request and store the parquet's state beside the failure;
   a different state drops the entry and reads. Check the reviewer's patch.
   Keep: a read that evicts or writes the parquet and then fails is still
   remembered. Test the full sequence.
8. **R-2.** Size and inode in the state if simple and safe, otherwise state
   the limit. Correct the ledger: `/local` steps about 1 ms, Lustre a whole
   second.
9. **R-3.** One line in the guide's limits (a good parquet written by
   another process during the failing read).
10. **R-4.** Kill the three surviving mutants.
11. **R-5.** The warning's list matches the guide's.
12. Do not change the `AGENTS.md` paragraph; say if the fix makes any of it
    untrue (§7). Merge GitHub `development` `76b3596aa` or later and rerun
    the checks.

## §2 Idiosyncrasy relied on

From `Uganda/_/CONTENTS.org`, "Requested-output builds preserve sibling
caches (GH #1062)": *"The Make targets for those two inputs are thin API
calls with `LSMS_BUILD_BACKEND=dvc` pinned in the subprocess."* The two
inputs are `earnings` and `enterprise_income`, which are exactly `income`'s
`Cache Dependencies`.

So under `LSMS_BUILD_BACKEND=make`, a build of either one still writes its
country parquet under the data root, and the new key element sees that
build. The review expected the make backend to write no country parquet,
which would make it a limit of F-A. For Uganda that does not hold. Two
runs under the make backend (§4, M and MB) measured `var/earnings.parquet`
being written, and in MB the remembered failure was retried once it had
changed.

Unchanged from #2305: `income.py` drops an all-zero total, so the pointer's
counts are rows of `earnings`, not of `income`.

## §3 What changed, and the blast radius

`lsms_library/country.py`:
- **`_dependency_read_key`** ends with `built`, the `st_mtime_ns` of
  `data_root() / country.name / 'var' / f'{dep}.parquet'`. Any `OSError`
  gives `None`. This is the same path the L2-country cache uses
  (`data_root(self.name) / 'var' / f'{method_name}.parquet'`).
- **The failure is stored under the key recomputed after the read** (a
  deliberate choice). A failing read can change that parquet itself:
  - a failed rebuild can evict a stale parquet;
  - a build can write the parquet and then fail in finalize.

  With the key from before the read, the first repeat would miss the memo
  and pay the 70-100 s again. Recomputing the key is itself guarded, so a
  failure there keeps the key from before the read.
- **Warning text.** A remembered failure now says it is "not retried until
  the country parquet of 'earnings' is written or removed, or the wave
  request, data root or an LSMS_* setting changes".
- **Docstrings.** The `DerivationPointerWarning` docstring no longer claims
  the failure "cannot read as 'nothing here is derived'" (F-B). The memo
  comment and the pointer docstring say what retries, and that a warm
  successful read does not.

`docs/guide/derivations.md`:
- **F-A.** What retries, what stays remembered and the make backend.
- **F-B.** The two cases with nothing to list.
- **F-D, all five:**
  - "one read of each dependency per call (two for Uganda `income`)";
  - a frame that serves no wave lists `rows: 0` without a read;
  - a forked child inherits the memo;
  - the make-backend cost from the review of PR #2305;
  - the F-B sentence.

`tests/test_gh2182_income_derivation_pointer.py`: §5.

`AGENTS.md` (`6bd48275c`): the approved paragraph, as its own paragraph
after "**Carriers.**", with its line breaks kept. The only change from
`tasks/agents-md-2182-paragraph.md` is the §7 wording. `CLAUDE.md` is a
symlink to it, so it changes too. No test reads that section;
`api_surface_audit.py` reads the skill list, and it passes (§5).

**R-1 to R-5** (review e0bf26cc), in `lsms_library/country.py`:
- **The memo is keyed on the request** (`key[:-1]`: country, dependency,
  waves, data root, config root, `assume_cache_fresh`, `LSMS_*`). Its value
  is `(state, failure)`.
  - On a lookup, the same state is remembered.
  - A different state pops the entry and reads (R-1).
  - A failure is stored with the state recomputed after the read, as before
    (still guarded), so a read that evicts or writes the parquet and then
    fails stays remembered.
  - This is the logic of the reviewer's `fix.diff`, checked line by line.
    As there, a changed entry is dropped with `pop(..., None)`, so a
    concurrent removal cannot raise inside the `try` and be recorded as a
    failed read.
- **The state is `(st_mtime_ns, st_size, st_ino)`**, or `None` when the stat
  raises any `OSError` (R-2). Simple, because the one `stat()` already
  returns all three. Safe, because a difference only ever retries a read,
  which is #2305's behaviour without a memo. A filesystem that reported a
  different inode for an unchanged file would turn the memo off (every call
  reads); `/local` (ext4) and `/global/scratch` (Lustre) keep it stable
  (measured, five stats each).
- **The remembered warning** now names the config root and
  `assume_cache_fresh` too, as the guide does (R-5).
- Docstrings of `_FAILED_DEPENDENCY_READS`, `_dependency_read_key` and the
  pointer say what retries and what does not.

`docs/guide/derivations.md`: the retry rule in terms of the state, the
R-1 sequence, and the limits as a list: an outage with no build, a warm
read, a write and a removal between two calls, a rewrite in place that keeps
all three (with the clock steps), and the R-3 price.

**The merge** (`8f4472e18`, GitHub `development` `48f00fa28`) had no
conflicts. `development` touched `lsms_library/country.py` and `AGENTS.md`,
in other hunks.

**Blast radius.** `rg -n "_dependency_read_key|_FAILED_DEPENDENCY_READS|DerivationPointerWarning"`
over `lsms_library tests docs bench scripts`. `_dependency_read_key` has two
call sites, both inside `_point_at_upstream_derivations`, which is reached
only from `_finalize_result` and is in `_EXCLUDED_CALLABLES`. Nothing else
names these symbols. Served values cannot move, since only `attrs` after a
failure changes. The hashes are in §4.

## §4 Measurements

**Hashes** (base `38130c807` against the tip patch; control = the tip plus a
no-op in `df_data_grabber`; steps `agwu-pmhb`, `agwu-pmht`, `agwu-pmhc`,
n0092):

| | probed | moved | control |
|---|---|---|---|
| `Country._table_cache_hash` | 572 | 0 | 572 |
| `Wave._input_hash` | 2,398 (30 `None`) | 0 | 2,368 |
| `build_transforms_fingerprint` | 47 | 0 | 47 |
| `framework_imports_fingerprint` | 38 | 0 | 11 |

**Hashes on the merge** (base GitHub `development` `48f00fa28` against
`6bd48275c`; control = `6bd48275c` plus the same no-op; steps `agwu-mghb`,
`agwu-mght`, `agwu-mghc`, n0175):

| | probed | moved | control |
|---|---|---|---|
| `Country._table_cache_hash` | 575 | 0 | 575 |
| `Wave._input_hash` | 2,411 (30 `None`) | 0 | 2,381 |
| `build_transforms_fingerprint` | 48 | 0 | 48 |
| `framework_imports_fingerprint` | 38 | 0 | 11 |

**Frames equal.** `income`, `earnings`, `enterprise_income` and `labor`,
built cold in private roots, then read warm in a fresh process (steps
`agwu-pmeqb`, `agwu-pmeqt`, n0175). Base against tip, cold and warm, are all
`assert_frame_equal(check_exact=True)`, and every `attrs` record is equal.
Rows: 15,375 / 21,719 / 13,935 / 14,561. Cold against warm within each side
is equal as well.

**The reviewer's two runs on real data, branch code, no run-time patch.**
Step `agwu-pmreal`, n0175. Each scenario ran in a fresh process from a warm
private root, with credentials available.

*A: an outage that ends.* `var/earnings.parquet`, every
`{wave}/_/earnings.parquet` and the L1 `dvc-cache` were removed, and
`HTTPS_PROXY` was set to a dead port.

| step | time | the four `earnings` counts | `var/earnings.parquet` |
|---|---|---|---|
| outage: `income()` | 95.8 s | `None`, warns | absent |
| `income()` again | 0.5 s | `None`, warns "remembered ... until the country parquet of 'earnings' is written or removed" | absent |
| proxy cleared, nothing built: `income()` | 0.5 s | `None`, remembered (limit 1) | absent |
| `earnings()` succeeds | 41.5 s | 11,741 / 0 / 862 / 48 | written |
| `income()` | 0.9 s | **11,741 / 0 / 862 / 48**, no warning | unchanged |
| new `Country`: `income()` | 0.9 s | the same | unchanged |

*B: an injected failure, then cache clear.* `OSError` was injected in the
`earnings` finalize.

| step | time | counts | `var/earnings.parquet` |
|---|---|---|---|
| `income()` | 4.6 s | `None`, warns | present, mtime m0 |
| `income()` again | 0.6 s | `None`, "remembered" | m0 |
| injection removed: `earnings()` succeeds, warm | 0.3 s | its own counts | m0 (a warm read writes nothing) |
| `income()` | 0.5 s | **still `None`**, "remembered" (limit 1) | m0 |
| `lsms-library cache clear --country Uganda` | | | absent |
| same `Country`: `income()` rebuilds | 84.4 s | **11,741 / 0 / 862 / 48**, no warning | m1 |
| new `Country`: `income()` | 0.9 s | the same | m1 |

*M: A under `LSMS_BUILD_BACKEND=make`* (set before the import, so the key's
`LSMS_*` part is constant).

| step | time | result | `var/earnings.parquet` |
|---|---|---|---|
| outage: `income()` | 230 s | **raises** `CalledProcessError` | absent |
| `income()` again | 237 s | raises again | absent |
| proxy cleared: `income()` | 825 s | **11,741 / 0 / 862 / 48**, no warning | **written** |
| `earnings()` | 14.8 s | its counts | unchanged |
| `income()` | 58 s | counts | unchanged |
| new `Country`: `income()` | 57 s | counts | unchanged |

Under the make backend, Uganda `income()` is rebuilt through its own Make
target, and that build needs `earnings`. In the outage, the build fails and
`income()` raises before `_finalize_result`, so the pointer is never
reached. I expect base to behave the same, because the pointer catches
every exception, so the raise comes from the build; base was not run. Once the network was back, the rebuild
wrote `var/earnings.parquet` (and `var/enterprise_income.parquet`) under the
data root (§2).

M never reached the memo. *MB* exercises it: the reviewer's run B with
`LSMS_BUILD_BACKEND=make` set before the import (step `agwu-pmmake`, at
`5ea76523b`, n0175, a warm private root built by the default backend):

| step | time | `earnings` counts on `income()` | `var/earnings.parquet` |
|---|---|---|---|
| first `income()` under make | 1,044 s | 11,741 / 0 / 862 / 48 | rewritten, m0 |
| `OSError` injected in the `earnings` finalize: `income()` | 53 s | `None`, warns | m0 |
| `income()` again | 40 s | `None`, "remembered" | m0 |
| injection removed: `earnings()` | 13.8 s | its own counts | m0 (not rewritten) |
| `income()` | 41 s | **still `None`**, "remembered" (limit 1) | m0 |
| `var/earnings.parquet` removed | | | absent |
| `income()` | 204 s | **11,741 / 0 / 862 / 48**, no warning | written, m1 |
| new `Country`: `income()` | 54 s | the same | m1 |

**So the make backend is not a limit for Uganda.** A remembered failure is
retried once the parquet is removed or written, as on the default backend,
and limit 1 applies there too. It would be a limit only for a dependency
that the make backend builds from its waves, with no country parquet. No
country declares one, and the guide says exactly this. Each `income()` under
the make backend costs about 40-55 s warm whether or not the failure is
remembered, because the make build of `income` itself runs every call.

### After review e0bf26cc (R-1 to R-5), at `6bdf9df35`

**Hashes** (base GitHub `development` `76b3596aa` against `6bdf9df35`;
control = `6bdf9df35` plus the same no-op; steps `agwu-r1hb`, `agwu-r1ht`,
`agwu-r1hc`, n0092):

| | probed | moved | control |
|---|---|---|---|
| `Country._table_cache_hash` | 576 | 0 | 576 |
| `Wave._input_hash` | 2,415 (30 `None`) | 0 | 2,385 |
| `build_transforms_fingerprint` | 49 | 0 | 49 |
| `framework_imports_fingerprint` | 38 | 0 | 11 |

**ABA, the reviewer's R-1 sequence on real data** (step `agwu-r1real`,
n0175, a private root warmed by the default backend; the outage is a dead
proxy with `earnings`' country and wave parquets and the L1 blobs removed;
one process). Counts are gate-zero / unrecorded-dropped / set-rate-estimate /
partial-sum:

| step | time | `earnings` counts on `income()` | memo entries | `var/earnings.parquet` |
|---|---|---|---|---|
| outage: `income()` | 84.2 s | `None`, warns | 1 | absent |
| `income()` again | 0.6 s | `None`, "remembered" | 1 | absent |
| network back, nothing built: `income()` | 0.5 s | `None`, "remembered" (limit 1) | 1 | absent |
| `earnings()` builds | 45.2 s | its own counts | 1 | written |
| `income()` | 1.0 s | **11,741 / 0 / 862 / 48**, no warning | **0** | present |
| `cache clear --country Uganda --method earnings` (rc 0) | | | | absent |
| `income()` | 38.8 s | **11,741 / 0 / 862 / 48**, no warning (was "remembered" in the review) | 0 | rebuilt |
| new `Country`: `income()` | 0.9 s | the same | 0 | present |

**W, a read that writes the parquet and then fails** (an `OSError` injected
in the `earnings` finalize, the parquet removed first; same step, a fresh
process):

| step | time | counts | memo | parquet |
|---|---|---|---|---|
| `income()`: the read builds the parquet, then fails | 41.6 s | `None`, warns | 1 | written |
| `income()` again | 0.6 s | `None`, "remembered" | 1 | unchanged |
| cause gone, nothing written: `income()` | 0.5 s | `None`, "remembered" (limit 1) | 1 | unchanged |
| parquet removed: `income()` | 38.1 s | **11,741 / 0 / 862 / 48** | 0 | rebuilt |
| new `Country`: `income()` | 0.9 s | the same | 0 | unchanged |

So the behaviour #2318's review asked to keep holds: the repeat after a
read that wrote and then failed is remembered (0.6 s against 41.6 s).

## §5 Tests and mutants

New and changed tests in `tests/test_gh2182_income_derivation_pointer.py`.
Every memo test pins `C.data_root` to `tmp_path` (fixture `root`). The key
stats `<root>/Uganda/var/earnings.parquet`, and in a credentialed xdist run
another worker can be building Uganda `earnings` in the session root. The
fixture is not autouse, because the held tests need the real root.
Parquets are written with `os.utime(ns=...)`, so two writes share an mtime
only where a test means them to (the R-2 tests rewrite with the mtime kept).
Two test docstrings still use the pre-R-1 wording ("in the key", "stored
under the key as the read left it"); they were left as tested at
`6bdf9df35`.

- **`test_a_build_after_the_outage_retries`** (the reviewer's run 1):
  - fail, then the repeat is remembered;
  - the outage ends with no build, and the next call is still remembered;
  - the parquet is written, and the next call reads and counts.
- **`test_a_rebuild_or_a_cache_clear_retries`** (run 2):
  - a rewrite (mtime X to Y) retries;
  - each new failure is remembered;
  - removing the parquet retries;
  - the rebuild after the clear counts.
- **`test_another_parquet_changing_does_not_retry`.** These change and the
  memo still holds: `income`'s own parquet, `enterprise_income`'s, and
  another country's `earnings`.
- **`test_a_read_that_changes_the_parquet_and_fails_is_remembered`**
  (`evicts`, `writes`). This pins the key recomputed after the read.
- **`test_a_failure_is_remembered_per_country`** (F-C). It must be a real
  kill with both mtimes `None`: a second country with a same-named
  dependency reads and counts.
- **`test_a_registry_that_cannot_be_read_never_raises`** (F-C). A
  `ValueError` (what the loader raises on a malformed `derivations.yml`)
  from the registry lookup after a failed read gives:
  - "0 registered key(s)";
  - a later dependency's keys, still listed.
- **`test_an_unread_entry_gives_way_to_a_count_from_a_later_dependency`**
  is parametrized over counts 0 and 5 (F-C).
- **`test_a_failed_read_is_remembered_for_the_process`** and
  **`test_a_different_request_root_or_lever_tries_again`** now use `root`.

Added for review e0bf26cc:
- **`test_a_failure_remembered_while_absent_does_not_return_when_absent_again`**
  (R-1, the reviewer's full sequence): fail with the parquet absent;
  remembered in the outage and after it with no build; built, then counts
  and an empty memo; removed, then counts again.
- **`test_a_rewrite_one_millisecond_later_retries`** (R-4): the same bytes
  rewritten in place 1 ms later, same size and inode.
- **`test_a_rewrite_that_keeps_the_mtime_retries`** (`size`, `inode`; R-2).
- **`test_a_parquet_that_cannot_be_stated_for_another_reason_still_reads`**
  (R-4): `var` is a file, so the stat raises `NotADirectoryError`.
- **`test_a_key_that_raises_after_the_failed_read_keeps_the_first`** (R-4):
  the key raises on its second computation; no exception, and the repeat is
  remembered.
- **`test_the_remembered_warning_names_every_setting_that_retries`** (R-5).

**Mutants** (step `agwu-pmmut`, credentials hidden). Unmutated: 33 passed,
6 skipped. **37 of 37 killed**:
- the 25 from PR #2318 (P1-P9, F3a/b/c, U1-U3, M1-M10), re-pinned to the
  new code;
- the review's R1-R5, including its three survivors, R1, R2 and R4;
- seven new ones for F-A (A1-A7):
  - A1: the mtime dropped;
  - A2: exists-only instead of the mtime;
  - A3: the path without the country;
  - A4: the path without `var`;
  - A5: the failure stored under the key from before the read;
  - A6: the size instead of the mtime;
  - A7: the old retry advice.

Spec: `scripts-agwu/wip/mut_pm.json`.

**Mutants after review e0bf26cc** (step `agwu-r1mut`, credentials hidden;
`a767056dd` plus `wip/r1.patch`, which is byte-identical to `6bdf9df35`'s
diff for the three files). Unmutated: 40 passed, 6 skipped. **47 of 47
killed**:
- 36 of the 37 above, re-pinned where the code moved (M1, M2, M10,
  A1-A4); A6 (the size instead of the mtime) is retired, since the state
  now holds both;
- the review's three survivors (R-4): N1 the mtime cut to whole seconds,
  A9 `except OSError` narrowed to `FileNotFoundError`, A8 the guard around
  the second key removed;
- N2 size dropped, N3 inode dropped, N4 mtime dropped from the state;
- R-1: B1 a changed state's entry kept (the reviewed bug; killed by the
  full-sequence test alone), B2 the state ignored on lookup, B3 the failure
  stored under the whole key, B4 looked up by the whole key;
- R-5: W1 the warning's list shortened.

Spec: `scripts-agwu/wip/mut_r1.json`.

**Runs.**

| run | ref | result |
|---|---|---|
| credential-free, 15 files (`agwu-pmnc`) | patch | 1,061 passed, 61 skipped, **1 failed**: `test_gh1288_uganda_income_inputs.py::...sibling_drift[partial]` |
| that gh1288 file 3x, base and tip (`agwu-pm1288base/tip`) | patch | 3 passed in each of 3 runs, on base and on the tip |
| unit tier, credentials hidden, 2 parts (`agwu-pmu0`, `agwu-pmu1`) | `d0a94d702` | **21,807 passed**, 6,898 skipped, 4 xfailed, 0 failed (10,817 + 10,990; 21,799 at `836f41e91` plus the 8 new tests) |
| with credentials: the #2182 files and every `income` reader (`agwu-pmheld`) | `d0a94d702` | 910 passed, 0 failed, 0 skipped; the three #2182 files in one process, 152 passed |
| the make-backend memo run, MB in §4 (`agwu-pmmake`) | `5ea76523b` | the counts come back after the parquet changes |
| on the merge: unit tier, credentials hidden, 2 parts (`agwu-mgu0`, `agwu-mgu1`) | `6bd48275c` | **22,145 passed**, 7,070 skipped, 4 xfailed, 0 failed (11,255 + 10,890) |
| on the merge, with credentials: the #2182 files and every `income` reader (`agwu-mgheld`) | `6bd48275c` | 910 passed, 0 failed, 0 skipped; the three #2182 files in one process, 152 passed |
| on the merge: the two commands of `make docs-check`, run directly, and `api_surface_audit.py --strict` (`agwu-mgdocs`) | `6bd48275c` | docs pytest 7 passed; `mkdocs build --strict` rc 0, no warnings; the audit rc 0 (its 5 uncalled functions are not this branch's) |
| merge-tree of the head against GitHub `development` and the newest branches, 40 refs in all (`agwu-mgmt`) | `30a03325d` | clean against `development` `48f00fa28`; 35 clean, 5 conflict, and all 5 also conflict with `development` itself (the same 5 as before) |
| after review e0bf26cc, on the merge with `76b3596aa`: mutants (`agwu-r1mut`) | `a767056dd` + `wip/r1.patch` (= `6bdf9df35`) | 47 of 47 killed; unmutated 40 passed, 6 skipped |
| the same merge: unit tier, credentials hidden, 2 parts (`agwu-r1u0`, `agwu-r1u1`) | `6bdf9df35` | **22,192 passed**, 7,091 skipped, 4 xfailed, 0 failed (11,613 + 10,579; the review's 22,185 on the same merge, plus the 7 new tests) |
| with credentials: the #2182 files and every `income` reader (`agwu-r1held`) | `6bdf9df35` | 917 passed, 0 failed, 0 skipped; the three #2182 files in one process, 159 passed |
| real data: ABA and W (`agwu-r1real`) | `6bdf9df35` | §4, "After review e0bf26cc" |
| docs: the two commands of `make docs-check`, and `api_surface_audit.py --strict` (`agwu-r1docs`) | `6bdf9df35` | 7 passed; `mkdocs build --strict` rc 0, no warnings; audit rc 0 |
| merge-tree (`agwu-r1mt`) | `6bdf9df35` | clean against `development` `76b3596aa`; 35 clean, 5 conflict, all 5 also against `development` |
| merge-tree against GitHub `development` and the 40 newest branches (`agwu-pmmt`) | `d0a94d702` | clean against `development` `29b828c5a`; 35 clean, 5 conflict, and all 5 also conflict with `development` itself |

The gh1288 failure is in a `python income.py` subprocess under a private
Make root. It died with `terminate called without an active exception`
(SIGABRT) at exit. The pointer does nothing there: that subprocess calls
`earnings()` and `enterprise_income()`, whose `graph.get(...)` is empty. The
same abort appears in earlier unrelated runs (`out/agwu-m35/unit.log`,
`out/cdb-s7-mu/cfg.log`, `out/sue1983-suite-c7ea2da/pytest.log`).

## §6 Limits, stated

1. **A failure that ends without the dependency's country parquet changing
   stays remembered** for that request, until the process ends.
   Measured (§4 A and B):
   - an outage that ends with no build;
   - a warm `earnings()` that succeeds and writes nothing.

   Two more, from the state being compared only when the pointer runs:
   - a write and a removal that both fall between two calls leave the state
     the one stored (no stat can see it);
   - R-3: if another process finishes a good build while this read is
     failing, the failure is stored against the good parquet, until it next
     changes. That is the price of remembering a read that writes and then
     fails.

   The same holds for a failure caused by something other than the
   dependency's own build (a `sample()` the v-join needs, credentials, a
   warnings filter), as long as nothing rebuilds the parquet. A different
   request, lever or root, or a new process, retries.
2. **The make backend.** For Uganda this is not a limit: measured in §4
   MB, where a remembered failure was retried after the parquet changed. It
   would be one for a dependency that the make backend builds from waves
   with no country parquet; no country declares one.
3. **Coarse timestamps** (corrected after review e0bf26cc, R-2). The field
   is in nanoseconds, but the clock is not. Measured on 2,000 rapid rewrites
   of one file (2026-12-23): `/local` (ext4) steps 999,921 ns, about 1 ms;
   `/global/scratch` (Lustre, where the shared cache lives) steps a whole
   second. The earlier "`/local` records nanoseconds" was wrong. A rewrite
   within one step keeps the mtime, and so does an `os.replace` of a file
   whose mtime was preserved. The state now carries the size and the inode
   too, so such a rewrite is still seen when it changes either; a rewrite in
   place that keeps all three is not. An `earnings` build takes 30-50 s, so
   a same-second rewrite is not expected in practice.
4. **Unchanged from #2318:**
   - a forked child inherits the memo (now in the guide);
   - under `-W error` the warning raises;
   - Python's default filter shows an identical warning once per location.

## §7 `AGENTS.md`

The approved paragraph (`tasks/agents-md-2182-paragraph.md`) says
"(`DerivationPointerWarning`, remembered for the process)". After F-A, that
is too strong: a rebuild or removal of the dependency's country parquet
retries. Smallest change, sent to the coordinator, approved by the
maintainer on 2026-12-23, and added at `6bd48275c`:

> (`DerivationPointerWarning`, remembered for the process until that
> dependency's `var/` parquet is written or removed)

**After R-1 (review e0bf26cc).** The paragraph is unchanged, as instructed.
R-1 makes it true in the sequence the review reproduced. It is still not
literally true in three cases, none of them made by this fix:
- a write and a removal that both fall between two calls (the stat sees the
  state it stored, so no stat can tell);
- R-3, a good parquet written by another process during the failing read;
- a rewrite in place that keeps the mtime, size and inode.

The guide states all three. These went to the coordinator; no change to the
paragraph is proposed.

## §8 PR body

**Derivations pointer: a remembered failed read retries once the dependency's
parquet changes (issue 2182)**

Follow-up to #2318, from its review (F-A to F-D) and from the review of this
branch at `f639e989c` (R-1 to R-5). Addresses #2182. It also adds the
approved `AGENTS.md` paragraph on the pointer, and merges GitHub
`development` `76b3596aa`. No served value changes, and no cache hash moves.

## F-A and R-1: the memo notices the parquet changing

PR #2318 remembers a failed dependency read for the life of the process. Its
review found the memo outliving the cause: after `earnings()` had been
rebuilt, or after a `cache clear` and a rebuild, `income()` still said
"could not read 'earnings'" and listed `rows: None`.

The memo is now keyed on the request: the wave request, data root, config
root, `assume_cache_fresh` and `LSMS_*` settings. Beside each failure it
stores the state of the dependency's country parquet,
`data_root()/<country>/var/<dep>.parquet`: its mtime, size and inode, or its
absence. A call that finds a different state forgets the failure and reads.
So a build, a rebuild or a removal of that parquet retries the read, and a
repeat during an outage is still remembered. The state is stored as the
failed read left it, so a read that evicted or wrote the parquet before
failing is still remembered on the repeat. The remembered warning says what
retries.

The branch's first version put the mtime in the key. The review of
`f639e989c` found that a failure remembered while the parquet was absent then
came back whenever it was absent again (R-1): an outage, a build, then
`cache clear --method earnings`. Storing the state beside the failure is the
reviewer's patch, checked and kept.

On real data, with this branch's code (no run-time patch). The counts are
the four `earnings` keys on `income()`.

| | counts after | run |
|---|---|---|
| outage, then a repeat | `None`, remembered, 0.6 s (first call 84.2 s) | `6bdf9df35` |
| outage ends, nothing built | `None`, remembered | `6bdf9df35` |
| `earnings()` builds | **11,741 / 0 / 862 / 48** | `6bdf9df35` |
| then `cache clear --method earnings` (R-1) | **11,741 / 0 / 862 / 48**; the review saw "remembered" | `6bdf9df35` |
| a read that writes the parquet, then fails | `None`; the repeat remembered, 0.6 s against 41.6 s | `6bdf9df35` |
| injected failure; warm `earnings()` succeeds | `None`, remembered (a warm read writes nothing) | `d0a94d702` |
| `cache clear`, then a rebuild | **11,741 / 0 / 862 / 48** | `d0a94d702` |

**Remaining limits.** A failure stays remembered while the parquet does not
change:
- an outage that ends with no build;
- a warm read that succeeds;
- a write and a removal that both fall between two calls;
- a rewrite in place that keeps the mtime, size and inode.

And (R-3) if another process writes a good parquet while this read is
failing, the failure is stored against it until it next changes. The guide
lists all of these.

The make backend is not a limit for Uganda. Its Make targets for `earnings`
and `enterprise_income` call the default backend (`Uganda/_/CONTENTS.org`,
GH #1062). Under `LSMS_BUILD_BACKEND=make`, an injected failure was
remembered, and it was retried once `var/earnings.parquet` had been removed,
with the counts back. It would be a limit for a dependency built from waves
with no country parquet, and no country declares one.

## R-2 to R-5

- **R-2.** The state is the size and inode as well as the mtime. The
  mtime's clock steps about 1 ms on `/local` and a whole second on Lustre
  (measured), so a rewrite within one step, or an `os.replace` that keeps
  the mtime, is still seen when it changes the size or the inode. One
  `stat()` gives all three, and a difference only ever retries a read.
- **R-3.** The guide states the price of storing the state after the read.
- **R-4.** New tests kill the review's three surviving mutants: whole-second
  mtimes, `except OSError` narrowed to `FileNotFoundError`, and the guard
  around the second key removed.
- **R-5.** The remembered warning names the config root and
  `assume_cache_fresh`, as the guide does.

## F-B, F-C, F-D

- **F-B.** The guide and the warning's docstring no longer say a failed read
  "cannot look like" no derivations. Two cases have nothing to list: a
  dependency that registers no key (`enterprise_income`), and a failed
  dependency's own dependencies.
- **F-C.** New tests kill the three surviving mutants:
  - a count of 0 replaces an unread entry;
  - the memo is per country;
  - a registry error of any class is swallowed.
- **F-D.** In the guide:
  - one read *per dependency*;
  - a frame with no wave lists 0 without a read;
  - a forked child inherits the memo;
  - the make-backend cost.

## `AGENTS.md`

The maintainer-approved paragraph on the pointer goes in "Derived Values",
directly after "**Carriers.**". It is copied exactly, with one change for
F-A: "remembered for the process" becomes "remembered for the process until
that dependency's `var/` parquet is written or removed". `CLAUDE.md` is a
link to `AGENTS.md`. R-1 makes the paragraph true in the sequence the
review reproduced; it is unchanged. The cases the guide lists as limits
(a write and a removal between two calls, a rewrite that keeps all three
stats, R-3) are where "until ... written or removed" is not literal.

## Verification

On the merge with GitHub `development` `76b3596aa`, run at `6bdf9df35`
(later commits change only the ledger):

- **Hashes**, base `76b3596aa` against `6bdf9df35`: 0 of 576 tables, 0 of
  2,415 waves, 0 of 49 and 0 of 38 fingerprints. The control (a no-op in
  `df_data_grabber`) moved 576, 2,385, 49 and 11.
- **Mutants**: 47 of 47 killed, including the review's three survivors and
  a mutant that restores the R-1 bug (killed by the full-sequence test).
  Unmutated: 40 passed, 6 skipped.
- **Real data**: the R-1 sequence and a read that writes and then fails,
  as in the table above.
- **Unit tier**, credentials hidden: 22,192 passed, 7,091 skipped, 4
  xfailed, 0 failed.
- **With credentials**: the #2182 files and every `income` reader: 917
  passed, 0 failed, 0 skipped. The three #2182 files in one process: 159
  passed.
- **Docs**: the two commands of `make docs-check`, run directly, pass (7
  tests; `mkdocs build --strict` with no warnings), and so does
  `api_surface_audit.py --strict`.
- **Merge-tree**: clean against `development`. Of 40 refs checked
  (`development` and the newest branches on GitHub), 35 merge cleanly; the
  other 5 also conflict with `development` itself.
- **#2317**: still open, and `development` has no
  `.github/pr_data_shards.json`. This branch adds no test file.

Earlier, at `6bd48275c` on `development` `48f00fa28`: hashes 0 of 575 /
2,411 / 48 / 38; unit tier 22,145 passed, 0 failed; with credentials 910
passed; docs pass.

Before the first merge, on the code commit `d0a94d702`:

- **Hashes**, base `38130c807`: 0 of 572 tables, 0 of 2,398 waves, 0 of 47
  and 0 of 38 fingerprints (control 572, 2,368, 47 and 11).
- **Frames**: `income`, `earnings`, `enterprise_income` and `labor` are
  equal to base, cold and warm, with `check_exact=True` and equal `attrs`.
- **Mutants**: 37 of 37 killed, including the review's three survivors and
  seven new ones for the key.
- **Unit tier**, credentials hidden: 21,807 passed, 6,898 skipped, 4
  xfailed, 0 failed. With credentials: 910 passed.
- **One flake.** A credential-free run lost one gh1288 test to
  `terminate called without an active exception` when a subprocess exited.
  The same abort appears in earlier, unrelated runs, and the pointer does
  nothing in that subprocess. The file then passed 3 of 3 runs on base and
  3 of 3 on the tip. It passed in both runs on the merge.

GitNexus was unavailable; the blast radius is from `rg`. The ledger is
`.coder/ledger/sweep-uganda-pointer-memo-20261223.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

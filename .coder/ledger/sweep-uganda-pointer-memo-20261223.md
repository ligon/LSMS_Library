# Prior-Art Ledger -- sweep/uganda-pointer-memo-20261223 (#2182: the review of PR #2318)

> Per-task ledger. Inherits `STANDING.md`, `CLAUDE.md`,
> `lsms_library/data_info.yml`, `sweep-agw-uganda-income-pointer-20261222.md`
> (PR #2305) and `sweep-agw-uganda-pointer-followup-20261222.md` (PR #2318,
> approved at `38130c807`, merged as `c86fcb5f1`). Branched from
> `38130c807`. PR #2318's branch is not touched. GitHub `development`
> `48f00fa28` merged in at `8f4472e18`; the `AGENTS.md` paragraph is
> `6bd48275c`.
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

## §5 Tests and mutants

New and changed tests in `tests/test_gh2182_income_derivation_pointer.py`.
Every memo test pins `C.data_root` to `tmp_path` (fixture `root`). The key
stats `<root>/Uganda/var/earnings.parquet`, and in a credentialed xdist run
another worker can be building Uganda `earnings` in the session root. The
fixture is not autouse, because the held tests need the real root.
Parquets are written with `os.utime(ns=...)`, so two writes never share an
mtime.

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
| merge-tree against GitHub `development` and the 40 newest branches (`agwu-pmmt`) | `d0a94d702` | clean against `development` `29b828c5a`; 35 clean, 5 conflict, and all 5 also conflict with `development` itself |

The gh1288 failure is in a `python income.py` subprocess under a private
Make root. It died with `terminate called without an active exception`
(SIGABRT) at exit. The pointer does nothing there: that subprocess calls
`earnings()` and `enterprise_income()`, whose `graph.get(...)` is empty. The
same abort appears in earlier unrelated runs (`out/agwu-m35/unit.log`,
`out/cdb-s7-mu/cfg.log`, `out/sue1983-suite-c7ea2da/pytest.log`).

## §6 Limits, stated

1. **A failure that ends without the dependency's country parquet being
   written stays remembered** for that request, until the process ends.
   Measured (§4 A and B):
   - an outage that ends with no build;
   - a warm `earnings()` that succeeds and writes nothing.

   The same holds for a failure caused by something other than the
   dependency's own build (a `sample()` the v-join needs, credentials, a
   warnings filter), as long as nothing rebuilds the parquet. A different
   request, lever or root, or a new process, retries.
2. **The make backend.** For Uganda this is not a limit: measured in §4
   MB, where a remembered failure was retried after the parquet changed. It
   would be one for a dependency that the make backend builds from waves
   with no country parquet; no country declares one.
3. **Coarse timestamps.** The key compares `mtime_ns`. On a filesystem whose
   timestamps are coarser than the gap between a failure and a rewrite, the
   rewrite could keep the old mtime and not retry. Not observed: `/local`
   records nanoseconds.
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

## §8 PR body

**Derivations pointer: a remembered failed read retries once the dependency's
parquet changes (issue 2182)**

Follow-up to #2318, from its review (F-A to F-D). Addresses #2182. It
also adds the approved `AGENTS.md` paragraph on the pointer, and merges
GitHub `development` `48f00fa28`. No served value changes, and no cache
hash moves.

## F-A: the memo notices a later build

PR #2318 remembers a failed dependency read for the life of the process. Its
review found the memo outliving the cause: after `earnings()` had been
rebuilt, or after a `cache clear` and a rebuild, `income()` still said
"could not read 'earnings'" and listed `rows: None`.

The memo key now ends with the `mtime_ns` of the dependency's country
parquet, `data_root()/<country>/var/<dep>.parquet`, or `None` while it is
absent. A build, a rebuild or a removal of that parquet therefore retries
the read, and a repeat during an outage is still remembered. The failure is
stored under the key as the failed read left it, so a read that evicted or
wrote the parquet before failing is still remembered on the repeat. The
remembered warning now says what retries.

Both of the reviewer's runs, on real data with this branch's code (no
run-time patch):

| | `income()` counts after |
|---|---|
| outage, then a repeat | `None`, remembered, 0.5 s (first call 95.8 s) |
| outage ends, nothing built | `None`, remembered |
| `earnings()` rebuilds | **11,741 / 0 / 862 / 48** |
| injected failure; warm `earnings()` succeeds | `None`, remembered (a warm read writes nothing) |
| `cache clear`, then a rebuild | **11,741 / 0 / 862 / 48** |

**Remaining limits.** A failure that ends without the parquet being
written stays remembered: an outage with no build, or a warm read that
succeeds. The make backend is not a limit for Uganda. Its Make targets for
`earnings` and `enterprise_income` call the default backend
(`Uganda/_/CONTENTS.org`, GH #1062). Under `LSMS_BUILD_BACKEND=make`, the
same injected failure was remembered, and it was retried once
`var/earnings.parquet` had been removed, with the counts back. It would be
a limit for a dependency built from waves with no country parquet, and no
country declares one.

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
link to `AGENTS.md`.

## Verification

On the merge with GitHub `development` `48f00fa28`, run at `6bd48275c`
(later commits change only the ledger):

- **Hashes**, base `48f00fa28` against the head: 0 of 575 tables, 0 of
  2,411 waves, 0 of 48 and 0 of 38 fingerprints. The control (a no-op in
  `df_data_grabber`) moved 575, 2,381, 48 and 11.
- **Unit tier**, credentials hidden: 22,145 passed, 7,070 skipped, 4
  xfailed, 0 failed.
- **With credentials**: the #2182 files and every `income` reader: 910
  passed, 0 failed, 0 skipped. The three #2182 files in one process: 152
  passed.
- **Docs**: the two commands of `make docs-check`, run directly, pass (7
  tests; `mkdocs build --strict` with no warnings), and so does
  `api_surface_audit.py --strict`.
- **Merge-tree**: clean against `development`. Of 40 refs checked
  (`development` and the newest branches on GitHub), 35 merge cleanly; the
  other 5 also conflict with `development` itself.

Before the merge, on the code commit `d0a94d702`:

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

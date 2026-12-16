# Prior-Art Ledger — #2004, advisory serial data-test budget

2026-12-16. Search tier used — ripgrep and git history, including
`97c1bb0a3` and the #932 ledgers. Inherits `STANDING.md`.

## §1 Task, restated

Allow the advisory serial data job to finish the full credentialed suite.
Keep the required PR validation separate and the private wrapper intact.
Use public step timing, never private runner output.

## §2 Existing machinery

| Path at base | Existing role and tests |
| --- | --- |
| `.github/workflows/ci.yml:452-546` | Advisory job with a 120-minute limit, two bounded prebuild steps and sequential pytest. `tests/test_private_ci_check.py` checks capture, options, JUnit and safe output. |
| `.github/workflows/pr-data-validation.yml:129-137,295-325` | Required job with 360 minutes and two file-grouped workers. `tests/test_gh932_pr_data_validation.py:280-310` pins the budget, caps the advisory job at that budget, and compares the normalized steps. |
| `scripts/private_ci_check.py` | Captures child output and reports safe status and counts. Covered by `test_private_ci_check.py` and `test_gh932_safe_ci_failure_locations.py`. |

## §3 Definitions and conventions in force

- `STANDING.md` §3, `AGENTS.md` HPC addendum 3b and the release skill §Primary path.
- `932-ready-pr-data-validation.md` §Actual platform result and time-budget
  correction, and `932-bounded-loadfile2-private-donor.md` §§2–4. Only
  the required PR check runs two pytest workers.

## §4 Invariants and assumptions

- Keep `STANDING.md` §4, triggers, checkout, grants, scripts, secret paths,
  gate, wrapper, JUnit, stage names, thread limits and every step intact.
- Keep both Uganda stages. The first builds intermediates. The second
  finalizes the shocks cache for the invariance test (`ci.yml:525-534`).
- In release jobs 151087723836 and 153095135869 pytest began after 418
  and 417 seconds. Its 6,795 and 6,796 seconds before cancellation are
  lower bounds. In PR job 152917127866 pytest completed in 7,278 seconds
  after 376 seconds of setup. Parallel time does not predict serial runtime.

## §5 Reuse decision

Reuse the existing PR job's 360-minute limit. As a planning allowance,
twice 7,278 seconds plus both full prebuild caps (30 and 15 minutes)
leaves 4,344 seconds for installation, cleanup and variation. Extend
coverage with a focused test of the advisory budget and serial mode.
The existing parity test enforces only an upper bound on this job.

## §6 Open questions for the human

No local decision pending. A later hosted advisory run must confirm
elapsed time and the private wrapper's final status and numeric counts.

### Phase 3 — verification

- Advisory `timeout-minutes` — OK (§§2–5). The parsed workflow matches the
  original after substituting only 360 for 120. The PR workflow is unchanged.
- `test_advisory_job_allows_the_full_serial_suite` — OK (§§2, 4, 5).
  Reproduced the 120-minute limit before the change. The budget, #932
  gate, private CI and workflow checks passed together (223 tests).

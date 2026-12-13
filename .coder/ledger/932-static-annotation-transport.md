# Protected CI static diagnostics in a check annotation

## 1. Task
Give the existing review-time static protected test summary a documented,
structured transport when the wrapper reports failure. The first original
1928 run had ordinary check metadata (exit 1) and no static locators there.
No branch protection, step result, trigger, permissions or child command change.

## 2. Existing machinery (git and ripgrep)
- `scripts/private_ci_check.py` _junit_counts, _junit_failure_locations and
  main produce numeric totals, verified checked-in file/function locators
  and unmapped counts after cleanup. `tests/test_gh932_safe_ci_failure_locations.py`
  and `tests/test_private_ci_check.py` test the running wrapper.
- `.github/workflows/pr-data-validation.yml` is the only caller of
  --public-test-failures. It opts in for data-tests. Nightly and Windows
  behavior are separate and must remain unchanged.
- Actions runner notice commands attach data to the existing check, readable
  through the check annotation endpoint. They require no new workflow token
  scope. See the official workflow commands and checks API documentation.

## 3. Definitions
Inherit STANDING.md, CLAUDE.md and the narrower 1294 and
932-safe-ci-failure-locators ledgers. No native, schema or cache change.

## 4. Invariants
Only the existing approved safe lines are reusable. Never stream, upload,
or serialize the child streams, XML messages, traces, parameters, pins,
raw XML, process environment or unknown identities. Keep full test output
and XML private and deletion unchanged. Mapping limits unchanged, annotation
optional and only on the opted-in Actions data-test failure.

## 5. Reuse decision
Reuse the exact existing public summary lines as a single JSON array in
one fixed-title Actions notice. No independent XML parse, no second
computation or external transport, and no new workflow flag.

## 6. Checks
Invented exact Git test blobs + JUnit and child subprocess: same lines/exit
with or without explicit Actions context, one safe notice on failed opt-in,
no notices on success/default/prebuild, no notice content derived from
parameter/trace/message text, unknown-only count, unusable JUnit.
Run existing no-input CI privacy tests, scope tests and ordinary Windows tests
on private predecessor, and check that the change composes with the later
private Windows wrapper. Not an actual hosted annotation readback.

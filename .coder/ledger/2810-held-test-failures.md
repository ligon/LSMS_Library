# Held checks and pytest diagnostics (GH #2810)

Search used ripgrep and Git history on `479078593`. This test change
inherits STANDING.md, CLAUDE.md and lsms_library/data_info.yml.

## §1 Task

Keep frame contents, reader messages and exception chains out of
pytest tracebacks on the reviewed held-data checks. Reproduce the
problem in the GhanaLSS #1145 fixture with an invented reader error.
Keep all four held comparisons and existing eligibility criteria.

## §2 Existing machinery

| Path | Decision |
| --- | --- |
| `scripts/private_ci_check.py`, `tests/test_gh932_safe_ci_failure_locations.py` | Keep public failure names and private CI capture unchanged. These controls apply after pytest formats the failure. |
| `tests/test_gh1145_ghanalss_8h_blank_screener.py` | The fixture calls the held calculation once. The tests compare aggregate summaries. Protect both the fixture and the four test bodies. |
| `tests/conftest.py` | Preserve the existing source gate and pytest's collection of marked cases. |
| `tests/_niger_make_fixture.py` | A test-only module can hold shared logic without adding a library import. |

## §3 Definitions and conventions

The GhanaLSS country note distinguishes a blank 8H screen from an
explicit negative answer. This work leaves each wave's interpretation
and the #1140 control unchanged. A fixture can return a useful comparison
result. The report of a failed check needs only the static test name.

## §4 Invariants

A failed assertion, reader error or explicit pytest failure must still
fail. Leave the original exception handler before raising the fixed
failure. Preserve the fixture signature, successful return value,
parametrization and intentional pytest skips. Keep node IDs, intentional skips, fixture
arguments and any uncaptured output free of survey values. Explicit
fixture protection is required. Generator bodies and unrelated threads
are outside this synchronous check.

Independent #140, #792 and #828 controls showed that Python warnings and
logging can reach pytest even when a traceback is safe. XML can record
logs for successful tests. Capture warnings inside the check, respecting
warning errors and more local warning assertions. Disable ordinary
Python logging while it runs and restore the precise prior threshold on
all exits. This change affects only decorated checks in the calling
pytest worker. Keep the existing capfd drains where readers can print
directly or launch subprocesses.

## §5 Reuse

Use pytest's own failure type and traceback suppression with a small
wrapper for synchronous checks. A wrapped check that consumes a fixture
still needs the fixture's calculation protected at its own boundary.
No changes to survey inputs, library code or cache keys.

## §6 Remaining work

Apply the same checks to the affected #1951, #140 and #2750 changes.
These are separate review items. No survey interpretation needs a ruling.

### Phase 3 — verification

- OK (§§1–4). With only a fake reader and no data, the real #1145
  fixture failed on development and printed the invented marker under
  `--tb=long --showlocals`. It failed again with the wrapper, this time
  reporting the fixed check name and no marker.
- OK (§§2–5). An isolated pytest process returned both assertion and
  explicit failures plus one fixture error. None of the three invented
  values appeared. The chaining, skip and signature controls passed.
  The focused run passed 195 tests with four expected data skips,
  including the #932 reporting and portability checks.
- OK (§4). With the additional controls, 150 focused tests passed and
  four required source access. An injected warning with its own filter,
  a critical log message, and an exception chain left no marker in the
  terminal or in JUnit with all logging enabled. Both failed tests and
  the fixture error were reported. The passing control stayed green,
  and a warning promoted to an exception still failed the check.

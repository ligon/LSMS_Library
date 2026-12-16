# Prior-Art Ledger — #2010, pytest invoked from Make

2026-12-16. Search tier used — ripgrep and git history, including
`bd82d78da`, `d72054a7d` and `bdd99664f`. Inherits `STANDING.md`.

## §1 Task, restated

Make the six top-level pytest recipes give tests the same clean Make
environment as direct pytest. Preserve the intended arguments, data and
cache controls, and the release gate. No edits to country builds or tests
of their scope.

## §2 Existing machinery

| Path at base | Existing role and coverage |
| --- | --- |
| `Makefile:23-48,74-78,96-100,123-131,222-226` | Project import path and xdist options, normal and iterative tests, release and docs. `tests/test_no_editable_install.py` checks PYTHONPATH. No shared pytest environment control. |
| `lsms_library/country.py:403,530,7151,7198,7717,7813,7869` | Reject unverified Make settings. `test_gh1742_composed_empty_absence.py` and `test_gh1831_tanzania_old_crop_answer.py` exercise the normal paths. |
| `tests/test_gh1045_tanzania_crop_make_scope.py:113-114`, `tests/test_gh1288_tanzania_livestock_prepared_make.py:34-49` | Local fixture controls for selected flags and injected include files. They do not isolate pytest itself or reset recursive directory printing. |

## §3 Definitions and conventions in force

- `STANDING.md` §3 and `AGENTS.md` §Task-Specific Skills, HPC addenda 3 and 3b.
- `Makefile:23-48` sets `PYTHONPATH`, `PYTEST_WORKERS` and `PYTEST_ARGS`.
  The release skill §Primary path and `Makefile:123-131` put pytest before tagging.

## §4 Invariants and assumptions

- Keep `STANDING.md` §4. No changes to the library's Make admission
  checks, setup, project configuration or cache-rebuild switches.
- Preserve each recipe's exit status, arguments and non-Make environment.
  A failed test command must still stop Make before the tag recipe.
- Exercise release and cache-rebuilding argument selection with a recorder
  alone. Never run those targets for this check.

## §5 Reuse decision

Reuse all six pytest commands and the existing eight synthetic test files.
Add a Make-specific environment prefix only at the pytest boundary. The
existing per-test fixture cleanup occurs too late and varies by fixture.
A new synthetic child Make probe can exercise the production commands
without setup, credentials, cache clearing or release actions.

## §6 Open questions for the human

None for local verification. The coordinator owns the full suite.

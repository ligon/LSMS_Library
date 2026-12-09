# Prior-Art Ledger — GH #1281 Tanzania obsolete food derivation fallback

Inherits `STANDING.md` §0. Search tier: Git and ripgrep, plus exact
isolated stock replay and direct Make rule observation.

## §1 Task, restated

Remove only three retired Tanzania country scripts which advertise a phantom
legacy build for `food_expenditures` and `food_quantities`. Bare and explicit
total calls should raise the declared-wave configuration error rather than
checking a legacy artifact. Keep canonical success, real unsupported subsets,
and other countries' real legacy adapters unchanged. Base
`881d9bb0d07ea0af1f80825422c20930fcfe8063`.

## §2 Existing machinery

| Symbol | Base anchor | Existing test/evidence | Decision |
|---|---|---|---|
| `food_expenditures_from_acquired` and peers | `transformations.py:3886` | Runtime derivation and schema tests; Tanzania CONTENTS #218 | reuse, no edits |
| `Country._legacy_can_build` and `_probe_country_builder` | `country.py:5690,5763` | `test_failure_is_not_absence.py`, real missing rule via stock Make | reuse, don't narrow generic policy |
| Declared Wave KeyError -> contextual RuntimeError | `country.py:6780` | `test_gh1281_wave_config_errors.py` | reuse, no edits |
| Derived exception/warn/legacy fallback | `country.py:8300–8341,8467–8483` | Generic fallback/stub tests, stock fixture packet | reuse, no edits |
| Runtime posture / no failed derived read as empty | `CLAUDE.md`, Derived Tables and cache rules; `STANDING.md` §§3–4 | Prior #1516 and #1532 tests | preserve |
| Tanzania old producers | `Tanzania/_/CONTENTS.org:1716–1731,2686–2699` | `tanzania-1281-legacy-fallback.HZF1ASYx`, seal `bc4f7ad1c5fe19535aaefe8206f8c914714f1d7c9b5007cb6da763bfbd7efcf0` | retire under #788 |

## §3 Definitions & conventions in force

`STANDING.md` §3, `CLAUDE.md` Derived Tables and
`lsms_library/data_info.yml` define the canonical derived table and
`v` join. `transformations.py:3886` distinguishes purchased cash outlay
from total recorded value. #788 maintainer ruling, 2026-10-17/18,
makes the framework authoritative. Tanzania CONTENTS explicitly identifies
the three remnants separately from the already removed grouped #218 legacy
producer.

## §4 Invariants and assumptions

- Tanzanian Makefile, all registered wave sources and mapping functions,
  household identities, recall and output contracts unchanged. Neither the
  Tanzania WAITING #114 household-grain caveat nor #113 is resolved here.
- Preserve old-era Org snippets as history. Existing stale packages/caches
  are outside the change. Declared genuine failures cannot publish coverage
  or become an unrelated legacy exception through this Tanzania route.
- New tests use private roots and invented files only. Existing local
  historical manifests do not establish an observed production incident.

## §5 Reuse decision

All canonical derivation, cache metadata, GNU Make probing and Feature
dispatch are reuse. No new transformation or estimator. Change production
only by removing `Tanzania/_/{food_expenditures,food_quantities,food_unitvalues}.py`.
Maintain data-free sentinel exemptions and tests where they still describe
live files. Retain a true remaining legacy route test and add Tanzania negatives.

## §6 Open questions for the human

No new policy choice in this private country-specific change. General
legacy fallback contracts, published checks, production cache handling, and
the broader #1281 historical/corpus scope are separate.

---

Phase 3 verification pending source-free regression and exact scope review.

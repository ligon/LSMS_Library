# Niger parcel activity across the two visits (GH #2363)

Search used ripgrep and git history at `5d46293a5`. GitNexus was unavailable.
PR #2380 shipped the parcel answers in v0.21.0. See the earlier
[parcel ledger](2361-niger-parcel-answers-20261223.md).

## §1 Task

Check positive work and harvest keys missing from the first list against the
post-harvest list, including what the latter says about earlier coverage.
Document the limits of that comparison. Keep the first list as the roster.

## §2 Existing machinery

| Source | Reuse | Existing coverage |
|---|---|---|
| `Niger/_/niger.py:24,772` | `i` and `_ecvma_keys` build the ECVMA key | #679, #2187 |
| `local_tools.py:5124` | `id_walk(state="raw")` applies the panel map once | `test_id_walk.py` |
| `Niger/_/niger.py:747,780,998` | `_ecvma_status`, `ecvma_parcel_answers`, `ecvma_area_rulings` | `test_gh2361_niger_parcel_answers.py` |
| `feature.py:1435` | `Feature` supplies the same three tables as the analysis | #2187 tests all 2E records against the first roster |

## §3 Definitions

See `STANDING.md` §3, `lsms_library/data_info.yml:1314–1377` and
`Niger/_/CONTENTS.org` entries for #2187, #2249 and #2361–2364.
Count each complete `(t, i, plot_id)` once per activity. Keep the 2014–15
`EXTENSION` in the household key. Omit `Farm-level` from the parcel comparison.

## §4 Invariants

See `STANDING.md` §4. The second form permits copying. A key occurring
twice stays ambiguous even if one row is blank. A zero GPS area, a filler
and no key have separate meanings. Only the first visit has `GPSMeasured`.

## §5 Reuse decision

The new test compares the existing tables with the second list directly.
The comparison needs the source file because `plot_features` omits keys
absent from the first visit. It assigns no activity to a parcel.

## §6 Open questions

The 2014–15 coverage answer can disagree with the roster. Neither round
establishes a date of parcel acquisition from these questions. A separate
table of visit records would require its own decision.

## Phase 3 verification

The key and coverage checks follow §§2–4. The impact search found the
existing guide link in `docs/guide/feature.md` and the navigation entry
in `mkdocs.yml`. Both targets remain in place. No production symbol,
schema, build input or public return value changes.

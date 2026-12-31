# Prior-Art Ledger — Niger 2021–22 yield warning (#2592)

**Search tier used** — ripgrep and Git history. Extends
`2592-2636-niger-checks.md` and `1460-yield-land-validity.md`.

## §1 Task, restated

Follow the 31 December 2026 decision on #2592. When `yield_kg` uses
Niger 2021–22 fieldwork group 1 plot observations, warn about the
uncertain 16A to 16C link. Leave the numerator, denominator, join,
sale attachments and choice of screen intact.

## §2 Existing machinery

| Symbol | Path | Existing check and use |
|---|---|---|
| `niger_2021_plot_link_flags` | `lsms_library/_niger_diagnostics.py:532` | #2592. Opt-in screen and independent control via `SourceObservation`. |
| `finished_by_line`, `tokens` | `Niger/2021-22/_/crop_production.py:85,185` | #2203. Carries a native answer through row filtering and the addition of sale-only observations. |
| `_level_or_column`, `_one_country` | `lsms_library/transformations.py:6449,8367` | #1160 and #1460. Row identity takes precedence over frame attributes. |
| `yield_kg` | `lsms_library/transformations.py:8466` | #1460. Both land routes can consume the same uncertain observation. |
| `_finalize_result` | `lsms_library/country.py:6698` | Country labels its output. A direct Wave read does not pass this step. |

## §3 Definitions and conventions in force

See `STANDING.md` §3, `lsms_library/data_info.yml` under
`crop_production`, `Niger/_/data_scheme.yml` under `plantings`
and the 2026-12-29 entry on #2592 in `Niger/_/CONTENTS.org`.
Fieldwork group is the survey's `vague` on the 16C line.

## §4 Invariants and assumptions

See `STANDING.md` §4. Group, survey and wave must refer to one
observation. A 16D Farm-level sale has no 16C group. The warning
covers the group even on keys passing the voluntary screen. Warn
once per call. Never reassign a plot or change a reported amount.

## §5 Reuse decision

Reuse the source observation alignment and the nullable
`FieldworkGroup` convention. Include the country attribute on the
16C wave producer for direct reads. Inspect the supplied frame in
`yield_kg` before aggregation loses the group. Loading a country's
files inside a transformation would make a frame-only calculation
depend on local survey access.

## §6 Open questions for the human

The separate upstream v02 correction or crosswalk check remains
open. This change applies to the held release.

### Phase 3 — verification

- `group_by_line` and `FieldworkGroup` — OK (§§2–5). All 12,933
  16C observations agree with the independent opt-in screen, including
  6,862 in group 1. All 553 Farm-level sales lack a 16C group.
- `_has_niger_group_one_plots` and `yield_kg` — OK (§§1, 4). Compared
  the parent and revision on direct Wave, one-wave Country, all-wave
  Country and Feature frames. Each route emitted one warning per
  calculation. All original crop columns and indices matched by
  ordered frame hashes. The same check matched the yield results on
  both land routes. Country joins 5,546 plots in 2021–22 and returns
  16,737 yields across four waves. A direct Wave pair already returned
  zero rows on the default parcel route because the Wave area lacks
  country identity. Use Country or explicit `on='plot'` for that pair.
- `data_scheme.yml` — OK (§3). Compared 534 country and 2,338 wave
  keys. Only Niger changed, 28 country and 28 wave keys. The scoped
  offline suite passed 251 tests and skipped 94. A separate run on
  the admitted files passed 49 data-dependent checks.

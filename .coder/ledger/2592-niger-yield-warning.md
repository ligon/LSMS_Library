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
| `finished_by_line`, `tokens` | `Niger/2021-22/_/crop_production.py:84,187` | #2203. Carries a native answer through row filtering and the addition of sale-only observations. |
| `_level_or_column`, `_one_country` | `lsms_library/transformations.py:6449,8367` | #1160 and #1460. Row identity takes precedence over frame attributes. |
| `yield_kg` | `lsms_library/transformations.py:8499` | #1460. Both land routes can consume the same uncertain observation. |
| `_finalize_result` | `lsms_library/country.py:6698` | Country labels its output. A direct Wave read does not pass this step. |
| `_crop_row_observations`, `source_fingerprint` | `Niger/_/niger.py:1344`, `local_tools.py:4112` | Direct Wave lines already carry the source filename, sidecar digest and original position on `production_obs`. |
| `_resolve_plot_level` | `transformations.py:5955` | Resolve the original harvest index before the warning. The normalized `harvest_kg` result always uses `plot_id`. |
| `_one_country`, `safe_concat_dataframe_dict` | `transformations.py:8367`, `country.py:9424` | Country labels affect land routing and conversion. When wave attributes differ, concatenation can discard the panel-walk flag. |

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

Reuse the source observation alignment and nullable `FieldworkGroup`.
Check the supplied rows before joining. Keep each original plot index,
including the `plot` alias, authoritative over ordinary columns.
Preserve the existing warning wherever the row country or scalar
country identifies Niger. For an anonymous Wave, recognize only an
original 16C coordinate in the exact source format for
`s16c_me_ner2021.dta`. The coordinate is evidence for this warning
only. This identifies the named survey without consulting a local file
and keeps the warning in force pending review of any corrected release.

The review at `cccf880a7` found that setting `attrs['country']` on the
raw wave authorized a new land join against panel-mapped area. A
different wave's attributes could also erase `id_converted` on concat.
Keep the producer's original attributes, including on group 2. Compare
mixed and aligned household domains, unit declarations, home-country
and pooled frames, valid aliases and misleading columns. The pre-existing
literal plot join requires both operands in the same household domain.

## §6 Open questions for the human

The separate upstream v02 correction or crosswalk check remains
open. Keep the warning for this survey until a corrected release
has been assessed.

### Verification of the corrected implementation at `d01184310`

- `group_by_line` and `FieldworkGroup` match the independent opt-in
  screen on all 12,933 coded 16C lines, including 6,862 in group 1.
  All 553 Farm-level sales lack a group (§§2–5). The 16D reconciliation
  and the one-to-one check against plantings passed.
- `_has_niger_group_one_plots` and `yield_kg` (§§1, 4–5) retained
  the ordered hashes of pre-existing crop values and indices and both
  yield outputs from `479078593` on direct Wave, one-wave Country,
  all-wave Country and Niger-only Feature frames. Each call warned
  once even under `plot` with an unrelated `plot_id` column. Dropping
  the group silenced the warning with identical yields and disclosures.
- On the 2021–22 pair, Country gave 5,546 yields. Direct Wave gave
  5,546 on `on='plot'` and zero with the original mismatch warning on
  the default parcel route. Both mixed defaults remained empty. All
  four waves gave 16,737 yields on either Country route. Both panel
  preload settings and both values of `assume_cache_fresh` matched
  the original ordered results in a fresh process on warm inputs.
  An independent cold Make build matched the all-wave Country crop
  and both yield results with the same warning coverage.
- The producer fixture reproduced a wrong mixed rate on group 2
  and a change in multi-country unit conversion at `cccf880a7`.
  The corrected fixture also tests the panel-walk flag and refusal
  on an ambiguous key. All 273 selected offline tests and 26 selected
  released-data checks passed. The strict API audit passed.
- `data_scheme.yml` and the producer (§3) moved 28 of 534 Country
  keys and 28 of 2,338 wave input keys, all in Niger. Only 2021–22
  changed at the wave input tier. Earlier script launch stamps also
  depend on the scheme. Bypassing freshness on older caches can
  suppress the warning by omitting the group.

### Follow-up for attached screen columns

The screen already includes the group. Appending its full flag block to a
frame that also carries the group can produce two columns with that name.
The ordinary extraction helper then supplies two dimensions to a numeric
conversion intended for a vector. This disclosure must never decide the
land join. Check agreement row by row, include aligned duplicate columns,
and skip ambiguous evidence. Check anonymous Wave source levels in the same
way after filtering to possible exposures. Leave the shared extraction,
harvest and area paths unchanged. Exercise both yield routes and the
unlabelled Wave with fabricated inputs before rerunning the three Niger
changes together.

The new tests reproduced 23 failures in the combined candidate before
the correction. All 80 warning tests then passed. They check unchanged
values and disclosures alongside the warning, including the alias and
duplicate positions, contradictory labels, omitted identities and
invalid Boolean, time and binary inputs. The original positions of the
anonymous source tags remain part of their identity. These are in-memory
controls and do not establish the existence of any such malformed input
in the release.

### Optional labels

An unrelated column can have a missing name. A comparison with a
nullable scalar can raise before the warning has even found the group
field. Check for a string label first and verify both supported routes
when the group is present or absent, including another country.

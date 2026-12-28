# Uganda planted plot measurements (GH #2575)

Source review against development `6c1f3c5ec` using git and ripgrep.

## §1 Task

Keep the GPS area from Uganda's 2005–06 visit B beside the farmer's
estimate on each planting line. Keep both measurements in hectares.

## §2 Existing machinery

| Existing implementation | Use | Check |
|---|---|---|
| `lsms_library/countries/Uganda/2005-06/_/plantings.py` | Read AGSEC4A and AGSEC4B, bind input generation, write through `to_parquet` | `tests/test_gh2293_uganda_plantings.py` |
| `Uganda/_/uganda.py:4444,4470,4502` | `PLANTING_COLMAPS`, `_planting_lines` and `plantings_for_wave` identify each roster line and convert the area | Same tests cover the farmer's area, repeated keys and both visits |
| `Uganda/_/uganda.py:4481,4567` | `planting_lines_left_out` and `_planting_lines_not_served` preserve the source of excluded rows | `test_the_lines_that_are_hard_to_key` |
| `Uganda/_/uganda.py:2169,2403,3005` | `HECTARES_PER_ACRE`, the separate parcel measurement, and `CROP_VISIT_REFERENCE` | `tests/test_gh2101_uganda_measured_area.py` and #2293 tests |
| `lsms_library/quantity_audit.py:641,1554` | Screens the original plot estimate | #2293 area tests and `test_gh2354_site_q_aggregate_text.py` |

## §3 Definitions

See `STANDING.md` §§3–4, `CLAUDE.md`, `lsms_library/data_info.yml:209,3916` and the
2005–06 decision in `2293-uganda-plantings.md`. The visit B estimate is
`a4bq3b`, the other area measure is `a4bq3a`. Visit B covers the first
season of 2005. The unit on the form is acres. The area describes the
whole plot and repeats across crop lines.

## §4 Invariants

Keep `PlotAreaPlanted`, original crop shares, farmer-area diagnostics,
source positions and exclusion rules. A missing answer stays missing.
A measurement of the parcel in `plot_features` has a different key.
Keep `v` on the read path. Use the existing file readers and cache stamps.

## §5 Reuse

Extend the planting map and builder for the second measurement.
Reuse the original roster and acre conversion. A separate optional field
is needed because either reading can be present alone and the two can
disagree. No parcel join or allocation by crop share.

## §6 Decision

The UNHS agriculture form (PDF pp. 6 and 10) distinguishes Q3a GPS
from Q3b farmer estimate. The manual (PDF p. 51) describes the estimate.
Keep the estimate as the primary measure across all eight waves (#2459).
The maintainer approved serving all recorded GPS readings on planting lines
separately in `PlotAreaPlantedGPS` on 28 December 2026. Keep the stored
precision, zero readings and conflicting answers. Document the conflicts.
No coordinates are needed.

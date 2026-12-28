# Ethiopia holder planting review for GH #2575

Git history and ripgrep at `6c1f3c5ec` on development. GitNexus unavailable.
Paths below start at `lsms_library/countries/Ethiopia/` unless specified.

## §1 Task

Serve each post-planting Section 4 crop line through `plantings` for all
five ESS holder waves. Preserve the reported stand and the percentage of
the field planted with this crop. The whole planted area was not asked.

## §2 Existing machinery

- `Ethiopia/_/ethiopia.py` defines `_plot_id_from`, `_eth_crop_label_map_for_wave`, `_perennial_codes_for_wave`, `_harmonize_wave_keyed`, `local_area_unit_factors`, `_convert_local_area_units` and `plot_features_for_wave`. Check holder-specific keys and separate field measurements against their sources.
- Five `_/crop_production.py` scripts use section 4 for dates and sections 3 or 9 for the stand on the harvest roster. They cannot establish planting eligibility. `crop_production_for_wave` includes survey-specific secondary sales and harvest recoveries.
- See `.coder/ledger/2293-uganda-plantings.md` for the observation coordinate implementation, `tests/test_gh2293_uganda_plantings.py` for verification and `docs/guide/plantings.md` for denominator checks. Use source coordinates where a reported crop code would collide.
- `_/ethiopia.py:1369,3584,4210,6079` defines the wave-specific label map,
  the harvest observation key, holder-parcel-field key and country-level
  formatter precedent. See `tests/test_ethiopia_crop_codes_1252_wave_meaning.py`
  and `tests/test_ethiopia_crop_production_observations.py`.
- `lsms_library/farm_participation.py:212` provides the survey value-label
  reader. The household Section 12C formatter also uses it. Reuse it for
  the original stand labels, including the later numeric prefixes.

## §3 Definitions

Use the repository's `.coder/ledger/STANDING.md` §3, `CLAUDE.md`, `lsms_library/data_info.yml` index, column and observation definitions for `plantings`, and the Uganda interface review. No land holding, harvest, share or fractional conversion substitutes for an explicit planted area.

## §4 Invariants

Use `STANDING.md` §4 and `Ethiopia/_/CONTENTS.org` under #167, #853, #1252, #1570 and #2436. The wave and household identify the family. Parcel and field numbers depend on the holder. W2 and W3 use `household_id2`. W5 includes field records but lacks the World Bank's woreda land-unit conversion table. Keep plot coordinates out of the table. Separate household Section 12C from holder production.

## §5 Reuse

Use the ordinary YAML path and one country hook. Keep the original
`CropCode`, the stand code and label and any numeric percentage. Build
`plot_id` with `_plot_id_from`. Use the existing wave-specific crop labels
plus a Section 4 overlay in `categorical_mapping.org` for the differences.
Reuse the harvest observation format with the planting roster's own key.
Only compare a field to another survey after accounting for the holder,
wave and household. No joins to harvest or field size define eligibility.

## §6 Maintainer decisions, 2026-12-28

Include the 120,645 post-planting crop lines with 47,908 percentages.
Mark 303 land-use disputes, preserve skipped, zero and conflicting answers
and leave the two whole-plot area fields typed but blank. Document the
2,231 differing shares among the 6,000 matched 2021–22 pairs. Use
`post-planting` for the visit, keeping later answers out of this roster.

## §7 Reconciliation

#2293 (Uganda) establishes that a planting can lack a harvest. The W1 #1923 fix preserves missing field-level stand indicators on crop_production. #1252 records a post-planting versus post-harvest label collision on code 86, visible on 32 W1 PP lines. #1460's open area route concerns other countries and the yield transform. None of these tickets supplies Ethiopia's planting roster. A GitHub issue search found no competing open Ethiopia implementation. Base development and v0.21.0 do not declare Ethiopia plantings.

See `_/CONTENTS.org` under GH #2575 for the form references and direct
observations. The 2011–12 field-status and decimal-box questions are
separate from planting coverage and leave plot and harvest tables unchanged.

### Phase 3 — verification

- OK (anchored on §2, §5). A second source search found no Ethiopian
  loader for the stand and percentage at planting. The Uganda loader uses
  season rosters with a different line key. The Ethiopia hook reuses the
  existing field, crop, value-label and household machinery.
- OK (anchored on §3, §4, §6). `test_gh2575_ethiopia_plantings.py`
  compares the five served rosters with the original questions and keys.
  All 120,645 lines and the sample matches passed, including all 107
  lines with repeated crop codes. Country retains both typed area blanks.
- CONTRADICTION (anchored on §3). The standalone Feature drops the two
  wholly empty optional area columns. The strict comparison covers this
  dependency on the shared #2575 interface change. Recheck the combined
  branch before merging.

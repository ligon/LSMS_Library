# Tanzania NPS planting observations (GH #2575)

Search tier used: ripgrep and git. The standing baseline is in
[STANDING.md](STANDING.md). Country paths below start in
`lsms_library/countries/Tanzania`. The original investigation used `6c1f3c5ec`.

## §1 Task, restated

Serve the two seasonal Section 4 crop rosters through `Country.plantings`
and `Feature('plantings')`. Preserve the whole-plot, approximate fraction
and intercropping questions separately in all six waves, including both
2014–15 samples. Leave acreage and harvested quantities to the existing
tables. The section has no direct planted area or numeric percentage.

## §2 Existing machinery

| Existing path and symbol | Use here | Regression coverage |
|---|---|---|
| `_/tanzania.py`, `wave_folder_map` and `id_walk` | Four early waves in one folder. Apply the existing panel walk once. | `test_gh905_tanzania_signed_sums.py` and the crop joins below |
| `_/tanzania_nps_crops.py`, `members`, `key_records` and `key_modern` | Source manifests, seasonal crop keys and round 3 correction | `test_gh2097_tanzania_nps_crop_production.py` |
| Same module, `crop_labels`, `_token` and `_suffix` | Preferred crop name and native code. Production suffixes number repeats within a key. | Same crop tests |
| `_/tanzania_nps_plots.py`, `SOURCES`, `COVER`, `_read` and `_ambiguous` | Original files, UPD membership and collision checks | `test_gh2097_tanzania_nps_plot_features.py` |
| Same module, `year_manifest`, `read_season_years`, `add_season_year` and `inputs_season_year_conflict` | Short-rains years from all the household's answers within each sample | `test_gh2284_tanzania_season_year.py` |
| `lsms_library/local_tools.py`, `source_fingerprint` and `Uganda/_/uganda.py`, `plantings_for_wave` | Suffix every repeated code with the original file fingerprint and zero-based source position | `test_gh2293_uganda_plantings.py` |
| `examples/tanzania_nps_agriculture.py`, `source` and `crop_areas` | Independent source and diagnostic comparison. Area estimation stays in the example. | `test_gh2097_tanzania_nps_agriculture.py` |
| `lsms_library/country.py`, `_join_v_from_sample` | Sample supplies the cluster on read | Existing plot and crop checks |

The country scripts and `lsms_library/transformations.py` have no other
Tanzania planting builder. The original crop and year decisions were
implemented in `8edf89b3f` and `c5c4bd322`. No shared function needs changing.

## §3 Definitions in force

- [Planting guide](../../docs/guide/plantings.md) and `lsms_library/data_info.yml`,
  Single Index, Index Info and Columns for `plantings`. Store
  `(t, i, plot_id, j, season, planting_obs)`. The public sample join adds `v`.
- `_/CONTENTS.org`, “Field interpretation in sections 1–5”, “The short-rains
  year is served as season_year” and “crop_production: both seasons, NPS
  rounds 1-4”. The exclusion of shares from `crop_production` remains in force.
- [Section and question numbers](../../examples/tanzania_nps/fields.md).
  For the reference season use the section, including where B labels say
  long rains. Preserve the raw response to each question independently.

## §4 Invariants and assumptions

- The open caveat on #114 applies to every UPD table. Raw descendant joins
  multiply early observations. Use unique cover keys after the published
  household corrections of #449. Read the Extended release via its own
  folder with the same logical 2014–15 wave as Refresh.
- Select all seasonal crop codes before any operation on names. No crop may
  disappear on account of a missing plot join, a No to harvest, a blank
  cluster or an unanswered planting question. Keep the original position of
  every repeated code, independent of `j`.
- Use the existing optional season year and omission conventions in
  `_/derivations.yml`. Never fill a missing season year from the visit.
- Keep perennial Section 6 outside this roster. Its new-plant count covers
  12 months. Q5 asks about intercropping in the past long rains.
- See [#2258](https://github.com/ligon/LSMS_Library/issues/2258) for the
  acceptance checks. #2107 and #2113 concern years and missing links.
  #2117 stays separate. No weight, labor, fertilizer, fallow, perennial
  date, offset or sale enters this build.

## §5 Reuse decision

Reuse the crop and plot keys, declared files, category lookup, panel and
cluster paths above. A dedicated Section 4 reader is needed because the
harvest output has no whole-plot or fraction questions. The source fields
are the denominator for the omission audit. Register omitted lines, the
one affected household correction and the conflicts in the season year.
Use country category tables for response labels. Preserve literal 0.25 in
the native answer only. Leave the two whole-plot measurement columns blank.

## §6 Decisions

The maintainer approved the six waves on 28 December 2026. Keep all
42,844 crop-coded rows, flag the 13 inconsistent or incomplete pairs and
retain the 112 SDD answers labelled three quarters with the questionnaire
caveat. No numeric share, planted area or perennial records are added.

## Phase 3 verification

The checks live in `tests/test_gh2575_tanzania_plantings.py`. The
country module below is `_/tanzania_plantings.py`.

| Symbol | Result | Evidence |
|---|---|---|
| `_questions`, `_labels`, `_answers` and the two country category tables | OK (§§3–6) | All 14 files match on every stand, coverage and fraction answer. The survey categories and the two literal fractions remain distinct. |
| `_source_positions` and `_combine` | OK (§§2–4) | All 25 occurrences of repeated codes carry original file positions. The observation index remains unique without the preferred name or cluster. |
| `_rosters`, `_original` and `build_round_plantings` | OK (§§2–4) | 34,440 rows in the original rounds, including Refresh and Extended. The UPD cover is a set of keys. The year stays blank on 43 conflicting short-rains lines. |
| `modern_plantings` and the three wave scripts | OK (§§2–4) | 1,669 SDD and 6,735 Y5 rows. The 42,844 seasonal rows match their harvest records on the full crop coordinate after converting the suffix. |
| `no_crop_code`, `inputs_no_crop_code`, `inputs_y3_hhid_correction` and the three registry entries | OK (§§2, 4–5) | The 19,325 omitted lines retain their source fields. The corrected interview joins one marked row. Conflicting year inputs identify exactly the early short-rains blanks. |
| `data_scheme.yml` and `CONTENTS.org` | OK (§§1, 3–6) | The country serves both empty measurement columns. The shared Feature assembly must preserve these columns even in a Tanzania-only call. The separate test requires both. |

The 201 lines with missing cluster keys match the Extended sample.
Ordinary reads retain these lines with the existing warning. Strict
reads reject the missing index level. The Section 6 intercropping
reference period is the exception to the earlier season note in §3.
The annual production table and the acreage decision in #2117 are
unchanged.

The planting reader passes the active Tanzania config directory to
`crop_labels` and both planting mappings. The optional argument keeps
the other callers' module-relative default. A test supplies separate
crop, stand and fraction labels under `LSMS_COUNTRIES_ROOT`.

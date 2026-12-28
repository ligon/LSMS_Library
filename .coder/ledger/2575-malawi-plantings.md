# Malawi planting rosters (GH #2575)

**Search tier used** — ripgrep and Git at `6c1f3c5ec6`. Checked both
Malawi's producers and the existing Uganda planting table.

## §1 Task

Serve the crop lines of rainy G and dimba M in `plantings`, 2010–11
through 2024–25, with the questions on stand and coverage of this crop.
Keep whole-plot area unavailable. Include the observations without a
harvest and keep the other survey answers accessible.

## §2 Existing machinery

Locations below are in `lsms_library/countries/Malawi/_/malawi.py` unless noted.

| Symbol | Line | Use | Existing check |
|---|---:|---|---|
| `plantings_for_wave` in `Uganda/_/uganda.py` | 4502 | Observation grammar and omission precedent | `test_gh2293_uganda_plantings.py` |
| `drop_repeated_records` | 2870 | Full raw records only | GH #637 |
| `_plot_ids`, `_seed_crop_identity` | 5023, 5034 | Incomplete plots and lossless crop codes | GH #1476, #1298 |
| `_malawi_code_map` | 1003 | Label table in `categorical_mapping.org` | GH #167 |
| `crop_source_fingerprint` | 3475 | Sidecar identity for a release row | GH #2195 |
| `read_module_d_columns`, `attach_module_d_text` | 1721, 3553 | Read restricted D, join the single qualifying answer | GH #1228, #1288 |
| `derive_cowpea_from_crop_text`, `inputs_cowpea_from_crop_text` | 1575, 3814 | Existing G inferences and replay | GH #1228, #1724 |
| `_crop_2024_covers`, `_crop_2024_select`, `_crop_2024_seed_labels` | 3573, 3593, 5064 | Component ownership and modern dictionary | `test_gh1275_malawi_plot_inputs.py` |

## §3 Definitions in force

See `STANDING.md` §§3–4 and `lsms_library/data_info.yml`, Index Info for
`planting_obs` and `plantings`, Columns for `plantings`. The Malawi
reference season is described in `CONTENTS.org` under GH #1228, “The
season precondition”. The questionnaire pages for G01–03 and M01–03
appear under GH #2575 in that file.

## §4 Invariants

- Use the existing household keys. Let the framework handle `updated_ids`
  and `v`. Separate rainy and dimba, even for one household and crop.
- Capture physical position before repeat or shared-interview filtering
  (`CONTENTS.org`, GH #1298 and the IHS6 plot inputs entry). Keep IHS6's
  815 overlapping interviews. The 2010 full sample already includes the panel.
- Follow the crop labels of the corresponding seed lines. Code 48 text
  rules apply only to G in the three approved waves. See `CONTENTS.org`,
  GH #1228 and #1724, including the unresolved 2024 panel ranks.
- No inference from crop counts, harvest, parcel hectares or G11_2.
  No new allocation, reweighting or adjustment of source answers.

## §5 Reuse decisions

| Quantity | Decision | Reason |
|---|---|---|
| Keys and crop names | Reuse §2 helpers | Join existing plot, seed and harvest tables |
| Selection and flags | New Malawi producer | G/M repeat and ownership rules, restricted D join and skip paths require the original rosters |
| Stand and share labels | Extend the country's categorical tables | Q01 differs by wave and component. M03 text conflicts with the 2010 form |
| Omitted lines | New deletion replay, following Uganda | Preserve household screens and secondary answers |
| Cluster, data roots and extraction | Reuse §4 of `STANDING.md` | Ordinary sample lookup and source-bound scripts |

## §6 Decisions

The maintainer approved the scope, two code interpretations, conflicting
answers, omission record and unassigned crop identities on 2026-12-28.
The 2004–05 forms ask whole-plot size only. Earlier-season household
crop areas lack a plot and stay outside this table.

### Phase 3 — verification

- Five wave `sources` functions, `_read`, `_rosters` and `build_plantings`
  — OK (§§2,4). The scanner sees all 22 input paths. The 177,275 G and
  M lines include nine full repeats and 2,449 second copies in IHPS.
  The remaining 174,817 split exactly between served and omitted lines.
- `_crop_field`, `_plots`, `_crops` and `inputs_plantings_cowpea` — OK (§§2,4).
  M0C identifies the 2013–14 dimba crop. The established D20 reader
  supplies keys and crop text in both samples of 2016–17 and 2019–20.
  The public crop-text inputs cover the same 1,242 rainy relabels.
- `planting_lines_left_out` and `inputs_plantings_empty` — OK (§§1,5).
  Source replay matched every original field on all 12,861 omitted
  records, including the five affirmative household screens.
- `_stand_column`, `_answers`, `harmonize_planting_stand` and
  `harmonize_planting_share` — OK (§§3,5,6). The source codes allow both
  approved question-specific interpretations to be checked. Neither
  mapping estimates an area. The 2,296 screen conflicts and 67,211
  lines past a printed skip retain their direct answers.
- `plantings_for_wave` and the country declaration — OK (§§1,4,5).
  A separate reconstruction from the raw rosters matched every key
  and value on 161,956 lines. Positions distinguish 143 repeated-code
  lines, including a pair hidden by grouping on the crop name, and
  locate the 60 records whose crops remain unknown. All
  household and cluster keys match the sample.
- `test_gh2575_malawi_plantings.py`, including `producer`, `_sources` and
  `_served_counts` — OK (§§1–6). Synthetic inputs isolate the label
  conflicts, source positions and ownership. Private checks cover the
  Country totals and require the Feature view to keep both blank area
  fields under the shared #2575 contract.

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

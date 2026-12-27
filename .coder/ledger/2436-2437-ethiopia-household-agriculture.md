# Ethiopia household agriculture, GH #2436 and #2437

Search tier was ripgrep and Git at `5d46293a5`. GitNexus was unavailable. Neither
proposed name had a caller. The only section 12C source binding was Q1.

## §1 Task

Register `household_crop_production` and `household_livestock` for Ethiopia
2021–22. Check household routing, overlap with the holder survey and row
conservation through Country and Feature. Keep the reported values, including
keyed blanks. Leave the existing screen, holder returns and factors unchanged.

## §2 Existing machinery

| Location | Decision |
|---|---|
| `Ethiopia/2021-22/_/data_info.yml` and `mapping.py`, `farm_participation` | Follow the native-code YAML and wave hook pattern. Compare households with the delivered screen in tests. |
| `lsms_library/farm_participation.py`, `read_labels`, `code_str`, `label_class` | Read each file's own value labels and decode yes/no responses. Covered by `tests/test_farm_participation.py`. |
| `lsms_library/country.py`, `Country._join_v_from_sample`, `_finalize_result` | Reuse sample clusters. Keep source member and reference in the payload so the all-null filter preserves keyed rows. |
| `lsms_library/feature.py`, `_harmonize_country_frame` | Register every level under `Index Info` and compare the stacked and single-country frames. |
| `Ethiopia/_/ethiopia.py`, `crop_production_for_wave`, `livestock_for_wave` | Check overlap only. The holder survey uses different keys and folds livestock classes to species. |

## §3 Definitions

See `STANDING.md` §§3–4 and `AGENTS.md` on sample and cluster identity, grain
collapse and failure propagation. In `lsms_library/data_info.yml`, see
`farm_participation.reference`, `livestock.HeadCount`, `plot_features.Area` and
`plot_features.Irrigated`. Section 12C reports area in native units and asks
about use of irrigation during the recall period. Use distinct names for these.

## §4 Invariants

- See `Ethiopia/_/CONTENTS.org` under GH #2347. Cover Q13 routes by household.
  Keep the two household files independent of each other and compare their
  household sets to the screen. Use `sample()` for weights.
- Household `field_id` and `crop_id` identify a line. The holder survey uses
  a composite plot identifier. A field's area can repeat across crop lines.
- Keep the line with blank crop, area, units, production and inputs. The crop
  screen and production refer to 12 months. See the W5 manual, PDF pp. 56–57,
  and the household form, section 12C, A5 and T5.
- Section 12D Q2 counts current holdings, including animals kept for others
  and bee colonies. Q1 is absent from the release. A negative in Q2 requires
  16 distinct categories and 16 recorded zeros. See the household form,
  section 12D, A2 and E5, and the manual, PDF p. 58.

## §5 Reuse decision

Two single-source YAML entries with wave hooks keep the original line
identifiers, explicit catalogue member and reference period. No aggregation,
season assignment, unit conversion or farm classification. Use the framework
for reading, caching, identifier handling and cross-country assembly.

## §6 Decisions

The maintainer approved the two returns on 2026-12-27. Preserve the survey's
coded options. Exclude unverified area write-ins, retaining code 11 and its
label. The national harvest conversion table belongs to a different module.

### Phase 3 — verification

| Addition | Verdict |
|---|---|
| Country and canonical schemas, wave YAML | OK (§§2–5). The native line keys survive both public APIs. Only 2021–22 binds the files. The earlier wave selection returns zero rows. |
| `_household_ag_roster` | OK (§§2, 4). Missing and duplicate keys raise. Source and reference preserve the crop line with no answers and the 112 blank counts. |
| `_household_ag_label` | OK (§§2, 6). Uses the existing code parser and label reader. An unknown code fails. The 25 Other areas have the coded response only. |
| `household_crop_production` | OK (§§3–5). All 1,096 lines match the file, including 42 zero quantities. Both mixed fields repeat area and unit. The five flags follow the value labels. |
| `household_livestock` | OK (§§3–5). All 46,000 lines match Q2. The 461 positive households answering No to cropping are outside the main livestock return. |
| `test_farm_participation.py` additions and country examples | OK (§§1, 4). The screen links both sets of households. Both examples agree on cold, warm, Make and no-cache reads. |

The Feature audit identified constant `SourceMember` and `Reference` in each
single-file return. They identify the questionnaire and timing on every row.
Requesting all waves after a 2021–22-only build also triggered the ordinary
coverage rebuild. Against `5d46293a5`, 32 existing Ethiopia country fingerprints
and 32 Ethiopia 2021–22 wave fingerprints changed. No other country, earlier
wave, existing transform fingerprint or framework import fingerprint changed.

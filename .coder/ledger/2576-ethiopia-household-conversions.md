# Ethiopia 2021–22 household field and crop units, GH #2576

Search at `6c1f3c5ec` used Git and ripgrep. GitNexus was unavailable.
Paths below use `Ethiopia/` for `lsms_library/countries/Ethiopia/`.
GH #2520 on development exposed Section 12C in native units. Version
0.21.0 predates this table.

## §1 Task

Extend `household_crop_production` with supported field areas in hectares,
production in kilograms and their provenance. Verify the two Other responses
and source text separately. Keep the 12-month household questionnaire
distinct from the agricultural holder survey.

## §2 Existing machinery

| Component | Use and checks |
|---|---|
| `Ethiopia/2021-22/_/data_info.yml:475` and `mapping.py:194–231` at the base | Extend the single-file roster hook. `tests/test_farm_participation.py` checks household keys, answers, flags, routing and repeated field areas against the source. |
| `Ethiopia/_/ethiopia.py:699,827,1074` | The holder survey converts square metres to hectares. Its woreda lookup requires a wave-specific file and rejects 2021–22. See `tests/test_ethiopia_shipped_factors.py`. |
| `Ethiopia/_/ethiopia.py:1398,1595,1679` | `_clean_unit_label` decodes Kilogram and Quntal. `_crop_cf_table` and `crop_conversion_factors` implement the survey's factor lookup with a duplicate rule and Section 9 aliases. Check scope against both codebooks. Covered by the shipped-factor tests and `tests/test_gh2134_ethiopia_unit_label_conflicts.py`. |
| `lsms_library/categorical_mapping/u.org:49` and `transformations.py:7099` | The declared quintal is 100 kg. The harvest transformation also allows fallback methods inappropriate for this roster. See the shipped quintal comparison in the shipped-factor tests. |
| `Ethiopia/_/ethiopia.py:627`, `Ethiopia/_/categorical_mapping.org` | Reuse `_harmonize_code_label` with a dedicated table for the two accepted spellings. Retain the original text separately. |
| `lsms_library/country.py:2565,4763` and `GhanaLSS/1998-99/_/data_info.yml:115` | Declare the additional source under `inference_sources` for the recursive fingerprint. Use `derivation_inputs` to retrieve the original answers and apply any household ID walk. |

## §3 Definitions

Use `STANDING.md` §3, `CLAUDE.md` on derived values and
`lsms_library/data_info.yml` under `household_crop_production`,
`plot_features.Area` and `crop_disposition.KgSource`. The source names
are `ReportedArea`, `AreaUnitCode`, `AreaUnit`, `Quantity`, `UnitCode` and
`Unit`. See `Ethiopia/_/CONTENTS.org` under #2436 and the household
questionnaire, Section 12C, Q2 and Q7.

## §4 Invariants

Follow `STANDING.md` §4. Key each row by survey, household, field and crop
line. Leave clusters to `sample()`. Keep the line with no answers, the
42 recorded zeros, both two-crop fields and their repeated whole areas.
See the #2436 ledger and country notes under #853, #2134 and #2457.
Do not borrow land factors across waves or infer sizes from prices or a
catch-all code. The two unit cards independently support 113 as large.

## §5 Reuse decision

Reuse the source labels and roster keys. Extend the existing wave hook
and schemas for 12C. The absence of a holder plot ID, the whole-field
measurement and the separate time period preclude reusing the holder
roster itself. Keep crop and unit codes when checking published factors.
Match the national entries by the normalized unit name too. This selects
one of the country loader's two names for 113. Keep the existing
resolution of the duplicate 74 × 62. The new `KgPerUnit` identifies a
library multiplier and `KgSource` discloses its origin. `KgFactor` on the
holder table has another meaning. Only the written area inference needs
a `Derivation` entry, per the exemption for a per-row source column in
`CLAUDE.md` under derived values.

## §6 Decisions, 2026-12-28

The maintainer extended the original GH #2436 scope. Keep all 25 written
area units. Convert 179 metric and three supported written units, leaving
891 local units and 22 other write-ins without hectares. The 892 lines
counted together in the issue include one entirely blank line. Use 686 metric
and 314 national crop weights. Distinguish the eight additional size
inferences. Preserve all zeros, leave kilograms missing on the 27 without
a scale and retain the four largest reports in each measure. See the
country note under GH #2576 for the sources and counts. The previous
limits “Area write-ins are omitted” and “The national harvest conversion
table belongs to a different module” (GH #2436 ledger) explain why the
extension must be explicit.

### Phase 3 — verification

- `household_crop_production` and the wave, country and canonical schemas
  are OK under §§1–4. The output keeps its key, source answers and input
  labels, including the keyed blank line.
- `derive_written_square_metres`, `inputs_written_square_metres` and
  `household_area_unit_text` are OK under §§2–6. The derivation marks
  exactly the three interpretations, and all 25 original responses are
  retrievable at the household, field and crop line.
- `_household_crop_kg` is OK under §§2–6. The loader uses its own existing
  duplicate rule and code aliases. Metric mass does not depend on whether
  the factor file includes the crop. The evidence in `CONTENTS.org` reports
  the scope of the extension and the effect of the large observations.
- The checks in `tests/test_gh2576_ethiopia_household_units.py` cover
  the source and conversion file, repeated fields, units without factors,
  cache dependency and Country and Feature assembly. The original
  `tests/test_farm_participation.py` keeps its household checks. Its
  synthetic response-only fixture supplies blanks for the new operands.

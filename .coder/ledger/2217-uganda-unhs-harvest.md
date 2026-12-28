# Prior-Art Ledger — Uganda UNHS harvest codes (GH #2217)

Search used git and ripgrep.

## §1 Task

Read the 2005–06 manual's crop, unit and condition answers on AGSEC7A
and 7B in Uganda's household-level `crop_production`. Keep the stated
volume range. The 2026-12-27 decision limits the additions to this round.

## §2 Existing machinery

| Path | Decision |
|---|---|
| Uganda/_/uganda.py, `_harmonized_codes` and `_crop_label_map`, `_harvest_unit_map`, `_harvest_condition_map` | Reuse the existing org reader and extend its dictionaries only in the selected farm harvest. |
| `_harvest_record_keys`, `_harvest_answers`, `_production_observations` | Preserve the crop code, separate harvest and sale states, and source observation on each visit. |
| Uganda/_/categorical_mapping.org, `harvest_conditions` | Keep the shared code list. Add the UNHS supplements under separate names. |
| lsms_library/data_info.yml, `Columns.crop_production.condition` | Add five spellings within the existing family and form grammar, including the vocabulary reused by the sale. |
| transformations.py, `harvest_kg_factors`, `harvest_kg`, `sold_kg_factors`, `_parse_explicit_metric` | Exercise the shipped rules for reports, medians and metric fallback. |
| tests/test_gh2152_uganda_2005_farm_level.py, tests/test_gh2129_uganda_kgfactor.py, tests/test_crop_kg_factor.py | Retain historical checks on the earlier records and pin the newly readable records independently. |

## §3 Definitions

See STANDING §3, Uganda/_/CONTENTS.org “2005-06 harvests on Farm-level rows”,
the 2005–06 Interviewer Manual Annexes 7, 9 and 10 and ledgers
`323-uganda-crop-condition`, `1198-uganda-production-observations` and
`2216-2129-uganda-kgfactor`. Q3d is kilograms per unit. Q4b is the sold
condition. There is no separate sale unit.

## §4 Invariants

See STANDING §4. No inferred crop from a name, no plot join and no
change to a reported measure. The same shared codes are read by UNPS
harvests, uses, plantings, seed rows and repeat detection. The range
in unit 74 cannot supply a metric factor. Preserve the ordinary survey
median where the newly identified unit has enough reports.

## §5 Reuse decision

Keep the farm mapping inside `crop_production_for_wave` and send the
extended maps to the existing harvest and sale decoders. No additional
weight or parsing rule. A synthetic sale and the held farm rows check
the metric fallback. Compare the public old projection using the native
source lines before checking the expanded output.

## §6 Decisions

The 2005–06-only mapping, spelling the volume range in words and allowing
the existing median rule were approved. No permission to extend the
UNHS answers to other waves.

### Phase 3 — verification

- `unhs_2005_crops`, `unhs_2005_units`, `unhs_2005_conditions` and
  `crop_production_for_wave` — OK (§§2–4). The two 2005–06 visits
  provide 64 harvest conditions, 18 sale conditions, 70 unit names
  and one additional crop line. Later production rows are unchanged.
- `crop_condition_vocabulary` — OK (§§2–3). Five names join the
  existing vocabulary without aliases. Country and Feature agree.
- The visit counts and `_before_unhs_supplements` — OK (§§3–5).
  Reversing the labels on just the source lines with these codes and
  excluding the new Curry line reproduces the old table and earlier
  harvest checks.
- `_check_unhs_supplements` — OK (§§4–6). Three survey medians
  add 393 kg across two existing totals. Curry contributes its own
  reported product. The range implies no fixed weight for either side.

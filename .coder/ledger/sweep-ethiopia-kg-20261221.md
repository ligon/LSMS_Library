# Prior-Art Ledger — sweep-ethiopia-kg-20261221 (GH #2124, GH #2194)

> Per-task ledger (copy of `TEMPLATE.md`). Inherits `STANDING.md`; cites
> `CLAUDE.md`, `lsms_library/data_info.yml` and `Ethiopia/_/CONTENTS.org`
> rather than re-copying them. Lane: "Sue (Ethiopia crop-kg owner)". Branch
> `sweep/ethiopia-kg-20261221`, base GitHub development `2772e8a67` (includes
> #2199 and #2198).

**Search tier used:** ripgrep+git floor. The gitnexus MCP server did not
connect (`CONNECTION_CLOSED`); `rg` call-site sweeps stand in for
`gitnexus_impact`, and `git diff --stat` plus the tests for
`gitnexus_detect_changes`.

## §1 Task, restated

Two Ethiopia `crop_production` items, both raised to the next release by the
maintainer (2026-12-21):

- **#2124.** ESS section 9 asks, beside the native harvest quantity and unit, the
  field team's estimate of that harvest in kilograms: `ph_s9q05` in W2/W3
  (`sect9_ph_w2/w3.dta`, Q5, beside `ph_s9q04_a` / `ph_s9q04_b`) and `s9q06` in
  W4/W5 (`sect9_ph_w4/w5.dta`, Q6, beside `s9q05a` / `s9q05b`). Serve it on the
  same production observation (`production_obs`, the #1461 repeat rule) beside
  `Quantity`, `u` and the kg factor `harvest_kg` applies, with the wave and the
  source question visible. It never enters `Quantity_kg` or any kilogram rung.
- **#2194.** In W2 (2013-14), section 9 carries `ph_s9q04_b_cf`, "Conversion
  factor unit code (for merging with Crop_CF_Wave2)", on harvests whose reported
  unit is Other (Specify). Preserve the code with its label, and offer the
  candidate national Crop_CF factor where (original crop code, that unit code)
  matches a positive factor under the shipped-factor screen, with provenance.
  The reported unit and quantity stay; the candidate factor enters no ladder
  without a ruling; missing keys stay missing; a sale keeps its own unit. Check
  the other waves for an analogous code.

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `crop_production_for_wave` | `Ethiopia/_/ethiopia.py` | one wave's `crop_production` from §9 (+§4, §11, §12): repeat rule, `production_obs`, `u` decode, sale attachment, filters | `tests/test_ethiopia_crop_production_*.py` (synthetic builder pattern in `..._observations.py`) | extend: carry the §9 estimate and the W2 auxiliary code |
| `_clean_unit_label` | `Ethiopia/_/ethiopia.py` | §9/§11 unit label -> canonical `u` (prefix strip, mojibake, sizes, synonyms incl. W2 `Kurbet` -> Quintal) | via the crop tests | reuse for the auxiliary label |
| `_crop_cf_table`, `crop_conversion_factors`, `CROP_CF_FILES` | `Ethiopia/_/ethiopia.py` | read the WB Crop_CF files, decode crop and unit, national or regional factor; analyst-callable, never stored (GH #852) | `tests/test_ethiopia_shipped_factors.py` | reuse for the #2194 candidate |
| `_eth_crop_label_map_for_wave` | `Ethiopia/_/ethiopia.py` | wave-specific crop decode (GH #1252: W2 codes 9, 19 mean ROMAN, CACTUS) | `test_ethiopia_crop_codes_1252_wave_meaning.py` | reuse |
| `harvest_kg_factors` / `harvest_kg` | `lsms_library/transformations.py` | the kg ladder: `survey_kg` (`Quantity_kg`), reported, shipped, metric, inferred | `tests/test_harvest_kg*.py`, `test_ethiopia_shipped_factors.py` | unchanged; the new columns must not reach it |
| `_screen_reported_factors` | `lsms_library/transformations.py` | the factor screen (kg unit within tolerance of 1; above `KG_FACTOR_MAX`; year-like), also applied to the shipped layer against the row's unit | harvest-kg tests | reuse for the #2194 candidate |
| `quantity_audit._SCREENED_COLUMNS` / `_NEAR_ZERO_COLUMNS`, `audit_quantities` | `lsms_library/quantity_audit.py` | Site Q, both tails, on `crop_production` `Quantity`, `Quantity_kg`, sales | `tests/test_quantity_audit*.py` | measured for the estimate; registry unchanged unless ruled (§6) |
| `Columns: crop_production` | `lsms_library/data_info.yml` | `Quantity_kg` (enters the ladder first), `KgFactor` ("REPORTED, NEVER CONSTRUCTED ... NOR A SHIPPED CONVERSION TABLE"), `cycle_area_native` (served as recorded, no Site Q) | `tests/test_schema_consistency.py` | extend with the new optional columns |

## §3 Definitions & conventions in force

- `Quantity_kg` is "Harvest kilograms for this line"; `harvest_kg` reads it
  first (`KgFactorSource == 'survey_kg'`, ruling @ligon 2026-11-04, GH #1436)
  (`data_info.yml`, `Columns: crop_production: Quantity_kg`). So a column the
  ladder must not read cannot be `Quantity_kg`.
- A shipped conversion table is applied at read time and never written to
  `crop_production` (`data_info.yml` `KgFactor` note; `Ethiopia/_/data_scheme.yml`
  `crop_production` comment: "baking them in would hide the de-duplication rule
  and the national-vs-region decision inside a parquet"; CONTENTS "Crop-side WB
  conversion factors", GH #852).
- `production_obs`: `reported:crop_code:<n>` in W1-W3, `reported:crop_id:<n>` in
  W4/W5; Farm-level sale rows `reported:<s11|s12>:<holder>:<code>` (GH #1457);
  W1 §12 Q3 rows `reported:s12:...` (GH #1570) (CONTENTS "production_obs and §9
  repeat records (GH #1461, 2026-11-04)").
- Quintal is 100 kg (`categorical_mapping/u.org`, GH #931).

## §4 Invariants & assumptions — and the idiosyncrasy behind each

- *#2124.* The estimate question is renumbered: W2/W3 Q5 `ph_s9q05`, W4/W5 Q6
  `s9q06`, whose label keeps the W2/W3 wording ("GIVEN IN Q4"); W3's label omits
  the unit; the W4 form conditions it on a nonstandard Q5 unit. W1 has no such
  field: its §9 asks the harvest directly in kilos (`ph_s9q12_a`). None carries a
  value label (CONTENTS 2026-12-18 entry, GH #2124).
- *#2124.* `sect9_ph_w2` ships 605 whole-record repeats, dropped before anything
  is projected (GH #1461); W4/W5 keep two `crop_id` lines of one code as two
  lines. A Farm-level sale row and a W1 §12 Q3 row are not §9 lines and have no
  §9 estimate.
- *#2194.* `ph_s9q04_b_cf`'s 30 code-label pairs equal `Crop_CF_Wave2.unit_cd`
  (CONTENTS 2026-11-10, GH #824 note); `ph_s9q04_b_other` is a 40-character
  write-in (not served). W2's crop codes 9 and 19 mean ROMAN and CACTUS (GH
  #1252), so the crop join is on W2's own codes. KALE and SPINACH fold onto
  Leafy Greens (GH #2133), which is why the join is on the original code.
- Editing `ethiopia.py`, a wave script or `data_scheme.yml` re-warms every
  Ethiopia table (CONTENTS, GH #1461 cache note).

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| §9 kg estimate | new optional column(s) on `crop_production` | at the §9 line grain; `Quantity_kg` would enter the ladder (§3) |
| W2 auxiliary unit code and label | new optional columns, reported | a survey field on the §9 record |
| candidate Crop_CF factor | reuse `_crop_cf_table` + `_screen_reported_factors`, at read time | a shipped factor is never stored (§3) |

## §6 Open questions for the human

(Filled after the base measurement.)

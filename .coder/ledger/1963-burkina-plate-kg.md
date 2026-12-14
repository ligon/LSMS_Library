# Prior-Art Ledger — #1963 Burkina Faso crop unit 3

**Search tier used** — ripgrep + git at `41b106c9f`. Inherits `STANDING.md`.

## §1 Task, restated

Implement @ligon's 2026-12-13 decision on #1963. For 2018-19 and 2021-22
`Burkina_Faso.crop_production`, derive missing harvest and sale kilogram
totals on unit code 3 from 2014 EMC crop medians. Include a finished harvest
reconstructed from one-unit dispositions. Register the derivation, preserve
reported kilograms and use the existing `survey_kg` rung.

## §2 Existing machinery

Paths starting with a year or `_/` are relative to `lsms_library/countries/Burkina_Faso/`.

| Symbol | Path and line at base | Purpose | Tests | Action |
| --- | --- | --- | --- | --- |
| `adapt_emc_crops`, `_emc_crop_reads` | `2014/_/mapping.py:755,831` | Y09A/B/C, quantity, unit, stated kg per unit | `test_gh824_burkina_2014_crop_production.py` | Recheck medians against source, preserve served 2014 |
| `_finish_crop_production` | `2018-19/_/crop_production.py:93` | One line holds separate harvest and sold quantities and units | `test_gh824_burkina_unit_sold.py` | Extend after unit fold |
| `derive_survey_kg_estimate`, `derive_sold_kg_estimate` | `2021-22/_/mapping.py:623,631`, `_/derivations.yml:807,850` | Retain eligible stated totals, with source-specific sentinel treatment | `test_burkina_faso_2021_crop_kg.py` | Preserve priority and distinct keys |
| `_raw_crop_frames`, `inputs_harvest_from_dispositions` | `2021-22/_/mapping.py:895,983` | Code-based matching, unit fold, reconstruction at single-line or Farm-level grain | `test_burkina_faso_2021_crop_production.py` | Reuse for trace |
| `_stamp`, `union_keys` | `2021-22/_/crop_production.py:119`, `lsms_library/derivations.py:188` | Compose per-row provenance without losing other derivations | `test_derivations.py` | Reuse |
| `harvest_kg_factors`, `harvest_kg`, `yield_kg`, `median_price_valuation` | `lsms_library/transformations.py:5476,5957,6363,9426` | Prefer positive Quantity_kg. Sale kg are explicit opt-in for valuation | Transformation tests | Reuse unchanged |
| Country-specific kg conversion | `lsms_library/countries/Nigeria/_/nigeria.py:4274–4400` | Finite quantity times a local rate, with an input trace | Nigeria crop tests | Precedent only |
| Operational leaf pins | `_/data_scheme.yml:10–11`, `_/Makefile` | Bind reviewed leaf scripts by SHA-256 | `test_gh1742_burkina_leaf_pins.py` | Review and renew two changed scripts |

## §3 Definitions & conventions in force

- `STANDING.md` §§3–4, `AGENTS.md` §Derived values, `SkunkWorks/derived_values.org` §What the corpus already does.
- `lsms_library/data_info.yml:1640,1704`, `_/data_scheme.yml:231–313` and
  `_/derivations.yml:807,850`. #1963 extends the prior recorded-only scope.
- `_/CONTENTS.org` §§#1723 (code 3 unit identity), #1722 (survey kg), #824
  (2014 EMC crop lines), #1755 (R20 b), R34 (2021-22 Panel).
- #1963 ruling dated 2026-12-13 and `rulings2/bf_probe4.py`, `bf_probe6.py`.

## §4 Invariants & assumptions

- Per `STANDING.md` §4. #1723 folds three own-wave spellings of crop code 3
  into `Plat yorouba`. Exclude food and inputs, sacks and tine.
- 2018-19 s16cq16c is the **sold state**. In 2021-22 Panel the same
  name is a harvest total. A positive reported total always wins in its own
  role. Preserve #1722's treatment of zeros and s16d's 9999 sentinel.
- Retain 2021-22's line placement and all pre-existing keys. Convert only
  a harvest the existing disposition rule actually supplies. No mixed-unit
  or partial sum. No reallocation of Farm-level quantities to plots.
- EMC Y09C sometimes records totals. R20 b flagged 87 high plate factors
  passing the reported-factor screen and 3 high factors refused by it.
  Use crop medians on positive Y09A and Y09C plate records (n ≥ 30),
  otherwise 3 kg. No match on harvest state. The 2021-22 sale total
  s16dq05c is validation evidence only. Both rounds report stated masses.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Harvest and sale amounts, units, stated kg and row placement | Reuse | Existing builders retain each role and enforce conservation |
| 2014 crop-specific plate rate | New local rule | #1963 selects historical medians. Neither a mass attached to the label nor a factor reported by the later-wave respondent |
| Missing kg totals and row provenance | Extend | One registered transformation shared between the two EHCVM scripts after direct answers and placement, with recoverable source inputs |
| Harvest and yield in kg | Reuse | Existing transformations already consume Quantity_kg before later conversions |

## §6 Open questions for the human

None. #1963 decides factor, scope and disclosures. #1976 remains separate.

---
### Phase 3 — verification

- `EMC_PLATE_KG`, `_plate_rates`, `derive_emc_plate_kg` — OK (§§3–5).
  Recovered the ten supported medians from 4,476 EMC records. Independently
  reproduced 91.6% within a factor of two on 359 sales (median absolute log
  error zero). These are frozen estimates, with no extra survey read at build.
- `check_plate_codes`, `add_emc_plate_kg`, both EHCVM leaf scripts — OK
  (§§2–5). The raw code and folded label must agree. The new operation runs
  after placement and the #1722 conservation checks. Both relative Make
  recipes still execute only the wave script on its own literal inputs.
  Renewed both SHA-256 pins. No change to reported factors, 2014 or any
  original kg, including all 108 recorded harvest and 1,533 sale totals.
- `_plate_inputs_2018`, `plate_inputs`, `inputs_emc_plate_kg`,
  `_place_crop_records`, `_crop_disposition_totals` — OK (§§2–5). Reuse the
  #1722 masks and #1437 placement, code join and sum. Input grain adds
  `role` so a sale and a harvest sharing a key are independently recoverable.
  3,986 inputs for 3,410 keyed rows. The first test identified 173 empty-key
  inputs from assigning a full Series to an empty selection. Assigning before
  filtering removed them. No served value depended on this input trace.
- `_/derivations.yml`, `_/data_scheme.yml`, `_/CONTENTS.org` and tests — OK
  (§§2–5). The 2018-19 sale discrepancy is recorded under #824's existing
  unit rule. Ten plate estimates exceed their corresponding kg harvest
  (47,650 kg sold against 17,535 kg harvested). No raw answer is revised.
- Consumers — OK (§§2, 5). Cold Country and Feature comparisons against
  `41b106c9f` retained the 56,580 indices, columns, dtypes and all other
  values. Only 1,968 and 1,231 harvest rows move from `none` to `survey_kg`
  (+223,933.75 and +156,994.75 kg). Sale coverage adds 783 and 4 totals
  (+121,225 and +270 kg). Yield coverage grows by 1,719 and 921 plots.
- Focused checks — OK (§§2–5). 113 tests passed at base. 130 passed with
  the new tests and `test_derivations.py::TestRegistry`. Fresh-process warm
  reads exactly matched cold Country, Feature and derivation inputs. The two
  wave-specific traces matched the corresponding 2,751 and 1,235 combined
  inputs. The #824 checks still find 546 unit disagreements on 5,347 priced
  rows. No shared transformation or cache code changed.

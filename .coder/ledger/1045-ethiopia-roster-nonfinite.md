# Prior-Art Ledger — #1045 Ethiopia roster nonfinite operands

**Search tier used:** git + ripgrep floor.

## §1 Task, restated

Keep the declared 2011-12, 2013-14 and 2015-16 Ethiopia Wave roster
formatters from aborting when one scalar age or live DOB operand is infinite.
Use their existing invalid/missing branches. This is not a new DOB policy,
date parser, product schema, or inference about any survey observation.

## §2 Existing machinery

| Symbol | Location | Existing role | Verification | Decision |
| --- | --- | --- | --- | --- |
| `_coerce_int`, `age_components`, `run_household_roster` | Ethiopia `_/_age_helpers.py` | Bounds and years-before-months fallback for ESS1 and ESS3, shared reported-age/day input checks for ESS2 | Generated Wave routes | Extend existing scalar exception boundary |
| `Age` and `household_roster` | Ethiopia `2013-14/_/mapping.py` | Use converted Ethiopian-calendar DOB with synthetic July 1, 2013 clock, otherwise corrected age, years or months | Generated Wave route and existing age tests | Extend only raw DOB month and year refusal |
| `parse_ethiopian_month`, `disambiguate_two_digit_eth_year` and `ethiopian_to_gregorian` | `lsms_library/calendars.py` | Existing calendar and century rules | `test_ethiopian_calendar.py` | Reuse, unchanged |
| `age_handler` | `lsms_library/local_tools.py` | Existing scalar DOB/reported-age rules used by ESS2 | `test_gh1045_parse_datetime.py` and generated Wave | Reuse, unchanged |
| `Country._table_cache_hash` and `Wave._input_hash` | `lsms_library/country.py` | Version local helper contents, including dynamically loaded `_/*.py` | Existing `test_local_helper_module_body_is_versioned` and isolated Ethiopia probes | Reuse, verify both tiers |

## §3 Definitions and conventions in force

- Canonical `household_roster` schema and IO rules per `STANDING.md` §3/§4 and
  `lsms_library/data_info.yml`.
- Ethiopia `_/CONTENTS.org` under "Household id emitted as i" specifies
  `household_id` for ESS1 and `household_id2` for ESS2/ESS3. No rekey or row
  admission change.
- The binding in each `_/data_info.yml` (under the wave's `_/` directory) is
  authoritative about operands. ESS1/ESS3 use reported years and months.
  ESS2 uses Ethiopian DOB conversion and corrected/reported fallbacks; its
  nominal midyear reference decision remains open
  (`1045-ethiopia-w2-age-reference.md`).
- `1045-calendar-inventory.org` §5 records that ESS3's unbound DOB triplet
  mixes an Ethiopian year with Gregorian month text, despite a conflicting
  dated description in the shared helper. The actual ESS3 Wave mapping and
  YAML use only reported age. Do not import the unused DOB fields.

## §4 Invariants and assumptions

- Preserve every finite conversion, including truncation of otherwise
  accepted numeric fractions, printed month names and Pagume handling.
- Stage test inputs only at the sanctioned loader boundary per `STANDING.md`
  §4. No actual survey read, acquisition, or shared cache.
- Do not replace the calendar utilities, infer an interview clock, or change
  the ordering of the existing fallbacks.

## §5 Reuse decision

Reuse all age, date, and cache rules. Extend only the caller's handling of
arithmetic overflow from a scalar conversion. Do not alter dormant English
month or Gregorian year primitives.

## §6 Open questions for the human

None for the scoped overflow correction. The existing ESS2 nominal clock
and broader Phase 4 date/derivation work remain separate.

## Verification

- OK (§2–§5): ten generated Wave inputs exposed the exact original overflow.
  All now take the existing missing/invalid path without changing native ID
  binding, finite truncation, an actual fractional ESS2 DOB result under its
  nominal date, corrected-age order, or immediate warm Wave reads.
- OK (§2, §4): the established calendar and strict Niger interview-date
  controls pass without any change to shared calendar or date machinery.
- OK (§2, §4): changing only the helper file moves the expected Country and
  Wave build keys under existing dynamic module hashing. The coarse rule
  also moves the checked Ethiopia `sample` and `crop_production` keys;
  all checked Niger keys are unchanged. No cache rebuild was requested or
  measured by the metadata probe.

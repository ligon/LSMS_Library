# GhanaLSS fertilizer and nitrogen coverage (#1108)

Git and ripgrep on development `479078593`. GitNexus was unavailable.
Paths below are under `lsms_library/` unless indicated.

## §1 Task

Establish what Section 9D records in 1987-88 and 1988-89 and how much
of that evidence reaches `nitrogen_kg`. Leave the share decision open.
The audit has no callers in the build, Country or Feature paths.

## §2 Existing machinery

| Existing code | Use | Prior tests in `tests/` |
| --- | --- | --- |
| `paths.countries_root`, `local_tools.py:2506,3692` | Read the survey through `get_dataframe` and resolve the Section 9 dictionaries | `test_dat_dct_reader.py`, `test_categorical_mapping_value_required.py` |
| `country.py:5874,6538`, `categorical_mapping/u.org:37` | Apply the Country label mapping, including Kilogram to Kg | `test_gh1288_categorical_generation.py` and the #1108 source check |
| `countries/GhanaLSS/{1987-88,1988-89}/_/plot_inputs.py:65-109,160-185` | Named crop blocks, separate quantities, units and payments, duplicate reduction | `test_1119_ghanalss_plot_inputs.py` |
| `country.py:5096,6385,9474`, `local_tools.py:4888,5215` | Country supplies the served table, panel IDs and cluster join | `test_panel_id_collisions.py`, `test_gh1008_ghanalss_null_keys.py` |
| `transformations.py:6956,9210,9290,9424,9597` | Declared unit factors, label matching, warning and omission accounting | `test_gh1093_declared_unit_consumers.py`, `test_867_nitrogen_content.py`, `test_gh2449_farm_level_purchase_partial_plots.py` |

## §3 Definitions

Inherit `STANDING.md` §3, `CLAUDE.md` (Canonical Schema) and
`data_info.yml:277,4193`. GhanaLSS `_/CONTENTS.org` (Section 9, Part D)
says “The labels are CATEGORIES, not products.” The same paragraph's
“Every other country names the chemical” has an exception in Uganda's
classes (`transformations.py:8881-8897`). The GhanaLSS `_/data_scheme.yml:443-465`
defines 12-month costs and leaves purchase status unspecified. See #1119
in the country notes for the structural farm and crop markers.

## §4 Invariants

Inherit `STANDING.md` §4. Use the two Country waves together. Count a farm
once per household and wave. Keep omitted and nil lines separate in the
analysis (`transformations.py:9461-9516`). Empty results mean no estimate.
Release no keys, examples, unit-level observations, sparse cells or
complementary totals that would reveal them. Use the counts-only approach
of `bench/feature_audit/README.md:197-205`.

For this diagnostic I chose a minimum of 30 household-waves in each
disjoint input group, including the residual. A small nonzero gap
between the two household-wave counts also withholds the report.
These are local release checks. Avoid unit-level outputs, payment
totals, alternate share or density scenarios and small nil-line counts
even when the overall sample is large.

## §5 Reuse

Reuse §2 for I/O, identity, weights per unit and the actual nitrogen
result. New checks compare source evidence with the served category and
release selected aggregates. The transform alone has no source checks,
names omitted households and cannot establish product composition.
The Senegal scenario comparison (`_senegal_2021_sac_gros_audit.py:734`,
`tests/test_gh2485_senegal_2021_sac_gros.py`) needs sack assumptions
and plot areas outside this task.

## §6 Open decision

Should the maintainer document a separate, warned refusal for generic
fertilizer, or adopt a cited Ghana-specific assumption? Any mass rules
also require independent evidence. No such decision appears in #1108.

## Phase 3 — verification

- `_check_source` is OK against §§2–4. Both files match their Country
  fertilizer lines after the panel walk and preferred labels. The check
  includes source clusters and excludes unnamed crops under #1119.
- `_summary` and `audit` are OK against §§2–5. A second search found
  no other GhanaLSS source comparison. The actual transform reports
  no estimate. Only the mass coverage check disables the volume proxy.
- Tests are OK against §4. The new file and #1966 passed 17 tests with
  the held case skipped. That case passed separately on private data.
  The documented invocation gave `unavailable` in a fresh interpreter.
  An in-memory check found no overlap in invented household IDs, unit
  codes or nonzero numeric examples with the two fertilizer files.

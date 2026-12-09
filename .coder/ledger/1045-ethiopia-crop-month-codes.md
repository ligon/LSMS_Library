# GH #1045 Ethiopia crop month code integrity

## §1 Restated task

Make an unrecognized month operand a missing mapped month, rather than
aborting Ethiopia's crop producer during a nullable-integer conversion.
This is a calendar component guard, not a new harvest date or window.

## §2 Existing machinery (ripgrep + git floor)

- Ethiopia/_/ethiopia.py::_greg_month owns the _ETH_MONTH_TO_GREG
  mapping and the Int64 output. Only crop_production_for_wave calls
  it, on the reported harvest and planting month columns.
- The already recorded lossy 1/13-to-September relabel in
  .coder/ledger/1045-calendar-inventory.org is the mapping authority.
- Reuse crop_production_for_wave and its generated fixture convention
  from tests/test_ethiopia_crop_production_1256_permanent_window.py.
  Reuse canonical schema and cache invariants from STANDING.md §§3–4.
- Ethiopia/_/CONTENTS.org records §4 planting line ambiguity for repeated
  codes. This repair does not choose a different source line or join key.

## §3 Definitions and conventions in force

A label recode of the discrete local 1–13 integer month codes is not a
civil-day conversion. 1 and 13 both yield 9. No code 0 or 14 in the map.
The mapped columns stay nullable Int64 and the source index is preserved.

## §4 Invariants

No change to harvest or planting identity, rows, crop states, amounts,
keys, units, Section 12, window attribution or survey policy. Finite
whole and numeric-string representations previously accepted by the
dictionary remain accepted. Use invented inputs only. The existing
country-module fingerprint dependency must carry this change.

## §5 Reuse decision

Extend the existing pd.to_numeric + dictionary lookup by applying the
map before narrowing the output. The dictionary already selects valid
discrete codes, so no parallel month registry, forced rounding or
independent conversion rule is warranted.

## §6 Open questions

No policy decision is needed to leave invalid month codes missing.
Fielded month incidence and repeated-line ownership remain unmeasured.

# Field checks on food quantities and last purchases (#1983)

2026-12-16. Git and ripgrep at ad9d5450c. GitNexus unavailable.

## §1 Scope

Test the repeated-nine screen against Benin, Burkina Faso and EthiopiaRHS.
Trace each candidate from its stored representation through the returned
food tables. Distinguish an ambiguous answer from a documented missing code.

## §2 Existing machinery

| Location | Reuse | Tests |
|---|---|---|
| `bench/sentinel_audit/signals.py` L36–78, `readers.py` L42 | Exact precision-aware screen and original label metadata | `test_native_sentinel_audit.py` |
| `lsms_library/ehcvm.py` L598–727 | Matched last-purchase unit value and seven-day net quantity | `test_ehcvm_7day.py` |
| `EthiopiaRHS/_/ethiopiarhs.py` L119, L202, L308 | Source-specific measurements and double-punch filter | `test_ethiopiarhs_double_punch.py`, `test_ethiopiarhs_units_1044.py` |
| `lsms_library/country.py` L3545, L4215, L11162 and `feature.py` L818, L918 | Wave, derivation inputs, derived tables and named-index alignment | `test_feature_canonical_index.py`, `test_ehcvm_7day.py` |
| `lsms_library/transformations.py` L3527, L3923, L4098, L4246 | Valuation, expenditures, quantities, prices | `test_food_expenditures_basis.py`, `test_median_price_valuation.py`, `test_quantity_kg.py` |

## §3 Definitions

Use STANDING.md §§3–4, CLAUDE.md “Derived Tables” and
`lsms_library/data_info.yml` L107–118, L252. The EHCVM last purchase and
the seven-day consumption have different reference periods (#876).
`EthiopiaRHS/1997/_/data_info.yml` L58–81 binds the own-production quantity
separately. Only the purchased leg has an expenditure in this instrument.

## §4 Invariants

Use verified offline sources and separate caches. Keep native fields
intact. Count each Burkina Faso component separately (#1276). Respect
Benin's two unit dictionaries and the size-sensitive comparison
(`Benin/_/CONTENTS.org` L867–891). Check for repeated lines before
counting the corresponding public keys (#323). Report only aggregates.

## §5 Reuse

Use the inventory, the country hooks and the public tables above.
Probe how each flagged field enters existing estimates. No new rule
or output transform is needed for the evidence check.

## §6 Open decisions

A match alone cannot settle a field's coding. Keep ambiguous values
and document the evidence needed to classify them.

### Phase 3 — verification

- Benin notes — OK (§§2–4, 6). The restricted product comparison
  qualifies the existing keyspace caveat. Matched annual purchases,
  own production and gifts support retaining 9.999. The earlier bill
  remains unpriced (#2066).
- Burkina Faso finding — OK (§§2–6). The paired annual omissions led
  to the separate, scoped change in `2054-burkina-panel-amount.md`.
- EthiopiaRHS notes — OK (§§2–4, 6). The 1997 own-production quantity
  survives the double-entry check. A price equivalent cannot validate
  that quantity (#2067). A separate audit of the association/household
  key in the two aggregate rounds found a functioning key component
  across seven inputs. See `EthiopiaRHS/_/ethiopiarhs.py` L82–110.
- The three country checks used the native and labeled reads, Wave
  acquisition rows, Country and Feature. No common numeric rule follows.

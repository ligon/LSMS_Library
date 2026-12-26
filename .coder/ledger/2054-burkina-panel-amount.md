# Burkina Faso panel last-purchase amount (#2054)

2026-12-16. Git and ripgrep at 9dfccf785. GitNexus unavailable.
See also [the screening ledger](1983-food-nine-candidates.md).

## §1 Scope

Keep the #876 purchased quantity when the 2021–22 panel source places
9,999 in `s07bq08`. Exclude this input when deriving seven-day expenditure.
Keep the original answers accessible.

## §2 Existing machinery

| Location | Reuse | Tests |
|---|---|---|
| `Burkina_Faso/2021-22/_/data_info.yml` L348–408, `_/mapping.py` L71–164 | Split the panel and cross-section, preserve the positional guard and compare mirror results before applying a panel-specific rule | `test_gh1276_burkina_cs_food_acquired.py` |
| `lsms_library/ehcvm.py` L598–727, L1310–1369 | Construct the value from eligible source answers and carry weighed units | `test_ehcvm_7day.py`, `test_ehcvm_unit_weights.py` |
| `lsms_library/build_transforms.py` L102–141 | Positive purchased quantity survives an unknown expenditure | `test_quantity_kg.py` |
| `Senegal/2018-19/_/mapping.py` L137–181 | Prior field rule with an unmodified position check and a separate country treatment | `test_gh1707_served_corrections.py` and #1519 |
| `lsms_library/transformations.py` L3527, L3923, L4246 | Exclude unavailable values from donor pools, totals and unit values | `test_food_expenditures_basis.py`, `test_median_price_valuation.py` |

## §3 Definitions

STANDING.md §§3–4, CLAUDE.md “Derived Tables” and
`lsms_library/data_info.yml` L107–118, L252 apply. Keep section 7B’s
last bill and seven-day estimate distinct. The #2054 evidence pertains
to one amount field, component and round. The annual file cannot tell us
a respondent’s reason or a replacement amount.

## §4 Invariants

Keep the two #1276 checks on the original section 7B rows. Keep the
#1452 survey weights, sizes and derivation keys unchanged. Never collapse
a duplicate acquisition to apply a source-field rule. Keep the original
records available via `derivation_inputs`.

## §5 Reuse decision

Add an exact panel-only exclusion. Reuse the seven-day hook to derive the
expenditure before any aggregation. Check that the monetary column still
corresponds to the same rows, including repeated keys. Preserve all other
columns from the weight-checked result.

## §6 Open questions

The precise type of nonresponse is unknown. The #1965 label mismatch
is a separate question.

### Phase 3 — verification

- `_panel_expenditure` — OK (§§2, 4–5). Only an exact panel bill
  triggers a replay. The shared seven-day hook still performs the
  calculation. Synthetic controls cover nearby floats, zero, a missing
  answer, repeated keys, a genuine derived 9,999 and the other component.
- `food_acquired` — OK (§§2–5). Both weight checks see original answers.
  The native reader still has two markers. On the 2021–22 Wave, the same
  221,910 rows and all other fields compare exactly. The two formerly
  positive estimates now have missing expenditures.
- Derivation rule and tests — OK (§§3–6). Annual purchases distinguish
  the two omissions at native product grain. Both public cash and
  median-priced totals lose 4,799.52 XOF without replacing a purchase.
  The country notes record the separate downstream conversion check.

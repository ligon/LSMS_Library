# Uganda food acquisition units (GH #1990)

2026-12-16 UTC. The diagnosis used `ade1c0a45`. The integration parent
`647d52e93` includes the purchase quote correction in #2014 and the sugar
diagnostic in #1991. Search used git and ripgrep. GitNexus was unavailable.

## §1 Task

Restore purchases, own production and gifts omitted by the Uganda food unit
lookup in 2018-19 and 2019-20. Preserve the original quantities, money and
source distinctions. Measure the consequences for downstream food tables.

## §2 Existing machinery

Paths below are relative to `lsms_library/` and `countries/Uganda/` where clear.

| Symbol or input | Role | Coverage |
|---|---|---|
| `2018-19/_/food_acquired.py:12`, `2019-20/_/food_acquired.py:9` | Read one CEB03C unit for all legs of the item | `test_gh1990_uganda_food_units.py` and native comparison |
| `_/categorical_mapping.org:429–435`, `_/uganda.py:1044,1127` | Decode Code to Preferred Label before filtering, using `country._augment_numeric_code_keys` | `test_962_unit_sentinel.py` includes a deliberately incomplete catalog |
| `_/uganda.py:1155,1209` | Combine home and away purchases, split by source, classify missing units and aggregate duplicates | `test_962_unit_sentinel.py`, `test_uganda_food_purchase_quotes.py` |
| `_/food_acquired.py:23`, `country.py:11162` | Compile eight waves, apply the ID walk once and expose runtime derivatives | `test_gh1287_uganda_food_compiler.py` |
| `transformations.py:1781,2698,4101,4249,4838` | Explicit metric parser, kg inference, units, prices and sentinel mask | `test_food_kg_inference.py`, `test_962_unit_sentinel.py` |
| `transformations.py:3527,3926` | Optional valuation and recorded expenditures | `test_own_production_valuation.py`, GH #1984 for unresolved units |
| `country.py:3968,11351`, `transformations.py:3147` | Declared `(item, unit)` cells keep direct weights and decline price-based kg | `test_gh1042_missing_unit_spellings.py` |
| `_/nutrition.py:60` | Read kg quantities and multiply by item nutrient densities | `test_uganda_invariance.py`, private comparison |
| `tests/test_gh1509_data_pins.py:46` | Check the unweighted sum of Energy across all eight rounds against a fixed total | `test_nutrition_energy_total` |
| `tests/test_uganda_invariance.py:82,297`, `scripts/check_uganda_invariance.py:18` | Exact per-field comparison, with a finite list of measured nutrition hashes | `test_uganda_invariance_hash_variants.py`, `test_gh1480_uganda_invariance_coverage.py` |

## §3 Definitions

Use `STANDING.md` §3, `CLAUDE.md` “Derived Tables” and `data_info.yml` for the
canonical schema. Uganda `_/CONTENTS.org` under “Recorded labels and accepted
residuals” distinguishes “a source with a reported quantity” from
currency-only `Value`. CEB07 and CEB09 are home and away purchases, CEB11
own production and CEB013 in-kind. #2014 takes the median of available
purchase quotes CEB14a and CEB14b. CEB15 supplies the farmgate price.
The seven-day values are UGX. A source size in ml specifies volume only.

## §4 Invariants

Inherit `STANDING.md` §4. All eight Uganda food scripts use this catalog.
Only two released CEB03C columns supply the new codes. The released labels
support three chicken sizes and three sachet volumes. Code 999 has no
verified unit label. A numeric string receives price-ratio kg inference
under the units skill, so use the existing `Unknown` convention for this
unresolved code per #1990. This leaves the original code in native data
and the catalog. Do not infer its physical size, conflate item code 129
with unit code 129, or recode the other accepted residuals from #962.

The released whole-chicken labels describe size only. Without a declaration,
the `unit` fallback on `678b94e8d` produces 2.50 kg for small, 5.00 for
medium and 3.58 for big on 744 source rows. This reverses the last two
sizes. No weight or applicable conversion is supplied in these food records
or the tracked Uganda conversion tables.

## §5 Reuse decision

Extend the country unit table using native label evidence. Reuse the decoder,
canonicalizer, estimators, weight-independent expenditure path and FCT
consumer. Add tests because the previous catalog tests cover different codes.
Keep the guard against arbitrary unmapped inputs. Check recovered quantities,
payments by source, factor provenance, coverage and cross-wave changes
against the #2014 parent.

Use #1042's `no_kg_factor.yml` for the twelve newly restored whole-chicken
cells only. Test the exclusion under active price inference with direct
kilograms and other units as controls. Keep native quantities and payments.
The declaration is read at query time. The country catalog in this change
invalidates release caches, including Uganda nutrition.

On 2026-12-16 the maintainer approved withholding inferred whole-bird
weights, retaining the existing oil convention and updating the four
measured references. Follow the #967 and #1509 precedent in
`_/CONTENTS.org` and `b29c67e29`. Replace only the shapes and exact hashes
of the two recent wave and country acquisition files and the two exact
nutrition hashes. The independent test constants move with the latter.
For the separate Energy sum check, retain the #1509 constant and add
the measured oil increment of 62.89 kg × 8,840 kcal/kg. Keep its existing
relative tolerance, the structural assertions and all other references.

## §6 Open questions

The meaning of CEB03C 999 remains open under #1983. No additional interpretation
is needed to retain money. The common #1984 change governs optional imputation
from unresolved units. A stated oil volume supplies no density. With
`volume_as_mass=False`, the ordinary kilogram ladder can still infer
price-based factors. The IU view reports the sachets in litres. #2090
records the 165.73 kg inferred under the volume opt-out. #2089 covers a
separate cache risk if a later revision changes only the exclusions.

## §7 Combined measurements and coverage

An independent rebuild on each processor setting matched every one of
the 53 registered outputs and all 265 required fields against the
appropriate references. Running each of the four cold builds against
the other catalog correctly rejected all four changed files. The restored
744 whole-bird rows record 858 birds. The oil conversion explains all
442 energy differences. The other 14 nutrient columns are unchanged.
On both kernels the Energy sum moves from 2,065,011,048.4727514 to
2,065,566,996.0727513 kcal. This check covers the same nutrition table
among the four changed baseline entries.

Comparing the two unit catalogs with the #2014 quote fix in place
recovers 681 purchases for UGX 4,083,300. Across all sources it adds
1,265 reported values totalling UGX 13,558,130. Previously served
amounts and their valuation sources agree exactly.

A fresh readiness check of all 32 Uganda food cells changed only seven
row counts. Acquisitions and the default quantity view each gained 431
rows in 2018–19 and 834 in 2019–20. Expenditures gained 117 and 564.
Default prices gained 443 rows in 2019–20. All tiers are unchanged.
The 78 acquisitions with an unresolved unit remain in `food_acquired`.
The explicit native-unit quantity view counts those omissions under
#1068.

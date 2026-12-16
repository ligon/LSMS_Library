# Uganda food acquisition units (GH #1990)

2026-12-16 UTC. Base `ade1c0a45fb359f7b10f20d726ffbd9a7e1aac6e`.
Search used git and ripgrep. GitNexus was unavailable.

## §1 Task

Restore purchases, own production and gifts omitted by the Uganda food unit
lookup in 2018-19 and 2019-20. Preserve the original quantities, money and
source distinctions. Measure the consequences for downstream food tables.

## §2 Existing machinery

Paths below are relative to `lsms_library/` and `countries/Uganda/` where clear.

| Symbol or input | Role | Coverage |
|---|---|---|
| `2018-19/_/food_acquired.py:12`, `2019-20/_/food_acquired.py:9` | Read one CEB03C unit for all legs of the item | New synthetic check plus native comparison |
| `_/categorical_mapping.org:279`, `_/uganda.py:1044,1127` | Decode Code to Preferred Label before filtering, using `country._augment_numeric_code_keys` | `test_962_unit_sentinel.py` includes a deliberately incomplete catalog |
| `_/uganda.py:1206`, `build_transforms.py:144` | Combine home and away purchases, split by source, classify each missing unit and aggregate duplicates | `test_962_unit_sentinel.py` |
| `_/food_acquired.py:23`, `country.py:11124` | Compile eight waves, apply the ID walk once and expose runtime derivatives | `test_gh1287_uganda_food_compiler.py` |
| `transformations.py:1781,2698,4070,4218,4807` | Explicit metric parser, kg inference, units, prices and sentinel mask | `test_food_kg_inference.py`, `test_962_unit_sentinel.py` |
| `transformations.py:3527,3893` | Optional valuation and recorded expenditures | `test_own_production_valuation.py`, GH #1984 for unresolved units |
| `country.py:3930,11313`, `transformations.py:3141` | Declared `(item, unit)` cells keep direct weights and decline price-based kg | `test_gh1042_missing_unit_spellings.py` |
| `_/nutrition.py:60` | Read kg quantities and multiply by item nutrient densities | `test_uganda_invariance.py`, private comparison |

## §3 Definitions

Use `STANDING.md` §3, `CLAUDE.md` “Derived Tables” and `data_info.yml` for the
canonical schema. Uganda `_/CONTENTS.org:1234-1342` distinguishes “a source
with a reported quantity” from currency-only `Value`. CEB07 and CEB09 are
home and away purchases, CEB11 own production and CEB013 in-kind. The
reported market and farmgate price logic is described at lines 1343–1360.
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
payments by source, factor provenance, coverage and possible cross-wave
changes against an independent base. Preserve reference files unchanged.

Use #1042's `no_kg_factor.yml` for the twelve newly restored whole-chicken
cells only. Test the exclusion under active price inference with direct
kilograms and other units as controls. Keep native quantities and payments.
The declaration is read at query time. The country catalog in this change
invalidates release caches, including Uganda nutrition.

## §6 Open questions

The meaning of CEB03C 999 remains open under #1983. No additional interpretation
is needed to retain money. The common #1984 change governs optional imputation
from unresolved units. Any revised Uganda fingerprint requires separate
maintainer review per `_/CONTENTS.org:6451-6516`.

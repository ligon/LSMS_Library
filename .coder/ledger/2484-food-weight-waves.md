# GH #2484 — A published food weight from a different wave

Search tier used — ripgrep and git at 5d46293a5. GitNexus unavailable.

## §1 Task

Count native food acquisition reports with a gap and a published
kg-per-unit factor for the same country, food and unit in another
wave. Test whether to prefer that evidence to the food's own price
estimate or only to the estimate across foods. Identify the source
wave on each imputation. Keep the native survey record intact.

## §2 Existing machinery

Paths are relative to lsms_library except for the research driver.

| Symbol | Path and line | Use | Tests |
| --- | --- | --- | --- |
| Country, _unit_kg_factors, _no_kg_factor_cells | country.py:4174,4402,4476,12239 | country reads, all-wave estimation, declarations | test_gh1487_kg_subset_is_a_slice, test_food_iu_api |
| food_kg_factors, _pooled_kg_rungs, _rows_older_than_their_table | transformations.py:2751,2585,2613 | per-report sources, size pools, exclusion of newer NSU tables | test_food_kg_inference, test_food_kg_size_pool, test_gh1452_older_rows |
| _purchase_evidence, _nonpurchase_evidence | transformations.py:2680–2720 | separate purchase and self-valued evidence | test_gh1509_1068_1129_food_unit_evidence, test_gh1509_nonpurchase_fallback |
| _unit_sentinel_mask, _food_unit_catch_all_mask, _declared_no_kg_mask | transformations.py:5966,6056,2210 | vetoes, including wave-specific ones | test_962_unit_sentinel, test_gh2457_catch_all_units |
| _Reports, annotate_food | _food_iu.py:154,266 | screen inputs and serve original rows by position | test_food_iu_ladder |
| Metrology.ladder, FoodLadder.apply, choices, estimate | metrology/__init__.py:335, _food.py:136, _inference.py:18,101 | configurable order and scoped defaults | test_metrology_inference |
| published_food_factors, attach_food_factors, attach_specify_factors | countries/Malawi/_/malawi.py:599,638,695 | regional tables and exact text | test_gh2398_malawi_kg_join, test_malawi_other_unit_text |
| match_ihs5_factors, derive_borrowed_food | countries/Malawi/2024-25/_/food_borrowing.py:140,168 | existing audited cross-wave rule | test_malawi_food_borrowing |
| nsu_unit_weights, inputs_unit_weight | ehcvm.py:1161,1708 | source year and table coverage | test_ehcvm_unit_weights |
| _key_values, _identified, _implied_kg_factors, _purchase_rows | transformations.py:3715,3737,6821,2658 | preserve exact keys, implied factors and purchase screen | test_food_kg_inference, test_food_iu_api |
| load_categorical_level, resolve_callable | local_tools.py:3271, derivations.py:612 | read the same country files and code as a survey | test_derivations |
| _normalize_label_key, is_other_specify_code | countries/Malawi/_/malawi.py:770,137 | source spellings and IHS5 text veto | test_malawi_other_unit_text |
| food_conversion_table, harmonized_food_labels, food_unit_labels | countries/Nigeria/_/nigeria.py:5063,644,4767 | W2 codes, mass and volume | test_nigeria_kg_factor |
| _scores | bench/research/metrology_race.py:49 | paired log errors and coverage | test_metrology_inference_race |

## §3 Definitions in force

- STANDING.md §3, CLAUDE.md “Derived Tables” and data_info.yml:116,3725–3840.
  The price field is distinct from a unit value. Derivation is a registry key.
- transformations.py:2995–3003 defines the factor implied by a summable
  survey total as “Quantity_kg / Quantity”. A positive quotient alone
  does not identify a published table.
- countries/Malawi/_/CONTENTS.org:9306–9429 and ledgers 2369, 2398,
  2457 give the tables, geographic variation, exceptions and exclusions.
- Ledgers 1452, 1509 and metrology-inference §§3–4 apply throughout.

## §4 Invariants

- STANDING.md §4 applies. Read through the Country API with a private
  cache. No raw data or household identifiers go in the report.
- Keep exact labels, own survey kilograms, declarations, native values,
  units, prices, other derivations, index order and repeated keys.
  Respect refusals, ambiguous units, volumes and allow_inferred=False.
- Use the actual published source once. Reusing a schedule in several
  waves cannot create independent evidence or validate itself. Preserve
  #1452 and the 2024–25 Malawi exclusions. Keep size-specific labels.
- Estimate over all waves before slicing (#1487). Keep countries
  separate. Never feed an imputation back to a price fit.
- Scope matters. food_kg_factors also serves legacy quantities, prices
  and food-dependent builds (test_gh1509_build_time_food_api_dependency).

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Current estimates | Reuse food_kg_factors and _Reports | Preserve all existing gates, baselines and rungs. |
| Candidate weights | New source-aware lookup | An implied household ratio can be a recorded measurement or an existing imputation. Neither identifies an independent published schedule. |
| Priority and reporting | Extend the selectable ladder | Explicit order can be tested without changing every reader or falsifying the survey's Derivation. |
| Empirical comparison | New census and held-out schedule comparison, reuse _scores | The existing horse race tests price inference after stripping physical evidence. Here we need evidence from a different source round. |

## §6 Open questions

The [comparison](../../bench/research/published_food_weights.md) favors
a compatible schedule before either price rung. Only IHS2 has a reviewed
transfer in this option. There is no weighing of IHS2 bunches against
which to validate transport over time. Keep the shipped default. W2
pieces in Nigeria and EHCVM transfers into older instruments require
separate evidence.

### Phase 3 — verification

- `_malawi_table`, `_ihs3_cells`, `_ihs3`, `_region`,
  `published_weights` — OK (§§2–5). Use Appendix D, the concordance,
  six exact unsized unit codes and the household's IHS2 region.
- `Metrology.ladder`, `choices`, `PUBLISHED`, `_eligible` and `estimate`
  — OK (§§2,4–5). The new step consumes positive gaps. Existing vetoes,
  estimator inputs and the order set by the caller remain in force.
- `Country.__getattr__`, `FoodLadder.apply`, `annotate_food`,
  `_Reports.serve` and `FoodView.description` — OK (§§3–5). The two
  live IU views can obtain geography. A borrowed amount carries the
  source wave and no SE. The survey's own Derivation stays unchanged.
- `_applications`, `_local`, `_overlap`, `_count`, `census` — OK
  (§§1–4). Identify table use separately from a line-level mass, count
  each matching gap once and separate same-round evidence.
- `_holdout`, `_reference`, `_compare`, `_ihs5_cells`, `_malawi_pairs`,
  `_bunch_prices`, `malawi`, `_w2_table`, `nigeria` — OK (§§2–5).
  Hide all target uses, preserve purchase evidence, require a unique
  regional reference and reuse the paired log scores.
- Guide, API and data-methods generator and output — OK (§§1,4).
  Both orders, the scope, missing uncertainty and opt-out are documented.
- Tests in `test_metrology_published` and `test_published_food_weights`
  — OK (§§1–5). Cover priorities, provenance, vetoes, sample geography,
  alignment, duplication, fallback, count and validation logic.

The broader selection passed 1,301 tests plus 21 survey tests for
#1035, #1452 and #1487. The final focused rerun passed 419 tests.
Strict API audit and docs build passed. In Malawi, checked IU quantities,
Country/Feature agreement and single-wave equality to the all-wave
slice. The driver returned 20 country tables, with Nepal and Peru
unavailable. No build-time function, saved fit or legacy kg path changed.

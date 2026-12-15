# Prior-Art Ledger — Metrology and food in international units

**Search tier used** — ripgrep and git at f53fee238. No local GitNexus index or server.
The approved Metrology v1 workshop was recorded at 5dcb258 on 2026-12-15.

## §1 Task, restated

Serve reproducible price and conversion estimates through a pinned Metrology result
and Feature. Offer units="iu" for food_acquired and its runtime derivative
food_quantities, with the existing country ladder as the default. Preserve native
reports and existing units modes. Separate physical measurements, exact conversions,
and equivalents inferred from prices.

## §2 Existing machinery

| Symbol | Path and line at base | Function and tests | Decision |
|---|---|---|---|
| Country._FOOD_DERIVED, _check_table_kwargs | lsms_library/country.py:11108,1014,11189 | Runtime derivation, explicit arguments and validation also used by Feature. test_gh1911_feature_gated_kwargs.py | Extend |
| _KG_FACTOR_MODES, _unit_kg_factors, _no_kg_factor_cells | lsms_library/country.py:886,3848,3922,11299 | All-wave evidence, declarations and vetoes. test_gh1487_kg_subset_is_a_slice.py | Reuse |
| KNOWN_METRIC, _FLUID_UNITS, _parse_explicit_metric, _seeded_kg_factors | lsms_library/transformations.py:1621,1651,1781,1876 | Scalar and sized labels, mass approximation switch. test_volume_as_mass_kwarg.py | Reuse |
| food_kg_factors, _apply_kg_conversion | lsms_library/transformations.py:2698,3409 | Row evidence, refusal and provenance. test_food_kg_inference.py, test_food_kg_size_pool.py | Reuse |
| food_quantities_from_acquired | lsms_library/transformations.py:4070 | Native unit and kg carry semantics. test_food_prices_units_kwarg.py. Used by nutrition scripts. | Preserve old modes |
| Feature, _harmonize_country_frame, _collapse_duplicate_index | lsms_library/feature.py:1041,904,804 | Country assembly, optional levels and additive measures. test_gh1911_feature_gated_kwargs.py | Extend |
| Metrology, _contract, _frames, provider binding | Workshop metrology/__init__.py:90, metrology/_contract.py:12, feature-provider.patch | Validated saved results, explicit keys and matched report views. Workshop contract and provider tests | Port |
| estimate, _solve, _prepare | Workshop cd_pilot.py:251,90 and sources.py:190 | Anchored log unit values and support. Workshop test_equation8.py and test_sources.py | Adapt |
| harvest_kg_factors, audit_reported_kg_factor_prices | lsms_library/transformations.py:5476, lsms_library/quantity_audit.py:1782 | Different survey roles and diagnostics. No food selector or saved estimator there | Keep separate |

## §3 Definitions and conventions in force

See STANDING.md §§3–4, CLAUDE.md (Derived Tables and Data Access) and
lsms_library/data_info.yml:95,107,118,2010. See the food-acquired skill
(Target schema, Visit / round handling, Step 3) and aggregate-labels skill.
Metrology v1 contract §§ Queries and keys, Required reference fields, Measurements
and validation, Supplying another method. Prices refer to a particular lot, currency,
market stage, place, time, good, form and target unit. Conversions also name u.

## §4 Invariants and assumptions

- STANDING.md §4 applies. Work after reading the native table. Never write an
  inferred figure into cached data, replace a bill, or register a derived country table.
- Keep source s, index, survey fields and quantity magnitudes. Align rows positionally
  within the ladder. Never join duplicates on a shortened household key. Honor explicit
  wave selection without changing pooled evidence (country.py:11299).
- Existing kgs can carry native units and approximate litres as kg. IU cannot.
  A missing estimate is distinct from zero. Value is currency. Do not mix kg and L.
- As in the workshop contract, an economic equivalent is not a weighing. No
  self-validation, unanchored price level, assumed independence of fitted factors,
  or silent fallback between fits. Exact conversion uncertainty is conditional on
  the code being correct. Selection never refits a saved result.

## §5 Reuse decision

| Quantity | Decision | Reason |
|---|---|---|
| Food kilograms and litres | Extend the existing ladder with a dimension-aware view | Volume, unconvertible rows and evidence must be explicit in IU. Existing kgs must keep its carry rule |
| Food quantities | Reuse the runtime derivative and country finalization | Group only commensurable rows after conversion. Respect labels, cluster and wave rules |
| Fitted prices, conversions and reports | Port the reviewed reader and Feature binding | No in-package equivalent. Only explicit source keys identify the report and its target |
| Initial estimated equivalents | Adapt the workshop regression | The country kg ladder has no fitted price catalogue, regression uncertainty or fit identity |

## §6 Open questions for the human

No blocking design question. Keep model choices explicit. No automatic correction,
cross-country product mapping, quantity discount model or changes to farm caps.

### Phase 3 — verification

Pending integrated tests and comparison against §§2–5.

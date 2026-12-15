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

**OK (anchored on §§2–5).** Repeated the symbol and formula searches on the
base and the implementation using ripgrep and git. This included log
differences, unit parsing, price ratios, conversion schedules, catalogue
identity, household groups, attachment of wave metadata, recall shortfalls
and sums at the native grain. No repository Metrology or equation (8)
supplier predated this change. The review found and resolved the following
overlaps and definition conflicts before sign-off.

| Symbols checked | Reuse and definition check | Checks run |
|---|---|---|
| `_food_iu._read_size`, `explicit_unit`, `_unit_info`, `_mass_conflict` | OK (anchored on §§2–4). Reuse the existing pattern scales, metric-number parser, volume vocabulary, declarations, currency and missing-unit masks. Refuse extra numeric tokens, ranges and incompatible dimensions. Follow `nigeria_harvest.py` for the 1e-6 relative and zero absolute survey tolerance. | `test_food_iu_ladder`, `test_food_iu_api`, existing volume and ladder tests. Rechecked float32 rounding on Malawi. |
| `_food_iu._Reports`, `evidence`, `serve`, `annotate_reported`, `annotate_food` | OK (anchored on §§2–5). Call `food_kg_factors`, `_with_u_in_index` and `_served_rows`. Apply the result by position. The crop helper `_survey_kg_totals` refuses zero, while a food line can have a measured zero count and a zero total. Keep stated volumes out of the kg donor pool. | Duplicate keys, source and declaration precedence, conflicting masses, missing quantities, vetoes, nonpurchase tiers, exact wave slices, no inference and country-level comparisons. |
| `_frames`, `_contract`, the Metrology reader, lookup, comparison and storage methods | OK (anchored on §§2–4). Use the workshop v1 schema, validation of fields, scopes, covariance, definitions and overlap, ordered report keys, SHA-256 content pin and separate source roles. Share stated sizes with the live reader. Preserve numpy scalar values and integer counts. No implicit join to today's data. | `test_metrology_reader`, `test_metrology_provider` and the original 117 workshop checks against the production package, including saved pins, two suppliers and four roles. |
| `_capeau_dercon` factor nodes, report moments, components, solution, support, conversions and `estimate` | OK (anchored on §§2–5). Port the pilot log regression and fixed offsets. Group identical regressors and retain the within-group residual sum of squares and report count. Keep native contrasts in unanchored components. Only anchored components supply standard prices. Price-derived quantities remain economic equivalents. | `test_capeau_dercon`, 100 pilot comparisons and independent report-level least squares on 140 synthetic samples. Matched 16,502 coefficient and identification checks plus 21,609 log SE and covariance checks. |
| `_fit_food` alignment, identifiers, native codes, dimensions, admission, `fit_food` and `Metrology.capeau_dercon` | OK (anchored on §§3–5). Require original purchase counts and bills. Do not silently pool numeric and text IDs. Only eligible controls can assign a dimension. Exclude the full dependency group, including other rounds. A bill-derived Price cannot validate itself. | `test_food_iu_api`, `test_metrology_reader`, independent two-country fit, supplied-role and withheld-tonne examples. A bill ratio of 0.001 preserves a 100-tonne report as coded. |
| `_food` selectors, `FoodLadder`, `FoodView`, fitted annotations, `period_visits`, `quantities`, coverage summaries and merger | OK (anchored on §§2–5). Separate physical and economic amounts, propagate the log SE for each report and keep shared-error uncertainty out of sums. Group native index codes to avoid rounding large IDs. Reuse a location already present. Measure shortfall only for commensurable visit flows. | Large IDs, repeated visits and sample keys, zero and unresolved groups, currency-only reports, kg versus grams in recall diagnostics, market, aggregate labels, wave and source totals on synthetic and private warm data. |
| Country dispatcher, `_check_table_kwargs`, `_KG_FACTOR_MODES`, `_finalize_result`, Feature binding, `_harmonize_country_frame`, `_convert_convertible_waves`, `_ATTRS_CARRIERS` | OK (anchored on §§2–4). Activate only for an explicit provider or IU selection. Keep v out of the cache, retain `id_converted`, reattach wave records from the served slice and keep extra acquisition keys as columns in a live Feature. Use existing typed refusals and coverage carriers. | Public calls, provider, discovery, carrier and legacy tests. The common fingerprint and all 38 per-country code fingerprints match the base. Uganda's legacy kgs and native units hashes match. |
| Public export, generated data-method docs, reference, guide and example | OK (anchored on §§1–3). Export one class, bind the existing Feature, regenerate from the documented dispatcher and keep the example independent of the workshop directory. | Strict API audit, strict documentation build, synthetic example and all six guide blocks on private Uganda cache copies. |

**Impact.** The shared dispatcher, finalizer and Feature assembly are the
highest-risk surfaces. At the base, the shared finalizer has five call sites
in `country.py`, the argument gate has two across Country and Feature, and
the harmonizer has one in Feature. The three country nutrition scripts in
Ethiopia, GhanaLSS and Uganda depend on the existing quantity transform.
Leaving that transform unchanged keeps the new view out of those builds.
No country files, raw inputs, dependencies, baselines or cache schemas changed.

**Review corrections.** The first independent review reproduced two violations
of §4. Both now have regression tests on the public paths.

- A range endpoint or partial container can look like one explicit size to
  the existing parser. The common IU reader excludes recognized qualifiers
  before serving an exact quantity or admitting an estimation control.
  The ambiguity flag also blocks price inference. A separate, usable
  survey mass keeps its own provenance. The added tests cover English and
  French labels, including fractions joined to the next word or number.
- The Country dispatcher used to validate a fitted selection against the
  current survey calendar. Both fitted food views now use the same saved
  wave labels as Feature. The tests cover historical labels and empty
  selections and require live reads to keep their invalid-wave error.

The two callers of `_read_size` and both calls to `_validate_waves` were
rechecked. The seven focused modules passed 243 cases with three optional
data checks skipped before the compact spelling cases below were added.
The strict API audit and documentation build passed.

**Final checks.** Repeating the qualifier review with no space between
the word and the number exposed a boundary problem. The IU parser now
checks the words after removing the size. The default dimension selection
and the explicit kg case both exclude these observations. With an explicit
dimension an unanchored package can retain a native price. The seven
modules passed 264 tests with three data checks skipped after these cases
were added. The roster metadata check requires that neither the roster
nor its derived household characteristics carry food conversion coverage.

**Scale check.** Sharing package effects over both places and rounds with
local prices produced one grouped design of 1,637 rows by 1,318 columns.
It exceeded the initial two-million-entry bound. An independent synthetic
check removed the 1,310 local price effects by subtracting the within-cell
means and solving for the eight package effects at the report level.
The largest absolute differences from the grouped solver were below
3e-13 on the log coefficients and 7e-16 on the covariance entries.
The original SVD now allows four million design entries per component.
A 2,000-square synthetic case added about 246 MiB at peak with one BLAS
thread. A 2,001-square case was refused before allocating the matrix.
The size bound is on the regression, separate from the costs of storing
the catalogue and its support lists. No new dependencies or estimation
rules were introduced.

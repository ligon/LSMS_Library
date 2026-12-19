# #1696 — distinguish label matches from usable mass in the nutrient warning

Pin `c782e2eb128136637a52a3bc708e0f9f64b50d47`. Git and ripgrep search tier. Inherit `STANDING.md`, `1696-dap-catchall-derivation.md`, `1160-pooled-rate.md`, `1485-fertilizer-partial-wave-charter.md` and `1696-returned-parcel-grain.md`.

## 1. Task
The existing `NutrientCoverageWarning` attributes an empty/nonpositive reduction to unknown or nominal-zero shares even when known positive shares had no usable converted mass. Repair that diagnostic only. No production default, quantity rules, reduction, denominator, conversions, country labels, approved DAP share, or native replay.

## 2. Existing machinery
Reuse `transformations._nitrogen_shares` exact matched/unmatched tally, `_kg_factor_series_with_declared`, and the `Quantity` numeric conversion already used by `nitrogen_kg`. Reuse `_warn_nitrogen_coverage` category, trigger, scope and organic/no-share distinction. `fertilizer_rate` already uses `nitrogen_kg` on both bases (forced unit shares on product basis), and handles grain warnings independently. The frozen #1190 `nitrogen_kg.py.txt` uses the existing three positional helper arguments, so new private diagnostic evidence must be optional. Focused tests are `test_863_transforms`, `test_867_nitrogen_content`, `test_1696_dap_catchall_nitrogen`, `test_gh1093_declared_unit_consumers`, `test_gh1160_pooled_fertilizer_rate`, `test_gh1190_selected_farm_carrier` and the invented public actor sealed in `ehcvm-1696-numerator-preflight.Flfvu7jM`.

## 3. Existing definitions
A positive finite nominal share is not a measurement. Evidence of usable mass for this diagnostic is a finite already-converted quantity (including observed zero or a retained negative value), independently of share magnitude. Unknown amount, unparseable amount or unsupported conversion can all produce no finite converted mass, and the code cannot identify which reason for each row without more evidence. A use answer (`input` ending in `?`) is not an input. `nitrogen_input_match` is a label tally and stays exactly so.

## 4. Invariants
Preserve values, rows, indices, dtypes, attrs, warning category, trigger, stacklevel, and named fertilizer/organic coverage gaps. Keep false "identically zero" separate from a nonpositive total that could include negatives, cancellation or missing values. No new warnings in positive-total partial conversions, no warning changes in `PlotGrainMismatchWarning`, and no synthetic diagnosis of a source or an individual answer. No native inputs/cache/provider or hosted changes. Exact archive and sandboxed one-CPU verification only.

## 5. Reuse decision and verification
Pass the pre-share `Quantity * kg_per_unit` result and already matched shares to the existing warning privately. Classify missing/non-finite converted mass only while explaining an already-emitted empty/nonpositive result. Keep original warning categories with distinct counts and unknown-label disclosures, do not recompute conversion. Compare actual full numeric/warning-category outputs of the previously sealed generated fixtures and exercise mixed, all-unknown, zero-share, and finite-zero/negative targeted tests. Measure exact Country, Wave and build-transform hashes before/after.

## 6. Policy stays open
No automatic parcel routing or complete/partial mass policy is selected. This diagnostic provides no unit or chemistry imputation and no authorization to reconstruct Farm-level amounts on plots.

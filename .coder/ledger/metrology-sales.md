# Prior-art ledger — producer sales in hierarchical Capéau–Dercon

Git and ripgrep at e7077a8d2. GitNexus unavailable. Inherits STANDING.md,
metrology-iu.md, metrology-hierarchy.md, metrology-race.md and
price-sources-comparison.md.

## §1 Task

Test whether crop sales can improve local purchase prices or unit
equivalents. Share only comparable packages. Compare purchase-only HCD
with separate prices, a producer-sale indicator, and a gap that varies
across places and rounds. Keep the existing defaults.

## §2 Existing machinery

| Location at base | What to use |
| --- | --- |
| lsms_library/metrology/_fit_food.py:16–229, _food_iu.py:113–187 | Native roles, dimensions, ambiguous sizes, aligned masks, group holdout, geography and evidence. Tests in test_food_iu_api.py and test_hierarchical_capeau_dercon.py. |
| metrology/_capeau_dercon.py:23–84,164–351 | Grouped log prices, known offsets, support graph and catalogues. See test_capeau_dercon.py. |
| metrology/_hierarchical.py:27–214,217–352 | Nested effects, sum restrictions on observed incidence, sparse weighted FWL, grouped validation and robust scores. See test_hierarchical_capeau_dercon.py. |
| metrology/_contract.py:14–41,269–290,355–392, metrology/__init__.py:122–156,264–335 | The reader already preserves separate report roles and native keys. See test_metrology_reader.py and test_metrology_provider.py. |
| transformations.py:4254, median_price_valuation, 1698-sale-state-donor-keys.md | Already classifies food derived from others. Its geography ladder values harvests and does not estimate unit effects. |
| slurm_logs/price_sources/SYNTHESIS.org §§3–5, common.py | Matched cell gaps, market quotes vs household bills, processing. The single-slope FWL helper lacks unit effects and penalties. |
| bench/research/metrology_race.py:30–77,207–363 | Purchase admissions, 2021 market lots, paired errors, area definition and panel grid. See test_metrology_race.py and test_ehcvm_unit_weights.py. |
| At integration, _fit_sales.py:78–212,222–278 and sweep-crop-kg-20261221.md Q2210-2 | Reuse the sale role, index, missing-unit rule, unit-source counts, household groups and sale provenance of sale-only CD. See test_gh2210_metrology_sales.py. |

## §3 Definitions and conventions

STANDING.md §3, lsms_library/data_info.yml (Unit_sold, Condition_sold,
Quantity_sold_kg, food_acquired) and docs/api/metrology.md apply. Use
Value_sold / Quantity_sold per Unit_sold. If Unit_sold is missing,
sale-only CD and joint HCD can borrow a valid unit from the harvest
record (Q2210-2). Preserve Unit_sold and mark the source in u_source.
No harvest quantity enters this fit. An own-consumption valuation is a
different response.
A producer sale can take place at market. A log gap is producer minus retail.

## §4 Invariants

- STANDING.md §4. Fit after reading. Keep native plot and acquisition
  keys separate. Do not allocate one sale across plots. No survey cache
  or default conversion changes. Private data roots and aggregate output.
- Require a deliberate item, form and package match. Never reassign a
  stated size. Preserve country, currency, dimension, market and round
  separation. Hold out the entire dependency group across both roles
  before estimation and selection. Tune on the purchase target.
- Only metric evidence can anchor a price level. Penalization cannot
  identify an unrestricted stage intercept confounded with prices or
  package sizes. A native price may still be identified. Do not present
  a price equivalent as a measured weight.
- Niger/_/CONTENTS.org §§824, 876, 1457, 1555, 1560 and 2084. Require
  corroborating harvest and sale units for the main comparison. Screen
  form, exclude reconstructed donor prices and keep measured market lots
  and survey kilograms out of the regressions. A tiya's size on the
  crop side is an assumption. Cluster and survey wave are proxies for
  place and transaction time.

## §5 Reuse decision

Extend the HCD supplier and its existing sparse solver. Reuse §2 for
catalogues, saved roles, component anchors, constraints, folds and
scores. New work is an explicit sale mapping, a test for identification
of the common sale effect, and a shared stage fit. Existing stage blocks
keep even the unit coefficients separate. Extend the earlier survey
comparison with sales and a household holdout across roles.

## §6 Open questions

Which crops, forms and packages are comparable is survey specific.
Supply that mapping explicitly. Separate local prices are the conservative
starting point when a sale is supplied. The price gap and its geographical
and temporal variation are opt-in. No general assumption of farmgate trade.

### Phase 3 — verification

Git and ripgrep again for call sites and formulas. The single-slope FWL
and the sale-price diagnostic in `quantity_audit.py:1176,1520` use the
same unit value. Neither estimates joint unit effects and stage gaps.
Niger `_/CONTENTS.org:1247–1277,1433–1469,3457–3475,5135–5143` governs
the sale unit, S05 quotes, survey weights and product labels.

| Symbols or evidence | Anchored check |
| --- | --- |
| `hierarchical_capeau_dercon`, `fit_food`, `_report_index`, `_Source.report`, `_controls`, `_acquisitions`, `_sales`, `_stack`, `_dimensions`, `_locations` | OK (§§2–4). Exact native keys and ordering, period, country, currency, form, dimension, size, large IDs, roles, saved identity and group exclusions covered in test_metrology_sales.py. The reader and food views already support this separation. |
| `_sale_rows`, `_harvest_units`, `_sale_units`, `_mapped_units`, `_unit_source_counts`, `_admission` | OK (§§2–4). Sale-only CD and joint HCD agree on incomplete keys, the denominator, borrowed units and donor provenance. The item and package crosswalk cannot turn an unknown size into a metric one. Preserve sale provenance in the Niger comparison. |
| `_identifiers`, `_groups`, `_splits` | OK (§4). Test integer and float IDs across modules, integers above 2^53, distinct text labels, ambiguous labels, an unsold harvest that flags the whole household, and a masked price with a training-only buyer. The buyer's sales also leave the training fold. |
| `_price_node`, `_estimate_block`, `estimate`, `Hierarchy` | OK (§§2–5). The change to the internal node reaches CD and HCD. Standard and manual unit targets, masked prices, grouped training and outer validation retain all 32 purchase-only reference fit IDs. Separate counts for each stage. The sale options are confined to HCD. |
| `_restrictions`, `_ridge`, `_regress`, `_extent`, `_solve`, `_gap_identified`, `_joint_fit` | OK (§§3–5). Independent dense regression on an unbalanced two-stage panel, finite-sample unit cycles, confounding and disconnected scale tests. Checked all 255 small supports in the suite. Additional dense checks agreed on 5,595 rank decisions and 1,227 identified fits with unequal replication. |
| `_paired`, `_niger_fit`, comparison `_area`, `_inputs`, `_sales`, `_targets`, `_sacks`, `_fit` | OK (§§2–5). Reuse the original CV grid, donor policy and S05/lot labels. Confirmed 2,806 agreeing units in 3,565 positive sales and 1,401 retained. Survey totals affect a sensitivity sample only. No market weights in training. |
| `_reference`, `_earlier_targets`, `_earlier`, `_buyer_prices`, `_predictions`, `_spatial`, `_results`, `_cd_comparison` | OK (§§2–5). Tests cover independent medians, S05 slot and cluster weighting, 2018-only survey weights, unsupported cells and buyer refits. Refit CD on the same sample. Stable purchase-only HCD agrees with national CD. |
| `_holdouts`, `_sale_weight`, `_cluster_check`, `_short_report`, `_bill_report`, `main` | OK (§§1–5). Synthetic household, two-round and missing-cluster checks in test_metrology_sales_comparison.py. Five split seeds retain 69 clusters with independent sellers. The blend is a benchmark only. |
| [Comparison](../../bench/research/metrology_sales.md), [script](../../bench/research/metrology_sales.py), [guide](../../docs/guide/metrology.md#using-producer-sales-with-hcd) and [API](../../docs/api/metrology.md#adding-producer-sales) | OK (§§1–5). Reproduced both rounds from private data roots and checked tables against the aggregate output. Executed the guide example and the Niger field-weight test. Public surface audit passed. |

The impact is confined to Metrology suppliers, the research comparisons,
documentation and tests. No change to source builders, cache policy,
country settings, default valuations or the saved report schema.

### Validation after PR 2288

Apply [Q-S2-1](sweep-crop-kg-step2-20261222.md) to the joint fit in
`_admission` and `fit_food` (§§2–4). Reuse both exclusion masks from
`_fit_sales._provenance`. The crosswalk's `eligible` affects sale training
only. The common `validate_non_donors` flag controls held-out checks in
both roles. Sales retain the derivation screen alone. Four combinations
in `test_joint_keeps_sale_training_separate_from_validation` check
provenance against sale-only CD, the fitted count, each report's status
and the number of check ratios. Only purchases enter the tuning scores.

The same `_dimension_keys` define the joint vote and the groups tracked
for cross-validation (§4). A sale in a later period supplies a dimension
for the buyer only if that seller remains in training. A separate-stage
test loses two of six relative comparisons when the only metric sale
belongs to a held household. An independent seller or an explicit target
retains all six. None of the three fits has a retail price anchor.
In the converse case, withholding a buyer's litre sale in a later
round leaves only kg votes and admits three baskets for that refit.
Both price criteria agree with an explicit holdout. The final fit
still leaves the baskets unresolved (see 2247-hcd-integration.md).

A sensitivity check for GH 2203 uses the two sale rows among the 49
Niger harvest-to-date records. The flag applies to harvest quantity.
There are 1,401 matched sales with those rows and 1,399 without them.
Using the stable unit and constant gap recipe in `metrology_sales.py`,
exclude sales whose `Derivation` contains
`Niger::crop_production::harvest-to-date` and call `_predictions` again.
On the same 60 pairs price MedAE changes from 0.11379 to 0.11376.
Mass MedAE remains 0.14217. The main fit uses the reported sale
quantities and retains these two rows.

### PR 2311 review after the merge of 2247

Two boundary cases at `af18185bb` violated §4. A flagged, unsold
harvest with numeric ID 1 could silently exclude a buyer with text
ID `"1"`. This changed a two-buyer retail estimate from 20 to 40.
`_harvest_holdouts` now keeps the raw country and household keys of
flagged harvests. `_dependency_groups` checks those keys alongside
buyers and retained sellers with `_identifiers` before constructing
the split. Rows with no household key cannot supply a default group.
Custom groups still use `_fit_sales._groups` on the entire crop frame.

An unmatched litre sale could also abort a kilogram fit. In `_sales`,
require an item and form before constructing a package target. Preserve
the original unit, its source and all holdout decisions. Matched packages
retain the stated-size and dimension checks in `_mapped_units` and
`_contract.targets`.

The new cases in `test_metrology_sales.py` exercise both ID types,
custom labels, integers above 2^53 beside missing IDs, and missing
item or form matches under scalar, aligned and automatic dimensions.
The focused run passed 988 tests and the separate Niger weighing test.
Git, ripgrep and Python call-site inspection traced the shared paths
to food CD, sale CD and HCD. Eleven synthetic and sixteen survey
fit IDs for the existing specifications match the integrated base.
The GitNexus database driver cannot load on this node.

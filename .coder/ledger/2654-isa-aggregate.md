# Prior-art ledger for #2654 — ISA food Aggregate labels

Search used git, ripgrep and make api-audit at 60ea6d4430. No GitNexus service.
Inherits STANDING.md §§2–4, CLAUDE.md and lsms_library/data_info.yml.

## §1 Task

Evaluate optional food partitions for Burkina_Faso, Ethiopia, Malawi, Mali,
Niger, Nigeria, Tanzania and Uganda. Five lack the Aggregate column. Review
Nigeria and check Malawi and Uganda as curated references. Preserve Preferred,
source answers and ordinary reads. No tuning of CFEDemands or the library.

## §2 Existing machinery

| Symbol | Source | Role and tests |
|---|---|---|
| Country._relabel_j, LabelAmbiguousError | lsms_library/country.py:5963,14316 | Optional labels and strict PL → target function, tests/test_food_labels.py and test_label_selection.py |
| Feature | lsms_library/feature.py:1808,1832 | Loud degradation for absent columns, tests/test_feature_required_index.py |
| add_or_update_column | lsms_library/util/orgtbl.py:65 | Idempotent Org table editor. Compare all other parsed cells separately |
| prepare_demand_inputs | lsms_library/demands.py:36 | Source sums before log, market integrity, tests/test_demand_inputs.py |
| align_inputs, household_split, evaluation_arguments | SkunkWorks/aggregation/ghana_validation.py:36,91,131 | Population, training split and normalization. test_ghana_validation.py |
| _fit, _reference, gate_groups | SkunkWorks/aggregation/ghana_gate.py:69,80,85 | Seeded joint fits, fallback dense controls and strict spread, empirical ghanalss/validation.org |
| evaluate_partitions, aggregate_expenditures | SkunkWorks/aggregation/evaluation.py:101,72 | Frozen scores, fitted covariance, exhaustive sums, test_evaluation.py |
| Regression.get_beta, .score_w, .w_cov | CFEDemands 0.10.0, cfe.regression | No alternate estimator. See cfe-aggregation-evaluation.md §§2–4 |
| Country.sample, .household_characteristics, .consumption | STANDING.md §2, countries/*/_/CONTENTS.org GH #2212 | Sample universe, roster controls, producer components, tests/test_consumption_stage2.py |

## §3 Definitions

As in .claude/skills/add-feature/food-acquired/SKILL.md:427–468 and
SkunkWorks/aggregation/ghana_gate.py:1–50, compare the range of joint fine
loadings to 1.348 times the smallest valid bootstrap SE strictly. The gate
is scale invariant. Coefficients from different fits cannot be compared.
An unestimated member contributes no test. Distinguish sparse item,
unsupported pair, invalid fit and failed test. Reuse GH #1439's purchased
basis and Region markets. Keep the original recall, currency and visits.
Follow cfe-aggregation-evaluation.md §4 for the denominator, singleton
anchor, market identification and conditional fitting variance limitations.

## §4 Invariants

- Apply STANDING.md §4 and the aggregate-labels skill. Check every served
  Preferred and every shared crop key, including rows outside the fit.
  Keep named experimental carve-outs, harvest states and unvalued sources.
- Country notes are in lsms_library/countries/{country}/_/CONTENTS.org.
  Burkina_Faso:1410 (four passages), Mali:7216 (three food households
  outside the frame), Niger:1405,6207 (split cards and two ECVMA recalls).
  Ethiopia:4962,6861 (household ID walk and purchases), Malawi:2382,2770
  (generic Other, raw vs vendor), Nigeria:6590,6628,8284 (shared codes,
  distinct Demand, last-purchase event). Tanzania:2039,5536 (#114 panel
  backcasting and 23 alternate sub-items). Uganda:1665,7478 (processing
  state, crop joins and source aggregation).
- Keep missing-region interviews in coverage counts without treating them
  as a market. Train, validate and test on disjoint household groups across
  all periods. No nonfood targets enter the gate, model or normalization.
  Keep microdata private. Do not infer nonfood by subtracting unmatched
  food, prices, time bases or household units from producer totals.
- Every candidate must conserve recorded amounts and leave aliases such
  as Demand unchanged. Crosswalk edits move the affected country's cache
  hashes. Run cold acceptance and inspect the affected downstream users.

## §5 Reuse decisions

Reuse the Country route, panel IDs, Ghana bootstrap and support options,
CFEDemands and the evaluator above. Extend the one-wave split to first
observed strata by household and tabulate support by wave and Region.
New work covers item-level source cards, restrictions, the shared
Francophone vocabulary, equivalent English buckets and validation against
documented nonfood outcomes. Ghana's reserved-food checks do not test
nonfood. Keep all research candidates separate from the API pending review.

## §6 Decisions to resolve

Selection of empirically defensible folds, handling of unmatched sparse
labels, existing curated failures and the interpretation of heterogeneous
acquisition windows require review. Any change to a published partition,
contract, downstream baseline or estimator requires explicit approval.

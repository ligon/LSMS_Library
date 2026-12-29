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

## §6 Decisions and checks

The maintainer chose pooled country gates, separate period diagnostics,
documented families with unknown pairs marked, and literal harvest names
with equivalents in the guide. Reject a family if an estimable joint
comparison fails. A complete absence of joint support remains untested.
Keep the existing Uganda and Malawi maps and report their warnings. The
Nigeria review leaves the GH #2325 Demand contract unchanged.

The first CI run on GH #2656 exposed another decoder dependency. Keep
Aggregate after the existing columns in Ethiopia, Mali and Tanzania so
the key selected for every earlier target stays fixed. Tanzania's
harmonized_food_labels reads only the survey columns. Declare Original
Label as the key in Burkina Faso and Niger. Six and 49 entries respectively
map a served name to Aggregate without a source key. Even a null marker
in the Original column is unsafe here. On the direct dictionary route,
both map and replace assigned missing crops to piment in Burkina Faso and
Yaourt/solani in Niger. Move those entries to food_label_supplement and
read its pairs only at output relabelling, before checking for conflicts.
The raw dictionaries retain 295 and 454 keys. Check missing answers, all
77 Burkina Faso food names and the previous key selection independently
of the grouping tests.

A private cold comparison exposed a wave-decoder dependency in
Ethiopia/_/ethiopia.py, harmonize_food_union_map. Inserting the output
beside Preferred let the Beef row override the early Meat answer. A
last-column insertion still added 35 source keys. Excluding just
Aggregate Label restores all 134 original source keys and preserves
the exact 326,456 acquisition rows and 264,091 Region purchase records
of the source comparison. The regression in
tests/test_gh2654_isa_food_aggregate.py checks collisions in either
position, group sums and the earlier label contract.

The study uses CFEDemands 0.10.0, the Ghana 60/20/20 household allocation,
seed 20260916, Region by first-observed Rural status, all periods assigned
together, min_obs 30, min_prop_items 0.1 and alltm False. The fixed training
sample supplies every spread test. An 80% within-training diagnostic uses
seed 20260917. The held-out validation split supplies score and nonfood
comparisons. A separate test split stays out of these comparisons.
See docs/guide/isa-food-aggregate.md for the ratio, fallback basket,
processing limits, named exceptions and literal crop matches.

For Burkina Faso the maintainer chose “Use the seven names and keep the
three groups separate.” The seven names are one-to-one changes, so
equal item counts are intentional. For Nigeria the decision was “Revise
Aggregate and its tests, preserve Demand.” Apply the same group label
to every occurrence of each of the 26 affected names (48 rows). The
aligned crop and price rows use this table as well. The private comparison
replays both Preferred and Demand through the two food readers and
crop_production, matches the ten visit dictionaries, and verifies every
one of the 40 original food and harvest matches. The legacy quantity
and unit-value scripts inherit the grouping without source changes.
Keep their sum checks on the new water and small-ruminant groups and
pin the separate rice and maize forms. The GH #1537 regression advances
the historical fixture explicitly and checks every prior cell.

## Historical Tanzania test source

The label decoder excludes `Aggregate Label` from the survey spelling
columns. Three sets of #905 controls restore historical versions of the
entire Tanzania module before exercising arithmetic and labor behavior.
That new decoder block made those reconstructions fail their original
digests. At d80d3737 the five targeted modules yielded 53 passes, 14
failures and 64 setup errors. Of those, all 78 affected cases call
`restore_pre_month_audit` directly or through a fixture.

Follow the approach in #2643. In the test helper alone, restore the exact
pre-#2654 column selection before the existing digest checks. Refuse a
duplicate or unrecognized block. The historical reference files, digest
constants, live decoder and all survey calculations stay unchanged. Check
the reconstruction byte for byte against the pre-edit tree and again with
the community price documentation from #2643.

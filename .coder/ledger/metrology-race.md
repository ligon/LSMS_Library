# Prior-Art Ledger — Capéau–Dercon horse race

**Search tier used** — Git and ripgrep at 9a1019f45, GitNexus unavailable.
Inherits STANDING.md, metrology-hierarchy.md, price-sources-comparison.md,
1452-ehcvm-survey-unit-weights.md and 823-niger-community-prices.md.

## §1 Task, restated

Compare the hierarchical supplier with the library's equation (8) on
unbalanced panels. Check local prices and the physical interpretation
of inferred unit equivalents separately. Use new goods after the ERHS
maize pilot. Keep supplier settings fixed before scoring those goods.

## §2 Existing machinery

| Symbol | Path and line | Use |
| --- | --- | --- |
| Metrology.capeau_dercon and hierarchical_capeau_dercon | lsms_library/metrology/__init__.py and metrology-hierarchy.md §§2–5 | Public fit and prediction, tested in test_{hierarchical_,}capeau_dercon.py |
| GRID, LEVELS, WAVES, estimate, log_errors | bench/research/metrology_panel.py:16–79 | Reuse pilot settings and held-out purchase comparisons |
| explicit_unit | lsms_library/_food_iu.py:113 | Split mass, volume and packages, test_food_iu_ladder.py |
| Country.cluster_features, community_prices | EthiopiaRHS/_/community_prices.py:1–24, 82–103 | Separate input file at the **woreda** grain for the early rounds |
| cell_medians, match_gaps | slurm_logs/price_sources/common.py:84–148 | Price-source comparisons at changing geographic grains with thresholds, unsuitable for a paired prediction comparison |
| food_acquired_with_unit_weights, _nsu_read | lsms_library/ehcvm.py:1259–1355 | Survey factors used in served kilograms. Keep these columns out of both fit and selection. |
| get_dataframe | lsms_library/local_tools.py, STANDING.md §2 | Read the separate 2021–22 market file for Niger at its native geography |
| _community_prices_maps, _s05_code_maps | Niger/_/niger.py:2360,2772 | Reuse the product label match with **2021** codes, same-wave household labels. See issue 823. |
| TestTheTableAgainstMarketWeighings | tests/test_ehcvm_unit_weights.py:530–548 | Reuse first gram weights for Tiya and the Entier comparison. Refine by form and match within region and milieu. |
| Metrology.compare | lsms_library/metrology/__init__.py:251 | Requires the same domain and a supplied reference grid. Use public catalogues and measurements because villages must be re-aggregated and the price and weight targets differ. |

## §3 Definitions and conventions

STANDING.md §3, lsms_library/data_info.yml and the two metrology ledgers
apply. Signed error is log estimate minus log reference. Report median
absolute error (MedAE), mean absolute error, signed median and raw MAD.
Distinguish dispersion about the median from accuracy about zero.

## §4 Invariants

- Follow STANDING.md §4. No shared cache writes, identifying output,
  inferred kg as training inputs, or conversions between litres and kg.
- EthiopiaRHS/_/CONTENTS.org:475–491,1226–1288,1473–1486.
  Use matched purchases with panel IDs and stable paths. Omit maize,
  undecoded units, missing locations and disputed 1994a labels.
  Hold out a household across all rounds and goods before selection.
- Niger/_/CONTENTS.org:1355–1357,3457–3495. Market lots have no cluster.
  Use comparable geography and units. Keep the market evidence out of
  label alignment, fitting and model selection. Use both the primary
  positive first lot and a sensitivity restricted to affirmative flags.
- A missing estimate contributes to coverage, never an arbitrary price
  error. Compare competitors on the same target keys. Do not replicate a
  district quote across village estimates as independent evaluations.

## §5 Reuse decision

Reuse the public suppliers, the unaltered pilot grid and grouped inner
selection by individual metric MedAE. Compare with local, time-stable
market and national CD. Use new paired summaries to examine split and
geographic sensitivity. The pilot focused on one good and did not use
independent price schedules or measured market lots.

## §6 Open questions

Neither survey can determine the weight of each household's actual lot.
Assess agreement with each available benchmark separately.

### Phase 3 — verification

| New work | Verdict and evidence |
| --- | --- |
| `_purchases`, `_erhs_fit`, `_holdouts`, `_erhs_prices`, `erhs` | OK (§§2–5). Synthetic two-round five-fold test counts only training anchors. Confirmed 1,335 of the 1,476 ERHS households have purchases in all three rounds. Same goods, raw units and admissions across estimators. |
| `_scores`, `_paired`, `_report` | OK (§§3–4). Explicit missing predictions and constant signed errors distinguish coverage, accuracy and dispersion. Separate split and group checks avoid treating repetitions as extra independent observations. |
| `_same_locations`, `_district_errors` | OK (§§2–4). Synthetic unequal areas, intentionally conflicting quotes and disjoint support. ERHS 540 rows reduce to 450 distinct quotes with no within-district disagreement. Confirmed the Country and Feature views agree after projecting out the constant added index levels. |
| `_lots`, `_niger_markets`, `_niger_fit`, `_tiya_predictions`, `_tiya_errors`, `niger` | OK (§§2–5). Synthetic gram-to-kg, price sign, whole/fractional units, target ordering and missing support. Reproduced 2,521 g as the first-slot market median for Mil. The local CD result agrees with its one-round refit. No survey kg or market records in the fit. |
| `_weight_schedule` | OK (§§2–4). Each unambiguous product-unit key scores once, using common locations. Synthetic repeated areas and incompatible factors. Same product/label ambiguity discussed for sugar in Niger/_/CONTENTS.org:3467. |
| [Results](../../bench/research/metrology_race.md) and [script](../../bench/research/metrology_race.py) | OK (§1). Separate district, household, weighed-lot and table comparisons. Tests in tests/test_metrology_race.py plus the Niger field-weight and ERHS coverage checks. No production symbol changes for the comparison. |

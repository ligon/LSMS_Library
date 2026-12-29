# Prior-art ledger — pooling prices within survey waves

Git and ripgrep at d273fef0a. GitNexus unavailable. Inherits STANDING.md
and metrology-{hierarchy,race,sales,uganda}.md.

## §1 Task

Test geographical shrinkage of retail log prices jointly with the unit
and source terms in HCD. Allow a distinct price surface in every wave.
Compare at matched coverage, on previously unpriced markets and against
separate reference measurements. Research only.

## §2 Existing machinery

| Symbol and path at base | Use and checks |
| --- | --- |
| Uganda/_/CONTENTS.org 47–65, 561–650, 685–697, 1459–1495, 1837 ff. and metrology-uganda.md §2 | Household geography, wave-specific location codes, units, processing and source definitions. Uganda survey and research tests. |
| bench/research/metrology_uganda.py 22–229, 253–334 | Reuse _load, _reports, _deviations, _fwl, _design, _folds, _direct_errors, _regional, _shrink. Native offsets, separate gaps, support and held-out comparisons in test_metrology_uganda.py. |
| lsms_library/metrology/_hierarchical.py 28–135, 184–221 | Reuse _penalties, _incidence, _restrictions and constrained ridge through _fwl. Geography, normalization and unbalanced fits in test_hierarchical_capeau_dercon.py and test_metrology_sales.py. |
| lsms_library/metrology/_hierarchical.py 41–47, 385–468 and _fit_food.py 118–140 | Reuse _terms on stable ERHS paths with the unit penalties from the public HCD selection manifest. Check against public prices at all observed locations. |
| lsms_library/transformations.py, price-sources-comparison.md §2 | median_price_valuation has a minimum-count ladder for producer valuations. It cannot fit joint log retail prices. See test_median_price_valuation.py. |
| EthiopiaRHS/_/CONTENTS.org 475–491, 577–590, 1226–1288, 1473–1486 and _/community_prices.py 1–24, 82–103 | Use district quotes for evaluation. Follow the exclusions in metrology-race.md §§3–4. The 1997 round has the same district price design. |
| bench/research/metrology_panel.py 16–67, metrology_race.py 18–76, 103–185 and lsms_library/_food_iu.py 113–156 | Reuse ERHS goods, rounds, purchase selection, size parser, public CD/HCD estimates, district aggregation and paired log scores. See test_metrology_race.py and test_food_iu_ladder.py. |
| bench/research/metrology_sales.py 192–196 | The Niger comparison centers one round by product. See test_metrology_sales_comparison.py. Extend the calculation to separate product–round means, skip singletons and report relative squared error. |

## §3 Definitions and conventions

STANDING.md §3 and metrology-uganda.md §§3–4. Use a product-specific fit.
Reports are purchases B, food valuations F, producer sales S and reported
mass factors K. Measure error as log prediction minus log observation.
MedAE measures accuracy about zero. MAD is about the signed median.

## §4 Invariants

STANDING.md §4 and metrology-race.md §4. Use private survey caches and
aggregate output. Nest v inside the household's own district and region
within a wave. Keep the identical definition for the local comparator.
Hold the household together across all roles and waves. Remove the outer
fold before choosing penalties. No K, inferred kg or independent prices
train the primary models. Do not force a litre to weigh one kg. A
predicted kg price needs an identified scale. Missing training branches
contribute no increment. Unobserved waves get no price. No restriction
couples price increments in different waves. Test this by shifting prices
in one wave. Check physical equivalents separately.

## §5 Reuse decision

Extend the Uganda research design to allow the same unpenalized unit and
gap columns with a different price design. Reuse the rank check, sparse
solver, training incidence restrictions and scores. New per-wave price
families are necessary because existing HCD absorbs all local prices.
Jointly solve for wave intercepts where explicitly projecting the sparse
geographic design would make it dense. Check against an independent
constrained dummy regression. Compare unpooled prices, a regional
benchmark, the prior local/regional combination and the new hierarchy.
Use inner grouped validation for the price penalties, including coarse
alternatives. Check which sources and levels pay for themselves.

Add a separate forward comparison after the first three ERHS rounds.
Freeze two choices on 1994a, 1994b and 1995 only, using household
validation MAE or the MAE of the district prices against those earlier
quotes. Use the same eight candidates. Early quotes enter only this
second selection, never the coefficients. Estimate 1997 prices from
household purchases, using current reports with and without previous
rounds for unit estimation. Reserve 1997 quotes for evaluation only.
Compare against one national price per good per round and the public
suppliers. Check spatial differences by demeaning the log errors within
good and round on the identical evaluation districts. A common national
prediction has zero spatial variation. Reuse the paired score machinery
and report the change in within-group squared error.

For an exact price-only contrast, retain HCD's own selected penalty
schedule for every product's units, including any persistent village
effects and space by round interactions. Reconstruct the free-price
counterpart first and require agreement with the public HCD catalogue.
The unpenalized roots are already supplied in _regressors. Only the
penalized part of _terms needs a sparse design. Check metric-only and
region-by-wave unit variants as exploratory sensitivities.

Uganda sensitivity only. The regional median is competitive on MAE,
so try one Huber reweighting of the selected buyer regression, using
only that fit's training residuals. No survey-specific robust joint
ridge exists in the searched code. Reuse the same regression with
rows scaled by the square root of the weight. Report it separately
from the original least squares comparison.

## §6 Open questions

Household unit values reflect quality and timing as well as price.
Does borrowing across markets improve an external price comparison?
Does it change the inferred mass of a package in a helpful direction?
Neither outcome alone licenses a change to the library default.

### Phase 3 — verification

Repeated the symbol, caller and formula searches with Git and ripgrep.
The research comparison calls the earlier ERHS and Uganda studies.
Only their private helpers, notes, this study, its tests and this
ledger change. No change to any supplier, Feature, default or input.

| Symbol or comparison | Anchored check |
| --- | --- |
| PATH, GRID, _paths, _prices and _training_counts | OK (§§2–4). Use actual training children, the complete parent path and distinct wave keys. Synthetic repeated codes, new siblings, absent wave, missing parent, unknown scale and K without a price. |
| Uganda _regressors, _design and _deviations, _spatial | OK (§§2–5). Share the tested offset, unit, source and SVD calculations. The free local and new price designs agree in the country limit. Reproduced the explicit constrained dummy solution with and without a robust step. Wave rescaling checks include source gaps and a separate calibration equation. |
| _unit_tree, _matched_hcd and metrology_race._erhs_prices | OK (§§2–5). Expose the unit settings of the actual fitted comparator. Matched free-price support and reproduced all 449 early and 596 four-round public HCD village prices within 1.4e-11 log points. Synthetic tests exercise every depth, current and persistent terms, changing paths and absent village–waves. |
| _metric, _choose, _crossfit, _uganda_split and uganda | OK (§§2–5). Test perturbations across all roles, waves and outer household reports. Preserve the same inner choices and outer predictions. Compare buyer, multiple-source and reported-mass experiments on their respective intersections. Include an EA split and a no-local-evidence check. |
| _erhs_rows, _erhs_spatial, _selected, _evidence and erhs | OK (§§2–5). Tested grams, volumes, absent districts, matching quote grain, paired support and exclusion of full-sample choices from household validation. Frozen price choices use earlier data only. Unit choices on all four rounds are a separate comparison. |
| _within, _external, _sensitivity, _show, study notes and driver | OK (§§1–5). Reuse district aggregation and scores. Test relative prices on unequal support with a known level error. Report alternatives changing the unit design as exploratory. Verified all 32 result rows in five tables against the survey output and checked local links. |

An independent dense null-space calculation on 150 simulated unbalanced
panels agreed on 5,354 estimable and 1,411 unsupported predictions.
The maximum absolute difference was below 6e-14 on the log scale.
The non-S3 selection for metrology, CD, food IU, median price valuation
and API discoverability passed 487 tests. The strict API audit and Git
whitespace checks passed. All survey runs used private caches.

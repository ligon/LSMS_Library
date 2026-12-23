# Integrating HCD with the current Metrology suppliers

Git and ripgrep at PR 2247 (3a0dbc2cd) and development c27b66e5d.
GitNexus unavailable. Inherit STANDING.md, metrology-iu.md,
metrology-hierarchy.md and metrology-race.md.

## §1 Task

Resolve the base PR against the newer food admission and crop sale
suppliers. Preserve the existing free-price model here. Keep joint
sales and spatial prices separately reviewable.

## §2 Existing machinery

| Symbol and source | Check and reuse |
| --- | --- |
| development lsms_library/metrology/_fit_food.py 104–141, 142–225, 228–317 | Preserve _dimensions, _implausible_quantity, _provenance, both switches and counts. tests/test_gh2016_metrology_provenance.py |
| development lsms_library/metrology/_fit_sales.py 73–276, 277–387 | Retain the sale role, grain, unit source, holdouts, majority dimension and donor screen. tests/test_gh2210_metrology_sales.py |
| PR _fit_food.py 105–220, _hierarchical.py 216–352 | Retain _locations, _splits, grouped validation and training support. tests/test_hierarchical_capeau_dercon.py |
| PR bench/research/metrology_panel.py 29–59 and metrology_race.py 31–52, 103–175, 258–303 | Check empirical samples against defaults and rerun comparisons. tests/test_metrology_race.py |
| Metrology.capeau_dercon, capeau_dercon_sales and hierarchical_capeau_dercon in lsms_library/metrology/__init__.py | Keep all suppliers callable and retain v1 reads. tests/test_metrology_reader.py and test_metrology_provider.py |

## §3 Definitions in force

STANDING.md §3, sweep-framework-small-20261221.md (GH 2016 and the
validation ruling), sweep-crop-kg-20261221.md 1303–1327 (GH 2210)
and metrology-hierarchy.md §§3–4. Source roles are independent. The
caller controls training with eligible and purchase validation with
validate_non_donors. Quantity checks use the supplied country frame.

## §4 Invariants

STANDING.md §4. Exclude an outer holdout before tuning. Exclude a tested
dependency group from all training roles and rounds. A training override
alone cannot make a rejected purchase an independent validation target.
Keep the original CD and sale suppliers' catalogue and report semantics.

## §5 Reuse decisions

Reconcile by extending the shared food fit. Reuse both upstream
provenance screens and the crop adapter in the subsequent joint fit.
Gate validation membership separately within HCD because the previous
grouped splits assumed that every training purchase could be scored.
Rerun the survey comparisons where upstream admissions affect support.
Keep the spatial term and validation extension on a subsequent branch.

## §6 Open questions

None blocking. Do not bypass integration checks or review requirements.

### Phase 3 — verification

| Change | Evidence |
| --- | --- |
| `Metrology.hierarchical_capeau_dercon`, `fit_food`, `Hierarchy.fit` | §§2–5. The GH 2016 regression scores the two genuine buyers even when a third, reconstructed bill trains. It checks the actual two predictions by hand and checks the optional validation override. The GH 2210 tests exercise the separate sale supplier, including Malawi 2019–20. |
| `metrology_panel.purchase_fields`, `_purchases`, `_tiya_predictions` and comparison tables | §§2–5. A synthetic panel with an inflated reconstructed bill keeps its known price and mass. The ten-good ERHS sample has 11,909 eligible purchases. In Niger the purchase screen removes 6,294 of 79,489, all from the earlier wave. Comparisons use the same 198 independent evaluation cells. |
| Guide and API, including both CD methods and HCD | §§2–4. Strict API audit, 646 targeted tests and the separate Niger tiya market-weight test passed. The concurrent development merge at ff07199b9 touches the Niger configuration and leaves these fitter symbols unchanged. |

For masked prices, `_splits` (§§2–5) separates the groups withheld from
the observations scored. In the unbalanced-panel test a training-only
metric buyer reports in two rounds. Keeping that buyer in a masked cell
gave MAE 0.51561 against 0.54961 from explicitly holding each group out.
The test now requires equality for every penalty pair.

The current survey comparison supersedes the original Niger estimates in
PR 2247. The stored market weights and household kg totals are evaluation
material only. No sample data are committed.

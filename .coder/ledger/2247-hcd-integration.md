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

### Independent review of 97feb904e

Git and ripgrep located the affected calls in `Hierarchy.fit`, `_solve`
and the opt-in hierarchy. The conventional CD solver stays separate.
The reviewer checked 434 random panels against a dense constrained
regression and 32 CD fit identifiers against ff07199b9. Three further
cases failed on 97feb904e. The regression tests in
`test_hierarchical_capeau_dercon.py` cover all three.

- `_Fit` and `_errors` (§§2–4). Two packages linked in training can
  have an identifiable relative value with no metric report. Center the
  errors for each unanchored component separately, and all anchored
  units together. In two markets with tin-to-basket ratios 1 and 9
  the 16 held reports give MAE 0.549306 and 0.002733 for pooled and
  varying ratios. Reversing the normalization leaves these unchanged.
  With no training link the same comparison remains unavailable.
- `_splits` (§§2–5). One scorable household or masked cell can leave
  other training-only reports available. Try the holdout and compare
  with a direct refit. A price that lacks support still yields no score.
- `_ridge` and `_solve_system` (§§2–4). With two diagonal market-round
  contrasts and equal place and time penalties, the third market-round
  predicts a basket equivalent of 3. At 1e-16 the old result was 4.48 or
  7.39 depending on row order despite a small residual. For weak
  penalties check the sparse LU pivots after normalizing the variables
  and constraint rows. The ill-conditioned example raises, both orders
  give 3 at ordinary and large penalties, and a data-identified spatial
  effect still fits at 1e-16.

The expanded selection passed 897 tests, the strict API audit and the
documentation build. Eleven representative fit IDs at ordinary penalties
match the preceding head.

At fe7e4124f a direct comparison found last-digit differences in the
producer coefficients when using explicit sparse LU for ordinary
penalties. Retain the original `spsolve` path there. Only a penalty
below sqrt(machine epsilon) relative to its diagonal triggers the
scaled factorization and pivot check. Reran the 897 tests and checked
12 more fit IDs on a panel with missing cells across the three selection
criteria. The IDs match 97feb904e exactly.

### Compatibility with the sale validation change

The sale-only entry point retains the separate training and validation
controls of [Q-S2-1](sweep-crop-kg-step2-20261222.md) from PR 2288.
The integration keeps the purchase checks in
`test_gh2016_metrology_provenance.py` and the crop checks in
`test_gh2210_metrology_sales.py` independent.

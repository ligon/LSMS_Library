# Prior-art ledger — HCD with spatial price penalties

Git and ripgrep at 194f6d418. GitNexus unavailable. Inherits STANDING.md,
metrology-{hierarchy,race,sales,uganda,prices}.md. Paths below relative
to lsms_library/metrology unless specified.

## §1 Task

Offer the within-period price hierarchy from the matched ERHS comparison
through Metrology.hierarchical_capeau_dercon. Keep free local prices as
the default. Allow different evidence and criteria to select unit and
price penalties. Preserve the existing report, price and conversion views.

## §2 Existing machinery

| Symbol and path at base | Decision and checks |
| --- | --- |
| Metrology.hierarchical_capeau_dercon, __init__.py 377–431 and _fit_food.py 118–141, 260–382 | Extend the public HCD fit, alignment, stable paths and manifest. test_hierarchical_capeau_dercon.py |
| _contract.py 14–42, __init__.py prices, conversions, measurements and save | Reuse exact catalogue keys, status, counts and pinned results. test_metrology*.py |
| _components, _collect, _estimate_block, estimate in _capeau_dercon.py 24–86, 251–362 | Extend graph support to the new price roots. Reuse offsets, admissions and catalogue construction. test_capeau_dercon.py and test_hierarchical_capeau_dercon.py |
| _penalties, _terms, _restrictions, _incidence, _ridge, _Fit, _regress in _hierarchical.py 28–221 | Reuse unit columns, training incidence constraints and sparse solver. test_hierarchical_capeau_dercon.py |
| _gap_identified, _joint_fit, _splits, _validation, _errors, _scores and Hierarchy, _hierarchical.py 227–471 | Reuse the sale overlap check and grouped training-only validation. Extend selection for price penalties. test_hierarchical_capeau_dercon.py and sales tests |
| bench/research/metrology_prices.py 36–152, 222–329 and metrology-prices.md §§2–5 | Independent reference for pooling, unit penalties held fixed and forward validation. test_metrology_prices.py. Keep survey-specific quote and physical checks separate from training. |
| bench/research/metrology_sales.py 28–151, 171–212, metrology_race.py 218–304 and metrology-sales.md §§2–5 | Reuse screened Niger purchases, seller targets, earlier quotes, weighed whole tiya reference lots and paired errors. test_metrology_sales_comparison.py and test_metrology_race.py. |

## §3 Definitions and conventions

STANDING.md §3, metrology-hierarchy.md §§3–4, metrology-sales.md §§3–4,
metrology-prices.md §3 and _contract.py 14–42. Use the native expenditure
per reported unit in logs with fixed log offsets for known metric sizes.
The scale of a price equivalent depends on the metric anchor. The physical
quantity view requires physical evidence. MedAE and MAD use different centers.

## §4 Invariants

STANDING.md §4 and metrology-prices.md §4. Preserve existing free fits,
including their IDs. Use the training graph only. Count actual local
reports separately from component anchors. Sum sibling increments over
observed children only. Give each observed period its own unpenalized price
root in each price block. Leave missing waves unsupported and never use a
penalty to invent a scale. Retain household exclusions across all roles
and periods. Never infer a sale wedge from spatial smoothing alone.
Explicit requests supply keys and geography only. Compare default period
labels by value, since two columns can have different categorical levels
after subsetting. Preserve exact report alignment, including when the
catalogue has additional rows.

An anchored package effect alone suffices for a physical validation
score. Serving a price equivalent additionally requires both prices
under `_contract.with_anchors`. The sparse two-household example in
`test_physical_score_can_use_a_package_without_a_local_price` scores
one weighing at log(6/4) while the held-out market has no free price.

## §5 Reuse decision

Extend the sparse regression with price columns in the existing sibling
basis. Free HCD projects out local price indicators, which would also
remove all variation identifying these columns. Solve explicitly for the
period intercepts and deviations together with units when pooling.
Use the same unpenalized-root graph for support as the regression.
Reuse existing unit selection before varying price penalties to reproduce
the matched comparison. Score price candidates independently and keep
external quotes and independent physical observations out of the normal
equations. Extend the catalogue for explicit targets with no report,
since the prior p nodes can only name cells observed in the source.
Check against the research regression and independent dummy designs.

For a second, physical check, keep the same five Niger goods on the
prior screened sample with stable unit equivalents. Compare purchases
and a common sale gap per product. Keep the earlier survey's actual
whole tiya separate from half and quarter measures (Niger/_/CONTENTS.org,
“2018-19 community prices are wired”, size codes D4 under GH #823).
Check area prices, native prices and masses on the later
independent market lots. Shorten the ERHS price grid to the two
observed levels. Check sensitivity to the set of earlier quotes used.

## §6 Open questions for the human

None blocking. Geographic pooling is optional. The ERHS early-round
choice is an illustration. A portable default would require new evidence.

---

### Phase 3 — verification

Search at verification used Git and ripgrep on fit, target, score,
penalty, sibling, component and equivalent calculations and their
callers. Changes are confined to the opt-in supplier, its shared
regression helpers, tests, docs and two research scripts. No changes to
survey loaders, caches, catalogue schema, default valuation or food
conversion rules. The sensitive paths are component normalization,
validation membership and default fit identity.

| Symbols | Result |
| --- | --- |
| Metrology.hierarchical_capeau_dercon, fit_food, _target_paths, _validation_sizes | OK (§§2–5). Reuse the public supplier, key contract, training-only fingerprint and positional alignment. Test independent totals, holdout mutation, invalid targets, period and nesting violations, multiple currencies, kg and L. |
| estimate, _estimate_block | OK (§§2–4). Keep admissions and counts on real bills. Additional cells carry keys only. Test absent branches, missing periods, unpriced own consumption, compare and snapshot round trip. |
| _ridge, _constrained_ridge, _regress, _price_root, _price_terms, _joint_fit | OK (§§2–5). Shared solver and root support for sales and pooled prices. Training-only sibling sums. Check hand-eliminated dummy systems, varying counts, singletons, period shifts, nonlocal anchors, unanchored bills and sale identification. |
| _validation, _errors, _price_grid, Hierarchy.__init__, _fit_one, _buyers, _select, fit | OK (§§2–5). Check household, measured-total and masked-price scores against independent refits. Nest unit selection inside the training side of each price fold. Explicitly remove the held buyers' sales for comparison. |
| metrology_prices._public_prices, erhs, _sensitivity | OK (§§2–5). Match all eight early public schedules to the research regression and freeze the choice before checking 1997. Test a synthetic unbalanced panel. |
| metrology_prices._niger_errors, niger and metrology_sales._fit, _retail, _predictions | OK (§§2–5). Reuse the screened reports, native crosswalk, whole tiya, quote grain and weighed-lot comparisons. Test that a missing market can receive a native price without any kg scale. |

Checks from the metrology checkout, one worker, private caches and
pinned math-library threads.

- 520 passed across metrology, CD/HCD, food IU, price valuation,
  discoverability and the documented cache read check, excluding S3.
  The final focused rerun passed 158 tests after expanding the earlier
  Niger quote frame. Strict API audit passed. Ran the guide's HCD examples, parsed Markdown
  and checked Python examples and relative links. The optional MkDocs
  toolchain is absent on this node.
- Twelve pre-change and post-change free-price IDs match exactly,
  covering three criteria and four source specifications. An independent
  dense null-space solve on 300 randomized ragged panels (29,663 reports,
  12,600 price targets) agreed in log prices and package contrasts to
  within 4e-13. A separate 600 sparse panels gave the same decisions
  about identification as a dense rank check over 96,000 native targets.
- On the ERHS data, the public implementation reproduces the matched
  research fits. With 450 earlier district quotes, the historical
  choice remains (8, 32, 128). The fit supports 702 of 720 village
  prices over four rounds, 90 without local bills. The 1997 comparison
  has 117 common district quotes and 18 additional supported quotes.
- In Niger the earlier round identifies a price per tiya on all 57
  requested quotes, with no kg scale on its own. Using every target
  changes the purchase-only penalty choice. Sales matter more for the
  later independent weights than the spatial penalty does. See
  bench/research/metrology_prices.md for the uncertainty and sensitivity
  across these empirical comparisons.

### Integration checks

Rechecked the admission and validation paths against GH 2016 and the
joint sale adapter (§§2–4). `_validation_sizes` uses aligned report
totals. `fit_food` masks a flagged report's total before selection and
before computing the evidence ID. In the two-wave test, an override
allows training on two flagged bills. Only 23 of 24 weighings and 23
of 24 metric bills count in their respective validation grids. Changing
the excluded weighing by a factor of a million leaves the fit ID
unchanged. With explicit validation both grids score 24 targets and
the altered weighing changes the evidence and scores.

The 30 spatial tests, strict API audit and strict MkDocs build passed
using a private checkout and the project's locked documentation
dependencies. Executed the guide's purchase, spatial and joint examples.
The ERHS, Niger and Uganda aggregate tables reproduce on the integrated
sample with the UNPS waves fixed.

For automatic dimensions, `_select` carries the remaining candidate
bills into each nested fit and repeats the dimension vote (§4).
In the two-price example in
`test_price_fold_cannot_lend_its_dimension_vote_to_the_inner_fit`,
holding out market d leaves one voter for kg. In an inner fold that
household also leaves, so it cannot support a relative comparison there.
Both outer unit choices match explicit refits. The choice for d changes
from candidate 0 to 1 if kg is supplied independently. Before the change
the automatic fit chose 1 as well.

Conversely, if one of three kg buyers also reports the only litre, the
baskets become eligible for kg when that buyer is held out. They remain
ambiguous in the final fit. The masked-price test compares every price
schedule and inner unit choice with explicit refits, both with fixed and
with tuned unit penalties. Freezing the full-sample eligibility had
given 0.462 instead of 0.647 mean absolute log error in one schedule.

# Prior-art ledger — Uganda purchase, sale and valuation contrasts

Git and ripgrep at 4a8e3e6b9. GitNexus unavailable. Inherits STANDING.md,
metrology-sales.md, metrology-hierarchy.md, metrology-race.md and
price-sources-comparison.md.

## §1 Task

Can a farmgate valuation in the Uganda food questionnaire be pooled with
a producer sale when fitting local prices and native-unit equivalents?
Evaluate the restrictions on the existing survey tables. Keep this a
research comparison and preserve all public defaults.

## §2 Existing machinery

| At base | Use |
| --- | --- |
| Uganda/_/CONTENTS.org 47–65, 685–697, 1459–1495, 1570–1598, 3435–3456, 3591–3607, 3637–3864, 7185–7210 and _/data_scheme.yml 25–55, 93–112, 175 ff. | Source, processing, geography, sold-unit agreement and kg reporting. Country tests and survey measurements. |
| Uganda/_/uganda.py 1127,1209, country.py 11087 and lsms_library/data_info.yml | Read native food with Aggregate labels, crops and household geography. Retain source and period. |
| _food_iu.py 113–156, transformations.py 4254, 5374, 5572, quantity_audit.py 1800 | Tested donor filter, size parser, reported kg screen, survey median and price comparison. The production median includes the reporting row. |
| EPAR Uganda UNPS, Nonstandard Unit Conversion Factors/readme.md and wave READMEs | Regional medians across waves, with a warning on unknown true weights. Rebuild on training households only. |
| metrology/_hierarchical.py 110–308 and _capeau_dercon.py | HCD FWL estimator and anchor diagnostics. Tests in test_hierarchical_capeau_dercon.py and test_metrology_sales.py. |
| bench/research/metrology_race.py 30–77 and metrology_sales.py | Paired log scores, whole-group validation and sale restrictions. Tested in tests/test_metrology*. |
| Uganda/_/CONTENTS.org, GH 2152 and the aggregate-labels skill | Keep the seven UNPS waves fixed as earlier UNHS data become available. Check native and aggregate label counts on the same reports. |
| slurm_logs/price_sources/Uganda/REPORT.org and analysis.py | Historical matched-cell comparisons. Recheck against current sold units and processing labels. |
| bench/research/metrology_sales.py 253–317 and transformations.py 9910 | Niger fits a within-region slope on seller cluster means. Reuse the tested weighted median for absolute loss on held-out household outcomes. |

## §3 Definitions and conventions

STANDING.md §3 and metrology-sales.md §3. Food Price provenance follows
Uganda/_/CONTENTS.org §845 / §2014. Crop Quantity_sold, Value_sold,
Unit_sold, Condition_sold and harvest KgFactor follow data_info.yml.
Keep log price differences oriented relative to the purchase.

## §4 Invariants

STANDING.md §4. Work after reading, using private caches. Aggregate
outputs only. No repeated outcome from combining a quote with its own
computed unit value. Retain the existing 2015–16 scale correction.
Require comparable states and agreement of sold and harvest units.
Keep wave-specific geography. Hold out connected household observations
across sources. Keep all reported kg out of the main price comparison.
Matoke has just four plain kg sales in the selected sample. In separate
calibration experiments only, use other households' training rates to
check how fragile the scale is. A price equivalent needs separate
physical validation. Reported rates are an imperfect benchmark.

## §5 Reuse decision

Use the §2 survey, size and scoring machinery. Compare the national,
time-stable unit specification of HCD at fully local time-varying prices.
Also run the existing constrained ridge with region and wave deviations.
In the separate calibration checks, add direct log kg measurements
without a price intercept or substitute a training median. Compare
these with predicting kg directly from the medians. The library's
survey median cannot serve as its own out-of-sample test.
The research extension needs two distinct source contrasts plus
estimability checks for each contrast, price and package under missing
support. HCD's single producer dummy cannot label a food valuation as a
third observation type. Check the nested model against HCD.

The local fits cover only some kg purchases. Before interpreting
coverage as an improvement, compare with a regional price per food
and wave. Calibrate log price combinations on inner holdouts, with
and without buyer support. The Niger slope cannot use three-source
predictions or estimate a weight under absolute loss. Keep all outer
households out of the inner regional and local predictions.

## §6 Open questions

Pooling is the question to be tested. A producer sale need not occur
at the farm gate. The availability of credible common nonstandard
packages limits the scope of any resulting conversion evidence.

### Phase 3 — verification

Git and ripgrep again for callers and formulas. The new module has
only its research driver and tests as callers. Git diff shows the
study, tests and a link from the Niger note. No changes to the library,
registered tables, survey inputs or estimator defaults.

| Symbols and evidence | Anchored check |
| --- | --- |
| `FORM`, `MASS`, `PACKAGES`, `CELL`, `_load`, `_reports`, `_matches` | OK (§§2–4). Uganda codes and explicit forms, sold denominator and unit agreement, kg screen and quote duplication. Independent log value minus log sold count reproduced all 14,912 grouped sales. Tested conflicting prices, counts, forms and missing conditions. |
| `MODELS`, `_design`, `_deviations`, `_fwl`, `_ratios` | OK (§§2–5). Reuse the HCD sparse solver, incidence constraints and size parser. CD's dense solver fixes one price for an unanchored component. Two gaps require separate estimability checks. Direct dummy regression reproduces the clustered contrast. The public one-gap HCD agrees on an unbalanced synthetic panel. On Uganda B+S without volume labels, 26,467 predictions across nine foods agree with HCD's joint solver within 5e-13 log points. The remaining food lacks an identified sale gap on that restriction. |
| `_median`, `_direct_errors`, `_folds`, `_errors`, `_regional`, `_weight`, `_shrink` | OK (§§2–5). Inner fits remove the outer fold, the library weighted median minimizes absolute loss, and the household perturbation test leaves predictions and weights unchanged. Explicit coverage checks include absent kg buyers and conflicting panel groups. |
| `_compare`, `_bunches`, `_sensitivity`, `main`, the two research notes and `test_metrology_uganda.py` | OK (§§1–5). Common support uses the existing paired scores. Five household assignments, EA holdout, district, nominal weight and release checks. The separate K equation has no price indicator. All printed research results are aggregates. |

An independent explicit-indicator check on 600 synthetic unbalanced
panels agreed on support and values for 16,399 predictions and 1,800
contrasts. The largest prediction difference was below 6e-14.
The metrology, CD, food IU, median valuation and API discoverability
selection passed 468 tests. The strict API audit and whitespace checks
passed. All survey work used a private data root.

At integration, the explicit 2009–10 through 2019–20 UNPS window
preserved all 316,087 acquisition rows under the aggregate label map.
The 131 native labels map unambiguously to 89 aggregate labels. All
ten matched products remain available. The purchase and sale donor
rules excluded zero of 18,014 candidate purchases and 19,170 candidate
sales. The three-source comparison reproduced the published tables.

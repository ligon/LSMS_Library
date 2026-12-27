# GH #2457 — weights and median prices in catch-all units

Reviewed on development `cfea9c0ae`. I searched with ripgrep and Git because
the GitNexus service was unavailable. Symbol names below anchor the references.

## §1 Task

Apply the maintainer’s 2026-12-24 unit decisions to food and crop
quantities and to the two median rungs of food valuation. A label such
as `Autre` can represent different containers across households. A usable
reported or published weight stays attached to its row. Preserve the
original unit, amount and quantity when an estimated weight is unavailable.

## §2 Existing machinery

| Symbol | Source | Existing responsibility and test |
|---|---|---|
| `_country_unit_mask` | `lsms_library/transformations.py:6899` | Country-level policy on single and pooled frames, `test_gh1559_price_implied_rung.py` |
| `_unit_sentinel_mask` | `transformations.py:5963` | Missing unit answers, `test_gh1042_missing_unit_spellings.py` |
| `food_kg_factors` | `transformations.py:2751` | Native quantities, reported kilograms, metric weights and price-based estimates, `test_gh1509_data_pins.py` |
| `_survey_median_factors`, `harvest_kg_factors` | `transformations.py:6169,7030` | Reported, declared and published crop weights and fallback layers, `test_gh1749_mali_kgfactor.py` |
| `_kg_factor_series_with_declared` | `transformations.py:6649` | Unit fallback for sales, seed and nitrogen, `test_partial_input_plots.py` |
| `food_acquired_valued`, `_purchase_gap_donors`, `_prior_donor_record` | `transformations.py:3765,4627,4568` | Rung order, usable purchases and prior-estimate evidence, `test_gh2084_prior_donor_report.py` |
| `_Support.prepare`, `_purchase_counts` | `food_audit.py:164`, `_food_expenditure_coverage.py:263` | Candidate status and purchase gaps by round, `test_gh2457_catch_all_units.py` |
| `_catch_all_units` | `crop_valuation.py:508` | Per-unit donor filter, `test_gh2457_catch_all_units.py` |

## §3 Definitions and conventions

- `STANDING.md` §§3–4 and `lsms_library/data_info.yml` for table grain,
  sources and units. Catch-all and missing answers have different meanings.
- GH #2457 decisions A–D and the subsequent valuation decision, 2026-12-24.
  Exact country spellings are in `transformations.CATCH_ALL_UNITS`.
  Additional measurements appear in the nine countries’ `_/CONTENTS.org`
  under “Weights and median prices on ‘other’ units”.
- `Mali/_/no_kg_factor.yml` and the tea note for GH #2466, `Mali/_/CONTENTS.org`
  for #1749, and the Uganda harvest-state note for #1968.
- `tests/test_uganda_invariance.py` and `uganda-nutrition-cpu-hash.md` §§3–4
  for exact fingerprints. `Uganda/_/nutrition.py` uses a matrix product
  with food columns in order of first appearance.

## §4 Invariants

- An answer of “other” is a recorded unit. It does not license deletion,
  a shared container size, or an average weight. Preserve the household’s
  own kilograms, accepted reported factor, metric weight, declaration or
  supplied published figure. Keep named sizes such as `Tas (Autre taille)`
  and Malawi’s `Otherbucket` on their existing paths.
- GH #2084 and #2147 still exclude previously estimated or implausible
  purchases and withhold values on implausible quantities. A catch-all
  purchase gap counts once, under `unit_catch_all`. A nonpurchase candidate
  may also appear in the separate Site Q diagnostics. This matters when
  `own_price` and `median_price` run together.
- Retain the 250 kg ceiling. The maintainer chose no substitute weight for
  the affected 2014 Burkina Faso and 2017–18 Mali harvests. Existing Nigeria
  survey weights can still support that food’s kilogram price.
- Advice on using the opt-in metrology estimator, a general label rename,
  country-specific reading of free text, GhanaLSS community quotes and
  nonquantity answers remain outside this change.

## §5 Reuse decisions

| Decision | Reason |
|---|---|
| Keep one label registry and retain `PRICE_IMPLIED_CATCH_ALL_UNITS` as its alias. Read it in `crop_valuation` and add `Other (Specify)` universally. | The existing price-implied list covered only some countries. A later rename must preserve the refusal. |
| Reuse `_country_unit_mask` and the existing candidate layers. | Country-specific spellings and pooled frames already have a resolver. The missing-unit sentinel would also remove valid published evidence. |
| Exclude these rows from both sides of each median. Retain `own_price` with its existing screens. | The shared label alone cannot establish a common sale unit. The same household can supply evidence for its own rows. |
| Count affected rows in `kg_factor_catch_all`, `valuation_sources` and the existing round coverage block. | The weight record separates matched labels from estimates actually lost. Existing valuation records have separate purchase and nonpurchase scopes. |

## §6 Open questions

The 1,000 kg reports merit source review. This change implements the
existing decision to leave them without a weight.

## Phase 3 verification

| Symbols | Verdict |
|---|---|
| `CATCH_ALL_UNITS`, `U_CATCH_ALL`, `catch_all_units`, `_unit_catch_all_mask`, `crop_valuation._catch_all_units` and `_record` | OK (§§3–5). One registry, exact case-insensitive labels, one common spelling, no edits to the sentinel. |
| `food_kg_factors`, `_catch_all_record`, `food_quantities_from_acquired` and `food_prices_from_acquired` | OK (§4). Guarded estimates and counts on the served slice. |
| `_without_catch_all_average`, `_kg_factor_series_with_declared`, `harvest_kg_factors`, `harvest_kg` and `_KG_DISCLOSURE_ATTRS` | OK (§4). Keep reports and published evidence. No inferred replacements. |
| `food_acquired_valued`, `_Support.prepare`, `valuation_support` and `_purchase_counts` | OK (§4). The candidate, donor and gap paths retain the quantity and prior-estimate screens. |
| `Country` method documentation, `feature._convert_convertible_waves` documentation and `derivations.yml` | OK (§3). Describe the public controls and scope of the counts. |

### EthiopiaRHS food units, 2026-12-26

The country record on #1044 and the open question in #1061 distinguish
the 107 labelled answers from 48 uses of code `95` inferred to mean
“Other” in 1994b and 1995. The maintainer approved applying #2457 to
all 155 answers. Retain the integer codes. The food-specific
`_food_unit_catch_all_mask` checks survey and wave in addition to the
shared label rule so the numbers cannot match an unrelated unit in a
crop table, another country, 1989 or an anonymous frame. Reuse this
check for weights and both median paths. See `test_ethiopiarhs_units_1044.py`
and the country record for the before and after comparison.

### Replaying Mali against current development

The previous implementation lost 1,752 Mali household–food–source keys
in 2014–15. Rebuilding its parent and tip reproduced that number. On
current development GH #2084 and the intervening quantity screens
already change the starting set of donors and recipients. Comparing
the two builds at acquisition level finds 2,085 median-priced lines
with the unit `Autre` (1,731 produced and 354 in-kind). Every other
line has the same amount and source. Grouping at the public expenditure
grain removes 1,748 keys and lowers 337 retained amounts. The new test
checks the old and new grouping by hiding the label from the median
screen for the control, then subtracting only the affected contributions.

| Build | 2014–15 total rows | FCFA | Purchased FCFA |
|---|---:|---:|---:|
| Previous base | 108,528 | 253,255,290.16 | 152,532,260 |
| Previous guard | 106,776 | 238,650,717.55 | 152,532,260 |
| Development | 108,506 | 223,627,807.30 | 152,532,260 |
| Current guard | 106,758 | 215,289,900.41 | 152,532,260 |

Mali has 11,153 food lines with this unit. The 59 tea lines that GH
#2466 already left unweighed count among the matches. Only the other
11,094 lose an estimated weight.

### Uganda’s nutrition baseline

The previous and revised results were measured cold twice, once each
with single-thread OpenBLAS Haswell and SkylakeX. At `cfea9c0ae` the
two runs match the existing primary `ba80fccb…` and variant `971eb73e…`.
They differed in two cells of one household-wave at one ULP. The two
new runs agree exactly, with content hash
`308092d6c086311deab1c44e1c5e5de856ea8ed286d22949968227e75a342fb1`.
The old Haswell difference disappears at the new matrix size. No
alternate remains measured for the new table.

The 356,836 source acquisitions are identical in both builds. Exactly
688 `Others specify` rows lose their estimates. The other 356,148
factors and all 113 food composition columns including their order are
unchanged. I independently withheld just those 688 factors in the old
data. The resulting grouped kilograms agree exactly on all 345,580
household-wave-item keys. The entire quantity matrix agrees, all
2,686,462 entries. Multiplication reproduces all 356,610 nutrition
cells exactly.

Three households lose all convertible food in a wave, two in 2005–06
and one in 2010–11. Combined, those rows had 3.953488 kg and
1,446.511628 kcal. They still have food in the recorded units. The
other 572 household-wave keys with the label lose 1,533,630.685136 kcal,
with nutrient changes on 321. In the 23,202 uninvolved household-waves
all kilograms are identical. The only old versus new nutrition
difference in this group is the one-ULP effect described above on
Haswell. Energy across all waves falls by 1,535,077.196765 kcal.

Only `var/nutrition.parquet` in `tests/fixtures/uganda_baseline.json`
changes, from 23,777 × 15 cells to 23,774 × 15. The exact-variant
policy tests keep the previously measured pair as a test fixture.
The shipped entry now admits only the new hash and both old hashes
are negative controls. All 67 files and all five fields per file
remain required. The separate #1509 total still checks the #1990 oil
addition independently and uses the same tolerance.

### Checks and cache effects

- I compared 3,256 fingerprints against development. The nutrition
  builders in Ethiopia, GhanaLSS and Uganda import the affected
  machinery. Three of 38 framework import sets changed. That moved
  89 of 599 country hashes and 597 of 2,565 wave hashes. The 54
  shared transform fingerprints all matched.
- Cold Uganda prebuild filled 58 tables. The full comparison checked
  67 files and all 335 expected fields including labor. Its 131 tests
  passed. A separate cold GhanaLSS check reproduced the quantities,
  source counts and energy total in the GH #1509 tests.
- The issue tests passed all 121 cases in a fresh split-suite run,
  including the current Mali count. A second run of the source-free
  tests rejected 25 planted faults and passed the original and a
  comment-only control. The docs built with strict warnings.
- The new file needs the existing GhanaLSS acquisition prebuild. In
  a fresh two-worker run the tests themselves took 1,187 seconds.
  Grouping them with the other GhanaLSS readers pays the prebuild
  charge once.

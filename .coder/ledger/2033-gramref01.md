# Prior art for #2033, explicit food mass references

Search used git and ripgrep at 60ea6d443. GitNexus and the shared ledger
skill were unavailable. This ledger follows README.md, STANDING.md and
TEMPLATE.md in this directory.

## §1 Task

Measure how exact mass spellings affect price references for other units
on the food ladder. Retain the shipped estimator, all exclusions and the
native reports. Test the difference on synthetic inputs. Keep private
country measurements and their driver outside the library.

## §2 Existing machinery

Paths below are relative to lsms_library unless specified. Line numbers
in §§2–4 refer to the pinned base.

| Anchor | Reuse | Existing check |
| --- | --- | --- |
| transformations.py:1235–1327,1529–1655 | Eight reference keys, metric restatements, quantity fallback and both price fits | tests/test_food_kg_inference.py |
| transformations.py:1738–1775,1993–2048 | Known mass and fluid tokens, parser and declared factors | tests/test_volume_as_mass_kwarg.py |
| transformations.py:2507–2796,3123–3450 | Item and unit candidates, sizes, older waves, independent source regimes, vetoes and resolved factors | tests/test_gh1452_older_rows.py and tests/test_gh2457_catch_all_units.py |
| country.py:4440,4514,12427–12546 and transformations.py:5402,5555 | Country settings, all-wave inference, quantities and prices | tests/test_gh1487_kg_subset_is_a_slice.py |
| _food_iu.py:154–224 | Separate dimensions, valid donors and declared conflicts | tests/test_food_iu_ladder.py |
| _build_registry.py:782–851 and countries/{Ethiopia,GhanaLSS,Uganda}/_/nutrition.py | Imported food closure and distinct nutrition inputs | tests/test_gh1509_build_time_food_api_dependency.py |
| quantity_audit.py:1625–1654 | The crop sale audit admits parsed packages. Its definition differs from this literal-only food comparison | tests/test_gh1559_survey_kg_price_screen.py |

## §3 Definitions in force

Inherit STANDING.md §3, CLAUDE.md “Derived Tables” and data_info.yml
lines 122,151–152,4203 onward. See 850-food-kg-item-axis-impl.md §§4,7,8.5
for the deliberately narrower reference vocabulary and the dispersion
decision. See the #1452, #1509, #1997, #2457 and #2484 ledgers for the
order and scope of the evidence.

## §4 Invariants

- STANDING.md §4 applies. Preserve raw labels and all monetary amounts,
  native quantities, reported masses, derived keys, visits and nulls.
  Fit one country at a time on all waves. Retain per-wave currency units.
- Niger/_/CONTENTS.org:6359–6388 and Niger/_/no_kg_factor.yml apply to
  both packages under the current item name (#2029). A declared refusal
  differs from a failed dispersion screen. Check overlapping exclusions.
- Burkina_Faso/_/CONTENTS.org:3578,3872 and Mali/_/CONTENTS.org:2000,4636,6938
  document the tin fold, dual unit mapping, table scope and tea overlap.
  Keep existing weights, no-kg cells and the #2457 rule intact.
- Uganda/_/CONTENTS.org:1525–1548, Guinea-Bissau/_/CONTENTS.org:1296–1308,1361–1374
  and Nigeria/_/CONTENTS.org:7742–7776 separate the volume convention,
  rounded evidence and harvest Q6 interpretation from this question.

## §5 Reuse decision

Use the real price fits, ladder, declarations and derived transforms.
New paired controls and an aggregate-only measurement are needed because
a correct direct gram weight alone cannot test another unit's inferred
factor. Change only reference membership in isolated calculations.
Never extend this experiment to parsed packages, volumes or country
definitions. Measure cache dependency separately from numeric effects.

## §6 Open questions for the maintainer

Whether any additional reference words should be admitted requires
country evidence and a decision. Check reference collisions with reported
mass, changes to exclusions, and downstream nutrition before deciding.

### Phase 3 verification

All symbols below are in tests/test_gh2033_mass_references.py.

| Symbol | Verdict | Observation |
| --- | --- | --- |
| `_food`, `_units` | OK (§§1,4) | Generated purchases and positional masks, including repeated units |
| `test_equivalent_direct_grams_and_the_other_units_reference` | OK (§§2,5) | Both grams weigh 0.001 kg. The conflicting pair differs on 31 package rows. The consistent pair agrees |
| `test_deciles_do_not_guarantee_a_refusal_for_conflicting_prices` | OK (§§2,3) | A small low-price group can miss both deciles |
| `test_failure_of_the_item_gate_can_leave_a_unit_fallback_in_an_earlier_wave` | OK (§§2,4) | Earlier slice and fallback agree with the country-wide fit |
| `test_holds_and_catch_all_do_not_depend_on_the_spelling` | OK (§4) | Both Niger cells and Other retain independent weights only |
| `test_volume_parser_and_declaration_are_not_new_reference_units` | OK (§§2,5) | Fluid, parsed and declared controls stay outside label anchors |
| `test_existing_report_and_label_can_disagree_as_price_references` | OK (§§2,6) | A supplied total wins for its own row even when a metric reference takes precedence in the fit |
| `test_volume_opt_out_can_still_infer_but_never_anchors_a_gram` | OK (§§2,4) | The optional price fit and IU litres are separate. A metric restatement supplies no independent total |
| `test_rounded_evidence_and_withheld_counts_stay_distinct` | OK (§4) | A withheld count can have a factor and deliver no kilograms |

Selected source-free suite on two workers, including the ten new cases,
passed 591 tests with no skips. Aggregate controls also exercised all 23
mass spellings, 14 fluid spellings, and three nutrition builders on
synthetic inputs. The three CONTENTS.org additions document generated
checks of actual mapping tables (§4). The before and after cache key
inventories agree. No runtime symbol or declaration changed.

The private reader still needs to measure the country impacts. The paired
controls alone cannot settle §6 or remove the #2029 declarations.

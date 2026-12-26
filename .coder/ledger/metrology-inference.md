# Prior-Art Ledger — Food price inference and HCD

**Search tier used** — ripgrep, Git and call sites at cfea9c0ae. GitNexus
unavailable. Inherits STANDING.md and metrology-{iu,race,uganda,spatial-prices}.md.

## §1 Task, restated

Compare the existing food price-ratio ladder and hierarchical Capéau–Dercon
(HCD) as back-ups when a unit has no physical measurement. Assess physical
size, local price and coverage separately. Let a reader replace inference
for live food IU requests, including with a user estimator. Preserve the
existing default while testing this choice.

## §2 Existing machinery

| Symbol | Path and line at base | Evidence and decision |
| --- | --- | --- |
| conversion_to_kgs, _inferred_kg_rungs, food_kg_factors | lsms_library/transformations.py:1311,2442,2751 | Reuse the actual item and unit estimates, gates and provenance. Tested by food ladder and #1487 tests. |
| _Reports, annotate_food | lsms_library/_food_iu.py:154,251 | Reuse input guards, precedence, kg vs L distinction, positional slicing. Extend the choice of price evidence here. test_food_iu_ladder.py. |
| Metrology.ladder, FoodLadder, FoodView | lsms_library/metrology/__init__.py:335 and _food.py:108,192 | Extend this live provider. Keep the pinned reader separate. test_food_iu_api.py. |
| _check_table_kwargs and live IU dispatch | lsms_library/country.py:1254,12128,12242,12519 and feature.py:1517 | Keep the Country selector and Feature provider syntax. Reuse all-wave reads even for subsets. |
| fit_food and hierarchical_capeau_dercon | lsms_library/metrology/_fit_food.py:523 and __init__.py | Reuse the tested regression and its identification checks, per test_hierarchical_capeau_dercon.py. |
| _purchases, _niger_markets, _niger_fit, _district_errors, _scores, _paired | bench/research/metrology_race.py:31–86,144,243–276 | Reuse screened panel definitions, external reference grains, penalties and paired metrics. See metrology-race.md. |
| _reports, FORM, PACKAGES, WAVES, _folds | bench/research/metrology_uganda.py:22–105,255 | Reuse harvest form restrictions and household blocking. Treat reported factors as a separate, noisy check. |
| _purchase_gap_donors, _screen_reported_factors | lsms_library/transformations.py | Reuse donor and harvested mass screens. See metrology-uganda.md. |

## §3 Definitions and conventions

Follow STANDING.md §3, CLAUDE.md, lsms_library/data_info.yml and
docs/guide/metrology.md. See AGENTS.md, food ladder notes (#919,
#1042, #1487 and #1509), metrology-iu.md §§3–4 and metrology-race.md §§3–4.
Use the current survey unit label. Only use Aggregate item matching
where curated, per the food-acquired/aggregate-labels skill.

## §4 Invariants and comparison plan

- STANDING.md §4. Use private caches, aggregate outputs only. Do not
  touch nutrition build inputs, crop inference, legacy kg requests, or
  saved fit identities. A price equivalent is an economic quantity.
- Exact conversions, reported totals, declarations, vetoes, unusable
  amounts and unit dimensions keep their existing precedence. Respect
  allow_inferred=False and preserve duplicate native indices by position.
- Train on the same positive matched purchases. Strip survey kg before
  any estimation. No external price, weighing or reported factor goes
  into model selection. Hold out whole households across waves for any
  household validation. Compare multi-wave and single-wave fits.
- Niger/_/CONTENTS.org and metrology-race.md §4. Use whole Tiya only,
  external first lots grouped by food, region and milieu. Repeat using
  affirmative flags. A national NSU schedule is not independent truth.
- EthiopiaRHS/_/CONTENTS.org, village crosswalk and market survey notes.
  Score one quote per good, woreda and round on the same villages.
- Uganda/_/CONTENTS.org, GH #2216 and #2129. Screened reported factors
  may still be wrong. Distinguish these from independent market weighings.
- Primary score is median absolute log error on identical targets.
  Report signed median, raw MAD, mean absolute error, upper tail,
  coverage and sensitivity by group. Compare a common local price
  estimator using both conversions, then HCD's own prices separately.

## §5 Reuse decision

| Quantity | Decision | Reason |
| --- | --- | --- |
| Physical evidence | Reuse _Reports and food_kg_factors | All strategies must obey the existing priority rules. |
| Inference | Extend FoodLadder | A pooled ratio may exist without an identified local price. No invented price to satisfy a fitted catalogue. |
| User default | New scoped selector | A fitted result freezes one domain. Live estimators must run on each country's evidence without changing another caller's defaults. |
| Comparison | New paired driver | The previous race compared CD specifications. The deployed food inference and HCD need common observations and an identical price calculation. |

## §6 Open questions for the human

Whether to change the shipped default is a policy choice after seeing
the coverage and accuracy trade-off. It does not block the comparison.

---

### Phase 3 — verification

Pending targeted checks and empirical runs.

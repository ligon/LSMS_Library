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

- `_Reports.ladder_factors`, `_Reports.serve`, `annotate_food` — OK (§§2–4).
  One mass ladder serves both routes. Exact values, conflicts, volumes
  and native rows have priority. Only fitted price equivalents with a
  known log standard error acquire an additional amount uncertainty.
- `Metrology.ladder`, `choices`, `live_ladder`, `FoodLadder.as_default`,
  `apply`, `bind`, `FoodView.read`, `Country.__getattr__` and its table
  method — OK (§§2, 4–5). Context overrides restore on exceptions.
  Per-call providers take priority. The scope is the post-read IU
  route of food_acquired and food_quantities, including via Feature.
  The fitted reader, crop path, nutrition builds and legacy kgs path
  retain their previous implementations.
- `_inputs`, `_estimate`, `_from_fit`, `estimate` — OK (§§2, 4–5).
  Price inference receives only usable reports. Verify alignment,
  signs, currencies, country, measurements and donor provenance.
  Fill remaining gaps without feeding guesses back to the estimators.
  An incomplete market key can still use a built-in ratio.
- `_buyers`, `_fit`, `_read`, `_estimates`, `_predict` and the two
  estimator callbacks — OK (§§2, 4–5). Reuse the purchase exclusion
  rules, direct HCD fits, current IU rungs and observed support.
- `_prices`, `_smooth`, `_show`, `_panel`, `_relative`, `_diagnose` —
  OK (§§2, 4–5). With each set of offsets held fixed, the separate
  free and spatial price regressions reproduce their corresponding
  joint estimates. Use the existing paired scores and geographic
  sensitivity calculations.
- `_tiya`, `_supplied_tiya`, `niger`, `references`, `erhs`, `_uganda_inputs`, `_fold`,
  `uganda` — OK (§§2–4). Separate visits and instrument definitions.
  Use external weight and price references once per target. Restore
  supplied kilograms for a separate comparison after fitting. Match
  crop forms and remove a target household's purchases in every wave,
  including purchases of other foods in the wider sensitivity.
- New tests in test_food_iu_api, test_metrology_inference and
  test_metrology_inference_race — OK (§§2, 4–5). Exercise precedence,
  nesting, fresh fits, unbalanced waves, price isolation, the wider
  purchase sample and the full five-fold comparison on known offsets.

GitNexus was unavailable. Used ripgrep call-site checks, Git diffs,
the API audit and targeted tests. The 899 selected tests outside
`requires_s3` passed, including the build fingerprint and #1487 checks.
Two data checks also passed on a prepared private cache, covering
the Uganda conversion key and Niger's sized units. Verified matching
Country and Feature IU results on 14,383
EthiopiaRHS rows. The Uganda sensitivity kept all five HCD training
and scoring inputs identical. See [the aggregate results](../../bench/research/metrology_inference.md)
for the empirical comparison. The ordering suggested by Niger remains
exploratory. No supplied survey weights were replaced.

### Review with the other development changes

- Use `_pooled.has_country` in `FoodLadder.apply` so a country column
  cannot mix the prices of one country with the units of another. An
  explicit single country supplies the unit rules for a copy of the
  reports. The caller keeps its original metadata.
- Use `transformations._food_unit_catch_all_mask` from #2502 in the live
  estimation path alongside the existing missing-unit and country
  checks. A respondent's own measured mass survives. A callback cannot
  give all “other” responses a shared weight. This includes the round-specific
  EthiopiaRHS food units 31 and 95. See the #2457 ledger.
- Keep `t` with `u` in the working index of `_Reports`. Otherwise
  `evidence` drops a round stored in a column before the ratio sees
  the survey's unit rules. Filter on that same working index for
  `serve_waves` and take the selected rows from the original frame.
- Check both directions of the live evidence comparison in
  `_from_fit`. The attached measurement includes the report columns
  plus `_contract.MEASURES`. A bill, weight, covariate or donor flag
  in a fit from a previous call must still be present. Currency is a
  target field and is compared when supplied.
- Repeating the Niger exercise with the #2500 household links alone
  reproduced all the scores of the combined checkout. Updated the
  comparison tables to use those links. EthiopiaRHS results agreed
  across the original and combined checkouts.

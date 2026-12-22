# Prior-Art Ledger — sweep/crop-kg-20261221 (GH #2138, #2210, #1559)

> Per-task ledger, from `TEMPLATE.md`. Inherits `STANDING.md` §0; cites
> `CLAUDE.md` and `lsms_library/data_info.yml` rather than re-copying.
> Owner: Sue (crop-kg owner). Base `5b50bfdea`.

**Search tier used:** ripgrep+git floor. The `gitnexus` MCP server did not
connect (connection closed), so every blast-radius claim below is from `rg`
over `lsms_library/`, `lsms_library/countries/*/_/*.py` and `tests/`.

Order of work, per the coordinator: #2138 (AgWelfare), then #2210
(AgWelfare, added 2026-12-21), then #1559.

## §1 Task, restated

1. **#2138, ruling (b) 2026-12-21.** `harvest_kg_factors` already screens a
   reported or shipped kg-per-unit factor (`_screen_reported_factors`: a kg unit
   not within 1% of 1, a year-like integer, above `KG_FACTOR_MAX = 250`) and
   serves the refused row `none`.  Expose the REFUSED candidate per row (value,
   reason, and for shipped tables the table's `Source`), and count refusals in
   `attrs`.  Served kilograms, the ceiling (250, #1559 Q5 "Keep 250 kg for
   now") and the refusal of Malawi's 682 kg Maize/unshelled/Central Ox-Cart
   factor do not change.
2. **#2210, ruling (a) 2026-12-21 (triage P5).** A public Metrology entry point
   for the SALE role of `crop_production`: pack `('crop_production', 'sale')`
   from `Quantity_sold`, `Value_sold`, `Unit_sold`, `Condition_sold` at
   `stage='farmgate'`; take the food entry point's `eligible` / `holdout` /
   `groups`; a held-out household withholds every sale; the manifest counts
   admitted sales and sellers; never touch harvest; work for a crop no sale
   converts to kilograms; carry #2016's donor rule (a sale value estimated from
   other households trains nothing).
3. **#1559, ruling 2026-12-21 (override of the recommendation): build** an
   opt-in price-implied crop kg rung: a new `KG_FACTOR_LAYERS` member behind a
   keyword that defaults off, serving the #1559/#1755 reference that the
   `reported-kg-factor-price` screen already computes
   (`quantity_audit._sale_price_reference`), never where a survey, reported,
   shipped, survey-median or metric factor exists, disclosed per row; default
   frames byte-identical.

## §2 Existing machinery (this task's area)

| symbol | path:line (base) | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| `_screen_reported_factors` | `transformations.py` | the three refusal rules | `test_crop_kg_factor.py`, `test_shipped_factors.py` | extend: rules factored into `_reported_factor_rules`, screen unchanged in behaviour |
| `_shipped_factor_lookup` | `transformations.py` | joins a shipped kg table on (crop, condition, u[, region]) | `test_shipped_factors.py` | reuse (docstring corrected: returns three values) |
| `harvest_kg_factors` / `harvest_kg` / `yield_kg` | `transformations.py` | crop kg ladder, `KG_FACTOR_LAYERS` partition | `test_crop_kg_factor.py`, `test_crop_survey_kg.py`, `test_gh1755_*` | extend |
| `_survey_kg_rows_by_wave` | `transformations.py` | per-wave count helper | yes | reuse for the refusal and price-implied records |
| `quantity_audit._sale_price_reference` | `quantity_audit.py:1596-1700` | #1559/#1755 reference: median sale price per unit / median sale price per kg, `t,j,state,u` then `t,j,u`, 5 sales each side, spread <= 10 | `test_gh1755_reported_kg_factor_price.py` | **reuse, called, not copied** (#1559) |
| `audit_reported_kg_factor_price` | `quantity_audit.py:1814-1900` | the screen that reads the reference and band 0.1-10x | yes | untouched |
| `Metrology.capeau_dercon` / `_fit_food.fit_food` | `metrology/__init__.py:345-376`, `_fit_food.py` | food entry point, equation (8) | `test_capeau_dercon.py`, `test_food_iu_api.py` | reuse its helpers (`_aligned`, `_identifiers`, `_native_units`, `_dimensions`); new sibling module for sales |
| `pack_report` / `_mapping` / `measurements` | `_contract.py:359-390`, `__init__.py:37-45, 263-330` | role-keyed report contract; `_mapping` already notes "a harvested item and its sale can have different units" | yes | reuse unchanged |
| `_capeau_dercon.estimate` | `_capeau_dercon.py:303` | admits `eligible & q>0 & v>0 & complete` | yes | reuse |
| `_purchase_gap_donors`, `PURCHASE_GAP_DONOR_CLASSES`, `PURCHASE_GAP_NON_DONOR_CLASSES` | `transformations.py:3537-3566, 4244-4290` | #2147 donor rule | `test_purchase_gap_valuation.py` | reuse, called |
| #2016 `_provenance` | `sweep/framework-small-20261221` `4eb1cf2ea` (`_fit_food.py`) | the donor rule in the food fit | on that branch | **not landed on development**: mirrored in `_fit_sales._provenance` (same record shape), no shared helper to avoid a conflict |

Prior art read: `slurm_logs/isa_backlog_2026-11-13/reports/cropkg/out/RUNG_DESIGN.md`
§§6, 10 (the 12-12 conservative rung design); `.coder/ledger/854-malawi-shipped-factors.md`;
`.coder/ledger/harvest-kg-shipped-factors.md`; `.coder/ledger/1968-harvest-missing-condition.md`;
`tests/test_gh1755_reported_kg_factor_price.py`; triage P5
(`/global/scratch/users/ligon/tmp/sue-compute/out/agw-triage/TRIAGE.org:408`).
The rulings files `rulings2/R-1968.md` / `RULINGS-post019.md` named in the lane
notes were not found; the rulings were read from the issue threads.

## §3 Definitions & conventions in force

- `KG_FACTOR_MAX = 250` kg/unit, cross-country ceiling, count-never-clip (#854).
- `crop_production.condition` / `Condition_sold`: separate answers; the sentinel
  `unknown_condition` (`data_info.yml`, crop_production `condition`).
- `Unit_sold`: the sale's own unit (`data_info.yml:1861-1947`); a harvest-u
  fallback is permitted only inside `median_price_valuation` for an NA/absent
  `Unit_sold` (#824), and is **not** used by #2210.
- Metrology `stage`, `form`, `unit` (`kg` or `L`) per `_contract.py` `BASE`.
- Derived values are first-class (CLAUDE.md "Derived Values"); a key's class
  governs donation (#2147).

## §4 Invariants & assumptions

- Default `harvest_kg_factors` / `harvest_kg` / `yield_kg` frames must be
  frame-equal to base, with the exception stated in §7 (new diagnostic columns
  and a `price_implied: 0` count key).
- `transformations.py` reaches no `build_transforms_fingerprint`; a country
  script importing a crop-kg function would fold it into
  `framework_imports_fingerprint` — `rg` finds none (Malawi and Ethiopia name
  them in docstrings only; `nigeria_harvest.native_w3_harvest_kg` calls
  `harvest_kg_factors` at read time, audit frame).
- Metrology is read-path; no country module imports it (`rg metrology
  lsms_library/countries` empty).
- Country idiosyncrasies (CONTENTS.org read): **Malawi** — the IHS5
  conversion table's Ox-Cart factors above 250 kg (Maize/unshelled/Central
  682.00 = 15.4 bags against siblings' 8.4-8.8), refused and left `none`
  because no parser reads "Ox-Cart"; the unfenced table hands IHS5 factors to
  every wave. **Mali** — 2017-18 `s7fq13d` reported factors for Charretée /
  Autre (1,000 = a tonne) / Grenier refused. **Burkina Faso** — 2014 `Y09C`
  "Autre" (656 refused, median 1,000). **Niger** — EHCVM sale-side units
  (tiya, sac) with no mass; the #1755 screen's state-matched rung.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| refusal rules | extend (`_reported_factor_rules`) | one rule set, two readers (screen and disclosure) cannot drift |
| refused record | new (`_refused_record`) | no existing per-reason count |
| price reference | reuse `_sale_price_reference` | ruling: "do not duplicate it" |
| sale fit | new module `_fit_sales.py`, helpers from `_fit_food` | `fit_food` hard-codes food keys (`s`, `j`, `u`); a sibling keeps #2016's open edits to `_fit_food.py` conflict-free |
| donor rule | reuse `_purchase_gap_donors` | carries #2016 |

## §6 Open questions for the human

### #2138
- **Q2138-1. The sold side.**  A refused `KgFactor_sold` is not exposed per
  row; `median_price_valuation` already counts it (`supplied_factor_rejected`,
  e.g. Burkina 2014: 164).  Options: (a) leave it there (done); (b) add
  `kg_sold_refused*` columns to a sale-side diagnostic.  Recommendation (a):
  the ruling names the crop kg diagnostics, which are harvest-side.  Cost of
  (b): one more read-path hunk, 0 hashes.
- No other open question: the ceiling (250), the 682.00 refusal and the
  served kilograms are ruled.

### #2210
- **Q2210-1. The dimension of a crop no admitted sale weighs.**  Done: `kg`
  (`_fit_sales.CROP_DIMENSION`), so its prices per reported unit are
  estimated (`native_status` `estimated`) while its price per kg and unit
  factors stay `unanchored`.  The food entry point instead leaves such a
  cell's `unit` missing and fits nothing.  Options: (a) `kg` (done); (b) as
  food.  Recommendation (a): the ruling says the entry point must "work for
  crops that cannot be converted to kilograms", and (b) fits nothing for
  them.  Cost 0 (read path).
- **Q2210-2. A sale with no `Unit_sold`.**  Done: kept in the attached report,
  enters no fit, counted (`options['without_unit']`, after Q2210-5's fix:
  Uganda 9,702 of 53,861 sales, Ethiopia 3,602 of 18,604, Nigeria 150, Mali
  41, Burkina Faso 18, Niger 14, Malawi 4, Tanzania 1).  Option: #824's
  harvest-`u` fallback (`median_price_valuation` uses it for an NA
  `Unit_sold`).  Recommendation: no -- "never touch harvest"; mutant 2210-M4
  pins it.  But Uganda's and Ethiopia's shares (18% and 19%) put it beside
  Q2210-6 as the largest losses, so it is worth a ruling.  Where they fall:
  Uganda 2005-06 6,867 and 2010-11 1,643 (the `a5aq7c` defect in
  `Uganda/_/CONTENTS.org`); Ethiopia 2013-14 2,026, 2015-16 736.
- **Q2210-3. Malawi's attachment keys that overrule a stated sale basis.**
  `sale-basis-from-price-overrule` and `contradiction-price-harvest` decide a
  sale's shelled/unshelled basis from OTHER households' prices; the amount is
  the seller's own.  The donor rule (#2147 classes) concerns amounts, so these
  sales train today, as every reviewed crop sale key does
  (`REVIEWED_OWN_SALE_KEYS` in the test, 27 keys).  Options: (a) keep (done);
  (b) classify the two keys `suspect-lot` for this fit.  Measured on the
  Malawi fit (`ckg-fs4`): 4 sales carry `sale-basis-from-price-overrule` and
  102 `contradiction-price-harvest`, of 38,987 sales (the other keys:
  `sale-basis-unknown-wildcard` 4,166, `sale-other-unit-single-row` 3,773,
  `sale-basis-unresolved` 341, `sale-basis-no-reference` 296,
  `contradiction-price-sale` 215, `cowpea-from-crop-text` 137,
  `sale-basis-not-applicable` 114, `sale-basis-from-price` 38).  Recommendation (a): the
  form, not the value, is at stake, on 106 sales.  Cost of (b):
  a one-line map entry plus a test; 0 hashes.
- **Q2210-4. `unclassified_by_key` is noisy.**  `Derivation` is row-level, so
  a sale's row also carries harvest keys (Niger `survey-kg-estimate` 1,265,
  `tia-grain-nsu` 748); `_purchase_gap_donors` lists every unlisted key as
  unclassified, exactly as for purchases (#2016); Malawi's
  `cowpea-from-crop-text` (137, which names the crop) is another.  Left as is (one helper, one
  meaning); the drift test is restricted to keys whose `columns` include
  `Value_sold`.
- **Q2210-5. What counts as a sale (changed after the first measurement).**
  The first fits counted a row with ANY non-null `Quantity_sold` or
  `Value_sold` as a sale, so a recorded "sold none" (0 for 0) became a report:
  Uganda 150,282 "sales" of 156,351 rows, 106,114 of them with no unit.  Now a
  sale is a row with a positive `Quantity_sold` or a positive `Value_sold`, and
  a sale whose native key is incomplete (a missing index value) is left out and
  counted (`options['incomplete_keys']`), because the report must link back to
  its row: Burkina Faso's first fit raised on such keys.  Options: (a) positive
  (done); (b) non-null.  Recommendation (a): a 0 sold for 0 says the household
  sold nothing, which is a harvest fact.  A row with a positive value and a 0
  quantity (or the reverse) is still a report, and `estimate` refuses it
  (`q>0 & v>0`), so it is counted in `sales` and not in `observations`.
  Cost 0 (read path).

- **Q2210-6. A crop whose metric sales state two dimensions.**  The
  dimension rule is the food entry point's (`_fit_food._dimensions`): a
  non-metric unit takes the one dimension the crop's admitted metric sales
  state (a unit stating a size, `Kg` or `Tin (20 lts)`, is metric here); where
  they state a mass AND a volume, it gets none and fits nothing.
  `CROP_DIMENSION` (`kg`) fills only a crop with NO metric sale.  Measured
  (`ckg-gap4`, every sale left out classified): Nigeria 7,632 of 18,481 sales
  (Maize 2,735, Yam 1,816, Cassava 1,181, ...) and Uganda 8,386 of 53,861
  (Matoke 6,134, Banana Beer 674, Sweet Bananas 585, ...).  None in Ethiopia,
  Mali, Burkina Faso (`ckg-gap4`) or Malawi, Niger, Tanzania (`ckg-gap2`: every
  sale with a unit, a positive quantity and a positive value is admitted).
  Every other exclusion is Q2210-2's or a sale with no positive quantity or
  no positive value (Uganda 119, Mali 87, Nigeria 45, Ethiopia 41, Burkina
  Faso 37, Niger 27, Malawi 25, Tanzania 1).  The last three come from
  `ckg-gap2`, which classified quantity and value before the unit, so they
  include those countries' few sales with no unit (Niger leaves out 27 sales
  in all, 14 of them also without a unit); the first five are `ckg-gap4`'s,
  unit first.
  **What it costs, and why this is the lead #2210 question.**  A sale left out
  this way gets no price at all, not even a price per reported unit, so the
  P5 promise that a crop "that cannot be converted to kilograms" still gets
  monetary prices fails for these crops' `Sack/Bag`, bunch and basin sales:
  41% of Nigeria's sales (maize, yam, cassava, sorghum) and 16% of Uganda's
  (matoke above all).  **The volume side is often a handful of sales**
  (`ckg-dims`, the admitted sized sales of the affected crop-form cells):
  Nigeria 1,391 in a mass against 49 in a volume -- Maize 441 kg / 2 L, Yam
  351 / 1, Cassava 243 / 2, Sorghum 219 / 1, Soya 84 / 1, Kola 25 / 1, Onions
  17 / 1, and Palm oil the exception, 11 / 40 -- so a single litre sale of
  yam removes 1,816 yam sales from the fit.  Uganda: 24,782 against 7,226, the
  volume side real measures (`Plastic Basin (15 lts)` 4,410, `Tin (Debe) (20
  lts)` 2,650): Cassava 1,918 / 401, Ground Nuts 1,464 / 535, Sweet Potatoes
  932 / 375, Matoke 90 / 20, Sweet Bananas 1 / 2.
  Options: (a) the food rule (done; a caller can pass `unit=`); (b) for crops,
  `kg` whenever any admitted sale states a mass (Nigeria's palm oil would go
  to kilograms against 40 litre sales); (c) the dimension most of the crop's
  admitted sized sales state (every listed crop to `kg` except palm oil and
  Uganda's sweet bananas, to litres); (d) (c) with a floor, say the minority
  side under a stated share.  No recommendation from me: (a) keeps one rule
  for both entry points but contradicts the P5 promise for these crops; (c)
  fits what the data show.  Under (b)-(d) a sized sale keeps its own
  dimension; only units stating no size are assigned.  Cost of any: a few
  lines in `_fit_sales`, read path, 0 hashes.

### #1559
- **Q1559-1. The 250 kg ceiling on the rung.**  Done: an offer above
  `KG_FACTOR_MAX` is refused, left `none` and counted
  (`refused_above_max`).  The brief says "Q5's 250 kg ceiling stays (ruled
  'Keep 250 kg for now')", and RUNG_DESIGN Q5 posed that ceiling "for the rung
  and, under Q0, for the survey's own `s7fq13d`".  The 2026-12-13 Q5 ruling on
  the thread (a unit-class ceiling: carts, granaries and `Autre` exempt) is not
  built, so the rung is held to the cap every other inferred factor meets.
  Options: (a) the cap (done); (b) no cap on the rung, counted only (the
  first build); (c) the 12-13 unit-class list, when it lands, for the rung
  too.  Measured (§7): what (b) would add.  Recommendation (a) now, (c) with
  the unit-class list.  Cost 0 hashes either way.
- **Q1559-2. The 0.1-10x band.**  The brief lists it with the reference.  In
  #1755 the band compares a row's REPORTED factor with the reference; a row
  the rung can serve has no accepted factor of its own, so there is nothing to
  compare and the band serves no role.  The record carries it
  (`band: [0.1, 10.0]`) so the reader sees the reference's full spec.
  A row with a REFUSED factor is withheld (Q1559-3) whether or not its refused
  factor lies inside the band.  Options: (a) as done; (b) serve a refused row
  whose refused factor lies within the band of the offer.  Recommendation (a):
  (b) would let the price replace refused mass evidence, which #2138's ruling
  keeps refused.
- **Q1559-3. Refused evidence is withheld, not replaced.**  A row whose own
  reported or shipped factor a rule refused (Malawi's Ox-Cart 682, Mali's
  `Charretée`, Burkina's `Autre`) is not served by the rung; it stays `none`
  and is counted `withheld_refused`.  This is RUNG_DESIGN's standing design
  point ("never replace mass evidence"); it is not in the 12-21 ruling's
  words.  Options: (a) withhold (done); (b) serve.  Measured (§7).
- **Q1559-4. `price_implied: 0` in the default partition.**  With the keyword
  off, `attrs['kg_factor_sources']` gains the key `price_implied: 0` (as
  `shipped: 0` is present without a table), because callers and tests sum the
  partition over `KG_FACTOR_LAYERS`.  Every default FRAME is equal to base
  (§7); the attrs dict differs by that one zero key.  Options: (a) keep (done);
  (b) add the key only when on, which breaks the partition-sum contract for
  every caller.  Recommendation (a).
- **Q1559-7. A row that recorded no unit (checked, not a question).**  The
  advisor asked whether the rung prices a row whose `u` is the missing-unit
  sentinel (`Unknown`, `Manquant`, NA).  It cannot: the reference refuses the
  sentinel on both the sale and the harvest side
  (`quantity_audit._usable_units`, through `_unit_sentinel_mask`), so such a row
  is never offered, as the declared and shipped layers refuse it.  Measured:
  0 of the served rows in every country carry a sentinel-like `u`.  A first
  follow-up added a second mask in `harvest_kg_factors`; it could never fire,
  so it was dropped before commit, and a test now pins the reference's refusal
  (mutant 1559-M8, the reference admits the sentinel).
- **Q1559-6. Catch-all unit labels.**  The reference treats a label such as
  `Autre à préciser` or `Other (Specify)` as one unit, so the rung prices it:
  1,304 served rows (Malawi 639 at a median 20 kg, Togo 372 at 66.7 and
  767,897 kg, Ethiopia 258 at 3.1, Burkina 14, Niger 12, CotedIvoire 9).  The
  #1755 screen judges these labels the same way.  Options: (a) as done; (b)
  refuse a catch-all label, named per country as a list (as the 12-13 Q5
  ruling names its exempt units).  Recommendation (b), as a follow-up ruling:
  a price per "other" unit averages unlike containers.  Cost: one list per
  country and one mask; 0 hashes.
- **Q1559-5. The 12-12 design's stricter gates were not built.**  The ruling
  fixes the reference's gates (5 sales each side, spread at most 10), so
  RUNG_DESIGN's Q3 (window-mismatched donors), Q4 (cross-wave), Q8 (a
  household floor), Q9 (rows Site Q names) and Q10 (state-blind groundnut)
  are not gates of the rung.  §7 reports, per country, the served rows resting
  on fewer than 10 unit-side sales and the rows served by the state-blind
  `t,j,u` rung, which is what a stricter arm would remove.  No crop sale key is
  classified as another household's amount (#2210's `nondonor` is 0
  everywhere), so the donor rule would remove nothing today.

## §7 Measurements

### #2138 (cold, private roots, `5b50bfdea` + the #2138 patch, 2026-12-21)

Steps `ckg-mw1`, `ckg-mA1`, `ckg-mB1` (outputs under
`/global/scratch/users/ligon/tmp/sue-compute/out/`).  `Country(C).crop_production()`
for every wave, `harvest_kg_factors(cp)` (and for Malawi
`shipped_factors=crop_conversion_factors()` with `with_region`).

| country | refused reported (positive harvest) | by rule (kg_unit_not_one / year_like / above_max) | waves | served by today |
|---|---|---|---|---|
| Malawi (shipped table) | 4,899 shipped (4,893) | 0 / 0 / 4,899 | 2010-11 2,054; 2013-14 839; 2016-17 1,046; 2019-20 714; 2024-25 246 | `none` 4,899 |
| Mali | 2,167 (2,167) | 0 / 2 / 2,165 | 2017-18 | `survey_median` 2,167 |
| Burkina Faso | 1,130 (1,122) | 172 / 13 / 945 | 2014 | `survey_median` 1,128, `none` 2 |
| Uganda | 439 (438) | 139 / 34 / 266 | 2010-11 76 ... 2019-20 82 | `survey_median` 379, `none` 59, `metric` 1 |
| Nigeria | 11 (11) | 11 / 0 / 0 | 2019Q1 3, 2024Q1 8 | `survey_median` 11 |
| Niger, Benin, CotedIvoire, EthiopiaRHS, GhanaSPS, Guinea-Bissau, Senegal, Togo | 0 | | | |
| Ethiopia (with and without its shipped table), Tanzania | 0 | | | |
| GhanaLSS | -- | `harvest_kg_factors` raises `ValueError: expected a 'u' unit level or column` on base and head alike (its `crop_production` has no `u`) | | |

Malawi, the issue's join (`waves=['2019-20']` table on the 2019-20 frame):
714 refused positive harvests, 648 maize, 609 unshelled maize, 509 at the
682.00 factor, all `Ox-Cart`; the 30 table entries above 250 kg are all
`Ox-Cart`.  Matches the issue.

Mutants (`ckg-mu2138`, each must fail `tests/test_gh2138_refused_kg_candidates.py`):
M1 reason precedence forward -- KILLED; M2 refused value hidden -- KILLED;
M3 refused source blanked -- KILLED; M4 refused shipped weight served -- KILLED;
M5 refused reported value not exposed -- KILLED.

Tests (`ckg-t2138a`/`ckg-tall1`): `test_gh2138_refused_kg_candidates.py`,
`test_crop_kg_factor.py`, `test_shipped_factors.py`, `test_crop_survey_kg.py`,
`test_gh1755_reported_kg_factor_price.py`, `test_nigeria_safe_harvest.py`:
all pass (the cache-gated Malawi test ran cold, not skipped).


### #2210 (cold, private roots, 2026-12-21)

Steps `ckg-fs4` (`4e3981b2a` + the follow-up patch, identical in code to
`33d47ed10`) and `ckg-fs5` (`33d47ed10`), script
`scripts-cropkg/fit_sales.py`: `Metrology.capeau_dercon_sales(Country(C).crop_production(), country=C)`
(market `v`), a seeded 10% household holdout (sha256 of `C:i`, every row of
the household flagged), and a harvest-invariance check (every harvest field
x3+1, same `fit_id`).  The first fits (`ckg-fs1`/`ckg-fs2`, at `b1401168b` +
the first #2210 patch) counted a non-null sale field as a sale and are
superseded (Q2210-5); Burkina Faso raised there on its incomplete keys.

| country | rows | non-null sale rows | positive sales | incomplete keys | sales | admitted | sellers | no unit | conversions (estimated / unsupported) | unanchored native prices: cells (crops) | held out = flagged households' sales (sellers) | compared, median log ratio, within 1.25x | harvest invariant | nondonor |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Burkina Faso | 56,580 | 9,299 | 9,294 | 8 (all `v`, 2014) | 9,286 | 9,231 | 4,519 | 18 | 8,087 / 8,852 | 3,537 (45) | 943 = 943 (445) | 545, 0.000, 60.2% | yes | 0 |
| Niger | 49,042 | 7,889 | 7,857 | 0 | 7,857 | 7,830 | 3,631 | 14 | 5,388 / 5,412 | 2,124 (39) | 759 = 759 (372) | 553, 0.000, 57.3% | yes | 0 |
| Nigeria | 66,090 | 18,493 | 18,481 | 0 | 18,481 | 10,654 | 3,937 | 150 | 8,780 / 10,864 | 3,954 (60) | 1,877 = 1,877 (506) | 661, 0.000, 46.9% | yes | 0 |
| Tanzania | 16,978 | 3,872 | 3,871 | 0 | 3,871 | 3,870 | 2,184 | 1 | 5,409 / 3 | 0 (0) | 402 = 402 (218) | 283, 0.061, 39.6% | yes | 0 |
| Malawi | 196,947 | 44,731 | 38,987 | 0 | 38,987 | 38,962 | 22,352 | 4 | 53,430 / 11,942 | 4,230 (42) | 3,963 = 3,963 (2,251) | 2,648, 0.011, 42.3% | yes | 0 |
| Uganda | 156,351 | 150,282 | 53,861 | 0 | 53,861 | 35,654 | 3,787 | 9,702 | 59,075 / 1,589 | 321 (18) | 6,199 = 6,199 (417) | 2,576, 0.000, 38.9% | yes | -- (no `Derivation` keys) |
| Mali | 50,752 | 23,244 | 4,904 | 0 | 4,904 | 4,776 | 2,528 | 41 | 6,535 / 2,950 | 959 (48) | 456 = 456 (244) | 272, 0.000, 44.9% | yes | 0 |
| Ethiopia | 98,350 | 47,683 | 18,604 | 0 | 18,604 | 14,961 | 4,095 | 3,602 | 13,966 / 9,405 | 2,718 (75) | 1,894 = 1,894 (429) | 1,083, 0.000, 59.2% | yes | 0 |
"Unanchored native prices" are the crop-unit cells with a price per reported
unit and no kilogram anchor: the "crops that cannot be converted to
kilograms" of the ruling.  `nondonor` is 0 in every country: no crop sale key
is classified as another household's amount today.  "admitted" < "sales"
where a sale lacks a positive quantity or a positive value, a unit, or a
target dimension.  The non-null/positive columns show what Q2210-5 changed:
Uganda's 150,282 non-null rows hold 53,861 sales, Mali's 23,244 hold 4,904,
Ethiopia's 47,683 hold 18,604.  Nigeria's gap is different: 18,286 of its 18,481 sales carry a
positive quantity, a positive value and a unit (step `ckg-gap2`), but 7,722 of
the 7,827 left out have no target dimension (`ckg-gap3`: Maize 2,751, Yam
1,869, Cassava 1,186, Guinea corn 900, Soya beans 502, Kola nut 252, Palm oil
194, Onions 68), because their crop's admitted metric sales state both a mass
and a volume, so `_dimensions` (the food entry point's rule) leaves the
target missing (Q2210-6).  Classified (`ckg-gap4`, `scripts-cropkg/sale_gap4.py`,
on the warm `ckg-hA` root at `4bc2c3f63`; every sale left out, unit first,
then quantity, value, dimension): Uganda 9,702 no unit / 8,386 dimension / 66
no value / 53 no quantity; Nigeria 150 / 7,632 / 36 / 9; Ethiopia 3,602 / 0 /
41 / 0; Mali 41 / 0 / 78 / 9; Burkina Faso 18 / 0 / 22 / 15.  The dimension
cells' admitted sized sales by dimension (`ckg-dims`,
`scripts-cropkg/sale_dims.py`, at `28b534b3d`): Q2210-6.  "held out = flagged households' sales" checks the
holdout rule: every sale of a flagged household is withheld, including those
flagged only through a harvest row.

Mutants (`ckg-mu2210`, `tests/test_gh2210_metrology_sales.py`): M1 holdout
withholds only the flagged row -- KILLED; M2 donor rule off -- KILLED; M3 form
from the harvest condition -- KILLED; M4 missing sale unit falls back to
harvest `u` -- KILLED; M5 no crop dimension for an unanchored crop -- KILLED;
M6 harvest rows become reports -- KILLED; M7 held-out sales train -- KILLED.

Follow-up mutants (`ckg-mu2210b`): M8 a recorded 0-for-0 is a sale --
KILLED; M9 incomplete keys not left out -- KILLED; M10 incomplete keys not
counted -- KILLED.  Feature-frame mutants (`ckg-mu2210c`, the issue asks for "a
Country or Feature crop_production frame"): M11 groups ignore the country --
KILLED; M12 the crop alias `j` is not read -- KILLED.

Tests: `ckg-t2210b` (first commit): `test_gh2210_metrology_sales.py` (13,
including the cache-gated Malawi 2019-20 fit, run cold),
`test_capeau_dercon.py`, `test_metrology_provider.py`,
`test_metrology_reader.py`, `test_food_iu_api.py`: 143 passed.  `ckg-t2210d`
(follow-up): `test_gh2210_metrology_sales.py` (15), `test_capeau_dercon.py`,
`test_metrology_provider.py`: 62 passed.  `ckg-t2210e` (Feature-frame tests,
on `a3b7a06e0`): `test_gh2210_metrology_sales.py` 17 passed.

### #1559 (cold, private roots, 2026-12-21)

Steps `ckg-hA` / `ckg-hB` (head: `4e3981b2a` + the #1559 patch, the code
committed here) against `ckg-bA` / `ckg-bB` (base `5b50bfdea`), script
`scripts-cropkg/measure.py`, every crop country.  `Country(C).crop_production()`
for every wave, then `harvest_kg_factors`, `harvest_kg` and `yield_kg` (parcel
and plot grain), default, and with Malawi's and Ethiopia's shipped tables.

**Default frames, base vs head (`scripts-cropkg/compare.py`, exact
`assert_frame_equal`).**  78 artifacts, 16 countries: every one equal
(`harvest_kg_factors` after dropping #2138's five columns, which must be
present).  Benin, Burkina Faso, CotedIvoire, GhanaSPS, Guinea-Bissau, Mali,
Niger, Nigeria, Senegal, Tanzania, Togo, Uganda: `crop_production`, `hkf`,
`hk`, `yk_parcel`, `yk_plot`; Malawi and Ethiopia also `hkf_shipped`,
`hk_shipped`; EthiopiaRHS `crop_production`, `hkf`, `hk`; GhanaLSS
`crop_production` only (the ladder raises on both arms).  Attrs: the only
differences are `kg_factor_sources['price_implied'] = 0` (34 artifacts, Q1559-4)
and #2138's `kg_factor_refused` (17, ruled).

**Keyword on** (same call, `price_implied=True`).  "Unchanged" checks that
every row the rung does not serve keeps its source and factor exactly; it holds
in every country.

| country | served (positive harvest) | kg added | harvest_kg off -> on | state-matched / `t,j,u` | by wave | refused above 250 (kg offered) | withheld (own factor refused) | < 10 unit-side sales |
|---|---|---|---|---|---|---|---|---|
| Malawi | 25,669 (25,623) | 8,983,418 | 47.34M -> 56.33M | 16,437 / 9,232 | 2010-11 4,459; 2013-14 1,274; 2016-17 4,912; 2019-20 8,723; 2024-25 6,301 | 2,435 `Ox-Cart` (2.84M) | 0 | 2,704 |
| Malawi, shipped table | 6,945 (6,934) | 2,267,036 | 49.40M -> 51.66M | 1,134 / 5,811 | 2010-11 2,181; 2013-14 109; 2016-17 966; 2019-20 1,839; 2024-25 1,850 | 388 `Ox-Cart` (0.57M) | 2,746 `Ox-Cart` (offer median 425 kg) | 658 |
| Burkina Faso | 10,438 | 7,570,537 | 22.36M -> 29.93M | 8,461 / 1,977 | 2018-19 9,245; 2021-22 1,193 | 437 `Autres (à préciser)` (1.27M) | 0 | 92 |
| Ethiopia | 11,096 | 1,812,554 | 9.14M -> 10.96M | 0 / 11,096 | 2015-16 7,468; 2018-19 2,077; 2021-22 1,551 | 0 | 0 | 3,195 |
| Ethiopia, shipped table | 1,600 | 67,363 | 13.04M -> 13.11M | 0 / 1,600 | 2015-16 603; 2018-19 332; 2021-22 665 | 0 | 0 | 457 |
| CotedIvoire | 5,280 | 9,469,474 | 25.40M -> 34.87M | 0 / 5,280 | 2021-22 | 76 (`Autres`, cocoa `Tine`; 20.3M) | 0 | 25 |
| Togo | 3,620 | 2,693,117 | 6.72M -> 9.42M | 0 / 3,620 | 2021-22 | 0 | 0 | 50 |
| Uganda | 1,692 | 2,039,620 | 45.92M -> 47.94M | 1,514 / 178 | 2009-10 | 0 | 0 | 119 |
| Benin | 654 | 365,064 | 78.83M -> 79.20M | 0 / 654 | 2021-22 | 61 (`Tricycle`, `Bâchée`; 0.12M) | 0 | 57 |
| Mali | 630 | 1,248,345 | 54.60M -> 55.85M | 45 / 585 | 2014-15 164; 2018-19 454; 2021-22 12 | 363 (`Cart (donkey)` 309, `Charretée` 54; 0.91M) | 0 | 181 |
| Niger | 251 | 59,923 | 7.81M -> 7.87M | 22 / 229 | 2011-12 24; 2014-15 66; 2018-19 161 | 0 | 0 | 40 |
| Nigeria | 100 (99) | 474,836 | 45.32M -> 45.79M | 0 / 100 | 2011Q1 2; 2013Q1 3; 2016Q1 95 | 92 `Pick-up` (0.37M) | 0 | 9 |
| Tanzania, EthiopiaRHS, GhanaSPS, Guinea-Bissau, Senegal | 0 | 0 | | | | 0 | 0 | |
| GhanaLSS | -- (the ladder raises on base and head) | | | | | | | |

Every served row came from `none` (`served_from`).  Cross-check against the
12-12 memo's simulation (RUNG_DESIGN §10 Q1): Niger 24 / 66 / 161 exactly, and
Mali 2014-15 / 2018-19 / 2021-22 164 + 54 = 218, 454 + 309 = 763, 12 -- the
memo's 218 / 763 / 12 once the cap's refusals are added back.  The cap refuses
only carts, pick-ups, tricycles, a `Bâchée`, catch-all `Autre(s)` and one
cocoa `Tine` at 1,000 kg: the unit classes the 12-13 Q5 ruling would exempt,
plus the last.  Per-row served frames: `out/ckg-h{A,B}/head/{C}.{default,shipped}.served.parquet`.

The interim run without the cap (the first build, steps `ckg-mw1` / `ckg-mA1`
/ `ckg-mB1`) served the refused-above-250 rows too: Malawi 28,104, Burkina
10,875, Benin 715, CotedIvoire 5,356 (29.8M kg added, against 9.47M now).

**Hashes.**  Stash-style probe of the whole head (`ckg-hp1559`: `4e3981b2a` +
the #1559 and #2210-follow-up patches, `scripts-cropkg/probe_patch.sh`) against
base (`ckg-hp-base`): 0 of 559 `_table_cache_hash`, 0 of 2,345
`Wave._input_hash`, 0 of 45 `build_transforms_fingerprint`, 0 of 38
`framework_imports_fingerprint`.  Positive control (`ckg-hp-ppos`, a no-op in
`food_kg_factors` at base): 75 / 503 / 0 / 3 (Ethiopia, GhanaLSS, Uganda).
No country re-warms.  `ckg-hp2210` (the first #2210 commit) also 0 / 0 / 0 / 0.

**Mutants** (`ckg-mu1559`, `tests/test_gh1559_price_implied_rung.py`): M1 on by
default -- KILLED; M2 refused evidence replaced -- KILLED; M3 serves over every
layer below `survey_kg` -- KILLED; M4 `harvest_kg` drops the keyword -- KILLED;
M5 `yield_kg` drops the keyword -- KILLED; M6 the offer differs from the
screen's reference -- KILLED; M7 the cap not applied to the rung -- KILLED.
Follow-up (`ckg-mu1559d`; the runner now runs the mutated files' tests
unmutated first, and that baseline passed, 14 of 14): M8 the reference admits
the missing-unit sentinel (`quantity_audit._usable_units`) -- KILLED.  A first
pair (`ckg-mu1559b`, for the dropped second mask, Q1559-7) is void: its test
failed unmutated, which the runner did not then check.  Every other mutant
above was run against test files that passed unmutated in their own step
(`ckg-t2138a`, `ckg-t2210a`-`e`, `ckg-t1559a`).

**Tests** (`ckg-t1559a`, cold private root, `-n 2 --dist=loadfile`):
`test_gh1559_price_implied_rung.py`, `test_crop_kg_factor.py`,
`test_shipped_factors.py`, `test_gh2138_refused_kg_candidates.py`,
`test_crop_survey_kg.py`, `test_gh1755_reported_kg_factor_price_screen.py`,
`test_gh1559_survey_kg_price_screen.py`, `test_quantity_screen.py`: 244
passed, 1 skipped (`test_quantity_screen.py`'s warm-Tanzania test, which needs
a warm cache).

---
### Phase 3 — verification

- `git diff --check 5b50bfdea...HEAD`: clean.
- Commits: `b1401168b` (#2138), `4e3981b2a` and `33d47ed10` (#2210),
  `a3b7a06e0` (#1559), `4bc2c3f63` (#2210, Feature-frame tests, ledger),
  `8eb5ec998` (#1559, sentinel test), `3289bf812` (#2210, `CONTENTS.org`
  entries, API page, ledger), `28b534b3d` and the ledger commit after it.
  Follow-ups are new commits because a published commit is never amended.
  Since `a3b7a06e0` only tests, docs, `CONTENTS.org` and the ledger changed:
  `git diff --stat a3b7a06e0..HEAD -- '*.py'` lists only
  `tests/test_gh1559_price_implied_rung.py` and
  `tests/test_gh2210_metrology_sales.py`.
- Hashes at the full head: 0 of 559 / 2,345 / 45 / 38; positive control 75 /
  503 / 0 / 3.  No country re-warms.  `CONTENTS.org` and the ledger are not
  build inputs.
- Default frames: 78 artifacts in 16 countries equal to base (above).
- Mutants: #2138 5 of 5, #2210 12 of 12, #1559 8 of 8 killed (25).
- Hashes again at `4bc2c3f63` (`ckg-hp1559b`, with an edit inside
  `harvest_kg_factors` applied): 0 of 559 / 2,345 / 45 / 38.
- Wide test run (`ckg-twide`): the 69 test files that name `harvest_kg`,
  `yield_kg`, `KG_FACTOR_LAYERS`, `_sale_price_reference`, `quantity_audit`,
  `capeau_dercon` or `metrology`, plus `test_feature_attrs_carriers.py` and
  `test_build_transform_hash.py`, against `4bc2c3f63` + a draft of the
  follow-up: 2,943 passed, 2 skipped, 1 xfailed, 1 failed -- the draft
  sentinel test, whose premise was wrong (Q1559-7).  Rerun at `3289bf812`
  with no patch (`ckg-twide2`, private root `ckg-hA`, `-n 6
  --dist=loadfile`): 2,944 passed, 2 skipped, 1 xfailed, 0 failed.
- Search: GitNexus did not connect (connection closed); call sites swept with
  `rg` (`harvest_kg_factors`, `harvest_kg`, `yield_kg`, `KG_FACTOR_LAYERS`,
  `_KG_DISCLOSURE_ATTRS`, `_sale_price_reference`, `capeau_dercon`).  No
  country script imports a crop-kg function or Metrology; the one read-time
  caller, `nigeria_harvest.native_w3_harvest_kg`, calls `harvest_kg_factors`
  without the keyword and so is unchanged.

**merge-tree** (`git merge-tree --write-tree`, first at head `a3b7a06e0`,
again at `3289bf812`, refs re-fetched 2026-12-21): clean against
`origin/development` (`094e4e68c`), `input-partial-20261220` (#2223),
`framework-small-20261221` (#2016), `missing-code-decisions-20261221` (it
conflicted at the first fetch, on Mali and Nigeria `CONTENTS.org`; the branch
has moved), `trivial-20261221`, `uganda-rulings-20261220`,
`cache-20261220`, `labor-gate-20261220`, `a5-sale-screen-20261220`,
`tanzania-nps-plots-20261221`, `agw-docs-20261221`,
`agw-ehcvm-malawi-20261221` and the rest not named below.  Conflicts, all
textual, none semantic except the first:

1. `framework-20261220`, `framework-g123-20261220`,
   `framework-g13-fix-20261221` (#2128): `transformations.py` (four hunks) and
   `tests/test_crop_kg_factor.py`.  Both sides add columns to
   `harvest_kg_factors`' output and its column-list test, and both add to the
   `_KG_DISCLOSURE_ATTRS` block: keep both.  **Order matters in one hunk**:
   #2128's report-only `kg_used_off_label` judges the SERVED factor
   (`resolved`, `source`).  Put this branch's #1559 block BEFORE it, so that
   under `price_implied=True` the price-implied factor is judged like any
   other served factor; with the keyword off the order makes no difference.
   The attrs docstring count ("Six tallies ... seven under
   `price_implied=True`") must be recounted after #2128's attr joins.
2. `ethiopia-kg-20261221`, `ethiopia-followup-20261221`, `agw-consumption`,
   `agw-nigeria-niger`, `agw-participation-note`, `agw-uganda`,
   `plot-labor-keys`, `crop-disposition`: `AGENTS.md`, adjacent lines of the
   Site Q table (this branch edits the reported-`KgFactor` row, they edit the
   `scope` row below it): keep both rows as each side wrote them.
3. `CONTENTS.org` end-of-file appends (both sides add a dated entry):
   `uganda-u15-20261220` (Uganda, since this branch's #2210 entry),
   `crop-disposition`
   (Burkina Faso, Ethiopia, Mali), `ehcvm-b-20261220` (Benin, CotedIvoire,
   Togo), the framework branches (Burkina Faso), the Ethiopia/agw branches
   (Ethiopia): keep both entries.
4. `followups-20261219` and `review-followups-20261219` already conflict
   with `origin/development` on the same files (`AGENTS.md`, both Metrology
   docs pages, Uganda `CONTENTS.org`, `tests/test_metrology_reader.py`); not
   this branch's.

## §8 Draft PR body (unposted)

Base `development`, head `sweep/crop-kg-20261221`.  Title: "Crop kg: refused
candidates shown, an opt-in price-implied rung; Metrology crop sales (#2138,
#2210, #1559)".

```markdown
Resolves #2138.  Addresses #2210 and #1559 (residuals at the end).

Three rulings of 2026-12-21, each in its own commits (a follow-up is a new
commit, never an amendment).  Nothing served by
default moves: 78 default frames (`crop_production`, `harvest_kg_factors`,
`harvest_kg`, `yield_kg` at both grains, and Malawi's and Ethiopia's
shipped-table calls) in 16 crop countries are equal to base `5b50bfdea`, cold,
in private data roots.  Hashes: 0 of 559 table / 2,345 wave / 45 btf / 38
framework-import fingerprints (positive control, a no-op in
`food_kg_factors`: 75 / 503 / 0 / 3).  No country re-warms.

## #2138: show the refused crop kg candidate (ruling (b)) -- `b1401168b`

`harvest_kg_factors` now carries, per row, the reported or shipped kg-per-unit
factor its screen refuses and why: `kg_reported_refused(_reason)`,
`kg_shipped_refused(_reason)` and `kg_shipped_refused_source` (the table's
`Source`), plus `attrs['kg_factor_refused']` by reason and wave.  The rules
are factored into one helper, so the screen and the disclosure cannot
disagree.  Served kilograms, the 250 kg ceiling and the refusal of Malawi's
682 kg Maize/unshelled/Central Ox-Cart factor do not change.

Refused, cold: Malawi with the IHS5 table 4,899 (all `above_max`, all
`Ox-Cart`; on the issue's 2019-20 join 714, 648 maize, 609 unshelled, 509 at
682.00, as the issue says); Mali 2,167; Burkina Faso 1,130; Uganda 439;
Nigeria 11; every other crop country 0.

## #2210: `Metrology.capeau_dercon_sales` (P5) -- `4e3981b2a`, `33d47ed10`, `4bc2c3f63`, `3289bf812`

A sibling of `capeau_dercon` for the `('crop_production', 'sale')` role: a
Country or Feature `crop_production` frame in, each row with a positive
`Quantity_sold` or `Value_sold` one report (its own `Unit_sold`,
`Condition_sold` as the form, the crop as the good, `stage='farmgate'`),
linked back to its row.  No harvest field enters a record; a crop no sale
weighs still gets a price per reported unit (`native_price`) while its price
per kilogram stays `unanchored`.  **But** a crop whose sized sales state both
a mass and a volume gets NO price for its sales in units stating no size
(Q2210-6 below): 41% of Nigeria's sales and 16% of Uganda's.  `eligible` / `holdout` / `groups` as for
purchases: holding out any row of a household, a harvest row included,
withholds every one of its sales.  The manifest counts sales, admitted sales
and sellers, sales with no unit, and sales on an incomplete key.  The donor
rule of #2147/#2016 applies: a sale value a `Derivation` key marks as
estimated from other households trains nothing (none does today; the 27 crop
sale keys are reviewed in the test).

Cold fits (market `v`, a seeded 10% household holdout, harvest-invariance
check): Malawi 38,987 sales / 38,962 admitted / 22,352 sellers; Uganda 53,861 /
35,654 / 3,787; Ethiopia 18,604 / 14,961 / 4,095; Nigeria 18,481 / 10,654 /
3,937; Burkina Faso 9,286 / 9,231 / 4,519; Niger 7,857 / 7,830 / 3,631; Mali
4,904 / 4,776 / 2,528; Tanzania 3,871 / 3,870 / 2,184.  Held-out sales equal
the flagged households' sales in every country; the fit is unchanged when
every harvest field is perturbed.

## #1559: an opt-in price-implied crop kg rung -- `a3b7a06e0`, `8eb5ec998`

`harvest_kg_factors(price_implied=False)` (passed through `harvest_kg` and
`yield_kg`).  On, a row every other layer left `none` is served, as the new
layer `price_implied`, at the reference the #1755 screen already computes
(`quantity_audit._sale_price_reference`, called, not copied).  It never serves
where a survey, reported, shipped, survey-median, metric or declared factor
exists; it withholds a row whose own factor a rule refused; it refuses an
offer above 250 kg.  A row that recorded no unit is never offered (the
reference refuses the missing-unit sentinel).  Per-row
`kg_price_*` columns and `attrs['kg_price_implied']`.

Keyword on, cold: Malawi 25,669 rows (+8.98M kg), Ethiopia 11,096 (+1.81M),
Burkina Faso 10,438 (+7.57M), CotedIvoire 5,280 (+9.47M), Togo 3,620
(+2.69M), Uganda 1,692 (+2.04M), Benin 654, Mali 630, Niger 251, Nigeria 100;
Tanzania, EthiopiaRHS, GhanaSPS, Guinea-Bissau, Senegal 0.  The cap refuses
only carts, pick-ups, tricycles and catch-all units (Malawi 2,435 `Ox-Cart`)
and one cocoa `Tine` at 1,000 kg.  Niger's and Mali's counts reproduce the
12-12 design memo's simulation exactly once the cap's refusals are added back.

## Tests and mutants

`test_gh2138_refused_kg_candidates.py`, `test_gh2210_metrology_sales.py`,
`test_gh1559_price_implied_rung.py`; and every test file that names the crop
kg ladder, `quantity_audit` or Metrology (69 files, with
`test_feature_attrs_carriers.py` and `test_build_transform_hash.py`):
2,944 passed, 2 skipped, 1 xfailed, 0 failed.  25 mutants, all killed, each against tests that pass unmutated.

## Merging

Textual conflicts only, listed in the ledger (Phase 3): with the framework
branches, keep both column sets and put the #1559 block before #2128's
`kg_used_off_label` report so that report judges a price-implied factor too.

## Residuals (ledger section 6)

- #1559 Q1559-1: the 250 kg cap on the rung (applied); the 12-13 unit-class
  ceiling, when built, should decide the rung's carts too.
- #1559 Q1559-6: catch-all units (`Autre à préciser`, `Other (Specify)`) are
  priced as one unit, 1,304 rows; recommend refusing them by a per-country list.
- #1559 Q1559-5: the memo's stricter gates (household floor, window donors,
  Site Q rows, state-blind crops) were not built, per the ruling.
- #2210 Q2210-6 (the lead question): Nigeria leaves 7,632 of 18,481 sales
  and Uganda 8,386 of 53,861 with no price at all, because the crop's sized
  sales state both a mass and a volume and the food rule then names no
  dimension.  In Nigeria the volume side is one or two sales per crop (Yam
  351 kg / 1 L, Maize 441 / 2); palm oil is the exception.  Options: the food
  rule, `kg` wherever a mass is stated, or the majority dimension.
- #2210 Q2210-2: a sale with no `Unit_sold` fits nothing (Uganda 9,702,
  Ethiopia 3,602); the harvest unit is not borrowed.
- #2138 Q2138-1: the sold side's refused factor stays counted in
  `median_price_valuation`, not shown per row.

Sue (crop-kg owner)

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

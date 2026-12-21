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
  enters no fit, counted (`options['without_unit']`: Malawi 5,748, Nigeria 162,
  Niger 46).  Option: #824's harvest-`u` fallback (`median_price_valuation`
  uses it for an NA `Unit_sold`).  Recommendation: no -- "never touch
  harvest"; mutant 2210-M4 pins it.
- **Q2210-3. Malawi's attachment keys that overrule a stated sale basis.**
  `sale-basis-from-price-overrule` and `contradiction-price-harvest` decide a
  sale's shelled/unshelled basis from OTHER households' prices; the amount is
  the seller's own.  The donor rule (#2147 classes) concerns amounts, so these
  sales train today, as every reviewed crop sale key does
  (`REVIEWED_OWN_SALE_KEYS` in the test, 27 keys).  Options: (a) keep (done);
  (b) classify the two keys `suspect-lot` for this fit.  Measured on the
  Malawi fit: 4 sales carry `sale-basis-from-price-overrule` and 102
  `contradiction-price-harvest`, of 44,731 sales.  Recommendation (a): the
  form, not the value, is at stake, on 106 sales.  Cost of (b):
  a one-line map entry plus a test; 0 hashes.
- **Q2210-4. `unclassified_by_key` is noisy.**  `Derivation` is row-level, so
  a sale's row also carries harvest keys (Niger `survey-kg-estimate` 1,265,
  `tia-grain-nsu` 748); `_purchase_gap_donors` lists every unlisted key as
  unclassified, exactly as for purchases (#2016).  Left as is (one helper, one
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
  state; where they state a mass AND a volume, it gets none and fits nothing.
  `CROP_DIMENSION` (`kg`) fills only a crop with NO metric sale.  Measured:
  Nigeria leaves 7,722 of 18,481 sales out this way (Maize 2,751, Yam 1,869,
  Cassava 1,186, ...); every other country fitted admits all but a handful.
  Options: (a) as food (done; a caller can pass `unit=`); (b) for crops, prefer
  `kg` whenever any admitted sale states a mass; (c) a majority rule.
  Recommendation (a): one rule for both entry points; (b) would put every
  non-metric unit of such a crop on kilograms although the survey measures
  some of its sales by volume (a metric sale keeps its own dimension under
  either rule).  But Nigeria's loss is large, so it is the human's call.  Cost of
  (b): a few lines in `_fit_sales`, read path, 0 hashes.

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
where a sale lacks a positive quantity AND a positive value, a unit, or a
target dimension.  The non-null/positive columns show what Q2210-5 changed:
Uganda's 150,282 non-null rows hold 53,861 sales, Mali's 23,244 hold 4,904,
Ethiopia's 47,683 hold 18,604.  Nigeria's gap is different: 18,286 of its 18,481 sales carry a
positive quantity, a positive value and a unit (step `ckg-gap2`), but 7,722 of
the 7,827 left out have no target dimension (`ckg-gap3`: Maize 2,751, Yam
1,869, Cassava 1,186, Guinea corn 900, Soya beans 502, Kola nut 252, Palm oil
194, Onions 68), because their crop's admitted metric sales state both a mass
and a volume, so `_dimensions` (the food entry point's rule) leaves the
target missing (Q2210-6).  "held out = flagged households' sales" checks the
holdout rule: every sale of a flagged household is withheld, including those
flagged only through a harvest row.

Mutants (`ckg-mu2210`, `tests/test_gh2210_metrology_sales.py`): M1 holdout
withholds only the flagged row -- KILLED; M2 donor rule off -- KILLED; M3 form
from the harvest condition -- KILLED; M4 missing sale unit falls back to
harvest `u` -- KILLED; M5 no crop dimension for an unanchored crop -- KILLED;
M6 harvest rows become reports -- KILLED; M7 held-out sales train -- KILLED.

Follow-up mutants (`ckg-mu2210b`): M8 a recorded 0-for-0 is a sale --
KILLED; M9 incomplete keys not left out -- KILLED; M10 incomplete keys not
counted -- KILLED.

Tests: `ckg-t2210b` (first commit): `test_gh2210_metrology_sales.py` (13,
including the cache-gated Malawi 2019-20 fit, run cold),
`test_capeau_dercon.py`, `test_metrology_provider.py`,
`test_metrology_reader.py`, `test_food_iu_api.py`: 143 passed.  `ckg-t2210d`
(follow-up): `test_gh2210_metrology_sales.py` (15), `test_capeau_dercon.py`,
`test_metrology_provider.py`: 62 passed.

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

**Tests** (`ckg-t1559a`, cold private root, `-n 2 --dist=loadfile`):
`test_gh1559_price_implied_rung.py`, `test_crop_kg_factor.py`,
`test_shipped_factors.py`, `test_gh2138_refused_kg_candidates.py`,
`test_crop_survey_kg.py`, `test_gh1755_reported_kg_factor_price_screen.py`,
`test_gh1559_survey_kg_price_screen.py`, `test_quantity_screen.py`: 244
passed, 1 skipped (`test_quantity_screen.py`'s warm-Tanzania test, which needs
a warm cache).

---
### Phase 3 — verification

(filled at the end)

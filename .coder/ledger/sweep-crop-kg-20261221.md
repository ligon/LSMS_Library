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
| GhanaLSS | -- | `harvest_kg_factors` raises `ValueError: expected a 'u' unit level or column` (no `u`; base too, see the base arm) | | |
| Ethiopia, Tanzania | (pending, step `ckg-mA1`) | | | |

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


### #2210 (cold, private roots, `b1401168b` + the #2210 patch, 2026-12-21)

Steps `ckg-fs1`, `ckg-fs2` (`scripts-cropkg/fit_sales.py`):
`Metrology.capeau_dercon_sales(Country(C).crop_production(), country=C)`
(market `v`), a seeded 10% household holdout (sha256 of `C:i`, every row of
the household flagged), and a harvest-invariance check (every harvest field
x3+1, same `fit_id`).

| country | rows | sales | admitted | sellers | no unit | conversions (estimated / unsupported) | unanchored native prices: cells (crops) | held out: sales = flagged households' sales (sellers) | compared, median log ratio, within 1.25x | harvest invariant |
|---|---|---|---|---|---|---|---|---|---|---|
| Malawi | 196,947 | 44,731 | 38,962 | 22,352 | 5,748 | 53,430 / 22,565 | 4,230 (42) | 4,570 = 4,570 (2,490) | 2,648, 0.011, 42.3% | yes |
| Niger | 49,042 | 7,889 | 7,830 | 3,631 | 46 | 5,388 / 5,457 | 2,124 (39) | 762 = 762 (372) | 553, 0.000, 57.3% | yes |
| Nigeria | 66,090 | 18,493 | 10,654 | 3,937 | 162 | 8,780 / 10,873 | 3,954 (60) | 1,880 = 1,880 (507) | 661, 0.000, 46.9% | yes |

"Unanchored native prices" are the crop-unit cells with a price per reported
unit and no kilogram anchor: the "crops that cannot be converted to
kilograms" of the ruling.  `nondonor` is 0 in every country: no crop sale key
is classified as another household's amount today.  Admitted < sales where a
sale lacks a positive quantity or value, a unit, or a complete key.

Mutants (`ckg-mu2210`, `tests/test_gh2210_metrology_sales.py`): M1 holdout
withholds only the flagged row -- KILLED; M2 donor rule off -- KILLED; M3 form
from the harvest condition -- KILLED; M4 missing sale unit falls back to
harvest `u` -- KILLED; M5 no crop dimension for an unanchored crop -- KILLED;
M6 harvest rows become reports -- KILLED; M7 held-out sales train -- KILLED.

Tests (`ckg-t2210b`): `test_gh2210_metrology_sales.py` (13, including the
cache-gated Malawi 2019-20 fit, run cold), `test_capeau_dercon.py`,
`test_metrology_provider.py`, `test_metrology_reader.py`,
`test_food_iu_api.py`: 143 passed.

---
### Phase 3 — verification

(filled at the end)

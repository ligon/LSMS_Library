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

4. **The maintainer's rulings of 2026-12-21 (later), on this ledger's
   questions** (coordinator message; new commits on `234c5a224`, no rebase).
   Q2210-6: the crop sale fit takes the majority dimension per crop-form
   cell, minority sizes kept in their own dimension and priced per unit, an
   exact tie converting to neither and counted -- a parameter on the shared
   rule, the food default unchanged.  Q2210-2: a sale with no `Unit_sold`
   enters the fit in the harvest record's unit, flagged
   `u_source='harvest-record'`, counted.  Q2210-3: Malawi's 106
   overruled-basis sales train nothing (#2016 donor rule).  Q1559-6: the rung
   refuses catch-all units by a per-country list.  Q1559-1: the 12-13
   unit-class ceiling on the rung only (carts and granaries uncapped; the
   catch-all `Autre` is refused by Q1559-6 instead), harvest side unchanged.
   Q1559-3: keep.  Q2138-1: show the refused sold-side factor per row.
   Constraints: 0 hashes, nothing served by default changes, both rung and
   fit opt-in or read-path.  Then: the Ethiopia follow-up's (#1959) new
   `crop_production` keys classified in this branch's reviewed-key list, and
   the combination tested.

5. **The maintainer's rulings of 2026-12-21 on this branch's three findings**
   (coordinator message; a new commit on `4c8b5c6b6`, no rebase).  Q1559-8:
   carts stay exempt from the 250 kg cap on the rung, with an upper bound: an
   offer above 682 kg (Malawi's shipped `Ox-Cart` maximum, the only published
   cart weight in the corpus) on a cart is refused, one named constant citing
   its source; report what it refuses and what each cart unit serves under
   it, and report (not act on) any country whose own evidence puts its carts
   above 682.  Harvest side unchanged.  Q2210-11: `s16cq16b` goes to a
   separate lane; this PR proceeds and its body states the 29,110 borrowed
   sales and the 6.4%.  Q1559-11: accepted as built.  The rest of §6 stands;
   the `harvest-record` token stays as it is.  Then: cold re-measure, hash
   probe, mutants, a merge with fresh GitHub `development`, the PR body.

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

### Rulings of 2026-12-21 on the three findings, as built

Commit `2c3105e3d` (the cart bound), then documentation.

- **Q1559-8 -> (c), a cart bound at 682 kg.**
  `transformations.PRICE_IMPLIED_CART_MAX_KG = 682.0`, its comment citing
  the source: the largest `Ox-Cart` weight in Malawi's shipped IHS5 crop
  conversion table (Maize / unshelled / Central,
  `Malawi/2019-20/Data/Cross_Sectional/ihs_seasonalcropconversion_factor_2020.dta`,
  read by `malawi.crop_conversion_factors`), which `Malawi/_/CONTENTS.org`
  calls "the one factor not to defend"; the table's other `Ox-Cart` weights
  run 358 to 631 kg.  So the bound is the published maximum, not a typical
  cart.  The uncapped list is split into `PRICE_IMPLIED_CART_UNITS` (Benin
  `Charrette`, Cote d'Ivoire `Charretée asine`, Malawi `Ox-Cart`, Mali `Cart
  (donkey)`, `Cart (ox)`, `Charretée`) and `PRICE_IMPLIED_GRANARY_UNITS`
  (Mali `Grenier`); `PRICE_IMPLIED_UNCAPPED_UNITS` is their union, unchanged
  in content.  On a cart, an offer above the bound is refused, reason
  `above_cart_max` (fourth in `PRICE_IMPLIED_REFUSAL_REASONS`, after
  `above_max`, which a cart never meets); 682 itself is served.  The record
  gains `refused_above_cart_max`, `above_cart_max_by_unit`,
  `uncapped_served_by_unit` and `cart_max`.  Harvest side, sold side and
  every default unchanged.
  **A granary keeps no upper bound: accepted as built** (coordinator,
  2026-12-22: the ruling bounds carts only).  I had read "a cart-class
  offer" as carts only (and no granary weight is published in the
  corpus).  It moves nothing today: no
  `Grenier` row is offered on the rung.  Mali's own `Grenier` factors (67
  reported) have a median of 100 kg and a p90 of 500, with 5 above 682 (up
  to 3,000); sold side 30, median 100, max 500.  If the bound was meant for
  granaries too, it is one line (`cart = uncapped`; mutant `cart-c` shows
  the tests catch the difference).
  Measured (§7, round 3): the bound refuses 25 Malawi `Ox-Cart` rows (24
  with the IHS5 table) and nothing anywhere else.  No country's own
  evidence plainly puts its carts above 682: Mali's reported `Charretée`
  factors (3,729) have a median of 250 kg and a p90 of 300, 30 above 682
  (max 3,000); its sold-side `KgFactor_sold` on `Charretée` (122) a median
  of 200, 4 above 682 (max 1,000).  Malawi, Benin and Cote d'Ivoire report
  no cart factor of their own, nor do Mali's `Cart (donkey)` and `Cart
  (ox)`.  No other country serves a cart label (searched by pattern, §7
  round 3); Burkina Faso's 15 undecoded 2021-22 `UML` codes and one 2014
  code could hide one.
- **Q2210-11 -> a separate lane.**  A new lane reads `Unit_sold` for Benin,
  Cote d'Ivoire, Senegal and Guinea-Bissau 2018-19 and Togo 2018.  This PR
  proceeds as built; its body states the 29,110 borrowed sales and the 6.4%
  (1,633 of 25,633 where the code lists allow the comparison) and names the
  follow-up.
- **Q1559-11 -> accepted.**  `Autre` is refused on the rung; the catch-all
  rule wins.
- **The rest of §6 stands as built** (Q1559-9 vehicles capped; Q1559-10
  harvest side unchanged; Q2210-7 to -10).  `harvest-record` is kept
  token-identical: the ruling says the vocabulary is shared with #2237, whose
  head (`7cdf5c480`) defines `recorded` and `instrument` so far.

### Rulings of 2026-12-21 (later), as built

Commits `0eb0ccbe6` (Q2210-6, Q2210-2, Q2210-3), `5e7fb8676` (Q1559-6,
Q1559-1), `6cc00271a` (Q2138-1), `57ce711af` (the Ethiopia follow-up's keys),
`a75c889af` (docs), `035294515` (`CONTENTS.org`).

- **Q2210-6 (majority dimension).**  `_fit_food._dimensions` gains
  `rule='unique'|'majority'` (`DIMENSION_RULES`); the food entry point keeps
  `'unique'` by default, the sale fit passes `'majority'`.  A unit stating a
  size keeps its own dimension (`stated.fillna(chosen)`), so a minority
  litre sale beside kilogram sales is priced per litre, never converted.  An
  exact tie gives no dimension (`idxmax(...).where(alone)`), and
  `options['dimension_ties']` counts the cells and sales.
- **Q2210-2 (borrowed unit).**  `_fit_sales._harvest_units` reads each sale
  row's harvest `u`; `_sale_units` lends it to a sale with no `Unit_sold`
  where `u` names a unit (not the missing-unit sentinel, not a currency).
  The report gains `u_source` (`recorded` / `harvest-record` / NA) and the
  manifest `options['unit_source']`; `Unit_sold` itself is never written.
  `without_unit` now counts only sales with no unit at all.
- **Q2210-3.**  `_fit_sales.SALE_DONOR_CLASSES` classifies
  `Malawi::crop_production::sale-basis-from-price-overrule` and
  `::contradiction-price-harvest` `suspect-lot` for the sale fit only.
- **Q1559-6.**  `transformations.PRICE_IMPLIED_CATCH_ALL_UNITS` (13
  countries, 15 labels, as served): the rung refuses those rows first (reason
  `catch_all`, `refused_catch_all`).  A row whose country cannot be read
  (no `country` level, column or attr) is matched against the union.
- **Q1559-1.**  `transformations.PRICE_IMPLIED_UNCAPPED_UNITS`: Benin
  `Charrette`; CotedIvoire `Charretée asine`; Malawi `Ox-Cart`; Mali `Cart
  (donkey)`, `Cart (ox)`, `Charretée`, `Grenier`.  On the rung only, those
  labels carry no 250 kg cap; every other guard stays (refused evidence is
  still withheld, Q1559-3).  With no readable country nothing is uncapped.
  The ruling (#1559 comment, 2026-12-13): "**(b), a unit-class ceiling,
  gated on a measurement first.** ... Containers keep the 250 kg cap
  (`transformations.KG_FACTOR_MAX`): sacks, basins, plates, tins, bundles.
  Units with no physical bound near 250 kg are exempt: an `Autre`/other used
  as a tonne, carts (`Charretée`) and granaries (`Grenier`).  They are named
  per country as a list of labels, not matched by a regex."  The gate it
  asks for is in §7 (round 2).
- **Q1559-3.**  Kept: refused evidence is withheld.
- **Q2138-1.**  `transformations.sold_kg_factors(crop_production)`: per row
  `kg_per_sold_unit`, `KgFactorSoldSource` (`supplied` / `sold_unit` /
  `harvest_fallback` / `none`), `kg_sold_supplied`, `kg_sold_refused` and
  `kg_sold_refused_reason`; attrs `sold_quantity_conversion` and
  `kg_sold_refused`.  The refusal rules are `_refused_factors`, the same
  helper the harvest side uses.
- **The Ethiopia follow-up (#1959, branch `sweep/ethiopia-followup-20261221`,
  head `9e1e3481f`).**  Its four new `crop_production` keys are in
  `REVIEWED_OWN_SALE_KEYS`: `kilos-plus-grams` (grams / 1000 added to
  kilograms), `birr-plus-decimal` (Birr plus its decimal field),
  `sale-quantity-in-sale-unit` (the sale's own quantity in its own unit) and
  `sect12-q7-zero-sold` (Q7 = 0 served as 0 sold).  Each is the seller's own
  answer, re-expressed; none estimates a value from other households.  The
  drift test now scans every sale column (`Quantity_sold`, `Value_sold`,
  `Unit_sold`, `Condition_sold`), not `Value_sold` alone, so a key on any of
  them must be classified or reviewed; widening it adds no key on this
  branch or on `development`.  Merge order: this PR carries the entries
  itself, so either order passes; textual conflicts with that branch are in
  `AGENTS.md` and Ethiopia's `CONTENTS.org` only.

The round-1 questions further down (Q2138-1, Q2210-2, -3, -6, Q1559-1, -3,
-6) are answered by these rulings; their text is kept as it was asked.

### Questions the 2026-12-21 rulings leave

- **Q2210-7. The `harvest-record` label.**  The ruling says "vocabulary of
  PR #2237"; #2237's code defines `U_RECORDED = 'recorded'` and
  `U_INSTRUMENT = 'instrument'` only, so `harvest-record` is a new value
  (`_fit_sales.U_HARVEST_RECORD`).  `instrument` would say the questionnaire
  fixes the sale's unit.  That holds for Uganda 2005-06, whose form asks the
  sale in no unit of its own (`FARM_CROP_COLMAPS`), and not for Togo 2018,
  whose sold unit exists but is not read (`Togo/_/CONTENTS.org`: "=Unit_sold=
  is NA on 2018, whose sold unit =s16cq16b= is not read").  Options: (a)
  `harvest-record` for every borrowed sale (done); (b) `instrument` where the
  form has no sale unit, `harvest-record` elsewhere.  Recommendation (a): it
  says where the unit came from, which is the same in both cases.
- **Q2210-8. Borrowed sales train.**  Built as ruled.  Where both kinds exist,
  a borrowed unit prices worse than a recorded one.  Each borrowed sale's own
  price per unit against the fit with every borrowed sale kept out: Uganda
  1,138 compare, median ratio 0.86, 28.7% within 1.25x (2010-11, 938 sales:
  0.80, 26.5%); Nigeria 30, 1.00, 30%; Burkina 5, 1.00, 40%.  Held-out
  recorded sales under the rulings: Uganda 38.6% of 3,178, Nigeria 48.8% of
  1,230.  In Benin, Cote d'Ivoire and Togo 2018-19, and in Senegal,
  Guinea-Bissau and GhanaSPS, every sale in the wave borrows, so that wave's
  sale prices rest entirely on the harvest unit.  A household holdout there
  judges borrowed sales against a fit trained on other borrowed sales: 44.0%
  (Benin), 50.2% (Cote d'Ivoire), 47.3% (Togo) within 1.25x, against 58.1%,
  57.3% and 51.3% for the recorded sales of 2021-22.  Options: (a) train (done); (b) price them, train nothing (a `suspect-lot`-like class).  No
  recommendation against the ruling.  In five of those waves the borrowed
  unit stands in for a sold unit the survey recorded: Q2210-11.
- **Q2210-9. Togo's dash labels.**  1,761 of Togo 2018's borrowed sales carry
  `Sac - 100 Kg` (1,458), `Sac - 50 Kg` (300) or `... au Kg`, which the unit
  grammar shared with food marks ambiguous (`_Reports.ambiguous`;
  `Sac (100 Kg)` is not), so they get no native unit and are not admitted.
  This is the shared grammar, whose food behaviour must not move here.
  Recommendation: a separate issue for the grammar.
- **Q2210-10. The majority on thin support.**  Uganda's `Sweet Bananas` fresh
  (826 unsized sales) are priced per litre because 3 sized sales are in
  `Tin (Debe) (20 lts)` (one borrowed) and 1 in kg.  Uganda's `Banana Beer`
  `unknown_condition` becomes a tie because one borrowed `Jerrican (10 lts)`
  now stands beside one recorded `Sack (100 kgs)`, and 208 of its unsized
  sales lose the kg price base gave them.  Option (d) of Q2210-6 (a floor
  on the majority) would change both.  No recommendation: the ruling is
  explicit; these are the cases it decides narrowly.
- **Q2210-11. In five EHCVM 2018-19 waves the sold unit is recorded and not
  read.**  Benin, Cote d'Ivoire, Senegal and Guinea-Bissau 2018-19 and Togo
  2018 each ship `s16cq16b`, the sold unit, beside `s16cq16a`, and it is set
  on every sale (sales with `s16cq16a` > 0: Benin 4,881 of 4,881, Cote
  d'Ivoire 9,379 of 9,379, Senegal 3,470 of 3,470, Guinea-Bissau 5,101 of
  5,101, Togo 6,279 of 6,280; `ckg-sucol`).  None of the five
  `crop_production.py` scripts reads it (Benin's, Guinea-Bissau's and Togo's
  docstrings name it); Niger 2018-19 reads the same variable as `Unit_sold`
  (GH #824).  So these waves' 29,110 borrowed units stand in for an answer
  the survey has.  How often that answer differs from the borrowed harvest
  unit (`s16cq12b`), with each file's two code lists checked first
  (`ckg-sulab`, `ckg-bencode`, at `ec910d112`):
  - Cote d'Ivoire, Guinea-Bissau, Togo: one code list for both variables
    (Togo spells five sized sacks two ways, `Sac - 100 Kg` against `Sac (100
    Kg)`, under one code).  Differ on 624 of 9,379 (6.7%), 282 of 5,094
    (5.5%) and 420 of 6,279 (6.7%).
  - Benin: `s16cq16b` mixes two lists.  2,016 sales carry its own labelled
    codes (1 `Agoua` to 44 `Autres`); 2,865 carry unlabelled codes, every one
    of them a code of the harvest list (100 `Kg`, 135 `Sac (100 Kg)`, 105
    `Bassine`, ...).  Decoded by the list each code belongs to, they differ on
    307 of 4,881 (6.3%: 169 by label, 138 by harvest-list code).
  - Senegal: the two lists differ (code 2 is `Unité` for the harvest and
    `Sac (25 Kg)` for the sale), and the sale list names sized sacks where the
    harvest list has `Sac moyen` and `Sac gros`.  The labels coincide on 12
    of 3,463; the largest pairs are `Sac gros` sold as `Sac (100 Kg)` (793),
    `Sac moyen` as `Sac (50 Kg)` (538), `Sac gros` as `Sac (50 Kg)` (235),
    `Sac gros` as `Autre (à préciser)` (193) and `Sac gros` as `Kg` (113).
    How many borrowed units are wrong is not established here.
  So the borrowed unit is wrong on 1,633 of 25,633 sales in the four
  countries where it can be told (6.4%), and on an unknown share of
  Senegal's.  (A first count compared codes alone and reported 5,973; it
  was wrong for Benin and Senegal, whose lists differ, and was corrected in
  `CONTENTS.org` and here.)  GhanaSPS 2017-18 is not this case: its hook
  reads the nine channels' sold units and serves `Quantity_sold` only where
  every channel's unit equals the harvest `u` (`2017-18/_/data_info.yml`),
  so the borrowed unit is right there by construction.  Options: (a) as
  built, with a follow-up per country that reads `s16cq16b` as `Unit_sold`
  (Benin's needs both code lists; it changes the served `crop_production`
  and re-warms five countries, so it is outside this lane's "nothing served
  by default changes"); (b) also, until that lands, borrow nowhere a wave
  is known to record a sold unit (a per-wave list in `_fit_sales`, read
  path, 0 hashes).  Recommendation: the country follow-up; (b) only if the
  fit is used before it lands, chiefly for Senegal, whose harvest
  vocabulary is the coarser.
- **Q1559-8. Malawi's `Ox-Cart`: DECISIONS A9 against the 12-13 class.**  A9
  names this unit: "Malawi's 682 kg
  Ox-Cart factor is refused today and stays refused.  If Q5(b) is ever
  built, it goes on the refuse list."  The 12-13 ruling names a class
  ("carts (`Charretée`) and granaries (`Grenier`)"), and the 12-21 brief says
  carts are exempt.  I put `Ox-Cart` on the uncapped list as a cart, so the
  two texts now disagree in the build.  The 682.00 table factor stays
  refused on the harvest side and withheld on the rung (2,746 rows when the
  table is passed), but the rung's own offer on an `Ox-Cart` row is
  uncapped.  What that serves depends on the table.  Without it (the default
  call): 3,140 rows, median and p90 425 kg, 2,435 above 250, 25 above 682
  (max 1,050), +3.25M kg.  With it: 393 rows (388 above 250), median 460 kg.
  1,938 of the 3,140 are 2010-11 maize, every one at 425 kg from one
  state-matched reference cell (`t,j,state,u`) that rests on 6 `Ox-Cart`
  sales and 15 kg sales.  Options: (a) as built (the cart class); (b) A9's
  reading: `Ox-Cart` off the uncapped list (the rung would then serve 25,030
  rows without the table, not 27,465; arithmetic, not measured); (c) a
  cart-specific upper bound.  No recommendation: the two rulings need
  reconciling.
- **Q1559-9. Vehicles stay capped.**  The ruling names carts and granaries,
  so `Pick-up` (Nigeria, 92 rows above 250), `Bâchée` (Benin, 14) and
  `Tricycle` (Benin, 47) stay refused on the rung.  A question only if the
  ruling meant every cart-like unit.
- **Q1559-10. Should the harvest side follow the unit-class ceiling?**  Not
  changed, as instructed.  What it would admit (harvest-side `above_max`
  refusals on the exempt labels, warm, `6cc00271a`): Mali `Charretée` 1,581
  reported factors (median 300 kg, max 3,000), `Grenier` 19 (median 400,
  max 3,000); Malawi's table `Ox-Cart` 4,899 rows at 682 (A9 keeps these
  refused).  On the sold side, Mali's refused `KgFactor_sold` includes
  `Charretée` 25 and `Grenier` 10.  Recommendation: not yet.  The reported
  cart factors run to 3,000 kg and Malawi's include the 682 kg A9 keeps
  refused, so following needs an upper bound per label first, measured as
  the 12-13 gate asks.
- **Q1559-11. `Autre` is refused, not exempt.**  The 12-13 ruling exempts
  "an `Autre`/other used as a tonne", and the 12-21 brief lists `Autre` among
  the exempt units.  Q1559-6 (12-21) refuses each country's catch-all, and
  `Autre` is the catch-all in Burkina Faso, Mali and Niger.  As built the
  catch-all refusal comes first, so `Autre` is refused on the rung.  Cost:
  Niger's 12 rows (served before, at most 250 kg); no `Autre` row is offered
  in Mali or Burkina Faso (Burkina's 451 refused catch-alls are all `Autres
  (à préciser)`).  On the harvest side (unchanged) the 250 kg cap refuses
  `Autre` factors in Burkina Faso (647) and Mali (534, median 1,000 kg: the
  tonne usage).  Options: (a) as built; (b) exempt `Autre` from the cap and
  take it off the catch-all list where it is used as a tonne.
  Recommendation (a) on the rung: a sale price per "other" unit averages
  unlike units, the reason for Q1559-6.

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
  country and one mask; 0 hashes.  [2026-12-22: on the merge with
  development `e4b80dc3b`, Ethiopia's share is 251 and the total 1,297;
  §7, "Development `e4b80dc3b` merged".]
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
### Round 2: the 2026-12-21 (later) rulings (private roots)

**Nothing served by default changes, cold.**  Default frames at `6cc00271a`
(cold arms `ckg-cA`, `ckg-cB`) against base `5b50bfdea` (`ckg-bA`, `ckg-bB`):
78 of 78 artifacts equal in 16 countries (`crop_production`,
`harvest_kg_factors` after dropping the five #2138 columns, `harvest_kg`,
`yield_kg` at both grains, Malawi's and Ethiopia's shipped-table calls).  The
attrs differ only as in round 1 (`kg_factor_refused`; `price_implied: 0` in
`kg_factor_sources`).  GhanaLSS's cold head arm was built on its own
(`ckg-cBg`): `crop_production` is equal, attrs included, and
`harvest_kg_factors` raises the same `ValueError` at base and head (its crop
table carries no `u`).
**Hashes** at `6cc00271a` (`ckg-hp-r2`) against `5b50bfdea`: 0 of 559 table /
2,345 wave / 45 btf / 38 framework-import fingerprints; positive control (a
no-op in `food_kg_factors`) 75 / 503 / 0 / 3.  `57ce711af`, `a75c889af` and
`035294515` touch only a test, docs and `CONTENTS.org`.

**The rung (Q1559-6, Q1559-1), keyword on.**  Cold (`ckg-cA`/`ckg-cB`)
equals warm (`ckg-hA2`) in every country.  The identity old served - old
served catch-alls + exempt rows newly admitted above 250 = new served holds
everywhere.

| country | served before -> after | catch-alls refused (served before) | exempt admitted above 250 |
|---|---|---|---|
| Malawi | 25,669 -> 27,465 | 639 `Other (Specify)` (639) | 2,435 `Ox-Cart` |
| Malawi, IHS5 table | 6,945 -> 6,694 | 639 (639) | 388 `Ox-Cart` |
| Ethiopia | 11,096 -> 10,838 | 258 `Other (Specify)` (258) | 0 |
| Ethiopia, table | 1,600 -> 1,342 | 258 (258) | 0 |
| Burkina Faso | 10,438 -> 10,424 | 451 `Autres (à préciser)` (14) | 0 |
| CotedIvoire | 5,280 -> 5,271 | 76 `Autres` (9) | 0 |
| Togo | 3,620 -> 3,248 | 372 `Autre à préciser` (372) | 0 |
| Uganda | 1,692 -> 1,692 | 0 | 0 |
| Mali | 630 -> 993 | 0 | 363 (`Cart (donkey)` 309, `Charretée` 54) |
| Benin | 654 -> 654 | 0 | 0 (`Charrette` 24 rows at 250) |
| Niger | 251 -> 239 | 12 `Autre` (12) | 0 |
| Nigeria | 100 -> 100 | 0 | 0 |

The rows refused that were served before sum to the ruling's 1,304
(639 + 372 + 258 + 14 + 12 + 9).  On the merge with development
`e4b80dc3b`: 1,297, Ethiopia's share being 251 and every other country's
the same (below, "Development `e4b80dc3b` merged").  Every label on both lists occurs in its
country's cold `crop_production` (Benin `Autres` 27 rows up to Malawi `Ox-Cart`
6,164; CotedIvoire `Charretée asine` 1).  Uganda's `Sack (unspecified)` (322
rows served) and `Heap (unspecified)` (39) name a container of unstated size,
not "other", and are not on the list; no other served row carries an
`autre`/`other`/`outra`/`specif` label.

The 12-13 gate, per exempt label (rows the rung serves on it): Malawi
`Ox-Cart` 3,140 (2,435 above 250), median 425, p90 425, max 1,050, +3.25M
kg; Maize 2,609, Cassava 279, Sweet Potato 168; by wave 2010-11 2,172,
2019-20 767; 25 rows above 682 (Cassava 2013-14 17, Citrus 2010-11 8).  With
the table: 393 rows (388 above 250), median 460, max 1,050; the 2,746 rows
whose table factor (682.00) the screen refuses stay withheld.  Mali `Cart
(donkey)` 570 (309 above 250), every one 317.3 kg, 2018-19 Mil 309 and Maïs
261 [Corrected 2026-12-22 (review of #2261, finding 5; measured cold at `b2b59c8f1`): 309 Mil at 317.3 kg and 261 Maïs at 215.0 kg.]; `Charretée` 54, every one 255.3 kg, 2014-15 cotton; `Cart (ox)` and
`Grenier` 0.  Benin `Charrette` 24 at 250 (2021-22 Igname).  CotedIvoire
`Charretée asine` 0.  Vehicles left capped: Nigeria `Pick-up` 92, Benin
`Bâchée` 14 and `Tricycle` 47.  Harvest-side `above_max` refusals on the
exempt labels (unchanged; Q1559-10): Mali `Charretée` 1,581 (median 300, max
3,000), `Grenier` 19 (400, 3,000); Malawi table `Ox-Cart` 4,899 at 682.

**The sold side (Q2138-1)**, `sold_kg_factors` at `6cc00271a`, warm:
refused rows Burkina Faso 164 (all 2014: `above_max` 129 = `Autre` 95,
`Sac gros (100kg)` 22, `Plat yorouba` 11, `Tine` 1; `kg_unit_not_one` 27,
`Kg`; `year_like` 8, `Autre`); Mali 116 (2014-15 31, 2017-18 85: `Tonne` 58,
`Charretée` 25, `Autre` 14, `Grenier` 10, `Sac` 2, all `above_max`;
`kg_unit_not_one` 7); Uganda 11 (2015-16, all `above_max`: `Sack (100 kgs)`
5, `Sack (50 kgs)` 3, `Sack (120 kgs)` 2, `Bunch (Big)` 1; 328 to 150,000);
Nigeria 1 (2019Q1, `Kg` at 0.7).  Niger, Malawi, Tanzania, Ethiopia have no
`KgFactor_sold`.  In every country the source partition equals
`median_price_valuation`'s counts and the refused rows equal its
`supplied_factor_rejected`.

**The sale fit (Q2210-6, -2, -3)**, warm private roots (`ckg-sr1/2/3`,
base `234c5a224` against head `0eb0ccbe6`; `ckg-sre*` reran the
without-borrowing variant at `57ce711af` after its eligibility mask was fixed:
the first run excluded nothing).  "Priced" = a native price per reported unit;
"majority adds" = head minus head under `rule='unique'`; "borrowing adds" =
head minus head with no borrowing.  Warm roots: no commit here moves a
hash, and the cold `crop_production` is equal at base and head, so the fit
reads the frame a cold build serves.

| country | sales | priced base -> head | newly / lost | admitted base -> head | borrowed (admitted) | no unit | ties (cells / sales) | majority adds | borrowing adds |
|---|---|---|---|---|---|---|---|---|---|
| Burkina_Faso | 9,286 | 9,247 -> 9,252 | +5 / -0 | 9,231 -> 9,236 | 18 (5) | 0 | 0 / 0 | 0 | 5 |
| Malawi | 38,987 | 38,970 -> 38,899 | +0 / -71 | 38,962 -> 38,856 | 0 (0) | 4 | 0 / 0 | 0 | 0 |
| Niger | 7,857 | 7,838 -> 7,845 | +7 / -0 | 7,830 -> 7,830 | 9 (0) | 5 | 0 / 0 | 0 | 7 |
| Nigeria | 18,481 | 10,668 -> 18,414 | +7,746 / -0 | 10,654 -> 18,335 | 114 (49) | 36 | 0 / 0 | 7,666 | 98 |
| Tanzania | 3,871 | 3,870 -> 3,870 | +0 / -0 | 3,870 -> 3,870 | 0 (0) | 1 | 0 / 0 | 0 | 0 |
| Ethiopia | 18,604 | 14,988 -> 15,417 | +429 / -0 | 14,961 -> 14,961 | 3,458 (0) | 144 | 0 / 0 | 0 | 429 |
| Mali | 4,904 | 4,820 -> 4,825 | +5 / -0 | 4,776 -> 4,778 | 33 (2) | 8 | 0 / 0 | 0 | 5 |
| Uganda | 53,861 | 35,734 -> 52,937 | +17,411 / -208 | 35,654 -> 52,808 | 9,121 (8,983) | 581 | 4 / 236 | 11,259 | 8,820 |
| Benin | 9,946 | 5,064 -> 9,945 | +4,881 / -0 | 5,064 -> 9,945 | 4,881 (4,881) | 1 | 0 / 0 | 0 | 4,881 |
| CotedIvoire | 17,846 | 8,434 -> 17,846 | +9,412 / -0 | 8,434 -> 17,846 | 9,379 (9,379) | 0 | 0 / 0 | 96 | 9,379 |
| GhanaLSS | 13,717 | 13,053 -> 13,576 | +523 / -0 | 12,910 -> 13,426 | 0 (0) | 22 | 0 / 0 | 523 | 0 |
| GhanaSPS | 10,344 | 0 -> 3,206 | +3,206 / -0 | 0 -> 3,002 | 10,239 (3,002) | 105 | 0 / 0 | 0 | 3,206 |
| Guinea-Bissau | 5,101 | 0 -> 5,094 | +5,094 / -0 | 0 -> 5,094 | 5,094 (5,094) | 7 | 0 / 0 | 0 | 5,094 |
| Senegal | 3,479 | 0 -> 3,463 | +3,463 / -0 | 0 -> 3,457 | 3,472 (3,457) | 7 | 0 / 0 | 0 | 3,463 |
| Togo | 12,260 | 5,976 -> 10,499 | +4,523 / -0 | 5,976 -> 10,494 | 6,284 (4,518) | 0 | 0 / 0 | 0 | 4,523 |

- Majority, the dimension chosen (cells the unique rule left with none):
  Nigeria 8 cells, 7,702 sales: Maize 2,743, Yam 1,866, Cassava 1,185,
  Sorghum 896, Soya 499, Kola 252, Onions 67 to kg; Palm oil 194 to L (11
  sized sales in kg, 40 in litres).  Uganda 93 cells, 11,852 sales: Matoke
  fresh 6,487 kg, Banana Beer fresh 1,202 kg, Matoke unknown 956 kg, Sweet
  Bananas fresh 826 L, Sugarcane 366 kg, Coffee (three forms) 636 kg, ...
  CotedIvoire Oil palm 96 kg; GhanaLSS Beans and Peas 530 kg.  The full list
  is in `out/ckg-sale-compare.json` (`isolated.unique.majority_cells`).
- Ties: Uganda only, 4 cells, 236 sales; Banana Beer `unknown_condition`
  (one borrowed `Jerrican (10 lts)` beside one recorded `Sack (100 kgs)`)
  costs 208 sales their kg price (2011-12 199, 2009-10 9), priced again
  without borrowing.
- Borrowed by wave: Uganda 2005-06 6,834 (of 6,867; the form asks no sale
  unit), 2010-11 1,605, 2013-14 211, 2018-19 206, 2009-10 170, 2015-16 70,
  2011-12 24, 2019-20 1.  Ethiopia 2013-14 1,998, 2015-16 727, 2021-22 390,
  2018-19 334, 2011-12 9, none admitted (value-only sales).  Nigeria 2011Q1
  94, 2013Q1 19, 2016Q1 1.  Togo 2018 6,284 (all), Benin 2018-19 4,881 (of
  4,882), CotedIvoire 2018-19 9,379 (all), GhanaSPS 2009-10 6,739 (value
  only) and 2017-18 3,500, Senegal 3,472, Guinea-Bissau 5,094, Mali 2014-15
  33, Burkina 2018-19 12 and 2014 6, Niger 2011-12 9.
- Price movement with against without the borrowed rows (same sales priced
  both ways): Uganda 2,754 of 45,059 move, 97.6% within 1.25x, 99.5% within
  2x, median ratio 1.00; Nigeria 148 of 18,395 move (99.8% within 1.25x);
  Burkina 37 of 9,252 (99.96%); every other country 0.  The borrowed own
  price against the fit without them is under Q2210-8.
- Malawi (Q2210-3): admitted 38,962 -> 38,856 (106 excluded); 71 sales lose
  their price (Groundnut shelled, mostly `50 kg Bag`), priced when the
  classes are ignored.
- Holdout under the rulings (`ckg-fh1/2/3`, head `57ce711af`, the seeded 10%
  household holdout), held-out sales within 1.25x of the fit: Nigeria 48.7%
  of 1,235 (46.9% of 661 at round 1), Uganda 38.5% of 3,730 (38.9% of
  2,576), Malawi 42.4% of 2,638 (42.3% of 2,648), Burkina 60.0% of 547
  (60.2% of 545), Niger 57.3% of 553, Ethiopia 59.2% of 1,083, Mali 44.9% of
  272, Tanzania 39.6% of 283 (these four as round 1), GhanaLSS 39.4% of 1,045; by unit source
  under Q2210-8.  The fit is unchanged when the harvest quantities
  (`Quantity`, `Quantity_kg`, `KgFactor`) are perturbed, in all 15
  countries; the harvest unit `u` is not perturbed, since Q2210-2 now reads
  it.
- Ethiopia with the follow-up merged (`ckg-combo1`, `57ce711af` +
  `d6cbc6b5a`; that branch has since moved to `9e1e3481f` with the same four
  keys, and only the tests were rerun on it): 18,605 sales, 18,498 observations, `unit_source` recorded
  18,544 / harvest-record 10 / none 51, 0 ties, 0 non-donor; holdout 58.8%
  within 1.25x; the four new keys appear in `unclassified_by_key` (as every
  own key does): birr 239, kilos-plus-grams 464, sale-quantity-in-sale-unit
  3,534, q7-zero 4.

**Tests and mutants (round 2).**  At `57ce711af`: the three lane test files,
55 passed.  21 mutants of the new rules, each against tests that pass
unmutated, all killed: food default to majority; sale fit back to unique; a
tie to the first dimension; a minority size converted; ties uncounted; never
borrow; borrow a sentinel or a currency; a borrowed sale labelled recorded;
borrow over a recorded unit; the sale classes ignored; a confirmed key
classified; catch-alls not refused; refused evidence outranking a catch-all;
no country refusing nothing; carts capped; the exemption granted with no
country; every unit uncapped; the sold refusal not shown; a listed country
judged by every country's catch-all list (two routes: the country as an
attr, and as an index level) or a cart label uncapped in every country
(`ckg-mupc2`).  The index-level route survived the tests at `75aeeba9c`;
`9eb621346` adds `test_a_listed_country_is_judged_by_its_own_list_only`,
which kills it.  (Round 1: 25 of 25; 46 in all.)

### Round 3: the cart bound (cold, private roots, `2c3105e3d`, 2026-12-21)

**Nothing served by default changes, cold.**  Cold arms `ckg-dA` (Burkina
Faso, Ethiopia, Malawi, Mali, Niger, Nigeria, Tanzania, Uganda) and `ckg-dB`
(Benin, Cote d'Ivoire, EthiopiaRHS, GhanaLSS, GhanaSPS, Guinea-Bissau,
Senegal, Togo) at `2c3105e3d` against base `5b50bfdea` (`ckg-bA`, `ckg-bB`):
78 of 78 default frames equal (44 + 34), the attrs differing only as in
rounds 1 and 2.  GhanaLSS's `harvest_kg_factors` raises the same
`ValueError` on both sides, as before.
**Hashes** at `2c3105e3d` (`ckg-hp-r3`) against `5b50bfdea`: 0 of 559 table
/ 2,345 wave / 45 btf / 38 framework-import fingerprints; positive control
(a no-op in `food_kg_factors`, same clone) 75 / 503 / 0 / 3.

**The bound, keyword on**, against the round-2 head arms (`ckg-cA`,
`ckg-cB`, at `6cc00271a`).  Every row that leaves is a cart offered above
682 kg; no row arrives; `refused_above_cart_max` equals the rows that leave.

| country, call | rung served | refused `above_cart_max` | cart rows served under the bound |
|---|---|---|---|
| Malawi | 27,465 -> 27,440 (-41,567 kg) | 25 `Ox-Cart`: 2013-14 Cassava 17 at 708.3 kg, 2010-11 Citrus 8 at 1,050 | `Ox-Cart` 3,115 (2,410 above 250), median 425, max 465.1 |
| Malawi, IHS5 table | 6,694 -> 6,670 (-39,467 kg) | 24: the same cells (Citrus 7) | `Ox-Cart` 369 (364 above 250), median 460.4, max 465.1 |
| Mali | 993 -> 993 | 0 | `Cart (donkey)` 570 at 317.3 [Corrected 2026-12-22 (review of #2261, finding 5; measured cold at `b2b59c8f1`): 309 Mil at 317.3 kg and 261 Maïs at 215.0 kg.]; `Charretée` 54 at 255.3; `Cart (ox)` 0; `Grenier` (granary) 0 |
| Benin | 654 -> 654 | 0 | `Charrette` 24 at 250 |
| Cote d'Ivoire | 5,271 -> 5,271 | 0 | `Charretée asine` 0 (no offer) |
| Burkina Faso, Ethiopia (both calls), Niger, Nigeria, Tanzania, Uganda, EthiopiaRHS, GhanaSPS, Guinea-Bissau, Senegal, Togo | unchanged | 0 | no cart label |

Which countries have a cart at all: the distinct `u` and `Unit_sold`
labels of the 16 cold `crop_production` frames, searched with
`charr|charet|cart|carro|carroç|\box|boi|âne|ane\b|asin|grenier|celeiro|wagon|wheelbar|brouette|tracteur|tractor|camion|truck|pick`
(French, English, Portuguese).  Hits: Malawi `Ox-Cart`; Mali `Charretée`,
`Cart (donkey)`, `Grenier`, `Cart (ox)`, `Chargement camion` (16, a
vehicle); Benin `Charrette`; Cote d'Ivoire `Charretée asine` (1), `Carton`,
`Bois`, `Brouette` (sold only, 1); Nigeria `Wheelbarrow`, `Pick-up`
(vehicles), `Basin`; Uganda `Plastic Basin (15 lts)`; Togo `Carton`.  None
in Burkina Faso, Ethiopia, EthiopiaRHS, GhanaLSS, GhanaSPS, Guinea-Bissau,
Niger, Senegal, Tanzania.  So no cart is missing from the cart list; the
vehicles stay capped (Q1559-9).  Burkina Faso's 15 undecoded 2021-22 `UML`
codes and one 2014 code could hide a cart.

Each refused Malawi cell is priced from a `t,j,u` reference resting on 5
`Ox-Cart` sales (and 15 or 28 kg sales).  The record's
`uncapped_served_by_unit` matches the table's cart column.  Scripts:
`cart_compare.py` (`$S/out/ckg-dA/cart.json`, `ckg-dB/cart.json`),
`compare.py` (`ckg-dA/compare.json`, `ckg-dB/compare.json`).

**Tests and mutants (round 3).**  With the commit's patch on `4c8b5c6b6`
(`ckg-cart1`): the five test files this branch touches, 146 passed.  Two new
tests: `test_a_cart_offer_above_the_cart_bound_is_refused` (Malawi `Ox-Cart`
at 700 refused, at 425 served and counted by unit, Mali `Grenier` at 1,000
served) and `test_the_cart_bound_is_inclusive` (an offer equal to the bound
is served, one just below the offer refuses it).  Nine mutants (`ckg-mucart`,
baseline 72 passed), all killed: no cart bound; `>=` for `>`; granaries
bounded too; the bound at 250; a refused cart still served; the reason
recorded as `above_max`; the refusal not counted; the bound on every unit;
the bound read from `KG_FACTOR_MAX`.  (55 in all.)

**The merge with fresh GitHub `development` (round 3).**  A fresh clone of
`https://github.com/ligon/LSMS_Library` at `7b85e5e52` (`ckg-merge3`),
branch `merge-crop-kg-3`, `git merge --no-ff 2c3105e3d`: conflicts in the same
five files as the first merge (`AGENTS.md`, Burkina Faso and Ethiopia
`CONTENTS.org`, `transformations.py`, `tests/test_crop_kg_factor.py`).
Resolved by replaying the first merge's resolution (`71f559ec7`) with
`git merge-file`, once for development's changes since `d84f5ee6d` and once
for this branch's since `72866aad3`: no residual conflict in any file, and
the merged tree's diff from `71f559ec7` is exactly the union of those two
diffs, file by file.  Merge commit `59f7a04f2` (parents `7b85e5e52`,
`2c3105e3d`), not pushed; bundle `$S/bundles/ckg-merge3.bundle`.
Development's one change in a conflicted file outside documentation,
`'Inteiro'` in the unit-size words, is kept.

Tests on it (`ckg-mt3`, a fresh GitHub clone checked out by SHA on the
node, `-n 3 --dist=loadfile`, BLAS pinned): the 73 test files that name the
crop kg ladder, `quantity_audit` or Metrology on the merged tree (the same
73 as before), on the `ckg-mt1` data root, re-warmed (development's changes
graded most of it stale, so much of it rebuilt): 3,038 passed, 4 skipped, 0
failed, in 40 min.  Skips: `test_purchase_gap_valuation.py:784` (2, needs
`basis='total'`) and `test_quantity_screen.py:699` (Tanzania 2020-21
`crop_production` absent from the root), as in the earlier warm run, and
`test_food_kg_size_pool.py:486` ("Malawi food_acquired not buildable here":
`make ../2024-25/_/food_acquired.parquet` exited 2).  Rerun alone on the
same root (`ckg-mt3sp2`) that file passes, 95 of 95; two `food_acquired.py`
builds of a 2024-25 wave were running at once during the parallel run, so I
read the skip as a build race (not established).

GitHub development has since moved to `05f3ea86f` (#2239, `plot_labor`
keys).  `git merge-tree` of `59f7a04f2` with it: no conflict.  Not tested.
The Ethiopia follow-up (PR #2244, head `59a212741`, which contains the
`9e1e3481f` combined earlier) is not in development; `git merge-tree` of
`59f7a04f2` with it: no conflict.  Not tested at that head.

The documentation and ledger commits after `2c3105e3d` merged on top:
`a3f7f7367` (`59f7a04f2` + `9715107f3`), bundle
`$S/bundles/ckg-merge3b.bundle`.  `AGENTS.md` conflicted on the
reported-`KgFactor` row (development's #2124 scope row beside it); resolved
as development's lines plus this branch's cart-bound sentence.  Each file's
diff from `59f7a04f2` equals the branch's own diff from `2c3105e3d`.  The
five lane test files, on a fresh GitHub clone at `a3f7f7367` (`ckg-mt4`):
146 passed.  This ledger commit is not in that merge.

**Development merged into the branch (2026-12-22).**  For the PR, GitHub
`development` `31eea084a` (#2246, after #2239's `plot_labor` keys) is merged
into `386ad8bdc` on `sweep/crop-kg-20261221` itself: merge commit
`02bee0a40` (parents `386ad8bdc`, `31eea084a`), published to the mirror by
the hook, not pushed to GitHub.  Conflicts in the same five files.
Resolved by replaying `a3f7f7367`'s resolution with `git merge-file`, once
for development's changes since `7b85e5e52` and once for the branch's since
`9715107f3` (ledger only): no residual conflict, and the merged tree is
`a3f7f7367` plus those two diffs, file by file.  `git merge-tree
--write-tree 31eea084a 02bee0a40`: clean.

Tests on `02bee0a40` (fresh clone by SHA on the node, warm private root
`ckg-mt1`, `-n 3 --dist=loadfile`, BLAS pinned, `-rs`; `ckg-mt5`): the 73
crop-kg test files (the same 73): 3,039 passed, 3 skipped, 0 failed, in
13.6 min.  Skips: `test_purchase_gap_valuation.py:784` (2, "a non-purchase
rung needs basis=total") and `test_quantity_screen.py:699` ("warm Tanzania
2020-21 crop_production absent" from the root).  The five lane test files
(`ckg-mt5l`): 146 passed, 0 skipped.

**Hashes, development `31eea084a` against `02bee0a40` (`ckg-hp-dev5`,
`ckg-hp-m5`): not 0.  Ethiopia moves, and only Ethiopia**: 25 of 559 table,
125 of 2,345 wave and 1 of 38 framework-import fingerprints; 0 of 45 btf.
The cause is on development, not in this branch's placement: since #2228
(#2124, #2194) `Ethiopia/_/ethiopia.py` imports `harvest_kg_factors` (inside
`kg_estimate_receipt`) and `_screen_reported_factors` (inside
`crop_cf_candidates`), two analyst helpers that no build calls.
`framework_imports_fingerprint` folds their closures into every Ethiopia
hash, and this branch edits both functions.  At base `5b50bfdea` ethiopia.py
imported neither, which is why the probe against base read 0.  So merging
this PR re-warms Ethiopia once, cold, and every later edit to the crop kg
ladder will do the same (as a food-kg edit already re-warms Ethiopia,
GhanaLSS and Uganda).  Served values: every Ethiopia table built cold at
`31eea084a` and at `02bee0a40`, each in its own private root
(`ckg-eD`, `ckg-eM`, `frames_dump.py`), is equal, `assert_frame_equal`
exact: 24 of 24 (`crop_production` 98,350 rows, `food_acquired` 326,456,
`plot_labor` 272,925, ...).

The crop-disposition branch (`79d073d93`, PR #2237, not on development)
also appends `CONTENTS.org` entries; `git merge-tree` of it with
`02bee0a40` conflicts in Burkina Faso, Ethiopia and Mali `CONTENTS.org`.
Whichever of the two merges second keeps both sides' entries.  The
Ethiopia follow-up (PR #2244, head `59a212741`): `git merge-tree` with
`02bee0a40` is clean.

**Development `e4b80dc3b` merged (2026-12-22, after #2237).**  A scratch
merge first: development `dd2ed12a0` (#2244) with `8d40ea702`, as
`5f2b6c7f8` in a GitHub clone (not published), passed 133 test files
(below, less `test_gh2016_metrology_provenance.py`): 4,679 passed, 5
skipped, 0 failed.  Then, once #2237 had merged, GitHub `development`
`e4b80dc3b` (#2235, #2237, #2245, #2243) was merged into `8d40ea702` on the
branch: merge commit `5b94145c3` (parents `8d40ea702`, `e4b80dc3b`),
published to the mirror by the hook, not pushed to GitHub.  Conflicts only
in Burkina Faso, Ethiopia and Mali `CONTENTS.org`, each two 2026-12-21
appends at the end of the file: both kept, this branch's entry first, then
#2237's.  Every line either side added since the merge base is in the
merged file.  `git merge-tree --write-tree e4b80dc3b 5b94145c3`: clean.

Tests on `5b94145c3` (`ckg-mt7`; fresh clone by SHA on the node, warm
private root `ckg-mt1`, `-n 6 --dist=loadfile`, BLAS pinned,
`LSMS_BUILD_WORKERS=1`, `-rs`): 134 files, regenerated on the merged tree
(every test file naming the crop kg ladder, `quantity_audit`, Metrology or
`capeau_dercon`, Ethiopia's test files, `test_gh1959*`, `test_gh2133*`,
`test_gh2156*`, `test_gh1457*`, `test_derivations.py`,
`test_schema_consistency.py`, `test_feature_attrs_carriers.py`,
`test_build_transform_hash.py`, `test_shipped_factors.py`); the one file new
since the scratch merge is `test_gh2016_metrology_provenance.py` (#2235).
4,704 passed, 4 skipped, 0 failed, in 15.2 min.  Skips:
`test_ethiopian_calendar.py:161` (no `convertdate` in the image),
`test_purchase_gap_valuation.py:784` (2, "a non-purchase rung needs
basis=total"), `test_gh1038_ethiopia_interview_date_na.py:138` (Ethiopia
`interview_date` not cached in that root).

Hashes, development `e4b80dc3b` against `5b94145c3` (`ckg-hp-dev7`,
`ckg-hp-m7`): Ethiopia only, 26 of 563 table (#2237 adds Ethiopia's
`crop_disposition`), 130 of 2,365 wave and 1 of 38 framework-import
fingerprints; 0 of 47 btf.  The cause is the one found at `02bee0a40`.

Served by default, cold, each arm in its own private root: Ethiopia's seven
default frames at `e4b80dc3b` (`ckg-d7m`) and at `5b94145c3` (`ckg-m7m`) are
equal (`crop_production` 98,350 x 14, `harvest_kg_factors` less the five
#2138 columns, `harvest_kg`, `yield_kg` at both grains, both shipped-table
calls), and every Ethiopia table built cold at each (`ckg-eD7`, `ckg-eM7`,
`frames_dump.py`, `assert_frame_equal` exact) is equal: 25 of 25, including
#2237's `crop_disposition` (310,184 rows).  So are the other 15 countries'
default frames (`ckg-e7A`, `ckg-e7B`, `ckg-g7d` at `e4b80dc3b`; `ckg-n7A`,
`ckg-n7B`, `ckg-g7m` at `5b94145c3`): with Ethiopia's, 78 frames in 16
countries, the set
compared against `5b50bfdea`, exact after dropping the five #2138 columns
from `harvest_kg_factors` (GhanaLSS gives `crop_production` only; its
`harvest_kg_factors` raises "expected a 'u' unit level or column" on both
arms, as at base); the attrs differ only by #2138's `kg_factor_refused`
and a `price_implied` tally of 0.

The opt-in rung on `5b94145c3`, cold (`ckg-m7m`, `ckg-n7A`, `ckg-n7B`):
every other country's counts are those measured at `2c3105e3d` on base
`5b50bfdea` (`ckg-dA`, `ckg-dB`): served rows, kilograms added, rows offered, every refusal count
and by-unit tally, with and without Malawi's table.  Ethiopia's move:

| Ethiopia, rung on | at `5b50bfdea` | on the merge with `e4b80dc3b` |
|---|---|---|
| served (before the catch-all rule -> after) | 11,096 -> 10,838 | 11,019 -> 10,768 |
| catch-alls refused (`Other (Specify)`) | 258 | 251 (2015-16 2, 2018-19 149, 2021-22 100) |
| offered | 17,562 | 17,644 |
| with the shipped table, served | 1,600 -> 1,342 | 893 -> 642 |

"Before" on the merge is measured directly, on the saved merged frame with
Ethiopia's entry in `PRICE_IMPLIED_CATCH_ALL_UNITS` emptied in-process
(`eth_split.py`, `ckg-esplit`): 11,019 served, and 893 with the table, the
served count plus the 251 in each case.

- Without the table: with the rung off, the rows left open are the same
  54,583 at both bases (no row changes layer), so what moved is the offers,
  which are priced from sales.  Development's Ethiopia `crop_production`
  changes since `5b50bfdea` (among them #1959's grams, Birr decimals and
  sale quantities in their own unit) change 3,889 sold quantities, 3,555
  sold units and 239 sale values between the two frames (and 620 harvest
  quantities), compared as numbers; 3,552 of the sold quantities and all
  3,555 sold units go from blank to a value.  By crop, served: Coffee 822
  -> 128, Leafy Greens 774 -> 641, Wheat 672 -> 605, Garlic 48 -> 0;
  Sorghum 1,686 -> 1,971, Maize 1,547 -> 1,697, Teff 1,656 -> 1,749; net -70.
- With the table: #2244 (issue 2133) keys Ethiopia's WB table on
  `crop_code`, so kale, spinach and cabbage keep their own factors under
  `Leafy Greens` where the old table dropped the 10 disagreeing keys.  With
  the rung off, 1,813 `Leafy Greens` rows move from open to `shipped`
  (2013-14 503, 2015-16 650, 2018-19 321, 2021-22 339; the 1,813 #2244's
  commit names) and 48 move back (`eth_shift.py`, `ckg-dA` against
  `ckg-m7m`).  The 700 fewer rows (1,342 -> 642) split in two, measured on
  the merged frame with each table (`eth_split.py`): with the `(t, j, u)`
  table (`crop_conversion_factors(by_code=False)`, which serves the same
  62,727 rows `shipped` as the table at `5b50bfdea`) the rung serves 1,216,
  so 126 are the offers (`Leafy Greens` 709 -> 615, `Cardamon` 26 -> 0,
  `Hops (gesho)` 87 -> 81); the `crop_code` table takes the other 574, all
  `Leafy Greens` (615 -> 41), because the rung serves only rows the table
  leaves open.

`Metrology` and #2016: `4eb1cf2ea` (#2235) lands #2016's donor rule for
purchases in `capeau_dercon`, so on the merged tree the guide's "as for
purchases" for sales (review finding 2, whose premise was that #2016 had not
landed) is to be re-read against it in step 2, not corrected as planned.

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

**Merge commit, round 2** (2026-12-21, coordinator's instruction): a fresh
clone of GitHub (`/local/job43405246/ckg-merge`, `development` at
`d84f5ee6d`, which carries #2213 and #2128's `kg_used_off_label`), this branch
fetched from the mirror at `035294515` and merged with `--no-ff`: merge commit
`93228056c` (not pushed; bundle `sue-compute/bundles/ckg-merge.bundle`).
Conflicts and their resolution: `transformations.py` four hunks (the #1559
block before #2128's report; `KG_USED_OFF_LABEL_ATTR` kept beside this
branch's `_KG_DISCLOSURE_ATTRS`; the frame keeps #2128's `kg_label`,
`kg_label_ratio`, `kg_used_off_label` and then #2138's five refused columns;
the attrs docstring recounted to seven, eight under `price_implied=True`);
`tests/test_crop_kg_factor.py` (that column list); `AGENTS.md` (this
branch's reported-`KgFactor` row, development's scope row with
`.Quantity_kg_estimate`); Burkina Faso and Ethiopia `CONTENTS.org` (both
sides' entries).  On the compute node: a second fresh GitHub clone, the
bundle fetched, the SHA checked (`93228056c5f8...`, parents `d84f5ee6d` and
`035294515`), then the 73 test files naming `harvest_kg`, `yield_kg`,
`KG_FACTOR_LAYERS`, `_sale_price_reference`, `quantity_audit`,
`capeau_dercon` or `metrology`, plus `test_feature_attrs_carriers.py` and
`test_build_transform_hash.py` (`ckg-mt1`, cold private root, `-n 6
--dist=loadfile`): 3,001 passed, 37 skipped, 0 failed.  The skips are
cache-gated tests on a cold root: run again with `-rs` on the root the first
run warmed (`ckg-mt1rs`), 3,035 passed and 3 skipped (two
`test_purchase_gap_valuation.py` cases that need `basis='total'`, and
`test_quantity_screen.py:699`, whose warm Tanzania 2020-21 wave parquet is
absent), 0 failed; no lane test skips.  Not measured on the
merged tree: the rung's per-country counts, which development's Ethiopia
changes (#2124, #2194) may move.
With the Ethiopia follow-up (`ckg-combo2`: `035294515` + `9e1e3481f`, a
no-commit merge): conflicts in `AGENTS.md` and Ethiopia `CONTENTS.org` only;
the lane tests, `test_crop_kg_factor.py`, `test_a5_sale_above_harvest.py`,
the two Ethiopia crop tests and `test_gh1959_ethiopia_unit_facts.py`: 210
passed.
The merge holds `035294515`.  The commits after it (`75aeeba9c`,
`0cd1ecd14` and this one, the ledger; `9eb621346`, one test; `4f33ee312`,
five `CONTENTS.org` entries) change no library code, so the merge was not
redone then.  `git merge-tree` of `4f33ee312` against `d84f5ee6d` (still
GitHub's `development`) conflicts in the same five files and no others.
Because `9eb621346` adds a crop kg test, the branch at `72866aad3` was then
merged into the merge branch as well (`71f559ec7`, parents `93228056c` and
`72866aad3`, clean; not pushed; bundle `ckg-merge2.bundle`), and in a second
fresh GitHub clone checked by SHA the five test files this branch touches
(`test_crop_kg_factor.py`, `test_gh1559_price_implied_rung.py`,
`test_gh2138_refused_kg_candidates.py`, `test_gh2210_metrology_sales.py`,
`test_shipped_factors.py`) gave 144 passed (`ckg-mt2`).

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
Resolves #2138.  Addresses #2210 and #1559 (rulings and what stands at the end).

Built to the rulings of 2026-12-21: the three lane rulings, then the
maintainer's rulings on this branch's questions (Q2210-2, -3, -6; Q1559-1,
-3, -6; Q2138-1), then on its three findings (Q1559-8: carts bounded at
682 kg on the rung; Q2210-11: a follow-up lane; Q1559-11: accepted).  Each
sits in its own commits; a follow-up is a new commit, never an amendment.

**Nothing served by default moves.**  Cold, in private data roots, against
base `5b50bfdea`: 78 default frames (`crop_production`, `harvest_kg_factors`
less the five #2138 columns, `harvest_kg`, `yield_kg` at both grains,
Malawi's and Ethiopia's shipped-table calls) in 16 countries are equal at
`2c3105e3d`, as at `6cc00271a` and round 1.  Hashes at `2c3105e3d`: 0 of
559 table / 2,345 wave / 45 btf / 38 framework-import fingerprints;
positive control (a no-op in `food_kg_factors`) 75 / 503 / 0 / 3.  The rung is opt-in and the sale fit is
read path; against `5b50bfdea` no country re-warms.  On the merge with
development `e4b80dc3b` (`5b94145c3`), the same 78 default frames in 16
countries are equal to development's, and Ethiopia re-warms once with
every table unchanged (Merging, below).

## #2138: refused crop kg candidates shown -- `b1401168b`; the sold side -- `6cc00271a`

`harvest_kg_factors` carries, per row, the reported or shipped kg-per-unit
factor its screen refuses and why: `kg_reported_refused(_reason)`,
`kg_shipped_refused(_reason)`, `kg_shipped_refused_source`, and
`attrs['kg_factor_refused']`.  Refused, cold: Malawi with the IHS5 table
4,899 (all `Ox-Cart` at 682, `above_max`), Mali 2,167, Burkina Faso 1,130,
Uganda 439, Nigeria 11.

Q2138-1 (ruled: show it): `transformations.sold_kg_factors(crop_production)`
gives the sold side per row (`kg_per_sold_unit`, `KgFactorSoldSource`,
`kg_sold_supplied`, `kg_sold_refused`, `kg_sold_refused_reason`; attrs
`sold_quantity_conversion`, `kg_sold_refused`), with the harvest side's
refusal helper.  Refused: Burkina Faso 164 (2014), Mali 116, Uganda 11,
Nigeria 1; each equals `median_price_valuation`'s `supplied_factor_rejected`.

## #2210: `Metrology.capeau_dercon_sales` -- `4e3981b2a`, `33d47ed10`, `4bc2c3f63`, `3289bf812`; rulings -- `0eb0ccbe6`, `57ce711af`

A sibling of `capeau_dercon` for the `('crop_production', 'sale')` role
(each positive sale one report: `Quantity_sold` in `Unit_sold`,
`Value_sold`, `Condition_sold` as the form, `stage='farmgate'`); `eligible`
/ `holdout` / `groups` as for purchases; #2016's donor rule.  Under the
2026-12-21 rulings:

- **Q2210-6.** A sale unit stating no size takes the dimension most of its
  crop-form cell's admitted sized sales state; a sized sale keeps its own
  dimension (priced per unit, never converted); an exact tie takes neither
  and is counted (`options['dimension_ties']`).  A parameter on the shared
  rule (`_fit_food._dimensions(rule=)`); purchases keep the strict rule.
- **Q2210-2.** A sale with no `Unit_sold` enters the fit in its row's harvest
  unit, flagged `u_source='harvest-record'` and counted
  (`options['unit_source']`); `Unit_sold` is never written.
- **Q2210-3.** Malawi's 106 sales whose basis other households' prices
  overrule are `suspect-lot` for this fit (`SALE_DONOR_CLASSES`) and train
  nothing.

Warm private roots, base `234c5a224` -> head `0eb0ccbe6`, sales with a
price per reported unit:

| country | sales | priced | borrowed (admitted) | ties |
|---|---|---|---|---|
| Uganda | 53,861 | 35,734 -> 52,937 (+17,411, -208) | 9,121 (8,983) | 4 cells, 236 |
| Nigeria | 18,481 | 10,668 -> 18,414 | 114 (49) | 0 |
| Cote d'Ivoire | 17,846 | 8,434 -> 17,846 | 9,379 (9,379) | 0 |
| Togo | 12,260 | 5,976 -> 10,499 | 6,284 (4,518) | 0 |
| Benin | 9,946 | 5,064 -> 9,945 | 4,881 (4,881) | 0 |
| Guinea-Bissau | 5,101 | 0 -> 5,094 | 5,094 (5,094) | 0 |
| Senegal | 3,479 | 0 -> 3,463 | 3,472 (3,457) | 0 |
| GhanaSPS | 10,344 | 0 -> 3,206 | 10,239 (3,002) | 0 |
| GhanaLSS | 13,717 | 13,053 -> 13,576 | 0 | 0 |
| Ethiopia | 18,604 | 14,988 -> 15,417 | 3,458 (0; value-only) | 0 |
| Malawi | 38,987 | 38,970 -> 38,899 (-71, Q2210-3) | 0 | 0 |
| Burkina Faso, Niger, Mali, Tanzania | | +5, +7, +5, 0 | 18, 9, 33, 0 | 0 |

**A known limit, with a follow-up.**  In Benin, Cote d'Ivoire, Senegal and
Guinea-Bissau 2018-19 and Togo 2018 the file records the sold unit
(`s16cq16b`, set on every sale) and the library does not read it, so 29,110
borrowed harvest units stand in for a recorded answer.  Where the two code
lists allow the comparison the borrowed unit is wrong on 1,633 of 25,633
sales (6.4%: Cote d'Ivoire 624 of 9,379, Guinea-Bissau 282 of 5,094, Togo
420 of 6,279, Benin 307 of 4,881, whose sold variable mixes two code
lists); Senegal's sale list is finer than its harvest list, so its share is
not established.  Read those rows' gains with that caveat.  A separate lane
(ruling 2026-12-21) reads `s16cq16b` as `Unit_sold` for those five waves;
that is a served change and re-warms the five countries.

The majority rule assigns kg to Nigeria's maize, yam, cassava, sorghum, soya,
kola and onions (7,508 sales) and litres to its palm oil (194); in Uganda,
93 cells (Matoke 7,443 sales to kg; Sweet Bananas 826 to litres).  Uganda's
208 lost prices are one tie a borrowed unit creates (Banana Beer).  Moving
the borrowed rows in or out changes few prices (Uganda: 2,754 of 45,059 move,
97.6% within 1.25x).  The fit is unchanged when the harvest quantities are
perturbed, in all 15 countries (the harvest unit now enters it, Q2210-2).  The Ethiopia follow-up's (#1959) four new
sale keys are reviewed here, and the drift test now scans every sale column.

## #1559: an opt-in price-implied crop kg rung -- `a3b7a06e0`, `8eb5ec998`; rulings -- `5e7fb8676`, `2c3105e3d`

`harvest_kg_factors(price_implied=False)` (through `harvest_kg`, `yield_kg`):
on, a row every other layer left `none` is served, as layer `price_implied`,
at the #1755 reference (`quantity_audit._sale_price_reference`).  It never
serves where a survey, reported, shipped, survey-median, metric or declared
factor exists, and withholds a row whose own factor a rule refused
(Q1559-3, kept).  Under the 2026-12-21 rulings it refuses each country's
catch-all unit (`PRICE_IMPLIED_CATCH_ALL_UNITS`, Q1559-6) and lifts the
250 kg cap for carts and granaries only (`PRICE_IMPLIED_UNCAPPED_UNITS`,
Q1559-1, the 12-13 unit-class ceiling built for the rung alone; the harvest
side keeps 250).  A cart is bounded instead at 682 kg
(`PRICE_IMPLIED_CART_MAX_KG`, Q1559-8): the largest `Ox-Cart` weight in
Malawi's shipped IHS5 conversion table, the only published cart weight in
the corpus; an offer above it is refused (`above_cart_max`, counted in
`refused_above_cart_max`).  A granary (Mali's `Grenier`) keeps no bound.
Cold, keyword on, rows served before -> after, measured against
`5b50bfdea`.  On the merge with development `e4b80dc3b` (`5b94145c3`) every
row is the same except Ethiopia's, which is given on the merge:

| country | served | catch-alls refused | admitted above 250 |
|---|---|---|---|
| Malawi | 25,669 -> 27,440 | 639 | 2,410 `Ox-Cart` (3,115 served: median 425 kg, max 465; 25 refused above 682) |
| Ethiopia | 11,019 -> 10,768 | 251 | 0 |
| Burkina Faso | 10,438 -> 10,424 | 451 (14 served before) | 0 |
| Cote d'Ivoire | 5,280 -> 5,271 | 76 (9) | 0 |
| Togo | 3,620 -> 3,248 | 372 | 0 |
| Uganda | 1,692 -> 1,692 | 0 | 0 |
| Mali | 630 -> 993 | 0 | 363 (`Cart (donkey)` 309 at 317 kg, `Charretée` 54 at 255) |
| Benin | 654 -> 654 | 0 | 0 |
| Niger | 251 -> 239 | 12 | 0 |
| Nigeria | 100 -> 100 | 0 | 0 |

With Malawi's table: 6,945 -> 6,670 (364 `Ox-Cart` above 250, 24 refused
above 682; the 682.00 factor stays refused and its 2,746 rows withheld).
Vehicles stay capped (Nigeria `Pick-up` 92, Benin `Bâchée` 14, `Tricycle`
47).

Ethiopia moved with development.  At `5b50bfdea` it read 11,096 -> 10,838
(258 catch-alls refused) and, with its shipped table, 1,600 -> 1,342; on the
merge, with the table, 893 -> 642 (the same 251 refused).  Emptying
Ethiopia's catch-all entry in-process serves all 251 (11,019; 893 with the
table).  Of the 700 fewer rows with the table, 574
are #2244's (issue 2133): keyed on `crop_code`, Ethiopia's WB table keeps
kale, spinach and cabbage apart under `Leafy Greens` instead of dropping
their 10 disagreeing keys, so it serves 1,813 `Leafy Greens` rows it used to
leave open (48 go the other way), and the rung, which serves only open rows,
loses 574 `Leafy Greens` rows (615 -> 41, the old `(t, j, u)` table against
the new one on the same merged frame).  The other 126 are the offers:
`Leafy Greens` 709 -> 615, `Cardamon` 26 -> 0, `Hops (gesho)` 87 -> 81.
Without the
table the open rows are the same 54,583 at both bases; development's
Ethiopia `crop_production` changes (#1959's grams and sale quantities in
their own unit among them) change 3,889 sold quantities and 3,555 sold
units, and so the offers, which are priced from sales: 70 fewer rows net.
The catch-all rows refused that were served before now total 1,297 (1,304
at `5b50bfdea`).

The cart bound refuses only those Malawi rows: 2013-14 Cassava (17, offered
708 kg) and 2010-11 Citrus (8, offered 1,050), each priced from a reference
cell resting on 5 `Ox-Cart` sales, -41,567 kg.  Every other cart is offered
less: Mali's `Cart (donkey)` 570 rows at 317 kg [Corrected 2026-12-22 (review of #2261, finding 5; measured cold at `b2b59c8f1`): 309 Mil at 317.3 kg and 261 Maïs at 215.0 kg.] and `Charretée` 54 at 255,
Benin's `Charrette` 24 at 250; Cote d'Ivoire's `Charretée asine` and Mali's
`Cart (ox)` get no offer, and Burkina Faso serves no cart label.  No
country's own evidence plainly puts its carts above 682: Mali's reported
`Charretée` factors (3,729) have a median of 250 kg and a p90 of 300, with
30 above 682 (its sold-side factors: 4 of 122, max 1,000); no other cart
label carries a reported factor, and no other country serves a cart label
(Burkina Faso's undecoded `UML` codes could hide one).

## Tests and mutants

Round 1: the three lane test files and every test file naming the crop kg
ladder, `quantity_audit` or Metrology (69 files): 2,944 passed, 2 skipped,
1 xfailed, 0 failed; 25 mutants, all killed.  Round 2: 21 mutants of the
new rules, all killed, each against tests that pass unmutated; one (a
listed country judged by every country's list) needed a new test,
`9eb621346`.  Round 3 (the cart bound): the five test files this branch
touches, 146 passed; two new tests; 9 mutants of the bound, all killed (55
in all).  With the Ethiopia follow-up merged (`9e1e3481f`): the lane tests
and the Ethiopia crop tests, 210 passed.

On the merge with development `e4b80dc3b` (`5b94145c3`, below): 134 test
files (every file naming the crop kg ladder, `quantity_audit`, Metrology or
`capeau_dercon`; Ethiopia's test files; the derivation, schema, attrs-carrier
and build-hash tests), 4,704 passed, 4 skipped, 0 failed (no `convertdate`
in the image; two need `basis='total'`; Ethiopia `interview_date` not cached
in that root).  A scratch merge with `dd2ed12a0` (#2244) before it: 133 of
those files, 4,679 passed, 5 skipped, 0 failed.

On an earlier merge with development (`59f7a04f2`), the 73 test files
that name the crop kg ladder, `quantity_audit` or Metrology there, on a
re-warmed data root: 3,038 passed, 4 skipped, 0 failed.  Three skips are
the earlier run's (two need `basis='total'`; Tanzania 2020-21 absent from
the root); the fourth, a Malawi `food_acquired` build that exited 2 in the
parallel run, passes when its file is rerun alone (95 passed).  On the
first merge (`93228056c`, development `d84f5ee6d`): cold, 3,001 passed, 37
skipped (cache-gated); warm, 3,035 passed, 3 skipped.

## Merging

Development is merged into this branch twice, each time as one merge
commit, never a rebase: `02bee0a40` merged `31eea084a` into `386ad8bdc`, and
`5b94145c3` merges `e4b80dc3b` (#2235, #2237, #2245, #2243) into
`8d40ea702`.  `git merge-tree --write-tree e4b80dc3b <head>` is clean.

At `5b94145c3` the only conflicts were Burkina Faso, Ethiopia and Mali
`CONTENTS.org`, each two 2026-12-21 entries appended at the end of the file,
this branch's and #2237's: both kept, this branch's first.  Every line either
side added is in the merged file.

At `02bee0a40` the conflicts were the same five files as at every earlier
merge: `transformations.py` (four
hunks): the #1559 block goes BEFORE #2128's `kg_used_off_label` report, so
that report judges a price-implied factor too; the frame keeps #2128's
label columns, then #2138's refused columns (`test_crop_kg_factor.py`'s
column list likewise); the attrs docstring counts seven tallies (eight
under `price_implied=True`).  `AGENTS.md`: development's reported-`KgFactor`
and scope rows (with #2124's `.Quantity_kg_estimate`), plus this branch's
sentences.  Burkina Faso and Ethiopia `CONTENTS.org`: both sides' entries.
The resolution replays the local verification merges (`93228056c` into
`d84f5ee6d`; `59f7a04f2` and `a3f7f7367` into `7b85e5e52`; none pushed).

On `02bee0a40`, warm private root: the 73 crop-kg test files, 3,039
passed, 3 skipped (two need `basis='total'`; one needs a Tanzania 2020-21
crop table the root lacks), 0 failed; the five lane files, 146 passed.  On
`5b94145c3`: the 134 files above, 4,704 passed.

**One cache cost appears only on the merge: Ethiopia re-warms once.**
Hashes, development `e4b80dc3b` against `5b94145c3`: Ethiopia 26 of 563
table, 130 of 2,365 wave and 1 of 38 framework-import fingerprints; no other
country, 0 of 47 btf (against `31eea084a` and `02bee0a40`: 25 of 559, 125
of 2,345, 1 of 38; #2237 adds Ethiopia's `crop_disposition`).  Since #2228 (#2124, #2194), `Ethiopia/_/ethiopia.py`
imports `harvest_kg_factors` and `_screen_reported_factors` in two analyst
helpers (`kg_estimate_receipt`, `crop_cf_candidates`) that no build calls,
and the framework-import fingerprint folds them into every Ethiopia hash;
this branch edits both.  Every Ethiopia table built cold at development and
at the merge is equal (`31eea084a` / `02bee0a40`: 24 of 24; `e4b80dc3b` / `5b94145c3`: 25 of
25, `crop_disposition` included), so
nothing served moves.  Any later edit to the crop kg ladder will re-warm
Ethiopia the same way.

#2237 and #2244 (issue 1959) are on development and so in this merge.  This
PR carries #2244's four `crop_production` keys in its reviewed list.

`Metrology`: #2235 (`4eb1cf2ea`) lands #2016's donor rule for purchases in
`capeau_dercon`, so the guide's "as for purchases" for crop sales now has a
landed rule to be read against; that is checked in the follow-up (review
findings 1-7), not in this merge.

## Rulings on this branch's findings, and what stands (ledger section 6)

Ruled 2026-12-21: Q1559-8, carts bounded at 682 kg on the rung (above);
Q2210-11, the sold unit goes to a follow-up lane (above); Q1559-11, `Autre`
refused on the rung as a catch-all (Niger's 12 rows), accepted.

These stand as built:

- Granaries: Mali's `Grenier` stays uncapped on the rung with no upper
  bound, as built (accepted 2026-12-22: the ruling bounds carts only).  No
  `Grenier` row is offered today; Mali's own `Grenier` factors (67) have a
  median of 100 kg, 5 above 682.

- Q1559-10: the harvest side keeps its flat 250 kg (Mali's 1,581 reported
  `Charretée` factors above it, median 300, max 3,000, stay refused).
- Q1559-9: vehicles stay capped; the rulings name carts and granaries.
- Q2210-7: `harvest-record` names where a borrowed unit came from; the
  token is kept as built, the vocabulary being shared with #2237.
- Q2210-8: borrowed sales train, as ruled; they price worse than recorded
  ones (Uganda 28.7% within 1.25x against 38.6% for held-out recorded
  sales).
- Q2210-9: 1,761 of Togo 2018's borrowed labels (`Sac - 100 Kg`) are
  ambiguous to the shared unit grammar; an issue for the grammar.
- Q2210-10: the majority rule decides on thin support in a few cells
  (Uganda's sweet bananas per litre on 3 sized sales against 1).
- Uganda's `Sack (unspecified)` and `Heap (unspecified)` (361 rows served)
  name a container, not "other", and are not on the catch-all list.
- Q1559-5: the 12-12 memo's stricter gates were not built.

Sue (crop-kg owner)

🤖 Generated with [Claude Code](https://claude.com/claude-code)
```

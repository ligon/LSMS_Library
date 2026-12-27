# GH #2210 follow-up — recorded EHCVM sale units

**Search tier used** — ripgrep and git history. GitNexus unavailable.
Searched for `Unit_sold`, `s16cq16b`, sale and harvest units, the
`crop_production` builders, conversion, valuation, audit and fitting callers.

## §1 Task, restated

Read the sale unit alongside the quantity sold on the original plot-crop
report in Benin, Côte d'Ivoire, Guinea-Bissau and Senegal 2018–19 and
Togo 2018. The five scripts currently serve the sale without its unit.
The harvest keeps its own unit on the index.

## §2 Existing machinery

| Symbol | Location | Role | Decision |
|---|---|---|---|
| `Unit_sold` | `Niger/2018-19/_/crop_production.py`, #824 | Reads the answer with the country's unit mapping | Follow this precedent |
| `_unit_labels`, `_label_map`, `_map_labels` | The respective first-round wave scripts | Map source unit labels, preserving blanks and unmapped labels | Reuse |
| `get_dataframe(categories_only=True)` | `local_tools.py`, also used in `farm_participation.read_labels` | Stata value labels keyed by variable and code | Reuse for Benin |
| `sold_kg_factors` and `median_price_valuation` | `transformations.py` | Use the sale unit where available | Exercise without changing |
| `CATCH_ALL_UNITS` | `transformations.py` and `test_gh2457_catch_all_units.py` | Name every newly served generic unit in its own country | Include Senegal's sale label under the standing rule |
| `_fit_sales` and `_audit_crop_sales` | `metrology/_fit_sales.py`, `quantity_audit.py` | Select the sale unit and identify the source or audit group | Check the new inputs |

## §3 Definitions and conventions in force

- `STANDING.md` §§3–4 and `lsms_library/data_info.yml`, `crop_production.Unit_sold`.
- Ruling Q2210-11 and supporting two-list audit in
  `.coder/ledger/sweep-crop-kg-20261221.md` §§3–6. Q2210-2 still governs
  the fit when an answer is missing.
- Five country `_/CONTENTS.org` notes on the GH #2210 sale comparison.
  The observations there predate this change.

## §4 Invariants and assumptions

Keep the exact harvest grain, quantities, values and conditions. A missing
sale unit stays missing on the report. Decoding a sale code never depends on
the unit that this household reported for harvest. Senegal uses separate
code lists. Togo has different spellings for sized sacks. Benin uses two
lists even within the sale question. Neither the EHCVM second round nor
the rule for attaching household sales to plots changes.

## §5 Reuse decision

Extend the existing five builders and declare the optional field where
absent. Only Benin needs a local decoder to combine the two documented
code lists. Test against the original codes, including the units of
partial sales. Check for losses, unexpected fallback and changes outside
the new column, including later waves and harvest factors. The registry
files contain obsolete comments on the absence of the first-round unit.
Measure the effect of any registry edits on cache fingerprints.

## §6 Open questions for the human

None for Q2210-11. Leave sale condition, price interpretation, outliers
and any new conversion rules outside this change.

### Phase 3 — verification

- Benin `_sale_units` — OK (§§2–5). The two lists recover all 4,881
  answers, including 2,865 recorded with high codes. A missing answer
  remains missing and an unlabelled code fails the build.
- The five wave scripts and registries — OK (§§1–4). Source comparisons
  included incomplete sales. All 29,119 unit answers reached both the
  country tables and the assembled Feature. The sale fit retains 29,113
  of those answers after its own inclusion rule. Five Togo reports still
  borrow the harvest unit and one Benin report has neither unit.
- On 106,982 rows the ordered keys, original fields other than `Unit_sold`,
  later waves and harvest factor frames matched `5d46293a5` by digest.
  Changes in sold factors and in the sale fit are expected. The five
  registries and builders alone change 116 country and 116 wave fingerprints.
- `TestFirstRoundSaleUnit` — OK (§§2–5). The source check walks only
  countries with a panel crosswalk. The focused suite passed 478 tests
  with no skips, including EHCVM crop-condition checks, Metrology sale
  tests, kilogram conversions and median-price valuation.
- The first GitHub run exposed two file digest checks for the former unit
  projections. Check the exact extensions and verify the original digests
  after reversing just those edits. The 354 additional checks passed.
- Senegal's 414 `Autre (à préciser)` sale answers require the existing
  catch-all rule (#2457). Updated the country list, retained all reports and
  verified that none gains an inferred weight. The targeted 14 checks passed.
  The shared module also enters the Ethiopia, GhanaLSS and Uganda build
  fingerprints. Relative to 5d46293a5 this brings the total to 207 country
  and 726 wave fingerprints. These same three countries already rebuild
  with #2523. No build transform registry entry changed.

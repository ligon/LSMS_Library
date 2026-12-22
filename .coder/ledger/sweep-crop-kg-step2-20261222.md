# Prior-Art Ledger — crop-kg step 2 (GH #2210, #1559): findings 1-7 of review 4ec2b986

> Per-task ledger.  Branch `sweep/crop-kg-step2-20261222`, from GitHub
> development `b2b59c8f1` (the merge of #2261).  Inherits `STANDING.md`,
> `CLAUDE.md` and `lsms_library/data_info.yml`.  The first review of #2261
> (`4ec2b986`, findings 1-7; `evidence/review.md` of that dispatch) is the
> task list.

**Search tier used:** ripgrep+git floor (the gitnexus MCP server did not
connect: CONNECTION_CLOSED).  Blast radius by `rg`: the edits are to two
docstrings (`Metrology.capeau_dercon_sales`, `transformations.harvest_kg_factors`),
the metrology guide, five `CONTENTS.org`, the step-1 ledger and one test file.
No callable's body changes.

## §1 Task, restated
Seven findings of the first review of #2261 (the crop kg sweep, merged as
`b2b59c8f1`), against the opt-in price-implied crop kg rung
(`harvest_kg_factors(price_implied=True)`, #1559) and the crop sale fit
(`Metrology.capeau_dercon_sales`, #2210).  None of them changes a served
frame.  1: two registered sale keys pair a quantity and a value from
different windows and train the sale fit without a word.  2: the guide and
docstring said the sale fit applies the purchase donor rule "as for
purchases"; that rule (#2016) has since landed (#2235 `4eb1cf2ea`,
`fc15025b2`) and differs.  3: `eligible=` puts Malawi's overruled sales back.
4: nothing tests that held-out sales cast no vote on a cell's dimension.
5: Mali's donkey-cart numbers were wrong in prose.  6: a frame naming no
country caps carts at 250 kg again without saying so.  7: superseded
pre-ruling sentences in the CONTENTS files.

## §2 Existing machinery (this task's area)

| symbol | path:line | what it does | tested? | reuse / extend / new |
|--------|-----------|--------------|---------|----------------------|
| `_fit_food._provenance` | `lsms_library/metrology/_fit_food.py:165` | #2016 purchase rule: `Derivation` class half + Site Q `Quantity` half (both tails); `eligible` governs training only, `validate_non_donors` validation | `tests/test_gh2016_metrology_provenance.py` | reference for finding 2 |
| `_fit_sales._provenance` | `lsms_library/metrology/_fit_sales.py` (~220-292) | sale rule: `Derivation` half only (shared classes + `SALE_DONOR_CLASSES`); a supplied `eligible` returns no exclusion, so it governs training AND validation | `tests/test_gh2210_metrology_sales.py` | documented, unchanged |
| `_fit_sales.fit_sales` | same file, `_dimensions(requested, amounts, admit, rule="majority")` | the majority vote is over `admit`, which excludes held-out sales | new test (finding 4) | tested |
| `_country_unit_mask` | `lsms_library/transformations.py:7147` | per-country unit lists; country-less frame: `'any'` (catch-all refusal: union of every list) or `'none'` (exemptions: nothing) | `tests/test_gh1559_price_implied_rung.py` | documented, unchanged |
| `quantity_audit._audit_crop_sales` | `lsms_library/quantity_audit.py:~940` | Site Q's crop-sale screen, cells on `Unit_sold`; `implausible_quantities` refuses `Quantity_sold` / `Sale_price` | yes | sizing for the §6 question only |

## §3 Definitions & conventions in force
- The #2016 purchase donor rule: `docs/guide/metrology.md` lines ~129-157 and
  `_fit_food._provenance`'s docstring (ruling 2026-12-21: `eligible` governs
  training only, `validate_non_donors` validation).
- Q2210-6 (majority dimension), Q2210-2 (borrowed harvest unit), Q2210-3
  (`SALE_DONOR_CLASSES`): step-1 ledger §6.
- Q1559-6 (catch-alls), Q1559-1 (carts and granaries uncapped), the 682 kg cart
  bound: step-1 ledger §6; `PRICE_IMPLIED_CATCH_ALL_UNITS` is read by name by
  `crop_disposition` and is not renamed.
- `CONTENTS.org` is documentation and is excluded from the cache hash
  (CLAUDE.md, "Cache Behavior").

## §4 Invariants & assumptions
- Docstring and comment edits are excluded from build fingerprints by
  `_build_registry._norm`; verified by the hash probe (§7).
- A dated correction is added beside a wrong sentence in a CONTENTS file or a
  ledger; history is not rewritten.

## §5 Reuse decision

| quantity | decision | reason |
|----------|----------|--------|
| finding 1 | disclose only | the reviewer's suggested fix; excluding the window sales would cost Mali the price in 414 of 502 cells (§7).  The coordinator can overrule. |
| finding 2 | correct the text; parity is a ruling question (§6) | changing the sale rule changes default fits |
| finding 4 | one test on the existing toy frame | the reviewer's mutant m1 survived all 146 lane tests |
| finding 6 | docstring only | changing the record's `uncapped` string is a logic edit inside the kg ladder and would re-warm Ethiopia (its `_/` imports `harvest_kg_factors`, #2228) |

## §6 Open questions for the human

**Q-S2-1 (finding 2): should the crop sale fit follow the purchase donor rule
in full?**  The purchase fit (`Metrology.capeau_dercon`, GH #2016, landed with
#2235 `4eb1cf2ea` and `fc15025b2`) keeps a purchase out of training and
validation when (i) its `Derivation` key is in a non-donor class or (ii) Site
Q flags its `Quantity` in either tail; `eligible=` replaces that rule for
training only, and `validate_non_donors=True` admits the flagged held-out
purchases as validation targets.  The sale fit (`capeau_dercon_sales`, #2210)
differs in three ways: (a) it has no Site Q half; (b) a supplied `eligible=`
replaces the rule for training AND validation; (c) it has no
`validate_non_donors`.  This branch only documents the difference.

Sizing (cold, private roots, `b2b59c8f1`, 15 countries with sales, 217,443
sales in the default fits).  Site Q's crop-sale screen judges a sale in its
own `Unit_sold` cell; `implausible_quantities` refuses the sale columns, so
(a) needs a sale predicate in `quantity_audit` built from `_audit_crop_sales`.
`Quantity_sold` has an upper tail only (`_NEAR_ZERO_COLUMNS` does not list it).

| Site Q upper tail on | sales named | of them in the default fit | countries |
|---|---|---|---|
| `Quantity_sold` | 69 | 67 | Malawi 19, Uganda 11, Tanzania 8, Mali 6, CotedIvoire 6, Nigeria 5, Ethiopia 4, Togo 4, Benin 4, GhanaLSS 2 |
| `Sale_price` (`Value_sold / Quantity_sold`) | 57 | 57 | Uganda 16, Burkina Faso 13, Nigeria 6, Mali 5, Ethiopia 4, Benin 4, CotedIvoire 4, Malawi 2, GhanaLSS 2, Togo 1 |

No sale is named by both.  (b) and (c) change nothing by default: Malawi is
the only country with a flagged sale (106), and only an `eligible=` call sees
the difference.

Options: (1) leave the sale rule as it is (this branch); (2) (b) and (c)
only: `eligible=` governs training, a new `validate_non_donors=` governs
validation, as for purchases; default fits unchanged; (3) (2) plus (a), on
`Quantity_sold` (the column the purchase half screens), which changes the
default fit of the 10 countries above.

Recommendation: (2) now.  It makes the two entry points' arguments mean the
same thing, which is what finding 3 tripped over, and it moves no default
fit.  (a) is worth asking separately: 67 of 217,443 admitted sales, and the
two candidate columns name disjoint sets, so the choice of column is itself
a decision.  Not built until ruled.

---
## §7 Measurements (cold, private roots, `b2b59c8f1`, 2026-12-22)

Scripts `scripts-ckg2/s2_measure.py`, `s2_extra.py`; results
`out/ckg2-m{A,B,C}/s2.*.json`, `out/ckg2-x{A,A2,B,C}/x2.*.json`.

- Finding 1, the review's definition (its `win.py`): Mali `tree-sale-window`
  331 sales (2014-15 203, 2017-18 128), 321 in the fit, 89.5% of those crops'
  sales; leaving them out (`eligible=~window`, which re-admits nothing: Mali
  and Niger have no flagged sale) costs the price in 414 of 502 cells, the
  other 88 unchanged (`observations` 4,775 -> 4,454).  Niger
  `dry-season-sale-window` 438 sales (2011-12), 418 in the fit, 8.9%; 509 of
  2,992 cells lose their price, the rest move 0.134 to 7.806 (median 1.0).
  The review, at #2261's head before its merge with development, counted 322
  and 417 of 505 for Mali; Niger agrees.
- Finding 3: Malawi default `observations` 38,855, `excluded_from_eligible`
  106 (`contradiction-price-harvest` 102, `sale-basis-from-price-overrule` 4);
  an all-true `eligible` 38,961, `admitted_by_eligible` 106.  (The review:
  38,856 -> 38,962, at the pre-merge head.)
- Finding 5: Mali, keyword on, 993 rows served; `Cart (donkey)` 2018-19 Mil
  309 at 317.31 kg and Maïs 261 at 215.0; `Charretée` 2014-15 Coton 54 at
  255.32.
- Finding 6: with `attrs['country']` removed (no `country` level or column):
  Malawi 27,440 -> 25,030 (`refused_above_max` 2,435 `Ox-Cart`;
  `refused_catch_all` 639 either way, so the catch-all refusal still fires),
  Mali 993 -> 630 (`refused_above_max` 363: Mil 309, Charretée 54);
  `uncapped_served` 0, `uncapped` text unchanged.
- Finding 7: Malawi's cart-bound refusals are 2013-14 Cassava 17 at 708.33 kg
  and 2010-11 Citrus 8 at 1,050.
- Q-S2-1 sizing: the table in §6.

### Phase 3 — verification
(filled below at the head)

## §8 Draft PR body (unposted)
(filled below)

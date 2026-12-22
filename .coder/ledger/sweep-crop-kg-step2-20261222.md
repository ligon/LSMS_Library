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

Sizing (cold, private roots, `b2b59c8f1`; the 15 countries whose
`crop_production` records sales, 217,443 sales in the default fits; the 16th,
EthiopiaRHS, has no sale fields and the fit refuses it).  Site Q's crop-sale screen judges a sale in its
own `Unit_sold` cell; `implausible_quantities` refuses the sale columns, so
(a) needs a sale predicate in `quantity_audit` built from `_audit_crop_sales`.
`Quantity_sold` has an upper tail only (`_NEAR_ZERO_COLUMNS` does not list
it), where the purchase half screens both tails: a lower tail for sales would
be new screening, not parity.  Called directly with `tails=('low',)`,
`_audit_crop_sales` names 26 sales, 25 in the fit (Burkina Faso 12, Uganda 4,
Mali 3, Ethiopia 3, Benin 2, CotedIvoire 2).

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
  The review counted 322 and 417 of 505 for Mali (Niger agrees), at #2261's
  head before its merge with development, which is a plausible cause; the
  difference is not traced.
- Finding 3: Malawi default `observations` 38,855, `excluded_from_eligible`
  106 (`contradiction-price-harvest` 102, `sale-basis-from-price-overrule` 4);
  an all-true `eligible` 38,961, `admitted_by_eligible` 106.  (The review:
  38,856 -> 38,962, at the pre-merge head; the one-sale difference is not
  traced.)
- Finding 5: Mali, keyword on, 993 rows served; `Cart (donkey)` 2018-19 Mil
  309 at 317.31 kg and Maïs 261 at 215.0; `Charretée` 2014-15 Coton 54 at
  255.32.
- Finding 6: with `attrs['country']` removed (no `country` level or column):
  Malawi 27,440 -> 25,030 (`refused_above_max` 2,435 `Ox-Cart`;
  `refused_catch_all` 639 either way, so the catch-all refusal still fires),
  Mali 993 -> 630 (`refused_above_max` 363: Mil 309, Charretée 54);
  `uncapped_served` 0, `uncapped` text unchanged.
- Finding 7: Malawi's cart-bound refusals are 2013-14 Cassava 17 at 708.33 kg
  and 2010-11 Citrus 8 at 1,050.  The first price-implied entry of each of the
  ten countries carries "An offer above 250 kg is refused", which the later
  rulings changed for carts and granaries; each gets a dated note.  Nigeria
  and Uganda record no later rung entry, so their note says what was measured
  at `b2b59c8f1`: Nigeria 100 served, 92 `Pick-up` refused above the cap, no
  catch-all offer; Uganda 1,692 served, none refused.
- EthiopiaRHS: no `Quantity_sold` / `Value_sold`; `capeau_dercon_sales`
  refuses the frame (the 16th `crop_production` country).
- Q-S2-1 sizing: the table in §6.

### Phase 3 — verification
- `Metrology.capeau_dercon_sales` docstring — OK (anchored on §2, §3): states
  the sale rule as `_fit_sales._provenance` implements it, against the purchase
  rule as `_fit_food._provenance` implements it.
- `harvest_kg_factors` docstring, `price_implied` — OK (§2): the country-less
  behaviour is `_country_unit_mask`'s documented `'any'` / `'none'`, measured
  in §7.
- `test_a_held_out_household_casts_no_vote_on_the_dimension` — OK (§2): passes
  at the head; kills the review's mutant m1 (`admit | held`) and a second
  (`valid` reports, held or not), each failing only this test (-x).
- Guide and CONTENTS prose — OK (§7): every number re-measured cold at
  `b2b59c8f1`.
- Hash probe, base `b2b59c8f1` against head `ae5831ded`: 0 of 563
  `_table_cache_hash`, 0 of 2,365 `Wave._input_hash` (30 `None` on both sides),
  0 of 47 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint`.  Positive control (a no-op statement in
  `harvest_kg_factors` at the head): 26 / 130 / 0 / 1, all Ethiopia, so the
  probe sees that function and its docstring edit is excluded.
- Unit tier (134 files, `merged_tests7.txt`, `-n 6 --dist=loadfile`, BLAS
  pinned, warm private root `ckg-mt1`) at `ae5831ded`: 4,707 passed, 4 skipped
  (convertdate; purchase_gap x2; Ethiopia interview_date not cached), 1
  failed: the new test, which asked for `native_unit == "Kg"` where the
  report spells it `kg`.  Fixed in `cde79b78f` (that commit also carried this
  ledger's first full draft, which its message does not say); there the file
  passes 23 of 23 and both mutants fail only the new test.  Re-run of the
  tier at `cde79b78f`: 4,708 passed, 4 skipped (the same four), 0 failed (`-n 8`).  The
  commits after `cde79b78f` touch only `docs/`, `CONTENTS.org` and `.coder/`.
- Tests that read the edited documents and are not in the 134-file list (42
  files found by `rg` for a country `CONTENTS.org`, a `docs/guide` path or
  `metrology.md`, plus four checks over every `CONTENTS.org`:
  `test_no_build_input_in_contents_org`, `test_no_c1_controls_in_curated_labels`,
  `test_metric_decimal_comma`, `test_notes`; list in
  `scripts-ckg2/docs_tests.txt`), at `3e84be78e`: 2,196 passed, 131 skipped
  (data-gated), 4 xfailed, 0 failed.
- Hash probe repeated at `3e84be78e` (after the CONTENTS notes on all ten
  countries): 0 of 563 / 2,365 / 47 / 38 against `b2b59c8f1`..
- Data roots: every measurement root under 330 MB; the test root 6.0 GB.

## §8 Draft PR body (unposted)

Addresses #2210
Addresses #1559

Findings 1 and 3-7 of the first review of #2261 (`4ec2b986`), on top of
development `b2b59c8f1`.  Docs, one test, and dated corrections; no behaviour
changes and no served frame moves.  Finding 2 is answered in prose here; the
behaviour question it raises is a ruling question (ledger §6, Q-S2-1) and is
not built.

- **Finding 1, disclosed.** The guide's "Crop sales" section and the
  `capeau_dercon_sales` docstring name the two window keys that train the sale
  fit though their quantity and value may cover different windows:
  `Mali::crop_production::tree-sale-window` (331 sales, 321 in the fit, 89.5%
  of those crops' sales; leaving them out costs the price in 414 of 502
  cells) and `Niger::crop_production::dry-season-sale-window` (438, 418,
  8.9%; 509 of 2,992 cells lose their price, most others do not move, the
  extremes are 0.13 and 7.8 times).  Disclose only, as the review suggested; excluding them by
  default would need a ruling.
- **Findings 2 and 3, corrected.** "As for purchases" is replaced by what the
  sale fit does against #2016's landed rule: the `Derivation` half only (no
  Site Q half), `eligible=` replacing the rule for training and validation,
  no `validate_non_donors`.  The guide says an all-true `eligible` puts
  Malawi's 106 overruled sales back (`observations` 38,855 -> 38,961), and
  that under any `eligible` the flagged held-out sales are still checked.
- **Finding 4, tested.** Holding out every Kg seller on the test frame sends
  the sacks to litres; the review's mutant (held-out sales vote) and a second
  one are killed by the new test.
- **Finding 5, corrected.** Mali's 570 `Cart (donkey)` rows are 309 millet at
  317.3 kg and 261 maize at 215.0 kg; dated notes in `Mali/_/CONTENTS.org`
  and the step-1 ledger.  #2261's PR body carries the old number and is not
  edited.
- **Finding 6, documented.** On a frame naming no country, every catch-all is
  refused and carts and granaries are capped at 250 kg again (Malawi 25,030
  rows instead of 27,440, Mali 630 instead of 993); the record's `uncapped`
  text is unchanged (changing it would re-warm Ethiopia).
- **Finding 7, marked.** Pre-ruling sale-fit sentences in Uganda, Ethiopia
  and Nigeria, and the "An offer above 250 kg is refused" sentence of the
  first price-implied entry in all ten countries, carry a dated note;
  Malawi's 1,050 kg cart offer is the citrus, the cassava's is 708 kg.

Measured cold in private roots at `b2b59c8f1` (ledger §7).  Hashes: 0 moved
of 563 / 2,365 / 47 / 38 at `ae5831ded` and at `3e84be78e` (positive control:
a no-op in `harvest_kg_factors` moves Ethiopia 26 / 130 / 0 / 1).
Unit tier (134 files): 4,708 passed, 4 skipped, 0 failed at `cde79b78f`;
the 46 tests outside it that read `CONTENTS.org` or the guide: 2,196 passed,
131 skipped, 4 xfailed, 0 failed at `3e84be78e`.  Mutants: 2 of 2 killed by
the new test (finding 4 is the only finding with a rule to mutate).

Ledger: `.coder/ledger/sweep-crop-kg-step2-20261222.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

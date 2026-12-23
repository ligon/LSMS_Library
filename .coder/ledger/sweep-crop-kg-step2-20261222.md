# Prior-Art Ledger — crop-kg step 2 (GH #2210, #1559): findings 1-7 of review 4ec2b986

> Per-task ledger.  Branch `sweep/crop-kg-step2-20261222`, from GitHub
> development `b2b59c8f1` (the merge of #2261).  Inherits `STANDING.md`,
> `CLAUDE.md` and `lsms_library/data_info.yml`.  The first review of #2261
> (`4ec2b986`, findings 1-7; `evidence/review.md` of that dispatch) is the
> task list.

**Status 2026-12-22:** Q-S2-1 ruled (option 2) and built: `6194afa3d`, with a
fix in `0b50c962f` (`6194afa3d` returned two masks where the split expects
three on a frame with no `Derivation` key, so such a frame raised; the mutant
run's baseline caught it, and nothing below was measured at `6194afa3d`).
Both on the merge of GitHub development `dec18ef52` (`2dcdbd666`).
Verification at `0b50c962f` is in §7 "Option 2".  Next action if resumed:
none on the code; review, and the draft Site Q issue in §6 awaits a decision
to file.

**Search tier used:** ripgrep+git floor (the gitnexus MCP server did not
connect: CONNECTION_CLOSED).  Blast radius by `rg`: the edits are to two
docstrings (`Metrology.capeau_dercon_sales`, `transformations.harvest_kg_factors`),
the metrology guide, five `CONTENTS.org`, the step-1 ledger and one test file.
No callable's body changes.  [Out of date since `6194afa3d` (2026-12-22):
option 2 changed the bodies of `_fit_sales._provenance` and `fit_sales`, and
the signature of `Metrology.capeau_dercon_sales`.  Noted 2026-12-23 after
the review of #2288, finding 3.]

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

**Ruled 2026-12-22 (maintainer, via the coordinator): option 2.**  Built in
`6194afa3d` and `0b50c962f`: `capeau_dercon_sales(..., validate_non_donors=False)`;
`_fit_sales._provenance(rows, held, candidate, supplied, validate)` returns
the training and validation masks separately, as `_fit_food._provenance`
does.  A supplied `eligible` governs training only; `validate_non_donors=True`
admits the flagged held-out sales as validation targets; a non-bool raises
`TypeError`.  (a), the Site Q half, is left as is and the guide and docstring
say it is open.  F1 disclose-only accepted.

*One choice of mine, flagged:* the sale record keeps its `applied` key (it
now means "governed training") and states the validation side by which count
is present (`excluded_from_validation` or `validation_targets`), rather than
the purchase record's `applied_to_training` / `applied_to_validation`.  That
keeps a default call's record, and so its fit ID, byte-identical to base
(pinned by `test_the_default_record_is_the_one_before_the_split`).  Renaming
for symmetry would change the fit ID of every country with a keyed sale, though no
estimate would move.

**Draft issue (not filed) for (a).**

- Title: Crop sale fit: should Site Q's sale screen keep a sale out of the fit, as for purchases?
- Tier: low (methodology; 67 of 217,443 admitted sales).
- Body:

  > The purchase fit (`Metrology.capeau_dercon`, #2016) keeps a purchase out of
  > training and validation when Site Q flags its `Quantity` in either tail
  > (`quantity_audit.implausible_quantities` on `food_acquired`, ruling R11's
  > predicate).  The crop sale fit (`Metrology.capeau_dercon_sales`, #2210)
  > applies only the rule's `Derivation` half; ruling Q-S2-1 (2026-12-22) left
  > the Site Q half open.
  >
  > Sizing, cold at development `b2b59c8f1`, the 15 countries whose
  > `crop_production` records sales (217,443 sales in the default fits):
  >
  > | Site Q upper tail on | sales named | of them in the default fit | named, by country |
  > |---|---|---|---|
  > | `Quantity_sold` | 69 | 67 | Malawi 19, Uganda 11, Tanzania 8, Mali 6, CotedIvoire 6, Nigeria 5, Ethiopia 4, Togo 4, Benin 4, GhanaLSS 2 |
  > | `Sale_price` (`Value_sold / Quantity_sold`) | 57 | 57 | Uganda 16, Burkina Faso 13, Nigeria 6, Mali 5, Ethiopia 4, Benin 4, CotedIvoire 4, Malawi 2, GhanaLSS 2, Togo 1 |
  >
  > No sale is named by both.  Site Q screens `Quantity_sold` in the upper tail
  > only (`_NEAR_ZERO_COLUMNS` does not list it), where the purchase half uses
  > both tails; a lower tail would be new screening (26 sales, 25 in the fit,
  > from `quantity_audit.audit_quantities(cp, 'Quantity_sold',
  > table='crop_production', tails=('low',))`: Burkina Faso 12, Uganda 4,
  > Mali 3, Ethiopia 3, Benin 2, CotedIvoire 2).
  >
  > Building it needs a per-row predicate for sales: `implausible_quantities`
  > refuses `crop_production.Quantity_sold` and `Sale_price`, which Site Q
  > judges in their own `Unit_sold` cells (`_audit_crop_sales`).  It would
  > change the default fit of the countries named above.
  >
  > Questions: (1) apply a Site Q half to sales at all?  (2) on which column:
  > `Quantity_sold` (the column the purchase half screens), `Sale_price` (the
  > price the fit estimates), or both?  (3) lower tail: no, or new screening?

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

### Option 2 (ruling Q-S2-1), at `0b50c962f`, base GitHub development `dec18ef52`

- Default fits, cold, base `dec18ef52` against head `0b50c962f`, the 15
  countries whose `crop_production` records sales (`scripts-ckg2/fits_dump.py`,
  `fits_cmp.py`; steps `ckg2-fb`, `ckg2-fh4`; no holdout):
  15 of 15 equal in `fit_id`, `manifest`, `prices()`,
  `conversions()` and `measurements()` (`observations` 217,443 in all,
  Malawi 38,855; `nondonor` 106 in Malawi only).
- Malawi, all-true `eligible`, same runs: `observations` 38,961 at base and at head,
  `admitted_by_eligible` 106, `evaluation` in_fit 38,961 / unknown 26 on
  both.  The record differs only in its validation count, `validation_targets`
  0 at base and `excluded_from_validation` 0 at head, so this fit's ID moves
  (`88ac7c3c8e52` -> `347569170cf7`), as stated in §8.
  No holdout is passed there, so this shows the training side only;
  validation (`excluded_from_validation` / `validation_targets`,
  `evaluation`) is evidenced by the synthetic tests.
- Tests: four new tests in `tests/test_gh2210_metrology_sales.py` (the default
  record is the one before the split; `eligible` governs training only;
  `validate_non_donors` admits validation targets only; both switches fit and
  check as a frame without the keys) and a four-way `TypeError` parametrize;
  `test_a_supplied_eligible_governs` unchanged.  The file: 31 passed at
  `0b50c962f` (mutant-run baseline, warm root `ckg-mt1`).
- Mutants (`scripts-cropkg/mut_step2b.json`, `-x`, the file), 8 of 8 killed:
  R1 `eligible` reaches validation again (base behaviour) -> 
  `test_eligible_governs_training_only`; R2 `validate_non_donors` ignored and
  R3 it also admits to training -> `test_validate_non_donors_admits_...`; R4
  the record names `validation_targets` under `eligible` and R5 the held-out
  evaluation follows the training mask -> `test_eligible_governs_training_only`;
  R6 the bool check dropped -> `test_validate_non_donors_must_be_a_bool[1]`;
  R7 the default record gains a key (would move every keyed country's fit ID)
  -> `test_the_default_record_is_the_one_before_the_split`; M1 the review's
  m1 (held-out sales vote) -> `test_a_held_out_household_casts_no_vote_...`.
- Hash probe, base `dec18ef52` against `0b50c962f`: 0 of 571
  `_table_cache_hash`, 0 of 2,390 `Wave._input_hash` (30 `None` on both
  sides), 0 of 47 `build_transforms_fingerprint`, 0 of 38
  `framework_imports_fingerprint` (steps `ckg2-pb3`, `ckg2-ph4`).  The same
  0 at `6194afa3d` (`ckg2-ph3`).
- Unit tier (134 files, `merged_tests7.txt`, `-n 6 --dist=loadfile`, BLAS
  pinned, warm root `ckg-mt1`) at `0b50c962f`: 4,725 passed, 4 skipped (convertdate;
  purchase_gap x2; Ethiopia interview_date not cached: the same four as at
  `cde79b78f`), 0 failed, in 16.5 min.
- Doc-reading tests (46 files, `docs_tests.txt`, `-n 2`) at `0b50c962f`:
  2,197 passed, 130 skipped
  (data-gated), 4 xfailed, 0 failed (at `3e84be78e`: 2,196 / 131 / 4; one
  more data-gated test ran here).
- Roots: the two fit roots 719 MB each; the warm test root `ckg-mt1` is now
  16 GB, almost all L1 `dvc-cache` blobs fetched by tests at the merged head
  (harmonized parquets under 200 MB per country; `/local` has 359 GB free).
  Over the 10 GB guide for measurement roots; it is a test root, flagged.
- Sweep for stale text (`rg` for `validate_non_donors`, "training AND
  validation", "There is no"): the guide, both docstrings and the tests agree;
  §6's description of the base behaviour is kept as the question was asked.

## §8 Draft PR body (unposted)

Addresses #2210
Addresses #1559

The first review of #2261 (`4ec2b986`), findings 1-7, on top of GitHub
development `dec18ef52`.  One behaviour change, by ruling (Q-S2-1, option 2):
the crop sale fit's `eligible=` now governs training only, and a new
`validate_non_donors=` governs validation, as for purchases.  No default fit
moves and no cache hash moves.  Everything else is docs, tests and dated
corrections.

- **Finding 2, built (ruling Q-S2-1, 2026-12-22, option 2).**
  `Metrology.capeau_dercon_sales(..., eligible=None, validate_non_donors=False)`.
  A supplied `eligible` replaces the donor rule for training only (the
  record counts `admitted_by_eligible`); the flagged held-out sales stay
  unchecked (`excluded_from_validation`) unless `validate_non_donors=True`
  (`validation_targets`).  A non-bool raises `TypeError`.  Before this, a
  supplied `eligible` also re-admitted the flagged sales to validation.
  The rule's Site Q half is not applied to sales; the guide and docstring
  say that is open (a draft issue is in the ledger, §6).
  *Record shape:* the sale record keeps `applied` (it now means "the rule
  governed training") and states the validation side by which count is
  present, rather than the purchase record's `applied_to_training` /
  `applied_to_validation`.  This keeps a default call's manifest, and so its
  fit ID, identical to base; a test pins it.  A call with `eligible=` gets a
  different record, so its fit ID differs from base's.
- **Finding 1, disclosed.** The guide's "Crop sales" section and the
  `capeau_dercon_sales` docstring name the two window keys that train the sale
  fit though their quantity and value may cover different windows:
  `Mali::crop_production::tree-sale-window` (331 sales, 321 in the fit, 89.5%
  of those crops' sales; leaving them out costs the price in 414 of 502
  cells) and `Niger::crop_production::dry-season-sale-window` (438, 418,
  8.9%; 509 of 2,992 cells lose their price, most others do not move, the
  extremes are 0.13 and 7.8 times).  Disclosure only, as ruled.
- **Finding 3, corrected.** "As for purchases" is replaced by what the sale
  fit does: the `Derivation` half of #2016's rule, Malawi's two
  `suspect-lot` keys (106 sales), and the two switches above.  An all-true
  `eligible` puts Malawi's 106 back into training (`observations` 38,855 ->
  38,961).
- **Finding 4, tested.** Holding out every Kg seller on the test frame sends
  the sacks to litres; the review's mutant (held-out sales vote) is killed by
  the new test.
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

Verification (ledger §7): default fits of the 15 sale countries, cold, base
`dec18ef52` against head: 15 of 15 identical (fit ID, manifest, prices, conversions, measurements).  Hashes against `dec18ef52`: 0 moved
of 571 / 2,390 / 47 / 38.  Mutants: 8 of 8 killed (one per rule of the split,
the bool check, the default record, and finding 4's).  Unit tier (134 files):
4,725 passed, 4 skipped, 0 failed; the 46 tests outside it that read `CONTENTS.org` or the guide:
2,197 passed, 130 skipped, 4 xfailed, 0 failed.  The findings' numbers were measured cold at `b2b59c8f1`; the
merge of `dec18ef52` touches no sale-fit, kg-factor or crop file.

Ledger: `.coder/ledger/sweep-crop-kg-step2-20261222.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

# Prior-Art Ledger — sweep/malawi-input-payments-20261224 (issue 2395, step 1, Malawi)

Branch from GitHub development `726350aa9`.  Second of three (Ethiopia first, Tanzania after).

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve what the household paid for each bought input in Malawi `plot_inputs`, as recorded, in every
wave that asked.  Impute nothing; keep missing apart from zero; count a payment once; keep the
purchase's quantity and unit beside it; move no other column, row or wave.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `assemble_plot_inputs`, seed and fertilizer blocks | `Malawi/_/malawi.py` | builds the table per wave | extend after §6 |
| Module H rows, `Carrier_role = 'reported_H_component'` | same | one `Farm-level` row per seed purchase or gift: `Acquisition_quantity`, `_unit`, `_value`, `_kind` | already serves the seed payments |
| `Purchased`, `Quantity_purchased`, `Unit_purchased` on the planted-seed row | same | the same purchase, summed, where the crop has one seed observation | no payment there today |
| Mali P8, Ethiopia `Farm-level` seed rows | `Mali/2017-18/_/plot_inputs.py`, `Ethiopia/_/ethiopia.py` | a household purchase with no plot, once, on its own row | the model for §6 question 2 |

## §3 Definitions in force

- `Value_purchased`, `Quantity_purchased`, `Unit_purchased`: `lsms_library/data_info.yml`, `plot_inputs`.
- The script hashes in `Malawi/_/data_scheme.yml` (top block) must follow any edit to a wave script.

## §4 The country idiosyncrasies that bear on this

- Fertilizer, manure and chemicals are recorded per plot when used (modules D and K) and per household
  when bought (module F), with no plot.  No table reads module F (#2006).
- Module F asks for purchases "without coupons or vouchers, or on credit".  Coupon purchases are in
  module E, one payment per coupon.
- 2016-17: 73 percent of the panel's first-source payments follow a "No" that should have ended the row
  (#2006, `CONTENTS.org`).  Why is not known.
- The value question covers cash, credit and payment in kind; transport is asked apart.

## §5 What changed

- `malawi.py`: `_input_purchase_block` reads modules F and E; `_append_input_purchases` adds their rows after
  every row the table had.  One `Farm-level` row per recorded purchase, told apart by `input_obs`.
  `Carrier_role` is `reported_F_purchase` without a coupon and `reported_E_coupon_purchase` with one.
- The five wave scripts name the module F and E files and fields.
- Seed (module H): `Value_purchased` on the `Farm-level` row of a purchase, beside `Acquisition_value`;
  `_seed_acquisition_block` gives a row to every purchase with a quantity or a payment, 0 included.
- `derivations.yml`: `purchase-line-no-input` (a deletion, 102 lines) and `coupon-seed-from-text` (187 rows).
- `_correct_input_payments`, at the end of `_append_input_purchases`: decisions 10 and 11 below, each with a key
  in `derivations.yml` (`payment-in-thousands`, `coupon-purchase-repeated`).  Both reject an unexpected
  nonzero count in a wave. Zero matches are allowed for an absent source. Data tests check the full counts.
- `data_scheme.yml`: the column and its note, the script hashes, the Makefile digest; `country.py`: the same digest.
- CONTENTS.org and the comment in `data_scheme.yml` no longer say 2004-05 has no plot-input roster.

## §6 Decisions (relayed by Sue, 2026-12-24)

1. Seed: the payment is in `Value_purchased` too, on the same row; `Acquisition_value` stays.  They are the
   same money and are never added.
2. Fertilizer, manure and chemicals bought without a coupon: one `Farm-level` row per recorded purchase.
3. 2016-17 after a "No" to the purchase question: served, `Purchased` False,
   `Binding_status` `recorded_after_No_to_purchase`.
4. A payment of 0 is served as 0 (module F).
5. Doubtful payments: served as recorded, listed, none corrected.  (Later: 10 and 11.)

6. Coupon purchases: served on marked rows of their own, seed included, never on a row with a purchase
   without a coupon.  The note says that the payment is a subsidised price.
7. Seed purchases with a payment of 0, or with only a quantity or only a payment: served.  This widens the
   ruling of 2026-11-10 (#1190) for these rows.
8. Coupon lines without a usable input name: no row, registered as a deletion.
9. 2004-05 (`sec_o.dta`): its own branch and PR, later.

The maintainer's answers of 2026-12-24 to question 33, after the review of `cf82bc319`:

10. 45 fertilizer and 10 seed payments entered in thousands are served times 1,000, named one by one
    (`malawi.PAYMENTS_IN_THOUSANDS`; `CONTENTS.org` has the list with the usual prices).  Five and three more stay.
11. The 20 fertilizer purchases of Module F that repeat a coupon purchase count once: the coupon row keeps the
    purchase, the other row loses payment, quantity and unit.
12. The 20 seed pairs and the five high seed payments stay as recorded.

Chosen here: the ten seed payments are corrected in `Acquisition_value` too, because it is the same money as
`Value_purchased`.  The answer as recorded stays on the row, in `ag_h10` or `ag_h19`.  So ten cells of a column that
was served before this branch change.

Numbers that differ from the ones ruled on, because the ruling used a first census of the released lines:

| Group | Census | Served | Why |
|---|---|---|---|
| seed, payment of 0 | 451 | 441 | 10 are 2024-25 households held by both files |
| seed, quantity and no payment | 41 | 39 | the census was wrong by 2 |
| seed, payment and no quantity | about 20 | 20 | |
| coupon fertilizer and chemicals | 20,437 | 20,203 | 187 are legume seed by their text; the rest name no input |
| coupon seed | about 6,500 | 6,710 | the 187 are here |
| coupon lines without an input | 55 | 101 | 28 "chemicals" of 2010-11 and 16 of 2013-14 name none |

Chosen here: the payment is E15 in 2024-25 too, although the release prints another question's text as its
label (questionnaire; `CONTENTS.org`); a coupon purchase is `Purchased` True unless E06 says it was not redeemed.

## §7 Measurements

Served counts and the doubtful values: `Malawi/_/CONTENTS.org`, "what households paid".  By input, before
decision 11, which takes payment, quantity and unit from 20 lines of "fertilizer, no coupon" (8, 0, 9, 1 and 2 by
wave):

| Wave | Input | Rows | Payment | Quantity | Unit | All three | Zero |
|---|---|---|---|---|---|---|---|
| 2010-11 | chemicals, no coupon | 234 | 234 | 234 | 234 | 234 | 0 |
| 2010-11 | fertilizer, no coupon | 6,491 | 6,477 | 6,491 | 6,486 | 6,473 | 0 |
| 2010-11 | manure, compost, no coupon | 124 | 122 | 124 | 124 | 122 | 0 |
| 2010-11 | seed, no coupon | 6,611 | 6,598 | 6,597 | 6,596 | 6,583 | 28 |
| 2010-11 | chemicals, coupon | 8 | 8 | 8 | 7 | 7 | 2 |
| 2010-11 | fertilizer, coupon | 8,721 | 8,718 | 8,719 | 8,718 | 8,715 | 26 |
| 2010-11 | seed, coupon | 2,363 | 2,362 | 2,363 | 2,363 | 2,362 | 320 |
| 2013-14 | chemicals, no coupon | 71 | 70 | 71 | 71 | 70 | 3 |
| 2013-14 | fertilizer, no coupon | 2,348 | 2,344 | 2,344 | 2,341 | 2,340 | 27 |
| 2013-14 | manure, compost, no coupon | 69 | 67 | 69 | 67 | 67 | 3 |
| 2013-14 | seed, no coupon | 2,237 | 2,214 | 2,234 | 2,234 | 2,211 | 22 |
| 2013-14 | fertilizer, coupon | 2,045 | 2,045 | 2,045 | 2,045 | 2,045 | 113 |
| 2013-14 | seed, coupon | 991 | 986 | 991 | 991 | 986 | 477 |
| 2016-17 | chemicals, no coupon | 488 | 403 | 403 | 396 | 396 | 7 |
| 2016-17 | fertilizer, no coupon | 8,439 | 7,996 | 8,001 | 7,935 | 7,930 | 87 |
| 2016-17 | manure, compost, no coupon | 373 | 371 | 372 | 369 | 368 | 9 |
| 2016-17 | seed, no coupon | 8,753 | 8,752 | 8,752 | 8,691 | 8,690 | 137 |
| 2016-17 | fertilizer, coupon | 4,280 | 4,278 | 4,280 | 4,280 | 4,278 | 513 |
| 2016-17 | seed, coupon | 1,935 | 1,935 | 1,935 | 1,934 | 1,934 | 440 |
| 2019-20 | chemicals, no coupon | 706 | 706 | 705 | 697 | 697 | 11 |
| 2019-20 | fertilizer, no coupon | 9,514 | 9,511 | 9,513 | 9,425 | 9,423 | 106 |
| 2019-20 | manure, compost, no coupon | 373 | 373 | 373 | 371 | 371 | 2 |
| 2019-20 | seed, no coupon | 10,544 | 10,544 | 10,541 | 10,481 | 10,481 | 141 |
| 2019-20 | fertilizer, coupon | 2,075 | 2,075 | 2,075 | 2,075 | 2,075 | 385 |
| 2019-20 | seed, coupon | 1,068 | 1,067 | 1,068 | 1,068 | 1,067 | 664 |
| 2024-25 | chemicals, no coupon | 976 | 976 | 976 | 959 | 959 | 7 |
| 2024-25 | fertilizer, no coupon | 8,407 | 8,405 | 8,405 | 8,299 | 8,297 | 66 |
| 2024-25 | manure, compost, no coupon | 678 | 678 | 678 | 671 | 671 | 5 |
| 2024-25 | seed, no coupon | 13,025 | 13,023 | 13,025 | 12,912 | 12,910 | 113 |
| 2024-25 | fertilizer, coupon | 3,074 | 3,074 | 3,074 | 3,074 | 3,074 | 251 |
| 2024-25 | seed, coupon | 353 | 353 | 353 | 353 | 353 | 76 |

Checks:

**The two corrections (decisions 10 and 11)**, cold build of all 28 tables against `8dc31cf35`:

- 200 cells of `plot_inputs` differ and nothing else: `Value_purchased` 75 (55 times 1,000, 20 now missing),
  `Acquisition_value` 10, `Quantity_purchased` 20, `Unit_purchased` 20, `Derivation` 75.  Rows, their order, columns
  and dtypes are equal, and so are the other 27 tables, `nitrogen_kg`, `seed_kg`, `fertilizer_rate`, and the grain,
  quantity-screen, empty-column and missing-code reports.
- Payments without a coupon, before and after (kwacha):

| Wave | Module F | | Seed (Module H) | |
|---|---|---|---|---|
| 2010-11 | 6,833: 53,324,612 | 6,825: 53,328,602 | 6,598: 7,192,954 | the same |
| 2013-14 | 2,481: 43,168,695 | the same | 2,214: 4,635,710 | the same |
| 2016-17 | 8,770: 207,440,004 | 8,761: 207,626,885 | 8,752: 37,869,606 | 8,752: 37,879,596 |
| 2019-20 | 10,590: 269,140,614 | 10,589: 269,456,792 | 10,544: 48,984,226 | 10,544: 49,008,202 |
| 2024-25 | 10,059: 891,658,418 | 10,057: 893,686,343 | 13,023: 210,471,446 | 13,023: 210,556,361 |

- The coupon rows are unchanged.  `inputs_payment_in_thousands` and `inputs_coupon_purchase_repeated` return exactly
  the 55 and the 20 lines, under the served keys.
- 13 test files that read Malawi's `plot_inputs`, with data: 444 passed.  19 altered versions of the two corrections (another
  factor, a line left out, no check of the count, the coupon row blanked instead, and so on) each fail a test.

**Before them**, at `8dc31cf35`, the merge of development `76ab97eab`, unless a line says otherwise.  Commits up to
`61997bd8e` edit text only.

- **Cold builds** in private roots, base `76ab97eab` against `8dc31cf35`.  All 28 tables built and 27 are
  equal (`panel_ids` is a committed file, unchanged).  `plot_inputs` goes from 301,805 to 368,509 rows: none lost, 66,704 added (17,996 / 5,571 / 15,654 / 13,880 / 13,603 by wave).  On the shared rows every earlier
  column is equal, in the same order.  `Feature('plot_inputs')(['Malawi'])` changes the same way.
- **Transforms**: `nitrogen_kg`, `seed_kg` and `fertilizer_rate` give equal frames.  Their notes on plots
  without an amount grow, because a purchase row has none: nitrogen 6,190 to 35,076, seed 2,082 to 7,255.
  `attrs['nitrogen_input_match']` counts the purchase rows too: 70,243 to 125,637 rows with a matched name.
- **Reports**: grain and missing-code reports are the same.  The quantity screen names the same `Quantity`
  rows and more `Quantity_purchased` rows, because the new rows have one: 2013-14 none to 2, 2016-17
  5 to 14, 2019-20 5 to 16, 2024-25 16 to 23.  Under `LSMS_QUANTITY_STRICT=1`, 2013-14 raises for the first
  time.
- **Hashes**, development `dc34b5ec0` against `125339f55`: 29 of 591 tables and 174 of 2,506 waves move, all
  Malawi; 0 of 55 build fingerprints and 0 of 38 framework ones.  Positive control: the same 29 and 174.
- **Tests that changed, with data**, through the CI wrapper: 8 files, 266 run and
  passed, none skipped.
- **Other tests that read this table**, with data, one file at a time (at `bd287a2e9`): 15 files
  pass.  The mutant list is 42 of 42 killed (same commit); number 20 (row numbers given after the refresh selection, 2024-25) by
  `test_gh1275_malawi_plot_inputs.py`, the others by the new file.
- **Unit tier**, whole suite with no credentials, at `bd287a2e9`: 23,592 passed, 7,541 skipped, 4 xfailed, 3
  failed.  All three are time limits on a loaded node (180 s for a subprocess, twice, in
  `test_country_cache_dependencies.py`; 10 s for a `git commit` in `test_pr_docs_lane.py`).  Both files pass when run
  alone at `292b45a2c` (37 passed).  At `8dc31cf35`: 23,900 passed, 7,676 skipped, 3 failed, again time limits
  (`test_gh1480_uganda_invariance_coverage.py`, `test_country_cache_dependencies.py`,
  `test_gh1275_malawi_assets.py`).  Run again alone, the three files pass (89 tests).
- **Tests of the digests renewed in the merge** (`test_gh1742_malawi_cluster_empty_digest.py`,
  `test_gh1237_malawi_make_prereqs.py`): 105 passed; the `test_gh1831_malawi_*` files,
  `test_malawi_plot_inputs_cached_reader.py` and `test_derivations.py` with data: 79 passed with the first of
  them.  `_has_country_builder('cluster_features')` is False on the merged tree.
- **`git merge-tree`** is clean against #2408, #2428, #2441, #2446, #2450 and #2454.  #2447 and #2418 have
  conflicts with development, in files this branch does not touch.
- **Payments too large**: the rule used for Ethiopia, run by wave, input (seed by crop) and unit, with and
  without a coupon, finds no group.  `CONTENTS.org` has the 222 high fertilizer prices, 221 likely due to the
  quantity, and the 157 high seed prices, where five single payments would be usual after a division by 100.

**Units in words, for the change of #2457 that follows this one.**  2,267 released purchase lines have the unit
"Other (specify)" and a text (28 / 445 / 776 / 1,018 in 2010-11, 2016-17, 2019-20 and 2024-25); 2,242 have a payment above 0, together
10.8 million kwacha.  Most are seed: "TINA" on 683.  99 state a weight or a volume in figures.  2013-14 ships no
text, and one coupon line has one (2019-20).  Here the unit stays `Other (Specify)`.
What that change must keep in mind:

- The payment never changes, only the kilograms one unit stands for.  So a text that is read changes the price
  per kilogram and nothing else on the row.
- A seed purchase has its unit in `Acquisition_unit` on the purchase row and again in `Unit_purchased` on the
  planted-seed row: read the text in both or in neither.
- Some texts correct the quantity: "THE UNIT IS 0.5KG NOT 5KG BUT BECAUSE THERE IS NO DECIMAL POINT".
- Four lines have a text beside the code for a kilogram; there the code wins.
- The scale check above compares prices within one unit, so it saw these lines as one mixed group.

**Not served: the dry season.**  Modules L (inputs) and N (seed) record 7,781 and 6,202 payments in the five waves (82.1
and 32.0 million kwacha), by the rules used for F and H.  This branch and its first descriptions did not say so.
`CONTENTS.org` has the counts by wave.  Serving them is a change of its own: the amounts used (Modules K and M) are
not in the library either, and the table has no season.

Not checked: the World Bank panel and EPAR for the same payments; whether the purchases matching the
20 seed coupon lines are the same purchases. They occupy 21 non-coupon slots, since one line matches twice.

### First census of the released files, before anything was built (corrected above)

Module F (commercial) and E (coupon): lines with a payment, a quantity, a unit, all three, and a recorded
payment of 0.  Households that the panel file repeats from the cross-section are counted once.

| Wave | Input | Source | Lines | Payment | Quantity | Unit | All three | Zero |
|---|---|---|---|---|---|---|---|---|
| 2010-11 | fertilizer | commercial | 6,491 | 6,477 | 6,491 | 6,486 | 6,473 | 0 |
| 2010-11 | fertilizer | coupon | 8,721 | 8,718 | 8,719 | 8,720 | 8,715 | 26 |
| 2010-11 | chemicals | commercial | 234 | 234 | 234 | 234 | 234 | 0 |
| 2010-11 | chemicals | coupon | 223 | 223 | 223 | 222 | 222 | 157 |
| 2010-11 | manure, compost | commercial | 124 | 122 | 124 | 124 | 122 | 0 |
| 2013-14 | fertilizer | commercial | 2,347 | 2,344 | 2,344 | 2,343 | 2,340 | 27 |
| 2013-14 | fertilizer | coupon | 2,048 | 2,048 | 2,048 | 2,048 | 2,048 | 113 |
| 2013-14 | chemicals | commercial | 71 | 70 | 71 | 71 | 70 | 3 |
| 2013-14 | chemicals | coupon | 16 | 16 | 16 | 16 | 16 | 6 |
| 2013-14 | manure, compost | commercial | 69 | 67 | 69 | 67 | 67 | 3 |
| 2016-17 | fertilizer | commercial | 8,001 | 7,996 | 8,001 | 7,935 | 7,930 | 87 |
| 2016-17 | fertilizer | coupon | 4,280 | 4,278 | 4,280 | 4,280 | 4,278 | 513 |
| 2016-17 | chemicals | commercial | 403 | 403 | 403 | 396 | 396 | 7 |
| 2016-17 | manure, compost | commercial | 372 | 371 | 372 | 369 | 368 | 9 |
| 2019-20 | fertilizer | commercial | 9,513 | 9,511 | 9,513 | 9,425 | 9,423 | 106 |
| 2019-20 | fertilizer | coupon | 2,075 | 2,075 | 2,075 | 2,075 | 2,075 | 385 |
| 2019-20 | chemicals | commercial | 706 | 706 | 705 | 697 | 697 | 11 |
| 2019-20 | manure, compost | commercial | 373 | 373 | 373 | 371 | 371 | 2 |
| 2024-25 | fertilizer | commercial | 8,407 | 8,405 | 8,405 | 8,299 | 8,297 | 66 |
| 2024-25 | fertilizer | coupon | 3,074 | 3,074 | 3,074 | 3,074 | 3,074 | 251 |
| 2024-25 | chemicals | commercial | 976 | 976 | 976 | 959 | 959 | 7 |
| 2024-25 | manure, compost | commercial | 678 | 678 | 678 | 671 | 671 | 5 |

How many plots the household used that input on (household-inputs, both sources):

| Wave | Input | No plot row | One plot | Two or more |
|---|---|---|---|---|
| 2010-11 | fertilizer | 1,862 | 8,526 | 3,008 |
| 2013-14 | fertilizer | 588 | 2,309 | 977 |
| 2016-17 | fertilizer | 1,554 | 7,456 | 2,453 |
| 2019-20 | fertilizer | 1,640 | 6,684 | 2,852 |
| 2024-25 | fertilizer | 1,248 | 6,875 | 2,765 |
| all five | chemicals | 48 | 1,867 | 477 |
| all five | manure, compost | 7 | 1,211 | 392 |

3,661 household-inputs were bought both with and without a coupon.

Seed (module H), lines with a payment / quantity / unit / all three, of the lines bought: 2010-11
6,598 / 6,597 / 6,596 / 6,583 of 6,611; 2013-14 2,214 / 2,234 / 2,234 / 2,211 of 2,237; 2016-17 8,752 /
8,752 / 8,691 / 8,690 of 8,753; 2019-20 10,544 / 10,541 / 10,481 / 10,481 of 10,544; 2024-25 13,793 /
13,795 / 13,674 / 13,672 of 13,795 (with refresh households counted in both files).

Doubtful values, none decided: no payment is 9999.  Against the usual price of the wave, input and unit,
227 commercial payments are 10 times or more and 399 a tenth or less; for coupons 69 and 351.  140
bag purchases have 20 bags or more.

## Draft PR body

> Addresses #2395 (step 1, Malawi).
>
> Malawi's `plot_inputs` now has `Value_purchased`: what the household says it paid, in kwacha, for the
> fertilizer, manure, chemicals and seed it bought for the rainy season, in the five waves from 2010-11.
> Nothing is imputed: a blank is missing and a recorded zero is zero.
>
> Two corrections, both ruled on 2026-12-24 and marked in `Derivation`:
>
> - **55 payments were entered in thousands of kwacha and are served times 1,000** (45 fertilizer, 10 seed).  They are
>   named one by one in `CONTENTS.org`, with the usual price.  Eight more that look alike stay as recorded, also named.
>   For seed the same payment stands in `Acquisition_value`, which was served before; its ten cells change too.  The
>   answer as recorded stays in `ag_h10` or `ag_h19`.
> - **20 fertilizer purchases are told twice, with and without a coupon.  They count once:** the coupon row keeps the
>   purchase, the other loses payment, quantity and unit (88,400 kwacha).
>
> What is served:
>
> - Fertilizer, manure and chemicals without a coupon: 39,291 new rows, one per purchase, with quantity, unit and payment.
>   The survey asks these purchases of the household and not of the plot, so the rows have
>   `plot_id='Farm-level'` and no amount used.
> - **Purchases with a coupon: 26,913 new rows** (fertilizer 20,195, seed 6,710, chemicals 8), 26,901 with a
>   payment and 3,267 of those 0.  The payment is a subsidised price, 4 to 31 percent of the price without
>   a coupon.  These rows have `Carrier_role == 'reported_E_coupon_purchase'`.  Leave them out before using
>   `Value_purchased` as a price.
> - Seed without a coupon: the payment was already in `Acquisition_value`.  It is now in `Value_purchased`
>   too, on the same 40,670 rows.  It is the same money: never add the two columns.
> - **500 seed purchases that had no row now have one:** 441 with a payment of 0, 39 with a quantity and no
>   payment, 20 with a payment and no quantity.
> - 2016-17: 1,558 purchases follow a "No" to the purchase question, and 73 coupon purchases a "No" to
>   redeeming the coupon.  They are served with `Purchased` False and marked in `Binding_status`.
> - Other doubtful payments are served as recorded.
> - 222 fertilizer lines (42 of them with a coupon) cost 30 times the usual price per kg or more.  In 221 the quantity
>   is the likely error ("grams" that are kg, "kg" that count 50 kg bags), not the payment.  So no payment is divided
>   by 100 here, unlike in Ethiopia.
> - 157 seed lines cost 30 times the usual price or more; 137 of them are in grams, with the quantity the
>   likely error.  Five single payments of 2010-11 and 2019-20 (334,500 kwacha) would be usual if they were 100
>   times too large.  They are served as recorded and named in `CONTENTS.org`.
> - Twenty seed coupon lines match 21 purchases without a coupon on household, crop, kilograms and payment.
>   One coupon matches two sources on the same seed record. All remain as recorded.
> - Not served: 102 lines that do not say what was bought (registered as a deletion), and 2004-05.
> - **Not served: the dry season.**  Its own modules record 7,781 payments for inputs and 6,202 for seed (114 million
>   kwacha in five waves).  Nothing of the dry season's inputs is in the library yet.
>
> Every existing row is kept, and but for those ten cells every other column and every other table is unchanged.  `nitrogen_kg`,
> `seed_kg` and `fertilizer_rate` give the same numbers.  The counts in their notes rise, because they count
> the purchase rows too: fertilizer lines whose name is matched go from 70,243 to 125,637, and plots with no amount
> from 6,190 to 35,076 (nitrogen) and from 2,082 to 7,255 (seed).
>
> The check on very large quantities now names some of the new purchases.  With `LSMS_QUANTITY_STRICT=1`,
> 2013-14 therefore stops for the first time (2 rows); the other waves already did.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

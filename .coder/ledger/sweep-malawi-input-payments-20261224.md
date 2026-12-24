# Prior-Art Ledger — sweep/malawi-input-payments-20261224 (issue 2395, step 1, Malawi)

Branch from GitHub development `726350aa9`.  Second of three (Ethiopia first, Tanzania after).
**Census only: nothing is built.  §6 needs answers first.**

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

Nothing.

## §6 Open questions for the human

1. **Seed.**  The payment is served already, in `Acquisition_value` on the `Farm-level` row of the
   purchase (all six cells of the waves from 2010-11).  Leave it (recommended), or also give it as
   `Value_purchased`, so that one column holds payments in every country?  If both, on the same row, and
   the totals of the two columns must never be added.
2. **Fertilizer, manure, chemicals** (none served; 38,765 commercial lines).  (A) leave out; (B) one
   `Farm-level` row per household and input with the purchase once, as ruled for Ethiopia seed
   (recommended); (C) split over the plots that used it, which would be a construction.
3. **Coupon purchases** (20,437 lines): the payment is the subsidised price, a tenth to a third of the
   commercial one.  Leave out, or serve on rows of their own, marked as coupon?
4. **2016-17**: 1,515 payments of module F follow a "No" to the purchase question (panel 1,253 of 1,705,
   cross-section 262 of 6,962).  `Malawi/_/CONTENTS.org` ("2016-17 Module F", #2006) already has a rule
   for a reader of this module: keep the answer and the amount as recorded and flag the contradiction.
   The recorded No in `Purchased` beside the payment would do that.  Follow it?
5. **Recorded payments of 0**: 451 seed purchases record 0 and `Acquisition_value` leaves them missing.
   A zero should stay a zero under this task's rule; that changes a served column.
6. **2004-05** is not in `plot_inputs`.  `CONTENTS.org` says the wave has no plot-input roster; its
   `sec_o.dta` is one: 20,856 plots, fertilizer on 8,526 with amount, unit and one payment per plot, and
   purchased seed on 6,543 with a payment and no quantity.  A new wave, or later?

## §7 Measurements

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

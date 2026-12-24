# Prior-Art Ledger — sweep/ethiopia-input-payments-20261224 (issue 2395, step 1, Ethiopia)

Branch from GitHub development `d302d4a1f`.  First of three (Malawi and Tanzania follow, one PR each).

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve what the household paid for each bought input in Ethiopia `plot_inputs` as the existing column
`Value_purchased`, as recorded, in every wave whose survey asked.  Impute nothing; keep a missing
payment apart from a zero; count a household payment once; keep the purchase's quantity and unit
beside it; move no other column, row or wave.  Doubtful values are served and listed, not decided.

The maintainer answered the five questions of the first version on 2026-12-24, and the two the review of
`1dcde3b46` raised, the same day (§6); this is the third.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `plot_inputs_for_wave` | `Ethiopia/_/ethiopia.py` | builds all five waves from a colmap | extend: `*_purch_value` colmap keys |
| wave drivers | `Ethiopia/<wave>/_/plot_inputs.py` | colmaps | extend: name the payment columns |
| one-plot rule for section 5 | same helper, "SALES GRAIN CAVEAT" | attaches a (holder, crop) purchase only where it has one plot | reuse unchanged |
| `sum(min_count=1)` | same helper, GH #1184 | all-missing sum stays missing | reuse |
| `Value_purchased` in Niger, Burkina Faso, Mali, Uganda | #2260, #2371, #2123 | the contract and the oracle tests | the model |
| Mali `Farm-level` rows (P8, GH #2214) | `Mali` `plot_inputs` | a household purchase with no plot, served once on its own row | followed for seed from 2013-14 |
| `birr-plus-decimal`, Tanzania `r1-short-sale-kg-hundredfold` | `ethiopia.py`, `tanzania.py` | a registered correction with a stated band and a pinned count | the model for `payment-hundredfold` |
| `Other Inorganic Fertilizer` | Nigeria `plot_inputs` | label of a chemical fertilizer that is not named | reuse for the ESS blends |
| `Other Fertilizer` | Tanzania, Malawi | the same, with a nitrogen share of 0 in `_NITROGEN_CONTENT` | not used: a blend's content is not known |

## §3 Definitions in force

- `Value_purchased`: `lsms_library/data_info.yml`, `plot_inputs` (optional float, additive).  Not edited.
- Monetary: `currency._DEFAULT_MONETARY['plot_inputs']` already names it.
- Section 5 grain, flag and sum rulings: `Ethiopia/_/CONTENTS.org`, "plot_inputs (GAP 2)", GH #1183, #1184.

## §4 The country idiosyncrasies that bear on this

- Section 5 (seed) is per (holder, crop) from 2013-14, with no field.  In 2011-12 the form says to list
  each seed once, but the file has one line per field, with different payments.
- 2021-22 asks the value of fertilizer *used*, estimated if none was bought (form and manual pp. 74-75);
  the file has it only for purchases.
- `s3q21d` (Urea, 2018-19) is a text column.
- 2013-14 asks no quantity of other inorganic fertilizer, and its six payments copy the DAP payment.
- `pp_s3q20c` is the payment for other fertilizer in both 2013-14 and 2015-16, not a quantity.

CONTENTS.org said fertilizer rows carry `j = 'Whole Plot'`; the served label has been
`(not crop-specific)` since #1119.  Corrected.

## §5 What changed

- `Value_purchased` in every wave: seed `pp_s5q08`, `s5q07`; Urea, DAP, NPS and other inorganic from section 3.
- `_farm_level_seed`: one `Farm-level` row per household and crop for the section 5 lines that are on no
  plot row, with `Purchased`, `Quantity_purchased` and `Value_purchased`, and no `Quantity`.
- `derive_payment_hundredfold`, `inputs_payment_hundredfold`, key `Ethiopia::plot_inputs::payment-hundredfold`,
  counts in `PAYMENT_HUNDREDFOLD` (`PaymentScaleError` if a file gives others).  Since the review the rule runs
  on every fertilizer payment of every wave; lines read and left are counted in `PAYMENT_HUNDREDFOLD_LEFT`.
  It stops the build and does not warn: a warning is given once, at the build, and not on later reads.
- `derive_seed_payment_hundredfold`, `inputs_seed_payment_hundredfold`, key
  `Ethiopia::plot_inputs::seed-payment-hundredfold`: the same rule by crop, 21 lines of 2015-16.
- `Quantity_purchased` beside a seed "did not buy" is the recorded amount where there is one (2013-14).
- A fertilizer line with only a payment above 0 is a row (one: 22 Birr of Urea, 2013-14).
- `OTHER_FERTILIZER`, code 9 of `harmonize_input`; `other_*` colmap keys.
- `Derivation` is written by the builder.  It is canonical in `data_info.yml` (not edited), and a test
  forbids naming it in `data_scheme.yml`.
- Existing rows: outside `Value_purchased`, only `Quantity_purchased` changes, on 41 plot rows of 2013-14.
- Three existing tests pinned "two plots: the purchase is nowhere"; they now also check the Farm-level row.

## §6 Questions

Answered (2026-12-24, relayed by the coordinator): seed for several plots or none, one `Farm-level` row;
payments 100 times too large in 2015-16, and later the same day in 2013-14 and 2018-19 too, divide,
marked; other chemical fertilizer, its own input;
2021-22 fertilizer value, accepted as the payment; 2011-12 seed grams, an issue of its own (#2432).  After
the review: 21 seed payments of 2015-16, divide, marked, with one onion line left as recorded; kilograms beside
a "did not buy" in 2013-14, serve as recorded with `Purchased` False.

Nothing is open.  Five fertilizer payments above 30 times the usual price stay as recorded (list in the PR body).

Choices made here, for review: a plain "did not buy" makes no `Farm-level` row; the row's `u` is `Kg`,
since this table has no `Unit_purchased`; the three Urea lines of one holder are in by the price other holders
of the EA paid (coordinator, 2026-12-24).

## §7 Measurements

Counts per wave and input, and the doubtful values: `Ethiopia/_/CONTENTS.org`, "what households paid".
What the rule finds in seed payments, wave by wave, is there too; the lines are the test's `SEED_HUNDREDFOLD`.

Checks, at `34c863070`, the merge of development `555f16471`.  Development `dc34b5ec0` was merged after them: it
moves no Ethiopia table's hash (0 of 29), and the changed tests and `test_derivations.py` pass again with data
(214 passed).

- **Cold builds** in private roots, base `555f16471` against `34c863070` (later commits edit text
  only).  All 30 tables built and 29 are equal.  `plot_inputs` goes from 180,526 to 185,747 rows: none
  lost, 5,221 added (1,386 other fertilizer, 3,834 `Farm-level` seed, 1 Urea; 1,222 / 1,002 / 1,168 / 1,829 from
  2013-14 on, none in 2011-12).  On the shared rows one earlier column differs, `Quantity_purchased`, on 41
  rows of 2013-14: from 0 to the recorded kg.  The order is the same.  `Feature('plot_inputs')(['Ethiopia'])`
  changes the same way.
- **Against the reviewed head** (build of `ce6cc21e8`): 10 rows added in 2013-14 (9 `Farm-level`, 1 Urea);
  `Quantity_purchased` on 52 rows of 2013-14; `Value_purchased` and `Derivation` on 21 rows of 2015-16.
  Nothing else in any table.
- **Transforms**: `nitrogen_kg`, `seed_kg` and `fertilizer_rate` give equal frames.  Only their notes move:
  nitrogen lines 69,024 to 70,411, plots with some 5,142 to 6,060, plots with none 24,249 to 24,427; seed plots
  with none 24,997 to 27,794.
- **Reports**: grain, null and missing-code reports are the same; the quantity screen names the same rows.
- **Hashes**, base against head: 30 of 588 tables and 150 of 2,495 waves move, all Ethiopia; 0 of 54 build
  fingerprints and 0 of 38 framework ones.  Positive control, a no-op in `ethiopia.py`: the same 30 and 150.
- **Tests that changed, with data**, through the CI wrapper: 5 files, 167 passed, 0 skipped.
- **15 other files that read this table**, with data: 521 passed, 11 skipped (other countries' caches), none failed.
- **Mutants**: 42 of 42 killed, 17 of them for the parts added since the review.
- **Unit tier**, whole suite with no credentials: 23,720 passed, 7,597 skipped, 4 xfailed, 8 failed.  The
  node was overloaded.  Seven are time limits of 45 to 75 seconds.  The eighth is a child process that stopped
  (`test_gh1831_tanzania_crop_publication.py`); it also waits 45 seconds at most, but its message was not kept.
  The eight files pass when run alone (26 passed).
- **`git merge-tree`** is clean against #2408, #2416, #2419, #2428, #2441 and #2450.  #2447 meets it in
  `.github/pr_data_shards.json`: keep both sides.  The other conflicts of #2447 and #2418 are with development.

Not checked: the World Bank panel and EPAR for the same payments, and whether the rest of the 2021-22
fertilizer payments are on the scale of the other waves (the maintainer accepted them).

## Draft PR body

> Addresses #2395 (step 1, Ethiopia).
>
> Ethiopia's `plot_inputs` now has `Value_purchased`: what the household says it paid, in Birr, for seed
> (all five waves), for Urea and DAP (from 2013-14), and for NPS and other inorganic fertilizer (from 2015-16).
> Nothing is imputed: a blank is missing and a recorded zero is zero.
>
> - **Seed.**  From 2013-14 the purchase is recorded per holder and crop, not per plot.  Where the crop is on
>   one plot, that row has it.  Otherwise it is on one new row per household and crop, with
>   `plot_id = 'Farm-level'`, the quantity bought and the payment (3,834 rows, 1,321,191 Birr).  A household's
>   seed total is the sum of its rows, and equals the released one but for the division below.
> - **Other inorganic fertilizer** (blends) is a new input, `Other Inorganic Fertilizer`: 1,386 rows, 1,055 of
>   them in 2021-22.  Its nitrogen content is not known, so `nitrogen_kg` leaves it out and names the plots,
>   and `fertilizer_rate` leaves it out of both rates.
> - **109 payments were 100 times too large and are divided by 100: 88 for fertilizer and 21 for seed.**  Each is
>   marked in `Derivation`, and `derivation_inputs` gives the recorded amount.  Fertilizer, 2015-16: NPS 56, Urea
>   19, DAP 1; 2013-14: Urea 7, DAP 1; 2018-19: DAP 4.  Seed, 2015-16: 21 lines, 310,242 of the wave's 928,556
>   Birr.  A payment is divided only if its price per kg is 30 times the usual one or more, and is
>   normal after dividing: half to twice the usual price, or what another holder of the village paid.  It is not
>   divided if the recorded price is what the village paid: that leaves one onion line (1,700 Birr per kg, where
>   the others paid 1,500).  The build checks every fertilizer payment of every wave and stops on a line nobody
>   has read.
> - Three of the 21 seed payments pass narrowly and are divided too: wheat, 18.91 kg for 10,800 Birr (holder
>   `0103010020403201`); godere, 8.5 kg for 1,200 (`0404100070114901`); berbere, 40 g for 350 (`0401160010303001`).
> - The same rule finds seed payments in the other waves.  They are listed in `CONTENTS.org` and not changed:
>   69 lines in 2011-12 (148,365 Birr, mixed up with #2432), 10 in 2013-14 (3,589), 8 in 2018-19 (400) and 7 in
>   2021-22 (100).  Two payments of 2015-16 for 0 kg of seed (50,000 and 25,000 Birr) stay as recorded.
> - **Kilograms recorded beside "did not buy" are now served.**  63 seed lines of 2013-14 say so and record
>   2,367.5 kg.  `Quantity_purchased` was 0 there and is now the recorded amount, with `Purchased` False.
> - Five payments for Urea, DAP or NPS above 30 times the usual price stay as recorded.  Three do not fit the
>   rule.  The two of NPS do, and so does one payment for other fertilizer in 2015-16 (40 Birr for 0.5 kg);
>   they were read one by one, are doubtful, and nothing is divided for those inputs:
>
>   | Wave | Input | Kg used | Kg bought | Birr | Why |
>   |---|---|---|---|---|---|
>   | 2013-14 | DAP | 31 | 0.31 | 472 | the kg bought are wrong, not the payment |
>   | 2015-16 | DAP | 12 | 0.12 | 163 | the same |
>   | 2018-19 | NPS | 10 | 1 | 1,240 | this holder's Urea lines point to the kg |
>   | 2021-22 | Urea | 2 | 2 | 1,300 | a third of the usual price after dividing |
>   | 2021-22 | NPS | 8 | 8 | 9,000 | this holder pays about twice the divided price |
>
> - Four seed payments of 2011-12 are not served (45 Birr): three for a crop with no label, and one on a
>   second crop code that shares its label and field with the row that is kept.  One Urea row of 2013-14 has
>   only a payment (22 Birr), with no use answer and no quantity.
> - Section 4 also asks what was spent on seed, per crop and field.  It is not used: up to 2018-19 it is asked
>   only for improved seed, in 2021-22 it includes own seed at an estimated value, and adding it would count
>   section 5's money twice.
> - 2011-12 did not ask what was paid for fertilizer.  No wave asked for manure, compost or pesticide.
> - 2013-14's six payments for other fertilizer are copies of the DAP payment on the same fields and are not
>   served.
>
> `nitrogen_kg`, `seed_kg` and `fertilizer_rate` give the same tables as before.  Their notes on plots without an
> amount count more: each of the 2,797 households with a `Farm-level` seed row counts as one more plot whose
> seed amount is missing.
>
> No row that was there before is lost, and every other table is unchanged.  One earlier value changes:
> `Quantity_purchased` on the 41 plot rows of 2013-14 that say "did not buy" and record kilograms, from 0 to the
> recorded amount.  The tests compare every payment, and every household's seed total in Birr and in kg, with the
> released files, wave by wave.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

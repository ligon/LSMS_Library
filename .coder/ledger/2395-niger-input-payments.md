# Prior-Art Ledger — issue 2395, step 1, Niger 2011-12 and 2014-15

Branch `sweep/niger-input-payments-20261224`, from GitHub development `98642e781`; `555f16471`,
`dc34b5ec0` and `76ab97eab` merged in.

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve what households paid for agricultural inputs in the two ECVMA rounds as the existing column
`plot_inputs.Value_purchased`, as recorded, on the row of the line it was recorded on.  Impute
nothing, add no row and no other column, move no other table, wave or country.  The maintainer
approved it on 2026-12-24 as a separate change.  Doubts are counted and listed, not decided.
Added the same day: the unit of the purchase in 2014-15, in the existing `Unit_purchased`.

Ruled the same day, after the counts were reported, for 2011-12:

1. A purchase filed with the same numbers in both seasons: "keep for the earlier season, and don't
   duplicate in later."
2. The same for the use, where it was copied too.
3. A quantity bought that is the code of the unit is missing (#2475, option 2).

These three are the only answers not served as recorded.  Each has a derivation key.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| ECVMA leaves | `Niger/{2011-12,2014-15}/_/plot_inputs.py` | one row per used line | extend: one column each |
| `_finish_plot_inputs` | `Niger/_/niger.py` | types, sentinels, column list | extend: keeps the payment where the caller has one |
| `_ecvma_input_observations` | `Niger/_/niger.py` (GH #1123) | the slot in `input_obs` | reuse: ties each payment to its line |
| `Value_purchased` of the EHCVM rounds | GH #2214 | the column and its contract | the model |
| `missing_codes.yml`, tier B | GH #1983, #2161 | codes decoded at the read | extend: two entries |
| `Independent Wave Leaves` | `Niger/_/data_scheme.yml` (GH #1742) | build keys, sha256 of each script | made anew for the two scripts |
| `derivations.yml`, `Derivation` | `lsms_library/derivations.py`; GH #2343 in this table | a key on each row whose recorded answer is not served, and the recorded numbers back | extend: three entries |
| `purchase-above-use` | `lsms_library/comparable_sets.py` | report-only screen, by declaration | not declared for Niger (§6) |

## §3 Definitions in force

- `Value_purchased`: `lsms_library/data_info.yml`, `plot_inputs` (optional float, additive).  Not edited.
- Monetary: `currency._DEFAULT_MONETARY['plot_inputs']` already names it.
- "A code is decoded only with evidence of its own in that round": the two code entries.

## §4 The idiosyncrasy

Question 8 changes its letters between the rounds.  In 2011-12, `08b` is the FCFA paid
(`as02cq08b`, `as03cq08b`).  In 2014-15, `AS02CQ08B` is the unit of the purchase and `AS02CQ08C`
the FCFA.  2011-12 is also two rosters, rainy (2C) and dry (3C) season, told apart only by
`input_obs`.  Written up in `Niger/_/CONTENTS.org`, 2026-12-24.

The brief supposed that `farm_cost_operands.py` (2011-12) reads the same section.  It does not: it
reads 3D (packaging, fuel, water, electricity, insurance, interest, taxes, royalties, transport).
No payment is carried twice.

## §5 What changed

- `Value_purchased` in both leaves, between `Quantity_purchased` and `Applied`, `Float64`.
- `Unit_purchased` in the 2014-15 leaf, from `AS02CQ08B`, in the words of `u`
  (`ehcvm.served_unit_labels`, as the EHCVM leaves do), on purchases only.  On 270-8-0 slot 12 every
  purchase answer is the missing code, and its unit code 9 would read as `Sac`.
- `_finish_plot_inputs` keeps the two where the caller supplies them.  The EHCVM leaves attach theirs
  after this function, and parcels have none, so their frames do not change.
- Three rules on 2011-12, `niger.ecvma_2011_input_rulings`, each a commit of its own:
  - `purchase-in-both-seasons`: 84 rows of 2C lose `Value_purchased` and `Quantity_purchased`;
  - `use-in-both-seasons`: 80 of these lose `Quantity` too;
  - `unit-code-as-quantity-bought`: 350 rows of 2C and 215 of 3C lose `Quantity_purchased`.
  - The seasons come first: a 2C row whose purchase is on its 3C row carries no unit-code key.
  - `check_ecvma_2011_input_rulings` stops the build if the released files give other numbers of rows.
- `missing_codes.yml`: 999,999 in `as02cq08b` (15 lines), 99,999,999 in `AS02CQ08C` (3 lines).
- `data_scheme.yml`: the two build keys and the comment.  `CONTENTS.org`: a section and two
  corrected sentences.  Comments in `niger.py` that called `as02cq03` "purchased" and the 2014-15
  layout "the same" are corrected.
- Tests: `tests/test_gh2395_niger_input_payments.py`; four files that pin the ECVMA columns or the
  2014-15 script follow the new columns.  Two of them build 2011-12 from invented lines, so they leave
  out the check of the released numbers.

## §6 Reported, not decided

FCFA recorded, lines and zeros per input.  The rainy season also has the 84 lines that are served in the dry
season only; §7 has what is served.

Each cell: lines / FCFA / of them zero.  In brackets, lines not counted because the amount is a code.

| input | 2011-12 rainy (2C) | 2011-12 dry (3C) | 2014-15 |
|---|---|---|---|
| Seed | 2,057 / 9,330,955 / 2 (6) | 283 / 3,926,325 / 3 | 1,993 / 12,829,570 / 4 (3) |
| Urea | 142 / 4,705,550 / 1 (1) | 136 / 5,628,000 / 1 | 282 / 6,773,715 / 2 |
| DAP | 25 / 294,600 / 0 | 17 / 445,500 / 1 | 52 / 554,450 / 1 |
| NPK 15-15-15 | 221 / 6,972,150 / 1 (1) | 111 / 5,594,550 / 1 | 220 / 3,549,855 / 2 |
| Mixed fertilizer | 7 / 30,150 / 1 | 7 / 119,450 / 0 | 18 / 90,310 / 0 |
| Manure | 63 / 862,300 / 0 (4) | 14 / 164,500 / 0 | 56 / 1,123,775 / 3 |
| Compost | 3 / 18,000 / 0 (2) | 1 / 8,000 / 0 | 6 / 280,500 / 0 |
| Pesticides | 42 / 211,675 / 0 | 41 / 428,900 / 0 | 148 / 2,639,050 / 1 |
| Herbicides | 19 / 381,700 / 0 | 25 / 552,400 / 0 | 40 / 401,175 / 0 |
| Fungicides | 95 / 220,825 / 0 (1) | 19 / 229,575 / 1 | 31 / 239,750 / 1 |
| Other phytosanitary | 19 / 352,200 / 0 | 19 / 281,950 / 0 | 24 / 223,850 / 0 |
| All | 2,693 / 23,380,105 / 5 (15) | 673 / 17,379,150 / 7 | 2,870 / 28,706,000 / 14 (3) |

- **Not served:** the 18 code lines.  12 are "Manquant" throughout; 8 of those (2011-12) have no other
  answer either and, as before, no row in the country table.  6 say the input was bought, with a
  quantity: 2011-12 hid 11410 (slots 5, 8, 13, 14) and 2014-15 152-18-0 (slots 13, 14).  For these 6
  the maintainer confirmed on 2026-12-24 that the amount is missing and the quantity stays.
- **Rows:** every payment is on a used line, so none lacks a row and none was added.
- **2011-12 quantity bought (#2475), decided:** where it differs from the quantity used, it is the line's
  unit code on 590 of 881 lines (388 of 641 in 2C, 202 of 240 in 3C), where about 69 would be expected.
  It holds for all eleven codes.  13 lines of 3C say 99, the unit list's "manquant".  Served as missing.
  - Before the overlap: 388 and 202 lines with the unit's code, 13 with 99, together 603.  38 of the 388 are
    among the 84 purchases filed in both seasons (below).  After it: 350 + 202 + 13 = 565 rows carry the
    unit-code key, and the other 38 the season keys only (36 of them both, 2 the purchase key).
  - Lost: at most about 69 true quantities.  Asking the statistics office (option 4) stays open in #2475.
  - 802 lines have the code of their unit as the quantity bought.  On 590 it differs from the quantity used,
    and the rule makes it missing.  On 212 it is also the quantity used, so it may well be true, and the rule
    leaves it.
  - Not touched either: hid 3716 slot 5 of 2C, bought 5 in 50 kg sacks (code 5), used 10, paid 0.  The count is
    of lines with a payment above zero.
  - *Open, small:* the quantity USED is 99 on 13 lines of 3C and 1 of 2C, 3 of them with the unit "manquant".
    Served as recorded, as before.
- **Unit of the purchase, 2014-15:** on 143 of 2,872 purchases it is not the unit of use (84 seed, 15
  urea, 11 pesticides, 9 NPK, 6 manure, 5 DAP, 4 herbicides, 3 other phytosanitary, 2 each
  fungicides, mixed fertilizer and compost).  On 84 the two quantities are the same number.
- **Quantity bought of 0 with a payment:** 19 lines of 2011-12, 378,700 FCFA, and 1 of 2014-15, 5,000.  Served as
  recorded.
- **Same purchase in both seasons, 2011-12, decided:** 84 lines of 48 households, 4,687,400 FCFA; 49 are in
  grappes 31, 37 and 38.  On 80 the quantity used and unit are the same too.  Seed is matched on the crop, the
  other inputs on their line (§8).  The purchase, and the use on the 80, stay in the earlier season.  The question put to the maintainer took the rainy season for the
  earlier one; the survey's documents, and the harvests, say it is the dry one (3C, December 2010 to May
  2011; evidence for and against in `CONTENTS.org`).  So the 2C rows lose them.  The seasons were checked
  again by the coordinator from the data files.
  - The other 4 keep their use in 2C: 1201 slot 14, 2903 slot 8 and 3805 slot 14 have another quantity used,
    5607 slot 3 another unit.
  - Lost: perhaps some true uses.  27 of the 112 pairs whose purchases differ have the same use and unit.
  - *Open, small:* 11 of these 27 have the same payment too and differ only in the quantity bought (339,450 FCFA;
    0 in one season on 2, the unit's code in one season on 6).  The ruling is about the same numbers, so they are
    served in both seasons.
  - Not in question: within 2C, households 5105, 5606 and 15014 have the same seed, quantity and payment on two or
    four lines (14 lines).  Served as recorded.
- **Far-off amounts:** 191 of 5,765 purchases are 10 or more times off the median price per unit,
  16 of them 100 times below and none 100 times above.  `2395-niger-input-payments/far-off-prices.tsv`.  Counted on
  the recorded numbers, before the three rules; 34 of the 103 lines of 2011-12 have since lost the quantity bought
  (32 to the unit-code rule, 2 to the season rule).  No round has a common factor.  The maintainer (2026-12-24): leave them as recorded; the list stays with the change.
- **Payments in kind:** the variable labels count them in; the manual speaks of cash.
- **Purchase above use:** Niger has no `comparable_sets.yml`.  Not declared here.
- **Gifts, 2014-15:** `AS02CQ10A` to `AS02CQ10C` are not served.

## §7 Measurements

Last build: the code of the commit "seed is matched on the crop" (§8) against development `76ab97eab`, which is
merged in.  Lines marked (b) were measured at `0fb117aa3`, before that commit.  Lines marked (a) were measured at `caa8119a1` against `98642e781`, before the purchase unit and the three
rules were added; nothing outside Niger's `plot_inputs` was changed after it.  The three rules were built and
tested together; the commits of the first two were not tested on their own.

- **Payments served**, summed from the served table: 2011-12 3,282 lines, 36,071,855 FCFA (2C 2,609 lines,
  18,692,705, 5 zeros; 3C 673 lines, 17,379,150, 7 zeros); 2014-15 2,870 lines, 28,706,000 FCFA.  Before the three
  rules they equalled the raw files line by line, input by input (table in §6); the difference is the 84 lines
  and their 4,687,400 FCFA.
- **`plot_inputs`, cold**: the same 97,345 rows and index.  Against development:

  | column | round | values that change | |
  |---|---|---|---|
  | `Value_purchased` | 2011-12, 2014-15 | 3,282 and 2,870 | missing before, served now |
  | `Unit_purchased` | 2014-15 | 2,872 | missing before, served now |
  | `Quantity_purchased` | 2011-12 | 649 (84 + 565) | served before, missing now |
  | `Quantity` | 2011-12 | 80 | served before, missing now |
  | `Derivation` | 2011-12 | 649 | a key where there was none |

- **The keys**, counted in the served table: 350 rows of 2C and 215 of 3C with the unit-code key, 80 of 2C with
  the two season keys, 4 of 2C with the purchase key.  `attrs['derivations']` says 565, 84 and 80.
- **Quantities bought served in 2011-12**: 2C 2,689 before, 2,255 now; 3C 673 before, 458 now.
- **No price without a quantity bought**: of 3,270 payments above zero, 573 have no quantity bought, the 565 and 8
  lines of 2C that had none before (households 6308, 6318, 13911, 14602, 16112 on three lines, and 21711).  Payment over quantity bought gives a number on none of the 573, and
  `transformations.median_price_valuation` takes no price from the 565.  No function of the library computes an
  input price from this table: `Value_purchased` is read by `currency`, `Quantity_purchased` by `quantity_audit`,
  both by `comparable_sets`, which Niger does not declare.  `crop_valuation` does not read `plot_inputs`.
- **Transforms, 2011-12**, before and after this change:

  | | rows | total before | total after | rows that change |
  |---|---|---|---|---|
  | `nitrogen_kg` | 379, 379 | 25,476.0 | 21,835.8 | 20, all lower (-14.3%) |
  | `seed_kg` | 765, 765 | 82,871.0 | 82,871.0 | 0 |
  | `fertilizer_rate` | 0, 0 | | | |

  The copied use is 33 fertilizer lines (17 urea, 15 NPK, 1 DAP), 30 of them in units with a weight; 22 seed lines,
  none with a weight; 23 pesticide and similar lines; 2 manure lines.  `nitrogen_partial_plots` counts 263
  households in 2011-12, 251 before.  The other rounds are equal; so are the tables `crop_production` and `plot_features`.
- **Units served**, 2014-15: 2,872, one on every purchase and on no other line, equal to the raw file line by
  line.  The nine labels are the nine of `u`; no new spelling.
- **One round alone**, cold, warm, and after an all-rounds request: 2011-12 gains `Value_purchased` and
  `Derivation`; 2014-15 gains `Unit_purchased` and `Value_purchased`.  2018-19 and 2021-22 are equal.
- **`Feature('plot_inputs')`** for Niger and Burkina Faso: the same change and no other.
- **Column order**: with all rounds and in `Feature`, `Value_purchased` now comes before `Applied` instead of
  after `Unit_purchased`.
- **All 25 Niger tables, cold** (a): all equal but `plot_inputs`; `panel_ids` and `updated_ids` equal.  With the
  three rules only `plot_inputs`, `crop_production` and `plot_features` were built again; the rules are called by
  the 2011-12 script of `plot_inputs` alone.
- **`LSMS_BUILD_BACKEND=make` and `LSMS_NO_CACHE=1`** (b): `plot_inputs` equal to the ordinary build, cold.
- **The recorded numbers back**: `derivation_inputs` gives 84, 80 and 565 rows, each with the answers of both
  seasons under the names of the files.
- **Money** (a): `currency='column'` gives XOF; `numeraire='FX'` divides each payment by the round's rate (471.2
  and 493.8).
- **Reports**: one new Site Q report.  Site Q judges a purchased quantity only where the purchase has a unit, so
  2014-15 is now judged and 2011-12 is not.  It names one line, household 1609: 600 sachets of onion seed bought for
  1,500 FCFA, 102 times the 90th percentile.  Left as recorded.  Null, grain and index reports are the same.
  Missing codes: the two new decisions, 15 and 3 cells.
- **Hashes** against development: 27 of 591 tables and 108 of 2,506 waves move, all Niger; 0 of 54 build
  fingerprints, 0 of 38 framework ones.  Positive control, a no-op in `df_data_grabber`: 591 tables, 2,476 waves, 54
  fingerprints.
- **Tests that changed, with data** (b), through the CI shard plugin at `0fb117aa3`, with `test_derivations.py`: 7 files,
  171 passed, 0 skipped.
- **Older tests, with data** (b): the 67 files that read `plot_inputs`, `Value_purchased`,
  `Unit_purchased`, `Quantity_purchased` or Niger's derivations.  2,831 passed, 11 skipped, 1 failed:
  `test_gh1742_niger_plot_inputs_owner.py` lists the names each script may take from `niger.py`, and the 2011-12
  script takes three more for the rules.  The list has them since `b1ca1cb27`.  The skips: 5 of other countries'
  tables and 1 of Niger's `plot_features` that want a warm cache, 2 on the interview dates of Mali and Tanzania, 1 on
  GhanaLSS food, 2 that do not apply.
  - Left out for their length: `test_infant_ages.py`, `test_ehcvm_unit_weights.py`, `test_ehcvm_7day.py`.  They read
    ages, unit weights and food.
  - 69 more files that name Niger, with data (a), before the unit and the rules: 1,939 passed, 7 skipped, none failed.
- **Tests that need no data**, at `b1ca1cb27`: the 258 files that name Niger or go through all countries' scripts,
  derivations or missing codes.  8,175 passed, 82 skipped, 4 expected failures; 1 ran out of its own five seconds on the
  loaded node (`test_niger_make_integration.py`) and passed when run by itself.
- **Mutants**, one fault at a time in the scripts and `niger.py`.  The payment and the unit, before the rules: 23,
  22 killed; the survivor takes the column out of the currency module only, and `data_info.yml` still says it is
  money, so nothing changes.  The three rules (b): 20, 19 killed; the survivor leaves out the
  `fillna(-1)` that makes two unasked crops the same, and pandas compares them as the same anyway.
- **Unit tier** (a), whole suite with no credentials, at `12841fec3`: 23,659 passed, 7,579 skipped (they need
  data), 4 expected failures, none failed.  With the three rules only the files of the line above were run again; CI
  runs the rest.
- **Merging**: `git merge-tree` is clean against development `76ab97eab`.  Other branches:
  - `sweep/niger-panel-unlink-20261224`: the last section of `CONTENTS.org`; keep both.
  - `sweep/ethiopia-input-payments-20261224`: neighbouring lines in `.github/pr_data_shards.json`; keep both.
  - `sweep/ehcvm-payments-20261223` and `sweep/crop-expenditures-20261224`: the count of code decisions in
    `test_gh1983_review_fixes.py`, now `164 + 32 + 1 + 2`; add the counts, do not pick a side.
  - `sweep/crop-expenditures-20261224` (read at `97dc25dd8`): its
    `test_every_registered_correction_of_a_purchase_is_classed` wants each key of `plot_inputs` in
    `PAYMENT_CLASSES`, so whichever branch comes second must class the three new keys, or that test fails.  An
    unclassed key may not price others, which is the safe side.  In 2011-12 it will meet 84 purchases with neither
    payment nor quantity bought, 573 payments without a quantity bought, and no purchase unit on any row; its rules
    for Niger do not price a payment by the quantity used, and should not.  Not run together with this branch.

Not checked: the World Bank panel and EPAR for the same payments; the paper questionnaires of single
households, which are not released.

## §8 Review of the pull request, 2026-12-24

One blocking finding, confirmed by a recount.  For seed the first rule compared the input line and not the crop,
but slots 11 and up are open lines: which seed it is, question 4 says.  The coordinator decided that the maintainer's
ruling, a repeated purchase once and in the earlier season, means the same crop.  So the match is now the input
line for the fixed lines (1 to 10) and the crop for seed.  60 of the 84 are fixed lines, as before; 24 are seed.

No longer taken for a repeat, 4 lines, 5,250 FCFA.  Same slot, quantity and payment, another seed:

| household, slot | 2C | 3C | bought | FCFA |
|---|---|---|---|---|
| 4111, 11 | sorrel | lettuce | 2 sachets | 1,500 |
| 4111, 13 | okra | sweet pepper | 2 sachets | 1,500 |
| 4111, 14 | squash | onion | 2 sachets | 1,500 |
| 15804, 12 | cowpea | green bean | 3 kg | 750 |

New among the repeats, 10 lines, 159,650 FCFA.  Same seed, quantity and payment, another slot:

| household | seed | slot in 2C, 3C | use the same | FCFA |
|---|---|---|---|---|
| 1210 | onion | 12, 11 | yes | 20,000 |
| 2713 | onion | 11, 12 | yes | 60,000 |
| 3101 | sweet pepper | 12, 11 | yes | 20,000 |
| 3712 | sweet pepper | 15, 14 | yes | 12,500 |
| 3717 | sweet pepper | 13, 11 | yes | 17,500 |
| 3801 | sweet pepper | 14, 11 | yes | 3,850 |
| 3805 | sweet pepper | 14, 11 | no (6 and 4 tiya) | 4,800 |
| 6508 | cowpea | 14, 11 | yes | 10,000 |
| 6515 | sweet potato | 15, 12 | yes | 1,000 |
| 6515 | cowpea | 14, 11 | yes | 10,000 |

- 78 - 4 + 10 = 84 purchases; 71 + 9 = 80 uses; unit-code rows 573 - 8 = 565, because 8 of the 10 had the unit's code
  as the quantity bought and now carry the season keys.  Against `58a495e37`, cold: those 14 rows change and no other.
- Checked in the files: both sections have the same crop list; no bought seed line lacks a crop; no household has one
  seed on two bought lines of 3C; each of the 84 is one line of 2C and one line of 3C.
- The rule and the function that reads the pairs back now use one match, `niger._ecvma_2011_repeated`.
- The tests had found the 78 with the rule's own match and could not see this.  New: the 10 and the 4 by household
  and crop, in the words of the served table; the same `input` and `crop` in words on both rows of every pair; and no
  purchase left in both seasons, compared in those words.
- With data: the 23 test files this touches, 835 passed, 3 skipped (they want other countries' tables in the cache).
  Faults planted in the rules, one at a time: 25, all caught.  The old match by line, put back with its old counts,
  now fails 6 of the 20 tests that read the files, the one by household and crop among them.
- Notes that did not block: the quantities bought of 0 and the 11 pairs that differ only in the quantity bought are in
  §6 and `CONTENTS.org`.  The message of the check on the released numbers is printed by the build script; the
  caller's exception is `CalledProcessError`.  Its docstring says so now.

## Draft PR body

> Addresses #2395 (step 1, Niger 2011-12 and 2014-15).  Addresses #2475 (option 2; option 4, asking the statistics
> office, stays open).
>
> Niger's `plot_inputs` now says what households paid for their inputs in the 2011-12 and 2014-15 rounds
> too: `Value_purchased`, in FCFA.  For 2014-15 it also gives the unit of the purchase, `Unit_purchased`.
> The two later rounds already had both.  Each value is on the row of the line it was recorded on.  Nothing
> is filled in: a blank is missing and a recorded zero is zero.  No row is added or lost.
>
> | round | lines with a payment | FCFA | of them zero |
> |---|---|---|---|
> | 2011-12, rainy season | 2,609 | 18,692,705 | 5 |
> | 2011-12, dry season | 673 | 17,379,150 | 7 |
> | 2014-15 | 2,870 | 28,706,000 | 14 |
>
> The rainy season has 84 more recorded payments, 4,687,400 FCFA, which the first rule below leaves out.  With them
> the amounts equal the released files, input by input; the ledger has the table.
>
> **Three rules for 2011-12, decided by the maintainer on 2026-12-24.**  They make recorded answers missing,
> also answers that the table gives today.  The rows stay.  Each rule has a key in the column `Derivation`, and
> `Country('Niger').derivation_inputs(key)` gives the recorded numbers back.
>
> | rule | rows | made missing |
> |---|---|---|
> | the same purchase was filed in both seasons: it stays in the earlier one, the dry season | 84, all rainy season | payment, quantity bought |
> | the use was filed twice too (same quantity and unit): it stays in the dry season | 80 of these 84 | quantity used |
> | the quantity bought is the code of the unit, not a quantity (#2475) | 565 (350 rainy, 215 dry) | quantity bought |
>
> - **What counts as the same purchase.**  The same household, input, quantity bought and payment.  For seed the input
>   is the crop, not the line of the form: 10 of the 84 stand on another line in the other season, and 4 lines with the
>   same two numbers are of another crop, so both purchases are served.
> - **How the 565 follow from the counts in #2475.**  590 lines have the code of their unit as the quantity bought,
>   and 13 more have 99, the code for "missing": 603.  38 of the 590 are rainy-season lines whose purchase the first
>   rule has already made missing; they carry the season keys only.  603 - 38 = 565.
> - **802 lines have the code of their unit as the quantity bought.**  On 590 it differs from the quantity used, and the
>   rule makes it missing.  On 212 it is also the quantity used, so it may well be true, and the rule leaves it.
> - **The dry season is the earlier one.**  It ran from December 2010 to May 2011; the rainy season is that of
>   2011.  Two labels and one sentence of the manual say otherwise.  The evidence is in `Niger/_/CONTENTS.org`.
> - **Some true answers are lost.**  At most about 69 of the 590 quantities bought are true quantities that happen to
>   equal the code.  Some of the 80 uses may be true as well: of the 112 pairs whose purchases differ, 27
>   also have the same use.
> - **A payment without a quantity bought has no price per unit.**  Do not divide it by the quantity used.
> - The build stops if the released files no longer give these numbers of rows.
>
> **What it does to totals of 2011-12.**  `nitrogen_kg` falls from 25,476 to 21,836 kg (14%), on 20 of 379
> households, because their fertilizer was counted in both seasons.  Its report on incomplete totals counts 12 more
> households.  `seed_kg` keeps its 765 rows and its total; `fertilizer_rate` has no row for this round.
>
> **Also worth knowing**
>
> - **18 payments are missing because the amount is a code**, 999,999 in 2011-12 (15 lines) and 99,999,999 in
>   2014-15 (3).  On 12 of them the whole purchase is "missing".  The other 6 say the input was bought and
>   give a quantity; the quantity stays as recorded.
> - **The unit of the purchase, 2014-15.**  Every one of the 2,872 purchases has one.  On 143 it is not the unit
>   the input was used in, so divide the amount by the quantity bought and read the price per
>   `Unit_purchased`, not per `u`.
> - **2011-12 records no unit for the purchase.**  `Unit_purchased` is blank there.  That does not mean "the same
>   unit".
> - **Question 8 changes its letters.**  In 2011-12, 8b is the amount; in 2014-15, 8B is the unit and 8C the
>   amount.  The tests check which one each script reads.
> - 20 purchases have a payment but a quantity bought of 0 (19 in 2011-12, 1 in 2014-15).  Served as recorded; they
>   have no price per unit.
> - 191 purchases were ten or more times off the usual price per unit, counted before the three rules (list in the
>   ledger folder).  34 of them have since lost the quantity bought; the others are served as recorded.
>
> Every other value of the table is unchanged.  No other table reads what was changed; all 25 tables of Niger were
> compared before the three rules, and `crop_production` and `plot_features` again after them.  Niger's cached
> tables are rebuilt once (27 of the 591 cached tables, 108 of 2,506 waves, all Niger).  What else a user can
> notice: a request for one of these two rounds alone has the new columns; in the table of all rounds
> `Value_purchased` now comes before `Applied` instead of after `Unit_purchased`; and reading 2014-15 now warns
> about one purchase, 600 sachets of onion seed for 1,500 FCFA.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

## Q42 resumption on cfea9c0ae, after #2479 and #2488

Sections 1–8 and the draft above describe the earlier payment change.
Section 9 records the separate decision on 14 reported uses. Its scope
was confirmed on 2026-12-24. The recorded quantity, unit and purchase
answers must remain accessible through the derivation inputs. Keep
#2479's crop match, the 2014–15 purchase units, and #2488's crop accounts
intact.

Use the payment tests, derivation registry and producer ownership from
#1742. Bind the exact approved lines by section without publishing a
household list. Check the household and input keys, crop, reported
quantity and unit, and purchase answers. Inspect both schedules, the
2B area and sowing responses and the 2E harvest before interpreting
the lone rainy 99. Verify the keyed changes, downstream totals and
build fingerprints.

## §9 Quantities used of 99 in 2011–12

The 14 approved uses are one in 2C and 13 in 3C. The source gives no
printed code for 99 in this field. The one 2C millet use could be
genuine. Keep that assumption explicit and separate in derivations.yml.

The ruling joins the three earlier decisions in the existing 2011–12
builder. It affects Quantity alone. Five lines already carry a separate
key for Quantity_purchased. Keep both keys and the payments. Reading
`derivation_inputs` returns the original answers, including units and
whether each input was bought.

To identify the reviewed reports without listing households, take the
used lines with 99 in 5a separately in each section. Encode the numeric
household key, slot, use gate, crop, quantity, unit, purchase gate,
quantity bought and payment in order. Use each number's exact binary
value in hexadecimal and JSON null for a missing answer. Sort the
encoded lines, retaining repetitions, prepend the section name and
join with newlines. Check SHA-256 and the section counts. Any change
to the selected keys or answers requires review. Other rounds retain
their own treatment of missing codes.

Replaying the decision on cfea9c0ae changed 14 quantities and their
derivation strings in 97,345 rows. All keys stayed. The payment
decisions on 84 repeated purchases, 80 repeated uses and 565 suspect
amounts bought are unchanged. The country notes give the effects on
nitrogen and seed. For the two affected use estimates and the
sensitivity to the 2C report see 2395-crop-expenditures.md. Changes
to the country module and scheme require Niger's caches to rebuild.

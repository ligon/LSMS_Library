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

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| ECVMA leaves | `Niger/{2011-12,2014-15}/_/plot_inputs.py` | one row per used line | extend: one column each |
| `_finish_plot_inputs` | `Niger/_/niger.py` | types, sentinels, column list | extend: keeps the payment where the caller has one |
| `_ecvma_input_observations` | `Niger/_/niger.py` (GH #1123) | the slot in `input_obs` | reuse: ties each payment to its line |
| `Value_purchased` of the EHCVM rounds | GH #2214 | the column and its contract | the model |
| `missing_codes.yml`, tier B | GH #1983, #2161 | codes decoded at the read | extend: two entries |
| `Independent Wave Leaves` | `Niger/_/data_scheme.yml` (GH #1742) | build keys, sha256 of each script | made anew for the two scripts |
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
- `missing_codes.yml`: 999,999 in `as02cq08b` (15 lines), 99,999,999 in `AS02CQ08C` (3 lines).
- `data_scheme.yml`: the two build keys and the comment.  `CONTENTS.org`: a section and two
  corrected sentences.  Comments in `niger.py` that called `as02cq03` "purchased" and the 2014-15
  layout "the same" are corrected.
- Tests: `tests/test_gh2395_niger_input_payments.py`; four files that pin the ECVMA columns or the
  2014-15 script follow the new column.

## §6 Reported, not decided

FCFA served, lines and zeros per input:

Each cell: lines served / FCFA / of them zero.  In brackets, lines not served because the amount is a code.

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
- **2011-12 quantity bought:** where it differs from the quantity used, it is the line's unit code on 590
  of 881 lines (388 of 641 in 2C, 202 of 240 in 3C), where about 69 would be expected; 13 lines of 3C
  say 99.  It holds for all eleven codes.  Counting rule in `CONTENTS.org`.  An issue is drafted.
  Whether the 603 are served as missing is with the maintainer; not built.
  - Where it would go: `2011-12/_/plot_inputs.py::_build_input_source`, before `_finish_plot_inputs`, on
    lines whose quantity bought equals `05b` and not `05a`, with a key in `Niger/_/derivations.yml` and
    the `Derivation` column; the 13 with 99 as a tier-B code of `as03cq08a` in `missing_codes.yml`.
- **Unit of the purchase, 2014-15:** on 143 of 2,872 purchases it is not the unit of use (84 seed, 15
  urea, 11 pesticides, 9 NPK, 6 manure, 5 DAP, 4 herbicides, 3 other phytosanitary, 2 each
  fungicides, mixed fertilizer and compost).  On 84 the two quantities are the same number.
- **Same purchase in both seasons, 2011-12:** 78 lines of 43 households, 4,533,000 FCFA; 44 are in
  grappes 31, 37 and 38.  On 71 the quantity used, unit and crop are the same too.  The maintainer
  (2026-12-24): "keep for the earlier season, and don't duplicate in later."  *Open:* the question
  put to them took the rainy season for the earlier one.  The survey's documents say it is the dry
  one (3C, December 2010 to May 2011; sources in `CONTENTS.org`).  Nothing is withheld yet.  If the
  rainy rows lose the payment, 2C goes from 23,380,105 to 18,847,105 FCFA; if the dry rows do, 3C goes
  from 17,379,150 to 12,846,150.
- **Far-off amounts:** 191 of 5,765 purchases are 10 or more times off the median price per unit,
  16 of them 100 times below and none 100 times above.  `2395-niger-input-payments/far-off-prices.tsv`.  No round has a
  common factor.  The maintainer (2026-12-24): leave them as recorded; the list stays with the change.
- **Payments in kind:** the variable labels count them in; the manual speaks of cash.
- **Purchase above use:** Niger has no `comparable_sets.yml`.  Not declared here.
- **Gifts, 2014-15:** `AS02CQ10A` to `AS02CQ10C` are not served.

## §7 Measurements

Last build: head `3fd42464d` against development `76ab97eab`, which is merged in.  Later commits edit notes
and this file.  Lines marked (a) were measured at `caa8119a1` against `98642e781`, before the purchase
unit was added; that commit touches the same Niger files and no other.

- **Payments served**, summed from the served table, equal the raw files line by line, input by input
  (table in §6): 2011-12 3,366 lines, 40,759,255 FCFA; 2014-15 2,870 lines, 28,706,000 FCFA.
- **Units served**, 2014-15: 2,872, one on every purchase and on no other line, equal to the raw file line by
  line.  The nine labels are the nine of `u`; no new spelling.
- **`plot_inputs`, cold**: the same 97,345 rows and index.  Only `Value_purchased` (3,366 values in 2011-12, 2,870 in
  2014-15) and `Unit_purchased` (2,872 in 2014-15) change, all NA before.  In the all-rounds table and in
  `Feature`, `Value_purchased` now comes before `Applied` instead of after `Unit_purchased`.
- **One round alone**, cold, warm, and after an all-rounds request: 2011-12 gains `Value_purchased`; 2014-15 gains
  `Unit_purchased` and `Value_purchased`.  2018-19 and 2021-22 are equal.
- **`Feature('plot_inputs')`** for Niger and Burkina Faso: the same change and no other.
- **Transforms**: nothing in the library reads the purchase unit.  `nitrogen_kg`, `seed_kg` and `fertilizer_rate`
  are equal, frames and notes; so are `crop_production` and `plot_features`.  `crop_valuation` does not read
  `plot_inputs`.
- **All 25 Niger tables, cold** (a): all equal but `plot_inputs`; `panel_ids` and `updated_ids` equal.
- **`LSMS_BUILD_BACKEND=make` and `LSMS_NO_CACHE=1`** (a): equal to the ordinary build.
- **Money** (a): `currency='column'` gives XOF; `numeraire='FX'` divides each payment by the round's rate (471.2
  and 493.8).
- **Reports**: one new Site Q report.  Site Q judges a purchased quantity only where the purchase has a unit, so
  2014-15 is now judged.  It names one line, household 1609: 600 sachets of onion seed bought for 1,500 FCFA,
  102 times the 90th percentile.  Left as recorded.  Null, grain and index reports are the same.  Missing
  codes: the two new decisions, 15 and 3 cells.
- **Hashes** (a): 26 of 588 tables and 104 of 2,495 waves move, all Niger; 0 of 53 build fingerprints, 0 of 38
  framework ones.  Positive control, a no-op in `df_data_grabber`: 588 tables, 2,465 waves, 53 fingerprints.
- **Tests that changed, with data**, through the CI shard plugin at `3fd42464d`: 6 files, 111 passed, 0 skipped.
@@OLDER@@
- **Mutants**: 23, 22 killed: 16 for the payment and 7 for the unit.  The survivor takes the column out of the
  currency module only, and `data_info.yml` still says it is money, so nothing changes.
- **Unit tier** (a), whole suite with no credentials, at `12841fec3`: 23,659 passed, 7,579 skipped (they need
  data), 4 expected failures, none failed.
- **Merging**: `git merge-tree` is clean against development `76ab97eab`.  Other branches:
  - `sweep/niger-panel-unlink-20261224`: the last section of `CONTENTS.org`; keep both.
  - `sweep/ethiopia-input-payments-20261224`: neighbouring lines in `.github/pr_data_shards.json`; keep both.
  - `sweep/ehcvm-payments-20261223` and `sweep/crop-expenditures-20261224`: the count of code decisions in
    `test_gh1983_review_fixes.py`, now `164 + 32 + 1 + 2`; add the counts, do not pick a side.

Not checked: the World Bank panel and EPAR for the same payments; the paper questionnaires of single
households, which are not released.

## Draft PR body

> Addresses #2395 (step 1, Niger 2011-12 and 2014-15).
>
> Niger's `plot_inputs` now says what households paid for their inputs in the 2011-12 and 2014-15 rounds
> too: `Value_purchased`, in FCFA.  For 2014-15 it also gives the unit of the purchase, `Unit_purchased`.
> The two later rounds already had both.  Each value is on the row of the line it was recorded on.  Nothing
> is filled in: a blank is missing and a recorded zero is zero.
>
> | round | lines with a payment | FCFA | of them zero | not served |
> |---|---|---|---|---|
> | 2011-12, rainy season | 2,693 | 23,380,105 | 5 | 15 |
> | 2011-12, dry season | 673 | 17,379,150 | 7 | 0 |
> | 2014-15 | 2,870 | 28,706,000 | 14 | 3 |
>
> These equal the released files, input by input; the ledger has the table.
>
> - **Not served: 18 lines whose amount is a code**, 999,999 in 2011-12 and 99,999,999 in 2014-15.  Both are
>   all nines, far above the next amount (486,000 and 1,200,000).  On 12 of the 18 the whole purchase is
>   "missing".  The other 6 say the input was bought and give a quantity, for example one million FCFA for 5
>   tiya of cowpea seed.  Their rows and quantities stay; only the amount is missing.
> - **The unit of the purchase, 2014-15.**  Every one of the 2,872 purchases has one.  On 143 it is not the unit
>   the input was used in, so divide the amount by the quantity bought and read the price per
>   `Unit_purchased`, not per `u`.
> - **2011-12 records no unit for the purchase.**  `Unit_purchased` is blank there.  That does not mean "the same
>   unit".
> - **Question 8 changes its letters.**  In 2011-12, 8b is the amount; in 2014-15, 8B is the unit and 8C the
>   amount.  The tests check which one each script reads.
> - No row is added or lost: every payment is on a line whose input was used.
>
> Known limits, all served as recorded and written up in `Niger/_/CONTENTS.org`:
>
> - **Adding the two seasons of 2011-12 counts some purchases twice.**  On 244 household and input lines both
>   seasons have a payment.  78 of them have the same quantity and the same amount: 43 households, 4,533,000
>   FCFA, 26% of the dry season's total.  44 of the 78 are in three villages.
> - In 2011-12 the quantity bought is often the code of the unit instead of a quantity (590 of the 881 lines
>   where it differs from the quantity used).  The payment is not affected.
> - 191 purchases are ten or more times off the usual price per unit (list in the ledger folder).
>
> Every other value and row of the table is unchanged, and so is every other table and country.  What else a
> user can notice: a request for one of these two rounds alone has the new columns; in the table of all rounds
> `Value_purchased` now comes before `Applied` instead of after `Unit_purchased`; and reading 2014-15 now warns
> about one purchase, 600 sachets of onion seed for 1,500 FCFA.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

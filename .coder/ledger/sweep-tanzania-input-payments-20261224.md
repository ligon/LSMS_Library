# Prior-Art Ledger — sweep/tanzania-input-payments-20261224 (issue 2395, step 1, Tanzania)

Branch from GitHub development `48d407485`.  Third of three (Ethiopia, Malawi; one PR each).

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve what the household paid for each bought input in Tanzania `plot_inputs` as the existing column
`Value_purchased`, as recorded, in the waves the table has.  Impute nothing; keep a missing payment apart
from a zero; count each payment once; move no other column, row or wave.  Doubtful values are served and
listed, not decided.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `plot_inputs_for_wave` | `Tanzania/_/tanzania.py` | builds both waves; reads the payments only to set `Purchased` | reuse unchanged |
| whole-file digests of `tanzania.py` | `tests/tanzania_crop_marker_oracle.py`, #905, #1119 | any edit of the file needs a reviewed inverse | why the payments are a module of their own |
| `tanzania_participation.py`, `tanzania_shocks.py` | `Tanzania/_/` | per-table modules beside `tanzania.py` | the pattern |
| fertilizer slots summed | ruling 2026-10-23, #637 | two slots, one product, one row | payments follow the amounts |
| `Independent Wave Leaves` | `Tanzania/_/data_scheme.yml` | sha256 of each wave script | renewed for the two scripts; Makefile unchanged |

## §3 Definitions in force

- `Value_purchased`: `lsms_library/data_info.yml`, `plot_inputs` (optional float, additive, monetary).  Not edited.

## §4 The country idiosyncrasies that bear on this

- The payment is asked per plot and input (seed: per plot and crop), on the line of the use.  So there are no
  `Farm-level` rows, unlike Malawi and Ethiopian seed.
- The amount bought is asked only for seed and organic fertilizer.
- `plot_inputs` holds the long rains of 2019-20 and 2020-21 only.

## §5 What changed

- New `_/tanzania_input_payments.py`: `payment_lines` (one line per recorded payment) and `with_payments`
  (puts them on the rows; refuses a payment with no row or two, a negative one, and one on an input or
  fertilizer slot marked as not used).  Both wave scripts call it.
- `data_scheme.yml`: the column, and the two script hashes.
- CONTENTS.org: "What households paid".  New test file, declared in the shard list.

## §6 Questions

1. 14 payments were probably entered in thousands: times 1,000 they cost half to twice the usual price.  Served as
   recorded.  The question to the maintainer is narrower: correct 11, namely the five with the same amount for exactly
   1,000 times the payment on another plot of the household (10020113110030, 0491-001-003, 2464-001, 7805-001 plot 1,
   8816-001), 7805-001 plot 3 at the same price per kilogram, and five that come to 0.7 to 1.1 times the usual price
   (0406-001, 0491-003, 0617-001, 8013-001, 8854-001).  Leave three at 0.5 or 2 times and without such a twin (4821-001,
   5529-001, 8531-001).  A 15th, 9055-001-99, was taken out of the list: it is probably in grams.  If the answer is yes,
   the correction goes with the short rains, not into this change.
2. The four rounds of 2008-15 asked the payments and we hold the files, but `plot_inputs` does not build those
   rounds.  Building them is a table of its own.
3. The short rains of both waves have 122 and 676 payments; the table holds the long rains only.

Settled on 2026-12-24 (coordinator): the same payment on several plots stays as recorded.  254 cases, 8.8 million
of 183.3 million shillings at stake.  5.5 million, the earlier figure, counted only the 173 cases in which all the
household's payments for the input are equal.  The test per hectare is in `CONTENTS.org`; prices do not decide it.  The four plots
with the same amount and payment in both slots (154,100 shillings) stay added.

## §6a Review of the pull request (at `2879ff995`, nothing blocking)

- "10 / 74 payments 10 times too high or more" was wrong.  It came from a count that had turned millilitres into
  litres, while the text says "the same unit".  By the rule in the text it is 6 / 65, as the reviewer finds.  The other
  counts (19 / 118 low, 20 at 30 times or more, 20 below a hundredth) follow the rule and stand.
- "None of it was bought" for the 16 zeros was an explanation the survey does not give.  Taken out.
- Vouchers and credit are named.  Household 9055-001-99 is named apart.
- The guard now refuses a payment on a slot marked as not used, and a negative one.  Before, 500 shillings on an unused
  second slot were added to the first in silence.  A 0 there is ignored.  No released line is like this.
- The test of two slots now has two payments above 0, so it tells the sum from the larger one.

## §7 Measurements

Counts and doubtful values: `Tanzania/_/CONTENTS.org`, "What households paid".

Checks, at `242fd5d4d`, the merge of development `dc34b5ec0`, unless a line says otherwise:

- **Cold builds** in private roots, base against head.  All 27 tables built and 26 are equal.  `plot_inputs` has
  9,815 rows on both sides, in the same order, and one new column, `Value_purchased`; every other column is
  equal.  `Feature('plot_inputs')(['Tanzania'])` changes the same way.
- **Transforms**: `nitrogen_kg`, `seed_kg` and `fertilizer_rate` give equal frames and notes.
- **Reports**: grain, quantity, null and missing-code reports are the same.
- **Hashes**, base against head: 28 of 591 tables and 168 of 2,506 waves move, all of them Tanzania's;
  no build or framework fingerprint moves.  The control, an unused constant added to the new module, moves the
  same 28 and 168.  Development was merged twice more: `76ab97eab` moves none of Tanzania's hashes;
  `b5cbfe7a4` changes Tanzania's certificates in `plot_features`, not this table (a build at `ca7774740` gives the same
  `plot_inputs`).
- **Tests that changed, with data**, through the CI wrapper at `ca7774740`: 2 files, 19 run and
  passed, none skipped.
- **Other tests that read this table**, with data (at `7f89dc45b`): 179 passed, 11 skipped (the caches of three
  other countries).
- **Mutants** (at `7f89dc45b`; the merge changes none of the files they touch): 14 of 14 killed.
- **Unit tier**, whole suite with no credentials: 23,775 passed, 7,638 skipped, 7 failed.  All seven are time
  limits on a loaded node, in `test_pr_docs_lane.py` and `test_malawi_xs_d50_plot_labor.py`.  Run again alone, the two
  files pass (20 tests).
- **`git merge-tree`**: the head with development `b5cbfe7a4` is clean against #2408, #2428, #2441, #2446, #2454,
  #2474 and #2476.  #2447 conflicts in Tanzania's `CONTENTS.org`; keep both sides.
- **After the review** (guard, tests and text): 9 of 9 mutants of the guard and the sum are killed.  The two test files
  with data, the documentation tests and a comparison of the built table are run at the commit that adds this line.
  `git merge-tree` with development `1f2ab43e6` is clean, so it is not merged.
- **Payments too large**: the rule used for Ethiopia finds no group in either wave (`CONTENTS.org`).

Not checked: the World Bank panel and EPAR for the same payments.

## Draft PR body

> Addresses #2395 (step 1, Tanzania).
>
> Tanzania's `plot_inputs` now has `Value_purchased`: what the household says it paid, in shillings, for seed,
> organic and inorganic fertilizer, herbicide and pesticide, in 2019-20 and 2020-21.  Nothing is imputed: a
> blank is missing and a recorded zero is zero.
>
> - The survey asks the payment on the line of the plot and input, so each payment goes on a row that is
>   already there: 819 rows and 32.7 million shillings in 2019-20, 4,029 rows and 150.6 million in 2020-21.
> - The amount bought is asked for seed and organic fertilizer only.  For the others the row has the amount
>   used.
> - One product named in both fertilizer slots of a plot (7 plots): the payments are added, as the amounts are.  In four
>   of the seven both slots have the same amount and payment.
> - 254 times a household has the same payment for an input on two or more plots.  Each is served, as the survey asks
>   per plot.  For fertilizer the amounts per hectare support this: about the usual amount if each plot got its
>   kilograms, 0.6 times that if it was one purchase.  Three cases fit one purchase better and are named in
>   `CONTENTS.org`.  For seed the question stays open.  If every case were one purchase, 8.8 million shillings (5%)
>   would be counted more than once.
> - 14 payments were probably entered in thousands, and one in grams.  They are served as recorded.
> - These rounds do not ask about vouchers, so a subsidised price cannot be told from a full one.
> - Not in this table before or now: the short rains, and the four rounds of 2008-15.
>
> Every row and every other column is unchanged, and so is every other table.  The tests compare every payment
> with the released files.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

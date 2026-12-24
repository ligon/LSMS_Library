# Prior-Art Ledger — sweep/ethiopia-input-payments-20261224 (issue 2395, step 1, Ethiopia)

Branch from GitHub development `d302d4a1f`.  First of three (Malawi and Tanzania follow, one PR each).

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve what the household paid for each bought input in Ethiopia `plot_inputs` as the existing column
`Value_purchased`, as recorded, in every wave whose survey asked.  Impute nothing; keep a missing
payment apart from a zero; count a household payment once; keep the purchase's quantity and unit
beside it; move no other column, row or wave.  Doubtful values are served and listed, not decided.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| `plot_inputs_for_wave` | `Ethiopia/_/ethiopia.py` | builds all five waves from a colmap | extend: `*_purch_value` colmap keys |
| wave drivers | `Ethiopia/<wave>/_/plot_inputs.py` | colmaps | extend: name the payment columns |
| one-plot rule for section 5 | same helper, "SALES GRAIN CAVEAT" | attaches a (holder, crop) purchase only where it has one plot | reuse unchanged |
| `sum(min_count=1)` | same helper, GH #1184 | all-missing sum stays missing | reuse |
| `Value_purchased` in Niger, Burkina Faso, Mali, Uganda | #2260, #2371, #2123 | the contract and the oracle tests | the model |
| Mali `Farm-level` rows (P8, GH #2214) | `Mali` `plot_inputs` | a household purchase with no plot, served once on its own row | not used; option B in §6 |

## §3 Definitions in force

- `Value_purchased`: `lsms_library/data_info.yml`, `plot_inputs` (optional float, additive).  Not edited.
- Monetary: `currency._DEFAULT_MONETARY['plot_inputs']` already names it.
- Section 5 grain, flag and sum rulings: `Ethiopia/_/CONTENTS.org`, "plot_inputs (GAP 2)", GH #1183, #1184.

## §4 The country idiosyncrasies that bear on this

- Section 5 (seed) is per (holder, crop) from 2013-14, with no field.  In 2011-12 it is per field.
- 2021-22 asks the value of fertilizer *used*, estimated if none was bought (form and manual pp. 74-75);
  the file has it only for purchases.
- `s3q21d` (Urea, 2018-19) is a text column.

CONTENTS.org is not contradicted.  It says fertilizer rows carry `j = 'Whole Plot'`; the served
label has been `(not crop-specific)` since #1119, so that sentence is out of date (not edited).

## §5 What changed

- `_purchase_value(df, col)`: Float64, `errors='coerce'`; `KeyError` if a named column is not in the file.
- Seed `pp_s5q08` (2011-12 to 2015-16), `s5q07` (2018-19, 2021-22).  Fertilizer `pp_s3q16d`, `pp_s3q19d`,
  `pp_s3q20a_5`, and `s3q21d` / `s3q22d` / `s3q23d`.
- The payment is in neither row filter, so it admits no row, and it is not masked by the purchase
  flag.  Rows are chosen by order (keep-first), not by completeness, so it cannot change which is kept.
- `data_scheme.yml` declares the column optional.  `data_info.yml` is untouched.

## §6 Open questions for the human

1. **Seed bought for several plots.**  3,685 payments (1,528,360 Birr) belong to a holder's crop on
   more than one plot, and 345 (38,151 Birr) to a crop with no plot row.  Neither is served.
   (A) leave as is; (B) one `Farm-level` seed row per household and crop with the purchase once, as in
   Mali (recommended; adds rows); (C) split over plots, which would be a construction.
2. **Other inorganic ("blended") fertilizer** has no row in any wave.  1,021 payments (481,089 Birr) in 2021-22,
   256 (46,643) in 2018-19, 6 in 2013-14 and 5 in 2015-16.  Serve it as a new input?
3. **56 NPS payments of 2015-16 about 100 times too large** (71 percent of that wave's NPS Birr), and
   about 30 more of the same kind in Urea and DAP.  Leave, blank or divide?
4. **2021-22 fertilizer**: accept the recorded value as the payment, given the form's wording?
5. **2011-12 seed grams** look ten times too small in `Quantity_purchased` (already served).

## §7 Measurements

Counts per wave and input, and the doubtful values: `Ethiopia/_/CONTENTS.org`, "what households paid".

Checks: running when this was committed; results follow in the next commit.

## Draft PR body

> Addresses #2395 (step 1, Ethiopia).
>
> Ethiopia's `plot_inputs` now has `Value_purchased`: what the household says it paid, in Birr, for seed
> (all five waves) and for Urea, DAP and NPS (from 2013-14).  Nothing is imputed: a blank is missing and
> a recorded zero is zero.  Every other value, row and table is unchanged.
>
> - From 2013-14 the seed purchase is recorded per holder and crop, not per plot.  It is served only
>   where that crop is on one plot, like the purchased quantity already is.  3,685 payments for crops on
>   several plots are not served yet.
> - 2011-12 did not ask what was paid for fertilizer.  No wave asked for manure, compost or pesticide.
> - 56 NPS payments of 2015-16 look 100 times too large.  They are served as recorded.
>
> The new tests compare every payment served with the released files, wave by wave.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

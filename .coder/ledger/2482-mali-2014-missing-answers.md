# Prior-Art Ledger: Mali 2014-15 `plot_inputs`, missing answers and seed payments (GH #2482, #2395)

**Search tier used:** ripgrep and git (GitNexus was not available).

## §1 Task, restated
Mali EAC-I 2014-15 (`2014-15/_/plot_inputs.py`, a script-path table).
The recovered work combines two original steps in one change.

1. The maintainer's rule for missing answers in this round (2026-12-24): number codes (999.9, 9,999, 9,999.9, 99,999, 999,998, 999,999, 999.8, 9,999.8) always mean missing, in any quantity or payment; "Manquant" always means missing, never "no"; only that answer becomes missing, the line stays. 99 and 999 are not in the rule.
2. Serve the seed payments of the round (`s1eq06`) as `Value_purchased`.

The other tables of the round are a later PR (GH #2482).

## §2 Existing machinery (this task's area)

| symbol | path | what it does | tested? | reuse / extend / new |
|---|---|---|---|---|
| tier-B decisions | `countries/Mali/_/missing_codes.yml`, `lsms_library/missing_codes.py` | `get_dataframe` decodes a listed code of a variable, everywhere the file is read | `test_missing_codes.py` | reuse, nine new entries |
| `collect_masks` | `lsms_library/missing_codes.py` | says which cells a read decoded | yes | reuse |
| `plot_inputs_finalize` | `Mali/_/mali.py` | blanks 99, 999, 9999 and 99999 in quantities; drops a row that records nothing; `_recorded_answer` keeps one | `test_gh2214_mali_farm_level_purchase.py` | reuse, unchanged (it serves four rounds) |
| `Value_purchased` | `lsms_library/data_info.yml`, Columns, `plot_inputs` | money paid; "Not a price" | `test_gh2214_value_purchased.py` | reuse, no edit |
| 2017-18 seed payment | `Mali/2017-18/_/plot_inputs.py` | `s11cq12` answers yes or no, `s11cq13` supplies `Value_purchased` on the plot's seed row | yes | pattern for the payment |

## §3 Definitions & conventions in force
- `Purchased`, `Applied`, Farm-level rows: `Mali/_/data_scheme.yml`, comment above `plot_inputs`; rulings of 2026-12-21 and 2026-12-22 in `Mali/_/CONTENTS.org`.
- The food quantities of this survey: 9999 and 9999.9 are missing (GH #1983), same file.
- A decision needs evidence and may not name GH #2161's queue as its only one: `missing_codes.load_decisions`.

## §4 Invariants & assumptions
- The files store 9999.9, 9999.8 and 999.8 in single precision and the columns arrive as float64, so both spellings are listed.
- A decision file is a build input of every Mali table (`Wave._input_hash`), so all of Mali rebuilds once. No other country moves.
- `plot_inputs_finalize` is shared by four rounds; it is not touched.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| the nine quantities | decode at the read | one place, stamped into the parquet's code report, and the raw file stays readable with `missing_codes=False` |
| lines without anything left | `_recorded_answer` | the marker already exists for the recorded "did not buy" |
| "Manquant" on how a plot's manure was obtained | NA in the script | the household purchase file may say "bought" (48 of 293), but it names no plot; the purchase stands on the Farm-level row |

## §6 Open questions for the human
Resolved 26 December 2026. Keep the 35 "Non-Exploitée" seed lines with
their blank classification missing. Keep 129 inorganic and 33 phytosanitary
group answers marked "Manquant" with `Applied` missing. Leave genuinely
blank group questions out. Preserve the separate type quantities.

The #1118 group-answer convention distinguishes a measured quantity from
the plot's answer about use. Use the marker in §2 for the additional
records. Only a coded **type amount** can supply the existing application
evidence for a Farm-level "did not buy" row. The new records supply none.
The shared finalizer, quantity decisions and purchase rules stay unchanged.

---
### Phase 3: verification

**First two steps, measured cold against `cfea9c0ae`**. Of Mali's 29 registered
base tables only `plot_inputs` changes, and only in 2014-15.
- 132 amounts become missing (125 of 9,999.9, 6 of 9,999.8, 1 of 999.8). The 331 lines with 9,999 had no amount already.
- 201 new rows, 309,317 to 309,518, none lost: 171 plot rows (seed 139, manure 8, compost 3, other organic 10, urea 5, DAP 1, NPK 2, other inorganic 2, other phytosanitary 1) and 30 Farm-level rows (urea 9, DAP 9, NPK 6, other inorganic 6).
- `Purchased` False to NA on 272 plot rows (manure 148, compost 42, other organic 82).
- Site Q names 2 amounts of the wave instead of 53.
- 9,179 existing seed rows and one restored row gain a payment, including
  5,807 zeros. The 3,373 positive payments total 17,345,167 CFA.
- The separately derived `crop_expenditures` purchase view adds exactly
  those 3,373 payments. Each has `pair='no_quantity'`. All 2,046 prior
  purchases match exactly. The household view adds 2,190 expenditure rows
  with no use in that unit. The missing codes remove 79 positive uses and
  change four quantities on retained rows. No retained use with the same
  quantity changes price or value. All other rounds match exactly.

**26 December follow-up against the seed-payment build.** Three
regressions failed before the correction. The two group questions now
retain all 162 explicit missing codes. The 210 blanks on each question
remain absent. The 35 uncultivated plots retain their seed rows with
`Improved` missing. All 648 related type quantities match the source
after decoding the codes in §1. The 2014–15 count rises from 54,939
to 55,101. The four-wave count rises from 309,518 to 309,680.

# Prior-Art Ledger — GH #2373: Nigeria 2012-13 purchased fertilizer read from the wrong columns

> Per-task ledger. Inherits `STANDING.md` §0; cites `CLAUDE.md`,
> `lsms_library/data_info.yml` and `Nigeria/_/CONTENTS.org`.

**Search tier used:** ripgrep, git and `gh` (read-only). The GitNexus MCP server
failed to connect (CONNECTION_CLOSED).

## §1 Task, restated

`Nigeria/_/plot_inputs.py` builds W1-W3 fertilizer rows with
`fert_rows_long_typed`, one type code and one amount per acquisition channel
(left over, free, first and second purchase). For 2012-13 (W2) it read W1's
variable numbers for the two purchase channels, but the W2 form inserts a
"who paid" question before each one. So a supplier code was read as a type and
a type code as an amount, and the constructor dropped the result without a
warning. The fix reads the right columns, maps a type by its value label,
and stops the build when a channel's columns are not a type and a quantity.
Served values change in 2012Q3 fertilizer only.

## §2 Existing machinery

| symbol | path | what it does | decision |
|---|---|---|---|
| `fert_rows_long_typed` | `Nigeria/_/nigeria.py` | W1-W3 typed channels to one row per (plot, type) | extended: label map, guards, untyped count |
| `fert_rows_wide_typed`, `chem_rows` | `Nigeria/_/nigeria.py` | W4/W5 fertilizer; pesticide, herbicide, traction | checked, not edited |
| `harmonize_input` | `Nigeria/_/categorical_mapping.org` | "other (specify)" to Other Inorganic Fertilizer | reused |
| `nitrogen_kg`, `fertilizer_rate` | `transformations.py` | N per plot, N per ha | reused unchanged; measured |
| Site Q (`check_quantities`) | `quantity_audit.py` | screens `plot_inputs.Quantity` and `.Quantity_purchased` | reused; measured |
| `Value_purchased` | `data_info.yml`, `plot_inputs` | optional monetary column (Uganda, GH #2123) | not built for Nigeria (item 5) |

Callers of `fert_rows_long_typed`, by `rg`: `Nigeria/_/plot_inputs.py` (three
calls) and the tests only.

## §3 Definitions in force

- Other Inorganic Fertilizer has no nitrogen share: GH #867 ruling,
  `Nigeria/_/CONTENTS.org`.
- A Failure Must Not Read as Absence (GH #1546), `CLAUDE.md`: so
  `FertilizerChannelError` subclasses `Exception`, not `ValueError`.
- No clipping: amounts are served as recorded and flagged for a ruling.

## §4 Invariants

- A W1-W3 type column carries value labels: W1 lower case (`npk`), W2
  capitalised (`NPK`, `UREA`, `Composite Manure`, `Other (specify)`), W3 with
  the code prefixed (`1. NPK`). The code alone is not a key: W3's e-wallet type
  column labels code 3 OTHER, not composite manure.
- A quantity column is an unlabelled number.
- All W2 amounts are in kilograms (the form says "QTY (KGs)"; no unit column).
- A build that reads a column that is not, by its labels, a type or a quantity
  raises.

## §5 Reuse decision

| quantity | decision | reason |
|---|---|---|
| type to input | map by value label | codes are not shared across columns (§4) |
| composite manure | Organic Fertilizer | as before; W2 code 3, 32 + 3 purchases |
| other (specify) | Other Inorganic Fertilizer | `harmonize_input`; no N share (§3) |
| untyped positive amount | not served, counted (warning) | no type, so no input to serve it under |
| amount paid | not served | Nigeria's `plot_inputs` has no `Value_purchased` |

## §6 Questions for the maintainer

1. **W2 free fertilizer (`s11dq8`).** The form gives it in kilograms. Its 52
   answers run from 100 to 450,000, median 5,000; 20 are exactly 5,000. W1's
   106 positive answers have median 72.5 and none above 998. The 32 free NPK and urea answers carry 55,028 of 2012Q3's
   128,462 kg of nitrogen. Should they be withheld, or kept with a caveat?
   *Ruled: divided by 100 (§6a.1).*
2. **W2 left-over composite manure** (`s11dq4`): median 800 kg, max 4,300 (W1
   200). Plausible for manure; listed only. *Ruled: served as recorded (§6a.4).*
3. **W1 second purchase `s11dq26`:** 16 of 85 answers are 99, the column's
   maximum. Their paid amounts (`s11dq29`, median 8,100 naira) look like real
   purchases. Is 99 a cap or a code? Served as 99. *GH #2390.*
4. **W3 e-wallet subsidy channel** (`s11dq5b`, `s11dq5c1` / `s11dq5c2`; 65
   answers, 43 NPK, 21 urea, 1 untyped). Not read. The form excludes these from
   the second-purchase question, so reading them would not count twice; 18 of
   the 65 plots also report a first purchase. Add as a purchased channel?
   *GH #2390.*
5. **W3 purchased organic fertilizer** (`s11dq38a` / `b`, 239 positive). Not
   read, so W3 organic rows serve `Purchased` NA. Add? *GH #2390.*
6. **"Other (specify)" purchases that name an NPK grade** (W2: about 8 of 43,
   e.g. 20:10:10, 27:13:13; about 6 name superphosphate). Served as Other
   Inorganic Fertilizer, as recorded. Recode by the specify text? *GH #2390*,
   which also takes the three W2 free answers of that type that name something
   else: 310087 "COW DUNG", 40095 "CHICKEN DROPPING" (organic) and 110113
   "201010" (an NPK grade, by its look).
7. **Untyped positive amounts** (10 in 2010Q3, 5 in 2012Q3, 2 in 2015Q3) are
   not served; the warning names each line, and `Nigeria/_/CONTENTS.org` (GH
   #2373 entry) lists all 17 with what each line records. Every one answers yes
   to fertilizer use and to its channel and gives the amount; only the type is
   blank. The 12 purchases cost 80-160 naira per kg, the price of NPK and urea
   in these waves. Serve them (under which input?), keep them out, or register
   the loss as a `rows: 0` derivation? *Ruled: kept out and registered (§6a.2).*
8. **Cheap purchases:** 131 of 1,984 W2 first purchases cost under 10 naira per
   kg (W1 62 of 2,000, W3 92 of 1,950); the largest is 2,500 kg of NPK for
   5,000 naira. Listed only. *GH #2390.*
9. Amounts paid (`s11dq19`, `s11dq29`) are not served: Nigeria's
   `plot_inputs` has no `Value_purchased` column. Note only. *GH #2390.*
10. Not in scope, unchanged: 2015Q3 household 200056 plot 1 serves NPK
    `Quantity` 3,000 with `u` = `g` beside `Quantity_purchased` 1,000. Under the
    mixed-unit rule the larger number is kept, so the two columns may be in
    different units. *GH #2390.*

## §6a Rulings (maintainer, 2026-12-23, relayed by the coordinator)

1. **2012-13 free fertilizer (`s11dq8`): divide by 100**, as a registered
   derivation (`Nigeria::plot_inputs::w2-free-fertilizer-hundredths`), basis
   `modelling-choice`; the key on every served row whose `Quantity` takes a
   corrected amount, a row that sums one with a purchase included; the recorded
   number returned by `derivation_inputs`.  The rule applies to every line,
   household 310087's "COW DUNG ==>ONE TONE" (100 recorded, served 1 kg)
   included.  The naira reading of §6.1 is dropped.
2. **The 17 untyped amounts stay out**, with the warning, and a `rows: 0` entry
   (`Nigeria::plot_inputs::fertilizer-untyped-not-served`) whose `inputs`
   returns the 17 lines.
3. **Filed as GH #2390** ("Nigeria plot_inputs: fertilizer answers not read or
   not served"), not for this branch: W3 e-wallet purchases (§6.4), W3 purchased
   organic (§6.5), amounts paid (§6.8), other-specify answers naming a grade
   (§6.6), W1's 99s (§6.3), the cheap purchases (§6.9) and household 200056
   (§6.10).
4. **The 2012-13 left-over manure (`s11dq4`) is served as recorded** (§6.2:
   median 800 kg, max 4,300).

The checks of ruling 1 against the files are in Phase 3 below.

## Notes carried from the review of the seed branch (`4a7d444f2`)

- Note 2: the two seed refusals of `assemble_plot_inputs` ("no line id", "does
  not identify every source line") now name the household, plot, input, crop and
  line (`_name_lines`).
- Note 3: `fert_rows_long_typed` groups by (plot, type), so a plot on two rows of
  its file would be summed. It now refuses such a file (`FertilizerChannelError`,
  naming the plots); no file has one. The `plot_inputs.py` docstring says so.
- Note 4: the 17 fertilizer amounts with no type are named by the warning and
  listed in `CONTENTS.org`; not served (§6.7).
- Note 5: rebuilt at `c4b83391a` and compared with `4a7d444f2`: native-unit seed
  rises on 206 / 143 / 116 / 174 / 109 plots. 203 / 139 / 110 / 167 / 102 are
  plot-and-unit pairs that were already served; 3 / 5 / 6 / 9 / 7 are pairs in a
  unit the plot did not have. `CONTENTS.org` now gives both.

---
### Phase 3 — verification

- `fert_rows_long_typed(type_labels=)` — OK (anchored on §4): label map; the old
  code map is gone.
- `FertilizerChannelError` — OK (anchored on §3): an `Exception`; never read as a
  failed build.
- `FertilizerChannelWarning` — OK (anchored on §5): counts what is not served.
- `plot_inputs.py` W2 channels — OK (anchored on §4): the questionnaire's
  columns.
- `_name_lines`, the repeated-plot refusal — OK (anchored on §4): refusals and
  counts name their lines.

**The step 2 check: every channel against its variable label and the
questionnaire.** Questionnaires: W1 `Agriculture_Questionnaire_Final.pdf`
(11C pp. 8-12, 11D pp. 14-18); W2 `GHS_Panel_PP_Agriculture.pdf` (11C2
pp. 14-18, 11D pp. 19-23); W3 `PH_W3_Agriculture_Quest.pdf` (11C2 pp. 17-21,
11D pp. 22-27); W4 `ph_w4_agriculture_quest.pdf` (11C2 pp. 9-13); W5
`ghs_panel_w5_ph_agriculture_questionnaire.pdf` (11C2 pp. 10-14).

| wave | file | input / channel | type | quantity (unit) | verdict |
|---|---|---|---|---|---|
| W1 | `sect11d_plantingw1` | left over | `s11dq3` | `s11dq4` | right |
| W1 | | free | `s11dq7` | `s11dq8` | right |
| W1 | | purchase 1 | `s11dq14` | `s11dq15` | right |
| W1 | | purchase 2 | `s11dq25` | `s11dq26` | right |
| W1 | `sect11c_plantingw1` | pesticide | | `s11cq2a` (`s11cq2b`) | right |
| W1 | | herbicide | | `s11cq11a` (`s11cq11b`) | right |
| W1 | | animal traction | | own days `s11cq20` + rented `s11cq21` | right |
| W2 | `sect11d_plantingw2` | left over | `s11dq3` | `s11dq4` (KGs) | right |
| W2 | | free | `s11dq7` | `s11dq8` | right column, read in hundredths of a kg (§6a.1) |
| W2 | | purchase 1 | `s11dq14` -> `s11dq15` | `s11dq15` -> `s11dq16` (KGs) | **was wrong, fixed** (p. 20) |
| W2 | | purchase 2 | `s11dq25a` -> `s11dq27` | `s11dq26` -> `s11dq28` (KGs) | **was wrong, fixed** (p. 22) |
| W2 | `sect11c2_plantingw2` | pesticide | | `s11c2q2a` (`s11c2q2b`) | right |
| W2 | | herbicide | | `s11c2q11a` (`s11c2q11b`) | right |
| W2 | | animal traction | | `s11c2q20` + `s11c2q21` | right |
| W3 | `secta11d_harvestw3` | left over | `s11dq3` | `s11dq4a` (`s11dq4b`) | right |
| W3 | | free | `sect11dq7` | `sect11dq8a` (`sect11dq8b`) | right |
| W3 | | purchase 1 | `s11dq15` | `s11dq16a` (`s11dq16b`) | right |
| W3 | | purchase 2 | `s11dq27` | `s11dq28a` (`s11dq28b`) | right |
| W3 | | organic | | `s11dq37a` (`s11dq37b`) | right; the unit's variable label says "(CROP CODE)", its value labels are kilograms and grams |
| W3 | | e-wallet purchase | `s11dq5b` | `s11dq5c1` (`s11dq5c2`) | not read (§6.4) |
| W3 | | purchased organic | | `s11dq38a` (`s11dq38b`) | not read (§6.5) |
| W3 | `secta11c2_harvestw3` | pesticide, herbicide, traction | | `s11c2q2a/b`, `s11c2q11a/b`, `s11c2q20` + `s11c2q21` | right |
| W4 | `secta11c2_harvestw4` | NPK, urea, other, organic | | `s11c2q37a/b`, `s11c2q38a/b`, `s11c2q39a/b`, `s11dq37a/b` | right; the selection flags agree (`s11c2q36_1` 2,125 = NPK rows; `_2` 1,538 = urea; `_99` 36 = other) |
| W4 | | pesticide, herbicide, traction | | `s11c2q2a/b`, `s11c2q11a/b`, `s11c2q20` + `s11c2q21` | right |
| W5 | `secta11c2_harvestw5` | NPK, urea, other, organic | | `s11c2q7a/b`, `s11c2q11a/b`, `s11c2q9a/b`, `s11c2q16a/b` | right; the CAPI variable numbers differ from the printed ones, and the selection flags agree (`s11c2q6__1/2/96` = 1,085 / 888 / 25) |
| W5 | | herbicide, pesticide, traction | | `s11c2q2a/b`, `s11c2q4a/b`, `s11c2q15` + `s11c2q16` | right |

The W5 file also has 2018/19-season columns (`s11c2q1m`, `s11c2q7am`, ...;
1,483 rows). They are not read, which is right. W1's variable labels for
`s11dq29`-`s11dq33` are shifted (they name seed and transport); the data follow
the questionnaire (Q29 is the value), so the questionnaire was taken over the
label there.

**W2 type codes, from the file's value labels:** 1 NPK (1,373 first purchases),
2 UREA (562), 3 Composite Manure (32), 4 Other (specify) (43); second source NPK
19, UREA 36, Composite Manure 3. The old W2 columns: `s11dq14` is the supplier's
network code (text N1-N7), `s11dq25a` a roster id (1: 50, 2: 6), `s11dq26` the
second supplier's code (text, empty).

*The figures from here to Phase 3b are the purchase-column fix alone, before
the rulings of 2026-12-23; Phase 3b supersedes the 2012Q3 free amounts,
nitrogen, rate, Site Q and the checks (`bffffbbf7` was that round's final
head).*

**Evidence** (base `4a7d444f2`, head `4bf436714`, and the final head `bffffbbf7`,
whose 24 Nigeria tables equal `4bf436714`'s and whose measurements are identical;
cold, private data roots;
scripts in `/global/scratch/users/ligon/tmp/sue-compute/scripts-ngf/`):

| check | result |
|---|---|
| rows | 93,666 -> 95,584; 7 leave, 1,925 arrive, all 2012Q3 fertilizer |
| outside 2012Q3 fertilizer | frame-equal, same order (93,340 rows) |
| the other 23 Nigeria tables | frame-equal |
| 2012Q3 fertilizer | 326 -> 2,244 rows; 130 rows change (a purchase added to left-over or free kg; `Quantity` minus the old `Quantity` equals `Quantity_purchased` on every one) |
| each 2012Q3 amount | served `Quantity` is the sum of the four channels on 2,242 of 2,242 rows; 2 more rows have a type and no amount |
| hashes (`4bf436714` and `bffffbbf7` alike) | 24 of 567 country, 240 of 2,371 wave, Nigeria only; 0 of 50 build fingerprints, 0 of 38 framework-import fingerprints |
| positive control (no-op in `fert_rows_long_typed`) | the same 24 / 240 / 0 / 0 keys |

Rows by input, 2012Q3, before -> after (rows; rows with `Purchased` True;
kg):

| input | rows | Purchased True | kg | kg bought |
|---|---|---|---|---|
| NPK | 155 -> 1,423 | 0 -> 1,381 | 201,274 -> 402,427 | 0 -> 201,153 |
| Urea | 46 -> 621 | 0 -> 596 | 56,486 -> 130,541 | 0 -> 74,055 |
| Organic Fertilizer | 117 -> 150 | 0 -> 35 | 1,790,280 -> 1,801,170 | 0 -> 10,890 |
| Other Inorganic | 8 -> 50 | 0 -> 42 | 12,500 -> 17,747 | 0 -> 5,247 |

Beside the other waves (served, unchanged):

| wave | NPK rows / bought | Urea rows / bought | NPK kg bought | Urea kg bought | first purchase kg (raw), p10 / p50 / p90 / p99 |
|---|---|---|---|---|---|
| 2010Q3 | 1,358 / 1,290 | 679 / 652 | 140,318 | 70,959 | 13 / 50 / 250 / 600 |
| 2012Q3 | 1,423 / 1,381 | 621 / 596 | 201,153 | 74,055 | 12 / 100 / 300 / 1,000 |
| 2015Q3 | 1,399 / 1,315 | 741 / 690 | 142,718 | 61,340 | 4 / 50 / 200 / 745 |

The price per kilogram of a first purchase has median 84 (W1), 106 (W2) and 112
naira (W3), so the W2 kilograms are on the same scale.

| derived | 2010Q3 | 2012Q3 before | 2012Q3 after | 2015Q3 |
|---|---|---|---|---|
| `nitrogen_kg` plots | 1,985 | 141 | 1,986 | 2,073 |
| N kg, median / p90 / max | 17 / 69 / 414 | 46 / 850 / 8,500 | 23 / 92 / 8,568 | 17 / 54 / 920 |
| N kg, total | 60,098 | 60,200 | 128,462 | 51,504 |
| `fertilizer_rate` plots | 1,910 | 136 | 1,963 | 1,953 |
| kg N per ha, median / p90 | 60.1 / 380 | 124 / 2,348 | 57.5 / 341 | 38.8 / 243 |

`fertilizer_rate` is the same with `on='parcel'` and `on='plot'`.
`nitrogen_input_match` matched rows 10,014 -> 11,857. 2012Q3 nitrogen by
channel: purchase 1 66,619 kg, free 55,028, left over 5,172, purchase 2 1,643.

Largest 2012Q3 amounts: `Quantity` 450,000 kg (household 200013, free composite
manure), 434,300, 250,000, 145,000 (all organic, all from the free channel but 4,300 kg); NPK 50,400 (360014
plot 1: 50,000 free + 400 bought) and 40,150 (360065 plot 1: 40,000 + 150).
Largest bought: NPK 3,500 kg (200158), 3,000 (360055), 2,500 (310040, and urea
210023). Largest 2012Q3 nitrogen: 8,568 kg (360014), 6,900 on both plots of
190038 (plot 2 is 15,000 kg of free urea), 6,894.5 (360065).

Site Q, `plot_inputs`: 2012Q3 names 12 -> 14 rows; the two new ones are 360014
and 360065 above (ratio 126 and 100 against a reference of 400 kg). Other waves
unchanged (24, 1, 10, 10).

| check | result |
|---|---|
| mutants, at `bffffbbf7` | 13 of 13 killed (below); the unmutated control passes 72 of 72 |
| tests with data, at `bffffbbf7` | every test file that names Nigeria in its file name (72), with the files that reach Nigeria's `plot_inputs`, `nitrogen_kg` or `fertilizer_rate` (`test_867_nitrogen_content`, `test_962_unit_sentinel`, `test_comparable_set_kinds`, `test_a5_sale_above_harvest`, `test_gh1460_crop_level`, `test_feature_canonical_index`, `test_build_transform_hash`), after the builds `.github/pr_data_shards.json` declares for them: 2,052 passed, 10 skipped, 0 failed; 0 files over their declared skips. At `5a47dc83a`, the three further files that name Nigeria and `plot_inputs` (`test_gh866_stale_country_parquet_not_laundered`, `test_missing_codes`, `test_uganda_crop_markers`), after their declared builds: 106 passed, 8 skipped (8 allowed) |
| unit tier, credentials hidden, at `bffffbbf7` | 22,517 passed, 7,180 skipped, 4 xfailed, 0 failed (`requires_s3` gate closed) |
| trial merges (`git merge-tree`, at `044dce780`; superseded, see the final head) | 166 of 176 refs clean (development `179d73893`, the open PR heads, the other sweep branches). Of the 10 conflicts, 8 are in files this branch does not touch (`refs/pr/2324` and 7 sweep branches). `sweep/missing-code-followup-20261223b` conflicts in `Nigeria/_/CONTENTS.org`, `nigeria.py` and `plot_inputs.py`; that is the abandoned branch the coordinator said to leave where it is. `sweep/nigeria-crop-9996-20261223` conflicts in `tests/test_gh2273_nigeria_seed_purchased.py`, a file this branch does not change: the base `4a7d444f2` (the approved seed branch) conflicts with it in the same file, so the conflict comes with the base and is for the coordinator to sequence. |

**Mutants** (each against `tests/test_gh2373_nigeria_fertilizer_channels.py`, the
last against `test_gh2351_nigeria_seed_lines.py`): the W2 columns put back;
the quantity-type check off (the old W2 columns still stop, on the label check);
the label check off (they still stop, on the quantity check); both off (the
old-column tests fail); types mapped by code; the untyped warning off; a missing
column skipped; the error made a `ValueError`; composite manure served as Other
Inorganic; a blank type counted as an answer; a repeated plot summed; the
untyped lines not named; the seed refusals not naming their line.

### Phase 3b — the rulings of 2026-12-23 (§6a)

**Ruling 1, checked against the files before building it** (all at
`7d99f38ef`; `scripts-ngf/hundred_probe.py`, `tone_probe.py`). The evidence
held, so the rule was built.

| channel | positive | multiples of 100 | median kg | commonest |
|---|---|---|---|---|
| W1 free `s11dq8` | 106 | 38% | 72.5 | 50 (32) |
| **W2 free `s11dq8`** | **52** | **100%** | **5,000 (50 after)** | **5,000 (20)** |
| W3 free `sect11dq8a` | 56 | 20% | 25 | 50 (14) |
| W2 left over `s11dq4` | 216 | 65% | 400 | 50 (24) |
| W2 purchase 1 `s11dq16` | 2,014 | 37% | 100 | 50 (560) |
| W2 purchase 2 `s11dq28` | 58 | 7% | 50 | 50 (30) |

Per hectare of the plot (positive amount and positive area):

| | median kg/ha | p90 |
|---|---|---|
| W2 free NPK + urea, as recorded | 12,883 | 65,896 |
| W2 free NPK + urea, / 100 | 128.8 | 659 |
| W1 free NPK + urea | 127.5 | 816 |
| W3 free NPK + urea | 94.6 | 1,302 |
| W2 purchase 1 NPK + urea | 244.6 | 1,080 |
| W2 free manure, as recorded / after | 118,737 / 1,187 | 295,577 / 2,956 |
| W1 free manure | 772 | 6,604 |

- Household 150019 plot 1: left-over composite manure 4,300, free composite
  manure 430,000.
- Household 310087 plot 1: "Other (specify)", `s11dq7b` "COW DUNG ==>ONE TONE",
  100 recorded; served 1 kg, as the rule gives it (not special-cased).
- The transport paid for free fertilizer (`s11dq10`) is not scaled: median 250
  naira, 300 in W1.
- **Other columns with the pattern.** Every numeric unlabelled column with 20 or
  more positive answers in W2's 35 PP and PH agriculture files (271 columns), set
  against W1's: 54 are at 80% or more multiples of 100. All but two are values in
  naira, which are round in both waves. The two are `s11dq8` and
  `sect11g_plantingw2.s11gq8a`, the tree and permanent crop harvest: 98% of 699
  answers, near 100% in every unit; in kilograms 96% (170, median 15,000)
  against W1's 36% (191, median 135). The library does not read `sect11g`;
  recorded in CONTENTS.org for whoever wires it. Not built here.

**Re-measured** (cold, private roots; merge base `87cabf9d1` = this branch at
`7d99f38ef` merged with GitHub development `179d73893`; head `22eda8936`):

| check | result |
|---|---|
| Nigeria tables | 24; 23 frame-equal; `plot_inputs` 95,584 -> 95,584 rows |
| `plot_inputs`, unstamped rows | 95,532, frame-equal in the same order (index columns included), `Derivation` NA |
| stamped rows | 52, all 2012Q3: NPK 27, Organic 17, Other Inorganic 3, Urea 5; same keys and order; only `Quantity` changes, by 99/100 of the free amount (1,928,520 kg in all); 12 also hold a purchase |
| `Derivation` | a new `string` column, NA on 95,532 rows; columns and dtypes otherwise unchanged |
| 2012Q3 kg, before -> after | NPK 402,427 -> 215,911; Urea 130,541 -> 81,041; Organic 1,801,170 -> 118,665; Other Inorganic 17,747 -> 7,748; bought kg unchanged |
| `nitrogen_kg`, 2012Q3 | 1,986 plots; median 23 -> 23, p90 92 -> 85, p99 850 -> 258, max 8,568 -> 1,150; total 128,462 -> 73,984 kg |
| `fertilizer_rate`, 2012Q3 | 1,963 plots; median 57.5 -> 56.8, p90 341 -> 303, p99 2,800 -> 1,481 kg N per ha (the same on `parcel` and `plot`) |
| Site Q, `plot_inputs` | 59 -> 57 rows named; 2012Q3 14 -> 12, the two being the free-NPK plots 360014 and 360065 (now 900 and 550 kg); the 12 left are the seed rows named before this issue; no row newly named; other waves unchanged |
| largest 2012Q3 amounts | 8,600 kg (150019, composite manure, 4,300 left over + 4,300 free), 4,500 (200013), NPK 3,500 bought (200158) |
| largest 2012Q3 nitrogen | 1,150 kg (210023, 2,500 kg of urea bought), 920 on both plots of 190134 |
| other waves | unchanged (all rows outside the 52 frame-equal) |

**A gap the first refactor opened, and closed** (found at review, 2026-12-23).
`22eda8936` moved the W1-W3 fertilizer files into `nigeria.FERT_LONG_SOURCES`
and had the script build each path (`'../2012-13/Data/' + file`). The cache
hash takes a source's DVC sidecar only from a string literal in the table
script (`local_tools.scan_script_data_refs`, via
`_country_script_dvc_hash_parts`), so the three `sect11d` sidecars left Nigeria
`plot_inputs`' hash: a new release of those files would not have rebuilt the
table, and the multiple-of-100 guard would not have run on it. The hash probe
could not show this, since the script edit moves the same keys either way.
Measured directly (`sidecar_probe.sh`: edit each file's `.dvc` md5 in a scratch
worktree, rehash in a fresh process): at development `ae209093a` all three move
the table hash; at `22eda8936` none does; at `c1a180f48` all three do. The fix
writes each path out in the script again (`_fert_file(wave, '<literal>')`,
which refuses a path `FERT_LONG_SOURCES` does not name), and
`test_each_fertilizer_file_is_a_literal_in_the_script` asserts the scanner
finds all three.

**Checks for the rulings** (scripts in `/global/scratch/users/ligon/tmp/sue-compute/scripts-ngf/`):

| check | result |
|---|---|
| hashes, `87cabf9d1` -> `22eda8936` | 24 of 570 country, 240 of 2,387 wave, Nigeria only; 0 of 50 build fingerprints, 0 of 38 framework-import fingerprints; a no-op in `fert_rows_long_typed` (`ctl2.patch`) moves the same keys. `derivations.yml` is not a build input |
| tests with data, `22eda8936` | the 84 files of the first round (every file naming Nigeria, those reaching its `plot_inputs`, `nitrogen_kg` or `fertilizer_rate`, `test_derivations`, `test_gh866…`, `test_missing_codes`, `test_uganda_crop_markers`), after their declared builds: 2,218 passed, 17 skipped, 0 failed, 0 files over their declared skips. The merge base `87cabf9d1`: 2,210 passed, 18 skipped. The 7 new tests are this change's; the skip that went is `test_gh866…:256` ("Nigeria/plot_inputs not warm"), which depends on the order in which workers warm the shared root and passed where it ran |
| the changed test files alone, `22eda8936` | `test_gh2373…` and `test_derivations`: 79 passed, 0 skipped, so the `requires_s3` test of `derivation_inputs` ran |
| unit tier, credentials hidden, `22eda8936` | 22,781 passed, 7,322 skipped, 4 xfailed, 0 failed (`requires_s3` gate closed) |
| mutants, `22eda8936` | 23 of 23 killed; the unmutated control passes 79 of 79. New for the rulings: divide by 1, by 10; the key dropped; the key dropped where a purchase is summed; the key on every row of the plot; the rule on W1's free channel; the rule on W2's left-over channel instead of the free one; the multiple-of-100 guard off; the untyped inputs read for one wave only; the recorded `s11dq8` overwritten by the corrected amount in the inputs. The 13 of the first round, re-anchored (the W2 channels now live in `nigeria.FERT_LONG_SOURCES`) |

**At the final head, `5be114c91`** (this branch merged with GitHub development
`d302d4a1f`, 2026-12-24). The cold frames were built at the merge `b565ff7cc`;
the hash probe, the mutants and the 89 test files ran at `fafaf8e2c`. Neither
differs from `5be114c91` in anything the build reads: `b565ff7cc` ->
`fafaf8e2c` moves an entry of `CONTENTS.org`, `fafaf8e2c` -> `5be114c91` moves
two entries of `derivations.yml` and corrects the cost paragraph's numbers in
`CONTENTS.org` (the hash probe below confirms nothing moves). The merge (`b565ff7cc`) had three conflicts, each
two additions in one place, both kept: GH #2374's seed entry beside this
branch's two entries in `derivations.yml`, its paragraph beside this branch's
sentence in `CONTENTS.org`, and a comment in `nigeria.py`. GH #2374 also stamps
three 2010Q3 seed rows, so each side's check that no other key exists names the
other side's key now: `test_gh2373…` counts its key over the whole table (52)
and requires NA on every other fertilizer row; `test_gh2374…` admits the
fertilizer key and checks its three rows as before. `fafaf8e2c` moves this
branch's `CONTENTS.org` entry, unchanged, before the last 2026-12-23 entry,
because two branches of 2026-12-24 (`participation-rest`, `plot-labor-keys`)
add theirs at the end of the file too. `c9863649d` moves this branch's two
`derivations.yml` entries, unchanged, after GH #2374's seed entry at the end of
the file, because PR #2413 (GH #2005) adds its `plot_labor` entries where they
sat. `5be114c91` states the cost against `d302d4a1f` in `CONTENTS.org`.

| check | result |
|---|---|
| development `d302d4a1f` -> `b565ff7cc`, cold | 24 of 25 Nigeria tables frame-equal; `plot_inputs` 93,683 -> 95,601 rows (7 lost, 1,925 added, all 2012Q3 fertilizer: NPK 1,423, Urea 621, Organic 150, Other Inorganic 50; 2,054 `Purchased` True); every other row frame-equal, `Derivation` included; `Derivation` 52 x `w2-free-fertilizer-hundredths` beside development's 3 x `seed-named-crop-blank-code` |
| `9f45cf4a5` -> `b565ff7cc`, `plot_inputs` | +17 seed rows (2010Q3 +3, 2023Q3 +14), development's GH #2374; the 2012Q3 nitrogen, rate and Site Q figures are unchanged, so the re-measurement above stands |
| hashes, `d302d4a1f` -> `fafaf8e2c` | 25 of 573 country, 250 of 2,410 wave, Nigeria only (development now has 25 Nigeria tables); 0 of 52 build fingerprints, 0 of 38 framework-import fingerprints; the no-op control (`ctl5.patch`) moves the same keys. `fafaf8e2c` -> `5be114c91`: nothing moves (0 of 573, 0 of 2,410, 0 of 52, 0 of 38) |
| sidecars | at `d302d4a1f` and `5be114c91`, editing the md5 of each W1-W3 fertilizer file's `.dvc` moves the table hash |
| tests with data, `fafaf8e2c` | 89 files (the 88 above and `test_gh2374_nigeria_other_crop`), after their declared builds: 2,326 passed, 18 skipped, 0 failed, 0 files over their declared skips. The one more skip than before is `test_feature_canonical_index`'s `plot_labor` case, "fewer than three plot_labor caches are warm" (2 allowed). At `5be114c91`, `test_derivations`, `test_gh2373…` and `test_gh2374…` with data: 88 passed, 0 skipped |
| unit tier, credentials hidden, `5be114c91` (`-n 6`) | 23,160 passed, 7,447 skipped, 4 xfailed, 0 failed (`requires_s3` gate closed); no worker lost. A first run at `fafaf8e2c` with `-n 8` lost workers ("node down: Not properly terminated", then an xdist INTERNALERROR) and counted 4 failures among the tests those workers held; the cause was not established, and the rerun is clean |
| mutants, `fafaf8e2c` | 25 of 25 killed; the unmutated control passes 81 of 81 |
| trial merges (`git merge-tree`), `c9863649d` | against development `e6b0f78b5`, every PR head and every sweep branch: 225 of 253 clean; each of the 28 conflicts also conflicts with development alone, in the same files, so none comes from this branch. Among them: `sweep/missing-code-followup-20261223b`, the abandoned branch; `sweep/nigeria-w5-hired-labor-20261224` (`0719b7740`), an older head of PR #2413, whose current head `d03738369` merges clean; and `sweep/labor-totals-warning-20261224` and `sweep/nigeria-w3-labor-20261224`, which conflict with development alone in `Nigeria/_/derivations.yml`, the same file. Development `e6b0f78b5` adds Tanzania participation and Uganda disposition, nothing in Nigeria, and merges clean, so it is not merged here |
| `git diff --check` against development | clean |

*The round before, at `9f45cf4a5`* (merged with development `e73e1dfe1`, which
holds #2381, #2386 and #2387; and `01b1f7da2` for the literal-path test's
message):

| check | result |
|---|---|
| development `e73e1dfe1` -> `9f45cf4a5`, cold | 23 of 24 Nigeria tables frame-equal; `plot_inputs` 93,666 -> 95,584 rows (7 lost, 1,925 added, all 2012Q3 fertilizer: NPK 1,423, Urea 621, Organic 150, Other Inorganic 50; 2,054 `Purchased` True; 52 stamped); outside 2012Q3 fertilizer frame-equal, `Derivation` NA there |
| `22eda8936` -> `9f45cf4a5`, `plot_inputs` | frame-equal (95,584 rows, same order and columns), and the measurement script prints the same output, so the re-measurement above stands |
| hashes, `e73e1dfe1` -> `9f45cf4a5` | 24 of 570 country, 240 of 2,387 wave, Nigeria only; 0 of 50 build fingerprints, 0 of 38 framework-import fingerprints; the no-op control (`ctl4.patch`) moves the same keys |
| sidecars | at `e73e1dfe1` and `9f45cf4a5`, editing the md5 of each W1-W3 fertilizer file's `.dvc` moves the table hash |
| tests with data, `9f45cf4a5` | 88 files (the 84, the two new Nigeria files of development `test_gh2360…` and `test_gh2367…`, `test_gh2354_site_q_aggregate_text`, `test_gh2182_income_derivation_pointer`), after their declared builds: 2,320 passed, 17 skipped, 0 failed, 0 files over their declared skips |
| unit tier, credentials hidden, `9f45cf4a5` | 22,848 passed, 7,326 skipped, 4 xfailed, 0 failed (`requires_s3` gate closed) |
| mutants, `9f45cf4a5` | 25 of 25 killed; the unmutated control passes 81 of 81. The two new: the W3 file built from `FERT_LONG_SOURCES` in the script (the test module refuses to collect: "_fert_file must name its wave and file as string literals", re-run at `01b1f7da2`); `_fert_file`'s check off |
| `01b1f7da2` (a test message and CONTENTS prose) | `test_gh2373…` unit run 18 passed; with data, with `test_derivations`: 81 passed, 0 skipped |

## Draft PR body

Addresses #2373.

`Country('Nigeria').plot_inputs()` now serves 2012-13 purchased fertilizer. The
W2 form asks who paid before each purchase, so its purchase questions come later
than W1's; the script used W1's numbers and read a supplier code as the type and
a type code as the amount. The constructor dropped what that produced without a
warning, so 2012Q3 served 155 NPK rows and no purchase.

**What changes**

- W2 reads `s11dq15` / `s11dq16` (first source) and `s11dq27` / `s11dq28`
  (second source), as the questionnaire numbers them (Section 11D, pp. 20 and
  22).
- 2012Q3 fertilizer goes from 326 to 2,244 rows: NPK 1,423, Urea 621, Organic
  150, Other Inorganic 50; 2,054 with `Purchased` True (none before). 7 rows
  that held only a payer's roster id leave. Nothing else in Nigeria changes.
- **Nigeria `plot_inputs`' `Derivation` column carries a second key**: the
  column came with GH #2374 (three 2010Q3 seed rows); the 52 rows below carry
  this one, and every other fertilizer row is NA.
- **W2's free fertilizer (`s11dq8`) is read in hundredths of a kilogram**, by
  the maintainer's ruling, as the registered derivation
  `Nigeria::plot_inputs::w2-free-fertilizer-hundredths` (basis
  `modelling-choice`). All 52 answers are multiples of 100 (W1 38%, W3 20%); 20
  are 5,000, a 50 kg bag after the rule; per hectare the free NPK and urea go
  from 12,883 to 128.8 kg at the median, against 127.5 in W1. The key is on
  every served row whose `Quantity` takes a corrected amount (52 rows, 12 of
  them summed with a purchase); `derivation_inputs` returns the recorded
  answers. A positive answer that is not a multiple of 100 stops the build.
- `nitrogen_kg` in 2012Q3 covers 1,986 plots (141 before), median 23 kg, total
  73,984 kg, beside 17 kg and 60,098 in 2010Q3 and 17 and 51,504 in 2015Q3.
  Site Q names the 12 2012Q3 rows it named before.
- A fertilizer type is matched by the file's value label, never the bare code.
  The build stops if a channel's columns are not, by their labels, a fertilizer
  type and an amount. A positive amount with no type answer is not served,
  by ruling, and is counted in a warning that names each line and in the
  deletion `Nigeria::plot_inputs::fertilizer-untyped-not-served` (`rows: 0`),
  whose `derivation_inputs` returns the 17 lines across W1-W3 (listed, with what
  each line records, in `Nigeria/_/CONTENTS.org`).
- From the review of #2351: the seed-line refusals name the household, plot,
  crop and line; a W1-W3 fertilizer file with a plot on two rows is refused
  rather than summed (none has one); CONTENTS.org's count of plots whose seed
  rises under #2351 is corrected (206 / 143 / 116 / 174 / 109).

Every fertilizer, pesticide, herbicide and animal traction channel of all five
waves was checked against its variable label and questionnaire; only these two
were wrong. Table in the ledger.

**Served as recorded, by ruling:** W2's left-over amounts (`s11dq4`;
composite manure median 800 kg). One free answer the rule serves too low is
recorded in CONTENTS.org: household 310087's "COW DUNG ==>ONE TONE", 100
recorded, served 1 kg.

**Not here, filed as #2390:** W3's e-wallet and purchased-organic channels, the
amounts paid, "other" answers that name a grade, W1's 99s, the cheap purchases
and household 200056.

Only Nigeria's caches rebuild (against development `d302d4a1f`: 25 of 573
country and 250 of 2,410 wave hashes, Nigeria only). Tests:
`tests/test_gh2373_nigeria_fertilizer_channels.py`. GH #2374's
`test_named_2010_seed_lines_without_a_code` now admits this key beside its own
seed key, and checks its three seed rows as before. Details in
`.coder/ledger/2373-nigeria-fertilizer-2012.md`.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE

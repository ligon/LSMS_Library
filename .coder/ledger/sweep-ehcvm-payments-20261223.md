# Prior-Art Ledger — sweep/ehcvm-payments-20261223 (issue 2214, remaining EHCVM countries)

Sue (EHCVM purchases owner).  Branch `sweep/ehcvm-payments-20261223` from `74adb7836` (PR #2394's
head, #2343), merged with GitHub development `179d73893` (#2371 is in it), and later with
`f2ef7361` (#2394's branch: `74adb7836` merged with development `e73e1dfe1`, which has #2381 and
#2387).  Coordinator order, 2026-12-23 (maintainer's order of the same day).

**Search tier used:** ripgrep+git floor (GitNexus not available on this node; substitutes per
CLAUDE.md "Code intelligence").

## §1 Task, restated

Serve `s16bq09c` as `plot_inputs.Value_purchased` in Togo, Côte d'Ivoire, Benin, Senegal and
Guinea-Bissau, 2018-19 and 2021-22, on #2371's terms (Niger ruling U11, PR #2260):

- as recorded, monetary, never masked with the quantity sentinels, never a reason to serve a row;
- a missing report stays distinct from a zero;
- a household payment is counted once (each applied s16b line is one served row);
- the purchase's quantity (`Quantity_purchased`) and unit (`Unit_purchased`) stay beside it.

Impute nothing.  Decide no value: all-nines, 9998-type codes, extreme payments and "no purchase"
lines with a value are served as recorded and listed (quantity, unit, price per unit), with
questions and counts for the coordinator.  Report purchase lines, lines with a payment, with a
quantity, with a unit and with all three, per country, wave and input.  Check whether GB 2021-22
can be fetched through `get_dataframe` / `get_data_file`.

## §2 Existing machinery

| symbol | path | what it does | reuse / extend / new |
|---|---|---|---|
| Niger s16b `Value_purchased` | `Niger/20{18-19,21-22}/_/plot_inputs.py` | U11: `pd.to_numeric(srcn['s16bq09c'])` beside the purchase | the model |
| Burkina / Mali s16b `Value_purchased` | `Burkina_Faso/_/s16b_2021.py`, `Burkina_Faso/2018-19/_/plot_inputs.py`, `Mali/_/s16b_header_adapter.py` | #2371 | the model |
| Togo / CIV / Benin / Senegal 2018-19, GB 2018-19 scripts | `<C>/<w>/_/plot_inputs.py` | self-contained, `_finish_plot_inputs` keep-list | extend: one column + keep-list |
| Togo / CIV / Benin 2021-22 scripts | `<C>/2021-22/_/plot_inputs.py` | GH #1697 template, one frame literal | extend: one column |
| Senegal 2021-22 adapter | `Senegal/_/s16b_2021.py` | lossless raw transport (keeps raw `s16bq09c`) + `AMOUNTS` aliases | extend: `s16bq09c -> Value_purchased` |
| `tests/test_gh2214_value_purchased.py` | tests | config + oracle for the U11 / #2371 cells | extend to the new cells (no `plot_id` level here) |

## §3 Definitions in force

- `Value_purchased`: `lsms_library/data_info.yml` (`plot_inputs`, optional float, monetary; note:
  "NA where the survey records no payment, 0 where it records 0").  Not touched (coordinator,
  2026-12-23: four open PRs edit that file).
- Monetary: `currency._DEFAULT_MONETARY['plot_inputs']`.
- Missing-value codes: tier A generated, tier B in `countries/{C}/_/missing_codes.yml`.  Senegal
  2021-22 `s16bq09c` 9,999 is ALREADY tier B (ruling GH #2161, 2026-12-21: "decode every non-age
  candidate of the #1983 tier-B queue"), so those 16 cells reach `Value_purchased` as NA.  Not my
  decision; reported.
- Core collapse: `country.most_complete_row` keeps the most complete row of a repeated declared
  key, ties by original order (CLAUDE.md, "Core SELECTS an observed row").  A new column changes
  the score, so it can change which row is kept (§5).
- Site Q does not screen monetary columns, by design; none of the five countries declares
  `comparable_sets`.

## §4 The country idiosyncrasies (each `_/CONTENTS.org` read first)

| country | idiosyncrasy that bears on this change |
|---|---|
| Togo | the 2018 wave directory is `2018`, its s16b in `2018/Data1/`; 2018 reads the purchase question only since 2026-11-13 (the gift question used to stand in for it) |
| Côte d'Ivoire | 2021-22's 38 damaged households (24 rows, 2 distinct `s16bq01` codes): 88 applied rows collide on 32 keys and core's audited collapse keeps one row per key (`GrainCollapseWarning`) |
| Benin | `s16bq03a` decoded at 9,998 / 9,999 (GH #2161); nothing in `s16bq09c` is |
| Senegal | 2021-22 goes through `_/s16b_2021.py`, which keeps the raw s16b transport (GH #1483), so the raw `s16bq09c` was already served there; its 9,999 is decoded (tier B, GH #2161) |
| Guinea-Bissau | Portuguese labels; 2021-22 declares no `plot_inputs` (no script, no `data_info.yml` entry) |

## §5 What changed

- One column, `Value_purchased = pd.to_numeric(s16bq09c)`, in each 2018-19-template script (Togo
  2018, CIV, Benin, Senegal and GB 2018-19: the frame literal, the Float64 loop and the keep-list)
  and in the 2021-22 template (Togo, CIV, Benin: the frame literal).  Senegal 2021-22:
  `AMOUNTS['s16bq09c'] = 'Value_purchased'` in `_/s16b_2021.py`; the raw column stays (coordinator:
  keep both).  `data_scheme.yml` of the five declares `Value_purchased: float, optional`.
  `lsms_library/data_info.yml` is untouched (its note stays true).
- **Côte d'Ivoire 2021-22: the payment must not choose the kept row.**  Measured on the first head
  (`6bc314707`): of 14,648 keys, one kept a different row, E2_887008 (`Seed`, `Autre tubercule`,
  `Kg`), whose three filed lines are a 1 kg gift, a 50 kg purchase (1 `Sac(50kg)`, 16,000 CFA) and
  a 5 kg gift.  Their non-NA scores were 5, 5, 5 without the payment (first kept) and 5, 6, 5 with
  it (purchase kept), moving `Quantity`, `Purchased`, `Quantity_purchased`, `Unit_purchased`,
  `Received_as_gift`, `Quantity_received_as_gift`, `Unit_received_as_gift`.  Coordinator: do not
  accept that quietly; find a build that keeps the same rows, or stop.  Fix (`240dbd32d`): on a
  repeated key the script serves the payment only on the row `country.most_complete_row` keeps
  with `Value_purchased` excluded from the score, so core's choice is the one it made before.  No
  framework edit; the grain report is unchanged (55 destroyed, 31 conflicting groups).  Rejected:
  a framework exclusion (corpus-wide re-warm), choosing rows in the script (changes the grain
  report), NA on every colliding row (masks values core would keep).
- **9,999 decoded (maintainer ruling 2026-12-24).**  One tier-B decision each in
  `Togo/_/missing_codes.yml` (`2018/Data1/s16b_me_tgo2018.dta`), `Benin/_/missing_codes.yml`
  (`2021-22/Data/s16b_me_ben2021.dta`) and `Senegal/_/missing_codes.yml`
  (`2018-19/Data/s16b_me_sen2018.dta`): `s16bq09c`, code 9999, meaning missing.  Evidence, stated
  as it is: the multiple-of-5 rule was read only in Côte d'Ivoire's CAPI, and at face value about
  half the lines are at a plausible price (§7a).  `Burkina_Faso/_/CONTENTS.org`'s note on its four
  unserved cross-section lines says the same rule applies if that sample is served.  Commits
  `a0d160de5` (merge of GitHub development `d302d4a1f`) and `1e37f2494`.
- Tests: `tests/test_gh2214_value_purchased.py` extends #2371's config and oracle tests to the nine
  cells (no `plot_id` level; CIV 2021-22's damaged households compared on their own; E2_887008's
  kept row pinned; Senegal 2021-22's 9,999 NA in both columns).  `test_senegal_1483_s16b.py`,
  `test_togo_2018_plot_inputs_acquisition.py` and the Senegal scheme pin in
  `test_gh1500_senegal_missing_food_unit.py` follow the column.

## §6 Measurements

Source facts (pay-facts1, every applied s16b line read through `get_dataframe`; served counts
equal them except where stated):

| cell | purchase lines (`s16bq08`=1) | with a payment | a quantity | a unit | all three | CFA served |
|---|---|---|---|---|---|---|
| Togo 2018 | 7,128 | 7,126 (7,128 as filed) | 7,128 | 7,122 | 7,120 | 176,900,945 |
| Togo 2021-22 | 8,600 | 8,600 | 8,600 | 8,600 | 8,600 | 208,449,900 |
| CIV 2018-19 | 8,134 | 8,133 | 8,134 | 8,134 | 8,133 | 864,661,090 |
| CIV 2021-22, filed | 9,112 | 9,093 | 9,106 | 9,112 | 9,087 | (655,535,265) |
| CIV 2021-22, served | 9,096 | 9,077 | 9,090 | 9,096 | 9,071 | 655,044,765 |
| Benin 2018-19 | 4,719 | 4,719 | 4,719 | 4,718 | 4,718 | 131,766,265 |
| Benin 2021-22 | 5,175 | 5,173 (5,175 as filed) | 5,175 | 5,175 | 5,173 | 197,780,025 |
| Senegal 2018-19 | 4,956 | 4,941 (4,950 as filed) | 4,951 | 4,956 | 4,938 | 171,541,260 |
| Senegal 2021-22 | 4,282 | 4,266 (4,282 as filed) | 4,277 | 4,281 | 4,261 | 173,717,070 |
| GB 2018-19 | 1,231 | 1,231 | 1,231 | 1,231 | 1,231 | 11,321,525 |
| GB 2021-22 (not wired) | 1,216 | 1,216 | 1,215 | 1,216 | 1,215 | (14,815,960) |

No file has a zero, a negative, or a payment on a line that did not buy (16B.08 Non).  The CIV
2021-22 shortfall (16 lines, 16 payments, CFA 490,500) is the damaged households' discarded rows.
Per input: §6a below (from `out/pay-cmp{3,4,6,7}/cmp-<C>.txt`, the final head); e.g. CIV 2021-22 Seed 731 /
726 / 729 / 731 / 724, Urea 929 / 924 / 927 / 929 / 922, NPK 1,295 / 1,290 / 1,295 / 1,295 / 1,290;
Senegal 2021-22 Seed 1,816 / 1,808 / 1,812 / 1,815 / 1,804 (the 9,999s among them).

The instrument: every form (2018-19 spreadsheets TGO / CIV / BEN / SEN / GNB, v1 and v2; 2021-22
PDFs TGO p84, CIV p87, BEN p85, SEN pp83-84, GNB p83) asks 16B.08 "Avez-vous acheté (certains)
[INTRANT]?" and 16B.09 "Quelles sont la quantité et la valeur totale de [INTRANT] achetées?"
(GB: "Comprou algum [INSUMO]?", "Qual é a quantidade e o valor total de [INSUMO] comprados?"),
columns QUANTITÉ / UNITE / MONTANT.  Stata label of `s16bq09c`: 2018-19 "16B.09c. Montant (CFA)"
(CIV "16B.09c. Montant"), 2021-22 "16B.09c. Quelle est la valeur totale [INTRANT] achetée?".
CIV 2018-19 CAPI (both vagues): "L'on vérifie que le montant renseigné est un multiple de 5" and
"Le montant de la dépense doit être supérieur à 0".

Cold builds, base `f2ef7361` (#2394's branch with development `e73e1dfe1`) against the head
(`8a6ec9f6d`, CIV also `240dbd32d` against `8b8e7e6de`), private roots, all `rc=0`,
"terminate called without an active exception" 0: in all five countries every other table is
`assert_frame_equal`, `plot_inputs` and `Feature('plot_inputs')` are equal on the base columns,
the wave parquets are equal on the base columns, and the grain, Site Q and null reports are the
same.  `Value_purchased` is Float64, NA off the purchase lines.

Hashes (`out/pay-hash1`), `f2ef7361` against the head: `Country._table_cache_hash` 116 of 582
(Togo 23 of 23, CIV 22 of 22, Benin 24 of 24, Senegal 24 of 24, GB 23 of 23), `Wave._input_hash`
209 of 2,452 (Togo 46, CIV 44 = 2018-19 and 2021-22, Benin 48, Senegal 48, GB 23 = 2018-19),
`build_transforms_fingerprint` 0 of 51, `framework_imports_fingerprint` 0 of 38.  Development
`e73e1dfe1` against the head adds #2343's Mali 28 and Niger 26 (170 tables, 347 wave-tables).
Positive control (one no-op line in `Togo/2018/_/plot_inputs.py`): 23 tables and 23 wave-tables,
all Togo.

### §6a Served, per country, wave and input (final head; one row per applied s16b line)

| country | wave | input | purchase lines | with a payment | a quantity | a unit | all three | CFA |
|---|---|---|---|---|---|---|---|---|
| Togo | 2018 | DAP | 48 | 48 | 48 | 48 | 48 | 633,100 |
| Togo | 2018 | Fungicide | 38 | 38 | 38 | 38 | 38 | 294,600 |
| Togo | 2018 | Herbicide | 1,213 | 1,213 | 1,213 | 1,213 | 1,213 | 23,505,095 |
| Togo | 2018 | NPK | 1,820 | 1,820 | 1,820 | 1,820 | 1,820 | 79,349,535 |
| Togo | 2018 | Organic compost | 2 | 2 | 2 | 2 | 2 | 9,000 |
| Togo | 2018 | Organic manure | 37 | 37 | 37 | 37 | 37 | 672,350 |
| Togo | 2018 | Other phytosanitary | 146 | 146 | 146 | 146 | 146 | 1,622,800 |
| Togo | 2018 | Pesticide | 655 | 655 | 655 | 655 | 655 | 12,050,290 |
| Togo | 2018 | Phosphate | 4 | 4 | 4 | 4 | 4 | 65,450 |
| Togo | 2018 | Seed | 1,371 | 1,371 | 1,371 | 1,367 | 1,367 | 10,318,348 |
| Togo | 2018 | Urea | 1,794 | 1,794 | 1,794 | 1,792 | 1,792 | 48,400,375 |
| Togo | 2021-22 | DAP | 6 | 6 | 6 | 6 | 6 | 100,300 |
| Togo | 2021-22 | Fungicide | 81 | 81 | 81 | 81 | 81 | 1,577,600 |
| Togo | 2021-22 | Herbicide | 1,786 | 1,786 | 1,786 | 1,786 | 1,786 | 44,240,825 |
| Togo | 2021-22 | NPK | 2,198 | 2,198 | 2,198 | 2,198 | 2,198 | 82,239,210 |
| Togo | 2021-22 | Organic compost | 7 | 7 | 7 | 7 | 7 | 57,600 |
| Togo | 2021-22 | Organic manure | 42 | 42 | 42 | 42 | 42 | 906,200 |
| Togo | 2021-22 | Other phytosanitary | 115 | 115 | 115 | 115 | 115 | 1,482,500 |
| Togo | 2021-22 | Pesticide | 467 | 467 | 467 | 467 | 467 | 6,467,475 |
| Togo | 2021-22 | Phosphate | 4 | 4 | 4 | 4 | 4 | 53,750 |
| Togo | 2021-22 | Seed | 1,765 | 1,765 | 1,765 | 1,765 | 1,765 | 18,063,610 |
| Togo | 2021-22 | Urea | 2,129 | 2,129 | 2,129 | 2,129 | 2,129 | 53,260,830 |
| Côte d'Ivoire | 2018-19 | DAP | 326 | 326 | 326 | 326 | 326 | 20,870,200 |
| Côte d'Ivoire | 2018-19 | Fungicide | 284 | 284 | 284 | 284 | 284 | 7,427,400 |
| Côte d'Ivoire | 2018-19 | Herbicide | 3,271 | 3,271 | 3,271 | 3,271 | 3,271 | 407,346,230 |
| Côte d'Ivoire | 2018-19 | NPK | 1,122 | 1,122 | 1,122 | 1,122 | 1,122 | 236,523,065 |
| Côte d'Ivoire | 2018-19 | Organic compost | 23 | 23 | 23 | 23 | 23 | 219,530 |
| Côte d'Ivoire | 2018-19 | Organic manure | 164 | 164 | 164 | 164 | 164 | 11,785,400 |
| Côte d'Ivoire | 2018-19 | Other phytosanitary | 124 | 124 | 124 | 124 | 124 | 2,438,750 |
| Côte d'Ivoire | 2018-19 | Pesticide | 1,458 | 1,458 | 1,458 | 1,458 | 1,458 | 49,679,960 |
| Côte d'Ivoire | 2018-19 | Phosphate | 80 | 80 | 80 | 80 | 80 | 4,787,100 |
| Côte d'Ivoire | 2018-19 | Seed | 401 | 400 | 401 | 401 | 400 | 6,574,100 |
| Côte d'Ivoire | 2018-19 | Urea | 881 | 881 | 881 | 881 | 881 | 117,009,355 |
| Côte d'Ivoire | 2021-22 | DAP | 174 | 174 | 173 | 174 | 173 | 8,617,750 |
| Côte d'Ivoire | 2021-22 | Fungicide | 222 | 222 | 222 | 222 | 222 | 6,141,300 |
| Côte d'Ivoire | 2021-22 | Herbicide | 3,547 | 3,545 | 3,546 | 3,547 | 3,544 | 164,662,395 |
| Côte d'Ivoire | 2021-22 | NPK | 1,295 | 1,290 | 1,295 | 1,295 | 1,290 | 269,232,655 |
| Côte d'Ivoire | 2021-22 | Organic compost | 12 | 12 | 12 | 12 | 12 | 1,165,500 |
| Côte d'Ivoire | 2021-22 | Organic manure | 202 | 202 | 202 | 202 | 202 | 22,294,400 |
| Côte d'Ivoire | 2021-22 | Other phytosanitary | 211 | 210 | 211 | 211 | 210 | 5,237,365 |
| Côte d'Ivoire | 2021-22 | Pesticide | 1,721 | 1,720 | 1,721 | 1,721 | 1,720 | 53,384,020 |
| Côte d'Ivoire | 2021-22 | Phosphate | 52 | 52 | 52 | 52 | 52 | 2,340,750 |
| Côte d'Ivoire | 2021-22 | Seed | 731 | 726 | 729 | 731 | 724 | 21,016,665 |
| Côte d'Ivoire | 2021-22 | Urea | 929 | 924 | 927 | 929 | 922 | 100,951,965 |
| Benin | 2018-19 | DAP | 173 | 173 | 173 | 173 | 173 | 3,521,900 |
| Benin | 2018-19 | Fungicide | 63 | 63 | 63 | 63 | 63 | 1,115,200 |
| Benin | 2018-19 | Herbicide | 1,068 | 1,068 | 1,068 | 1,068 | 1,068 | 24,059,560 |
| Benin | 2018-19 | NPK | 1,133 | 1,133 | 1,133 | 1,133 | 1,133 | 51,914,905 |
| Benin | 2018-19 | Organic compost | 4 | 4 | 4 | 4 | 4 | 67,000 |
| Benin | 2018-19 | Organic manure | 28 | 28 | 28 | 28 | 28 | 712,300 |
| Benin | 2018-19 | Other phytosanitary | 19 | 19 | 19 | 19 | 19 | 481,650 |
| Benin | 2018-19 | Pesticide | 367 | 367 | 367 | 367 | 367 | 7,024,250 |
| Benin | 2018-19 | Phosphate | 9 | 9 | 9 | 9 | 9 | 322,250 |
| Benin | 2018-19 | Seed | 725 | 725 | 725 | 724 | 724 | 5,140,625 |
| Benin | 2018-19 | Urea | 1,130 | 1,130 | 1,130 | 1,130 | 1,130 | 37,406,625 |
| Benin | 2021-22 | DAP | 6 | 6 | 6 | 6 | 6 | 66,500 |
| Benin | 2021-22 | Fungicide | 48 | 48 | 48 | 48 | 48 | 477,200 |
| Benin | 2021-22 | Herbicide | 1,361 | 1,361 | 1,361 | 1,361 | 1,361 | 45,197,370 |
| Benin | 2021-22 | NPK | 1,274 | 1,274 | 1,274 | 1,274 | 1,274 | 79,268,599 |
| Benin | 2021-22 | Organic compost | 6 | 6 | 6 | 6 | 6 | 41,200 |
| Benin | 2021-22 | Organic manure | 27 | 27 | 27 | 27 | 27 | 797,000 |
| Benin | 2021-22 | Other phytosanitary | 53 | 53 | 53 | 53 | 53 | 818,950 |
| Benin | 2021-22 | Pesticide | 368 | 368 | 368 | 368 | 368 | 13,342,624 |
| Benin | 2021-22 | Phosphate | 14 | 14 | 14 | 14 | 14 | 383,000 |
| Benin | 2021-22 | Seed | 744 | 744 | 744 | 744 | 744 | 7,150,315 |
| Benin | 2021-22 | Urea | 1,274 | 1,274 | 1,274 | 1,274 | 1,274 | 50,257,265 |
| Senegal | 2018-19 | DAP | 180 | 180 | 180 | 180 | 180 | 7,611,120 |
| Senegal | 2018-19 | Fungicide | 164 | 164 | 164 | 164 | 164 | 1,361,850 |
| Senegal | 2018-19 | Herbicide | 436 | 436 | 435 | 436 | 435 | 7,779,935 |
| Senegal | 2018-19 | NPK | 722 | 721 | 722 | 722 | 721 | 40,119,363 |
| Senegal | 2018-19 | Organic compost | 0 | 0 | 0 | 0 | 0 | 0 |
| Senegal | 2018-19 | Organic manure | 86 | 86 | 86 | 86 | 86 | 3,928,450 |
| Senegal | 2018-19 | Other phytosanitary | 37 | 37 | 37 | 37 | 37 | 327,050 |
| Senegal | 2018-19 | Pesticide | 223 | 223 | 223 | 223 | 223 | 2,231,647 |
| Senegal | 2018-19 | Phosphate | 120 | 120 | 119 | 120 | 119 | 3,407,799 |
| Senegal | 2018-19 | Seed | 2,230 | 2,227 | 2,227 | 2,230 | 2,224 | 78,318,908 |
| Senegal | 2018-19 | Urea | 758 | 756 | 758 | 758 | 756 | 26,545,129 |
| Senegal | 2021-22 | DAP et autres engrais inorganiques | 126 | 126 | 126 | 126 | 126 | 4,820,350 |
| Senegal | 2021-22 | Fungicide | 246 | 246 | 246 | 246 | 246 | 1,265,700 |
| Senegal | 2021-22 | Herbicide | 414 | 414 | 413 | 414 | 413 | 10,015,200 |
| Senegal | 2021-22 | NPK | 644 | 640 | 644 | 644 | 640 | 34,615,100 |
| Senegal | 2021-22 | Organic compost | 6 | 6 | 6 | 6 | 6 | 73,900 |
| Senegal | 2021-22 | Organic manure | 74 | 74 | 74 | 74 | 74 | 4,518,700 |
| Senegal | 2021-22 | Other phytosanitary | 28 | 28 | 28 | 28 | 28 | 445,250 |
| Senegal | 2021-22 | Pesticide | 271 | 271 | 271 | 271 | 271 | 3,766,750 |
| Senegal | 2021-22 | Phosphate | 34 | 30 | 34 | 34 | 30 | 671,000 |
| Senegal | 2021-22 | Seed | 1,816 | 1,808 | 1,812 | 1,815 | 1,804 | 90,754,870 |
| Senegal | 2021-22 | Urea | 623 | 623 | 623 | 623 | 623 | 22,770,250 |
| Guinea-Bissau | 2018-19 | Adubos orgânicos - estrume animal | 19 | 19 | 19 | 19 | 19 | 131,500 |
| Guinea-Bissau | 2018-19 | Adubos orgânicos - lixo doméstico | 2 | 2 | 2 | 2 | 2 | 4,500 |
| Guinea-Bissau | 2018-19 | DAP e outros adubos inorgânicos | 33 | 33 | 33 | 33 | 33 | 185,950 |
| Guinea-Bissau | 2018-19 | NPK | 38 | 38 | 38 | 38 | 38 | 162,550 |
| Guinea-Bissau | 2018-19 | Outras sementes | 300 | 300 | 300 | 300 | 300 | 3,607,900 |
| Guinea-Bissau | 2018-19 | Outros Sementes de cereais | 20 | 20 | 20 | 20 | 20 | 215,350 |
| Guinea-Bissau | 2018-19 | Outros produtos fitossanitários | 14 | 14 | 14 | 14 | 14 | 98,400 |
| Guinea-Bissau | 2018-19 | Phosphate | 49 | 49 | 49 | 49 | 49 | 359,050 |
| Guinea-Bissau | 2018-19 | Plantas, cordas/caules de tuberculos | 139 | 139 | 139 | 139 | 139 | 1,862,325 |
| Guinea-Bissau | 2018-19 | Produtos fitossanitários - Fungicidas | 7 | 7 | 7 | 7 | 7 | 28,750 |
| Guinea-Bissau | 2018-19 | Produtos fitossanitários - Herbicidas | 46 | 46 | 46 | 46 | 46 | 381,600 |
| Guinea-Bissau | 2018-19 | Produtos fitossanitários - Pesticidas | 36 | 36 | 36 | 36 | 36 | 373,850 |
| Guinea-Bissau | 2018-19 | Sementes de  milho preto | 41 | 41 | 41 | 41 | 41 | 110,800 |
| Guinea-Bissau | 2018-19 | Sementes de algodão | 1 | 1 | 1 | 1 | 1 | 2,000 |
| Guinea-Bissau | 2018-19 | Sementes de arroz | 157 | 157 | 157 | 157 | 157 | 2,187,875 |
| Guinea-Bissau | 2018-19 | Sementes de feijão | 93 | 93 | 93 | 93 | 93 | 285,950 |
| Guinea-Bissau | 2018-19 | Sementes de milho bacil | 27 | 27 | 27 | 27 | 27 | 123,450 |
| Guinea-Bissau | 2018-19 | Sementes de milho cavalo | 35 | 35 | 35 | 35 | 35 | 131,400 |
| Guinea-Bissau | 2018-19 | Sementes de sésamo | 15 | 15 | 15 | 15 | 15 | 56,300 |
| Guinea-Bissau | 2018-19 | Urea | 159 | 159 | 159 | 159 | 159 | 1,012,025 |

## §7 Questions for the maintainer

1. **9,999 payments.  Ruled 2026-12-24 (maintainer): missing** in Togo 2018, Benin 2021-22 and
   Senegal 2018-19, as in Senegal 2021-22: tier-B decisions in each `missing_codes.yml`, the
   purchase, quantity and unit kept (§5, §9).  The question as put:  The only amounts off the five-franc grid in any of the ten files (Côte
   d'Ivoire's 2018-19 CAPI flags an amount that is not a multiple of 5; the other countries' CAPI
   was not read): Togo 2018 2 of 7,128, Benin 2021-22 2 of 5,175, Senegal 2018-19 9 of
   4,950 (served as 9,999), Senegal 2021-22 16 of 4,282 (decoded, GH #2161 census rank 103: the
   census queue was built over served columns, and `s16bq09c` was served only there).  Burkina's
   unserved 2021-22 cross-section holds four more (`Burkina_Faso/_/CONTENTS.org`).  Each line
   against its input's usual price: §7a (sent to the coordinator 2026-12-23).  Decode all, or serve all as recorded?
2. **Côte d'Ivoire's largest payments.**  2018-19 761/3: 280,000,000 CFA for 140,000 L of herbicide
   (a third of the wave's payments).  Inorganic fertilizer bought by the kilogram, 50 kg or more,
   at 25-75 times the median price per kg (a sack's price paid per kilogram?): 13 lines in 2018-19
   (CFA 103,818,185), 5 in 2021-22 (52,017,700); 0 or 1 per wave elsewhere.
3. **Quantity bought equal to the amount paid** (the amount typed twice?), payment 500 or more:
   Togo 6 / 1, CIV 1 / 10, Benin 3 / 4, Senegal 6 / 5, GB 2 / 10 (2018-19 / 2021-22).  This is
   `Quantity_purchased`'s question, not the payment's; the payment looks right on those lines.
4. **Tiny payments** (served as filed): e.g. 15 CFA for 50 kg of urea (Benin 2021-22 162/45), 10 CFA
   for 5 L of herbicide (Benin 2021-22 260/50), 25 CFA for 100 kg of urea (Togo 2021-22 423/8 and
   427/7).  Price-per-unit outliers (more than 10x or under 1/10 of the median for the same input
   and unit, 10 or more others): Togo 68 high / 57 low (2018), 52 / 34 (2021-22); CIV 154 / 96, 125 /
   111; Benin 29 / 29, 39 / 55; Senegal 134 / 114, 85 / 121; GB 2018-19 23 / 20.  Most low ones are a
   unit mismatch (a payment over a quantity in grams or in the payment's own digits).

### §7a The 9,999 lines, each against its input's usual price

Usual = median (p25-p75; n) price per unit of the other purchases of the same input in the same
unit, same wave.  "Others" = the household's other purchase payments.

| cell | household | input | quantity, unit | 9,999 per unit | usual | others |
|---|---|---|---|---|---|---|
| Togo 2018 | 113/10 | cuttings | 3 Charrette | 3,333 | 7,500 (950-24,000; 47) | 2,000 |
| Togo 2018 | 133/4 | other seeds | 2,000 kg | 5.0 | 445 (250-1,000; 158) | none |
| Benin 2021-22 | 139/5 | NPK | 450 kg | 22.2 | 300 (240-380; 881) | none |
| Benin 2021-22 | 459/56 | pesticide | 4 kg | 2,500 | 2,250 (1,113-3,500; 10) | 1,800 |
| Senegal 2018-19 | 89/9 | pesticide | 3 L | 3,333 | 4,000 (2,056-6,000; 127) | none |
| Senegal 2018-19 | 95/4 | cowpea seed | 20 kg | 500 | 600 (400-800; 311) | none |
| Senegal 2018-19 | 182/4 | phosphates | no quantity, kg | | 196 (160-255; 117) | 6 lines, 36,000-330,000 |
| Senegal 2018-19 | 182/7 | NPK | 2 L | 5,000 | 260 and 2,000 (2) | 4,000, 4,500, 35,000 |
| Senegal 2018-19 | 182/7 | urea | 150 kg | 66.7 | 190 (160-240; 726) | |
| Senegal 2018-19 | 213/7 | groundnut seed | no quantity, kg | | 500 (300-600; 814) | 11,000 |
| Senegal 2018-19 | 213/7 | pesticide | 5 L | 2,000 | 4,000 (2,056-6,000; 127) | |
| Senegal 2018-19 | 499/5 | NPK | 500 kg | 20.0 | 200 (152-240; 692) | 75,000 |
| Senegal 2018-19 | 499/5 | pesticide | 2 kg | 5,000 | 1,500 (1,000-3,000; 34) | |
| Senegal 2021-22 (decoded) | 204/7 | onion seed | no quantity, kg | | 11,000 (1,000-25,000; 65) | none |
| Senegal 2021-22 (decoded) | 349/5 | watermelon seed | 1 kg | 9,999 | 10,000 (7,000-14,000; 27) | 4,800, 9,000, 12,500, 160,000 |
| Senegal 2021-22 (decoded) | 469/5 | groundnut, sesame, sorghum seed | 6 g, 4 kg, 8 kg | 1,667 / 2,500 / 1,250 | 800 / 700 / 400 | none (3 of 3) |
| Senegal 2021-22 (decoded) | 471/5 | NPK, phosphates | 4 g, 1 g | 2,500 / 9,999 | 205 (g) / none | 1,000, 1,500 |
| Senegal 2021-22 (decoded) | 482/11 | NPK, rice seed, phosphates | 160 kg, 5 kg, 40 kg | 62.5 / 2,000 / 250 | 240 / 300 / 250 | 1,800 |
| Senegal 2021-22 (decoded) | 484/3 | rice seed, NPK, phosphates | 4 kg, 160 kg, 40 kg | 2,500 / 62.5 / 250 | 300 / 240 / 250 | 3,500 |
| Senegal 2021-22 (decoded) | 484/9 | rice seed, NPK, phosphates | 15 kg, 120 kg, 50 kg | 667 / 83.3 / 200 | 300 / 240 / 250 | 1,200 |

Evidence behind the Senegal 2021-22 decode: `Senegal/_/missing_codes.yml` (tier B; GH #2161 ruling
2026-12-21, "decode every non-age candidate of the #1983 tier-B queue"; #1983 census rank 103,
"9,999 on 16 of 4,282 served cells (column maximum 2,520,000, next below 9,800, 0.09% of the
column-wave total)").  `.coder/ledger/1983-missing-codes-census/tierb_queue.json` holds 230
entries, one of them `s16bq09c` (Senegal 2021-22): the queue was built over served columns.

## §8 Guinea-Bissau 2021-22: the start of a follow-up (coordinator: its own PR)

`Guinea-Bissau/2021-22/Data/s16b_me_gnb2021.dta` is fetchable through `get_data_file` /
`get_dataframe`.  5,487 applied lines from 2,606 households; 1,216 purchases, each with a payment
(CFA 14,815,960, largest 300,000), 1,215 with a quantity, 1,216 with a unit; nothing code-shaped,
nothing off the five-franc grid.  Labels are Portuguese and differ from 2018-19's (the 2021-22
card), the unit card has five codes (Grama, Quilograma, Tonelada, Litro, Charrete/Carroça; 2018-19 has a sixth, Outras), and households
would be keyed by the wave's `E2_` id (`2021-22/_/mapping.py`).  Wiring it is a whole table for a
new wave: a script on the 2021-22 template, a `data_info.yml` / scheme entry, the unit and seed-crop
maps, the #2343 manure rule if a 16A.24 98 occurs, and the tests.

## §9 Checks (at `ae365a370` unless stated; the later commits are documentation only:
`CONTENTS.org`, which is not a build input, and the ledgers)

- Changed test files with data (`tests/test_gh1500_senegal_missing_food_unit.py`,
  `test_gh2214_value_purchased.py`, `test_gh2343_manure_total_98.py`, `test_senegal_1483_s16b.py`,
  `test_togo_2018_plot_inputs_acquisition.py`), cold private root: plain pytest all pass; through
  `scripts/private_ci_check.py` + `-p scripts.pr_data_shards --data-shard 1/1`: junit 282 passed,
  0 failures, 0 errors, 0 skipped, 0 marked skips, no collection skips (`out/pay-wrap2`).  The
  #2343 line test found Niger 2021-22's documented 9999 on its first run (`8bbccea43`).
- The 23 other data test files that read these countries' `plot_inputs` or its transforms (list:
  `sue-compute/scripts-agwem/pay_cand_files.txt`; e.g. `test_ehcvm_plot_inputs_identity.py`,
  `test_feature_canonical_index.py`, `test_togo_2021_wave.py`, `test_civ_2021_wave.py`,
  `test_benin_2021_wave.py`, `test_gnb_2018_input_labels.py`, `test_comparable_set_kinds.py`), through
  the same wrapper: junit 1,011 tests, 996 passed, 0 failures, 0 errors, 15 skipped, every skip
  within `.github/pr_data_shards.json`'s declared limits (wrapper exit 0; `out/pay-cand`).
- Mutants, #2343 (review finding 1; `out/pay-mut2343b`, at `ae365a370`): clean, all 56 tests of
  `test_gh2343_manure_total_98.py` pass; blanking every served `Quantity` of 100 in Senegal 2021-22
  fails exactly `test_every_other_line_is_served_as_released[Senegal]`, and the same in Mali fails
  exactly `[Mali]`.  Before the commit, the old 98/99 count passed the Senegal mutant (the review).
- `attrs`: `plot_inputs().attrs` of the five countries and of `Feature('plot_inputs')(five)` are
  identical, base `f2ef7361` against `ae365a370`, every key (`missing_codes`, `derivations`,
  `population`, `recall`, `sampling`, `unit_kg`, `canonical_alignment`, ...) (`out/pay-attrs-{b,h}`).
- Mutants, #2214 (`out/pay-mut2214`; clean run 179 passed over `test_gh2214_value_purchased.py`,
  `test_senegal_1483_s16b.py`, `test_togo_2018_plot_inputs_acquisition.py`), each caught:

  | mutant | caught by |
  |---|---|
  | Togo 2018 reads `s16bq09a` as the payment | 4 tests (total, own lines, builder text, Togo binding) |
  | Togo 2021-22 payment moved one line | `test_each_household_is_served_its_own_lines[Togo-2021-22]` |
  | Benin 2021-22 missing filled with 0 | 4 tests (total, no zero, once per line, own lines) |
  | Senegal 2018-19 9,999 masked like a quantity code | 3 tests (total, once per line, own lines) |
  | Senegal 2021-22 alias dropped | 12 tests (builder text, the #1483 adapter tests) |
  | GB 2018-19 column not kept | 5 tests |
  | CIV 2021-22 payment allowed to choose the row | `test_a_payment_does_not_choose_the_kept_row` |
- Unit tier as `ci.yml` runs it (whole suite, credentials unset, `LSMS_SKIP_AUTH=1`, private
  config/data/cache roots, `-n 8 --dist=loadfile --timeout=600`): 22,869 passed, 7,389 skipped,
  4 xfailed, 0 failed (`out/pay-unit`).
- Merge-tree of the head against #2378 (`7fb528fc5`), #2377 (`5ecdc4c39`), #2380 (`deb3429d8`),
  #2368 (`2ba0b8778`), #2375 (`625abb694`): clean.  Against `sweep/civ-relationship-codes-20261224`
  (`66cf7b94d`) and `sweep/civ-relationship-20261223` (`ca45fdb0a`): `CotedIvoire/_/CONTENTS.org`
  auto-merges (both sides kept); the one conflict, `.github/pr_data_shards.json`, is between those
  branches and development `e73e1dfe1` (the same merge-tree from `e73e1dfe1` conflicts there; this
  branch does not touch the file).  #2366 is an issue, not a PR.

### §9a Checks of the 9,999 decode (at `1e37f2494`, after merging development `d302d4a1f`)

- Cold builds of Togo, Benin and Senegal, base `a0d160de5` against `1e37f2494`, private roots
  (`out/nn-b-*`, `out/nn-h-*`, compared in `out/nn-cmp`): every table of the three equal except
  `plot_inputs`, where exactly the 13 ruled `Value_purchased` cells move from 9,999 to NA (Togo
  2018 2, Benin 2021-22 2, Senegal 2018-19 9), in `Country`, `Feature('plot_inputs')` and the wave
  parquets; every other column of every row equal, `Quantity_purchased` and `Unit_purchased`
  included.  Grain, Site Q and null reports the same.  The missing-code reports gain one entry
  each (tier B, `s16bq09c`, 9999, cells 2 / 2 / 9); `attrs['missing_codes']` of Togo goes from
  none to 2 cells, Benin 6 to 8, Senegal 21 to 30.  `get_dataframe(..., missing_codes=False)`
  still returns 9,999 on all 13 lines and the decoded read is identical elsewhere
  (`out/nn-cmp/native.txt`).  No round missing; no "terminate called".
- Hash census (`out/nn-hash`): `a0d160de5` to `1e37f2494` moves 71 of 585
  `Country._table_cache_hash` (Benin 24, Senegal 24, Togo 23: every table of the three), 142 of
  2,475 `Wave._input_hash` (Benin 48, Senegal 48, Togo 46), 0 of 53 `build_transforms_fingerprint`,
  0 of 38 `framework_imports_fingerprint`; control (a no-op in `Togo/2018/_/plot_inputs.py`): Togo
  23 and 23.  Against GitHub development `d302d4a1f` the branch moves 116 tables (also CIV 22, GB
  23) and 209 wave-tables, 0 btf, 0 fwimp.
- Changed test files with data (the six of §9 plus `test_gh1983_review_fixes.py`) through
  `scripts/private_ci_check.py` + the shard plugin: junit 341 passed, 0 failures, 0 errors, 0
  skipped (`out/nn-wrap`).  The 25 related data test files: 1,099 tests, 1,084 passed, 15 skipped
  within the declared limits, 0 failures (`out/nn-cand`).
- "terminate called without an active exception": 0 in every step above.
- Step clones and data roots: removed at each step's end (`step_mem` under `/dev/shm`).

## §10 Draft PR body

> Addresses #2214.  Coordinator order of 2026-12-23, on Niger's ruling U11 (PR #2260) and
> #2371's terms.
>
> **What changes.**  `plot_inputs` serves `s16bq09c`, the CFA paid for the quantity bought, as
> `Value_purchased` in Togo (2018, 2021-22), Côte d'Ivoire, Benin and Senegal (2018-19, 2021-22)
> and Guinea-Bissau 2018-19, beside `Quantity_purchased` (`s16bq09a`) and `Unit_purchased`
> (`s16bq09b`).  As recorded: monetary, never masked with a quantity code, never a reason to serve
> a row; a missing report is NA, and no file records a zero.  Each household's payment is served
> once, on its own s16b line.  Every form asks 16B.09 "Quelles sont la quantité et la valeur totale
> de [INTRANT] achetées?" (GB "Qual é a quantidade e o valor total de [INSUMO] comprados?"), columns
> QUANTITÉ / UNITE / MONTANT.  `lsms_library/data_info.yml` is untouched.
>
> | cell | purchase lines | with a payment | a quantity | a unit | all three |
> |---|---|---|---|---|---|
> | Togo 2018 | 7,128 | 7,128 | 7,128 | 7,122 | 7,122 |
> | Togo 2021-22 | 8,600 | 8,600 | 8,600 | 8,600 | 8,600 |
> | Côte d'Ivoire 2018-19 | 8,134 | 8,133 | 8,134 | 8,134 | 8,133 |
> | Côte d'Ivoire 2021-22 (served) | 9,096 | 9,077 | 9,090 | 9,096 | 9,071 |
> | Benin 2018-19 | 4,719 | 4,719 | 4,719 | 4,718 | 4,718 |
> | Benin 2021-22 | 5,175 | 5,175 | 5,175 | 5,175 | 5,175 |
> | Senegal 2018-19 | 4,956 | 4,950 | 4,951 | 4,956 | 4,945 |
> | Senegal 2021-22 | 4,282 | 4,266 | 4,277 | 4,281 | 4,261 |
> | Guinea-Bissau 2018-19 | 1,231 | 1,231 | 1,231 | 1,231 | 1,231 |
>
> **Per country.**  Senegal 2021-22 already served the raw `s16bq09c` through its s16b transport
> (GH #1483); both columns are kept and equal, and its 16 payments of 9,999 are NA in both (tier B,
> GH #2161).  Côte d'Ivoire 2021-22's 38 damaged households collide on the key and core keeps one row
> per key; the payment would have made core keep a different row on one key (E2_887008), moving seven
> columns, so the script serves a payment on a repeated key only on the row core keeps without it
> (`country.most_complete_row`).  Their 16 discarded purchase lines carry CFA 490,500.
> Guinea-Bissau 2021-22 declares no `plot_inputs`; wiring it is left to its own PR (the ledger has
> the file's counts).  Each country's `CONTENTS.org` has the entry.
>
> **Also here: the review of #2394** (approved at `74adb7836`, findings 1, 4, 5).
> `tests/test_gh2343_manure_total_98.py` now compares every served s16b line with the released file
> in all five countries (blanking every served 100 in Senegal used to pass; now it fails, and so
> does the same mutant in Mali); `ehcvm.UNKNOWN_MANURE_RAW_VARIABLES` and Benin's unused import are
> gone; ledger 2343 is corrected.  This branch contains #2394 (`f2ef7361`).
>
> **Measured** (cold, private roots, base `f2ef7361` against the head): in all five countries every
> other table is frame-equal, `plot_inputs` and `Feature('plot_inputs')` are equal on every other
> column, and the grain, Site Q and null reports are unchanged.  Hashes move in the five countries
> only: 116 `Country._table_cache_hash` (all of theirs), 209 `Wave._input_hash` (the waves whose
> scripts changed), 0 `build_transforms_fingerprint`, 0 `framework_imports_fingerprint`; positive
> control moves Togo's 23 and 23.  Against development `e73e1dfe1` #2343's Mali and Niger are added
> (170, 347).  So merging re-warms those seven countries.
>
> **Open for the maintainer** (served as recorded meanwhile; details and counts in
> `.coder/ledger/sweep-ehcvm-payments-20261223.md` §7): the 9,999 payments in Togo 2018 (2), Benin
> 2021-22 (2) and Senegal 2018-19 (9), against Senegal 2021-22's decoded 16; Côte d'Ivoire's 280
> million CFA herbicide line and fertilizer paid at about a sack's price per kilogram; quantities
> bought equal to the amount paid.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)

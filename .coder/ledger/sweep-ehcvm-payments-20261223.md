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
  `lsms_library/data_info.yml`'s `Value_purchased` note was untouched until 2026-12-24 (below).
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
- **Côte d'Ivoire: seventeen purchase lines corrected (maintainer rulings 2026-12-24).**  Two
  registered derivations in `CotedIvoire/_/derivations.yml`, two keys because the operations differ:
  `herbicide-purchase-thousandfold` (2018-19 761/3: `Quantity_purchased` and `Value_purchased`
  divided by 1,000) and `fertilizer-payment-at-sack-price` (11 lines of 2018-19 and 5 of 2021-22:
  `Value_purchased` divided by 50).  A pinned list in `CotedIvoire/_/cotedivoire.py`
  (`HERBICIDE_PURCHASES`, `SACK_PRICE_PAYMENTS`), each pin carrying the filed `s16bq08`,
  `s16bq09a`, `s16bq09b`, `s16bq09c` it must find; `PurchaseCorrectionError` (an `Exception`,
  GH #1546) on a pin that finds no line, several lines, other answers, a line already pinned, or a
  repeated key.  The seventeenth, 2021-22 1021/11 (NPK, 10 `Sac(50kg)` bought for 7,500,000, 500
  kg used), was ruled later the same day, after #2463's review (§7b): its pin also carries the
  filed `s16bq03a` and `s16bq03b`, the quantity used, because with the quantity bought it is the
  evidence; a pin has 6 fields or 8.  A pinned list rather than a rule: the rule that found the 15 fertilizer lines
  (inorganic, by the kilogram, 100 kg or more, 20 to 90 times the input's median price per kg)
  moves with the medians and already takes in Mali 2018-19 414/4, which is ruled sacks and stays as
  filed (§7b).  Applied in the wave scripts before the parquet: 2018-19 before the common tail,
  2021-22 after the damaged households' masking.  `Derivation` marks each row;
  `inputs_herbicide_purchase_thousandfold` / `inputs_fertilizer_payment_at_sack_price` return the
  filed values (native read) on the served index.  `CotedIvoire/_/data_scheme.yml`'s comment and
  canonical `data_info.yml`'s `Value_purchased` note now say where the column is not as recorded
  (coordinator, 2026-12-24: "a contract that is no longer true should not stay"; note text only).
- **Côte d'Ivoire 2018-19: the gram fillers decoded (GH #2426, ruling 2026-12-24, "Let's serve as
  missing now, but file an issue").**  Two tier-B decisions in `CotedIvoire/_/missing_codes.yml`
  for `2018-19/Data/Menage/s16b_me_CIV2018.dta`: `s16bq03a` 3,650 (109 lines) and `s16bq09a` 3,600
  (73 lines).  Unconditional, because both values occur on gram lines only (`out/nn-units`: 3,650
  in no unit but `Gramme`, in no column but `s16bq03a`; 3,600 likewise in `s16bq09a`); a `when:`
  on the unit would be refused, since `plot_inputs.py` also reads the file with labels.  The
  reason for the values is unknown (the maintainer suspects a standard package weight with the
  unit wrong).  The gift quantity's 370 g, the same kind of floor, is not ruled and stays (§7b).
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
| CIV 2018-19, served after 2026-12-24 | 8,134 | 8,133 | 8,061 | 8,134 | 8,060 | 490,070,965 |
| CIV 2021-22, served after the sixteen (2026-12-24) | 9,096 | 9,077 | 9,090 | 9,096 | 9,071 | 608,102,765 |
| CIV 2021-22, served with 1021/11 too | 9,096 | 9,077 | 9,090 | 9,096 | 9,071 | 600,752,765 |
| Benin 2018-19 | 4,719 | 4,719 | 4,719 | 4,718 | 4,718 | 131,766,265 |
| Benin 2021-22 | 5,175 | 5,173 (5,175 as filed) | 5,175 | 5,175 | 5,173 | 197,780,025 |
| Senegal 2018-19 | 4,956 | 4,941 (4,950 as filed) | 4,951 | 4,956 | 4,938 | 171,541,260 |
| Senegal 2021-22 | 4,282 | 4,266 (4,282 as filed) | 4,277 | 4,281 | 4,261 | 173,717,070 |
| GB 2018-19 | 1,231 | 1,231 | 1,231 | 1,231 | 1,231 | 11,321,525 |
| GB 2021-22 (not wired) | 1,216 | 1,216 | 1,215 | 1,216 | 1,215 | (14,815,960) |

No file has a zero, a negative, or a payment on a line that did not buy (16B.08 Non).  The CIV
2021-22 shortfall (16 lines, 16 payments, CFA 490,500) is the damaged households' discarded rows.
Per input: §6a below (from `out/pay-cmp{3,4,6,7}/cmp-<C>.txt`; Côte d'Ivoire's rows from
`out/civ-cmp4/cmp.txt`, at `282d1da0b`, after the sixteen corrections and the gram decode); e.g. CIV 2021-22 Seed 731 /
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

### §6a Served, per country, wave and input (one row per applied s16b line; Côte d'Ivoire at `282d1da0b`)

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
| Côte d'Ivoire | 2018-19 | DAP | 326 | 326 | 325 | 326 | 325 | 20,870,200 |
| Côte d'Ivoire | 2018-19 | Fungicide | 284 | 284 | 274 | 284 | 274 | 7,427,400 |
| Côte d'Ivoire | 2018-19 | Herbicide | 3,271 | 3,271 | 3,267 | 3,271 | 3,267 | 127,626,230 |
| Côte d'Ivoire | 2018-19 | NPK | 1,122 | 1,122 | 1,116 | 1,122 | 1,116 | 186,523,465 |
| Côte d'Ivoire | 2018-19 | Organic compost | 23 | 23 | 23 | 23 | 23 | 219,530 |
| Côte d'Ivoire | 2018-19 | Organic manure | 164 | 164 | 163 | 164 | 163 | 11,785,400 |
| Côte d'Ivoire | 2018-19 | Other phytosanitary | 124 | 124 | 120 | 124 | 120 | 2,438,750 |
| Côte d'Ivoire | 2018-19 | Pesticide | 1,458 | 1,458 | 1,440 | 1,458 | 1,440 | 49,679,960 |
| Côte d'Ivoire | 2018-19 | Phosphate | 80 | 80 | 78 | 80 | 78 | 4,787,100 |
| Côte d'Ivoire | 2018-19 | Seed | 401 | 400 | 381 | 401 | 380 | 6,574,100 |
| Côte d'Ivoire | 2018-19 | Urea | 881 | 881 | 874 | 881 | 874 | 72,138,830 |
| Côte d'Ivoire | 2021-22 | DAP | 174 | 174 | 173 | 174 | 173 | 8,617,750 |
| Côte d'Ivoire | 2021-22 | Fungicide | 222 | 222 | 222 | 222 | 222 | 6,141,300 |
| Côte d'Ivoire | 2021-22 | Herbicide | 3,547 | 3,545 | 3,546 | 3,547 | 3,544 | 164,662,395 |
| Côte d'Ivoire | 2021-22 | NPK | 1,295 | 1,290 | 1,295 | 1,295 | 1,290 | 230,277,655 |
| Côte d'Ivoire | 2021-22 | Organic compost | 12 | 12 | 12 | 12 | 12 | 1,165,500 |
| Côte d'Ivoire | 2021-22 | Organic manure | 202 | 202 | 202 | 202 | 202 | 22,294,400 |
| Côte d'Ivoire | 2021-22 | Other phytosanitary | 211 | 210 | 211 | 211 | 210 | 5,237,365 |
| Côte d'Ivoire | 2021-22 | Pesticide | 1,721 | 1,720 | 1,721 | 1,721 | 1,720 | 53,384,020 |
| Côte d'Ivoire | 2021-22 | Phosphate | 52 | 52 | 52 | 52 | 52 | 2,340,750 |
| Côte d'Ivoire | 2021-22 | Seed | 731 | 726 | 729 | 731 | 724 | 21,016,665 |
| Côte d'Ivoire | 2021-22 | Urea | 929 | 924 | 927 | 929 | 922 | 92,964,965 |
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
2. **Côte d'Ivoire's largest payments.  Ruled 2026-12-24 (maintainer): correct the sixteen lines,
   marked, with the original available** (§5, §7b); 1062/10 by its own ruling ("correct it"); Mali
   2018-19 414/4 left as filed.  The question as put:  2018-19 761/3: 280,000,000 CFA for 140,000 L of herbicide
   (a third of the wave's payments).  Inorganic fertilizer bought by the kilogram, 50 kg or more,
   at 25-75 times the median price per kg (a sack's price paid per kilogram?): 13 lines in 2018-19
   (CFA 103,818,185), 5 in 2021-22 (52,017,700); 0 or 1 per wave elsewhere.  [2026-12-24: corrected.
   103,818,185 and 52,017,700 are the payments of all 59 and 57 lines in the 25-75 times band,
   whatever their quantity (recomputed from `out/pay-facts1/lines`, the pooled median of inorganic
   fertilizer by the kilogram, 310 and 350).  The 13 and 5 lines of 50 kg or more pay 98,812,125
   and 48,525,000; each input's own median (`out/civ-ext`, `scripts-agwem/civpay/civ_extremes.py`)
   selects the same lines.  Corrected in `CONTENTS.org`.]  [2026-12-24, later: 2021-22 1021/11,
   10 `Sac(50kg)` of NPK for 7,500,000, ruled too (relayed by the coordinator): the quantity is
   stated twice and both agree; 7,500,000 to 150,000 (§5, §7b).]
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

### §7b Côte d'Ivoire's seventeen corrected lines, the evidence (stored values)

From `get_dataframe(..., missing_codes=False)` on the released files (`out/nn-civpay2`,
`out/nn-pins`; `scripts-agwem/civpay/civ_data2.py`, `civ_pins.py`).  Median = the median price per
unit of the wave's purchases of the same input in the same unit.  Farm = the household's
`s16aq09a` summed (hectares).  As sacks = the kilograms bought read as 50 kg sacks, per hectare.

| wave | household | input | bought | CFA filed | CFA a unit | median | x median | x 50 median | farm ha | kg/ha | as sacks | CFA served |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2018-19 | 761/3 | herbicide | 140,000 L | 280,000,000 | 2,000 | 2,500 (2,808 other lines in litres; their p99 bought 124.6 L) | 0.8 | | 10.75 | | | 280,000 (140 L) |
| 2018-19 | 761/3 | urea | 500 kg | 8,500,000 | 17,000 | 300 | 56.7 | 1.13 | 10.75 | 46.5 | 2,326 | 170,000 |
| 2018-19 | 1037/2 | NPK | 1,000 kg | 13,450,000 | 13,450 | 310 | 43.4 | 0.87 | 6 | 166.7 | 8,333 | 269,000 |
| 2018-19 | 1037/2 | urea | 300 kg | 3,615,000 | 12,050 | 300 | 40.2 | 0.80 | 6 | 50.0 | 2,500 | 72,300 |
| 2018-19 | 789/1 | urea | 325 kg | 4,306,250 | 13,250 | 300 | 44.2 | 0.88 | 5.5 | 59.1 | 2,955 | 86,125 |
| 2018-19 | 789/1 | NPK | 300 kg | 5,340,000 | 17,800 | 310 | 57.4 | 1.15 | 5.5 | 54.5 | 2,727 | 106,800 |
| 2018-19 | 785/2 | urea | 516 kg | 6,900,000 | 13,372 | 300 | 44.6 | 0.89 | 12 | 43.0 | 2,150 | 138,000 |
| 2018-19 | 785/2 | NPK | 152 kg | 2,280,000 | 15,000 | 310 | 48.4 | 0.97 | 12 | 12.7 | 633 | 45,600 |
| 2018-19 | 1049/9 | urea | 1,450 kg | 18,850,000 | 13,000 | 300 | 43.3 | 0.87 | 13 | 111.5 | 5,577 | 377,000 |
| 2018-19 | 1049/9 | NPK | 1,200 kg | 16,500,000 | 13,750 | 310 | 44.4 | 0.89 | 13 | 92.3 | 4,615 | 330,000 |
| 2018-19 | 1037/1 | urea | 300 kg | 3,615,000 | 12,050 | 300 | 40.2 | 0.80 | 7.5 | 40.0 | 2,000 | 72,300 |
| 2018-19 | 1037/1 | NPK | 1,000 kg | 13,450,000 | 13,450 | 310 | 43.4 | 0.87 | 7.5 | 133.3 | 6,667 | 269,000 |
| 2021-22 | 620/10 | NPK | 500 kg | 8,500,000 | 17,000 | 340 | 50.0 | 1.00 | 8 | 62.5 | 3,125 | 170,000 |
| 2021-22 | 1016/6 | NPK | 1,250 kg | 31,250,000 | 25,000 | 340 | 73.5 | 1.47 | 2.5 | 500 | 25,000 | 625,000 |
| 2021-22 | 1031/10 | urea | 350 kg | 6,650,000 | 19,000 | 350 | 54.3 | 1.09 | 3.5 | 100 | 5,000 | 133,000 |
| 2021-22 | 1062/10 | urea | 125 kg | 1,500,000 | 12,000 | 350 | 34.3 | 0.69 | 22 | 5.7 | 284 | 30,000 |
| 2021-22 | 1021/11 | NPK | 10 Sac(50kg), 500 kg used | 7,500,000 | 750,000 a sack | 16,500 a sack (467) | 45.5 | 0.91 | 2.5 | 200 | | 150,000 |

Totals: 2018-19 CFA 376,806,250 filed on the twelve lines (herbicide 280,000,000, fertilizer
96,806,250), served 2,216,125; 2021-22 55,400,000 filed on the five, served 1,108,000 (47,900,000
and 958,000 before 1021/11).

- *Herbicide.*  The quantity used on the same line is 140,000 g (140 kg), served as filed; the
  CAPI's bound (bought at most used) applies only in one unit, and here the units differ (Litre,
  Gramme).  280,000,000 CFA was a third of the wave's purchase payments.  The comparison group
  is the wave's 3,271 herbicide purchases: 2,809 in litres, this line among them, so 2,808 others,
  whose p99 bought is 124.6 L (125.0 with the line).  An earlier draft gave 2,809 and 144 L; 144 L
  is the p99 over all 3,271 in any unit, the line included (review of #2463, finding 1; recounted
  from `out/pay-facts1/lines/CotedIvoire_2018-19.csv.gz`).
- *Fertilizer.*  Ordinary fertilizer lines by the kilogram: p10 / p50 / p90 / p99 kg a hectare 7 /
  36 / 155 / 2,925 in 2018-19 (1,684 lines), p90 167 in 2021-22 (1,029).  As kilograms the 15 lines
  sit at 5.7 to 500 kg a hectare; as sacks 14 of them would be 633 to 25,000.  2021-22's
  fertilizer bought by the `Sac(50kg)` unit: median 16,000 a sack (`Sac(100kg)` 16,250); 2018-19's
  card has no sack unit.  The 50 kg size is an assumption.
- *1062/10 (2021-22)*, by its own ruling: 6 kg a hectare as kilograms, 284 as sacks.  22 ha of
  cocoa giving about 1,065 kg, 781 kg of it sold for CFA 488,125: 1.5 million of urea is not
  believable.  Of the 398 urea users with 10-50 ha, about 3% report 284 kg a hectare or more
  (median 22).  It carries `PanelHH` = 1 in 2021-22, but the heads differ (2018-19 a man born
  1987, alone; 2021-22 a man born 1963, household of 8): the household link is #2425's, not this
  branch's.
- *1021/11 (2021-22)*, ruled later the same day (relayed by the coordinator): the one line here
  bought by a sack unit.  10 `Sac(50kg)` (`s16bq09b` 8) for 7,500,000, and 500 `Kilogramme` used
  (`s16bq03b` 2): the quantity is stated twice, in two units, and the two agree at 50 kg a sack.
  Of the wave's 755 inorganic fertilizer purchases (792 with organic) by the `Sac(50kg)` whose use
  is in kilograms, the median use is 50 kg a sack.  The payment is 750,000 a sack against a
  median of 16,500 (the 467 NPK purchases by the `Sac(50kg)`; urea 15,000, 313): 45 times, and
  among inorganic fertilizer purchases by a sack unit the only one at 20 or more times its
  median.  Divided by 50: 15,000 a sack, 300 a kg (the median NPK purchase by the kilogram, 340),
  exactly what 1021/10 in the same grappe paid for the same input (7 `Sac(50kg)` of NPK for
  105,000, 350 kg used) and for its urea (2 for 30,000).  The household's one field is 2.5 ha of
  cocoa: 200 kg a hectare.  Those two facts are the second review's (`sucoder-dispatch/
  addc55612bcc467b8fdb9cf0759d8f94/evidence/more.txt`, `raw.txt`).  The household's other
  purchase, 4 kg of herbicide used and bought for 28,000, is not touched; it files 24 input codes
  and no repeated key, so it is not a damaged household (`out/p1-facts/facts.txt`).
- *Organic, not corrected* (second review of #2463, finding 1): 2021-22 889/6, animal manure, 1.5
  `Sac(100kg)` for 600,000, 110 times the median of 36 purchases; 884/12, household waste, 4
  `Sac(50kg)` for 80,000, against a median of only 3 purchases.  Served as filed; in the part 2
  table for the maintainer.
- *Senegal, staying as recorded*: 2018-19 496/11 (NPK, 75 kg for 750,000) and 2021-22 70/6 (NPK,
  25 kg for 312,500; DAP or other, 50 kg for 600,000).  70/6 by the coordinator's reading of the
  whole household (2026-12-24): it writes "Sac Gros" for every used input but the pesticides, its
  "25 Kilogramme" of NPK for 312,500 is 12,500 a sack, and 17 ha (4 of potatoes, 3 of onions)
  take 75 sacks at about 220 kg a hectare.  Both are in the part 2 table.
- *Not corrected:* Mali 2018-19 414/4, 105 "Kilogramme" of NPK bought for 1,260,000 (12,000 a
  "kg"), the quantity used 5 Tonne; its urea, 23 "Tonne" bought for 276,000.  Ruled sacks, not an
  inflated payment: served as filed.  It meets the search rule, which is why the list is pinned.
- *Identical lines.*  1037/1 and 1037/2 (2018-19, both pinned) file the same urea line (used 350,
  the decoded code; 300 kg bought for 3,615,000) and the same NPK line (1,000 kg used and bought
  for 13,450,000).  Not acted on; `_pinned_lines` refuses a line pinned twice so a mistyped
  household cannot take the other's.
- *None of the 17* is in the 38 damaged 2021-22 households (each household's line is the only
  applied line of its `s16bq01`), and none is on a repeated key.
- *Gift quantity 370 (GH #2426 asks).*  `s16bq07a` = 370 on 16 lines of 2018-19, all in `Gramme`:
  16 of the 22 gifts recorded in grams, and the smallest value (the others: 400, 500 three times,
  700, 5,000).  13 grappes, 14 households, vagues 1 and 2 (7 and 9 lines), 10 kinds of input; all
  16 have `s16bq05` = 1.  14 sit beside 3,650 g used, 2 beside 350 kg used; 2 of the 16 also have
  3,600 g bought.  None in 2021-22.  Not ruled: served as filed (`out/civ-gift2`,
  `scripts-agwem/civpay/gift370.py`).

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

### §9b Checks of the sixteen corrections and the gram decode (code at `282d1da0b`; later commits are tests and documentation)

- Cold builds of Côte d'Ivoire, base `9e88bb898` against `282d1da0b`, private roots (`out/civ-b`,
  `out/civ-h3`, compared in `out/civ-cmp4` by `scripts-agwem/civpay/civ_cmp.py`, which judges
  each changed cell against the ruling, with its own copy of the pins):
  - every other table equal (21 of 22);
  - `plot_inputs`, in `Country` and `Feature('plot_inputs')`: 16 `Value_purchased` cells, exactly
    the pins, each at its ruling's divisor (CFA 424,706,250 to 3,174,125); 74 `Quantity_purchased`
    cells, 73 of 3,600 to NA and the herbicide's 140,000 to 140; 109 `Quantity` cells, all 3,650
    in `Gramme`, to NA; `Derivation` new, on exactly the 16 rows (15 sack, 1 herbicide);
  - the wave parquets the same, each wave's own pins only (2018-19 12, 2021-22 4);
  - other columns of the 109 and 73 rows unchanged; 2018-19 keeps 11,259 rows;
  - 2021-22's `most_complete_row` selection, with and without the payment, unchanged;
  - grain (5) and null (0) reports the same; Site Q: one offender gone (2018-19 761/3's
    `Quantity_purchased` 140,000 L), none new; 2018-19 `Quantity_purchased` 7 named to 6, so
    `LSMS_QUANTITY_STRICT=1` still raises there;
  - missing-code reports gain two (tier B, 3,650 on 109 cells, 3,600 on 73);
    `attrs['missing_codes']` 4,444 cells to 4,626, 1 variable to 2;
  - served CFA: 2018-19 864,661,090 to 490,070,965, 2021-22 655,044,765 to 608,102,765 (§6).
- The Extremes lines (`out/civ-ext`, `scripts-agwem/civpay/civ_extremes.py`): with the CONTENTS
  criterion (50 kg or more, 25-75 times the median of the same input in the same unit), 13 lines
  in 2018-19 (CFA 98,812,125) and 5 in 2021-22 (48,525,000), the same lines the 12-23 pooled
  median selected (§7, Q2); 11 and 4 of them pinned; the other
  three (2018-19 789/3 NPK 75 kg for 1,125,000 and 1044/12 NPK 67.5 kg for 880,875; 2021-22 473/28
  urea 50 kg for 625,000) are below the ruling's 100 kg and stay as filed.  With the search
  (100 kg or more, 20-90 times): 11 and 4, all pinned.  3,650 g used: 109 lines, 92 grappes,
  103 households, vagues 46 / 63, 14 kinds of input; none in 2021-22.
- Hash census, every country (`out/civ-hash3`, `scripts-agwem/civpay/civ_hash.sh`):

  | comparison | `_table_cache_hash` | `Wave._input_hash` | btf | fwimp |
  |---|---|---|---|---|
  | `6a714dd86` against `8772f8460` (the `data_info.yml` note alone) | 0 of 585 | 0 of 2,475 | 0 of 53 | 0 of 38 |
  | `9e88bb898` against `282d1da0b` (this work) | 22 (CIV) | 132 (CIV, all six waves) | 0 | 1 (CIV) |
  | development `d302d4a1f` against `282d1da0b` (the branch) | 116 (Benin 24, CIV 22, GB 23, Senegal 24, Togo 23) | 297 (48, 132, 23, 48, 46) | 0 | 1 (CIV) |
  | positive control (a no-op in `Togo/2018/_/plot_inputs.py`) | 23 (Togo) | 23 (Togo) | 0 | 0 |

  CIV's `framework_imports_fingerprint` moves because `_/cotedivoire.py` now imports
  `lsms_library.derivations.union_keys` and `lsms_library.ehcvm.served_unit_labels`; an edit to
  either will re-warm the country.  The `data_info.yml` note moves nothing.
- `git merge-tree` of `6a714dd86` (the note) against `sweep/monetary-columns-20261224`
  (`f9e7c9d51`, which adds 37 lines to `data_info.yml`): clean.  Of `686b1ea12` (the head with the
  appended `CONTENTS.org` entry): against `f9e7c9d51` and GitHub development `48d407485`, clean;
  against `sweep/civ-relationship-20261223` (`d15d0ad2b`), `CONTENTS.org` auto-merges and the one
  conflict, `.github/pr_data_shards.json`, is that branch's with development itself (the same
  merge-tree from `48d407485` conflicts there); against `sweep/civ-relationship-codes-20261224`
  (`1786cd3f0`), the same shards conflict and one of this branch's own:
  `CotedIvoire/_/derivations.yml`, where both branches append entries at the end of the file
  (resolve by keeping both blocks).
- Changed test files (`scripts-agwem/civpay/civ_wrap.sh`, at `03af64312`, `out/civ-wrap4`): config
  tier (`-m "not requires_s3"`, the five changed files plus `test_derivations.py`) 152 passed;
  plain, data included, 264 passed; through `scripts/private_ci_check.py` and the shard plugin
  217 of 217 passed (0 failures, 0 errors, 0 skips).
- The related data test files (`scripts-agwem/civpay/civ_cand_files.txt`, 24 files, through the CI
  wrapper, `out/civ-cand4`, at `f5391bec7`, whose code is `03af64312`'s): 1,031 tests, 1,030
  passed, 0 failures, 0 errors, 1 skip (`test_feature_canonical_index.py`, declared); marked skips
  0.  A first run at `03af64312`, with six workers, reported one error, which its JUnit file (lost
  with the work directory) does not name; the rerun with four workers had none.  The 24 hold all five
  changed test files, so this is the one data run of them as edited.  Of the other test files that
  name Côte d'Ivoire, none reads its `plot_inputs`, its missing-code reports or a hash of its tables
  (checked with `rg`, not run); its other 21 tables are frame-equal (the cold builds above).
- Unit tier as `ci.yml` runs it, without credentials (`out/civ-unit2`, at `f5391bec7`, eight
  workers): 23,156 passed, 7,509 skipped, 4 xfailed, 3 failed, of 30,672 that ran.  A worker
  crashed, xdist's scheduler then stalled, and the run was stopped at 99%.  Completeness was checked
  by file, not by test: the six files with no recorded test pass alone (`out/civ-unit5`, 6 passed).
  The three failures were rerun alone at this head and at `9e88bb898` (this branch before the
  corrections, not development) on the same node (`out/civ-unit3`, `civ-unit3b`, `civ-unit4`,
  `civ-mwb`, `civ-mwh`).  Malawi's and Mali's hashes do not move on this branch.
  - `test_gh1288_mali_2018_plot_features_named_source` (2 waves): each cold build runs in a
    subprocess with a 75 s limit.  Both time out at both commits with three workers, and pass at
    this head with one (53 s and 71 s).
  - `test_gh1288_malawi_2016_plot_features_named_source`: has not passed on this node at either
    commit.  Run alone with one worker, both time out at its first build; at this head, beside the
    other two files, it timed out at its fourth.
  - `test_gh2210_metrology_sales::test_malawi_sales_fit_and_withhold_a_household`: its fixture
    builds Malawi 2019-20 `crop_production` cold, `make` exits 2, and the test skips (at the base
    with three workers, 571 s; at this head with one, 373 s).  At this head with three or eight
    workers it took the worker down instead, consistent with pytest's 600 s limit; no timeout
    banner was captured.
  - None of the three fails on GitHub's runners: development's `ci.yml` run 51657214609
    (`555f16471`), 23,649 passed, 0 failed.

  A first run at `03af64312` (`out/civ-unit`) stopped at 64% after two worker crashes and an xdist
  `INTERNALERROR` (`KeyError: <WorkerController gw9>`); its failure (`test_niger_make_integration`,
  `people_last7days`) and the test on a crashed worker (`test_gh1696_parcel_country_carrier`,
  Mali) both pass in the run above.  Across these runs four workers went down; none printed
  `terminate called without an active exception`.
- Mutants (`out/civ-mut`, `scripts-agwem/civpay/civ_mut.py`, at `03af64312`; the CIV tests of five
  files, 51 on the clean tree, all passing): every one killed.

  | mutant | tests failing |
  |---|---|
  | 1062/10's pin dropped | 4 |
  | the sack divisor 40 | 7 |
  | the herbicide's payment not divided | 6 |
  | no `Derivation` mark | 7 |
  | 1037/1's urea pinned as 1037/2's | 8, and 14 errors (the build refuses the double pin) |
  | the "pinned twice" guard off | 1 (`test_a_line_pinned_twice_raises`) |
  | 2018-19's keep list drops `Derivation` | 5 |
  | 2021-22 does not call the correction | 5 |
  | the 3,600 decision's code changed | 3 |
  | the 3,650 decision moved to the gift quantity `s16bq07a` | 3 |
  | the inputs keyed on 2018-19's unit as filed (`Kilogramme`, not `Kg`) | 1 |
- The gift quantity 370 (`out/civ-gift2`): §7b.
- "terminate called without an active exception": 0 in every step above.  Step clones and data
  roots removed at each step's end.

- **After the review of #2463** (approved at `785bec4dd`; findings 1 to 4 and 6 of
  `sucoder-dispatch/bd4fc06aacc74eb9b8f7aa3ea926dd15/evidence/review.md`).  Tested as `785bec4dd`
  plus this commit's test and text changes (`out/rev-t1`, `out/rev-m1`; `scripts-agwem/civpay/
  rev_tests.sh`, `rev_mut.sh`):
  - the nine changed test files through the CI wrapper: 395 of 395, no skip;
  - the derived rates at this commit: `nitrogen_kg` 2,929 rows, 2,088,786.57268 kg, and `seed_kg`
    2,241 rows, 2,391,147.43555 kg.  The review measured 2,947 rows (2,088,807.41418) and 2,279
    (2,391,286.13555) at `555f16471`: 18 and 38 rows fewer, 20.84 and 138.70 kg less.  The 3,650 g
    decode leaves 109 gram lines with no quantity used: 38 seed, 19 pesticide, 15 fungicide, 11
    NPK, 6 urea, 6 DAP, 6 other phytosanitary, 5 herbicide, 2 phosphate, 1 organic manure;
  - finding 1, recounted from `out/pay-facts1/lines/CotedIvoire_2018-19.csv.gz`: 3,271 herbicide
    purchases, 2,809 of them in litres with a positive quantity (761/3 among them), p99 bought
    125.0 L, 124.6 L without 761/3; in any unit, 144.0 L and 135.7 L; median price of the others
    2,500 CFA either way;
  - finding 3: 3,600 is the payment `s16bq09c` on 1029/3, 174/2 and 525/14 (Kilogramme twice,
    Litre once), and in no quantity column outside grams; 3,650 is in no other unit or quantity
    column.  No decision in `missing_codes.yml` names `s16bq09c`;
  - the two new tests (`test_gh2214_value_purchased.py`) and the review's two mutants that
    survived: clean, 2 passed; every payment on a repeated key discarded
    (`civ21-mask-all-collisions`): the repeated-key test fails, `assert 0 == 24`; Benin 2021-22's
    `Unit_purchased` read from `s16bq03b` (`ben21-unit-from-used`): the Benin test fails,
    `assert 11368 == 5175`;
  - no `terminate called without an active exception`; step clones and data roots removed.

### §9c Checks of 1021/11 (2021-22; ruled 2026-12-24 after the review)

Tested as `2266575a4` plus this commit, applied and committed in each scratch clone only
(`scripts-agwem/civpay/part1/`: `p1_tests.sh`, `p1_build.sh`, `p1_cmp.py`, `p1_hash.sh`,
`p1_mut.sh`; outputs `out/p1-*`).
- The three test files this commit changes, and `tests/test_derivations.py`, with data, through
  the CI wrapper (`out/p1-tests`): 219 of 219, no skip.  (The commit message and the PR body said
  "the four changed test files"; the second review, finding 4.)
- Cold builds of Côte d'Ivoire at `2266575a4` and with this commit, private roots (`out/p1-base`,
  `out/p1-head`, compared in `out/p1-cmp`): every other table equal (21 of 22); in `plot_inputs`
  (`Country`, `Feature('plot_inputs')` and the 2021-22 wave parquet; the 2018-19 parquet equal)
  exactly two cells move, both on `('2021-22', 'E2_1021011', 'NPK')`: `Value_purchased` 7,500,000
  to 150,000, and `Derivation` NA to `CotedIvoire::plot_inputs::fertilizer-payment-at-sack-price`.
  2021-22 served CFA 608,102,765 to 600,752,765, its marked rows 4 to 5; 2018-19 unchanged
  (490,070,965, 12).  Grain, Site Q, null and missing-code reports equal.  The test of
  `derivation_inputs` passes with 1021/11 among the sack lines (its filed 10 and 7,500,000).
- Hashes, `2266575a4` against this commit (`out/p1-hash`): `Country._table_cache_hash` 22 of 588,
  all Côte d'Ivoire's; `Wave._input_hash` 132 of 2,495 (30 `None` on both sides), all Côte
  d'Ivoire's; `build_transforms_fingerprint` 0 of 54; `framework_imports_fingerprint` 0 of 38.
- Mutants (`out/p1-mut`; `tests/test_gh2214_civ_purchase_corrections.py`, 21 passed clean), all
  killed: 1021/11's pin dropped (4 fail: the seventeen pins, the marked rows, the sack key's
  `derivation_inputs`, no other row marked); the check of the quantity used off (1 fails, `test_a_pin_with_the_quantity_used_checks_it`);
  1021/11 pinned without its quantity used (1 fails, the seventeen pins).
- No `terminate called without an active exception`; step clones and data roots removed.

## §10 Draft PR body

> Addresses #2214 and #2426.  Coordinator order of 2026-12-23, on Niger's ruling U11 (PR #2260) and
> #2371's terms; maintainer rulings of 2026-12-24.
>
> **What changes.**  `plot_inputs` serves `s16bq09c`, the CFA paid for the quantity bought, as
> `Value_purchased` in Togo (2018, 2021-22), Côte d'Ivoire, Benin and Senegal (2018-19, 2021-22)
> and Guinea-Bissau 2018-19.  It sits beside `Quantity_purchased` (`s16bq09a`) and
> `Unit_purchased` (`s16bq09b`).
> - It is monetary.  It is never masked with a quantity code and is never a reason to serve a row.
> - A missing report is NA, and no file records a zero.
> - Each household's payment is served once, on its own s16b line.
>
> Every form asks 16B.09 "Quelles sont la quantité et la valeur totale de [INTRANT] achetées?" (GB:
> "Qual é a quantidade e o valor total de [INSUMO] comprados?"), with columns QUANTITÉ / UNITE /
> MONTANT.  It is served as recorded, with three exceptions, each ruled on 2026-12-24 and listed
> below.  Canonical `data_info.yml`'s `Value_purchased` note now says where it is not as recorded
> (note text only).
>
> | cell | purchase lines | with a payment | a quantity | a unit | all three | CFA served |
> |---|---|---|---|---|---|---|
> | Togo 2018 | 7,128 | 7,126 | 7,128 | 7,122 | 7,120 | 176,900,945 |
> | Togo 2021-22 | 8,600 | 8,600 | 8,600 | 8,600 | 8,600 | 208,449,900 |
> | Côte d'Ivoire 2018-19 | 8,134 | 8,133 | 8,061 | 8,134 | 8,060 | 490,070,965 |
> | Côte d'Ivoire 2021-22 | 9,096 | 9,077 | 9,090 | 9,096 | 9,071 | 600,752,765 |
> | Benin 2018-19 | 4,719 | 4,719 | 4,719 | 4,718 | 4,718 | 131,766,265 |
> | Benin 2021-22 | 5,175 | 5,173 | 5,175 | 5,175 | 5,173 | 197,780,025 |
> | Senegal 2018-19 | 4,956 | 4,941 | 4,951 | 4,956 | 4,938 | 171,541,260 |
> | Senegal 2021-22 | 4,282 | 4,266 | 4,277 | 4,281 | 4,261 | 173,717,070 |
> | Guinea-Bissau 2018-19 | 1,231 | 1,231 | 1,231 | 1,231 | 1,231 | 11,321,525 |
>
> **A payment of 9,999 is missing** (ruling 2026-12-24) in Togo 2018 (2 lines), Benin 2021-22 (2)
> and Senegal 2018-19 (9), as Senegal 2021-22's 16 already were (GH #2161).  These are tier-B
> decisions in each country's `missing_codes.yml`.  The purchase, quantity and unit are kept, and
> `get_dataframe(..., missing_codes=False)` still returns 9,999.  The evidence is stated as it is:
> - the multiple-of-5 rule was read only in Côte d'Ivoire's CAPI;
> - at face value, about half the lines are at a plausible price (ledger §7a).
>
> **Côte d'Ivoire: seventeen purchase lines corrected, marked, with the original available** (rulings
> 2026-12-24).  These are two registered derivations in `CotedIvoire/_/derivations.yml`:
> - `herbicide-purchase-thousandfold`: 2018-19 761/3, filed as 140,000 L for 280,000,000 CFA, is
>   served as 140 L for 280,000.  The quantity used, 140,000 g, stays as filed.
> - `fertilizer-payment-at-sack-price`: sixteen lines of urea or NPK whose payment is divided by 50.
>   - Eleven 2018-19 and four 2021-22 lines were bought by the kilogram at 12,000 to 25,000 CFA a kg
>     (34 to 74 times the median).  Read as sacks, 14 of them would mean 633 to 25,000 kg a hectare.
>     2021-22 1062/10 was corrected by its own ruling, on its cocoa income.
>   - 2021-22 1021/11 was bought by the sack, ruled later the same day: 10 `Sac(50kg)` of NPK for
>     7,500,000, that is 750,000 a sack against a median of 16,500 (45 times).  The quantity is
>     stated twice, in two units, and the two agree: 500 kg used.  Served as 150,000, 15,000 a
>     sack, which is exactly what 1021/10 in the same grappe paid for the same input.
>
> `Derivation` marks each row, and `derivation_inputs` returns the filed values on the served
> index.  The causes are inferred, not documented: from prices and farm size, and for 1021/11 from
> the quantity used and what its grappe paid.  The 50 kg sack is an assumption on the lines bought by the kilogram; 1021/11's
> unit names it.
>
> The list is pinned in `CotedIvoire/_/cotedivoire.py`, not chosen by a rule.  Each pin names its
> line and the filed answers it must find (1021/11's pin also names the quantity used and its unit,
> `s16bq03a` and `s16bq03b`, its evidence).  The build raises `PurchaseCorrectionError` in four
> cases:
> - a line is missing;
> - a line is repeated;
> - a line holds other answers;
> - a line is pinned twice, or sits on a repeated key.
>
> The error is raised inside the wave script, which `make` runs, so `Country('CotedIvoire').plot_inputs()`
> raises `CalledProcessError` from `make`; `PurchaseCorrectionError`, with the line and both sets of
> answers, is in the printed output only.  A wave whose pins still match builds alone, and
> `Feature('plot_inputs')` drops Côte d'Ivoire with a warning that names only the `make` command.
>
> The rule that found the lines (100 kg or more, 20 to 90 times the median) would move with the
> medians, and it already takes in Mali 2018-19 414/4, which is left as filed (its "kg" are
> sacks).  Also left as filed, and listed for the maintainer: three smaller lines (2018-19 789/3
> and 1044/12, 2021-22 473/28; 50 to 75 kg).  Among inorganic fertilizer purchases by a sack unit,
> a price 20 or more times the median picks 1021/11 alone.  None of the 17 is in a damaged 2021-22
> household.
>
> **Côte d'Ivoire 2018-19: the gram fillers are missing** (#2426, ruling 2026-12-24: "serve as
> missing now, but file an issue").  `s16bq03a` 3,650 (109 lines) and `s16bq09a` 3,600 (73 lines)
> are decoded as tier-B decisions.  Each is the smallest value of its column in grams, and neither
> occurs in any other unit or quantity column, so the decode reaches gram lines only (3,600 is also
> the payment `s16bq09c` on three lines, 1029/3, 174/2 and 525/14; no decision names that column).  The purchase, units
> and payment stay.  The reason is unknown (a standard package weight with the unit wrong, the
> maintainer suspects).  The gift quantity 370 g (16 lines, all in grams) is reported in the ledger
> and is not decoded.
>
> **Per country.**
> - Senegal 2021-22 already served the raw `s16bq09c` through its s16b transport (GH #1483).  Both
>   columns are kept and equal.
> - Côte d'Ivoire 2021-22's 38 damaged households collide on the key.  The payment would have made
>   core keep a different row on one key (E2_887008), so a payment on a repeated key is served only
>   on the row core keeps without it.  Their 16 discarded purchase lines carry CFA 490,500.
> - Guinea-Bissau 2021-22 declares no `plot_inputs`, and is left to its own PR.
>
> **Also here: the review of #2394** (approved at `74adb7836`, findings 1, 4, 5).
> `tests/test_gh2343_manure_total_98.py` now compares every served s16b line with the released
> file in all five countries.  `ehcvm.UNKNOWN_MANURE_RAW_VARIABLES` and Benin's unused import are
> gone.  This branch contains #2394 (`f2ef7361`).
>
> **Measured** (cold builds in private roots; ledger §6, §9, §9a, §9b; 1021/11 on its own, below):
> - In all five countries every other table is frame-equal, and so are the grain and null reports.
> - `plot_inputs` and `Feature('plot_inputs')` change only in the ruled cells:
>   - the payment column;
>   - the 13 payments of 9,999;
>   - Côte d'Ivoire's 16 corrected payments (CFA 424,706,250 filed, 3,174,125 served), the
>     herbicide's quantity bought, `Derivation` on those 16 rows, and the 109 + 73 gram fillers.
>     With 1021/11 the corrections are 17 (CFA 432,206,250 filed, 3,324,125 served).
> - Site Q names one row fewer (the 140,000 L herbicide purchase) and no new row.
> - The 3,650 g decode also moves Côte d'Ivoire's derived rates: `nitrogen_kg` from 2,947 to 2,929
>   rows (-20.8 kg) and `seed_kg` from 2,279 to 2,241 (-138.7 kg).  Measured cold by the review,
>   `555f16471` against `785bec4dd`, and recounted here (2,929 rows, 2,088,786.57 kg; 2,241 rows,
>   2,391,147.44 kg).
> - Hashes against development `d302d4a1f` (the branch's base when they were measured) move in the five countries only:
>   - `Country._table_cache_hash` 116 (all of theirs) and `Wave._input_hash` 297;
>   - `build_transforms_fingerprint` 0;
>   - `framework_imports_fingerprint` 1 (Côte d'Ivoire, whose module now imports
>     `derivations.union_keys` and `ehcvm.served_unit_labels`).
>
>   The positive control moves Togo's 23 and 23.  The `data_info.yml` note alone moves nothing.
>   So merging re-warms those five countries.
> - Tests (ledger §9b): the changed files 217 of 217 through the CI wrapper; the 24 related data
>   files 1,030 of 1,031, with one declared skip; the unit tier 23,156 passed, and its 3 failures
>   (Malawi and Mali, whose hashes do not move) fail or skip the same way at `9e88bb898`, this
>   branch before the corrections, and none fails on GitHub's development runners; 11 mutants, all
>   killed; no `terminate called without an active exception`.
>
> **After the review** (approved at `785bec4dd`; findings 1 to 4 and 6).  This commit changes text and
> tests only, and no served value:
> - the herbicide comparison: 2,808 other purchases in litres, p99 124.6 L (144 L was the p99 over
>   all 3,271 herbicide purchases in any unit);
> - the derived rates, the 3,600 wording and what a failed pin shows, above;
> - two tests in `tests/test_gh2214_value_purchased.py`: Côte d'Ivoire 2021-22 serves 24 payments
>   (CFA 832,000) on repeated keys, and Benin 2021-22's `Unit_purchased` is the unit bought
>   (16B.09b), not the unit used.  Each kills the review's mutant that survived: no payment kept on
>   a repeated key (24 become 0), and Benin's unit bought read from the unit used (11,368 lines
>   with a unit bought, not 5,175).  The nine changed test files: 395 of 395 through the CI
>   wrapper, with data.
>
> **1021/11** (2021-22, ruled 2026-12-24 after the review; the second commit, on `2266575a4`).
> Tested as `2266575a4` plus the commit (ledger §9c):
> - cold builds of Côte d'Ivoire: every other table is equal.  In `plot_inputs`, in `Country`,
>   `Feature('plot_inputs')` and the 2021-22 wave parquet, exactly two cells move, both on
>   `('2021-22', 'E2_1021011', 'NPK')`: `Value_purchased` 7,500,000 to 150,000, and `Derivation`.
>   2021-22 serves CFA 600,752,765, from 608,102,765.  The grain, Site Q, null and missing-code
>   reports are the same;
> - hashes move in Côte d'Ivoire only: `Country._table_cache_hash` 22 (all of its tables),
>   `Wave._input_hash` 132, `build_transforms_fingerprint` 0, `framework_imports_fingerprint` 0;
> - the three test files the commit changes, and `tests/test_derivations.py`, with data: 219 of 219
>   through the CI wrapper, no skip;
> - three mutants, all killed: the pin dropped, the check of the quantity used off, and the pin
>   without its quantity used.
>
> **After the second review** (approved at `68fa6ae7c`; findings 1 to 4).  Text only, no served
> value:
> - "the only fertilizer purchase by a sack unit at 20 or more times its median" is true of
>   inorganic fertilizer, and now says so, and so does the 755 (792 with organic);
> - the 1021/11 entry in `derivations.yml` now says its cause is inferred, and from what: the
>   quantity used, and 1021/10 in the same grappe, which paid exactly 15,000 a sack for NPK (7
>   `Sac(50kg)` for 105,000).  Its one field is 2.5 ha of cocoa, 200 kg a hectare;
> - the Senegal lines that stay as recorded are named below;
> - the count of test files above.
>
> **Still open for the maintainer** (served as filed; ledger §7):
> - quantities bought equal to the amount paid;
> - tiny payments;
> - the other fertilizer lines at a sack's price per kilogram (the coordinator takes a plan for
>   them to the maintainer separately):
>   - the three smaller ones above, and Mali 414/4;
>   - Senegal 2018-19 496/11 (NPK, 75 kg for 750,000) and 2021-22 70/6 (NPK, 25 kg for 312,500;
>     DAP or other, 50 kg for 600,000), which stay as recorded;
>   - two organic purchases of Côte d'Ivoire 2021-22: 889/6, animal manure, 1.5 `Sac(100kg)` for
>     600,000 (110 times the median of 36 purchases), and 884/12, household waste, 4 `Sac(50kg)`
>     for 80,000 (a median of only 3 purchases);
> - Côte d'Ivoire's gift quantity 370 g.
>
> **Update merge.** `785bec4dd` merges development `555f16471`. Two conflicts, both sides kept: the entries at the end of
> `CotedIvoire/_/derivations.yml`, and the count of shipped missing-code decisions in `tests/test_gh1983_review_fixes.py`
> (164 + 32 + 1 + 3 + 2). The measurements above were made before it.
>
> 🤖 Generated with [Claude Code](https://claude.com/claude-code)
>
> https://claude.ai/code/session_01HmzFWoGG8DRRg34nQsFnAE
